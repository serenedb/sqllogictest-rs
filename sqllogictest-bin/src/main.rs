mod engines;

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{self, stdout, Stdout, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use chrono::Local;
use clap::{Arg, ArgAction, CommandFactory, FromArgMatches, Parser, ValueEnum};
use console::style;
use engines::{DuckDbConfig, EngineConfig, EngineType};
use fancy_regex::Regex;
use futures::StreamExt;
use itertools::Itertools;
use quick_junit::{NonSuccessKind, Report, TestCase, TestCaseStatus, TestSuite};
use rand::distributions::DistString;
use rand::seq::SliceRandom;
use sqllogictest::substitution::well_known;
use sqllogictest::{
    default_column_validator, default_validator, trim_normalizer, update_record_with_output,
    AsyncDB, ColumnType, DBPort, Injected, MakeConnection, Partitioner, QueryExpect, Record,
    RecordOutput, Runner, SslMode, StatementExpect, TestError, UpdateMode,
};
use tokio::sync::{mpsc, Mutex, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

#[derive(Default, Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
#[must_use]
pub enum Color {
    #[default]
    Auto,
    Always,
    Never,
}

// Env keys for partitioning.
const PARTITION_ID_ENV_KEY: &str = "SLT_PARTITION_ID";
const PARTITION_COUNT_ENV_KEY: &str = "SLT_PARTITION_COUNT";

#[derive(Parser, Debug, Clone)]
#[clap(about, version, author)]
struct Opt {
    /// Glob(s) of a set of test files.
    /// For example: `./test/**/*.slt`
    #[clap(required = true, num_args = 1..)]
    files: Vec<String>,

    /// The database engine name, used by the record conditions.
    #[clap(short, long, value_enum, default_value = "postgres")]
    engine: EngineType,

    /// Example: "java -cp a.jar com.risingwave.sqllogictest.App
    /// jdbc:postgresql://{host}:{port}/{db} {user}" The items in `{}` will be replaced by
    /// [`DBConfig`].
    #[clap(long, env)]
    external_engine_command_template: Option<String>,

    /// The directory the duckdb engine loads DuckDB's extensions from; it never installs one.
    #[clap(long, env = "SLT_DUCKDB_EXTENSIONS", value_name = "DIR")]
    duckdb_extensions: Option<PathBuf>,

    /// Whether to enable colorful output.
    #[clap(
        long,
        value_enum,
        default_value_t,
        value_name = "WHEN",
        env = "CARGO_TERM_COLOR"
    )]
    color: Color,

    /// Whether to enable parallel test. The `db` option will be used to create databases, and one
    /// database will be created for each test file.
    ///
    /// You can use `$__DATABASE__` in the test file to get the current database.
    #[clap(long, short)]
    jobs: Option<usize>,
    /// When using `-j`, whether to keep the temporary database when a test case fails.
    #[clap(long, default_value = "false", env = "SLT_KEEP_DB_ON_FAILURE")]
    keep_db_on_failure: bool,
    /// Show all errors
    #[clap(long, default_value = "false", env = "SLT_SHOW_ALL_ERRORS")]
    show_all_errors: bool,

    /// Whether to exit immediately when a test case fails.
    #[clap(long, default_value = "false", env = "SLT_FAIL_FAST")]
    fail_fast: bool,

    /// Report to junit XML.
    #[clap(long)]
    junit: Option<String>,

    /// The database server host.
    /// If multiple addresses are specified, one will be chosen randomly per session.
    #[clap(short, long, default_value = "localhost", env = "SLT_HOST")]
    host: Vec<String>,
    /// The database server port.
    /// If multiple addresses are specified, one will be chosen randomly per session.
    #[clap(short, long, default_value = "5432", env = "SLT_PORT")]
    port: Vec<u16>,
    /// The database server port for encrypted connections.
    #[clap(long, default_value = "0", env = "SLT_PORT_SSL")]
    ssl_port: u16,
    /// The database name to connect.
    #[clap(short, long, default_value = "postgres", env = "SLT_DB")]
    db: String,
    /// The database username.
    #[clap(short, long, default_value = "postgres", env = "SLT_USER")]
    user: String,
    /// The database password.
    #[clap(short = 'w', long, default_value = "postgres", env = "SLT_PASSWORD")]
    pass: String,
    /// The database options.
    #[clap(long)]
    options: Option<String>,

    /// Runs the test files and rewrites the records whose output differs from their
    /// expectation with the actual output of the database; every other line keeps its text.
    #[clap(long, conflicts_with_all = ["force_override", "format", "skip_failed"])]
    r#override: bool,
    /// Overrides the test files with the actual output of the database,
    /// and normalizes formatting (e.g., converts spaces to tabs and despite <slt:ignore>) even
    /// when the logical content matches.
    #[clap(long, conflicts_with_all = ["override", "format", "skip_failed"])]
    force_override: bool,
    /// Reformats the test files.
    #[clap(long, conflicts_with_all = ["override", "force_override", "skip_failed"])]
    format: bool,
    /// When a test fails, prepend a skipif directive instead of updating the expected output.
    /// Format: LABEL,REASON (e.g., "postgres,not implemented yet")
    #[clap(long, conflicts_with_all = ["override", "force_override", "format"])]
    skip_failed: Option<String>,

    /// Add a label for conditions.
    ///
    /// Records with `skipif label` will be skipped if the label is present.
    /// Records with `onlyif label` will be executed only if the label is present.
    ///
    /// The engine name is a label by default.
    #[clap(long = "label")]
    labels: Vec<String>,

    /// The value the `show-column-names` directive has at the start of every file.
    #[clap(long, action = ArgAction::Set, default_value_t = true, value_name = "BOOL")]
    show_column_names: bool,

    /// The value the `flat-values` directive has at the start of every file.
    #[clap(long, action = ArgAction::Set, default_value_t = false, value_name = "BOOL")]
    flat_values: bool,

    /// The value the `hash-threshold` directive has at the start of every file.
    #[clap(long, default_value_t = 0, value_name = "N")]
    hash_threshold: usize,

    /// Multiply the attempts of every `retry` by FACTOR, rounded up: a server built to run
    /// FACTOR times slower gets as long to reach what a record waits for.
    #[clap(long, default_value_t = 1.0, value_name = "FACTOR")]
    retry_scale: f64,

    /// Run only part K of N of every file (`K/N`, K from 1). Every record runs except the
    /// queries outside the K-th of N equal, contiguous shares of the file's queries: each
    /// query sees the state a run of the whole file gives it, and the N parts together run
    /// every query once.
    #[clap(
        long,
        value_name = "K/N",
        value_parser = parse_part,
        conflicts_with_all = ["override", "force_override", "format", "skip_failed"]
    )]
    part: Option<Part>,

    /// Partition ID for sharding the test files. When used with `partition_count`,
    /// divides the test files into shards based on the hash of the file path.
    ///
    /// Useful for running tests in parallel across multiple CI jobs. Currently
    /// automatically configured in Buildkite.
    #[clap(long, env = PARTITION_ID_ENV_KEY)]
    partition_id: Option<u64>,

    /// Total number of partitions for test sharding. More details in `partition_id`.
    #[clap(long, env = PARTITION_COUNT_ENV_KEY)]
    partition_count: Option<u64>,

    /// Timeout in seconds for shutting down the connections to the database after a
    /// test file is finished. By default, this is unspecified, meaning to wait forever.
    #[clap(long = "shutdown-timeout", env = "SLT_SHUTDOWN_TIMEOUT")]
    shutdown_timeout_secs: Option<u64>,

    /// Timeout in seconds for a single test file. By default this is unspecified,
    /// meaning a wedged test blocks the whole run forever: the result channel
    /// never sees its message and the receive loop cannot make progress.
    #[clap(long = "test-timeout", env = "SLT_TEST_TIMEOUT")]
    test_timeout_secs: Option<u64>,

    /// Skip tests that matches the given regex.
    #[clap(long)]
    skip: Option<String>,

    /// Print a `+ Discovered Test: <name>` line for each test file before
    /// running. Off by default; enable for debugging which files were picked
    /// up by the glob.
    #[clap(long, default_value = "false", env = "SLT_SHOW_DISCOVERED_TESTS")]
    show_discovered_tests: bool,
}

/// Connection configuration.
#[derive(Clone)]
struct DBConfig {
    /// The database server host and port. Will randomly choose one if multiple are given.
    addrs: Vec<(String, u16)>,
    // For now single port for encrypted connections.
    ssl_port: u16,
    /// The database name to connect.
    db: String,
    /// The database username.
    user: String,
    /// The database password.
    pass: String,
    /// Command line options.
    options: Option<String>,
}

impl DBConfig {
    fn random_addr(&self) -> (&str, u16) {
        self.addrs
            .choose(&mut rand::thread_rng())
            .map(|(host, port)| (host.as_ref(), *port))
            .unwrap()
    }
}

struct HashPartitioner {
    count: u64,
    id: u64,
}

impl HashPartitioner {
    fn new(count: u64, id: u64) -> Result<Self> {
        if count == 0 {
            bail!("partition count must be greater than zero");
        }
        if id >= count {
            bail!("partition id (zero-based) must be less than count");
        }
        Ok(Self { count, id })
    }
}

impl Partitioner for HashPartitioner {
    fn matches(&self, file_name: &str) -> bool {
        let mut hasher = DefaultHasher::new();
        file_name.hash(&mut hasher);
        hasher.finish() % self.count == self.id
    }
}

fn test_files(
    patterns: Vec<String>,
    skip: Option<&Regex>,
    partitioner: Option<&HashPartitioner>,
) -> Result<Vec<PathBuf>> {
    let mut all_files = Vec::new();
    for glob_pattern in patterns {
        let mut files: Vec<PathBuf> = glob::glob(&glob_pattern)
            .context("failed to read glob pattern")?
            .try_collect()?;

        // Skip directories
        files.retain(|path| !path.is_dir());
        if files.is_empty() {
            bail!("no test file matches \"{glob_pattern}\"");
        }
        if let Some(re) = skip {
            files.retain(|path| {
                !re.is_match(&path.to_string_lossy())
                    .context("invalid regex")
                    .unwrap()
            });
        }

        // Test against partitioner only if there are multiple files matched,
        // e.g., expanded from an `*`.
        if files.len() > 1 {
            if let Some(partitioner) = partitioner {
                let len = files.len();
                files.retain(|path| partitioner.matches(path.to_str().unwrap()));
                let len_after = files.len();
                eprintln!(
                    "Running {len_after} out of {len} test cases for glob pattern \"{glob_pattern}\" based on partitioning.",
                );
            }
        }

        all_files.extend(files);
    }
    Ok(all_files.into_iter().unique().collect())
}

#[allow(clippy::needless_return)]
fn import_partition_config_from_ci() {
    if std::env::var_os(PARTITION_ID_ENV_KEY).is_some()
        || std::env::var_os(PARTITION_COUNT_ENV_KEY).is_some()
    {
        // Ignore if already set.
        return;
    }

    // Buildkite
    {
        const ID: &str = "BUILDKITE_PARALLEL_JOB";
        const COUNT: &str = "BUILDKITE_PARALLEL_JOB_COUNT";

        if let (Some(id), Some(count)) = (std::env::var_os(ID), std::env::var_os(COUNT)) {
            std::env::set_var(PARTITION_ID_ENV_KEY, id);
            std::env::set_var(PARTITION_COUNT_ENV_KEY, count);
            eprintln!("Imported partition config from Buildkite.");
            return;
        }
    }

    // TODO: more CI providers
}

#[tokio::main]
pub async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    import_partition_config_from_ci();

    let cli = Opt::command().disable_help_flag(true).arg(
        Arg::new("help")
            .long("help")
            .help("Print help information")
            .action(ArgAction::Help),
    );
    let matches = cli.get_matches();
    let Opt {
        files,
        engine,
        external_engine_command_template,
        duckdb_extensions,
        color,
        jobs,
        keep_db_on_failure,
        show_all_errors,
        fail_fast,
        junit,
        host,
        port,
        ssl_port,
        db,
        user,
        pass,
        options,
        r#override,
        force_override,
        format,
        skip_failed,
        labels,
        show_column_names,
        flat_values,
        hash_threshold,
        retry_scale,
        part,
        partition_count,
        partition_id,
        shutdown_timeout_secs,
        test_timeout_secs,
        skip,
        show_discovered_tests,
    } = Opt::from_arg_matches(&matches)
        .map_err(|err| err.exit())
        .unwrap();

    if host.len() != port.len() {
        bail!(
            "{} hosts are provided while {} ports are provided",
            host.len(),
            port.len(),
        );
    }
    let addrs = host.into_iter().zip_eq(port).collect();
    let directives = Directives {
        show_column_names,
        flat_values,
        hash_threshold,
        retry_scale,
    };

    let engine = match engine {
        EngineType::Mysql => EngineConfig::MySql,
        EngineType::Postgres => EngineConfig::Postgres,
        EngineType::PostgresExtended => EngineConfig::PostgresExtended,
        EngineType::External => {
            if let Some(external_engine_command_template) = external_engine_command_template {
                EngineConfig::External(external_engine_command_template)
            } else {
                bail!("`--external-engine-command-template` is required for `--engine=external`")
            }
        }
        EngineType::Duckdb => EngineConfig::Duckdb(DuckDbConfig::new(duckdb_extensions)?),
    };

    match color {
        Color::Always => {
            console::set_colors_enabled(true);
            console::set_colors_enabled_stderr(true);
        }
        Color::Never => {
            console::set_colors_enabled(false);
            console::set_colors_enabled_stderr(false);
        }
        Color::Auto => {}
    }

    let partitioner = if let Some(count) = partition_count {
        let id = partition_id.context("parallel job count is specified but job id is not")?;
        Some(HashPartitioner::new(count, id)?)
    } else {
        None
    };

    let re = skip
        .map(|s| Regex::new(&s).map_err(Box::new))
        .transpose()
        .context("invalid regex")?;
    let all_files = test_files(files, re.as_ref(), partitioner.as_ref())?;

    let config = DBConfig {
        addrs,
        ssl_port,
        db,
        user,
        pass,
        options,
    };

    let update_mode = if format {
        Some(UpdateMode::Format)
    } else if force_override {
        Some(UpdateMode::OverrideWithFormat)
    } else if r#override {
        Some(UpdateMode::Override)
    } else if let Some(skip_failed_arg) = skip_failed {
        let parts: Vec<&str> = skip_failed_arg.splitn(2, ',').collect();
        if parts.len() != 2 {
            bail!("--skip-failed must be in format LABEL,REASON (e.g., 'postgres,not implemented yet')");
        }

        Some(UpdateMode::SkipFailed {
            label: parts[0].trim().to_string(),
            reason: parts[1].trim().to_string(),
        })
    } else {
        None
    };

    if let Some(update_mode) = update_mode {
        return update_test_files(
            all_files,
            &engine,
            config,
            &update_mode,
            jobs,
            keep_db_on_failure,
            labels,
            directives,
            show_discovered_tests,
        )
        .await;
    }

    let mut report = Report::new(junit.clone().unwrap_or_else(|| "sqllogictest".to_string()));
    report.set_timestamp(Local::now());

    let mut test_suite = TestSuite::new("sqllogictest");
    test_suite.set_timestamp(Local::now());

    let cancel = CancellationToken::new();
    tokio::spawn({
        let cancel = cancel.clone();
        async move {
            match tokio::signal::ctrl_c().await {
                Ok(_) => {
                    eprintln!("Ctrl-C received, cancelling...");
                    cancel.cancel();
                }
                Err(err) => eprintln!("Failed to listen for Ctrl-C signal: {}", err),
            }
        }
    });

    let run_config = RunConfig {
        labels,
        directives,
        part,
        junit: junit.clone(),
        fail_fast,
        show_all_errors,
        show_discovered_tests,
        cancel,
        shutdown_timeout: shutdown_timeout_secs.map(Duration::from_secs),
        test_timeout: test_timeout_secs.map(Duration::from_secs),
    };

    let result = if let Some(jobs) = jobs {
        run_parallel(
            jobs,
            keep_db_on_failure,
            &mut test_suite,
            all_files,
            &engine,
            config,
            run_config,
        )
        .await
    } else {
        run_serial(&mut test_suite, all_files, &engine, config, run_config).await
    };

    report.add_test_suite(test_suite);

    if let Some(junit_file) = junit {
        tokio::fs::write(format!("{junit_file}-junit.xml"), report.to_string()?).await?;
    }

    result
}

#[derive(Clone, Copy)]
struct Directives {
    show_column_names: bool,
    flat_values: bool,
    hash_threshold: usize,
    retry_scale: f64,
}

impl Directives {
    fn apply<M: MakeConnection>(self, runner: &mut Runner<M::Conn, M>) {
        runner.with_show_column_names(self.show_column_names);
        runner.with_flat_values(self.flat_values);
        runner.with_hash_threshold(self.hash_threshold);
        runner.with_retry_scale(self.retry_scale);
    }
}

#[derive(Clone, Copy, Debug)]
struct Part {
    index: usize,
    count: usize,
}

fn parse_part(arg: &str) -> Result<Part, String> {
    let (index, count) = arg.split_once('/').ok_or("expected K/N")?;
    let index: usize = index.parse().map_err(|e| format!("{index}: {e}"))?;
    let count: usize = count.parse().map_err(|e| format!("{count}: {e}"))?;
    if index == 0 || index > count {
        return Err(format!("{arg}: K must be between 1 and N"));
    }
    Ok(Part { index, count })
}

impl Part {
    fn select<T: ColumnType>(self, records: Vec<Record<T>>) -> Vec<Record<T>> {
        let is_query = |record: &Record<T>| matches!(record, Record::Query { .. });
        let queries = records.iter().filter(|record| is_query(record)).count();
        let share = queries * (self.index - 1) / self.count..queries * self.index / self.count;
        let mut seen = 0;
        records
            .into_iter()
            .filter(|record| {
                if !is_query(record) {
                    return true;
                }
                seen += 1;
                share.contains(&(seen - 1))
            })
            .collect()
    }
}

struct RunConfig {
    labels: Vec<String>,
    directives: Directives,
    part: Option<Part>,
    junit: Option<String>,
    fail_fast: bool,
    show_all_errors: bool,
    show_discovered_tests: bool,
    cancel: CancellationToken,
    shutdown_timeout: Option<Duration>,
    test_timeout: Option<Duration>,
}

fn to_relative_path_display(path: &str) -> String {
    let p = std::path::Path::new(path);
    if p.is_relative() {
        return path.to_string();
    }
    match std::env::current_dir() {
        Ok(cwd) => p
            .strip_prefix(&cwd)
            .map(|r| r.display().to_string())
            .unwrap_or_else(|_| path.to_string()),
        Err(_) => path.to_string(),
    }
}

fn test_db_name(test_case_name: String) -> String {
    // Because PostgreSQL database names are < 64
    const MAX_DATABASE_NAME_LEN: usize = 63;
    const RANDOM_LEN: usize = 8;

    let mut test_case_prefix = test_case_name;

    if test_case_prefix.len() > MAX_DATABASE_NAME_LEN - RANDOM_LEN - 1 {
        test_case_prefix = test_case_prefix[..MAX_DATABASE_NAME_LEN - RANDOM_LEN - 1].to_string();
    }

    let random_id: String =
        rand::distributions::Alphanumeric.sample_string(&mut rand::thread_rng(), RANDOM_LEN);
    format!("{test_case_prefix}_{random_id}").to_lowercase()
}

fn quote_identifier(engine: &EngineConfig, name: &str) -> String {
    match engine {
        EngineConfig::MySql => format!("`{}`", name.replace('`', "``")),
        _ => format!("\"{}\"", name.replace('"', "\"\"")),
    }
}

/// Length of the directory prefix shared by every name, trimmed back to the
/// last `/` so a path component is never split (`a/b/c1/d` and `a/b/c2/d` share
/// `a/b/`, not `a/b/c`). Stripping it keeps the part of the path that actually
/// distinguishes a test, which matters because `test_db_name` truncates the
/// suffix to fit the 63-char limit -- a long shared prefix would otherwise
/// crowd the distinctive part out.
fn common_dir_prefix_len(names: &[&str]) -> usize {
    let Some(first) = names.first() else {
        return 0;
    };
    let first = first.as_bytes();
    let mut lcp = first.len();
    for n in &names[1..] {
        let b = n.as_bytes();
        let mut i = 0;
        while i < lcp && i < b.len() && b[i] == first[i] {
            i += 1;
        }
        lcp = i;
    }
    // `/` is ASCII, so this is always a valid UTF-8 boundary.
    first[..lcp]
        .iter()
        .rposition(|&c| c == b'/')
        .map_or(0, |p| p + 1)
}

fn test_db_names(
    files: Vec<PathBuf>,
    show_discovered_tests: bool,
) -> Result<Vec<(String, PathBuf)>> {
    let filenames = files
        .iter()
        .map(|f| f.to_str().ok_or_else(|| anyhow!("not a UTF-8 filename")))
        .collect::<Result<Vec<_>>>()?;
    let prefix_len = common_dir_prefix_len(&filenames);

    let mut test_databases = Vec::with_capacity(files.len());
    let mut test_cases = HashSet::new();
    for (file, filename) in files.iter().zip(filenames) {
        let stripped: &str = &filename[prefix_len..];
        let test_case_name = stripped.to_test_case_name();

        if show_discovered_tests {
            eprintln!("+ Discovered Test: {test_case_name}");
        }
        if !test_cases.insert(test_case_name.clone()) {
            return Err(anyhow!("duplicated test case found: {}", test_case_name));
        }

        let db_name = test_db_name(test_case_name);
        test_databases.push((db_name, file.clone()));
    }
    Ok(test_databases)
}

struct TestJob {
    db_name: String,
    filename: PathBuf,
}

struct TestResultMessage {
    db_name: String,
    file: String,
    result: RunResult,
}

enum DropMessage {
    Drop(String),
    ConnectionRefused,
}

async fn run_parallel(
    jobs: usize,
    keep_db_on_failure: bool,
    test_suite: &mut TestSuite,
    files: Vec<PathBuf>,
    engine: &EngineConfig,
    config: DBConfig,
    RunConfig {
        labels,
        directives,
        part,
        junit,
        fail_fast,
        show_all_errors,
        show_discovered_tests,
        cancel,
        shutdown_timeout,
        test_timeout,
    }: RunConfig,
) -> Result<()> {
    let test_databases = test_db_names(files, show_discovered_tests)?;
    let total_tests = test_databases.len();
    // Which tests have not reported yet. Without this, a wedged test leaves the
    // loop below blocked on `recv()` with no indication of which file it is.
    let mut outstanding: HashMap<String, PathBuf> = test_databases
        .iter()
        .map(|(db, file)| (db.clone(), file.clone()))
        .collect();

    // db_name -> when the test actually began running. Written by each test task,
    // read only when the watchdog fires. A plain std Mutex: the critical sections
    // are two map operations with no await inside, so it never blocks the runtime.
    let in_flight: Arc<std::sync::Mutex<HashMap<String, Instant>>> = Arc::default();

    let (job_tx, job_rx) = mpsc::channel::<TestJob>(jobs);
    let (result_tx, mut result_rx) = mpsc::channel::<TestResultMessage>(jobs);
    // Unbounded on purpose. The dropper is a single task issuing DROP DATABASE
    // serially, so it is far slower than 128 tests finishing in parallel. On a
    // bounded channel the loop below blocks in `drop_tx.send().await`, stops
    // draining `result_rx`, and the whole pipeline stalls behind cleanup:
    // finished tests block sending results while still holding their semaphore
    // permits, which starves `execution_task` of new jobs.
    let (drop_tx, drop_rx) = mpsc::unbounded_channel::<DropMessage>();

    let labels = Arc::new(labels);

    let worker_handle = {
        let engine = engine.clone();
        let config = config.clone();
        let labels = Arc::clone(&labels);
        let result_tx = result_tx.clone();
        let in_flight = Arc::clone(&in_flight);
        tokio::spawn(execution_task(
            jobs,
            job_rx,
            result_tx,
            in_flight,
            engine,
            config,
            labels,
            directives,
            part,
            show_all_errors,
            cancel.clone(),
            shutdown_timeout,
            test_timeout,
        ))
    };

    let dropper_handle = {
        let engine = engine.clone();
        let config = config.clone();
        tokio::spawn(drop_task(drop_rx, engine, config))
    };

    let creator_handle = {
        let engine = engine.clone();
        let config = config.clone();
        tokio::spawn(create_task(test_databases, engine, config, job_tx))
    };

    drop(result_tx);

    eprintln!("{}", style("[TEST IN PROGRESS]").blue().bold());

    let mut failed_cases = vec![];
    let mut failed_dbs: HashSet<String> = HashSet::new();
    let mut connection_refused = false;
    let mut connection_refused_notified = false;
    let mut processed = 0usize;

    let start = Instant::now();

    // Progress is checked on a fixed tick rather than only when `recv()` times
    // out: any result at all used to reset that timeout, so a wedged test stayed
    // invisible as long as its 127 neighbours kept finishing.
    const STALL_CHECK_INTERVAL: Duration = Duration::from_secs(120);
    // A test still running after this long is worth naming even while the run is
    // otherwise making progress.
    // Observed legitimate durations reach ~1700s under a sanitizer build, so this
    // is deliberately generous; each test is named at most once (`warned_slow`)
    // rather than every tick.
    const SLOW_TEST_AGE: Duration = Duration::from_secs(900);

    let mut ticker = tokio::time::interval(STALL_CHECK_INTERVAL);
    // `biased` polls `recv()` first, so a steady stream of results starves the
    // ticker; the default Burst behaviour would then fire every missed tick at
    // once and print a run of identical reports.
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await; // the first tick completes immediately; discard it
    let mut last_result = Instant::now();
    let mut warned_slow: HashSet<String> = HashSet::new();

    'outer: while processed < total_tests {
        let message = loop {
            tokio::select! {
                biased;
                res = result_rx.recv() => match res {
                    Some(message) => break message,
                    // All senders dropped: nothing more will arrive.
                    None => break 'outer,
                },
                _ = ticker.tick() => {
                    let quiet = last_result.elapsed();
                    let started = in_flight.lock().map(|m| m.clone()).unwrap_or_default();
                    // Split what has not reported into tests that are actually
                    // running (with how long they have been) and tests still
                    // waiting for a slot. Without the split a wedged test looks
                    // the same as one that never started.
                    let mut running: Vec<(Duration, String, String)> = outstanding
                        .iter()
                        .filter_map(|(db, file)| {
                            started.get(db).map(|t| {
                                (
                                    t.elapsed(),
                                    to_relative_path_display(&file.to_string_lossy()),
                                    db.clone(),
                                )
                            })
                        })
                        .collect();
                    // Longest-running first: that is the one to look at.
                    running.sort_by_key(|a| std::cmp::Reverse(a.0));
                    // Only tests not already named, so a genuinely long test is
                    // reported once instead of on every tick.
                    let slow = running
                        .iter()
                        .filter(|(d, _, db)| *d >= SLOW_TEST_AGE && !warned_slow.contains(db))
                        .count();
                    for (d, _, db) in &running {
                        if *d >= SLOW_TEST_AGE {
                            warned_slow.insert(db.clone());
                        }
                    }

                    // Either the whole run went quiet, or something is dragging.
                    if quiet >= STALL_CHECK_INTERVAL || slow > 0 {
                        let queued = outstanding.len() - running.len();
                        let shown: Vec<String> = running
                            .iter()
                            .take(10)
                            .map(|(d, f, _)| format!("{f} ({}s)", d.as_secs()))
                            .collect();
                        eprintln!(
                            "{} {}; {}/{} done, {} running, {} queued{}{}",
                            style("[STALLED]").yellow().bold(),
                            if quiet >= STALL_CHECK_INTERVAL {
                                format!("no result for {}s", quiet.as_secs())
                            } else {
                                format!("{slow} test(s) running over {}s", SLOW_TEST_AGE.as_secs())
                            },
                            processed,
                            total_tests,
                            running.len(),
                            queued,
                            if shown.is_empty() { "" } else { "; longest: " },
                            shown.join(", ")
                        );
                    }
                }
            }
        };
        processed += 1;
        last_result = Instant::now();
        outstanding.remove(&message.db_name);

        let TestResultMessage {
            db_name,
            file,
            result,
        } = message;
        let test_case_name = file.to_test_case_name();
        let case = result.to_junit(&test_case_name, junit.as_deref().unwrap_or_default());
        test_suite.add_test_case(case);

        match result {
            RunResult::Ok(_) => {}
            RunResult::Err(e) => {
                if format!("{:?}", e).contains("Connection refused") && !connection_refused {
                    connection_refused = true;
                    eprintln!("Connection refused. The server may be down.");
                }
                if fail_fast || connection_refused {
                    eprintln!("Cancelling remaining tests...");
                    cancel.cancel();
                }

                failed_cases.push(to_relative_path_display(&file));
                failed_dbs.insert(db_name.clone());
            }
            RunResult::Skipped | RunResult::Cancelled => {}
        };

        if connection_refused && !connection_refused_notified {
            let _ = drop_tx.send(DropMessage::ConnectionRefused);
            connection_refused_notified = true;
        }

        if !connection_refused {
            if keep_db_on_failure && failed_dbs.contains(&db_name) {
                eprintln!(
                    "+ {}",
                    style(format!(
                        "DATABASE {db_name} contains failed cases, kept for debugging"
                    ))
                    .red()
                    .bold()
                );
            } else {
                let _ = drop_tx.send(DropMessage::Drop(db_name.clone()));
            }
        }
    }

    eprintln!(
        "\nFinished in {} ms. Engine: {engine}, labels: [{}]",
        start.elapsed().as_millis(),
        labels.join(", ")
    );

    drop(drop_tx);

    creator_handle.await??;
    worker_handle.await??;
    dropper_handle.await??;

    if processed < total_tests {
        return Err(anyhow!("worker pool terminated early"));
    }

    if !failed_cases.is_empty() {
        failed_cases.sort();
        Err(anyhow!("some test cases failed:\n{:#?}", failed_cases))
    } else if cancel.is_cancelled() {
        Err(anyhow!("some test cases skipped or cancelled"))
    } else {
        Ok(())
    }
}

async fn create_task(
    tests: Vec<(String, PathBuf)>,
    engine: EngineConfig,
    config: DBConfig,
    job_tx: mpsc::Sender<TestJob>,
) -> Result<()> {
    let mut db = match engine.has_server() {
        true => Some(
            engines::connect(
                &engine,
                &config,
                SslMode::Disable,
                DBPort::Plain,
                None,
                None,
                None,
            )
            .await?,
        ),
        false => None,
    };

    for (db_name, filename) in tests {
        if let Some(db) = &mut db {
            let query = format!("CREATE DATABASE {};", quote_identifier(&engine, &db_name));
            if let Err(err) = db.run(&query).await {
                eprintln!("({})  ignore error: {err}", query);
            }
        }

        if job_tx.send(TestJob { db_name, filename }).await.is_err() {
            break;
        }
    }

    if let Some(mut db) = db {
        db.shutdown().await;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn execution_task(
    concurrency: usize,
    mut job_rx: mpsc::Receiver<TestJob>,
    result_tx: mpsc::Sender<TestResultMessage>,
    in_flight: Arc<std::sync::Mutex<HashMap<String, Instant>>>,
    engine: EngineConfig,
    config: DBConfig,
    labels: Arc<Vec<String>>,
    directives: Directives,
    part: Option<Part>,
    show_all_errors: bool,
    cancel: CancellationToken,
    shutdown_timeout: Option<Duration>,
    test_timeout: Option<Duration>,
) -> Result<()> {
    let semaphore = Arc::new(Semaphore::new(concurrency));
    let mut join_set = JoinSet::new();

    while let Some(job) = job_rx.recv().await {
        let permit = semaphore.clone().acquire_owned().await?;
        let result_tx = result_tx.clone();
        let engine = engine.clone();
        let config = config.clone();
        let labels = Arc::clone(&labels);
        let cancel = cancel.clone();
        let in_flight = Arc::clone(&in_flight);

        join_set.spawn(async move {
            let TestJob { db_name, filename } = job;
            if let Ok(mut m) = in_flight.lock() {
                m.insert(db_name.clone(), Instant::now());
            }
            let mut job_config = config;
            job_config.db = db_name.clone();

            let result = connect_and_run_test_file(
                Vec::new(),
                filename.clone(),
                &engine,
                job_config,
                labels.as_ref(),
                directives,
                part,
                show_all_errors,
                cancel,
                shutdown_timeout,
                test_timeout,
            )
            .await;

            let file = filename.to_string_lossy().to_string();
            let message = TestResultMessage {
                db_name,
                file,
                result,
            };

            if let Ok(mut m) = in_flight.lock() {
                m.remove(&message.db_name);
            }
            let _ = result_tx.send(message).await;
            drop(permit);
        });
    }

    drop(result_tx);

    while let Some(join_result) = join_set.join_next().await {
        join_result?;
    }

    Ok(())
}

async fn drop_task(
    mut drop_rx: mpsc::UnboundedReceiver<DropMessage>,
    engine: EngineConfig,
    config: DBConfig,
) -> Result<()> {
    const MAX_RETRIES: usize = 1;
    const RETRY_DELAY: Duration = Duration::from_secs(1);
    // Recovery tests intentionally crash the server, and the
    // dropper's startup connect runs concurrently with the test -- it can be in
    // flight when that crash kills the server, surfacing as a one-off
    // "connection closed".
    // CONNECT_RETRIES is deliberately much larger than MAX_RETRIES because the
    // two cover different situations. The DROP runs *after* the test, when the
    // server is already back up. This
    // connect can instead land *during* the crash/restart window, when the
    // server is genuinely down, so it must keep trying long enough to outlast a
    // full restart -- many more attempts than reconnecting to an already-up
    // server.
    const CONNECT_RETRIES: usize = 10;
    if !engine.has_server() {
        while drop_rx.recv().await.is_some() {}
        return Ok(());
    }
    let mut connect_attempts = 0;
    let mut db = loop {
        match engines::connect(
            &engine,
            &config,
            SslMode::Disable,
            DBPort::Plain,
            None,
            None,
            None,
        )
        .await
        {
            Ok(conn) => break conn,
            Err(e) => {
                connect_attempts += 1;
                if connect_attempts > CONNECT_RETRIES {
                    return Err(e.into());
                }
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
    };

    while let Some(message) = drop_rx.recv().await {
        match message {
            DropMessage::ConnectionRefused => {
                eprintln!("  Connection refused. The server may be down. Exiting...");
                break;
            }
            DropMessage::Drop(db_name) => {
                match drop_database_with_retry(
                    &mut db,
                    &db_name,
                    &engine,
                    &config,
                    MAX_RETRIES,
                    RETRY_DELAY,
                )
                .await
                {
                    Ok(()) => {} // Success, maybe reconnected
                    Err(e) => {
                        eprintln!("  {e}");
                        break;
                    }
                }
            }
        }
    }

    db.shutdown().await;
    Ok(())
}

/// Attempts to drop a database with retry logic.
/// Uses `DROP DATABASE IF EXISTS` for idempotency and retries on any error.
/// Reconnects to the database before each retry. Fails fast if reconnection fails.
async fn drop_database_with_retry(
    db: &mut engines::Engines,
    db_name: &str,
    engine: &EngineConfig,
    config: &DBConfig,
    max_retries: usize,
    retry_delay: Duration,
) -> Result<()> {
    let query = format!(
        "DROP DATABASE IF EXISTS {};",
        quote_identifier(engine, db_name)
    );
    let total_attempts = max_retries + 1;

    for attempt in 1..=total_attempts {
        match db.run(&query).await {
            Ok(_) => {
                if attempt > 1 {
                    eprintln!("  Succeed");
                }
                return Ok(());
            }
            Err(err) => {
                eprintln!("({query}) error: {err}");

                if attempt < total_attempts {
                    eprintln!(
                        "  Retrying with new connection ({}/{})...",
                        attempt, max_retries
                    );
                    tokio::time::sleep(retry_delay).await;
                    match engines::connect(
                        engine,
                        config,
                        SslMode::Disable,
                        DBPort::Plain,
                        None,
                        None,
                        None,
                    )
                    .await
                    {
                        Ok(new_db) => {
                            *db = new_db;
                            continue;
                        }
                        Err(_) => {
                            // Just try again to reconnect
                        }
                    }
                } else {
                    return Err(anyhow!(
                        "Failed to drop database {db_name} after {max_retries} retries"
                    ));
                }
            }
        }
    }

    unreachable!("Loop should always return via Ok or Err branches")
}

// Run test one be one
#[allow(clippy::too_many_arguments)]
async fn run_serial(
    test_suite: &mut TestSuite,
    files: Vec<PathBuf>,
    engine: &EngineConfig,
    config: DBConfig,
    RunConfig {
        labels,
        directives,
        part,
        junit,
        fail_fast,
        show_all_errors,
        show_discovered_tests: _,
        cancel,
        shutdown_timeout,
        test_timeout,
    }: RunConfig,
) -> Result<()> {
    let mut failed_cases = vec![];
    let mut connection_refused = false;
    let start = Instant::now();

    for file in files {
        let path = file.to_string_lossy().to_string();
        let test_case_name = path.to_test_case_name();
        let res = connect_and_run_test_file(
            stdout(),
            file,
            engine,
            config.clone(),
            &labels,
            directives,
            part,
            show_all_errors,
            cancel.clone(),
            shutdown_timeout,
            test_timeout,
        )
        .await;
        stdout().flush()?;

        let case = res.to_junit(&test_case_name, junit.as_deref().unwrap_or_default());
        test_suite.add_test_case(case);

        match res {
            RunResult::Ok(_) => {}
            RunResult::Err(e) => {
                if format!("{:?}", e).contains("Connection refused") {
                    connection_refused = true;
                    eprintln!("Connection refused. The server may be down.");
                }
                if fail_fast || connection_refused {
                    eprintln!("Cancelling remaining tests...");
                    cancel.cancel();
                }

                failed_cases.push(to_relative_path_display(&path));
            }
            RunResult::Skipped | RunResult::Cancelled => {}
        };
    }

    eprintln!(
        "\nFinished in {} ms. Engine: {engine}, labels: [{}]",
        start.elapsed().as_millis(),
        labels.join(", ")
    );

    if !failed_cases.is_empty() {
        failed_cases.sort();
        Err(anyhow!("some test cases failed:\n{:#?}", failed_cases))
    } else if cancel.is_cancelled() {
        Err(anyhow!("some test cases skipped or cancelled"))
    } else {
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
async fn update_test_files(
    files: Vec<PathBuf>,
    engine: &EngineConfig,
    config: DBConfig,
    update_mode: &UpdateMode,
    jobs: Option<usize>,
    keep_db_on_failure: bool,
    labels: Vec<String>,
    directives: Directives,
    show_discovered_tests: bool,
) -> Result<()> {
    let mut db = match engine.has_server() {
        true => Some(
            engines::connect(
                engine,
                &config,
                SslMode::Disable,
                DBPort::Plain,
                None,
                None,
                None,
            )
            .await?,
        ),
        false => None,
    };
    let test_databases = if jobs.is_some() {
        test_db_names(files, show_discovered_tests)?
    } else {
        files
            .iter()
            .map(|path| (config.db.clone(), path.clone()))
            .collect()
    };

    let db_names: Vec<String> = test_databases
        .iter()
        .map(|(db_name, _)| db_name)
        .cloned()
        .collect();
    if let (Some(_), Some(db)) = (jobs, &mut db) {
        for db_name in &db_names {
            let query = format!("CREATE DATABASE {};", quote_identifier(engine, db_name));
            eprintln!("+ {query}");
            if let Err(err) = db.run(&query).await {
                eprintln!("  ignore error: {err}");
            }
        }
    }

    let failed_dbs: Arc<Mutex<HashSet<String>>> = Arc::default();

    let mut stream = futures::stream::iter(test_databases)
        .map(|(db_name, file)| {
            let mut config = config.clone();
            config.db = db_name.clone();

            let failed_dbs = failed_dbs.clone();
            let labels = &labels;
            async move {
                let engine = match engine.for_file() {
                    Ok(engine) => engine,
                    Err(err) => {
                        let mut buffer = vec![];
                        writeln!(buffer, "{}\n\n{err:?}\n", style("[FAILED]").red().bold())
                            .expect("cannot write to buffer");
                        return (
                            buffer,
                            Some(to_relative_path_display(&file.to_string_lossy())),
                        );
                    }
                };
                let engine = &engine;
                let mut runner = Runner::new(|ssl_mode, port, user, password, database| {
                    engines::connect(engine, &config, ssl_mode, port, user, password, database)
                });
                for label in labels {
                    runner.add_label(label);
                }
                directives.apply(&mut runner);
                runner.set_var(
                    well_known::DATABASE.to_owned(),
                    engine.database_name(&db_name),
                );
                let per_run_values = match jobs {
                    Some(_) => vec![db_name.clone()],
                    None => Vec::new(),
                };

                let mut buffer = vec![];
                let failed = match update_test_file(
                    &mut buffer,
                    &mut runner,
                    &file,
                    update_mode,
                    per_run_values,
                )
                .await
                {
                    Ok(()) => None,
                    Err(e) => {
                        writeln!(buffer, "{}\n\n{:?}\n", style("[FAILED]").red().bold(), e)
                            .expect("cannot write to buffer");
                        if keep_db_on_failure {
                            failed_dbs.lock().await.insert(db_name);
                        }
                        Some(to_relative_path_display(&file.to_string_lossy()))
                    }
                };

                runner.shutdown_async().await;
                (buffer, failed)
            }
        })
        .buffer_unordered(jobs.unwrap_or(1));

    let mut failed_files = vec![];
    while let Some((output, failed)) = stream.next().await {
        io::stdout().write_all(&output)?;
        failed_files.extend(failed);
    }

    if let (Some(_), Some(db)) = (jobs, &mut db) {
        let failed_dbs_guard = failed_dbs.lock().await;
        for db_name in db_names.iter() {
            if keep_db_on_failure && failed_dbs_guard.contains(db_name) {
                eprintln!(
                    "+ {}",
                    style(format!(
                        "DATABASE {db_name} contains failed cases, kept for debugging"
                    ))
                    .red()
                    .bold()
                );
                continue;
            }
            let query = format!("DROP DATABASE {};", quote_identifier(engine, db_name));
            eprintln!("+ {query}");
            if let Err(err) = db.run(&query).await {
                let err = err.to_string();
                if err.contains("Connection refused") {
                    eprintln!("  Connection refused. The server may be down. Exiting...");
                    break;
                }
                eprintln!("  ignore DROP DATABASE error: {err}");
            }
        }
    }
    if !failed_files.is_empty() {
        failed_files.sort();
        bail!("some test files failed to update:\n{:#?}", failed_files);
    }
    Ok(())
}

async fn flush(out: &mut impl io::Write) -> io::Result<()> {
    tokio::task::block_in_place(|| out.flush())
}

/// The result of running a test file.
enum RunResult {
    /// The test file ran successfully in the given duration.
    Ok(Duration),
    /// The test file failed with an error.
    Err(anyhow::Error),
    /// The test file was cancelled during execution, typically due to a Ctrl-C.
    Cancelled,
    /// The test file was skipped because it was cancelled before execution, typically
    /// due to a Ctrl-C or a failure with `--fail-fast`.
    Skipped,
}

impl From<Result<Duration>> for RunResult {
    fn from(res: Result<Duration>) -> Self {
        match res {
            Ok(duration) => RunResult::Ok(duration),
            Err(e) => RunResult::Err(e),
        }
    }
}

impl RunResult {
    /// Convert the result to a JUnit test case.
    fn to_junit(&self, test_case_name: &str, junit: &str) -> TestCase {
        match self {
            RunResult::Ok(duration) => {
                let mut case = TestCase::new(test_case_name, TestCaseStatus::success());
                case.set_time(*duration);
                case.set_timestamp(Local::now());
                case.set_classname(junit);
                case
            }
            RunResult::Err(e) => {
                let mut status = TestCaseStatus::non_success(NonSuccessKind::Failure);
                status.set_type("test failure");

                let mut case = TestCase::new(test_case_name, status);
                case.set_system_err(e.to_string());
                case.set_time(Duration::from_millis(0));
                case.set_system_out("");
                case.set_timestamp(Local::now());
                case.set_classname(junit);
                case
            }
            RunResult::Skipped | RunResult::Cancelled => {
                // TODO: what status should we use for cancelled tests?
                let mut case = TestCase::new(test_case_name, TestCaseStatus::skipped());
                case.set_time(Duration::from_millis(0));
                case.set_timestamp(Local::now());
                case.set_classname(junit);
                case
            }
        }
    }
}

trait Output: Write {
    fn finish(&mut self) -> io::Result<()>;
}

/// In serial mode, we directly write to stdout.
impl Output for Stdout {
    fn finish(&mut self) -> io::Result<()> {
        self.flush()
    }
}

/// In parallel mode, we write to a buffer and flush it to stdout at the end
/// to avoid interleaving output from different parallelism.
impl Output for Vec<u8> {
    fn finish(&mut self) -> io::Result<()> {
        let mut stdout = stdout().lock();
        stdout.write_all(self)?;
        stdout.flush()
    }
}

#[allow(clippy::too_many_arguments)]
async fn connect_and_run_test_file(
    out: impl Output,
    filename: PathBuf,
    engine: &EngineConfig,
    config: DBConfig,
    labels: &[String],
    directives: Directives,
    part: Option<Part>,
    show_all_errors: bool,
    cancel: CancellationToken,
    shutdown_timeout: Option<Duration>,
    test_timeout: Option<Duration>,
) -> RunResult {
    struct OutputGuard<O: Output>(O);
    impl<O: Output> Drop for OutputGuard<O> {
        fn drop(&mut self) {
            self.0.finish().unwrap();
        }
    }
    let mut out = OutputGuard(out);

    static RUNNING_TESTS: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

    // If the run is already cancelled, skip it.
    if cancel.is_cancelled() {
        // Ensure that all running tests are cancelled before we return `Skipped`.
        let _ = RUNNING_TESTS.write().await;

        writeln!(
            out.0,
            "{: <60} .. {}",
            filename.to_string_lossy(),
            style("[SKIPPED]").dim().bold(),
        )
        .unwrap();
        return RunResult::Skipped;
    }

    // Hold until the current test is finished or cancelled.
    let _running = RUNNING_TESTS.read().await;
    let engine = &match engine.for_file() {
        Ok(engine) => engine,
        Err(err) => {
            writeln!(
                out.0,
                "{: <60} .. {}\n\n{err:?}\n",
                filename.to_string_lossy(),
                style("[FAILED]").red().bold(),
            )
            .unwrap();
            return RunResult::Err(err);
        }
    };
    let mut runner = Runner::new(|ssl_mode, port, user, password, database| {
        engines::connect(engine, &config, ssl_mode, port, user, password, database)
    });
    for label in labels {
        runner.add_label(label);
    }
    directives.apply(&mut runner);
    runner.set_var(
        well_known::DATABASE.to_owned(),
        engine.database_name(&config.db),
    );

    let begin = Instant::now();

    // A test that never resolves would otherwise hang the entire run: its task
    // never sends a TestResultMessage, so the receive loop in `run_parallel`
    // waits forever on a channel whose senders are all still alive.
    let test_timer = async {
        match test_timeout {
            Some(d) => tokio::time::sleep(d).await,
            // No timeout configured: never fire.
            None => std::future::pending::<()>().await,
        }
    };

    // Note: we don't use `CancellationToken::run_until_cancelled` here because it always
    // poll the wrapped future first, while we want cancellation to be more responsive.
    let result = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            writeln!(
                out.0,
                "{} after {} ms",
                style("[CANCELLED]").yellow().bold(),
                begin.elapsed().as_millis(),
            )
            .unwrap();
            RunResult::Cancelled
        }
        _ = test_timer => {
            let secs = test_timeout.map(|d| d.as_secs()).unwrap_or_default();
            writeln!(
                out.0,
                "{} after {} ms",
                style("[TIMEOUT]").red().bold(),
                begin.elapsed().as_millis(),
            )
            .unwrap();
            RunResult::Err(anyhow!(
                "test file {} exceeded --test-timeout of {secs}s",
                filename.display()
            ))
        }
        result = run_test_file(&mut out.0, &mut runner, filename.clone(), part, show_all_errors) => {
            if let Err(err) = &result {
                writeln!(
                    out.0,
                    "{} after {} ms\n\n{:?}\n",
                    style("[FAILED]").red().bold(),
                    begin.elapsed().as_millis(),
                    err,
                ).unwrap();
            }
            result.into()
        }
    };

    drop(out); // flush the output before shutting down the runner

    match shutdown_timeout {
        None => runner.shutdown_async().await,
        Some(timeout) => {
            if tokio::time::timeout(timeout, runner.shutdown_async())
                .await
                .is_err()
            {
                eprintln!(
                    "shutting down connection to database for test {} timed out",
                    filename.display()
                )
            }
        }
    }

    result
}

/// Different from [`Runner::run_file_async`], we re-implement it here to print some progress
/// information.
async fn run_test_file<T: io::Write, M: MakeConnection>(
    out: &mut T,
    runner: &mut Runner<M::Conn, M>,
    filename: impl AsRef<Path>,
    part: Option<Part>,
    show_all_errors: bool,
) -> Result<Duration>
where
    M::Conn: Send + 'static,
{
    let filename = filename.as_ref();

    let name = match part {
        Some(Part { index, count }) => format!("{} [{index}/{count}]", filename.to_string_lossy()),
        None => filename.to_string_lossy().into_owned(),
    };
    write!(out, "{name: <60} .. ")?;
    flush(out).await?;

    let mut records = tokio::task::block_in_place(|| sqllogictest::parse_file(filename))
        .context("failed to parse sqllogictest file")?;
    if let Some(part) = part {
        records = part.select(records);
    }

    let mut begin_times = vec![];
    let mut did_pop = false;

    begin_times.push(Instant::now());

    let mut errors = vec![];
    let mut locations = vec![];
    for record in &records {
        if let Record::Halt { .. } = record {
            break;
        }
        match record {
            Record::Injected(Injected::BeginInclude(file)) => {
                begin_times.push(Instant::now());
                if !did_pop {
                    writeln!(out, "{}", style("[BEGIN]").blue().bold())?;
                } else {
                    writeln!(out)?;
                }
                did_pop = false;
                write!(
                    out,
                    "{}{: <60} .. ",
                    "| ".repeat(begin_times.len() - 1),
                    file
                )?;
                flush(out).await?;
            }
            Record::Injected(Injected::EndInclude(file)) => {
                finish_test_file(out, &mut begin_times, &mut did_pop, file)?;
            }
            _ => {}
        }
    }
    begin_times.truncate(1);

    // Use run_multi_async so that `async` and `wait` records are handled correctly.
    if let Err(e) = runner.run_multi_records(records).await {
        if show_all_errors {
            errors.push(e.kind());
            locations.push(e.location());
        } else {
            return Err(e)
                .map_err(|e| anyhow!("{}", e.display(console::colors_enabled())))
                .context(format!(
                    "failed to run `{}`",
                    style(filename.to_string_lossy()).bold()
                ));
        }
    }
    if !errors.is_empty() {
        let e = Err(TestError::new_composite(errors, locations));
        e.map_err(|e| anyhow!("{}", e.display(console::colors_enabled())))
            .context(format!(
                "failed to run `{}`",
                style(filename.to_string_lossy()).bold()
            ))?;
    }

    let duration = begin_times[0].elapsed();

    finish_test_file(
        out,
        &mut begin_times,
        &mut did_pop,
        &filename.to_string_lossy(),
    )?;

    writeln!(out)?;

    Ok(duration)
}

fn finish_test_file<T: io::Write>(
    out: &mut T,
    time_stack: &mut Vec<Instant>,
    did_pop: &mut bool,
    file: &str,
) -> Result<()> {
    let begin_time = time_stack.pop().unwrap();

    if *did_pop {
        // start a new line if the result is not immediately after the item
        write!(
            out,
            "\n{}{} {: <54} .. {} in {} ms",
            "| ".repeat(time_stack.len()),
            style("[END]").blue().bold(),
            file,
            style("[OK]").green().bold(),
            begin_time.elapsed().as_millis()
        )?;
    } else {
        // otherwise, append time to the previous line
        write!(
            out,
            "{} in {} ms",
            style("[OK]").green().bold(),
            begin_time.elapsed().as_millis()
        )?;
    }

    *did_pop = true;

    Ok::<_, anyhow::Error>(())
}

/// What an update does to a record of a test file.
enum Edit<T: ColumnType> {
    /// The record is written anew.
    Replace(Box<Record<T>>),
    /// The line goes right before the record, which keeps its text.
    Prepend(String),
}

/// The line a statement, a query or a system command starts at.
fn record_line<T: ColumnType>(record: &Record<T>) -> Option<u32> {
    match record {
        Record::Statement { loc, .. } | Record::Query { loc, .. } | Record::System { loc, .. } => {
            Some(loc.line())
        }
        _ => None,
    }
}

/// The SQLSTATE of a statement or query that does not parse.
const SYNTAX_ERROR: &str = "42601";

/// Whether `record` expects its statement or query to succeed, and `output` is the error of
/// SQL that does not parse: a typo, which no update turns into the expectation.
fn is_typo<D: AsyncDB>(
    record: &Record<D::ColumnType>,
    output: &RecordOutput<D::ColumnType>,
) -> bool {
    let expects_success = matches!(
        record,
        Record::Statement {
            expected: StatementExpect::Ok | StatementExpect::Count(_) | StatementExpect::Maybe(_),
            ..
        } | Record::Query {
            expected: QueryExpect::Results { .. },
            ..
        }
    );
    let (RecordOutput::Statement {
        error: Some(error), ..
    }
    | RecordOutput::Query {
        error: Some(error), ..
    }) = output
    else {
        return false;
    };
    expects_success
        && error
            .downcast_ref::<D::Error>()
            .and_then(D::error_sql_state)
            .is_some_and(|state| state == SYNTAX_ERROR)
}

fn sqlstate_differs<D: AsyncDB>(
    record: &Record<D::ColumnType>,
    output: &RecordOutput<D::ColumnType>,
) -> bool {
    let (Record::Statement {
        expected: StatementExpect::Error(expected) | StatementExpect::Maybe(expected),
        ..
    }
    | Record::Query {
        expected: QueryExpect::Error(expected),
        ..
    }) = record
    else {
        return false;
    };
    output_sqlstate::<D>(output).is_some_and(|state| expected.sqlstate() != Some(state.as_str()))
}

fn code_only_update<D: AsyncDB>(
    record: &Record<D::ColumnType>,
    output: &RecordOutput<D::ColumnType>,
) -> Option<Option<Record<D::ColumnType>>> {
    let (RecordOutput::Statement {
        error: Some(error), ..
    }
    | RecordOutput::Query {
        error: Some(error), ..
    }) = output
    else {
        return None;
    };
    let mut updated = record.clone();
    let (Record::Statement {
        expected: StatementExpect::Error(expected) | StatementExpect::Maybe(expected),
        ..
    }
    | Record::Query {
        expected: QueryExpect::Error(expected),
        ..
    }) = &mut updated
    else {
        return None;
    };
    if !expected.message().is_match(&error.to_string(), None, false) {
        return None;
    }
    let sqlstate = error
        .downcast_ref::<D::Error>()
        .and_then(D::error_sql_state);
    let Some(with_sqlstate) = expected.with_actual_sqlstate(sqlstate.as_deref()) else {
        return Some(None);
    };
    *expected = with_sqlstate;
    Some(Some(updated))
}

fn output_sqlstate<D: AsyncDB>(output: &RecordOutput<D::ColumnType>) -> Option<String> {
    let (RecordOutput::Statement {
        error: Some(error), ..
    }
    | RecordOutput::Query {
        error: Some(error), ..
    }) = output
    else {
        return None;
    };
    error
        .downcast_ref::<D::Error>()
        .and_then(D::error_sql_state)
}

/// The test file `text` with each record `edits` names by its line edited, keeping the
/// empty lines after a replaced record, as many as its new text needs at least. With `reformat`
/// every record is written anew; otherwise the rest keeps its text.
fn rewrite<T: ColumnType>(
    text: &str,
    name: &str,
    edits: &HashMap<u32, Edit<T>>,
    reformat: bool,
) -> Result<String> {
    let records =
        sqllogictest::parse_with_spans::<T>(text, name).map_err(|e| anyhow!("{:?}", e))?;
    let lines = text.split_inclusive('\n').collect_vec();
    let mut out = String::with_capacity(text.len());
    let mut written = 0;
    let mut records = records.into_iter().peekable();
    while let Some((record, span)) = records.next() {
        let edit = record_line(&record).and_then(|line| edits.get(&line));
        if reformat {
            match edit {
                Some(Edit::Replace(new)) => writeln!(out, "{new}")?,
                _ => writeln!(out, "{record}")?,
            }
            continue;
        }
        let Some(edit) = edit else {
            continue;
        };
        out.extend(lines[written..span.start].iter().copied());
        written = span.start;
        match edit {
            Edit::Prepend(line) => writeln!(out, "{line}")?,
            Edit::Replace(new) => {
                let mut empty = lines[span.clone()]
                    .iter()
                    .rev()
                    .take_while(|line| matches!(**line, "\n" | "\r\n"))
                    .count();
                let mut end = span.end;
                while let Some((Record::Newline, next)) = records.peek() {
                    empty += 1;
                    end = next.end;
                    records.next();
                }
                let new = new.to_string();
                let body = new.trim_end_matches('\n');
                writeln!(out, "{body}")?;
                if end < lines.len() {
                    out.push_str(&"\n".repeat(empty.max(new.len() - body.len())));
                }
                written = end;
            }
        }
    }
    if reformat {
        out.truncate(out.trim_end_matches('\n').len());
        if !out.is_empty() {
            out.push('\n');
        }
    } else {
        out.extend(lines[written..].iter().copied());
    }
    Ok(out)
}

/// Runs a test file the way a test run does, then rewrites, in it and in the files it
/// includes, the statements, queries and system commands whose outcome fails their
/// expectation, as `update_mode` says; the modes that reformat write every record anew.
/// `per_run_values` differ on every run, like the database a parallel run creates: no
/// expectation it writes pins them.
async fn update_test_file<T: io::Write, M: MakeConnection>(
    out: &mut T,
    runner: &mut Runner<M::Conn, M>,
    filename: impl AsRef<Path>,
    update_mode: &UpdateMode,
    mut per_run_values: Vec<String>,
) -> Result<()>
where
    M::Conn: Send + 'static,
{
    let filename = filename.as_ref();
    let name = filename.to_string_lossy().into_owned();
    let records = tokio::task::block_in_place(|| {
        sqllogictest::parse_file(filename).map_err(|e| anyhow!("{:?}", e))
    })
    .context("failed to parse sqllogictest file")?;

    write!(out, "{name: <60} .. ")?;
    flush(out).await?;
    let mut begin_times = vec![Instant::now()];

    let reformat = matches!(
        update_mode,
        UpdateMode::Format | UpdateMode::OverrideWithFormat
    );
    let mut outcomes: HashMap<usize, Vec<_>> = HashMap::new();
    let mut runs: HashMap<usize, usize> = HashMap::new();
    if *update_mode != UpdateMode::Format {
        runner
            .run_multi_records_reporting(records.clone(), |outcome| {
                *runs.entry(outcome.index).or_default() += 1;
                if reformat
                    || outcome.error.is_some()
                    || records
                        .get(outcome.index)
                        .is_some_and(|record| sqlstate_differs::<M::Conn>(record, &outcome.output))
                {
                    outcomes.entry(outcome.index).or_default().push(outcome);
                }
                Ok(())
            })
            .await
            .map_err(|e| anyhow!("{}", e.display(console::colors_enabled())))
            .context(format!("failed to run `{}`", style(&name).bold()))?;
    }
    per_run_values.extend(runner.per_run_values());

    let mut files = vec![name.clone()];
    let mut edits: HashMap<String, HashMap<u32, Edit<_>>> = HashMap::new();
    let mut left = vec![];
    for (index, record) in records.iter().enumerate() {
        if let Record::Injected(Injected::BeginInclude(file)) = record {
            files.push(file.clone());
        }
        let Some(record_outcomes) = outcomes.remove(&index) else {
            continue;
        };
        let errors = record_outcomes
            .iter()
            .filter_map(|outcome| outcome.error.clone())
            .collect_vec();
        let (Record::Statement { loc, .. }
        | Record::Query { loc, .. }
        | Record::System { loc, .. }) = record
        else {
            left.extend(errors);
            continue;
        };
        let edit = match update_mode {
            UpdateMode::SkipFailed { label, reason } => {
                Some(Edit::Prepend(format!("skipif {label} # {reason}")))
            }
            _ => {
                let every_run = record_outcomes.len() == runs[&index];
                let new_texts = record_outcomes
                    .into_iter()
                    .map(|outcome| {
                        if is_typo::<M::Conn>(record, &outcome.output) {
                            return None;
                        }
                        if let Some(update) = code_only_update::<M::Conn>(record, &outcome.output) {
                            return update;
                        }
                        let sqlstate = output_sqlstate::<M::Conn>(&outcome.output);
                        update_record_with_output(
                            record,
                            &outcome.output.ignoring(&per_run_values),
                            sqlstate.as_deref(),
                            "\t",
                            default_validator,
                            trim_normalizer,
                            default_column_validator,
                            update_mode,
                        )
                        .filter(|new| reformat || new != record)
                    })
                    .collect_vec();
                if every_run && new_texts.iter().all_equal() {
                    new_texts
                        .into_iter()
                        .next()
                        .flatten()
                        .map(|new| Edit::Replace(Box::new(new)))
                } else {
                    None
                }
            }
        };
        match edit {
            Some(edit) => {
                edits
                    .entry(loc.file().to_owned())
                    .or_default()
                    .insert(loc.line(), edit);
            }
            None => left.extend(errors),
        }
    }

    for file in files.into_iter().unique() {
        let edits = edits.remove(&file).unwrap_or_default();
        if !reformat && edits.is_empty() {
            continue;
        }
        let text = fs_err::read_to_string(&file)?;
        let rewritten = rewrite(&text, &file, &edits, reformat)
            .with_context(|| format!("failed to rewrite `{file}`"))?;
        if rewritten != text {
            fs_err::write(&file, rewritten)?;
        }
    }

    if !left.is_empty() {
        let errors = left
            .iter()
            .map(|error| error.display(console::colors_enabled()).to_string())
            .join("\n");
        return Err(anyhow!("{errors}")).context(format!(
            "failed to update `{}`: these records fail and are left as they are",
            style(&name).bold()
        ));
    }
    finish_test_file(out, &mut begin_times, &mut false, &name)?;
    writeln!(out)?;
    Ok(())
}

#[easy_ext::ext]
impl<T: AsRef<str>> T {
    /// Normalize the path to the test case name.
    pub fn to_test_case_name(&self) -> String {
        self.as_ref().replace([' ', '.', '-', '/'], "_")
    }
}

#[cfg(test)]
mod tests {
    use sqllogictest::{DBOutput, DefaultColumnType};

    use super::*;

    #[test]
    fn a_database_name_is_lower_case_as_unquoted_sql_folds_it() {
        let name = test_db_name("after_BEGIN_test".to_string());
        assert!(name.starts_with("after_begin_test_"), "{name}");
        assert_eq!(name, name.to_lowercase());
    }

    #[test]
    fn a_database_name_no_unquoted_identifier_can_spell_is_quoted() {
        for (file, prefix) in [
            ("copy/csv/14512.test", "14512_test_"),
            ("fuzzer/C_C++_API.test", "c_c++_api_test_"),
        ] {
            let databases = test_db_names(vec![PathBuf::from(file)], false).unwrap();
            let name = &databases[0].0;
            assert!(name.starts_with(prefix), "{name}");
            for engine in [EngineConfig::Postgres, EngineConfig::PostgresExtended] {
                assert_eq!(quote_identifier(&engine, name), format!("\"{name}\""));
            }
            assert_eq!(
                quote_identifier(&EngineConfig::MySql, name),
                format!("`{name}`")
            );
        }
    }

    #[test]
    fn a_quoted_identifier_doubles_its_quote_character() {
        assert_eq!(
            quote_identifier(&EngineConfig::Postgres, "a\"b`c"),
            "\"a\"\"b`c\""
        );
        assert_eq!(
            quote_identifier(&EngineConfig::MySql, "a\"b`c"),
            "`a\"b``c`"
        );
    }

    /// Answers `select <value>` with the column `v` holding `value`, `fail <message>` with
    /// that error, and `syntax <message>` with that error of SQL that does not parse.
    struct FakeDB;

    #[derive(Debug)]
    struct FakeDBError {
        message: String,
        sql_state: Option<String>,
    }

    impl std::fmt::Display for FakeDBError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.message)
        }
    }

    impl std::error::Error for FakeDBError {}

    impl sqllogictest::DB for FakeDB {
        type Error = FakeDBError;
        type ColumnType = DefaultColumnType;

        fn run(&mut self, sql: &str) -> Result<DBOutput<DefaultColumnType>, FakeDBError> {
            let error = |message: &str, sql_state: Option<&str>| FakeDBError {
                message: message.to_string(),
                sql_state: sql_state.map(str::to_string),
            };
            if let Some(message) = sql.strip_prefix("fail ") {
                return Err(error(message, None));
            }
            if let Some(message) = sql.strip_prefix("syntax ") {
                return Err(error(message, Some(SYNTAX_ERROR)));
            }
            let value = sql.strip_prefix("select ").unwrap();
            Ok(DBOutput::Rows {
                types: vec![DefaultColumnType::Any],
                rows: vec![vec!["v".to_string()], vec![value.to_string()]],
            })
        }

        fn error_sql_state(err: &FakeDBError) -> Option<String> {
            err.sql_state.clone()
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_test_file_rewrites_the_failed_records_of_a_file_and_its_includes() {
        let dir = tempfile::tempdir().unwrap();
        let main = dir.path().join("main.slt");
        let included = dir.path().join("included.slt");
        fs_err::write(
            &main,
            "\
statement ok
select ok

include included.slt

query II
select db_x1y2/a.parquet
----
v
old


statement ok
fail now
",
        )
        .unwrap();
        fs_err::write(
            &included,
            "\
query  rowsort
select 1
----
v
1

query
select 2
----
v
3
",
        )
        .unwrap();
        let mut runner = Runner::new(|_, _, _, _, _| async { Ok(FakeDB) });
        let database = vec!["db_x1y2".to_string()];
        update_test_file(
            &mut vec![],
            &mut runner,
            &main,
            &UpdateMode::Override,
            database,
        )
        .await
        .unwrap();
        assert_eq!(
            fs_err::read_to_string(&main).unwrap(),
            "\
statement ok
select ok

include included.slt

query
select db_x1y2/a.parquet
----
v
<slt:ignore>/a.parquet


statement error
fail now
----
now
"
        );
        assert_eq!(
            fs_err::read_to_string(&included).unwrap(),
            "\
query  rowsort
select 1
----
v
1

query
select 2
----
v
2
"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_test_file_rewrites_a_record_of_a_loop_only_when_every_run_agrees() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("loop.slt");
        fs_err::write(
            &file,
            "\
control substitution on

loop i 0 2
query
select same
----
v
old

query
select ${i}
----
v
0

endloop
",
        )
        .unwrap();
        let mut runner = Runner::new(|_, _, _, _, _| async { Ok(FakeDB) });
        let error = update_test_file(
            &mut vec![],
            &mut runner,
            &file,
            &UpdateMode::Override,
            vec![],
        )
        .await
        .unwrap_err();
        let error = format!("{error:#}");
        assert!(
            error.contains("left as they are") && error.contains("[SQL] select 1"),
            "{error}"
        );
        assert_eq!(
            fs_err::read_to_string(&file).unwrap(),
            "\
control substitution on

loop i 0 2
query
select same
----
v
same

query
select ${i}
----
v
0

endloop
"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_test_file_fails_on_a_record_it_cannot_rewrite() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("system.slt");
        let text = "system ok\nexit 3\n\nquery\nselect 2\n----\nv\n3\n";
        fs_err::write(&file, text).unwrap();
        let mut runner = Runner::new(|_, _, _, _, _| async { Ok(FakeDB) });
        let error = update_test_file(
            &mut vec![],
            &mut runner,
            &file,
            &UpdateMode::Override,
            vec![],
        )
        .await
        .unwrap_err();
        assert!(format!("{error:?}").contains("left as they are"));
        assert_eq!(
            fs_err::read_to_string(&file).unwrap(),
            text.replace("v\n3", "v\n2")
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_test_file_does_not_take_a_typo_for_an_expected_error() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("typo.slt");
        let text = "\
statement ok
syntax error at or near \"SELEC\"

statement maybe conflict
syntax error at or near \"SELEX\"

query
syntax error at or near \"FORM\"
----
v
1

statement error
syntax error at or near \"WHERE\"
----
old
";
        fs_err::write(&file, text).unwrap();
        let mut runner = Runner::new(|_, _, _, _, _| async { Ok(FakeDB) });
        let error = update_test_file(
            &mut vec![],
            &mut runner,
            &file,
            &UpdateMode::Override,
            vec![],
        )
        .await
        .unwrap_err();
        let error = format!("{error:?}");
        assert!(error.contains("SELEC") && error.contains("SELEX") && error.contains("FORM"));
        assert_eq!(
            fs_err::read_to_string(&file).unwrap(),
            text.replace("\nold\n", "\nerror at or near \"WHERE\"\n")
                .replace(
                    "statement error\nsyntax error at or near \"WHERE\"",
                    "statement error (42601)\nsyntax error at or near \"WHERE\""
                )
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_test_file_writes_the_sqlstate_into_a_passing_error_record() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("sqlstate.slt");
        let text = "\
statement error
syntax error at or near \"WHERE\"

query error at or near
syntax error at or near \"FROM\"

statement error (42601)
syntax error at or near \"GROUP\"

statement error
fail without a state

statement error table db_\\w+\\.t does not exist
syntax table db_x1y2.t does not exist
";
        fs_err::write(&file, text).unwrap();
        let mut runner = Runner::new(|_, _, _, _, _| async { Ok(FakeDB) });
        update_test_file(
            &mut vec![],
            &mut runner,
            &file,
            &UpdateMode::Override,
            vec!["db_x1y2".to_string()],
        )
        .await
        .unwrap();
        assert_eq!(
            fs_err::read_to_string(&file).unwrap(),
            text.replacen("statement error\n", "statement error (42601)\n", 1)
                .replace("query error at or near", "query error (42601) at or near")
                .replace("statement error table", "statement error (42601) table")
        );
    }

    fn replace(line: u32, record: &str) -> (u32, Edit<DefaultColumnType>) {
        let mut records = sqllogictest::parse(record).unwrap();
        (line, Edit::Replace(Box::new(records.remove(0))))
    }

    fn rewritten(
        text: &str,
        edits: impl IntoIterator<Item = (u32, Edit<DefaultColumnType>)>,
    ) -> String {
        rewrite(text, "test.slt", &edits.into_iter().collect(), false).unwrap()
    }

    const FILE: &str = "\
# a comment  with  spaces\x20\x20\n\
connection default\n\
statement ok\n\
CREATE TABLE t (a INT)\n\
\n\
\n\
query ok retry 3 backoff 1500ms\n\
SELECT   a\n\
FROM t\n\
----\n\
a\n\
1\n\
\n\
\x20\x20\x20\n\
statement error\n\
SELECT 1/0\n\
----\n\
db error: ERROR: old\n\
\n\
\n\
statement ok\n\
DROP TABLE t\n";

    #[test]
    fn rewrite_keeps_every_record_it_does_not_edit() {
        assert_eq!(rewritten(FILE, []), FILE);
        assert_eq!(
            rewritten(
                FILE,
                [replace(
                    15,
                    "statement error\nSELECT 1/0\n----\ndb error: ERROR: new\n"
                )]
            ),
            FILE.replace("ERROR: old", "ERROR: new")
        );
    }

    #[test]
    fn rewrite_keeps_the_empty_lines_after_a_record() {
        let error = "statement error\nCREATE TABLE t (a INT)\n----\ndb error: ERROR: exists\n";
        assert_eq!(
            rewritten(FILE, [replace(3, error)]),
            FILE.replace(
                "statement ok\nCREATE TABLE t (a INT)\n",
                "statement error\nCREATE TABLE t (a INT)\n----\ndb error: ERROR: exists\n"
            )
        );
        assert_eq!(
            rewritten(FILE, [replace(15, "statement ok\nSELECT 1/0\n")]),
            FILE.replace(
                "statement error\nSELECT 1/0\n----\ndb error: ERROR: old\n",
                "statement ok\nSELECT 1/0\n"
            )
        );
    }

    #[test]
    fn rewrite_ends_an_error_block_with_two_empty_lines() {
        assert_eq!(
            rewritten(
                "statement ok\nSELECT 1\n\nquery\nSELECT 2\n----\n?column?\n2\n",
                [replace(1, "statement error\nSELECT 1\n----\ndb error: ERROR: no\n")]
            ),
            "statement error\nSELECT 1\n----\ndb error: ERROR: no\n\n\nquery\nSELECT 2\n----\n?column?\n2\n"
        );
    }

    #[test]
    fn rewrite_ends_the_file_with_one_newline() {
        assert_eq!(
            rewritten(
                "statement ok\nSELECT 1\n\nstatement ok\nSELECT 2\n\n\n",
                [replace(
                    4,
                    "statement error\nSELECT 2\n----\ndb error: ERROR: no\n"
                )]
            ),
            "statement ok\nSELECT 1\n\nstatement error\nSELECT 2\n----\ndb error: ERROR: no\n"
        );
        assert_eq!(
            rewritten(
                "statement ok\nSELECT 1",
                [replace(1, "statement count 1\nSELECT 1\n")]
            ),
            "statement count 1\nSELECT 1\n"
        );
    }

    #[test]
    fn rewrite_prepends_a_line_to_a_record() {
        assert_eq!(
            rewritten(
                "onlyif serenedb\nconnection other\nstatement ok\nSELECT 1\n",
                [(3, Edit::Prepend("skipif serenedb # reason".to_string()))]
            ),
            "onlyif serenedb\nconnection other\nskipif serenedb # reason\nstatement ok\nSELECT 1\n"
        );
    }

    #[test]
    fn rewrite_reformats_every_record() {
        let edits = [replace(
            15,
            "statement error\nSELECT 1/0\n----\ndb error: ERROR: new\n",
        )];
        assert_eq!(
            rewrite(FILE, "test.slt", &edits.into_iter().collect(), true).unwrap(),
            "\
# a comment  with  spaces\n\
connection default\n\
statement ok\n\
CREATE TABLE t (a INT)\n\
\n\
\n\
query ?? retry 3 backoff 1s500ms\n\
SELECT   a\n\
FROM t\n\
----\n\
a\n\
1\n\
\n\
statement error\n\
SELECT 1/0\n\
----\n\
db error: ERROR: new\n\
\n\
\n\
statement ok\n\
DROP TABLE t\n"
        );
    }

    async fn updated(text: &str, update_mode: UpdateMode) -> String {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("modes.slt");
        fs_err::write(&file, text).unwrap();
        let mut runner = Runner::new(|_, _, _, _, _| async { Ok(FakeDB) });
        update_test_file(&mut vec![], &mut runner, &file, &update_mode, vec![])
            .await
            .unwrap();
        fs_err::read_to_string(&file).unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_test_file_puts_a_skipif_before_each_failed_record() {
        let text =
            "statement ok\nselect 1\n\nquery\nselect 2\n----\nv\n3\n\nstatement ok\nfail no\n";
        let skip_failed = UpdateMode::SkipFailed {
            label: "serenedb".to_string(),
            reason: "not yet".to_string(),
        };
        assert_eq!(
            updated(text, skip_failed).await,
            text.replace("\nquery", "\nskipif serenedb # not yet\nquery")
                .replace(
                    "\nstatement ok\nfail",
                    "\nskipif serenedb # not yet\nstatement ok\nfail"
                )
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_test_file_writes_every_record_anew_in_the_modes_that_reformat() {
        let text = "\
query   II
select 1
----
v
1


statement  error
fail no
----
no


\x20
statement   ok
select 2
";
        assert_eq!(
            updated(text, UpdateMode::Format).await,
            "query II\nselect 1\n----\nv\n1\n\n\nstatement error\nfail no\n----\nno\n\n\nstatement ok\nselect 2\n"
        );
        assert_eq!(
            updated(text, UpdateMode::OverrideWithFormat).await,
            "query\nselect 1\n----\nv\n1\n\n\nstatement error\nfail no\n----\nno\n\n\nstatement ok\nselect 2\n"
        );
    }

    #[test]
    fn a_pattern_that_matches_no_file_fails() {
        let dir = tempfile::tempdir().unwrap();
        fs_err::create_dir(dir.path().join("sub.slt")).unwrap();
        fs_err::write(dir.path().join("a.slt"), "").unwrap();
        let pattern = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        assert_eq!(
            test_files(vec![pattern("*.slt"), pattern("a.slt")], None, None).unwrap(),
            [dir.path().join("a.slt")]
        );
        for missing in ["b.slt", "sub.slt"] {
            assert_eq!(
                test_files(vec![pattern("*.slt"), pattern(missing)], None, None)
                    .unwrap_err()
                    .to_string(),
                format!("no test file matches \"{}\"", pattern(missing))
            );
        }
        let skip = Regex::new(r"a\.slt$").unwrap();
        assert!(test_files(vec![pattern("a.slt")], Some(&skip), None)
            .unwrap()
            .is_empty());
    }
}
