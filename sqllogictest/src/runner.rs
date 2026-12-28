//! Sqllogictest runner.

use futures::executor::block_on;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::{Debug, Display};
use std::ops::Range;
use std::path::Path;
use std::process::{Command, ExitStatus, Output};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use std::vec;

use async_trait::async_trait;
use itertools::Itertools;

// Only for testing
#[cfg(any(test, feature = "testing"))]
fn block_on_tokio<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime")
        .block_on(fut)
}
use md5::Digest;
use owo_colors::OwoColorize;
use similar::{Change, ChangeTag, TextDiff};
use tempfile::TempDir;

use crate::duckdb_compare;
use crate::parser::*;
use crate::substitution::Substitution;
use crate::{ColumnType, Connection as ConnectionName, Connections, MakeConnection, ValueClass};

/// Type-erased error type.
type AnyError = Arc<dyn std::error::Error + Send + Sync>;

/// Internal result type for query execution.
enum QueryResult<T: ColumnType> {
    Rows {
        types: Vec<T>,
        rows: Vec<Vec<String>>,
    },
    StatementComplete(u64),
    Skipped,
    Err(AnyError),
}

/// Output of a record.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum RecordOutput<T: ColumnType> {
    /// No output. Occurs when the record is skipped or not a `query`, `statement`, or `system`
    /// command.
    Nothing,
    /// The output of a `query`.
    Query {
        types: Vec<T>,
        rows: Vec<Vec<String>>, // inner vector - columns items
        error: Option<AnyError>,
    },
    /// The output of a `statement`.
    Statement { count: u64, error: Option<AnyError> },
    /// The output of a `system` command.
    #[non_exhaustive]
    System {
        stdout: Option<String>,
        error: Option<AnyError>,
    },
    /// The output of a `let` record.
    #[non_exhaustive]
    Let {
        /// The values from the query result (if successful).
        values: Vec<String>,
        error: Option<LetError>,
    },
}

impl<T: ColumnType> RecordOutput<T> {
    /// Replaces every occurrence of `values` in the rows, the output and the error with
    /// `<slt:ignore>`, so an expectation written from the output holds whatever they are.
    pub fn ignoring(self, values: &[String]) -> Self {
        let mut values = values.iter().filter(|v| !v.is_empty()).collect_vec();
        values.sort_by_key(|v| std::cmp::Reverse(v.len()));
        let ignore = |text: String| {
            values.iter().fold(text, |text, value| {
                text.replace(value.as_str(), IGNORE_MARKER)
            })
        };
        let ignore_error = |error: Option<AnyError>| {
            error.map(|error| Arc::new(IgnoringError(ignore(error.to_string()))) as AnyError)
        };
        match self {
            RecordOutput::Query { types, rows, error } => RecordOutput::Query {
                types,
                rows: rows
                    .into_iter()
                    .map(|row| row.into_iter().map(ignore).collect())
                    .collect(),
                error: ignore_error(error),
            },
            RecordOutput::Statement { count, error } => RecordOutput::Statement {
                count,
                error: ignore_error(error),
            },
            RecordOutput::System { stdout, error } => RecordOutput::System {
                stdout: stdout.map(ignore),
                error: ignore_error(error),
            },
            output @ (RecordOutput::Nothing | RecordOutput::Let { .. }) => output,
        }
    }
}

/// An error whose message had values replaced with `<slt:ignore>`.
#[derive(thiserror::Error, Debug)]
#[error("{0}")]
struct IgnoringError(String);

/// Error type for `let` record execution.
#[derive(thiserror::Error, Debug, Clone)]
#[non_exhaustive]
pub enum LetError {
    #[error("{0}")]
    Fail(AnyError),
    #[error("expected 1 row, got {actual}")]
    RowCountMismatch { actual: usize },
    #[error("expected {expected} columns, got {actual}")]
    ColumnCountMismatch { expected: usize, actual: usize },
}

#[non_exhaustive]
pub enum DBOutput<T: ColumnType> {
    Rows {
        types: Vec<T>,
        rows: Vec<Vec<String>>,
    },
    /// A statement in the query has completed.
    ///
    /// The number of rows modified or selected is returned.
    ///
    /// If the test case doesn't specify `statement count <n>`, the number is simply ignored.
    StatementComplete(u64),
}

/// The async database to be tested.
#[async_trait]
pub trait AsyncDB {
    /// The error type of SQL execution.
    type Error: std::error::Error + Send + Sync + 'static;
    /// The type of result columns
    type ColumnType: ColumnType;

    /// Async run a SQL query and return the output.
    async fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>, Self::Error>;

    /// Shutdown the connection gracefully.
    async fn shutdown(&mut self);

    /// Engine name of current database.
    fn engine_name(&self) -> &str {
        ""
    }

    /// [`Runner`] calls this function to perform sleep.
    ///
    /// The default implementation is `std::thread::sleep`, which is universal to any async runtime
    /// but would block the current thread. If you are running in tokio runtime, you should override
    /// this by `tokio::time::sleep`.
    async fn sleep(dur: Duration) {
        std::thread::sleep(dur);
    }

    /// [`Runner`] calls this function to run a system command.
    ///
    /// The default implementation is `std::process::Command::output`, which is universal to any
    /// async runtime but would block the current thread. If you are running in tokio runtime, you
    /// should override this by `tokio::process::Command::output`.
    async fn run_command(mut command: Command) -> std::io::Result<std::process::Output> {
        command.output()
    }

    /// Extract the SQL state from the error.
    fn error_sql_state(_err: &Self::Error) -> Option<String> {
        None
    }

    fn reports_sql_state(&self) -> bool {
        false
    }

    fn is_closed(&self) -> bool {
        false
    }

    fn describe<'a>(
        &'a mut self,
        _sql: &'a str,
    ) -> futures::future::BoxFuture<'a, Option<Vec<Self::ColumnType>>> {
        Box::pin(std::future::ready(None))
    }
}

/// The database to be tested.
pub trait DB {
    /// The error type of SQL execution.
    type Error: std::error::Error + Send + Sync + 'static;
    /// The type of result columns
    type ColumnType: ColumnType;

    /// Run a SQL query and return the output.
    fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>, Self::Error>;

    /// Shutdown the connection gracefully.
    fn shutdown(&mut self) {}

    /// Engine name of current database.
    fn engine_name(&self) -> &str {
        ""
    }

    /// Extract the SQL state from the error.
    fn error_sql_state(_err: &Self::Error) -> Option<String> {
        None
    }

    fn reports_sql_state(&self) -> bool {
        false
    }

    fn is_closed(&self) -> bool {
        false
    }
}

/// Compat-layer for the new AsyncDB and DB trait
#[async_trait]
impl<D> AsyncDB for D
where
    D: DB + Send,
{
    type Error = D::Error;
    type ColumnType = D::ColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>, Self::Error> {
        D::run(self, sql)
    }

    async fn shutdown(&mut self) {
        D::shutdown(self);
    }

    fn engine_name(&self) -> &str {
        D::engine_name(self)
    }

    fn error_sql_state(err: &Self::Error) -> Option<String> {
        D::error_sql_state(err)
    }

    fn reports_sql_state(&self) -> bool {
        D::reports_sql_state(self)
    }

    fn is_closed(&self) -> bool {
        D::is_closed(self)
    }
}

/// The error type for running sqllogictest.
///
/// For colored error message, use `self.display()`.
#[derive(thiserror::Error, Clone)]
#[error("{kind}\nat {loc}\n")]
pub struct TestError {
    kind: Box<TestErrorKind>,
    loc: Location,
}

impl TestError {
    pub fn display(&self, colorize: bool) -> TestErrorDisplay<'_> {
        TestErrorDisplay {
            err: self,
            colorize,
        }
    }
    pub fn new_composite(reasons: Vec<TestErrorKind>, locations: Vec<Location>) -> TestError {
        assert!(reasons.len() == locations.len());
        assert!(!locations.is_empty());

        let mut chain: Option<Arc<Location>> = None;

        for mut loc in locations.into_iter().rev() {
            if let Some(parent) = chain {
                loc.add_next_location(parent);
            }
            chain = Some(Arc::new(loc));
        }

        TestError {
            kind: Box::new(TestErrorKind::CompositeMismatch { kinds: reasons }),
            loc: Arc::as_ref(chain.as_ref().expect("Locations are not empty")).clone(),
        }
    }
}

/// Overrides the `Display` implementation of [`TestError`] to support controlling colorization.
pub struct TestErrorDisplay<'a> {
    err: &'a TestError,
    colorize: bool,
}

impl Display for TestErrorDisplay<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}\nat {}\n",
            self.err.kind.display(self.colorize),
            self.err.loc
        )
    }
}

/// For colored error message, use `self.display()`.
#[derive(Clone, Debug, thiserror::Error)]
pub struct ParallelTestError {
    errors: Vec<TestError>,
}

impl Display for ParallelTestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "parallel test failed")?;
        write!(f, "Caused by:")?;
        for i in &self.errors {
            writeln!(f, "{i}")?;
        }
        Ok(())
    }
}

/// Overrides the `Display` implementation of [`ParallelTestError`] to support controlling
/// colorization.
pub struct ParallelTestErrorDisplay<'a> {
    err: &'a ParallelTestError,
    colorize: bool,
}

impl Display for ParallelTestErrorDisplay<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "parallel test failed")?;
        write!(f, "Caused by:")?;
        for i in &self.err.errors {
            writeln!(f, "{}", i.display(self.colorize))?;
        }
        Ok(())
    }
}

impl ParallelTestError {
    pub fn display(&self, colorize: bool) -> ParallelTestErrorDisplay<'_> {
        ParallelTestErrorDisplay {
            err: self,
            colorize,
        }
    }
}

impl std::fmt::Debug for TestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

impl TestError {
    /// Returns the corresponding [`TestErrorKind`] for this error.
    pub fn kind(&self) -> TestErrorKind {
        *self.kind.clone()
    }

    /// Returns the location from which the error originated.
    pub fn location(&self) -> Location {
        self.loc.clone()
    }
}

#[derive(Debug, Clone)]
pub enum RecordKind {
    Statement,
    Query,
}

impl std::fmt::Display for RecordKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecordKind::Statement => write!(f, "statement"),
            RecordKind::Query => write!(f, "query"),
        }
    }
}

/// The error kind for running sqllogictest.
///
/// For colored error message, use `self.display()`.
#[derive(thiserror::Error, Debug, Clone)]
#[non_exhaustive]
pub enum TestErrorKind {
    #[error("parse error: {0}")]
    ParseError(ParseErrorKind),
    #[error("{kind} is expected to fail, but actually succeed:\n[SQL] {sql}")]
    Ok { sql: String, kind: RecordKind },
    #[error("{kind} failed: {err}\n[SQL] {sql}")]
    Fail {
        sql: String,
        err: AnyError,
        kind: RecordKind,
    },
    #[error("system command failed: {err}\n[CMD] {command}")]
    SystemFail { command: String, err: AnyError },
    #[error(
        "system command stdout mismatch:\n[command] {command}\n[Diff] (-expected|+actual)\n{}",
        line_diff(.expected_stdout, .actual_stdout, false)
    )]
    SystemStdoutMismatch {
        command: String,
        expected_stdout: String,
        actual_stdout: String,
    },
    // Remember to also update [`TestErrorKindDisplay`] if this message is changed.
    #[error("{kind} is expected to fail with error:\n\t{expected_err}\nbut got error:\n\t{}{err}\n[SQL] {sql}", .actual_sqlstate.as_ref().map(|s| format!("(sqlstate {s}) ")).unwrap_or_default())]
    ErrorMismatch {
        sql: String,
        err: AnyError,
        expected_err: String,
        kind: RecordKind,
        /// The actual SQL state when the expected error was a SqlState type
        actual_sqlstate: Option<String>,
    },
    #[error("statement is expected to affect {expected} rows, but actually {actual}\n[SQL] {sql}")]
    StatementResultMismatch {
        sql: String,
        expected: u64,
        actual: String,
    },
    // Remember to also update [`TestErrorKindDisplay`] if this message is changed.
    #[error(
        "query result mismatch:\n[SQL] {sql}\n[Diff] (-expected|+actual)\n{}",
        line_diff(.expected, .actual, false)
    )]
    QueryResultMismatch {
        sql: String,
        expected: String,
        actual: String,
    },
    #[error(
        "query columns mismatch:\n[SQL] {sql}\n{}",
        format_column_diff(expected, actual, false)
    )]
    QueryResultColumnsMismatch {
        sql: String,
        expected: String,
        actual: String,
    },
    #[error(
        "Multiple record mismatches ({} errors)\n{}\n",
        kinds.len(),
        kinds.iter().format("\n\n")
    )]
    CompositeMismatch { kinds: Vec<TestErrorKind> },
    #[error("retry configuration substitution failed: {variable}\n{err}")]
    RetrySubstitutionFailure { variable: String, err: AnyError },
    #[error("let failed: {err}\n[SQL] {sql}")]
    LetFail { sql: String, err: LetError },
    #[error(
        "query result differs from the rows stored under label {label}:\n[SQL] {sql}\n[Diff] (-stored|+actual)\n{}",
        line_diff(.expected, .actual, false)
    )]
    LabelMismatch {
        sql: String,
        label: String,
        expected: String,
        actual: String,
    },
    #[error("reset label {label}: no query stored rows under it")]
    UnknownLabel { label: String },
    #[error("{reason}")]
    ConditionFail { reason: String },
    #[error("{reason}")]
    LoopFail { reason: String },
    #[error("cannot read the expected results {path}: {reason}\n[SQL] {sql}")]
    ResultFileFail {
        sql: String,
        path: String,
        reason: String,
    },
}

impl From<ParseError> for TestError {
    fn from(e: ParseError) -> Self {
        TestError {
            kind: TestErrorKind::ParseError(e.kind()).into(),
            loc: e.location(),
        }
    }
}

impl TestErrorKind {
    fn at(self, loc: Location) -> TestError {
        TestError {
            kind: self.into(),
            loc,
        }
    }

    pub fn display(&self, colorize: bool) -> TestErrorKindDisplay<'_> {
        TestErrorKindDisplay {
            error: self,
            colorize,
        }
    }
}

/// Overrides the `Display` implementation of [`TestErrorKind`] to support controlling colorization.
pub struct TestErrorKindDisplay<'a> {
    error: &'a TestErrorKind,
    colorize: bool,
}

impl Display for TestErrorKindDisplay<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if !self.colorize {
            return write!(f, "{}", self.error);
        }
        match self.error {
            TestErrorKind::ErrorMismatch {
                sql,
                err,
                expected_err,
                kind,
                actual_sqlstate,
            } => {
                write!(
                    f,
                    "{kind} is expected to fail with error:\n\t{}\nbut got error:\n\t{}{}\n[SQL] {sql}",
                    expected_err.bright_green(),
                    actual_sqlstate.as_ref().map(|s| format!("(sqlstate {s}) ")).unwrap_or_default(),
                    err.bright_red(),
                )
            }
            TestErrorKind::QueryResultMismatch {
                sql,
                expected,
                actual,
            } => write!(
                f,
                "query result mismatch:\n[SQL] {sql}\n[Diff] ({}|{})\n{}",
                "-expected".bright_red(),
                "+actual".bright_green(),
                line_diff(expected, actual, true)
            ),
            TestErrorKind::QueryResultColumnsMismatch {
                sql,
                expected,
                actual,
            } => {
                write!(
                    f,
                    "query columns mismatch:\n[SQL] {sql}\n{}",
                    format_column_diff(expected, actual, true)
                )
            }
            TestErrorKind::LabelMismatch {
                sql,
                label,
                expected,
                actual,
            } => write!(
                f,
                "query result differs from the rows stored under label {label}:\n[SQL] {sql}\n[Diff] ({}|{})\n{}",
                "-stored".bright_red(),
                "+actual".bright_green(),
                line_diff(expected, actual, true)
            ),
            TestErrorKind::SystemStdoutMismatch {
                command,
                expected_stdout,
                actual_stdout,
            } => {
                write!(
                    f,
                    "system command stdout mismatch:\n[command] {command}\n[Diff] (-expected|+actual)\n{}",
                    line_diff(expected_stdout, actual_stdout, true)
                )
            }
            TestErrorKind::CompositeMismatch { kinds } => {
                writeln!(f, "Multiple record mismatches ({} errors)", kinds.len())?;
                // ("Multiple record mismatches ({} errors)", kinds.len());
                let mut first = true;
                for x in kinds {
                    if !first {
                        write!(f, "\n\n")?;
                    }
                    first = false;
                    write!(f, "{}", x.display(self.colorize))?;
                }
                writeln!(f)
            }
            _ => write!(f, "{}", self.error),
        }
    }
}

const DIFF_TIMEOUT: Duration = Duration::from_secs(1);
const DIFF_LINES: usize = 1000;

fn line_diff(expected: &str, actual: &str, colorize: bool) -> String {
    let diff = TextDiff::configure()
        .timeout(DIFF_TIMEOUT)
        .diff_lines(expected, actual);
    let changes = diff.iter_all_changes().collect_vec();
    let shown = changes
        .iter()
        .take(DIFF_LINES)
        .format_with("\n", |change, f| format_diff(change, f, colorize));
    match changes.len().saturating_sub(DIFF_LINES) {
        0 => shown.to_string(),
        more => format!("{shown}\n... {more} more lines"),
    }
}

fn format_diff(
    diff: &Change<&str>,
    f: &mut dyn FnMut(&dyn std::fmt::Display) -> std::fmt::Result,
    colorize: bool,
) -> std::fmt::Result {
    match diff.tag() {
        ChangeTag::Equal => f(&diff
            .value()
            .lines()
            .format_with("\n", |line, f| f(&format_args!("    {line}")))),
        ChangeTag::Insert => f(&diff.value().lines().format_with("\n", |line, f| {
            if colorize {
                f(&format_args!("+   {line}").bright_green())
            } else {
                f(&format_args!("+   {line}"))
            }
        })),
        ChangeTag::Delete => f(&diff.value().lines().format_with("\n", |line, f| {
            if colorize {
                f(&format_args!("-   {line}").bright_red())
            } else {
                f(&format_args!("-   {line}"))
            }
        })),
    }
}

fn format_column_diff(expected: &str, actual: &str, colorize: bool) -> String {
    let (expected, actual) = TextDiff::from_chars(expected, actual)
        .iter_all_changes()
        .fold(
            ("".to_string(), "".to_string()),
            |(expected, actual), change| match change.tag() {
                ChangeTag::Equal => (
                    format!("{}{}", expected, change.value()),
                    format!("{}{}", actual, change.value()),
                ),
                ChangeTag::Delete => (
                    if colorize {
                        format!("{}[{}]", expected, change.value().bright_red())
                    } else {
                        format!("{}[{}]", expected, change.value())
                    },
                    actual,
                ),
                ChangeTag::Insert => (
                    expected,
                    if colorize {
                        format!("{}[{}]", actual, change.value().bright_green())
                    } else {
                        format!("{}[{}]", actual, change.value())
                    },
                ),
            },
        );
    format!("[Expected] {expected}\n[Actual  ] {actual}")
}

/// Normalizer will be used by [`Runner`] to normalize the result values
///
/// # Default
///
/// By default, the ([`default_normalizer`]) will be used to normalize values.
pub type Normalizer = fn(s: &String) -> String;

/// Trim and replace multiple whitespaces with single tab.
#[allow(clippy::ptr_arg)]
pub fn default_normalizer(s: &String) -> String {
    s.trim().split_ascii_whitespace().join("\t")
}

/// Just trim. We expected strict format with tab-separated columns.
#[allow(clippy::ptr_arg)]
pub fn trim_normalizer(s: &String) -> String {
    s.trim().to_string()
}

/// Validator will be used by [`Runner`] to validate the output.
///
/// # Default
///
/// By default, the ([`default_validator`]) will be used compare normalized results.
pub type Validator =
    fn(normalizer: Normalizer, actual: &[Vec<String>], expected: &[String]) -> bool;

pub fn default_validator(
    normalizer: Normalizer,
    actual: &[Vec<String>],
    expected: &[String],
) -> bool {
    if expected.iter().any(|line| has_value_regex(line)) {
        return expected.len() == actual.len()
            && expected
                .iter()
                .zip(actual)
                .all(|(line, row)| line_matches(normalizer, line, row));
    }

    // Support ignore marker <slt:ignore> to skip volatile parts of output.
    const IGNORE_MARKER: &str = "<slt:ignore>";
    let contains_ignore_marker = expected.iter().any(|line| line.contains(IGNORE_MARKER));

    // If ignore marker present, match row-by-row when the row counts line up so an
    // ignored cell can't match a repeated fragment on an adjacent row; otherwise
    // (an actual value contains \n, so it isn't a normal row) match the full snapshot.
    if contains_ignore_marker {
        let actual_rows = actual
            .iter()
            .map(|strs| strs.iter().join("\t"))
            .collect_vec();
        if expected.len() == actual_rows.len() {
            return expected
                .iter()
                .zip(actual_rows.iter())
                .all(|(e, a)| match_with_ignore_marker(e, a));
        }
        let expected_snapshot = expected.join("\n");
        let actual_snapshot = actual_rows.join("\n");
        return match_with_ignore_marker(&expected_snapshot, &actual_snapshot);
    }

    let expected_results = expected.iter().map(normalizer).collect_vec();
    // Default, we compare normalized results. Whitespace characters are ignored.
    let normalized_rows = actual
        .iter()
        .map(|strs| strs.iter().map(normalizer).join("\t"))
        .collect_vec();

    normalized_rows == expected_results
}

fn has_value_regex(line: &str) -> bool {
    line.split('\t').any(is_regex)
}

fn line_matches(normalizer: Normalizer, line: &String, row: &[String]) -> bool {
    if !has_value_regex(line) {
        if contains_ignore_marker(line) {
            return match_with_ignore_marker(line, &row.join("\t"));
        }
        return normalizer(line) == row.iter().map(normalizer).join("\t");
    }
    let values = line.split('\t').collect_vec();
    values.len() == row.len()
        && values
            .iter()
            .zip(row)
            .all(|(expected, actual)| match ValueRegex::parse(expected) {
                Some(regex) => regex.is_ok_and(|regex| regex.accepts(&unescape(actual))),
                None if contains_ignore_marker(expected) => {
                    match_with_ignore_marker(expected, actual)
                }
                None => normalizer(&expected.to_string()) == normalizer(actual),
            })
}

fn duckdb_value_matches(
    normalizer: Normalizer,
    actual: &str,
    expected: &str,
    class: ValueClass,
) -> bool {
    if normalizer(&expected.to_string()) == normalizer(&actual.to_string()) {
        return true;
    }
    if let Some(regex) = ValueRegex::parse(expected) {
        return regex.is_ok_and(|regex| regex.accepts(&unescape(actual)));
    }
    if contains_ignore_marker(expected) {
        return match_with_ignore_marker(expected, actual);
    }
    duckdb_compare::values_match(actual.trim(), expected.trim(), class)
}

fn unescape(value: &str) -> String {
    let mut unescaped = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            unescaped.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => unescaped.push('\n'),
            Some('r') => unescaped.push('\r'),
            Some('t') => unescaped.push('\t'),
            Some(c) => unescaped.push(c),
            None => unescaped.push('\\'),
        }
    }
    unescaped
}

/// [`Runner`] uses this validator to check that the expected column types match an actual output.
///
/// # Default
///
/// By default ([`default_column_validator`]), columns are not validated.
pub type ColumnTypeValidator<T> = fn(actual: &Vec<T>, expected: &Vec<T>) -> bool;

/// The default validator always returns success for any inputs of expected and actual sets of
/// columns.
pub fn default_column_validator<T: ColumnType>(_: &Vec<T>, _: &Vec<T>) -> bool {
    true
}

/// The strict validator checks:
/// - the number of columns is as expected
/// - each column has the same type as expected
#[allow(clippy::ptr_arg)]
pub fn strict_column_validator<T: ColumnType>(actual: &Vec<T>, expected: &Vec<T>) -> bool {
    actual.len() == expected.len()
        && !actual
            .iter()
            .zip(expected.iter())
            .any(|(actual_column, expected_column)| actual_column != expected_column)
}

/// Decide whether a test file should be run. Useful for partitioning tests into multiple
/// parallel machines to speed up test runs.
pub trait Partitioner: Send + Sync + 'static {
    /// Returns true if the given file name matches the partition and should be run.
    fn matches(&self, file_name: &str) -> bool;
}

impl<F> Partitioner for F
where
    F: Fn(&str) -> bool + Send + Sync + 'static,
{
    fn matches(&self, file_name: &str) -> bool {
        self(file_name)
    }
}

/// The default partitioner matches all files.
pub fn default_partitioner(_file_name: &str) -> bool {
    true
}

#[derive(Default, Clone)]
pub(crate) struct RunnerLocals {
    /// The temporary directory. Test cases can use `__TEST_DIR__` to refer to this directory.
    /// Lazily initialized and cleaned up when dropped.
    test_dir: Arc<OnceLock<TempDir>>,
    /// Runtime variables for substitution.
    variables: BTreeMap<String, String>,
}

impl RunnerLocals {
    fn test_dir_handle(&self) -> &TempDir {
        self.test_dir.get_or_init(|| {
            let dir = TempDir::new().expect("failed to create testdir");
            // When the runner and the database server run in separate containers,
            // server-side ops (COPY TO/FROM, ATTACH) write into __TEST_DIR__ as a
            // different uid. SLT_TEST_DIR_SHARED relaxes the dir to 0777 so any uid
            // sharing the mount can use it; TempDir's default 0700 would deny them.
            #[cfg(unix)]
            if std::env::var_os("SLT_TEST_DIR_SHARED").is_some() {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o777))
                    .expect("failed to relax testdir permissions");
            }
            dir
        })
    }

    pub fn test_dir(&self) -> String {
        self.test_dir_handle().path().to_string_lossy().into_owned()
    }

    /// A short alphanumeric token unique to this runner instance (derived from the
    /// random temp-dir name), stable for the whole run. DuckDB derives an attached
    /// database's name from the file basename only, ignoring the directory, so the
    /// same test re-run against a shared server (e.g. once per engine) would reuse
    /// the basename and collide ("database already exists"). Embedding `__RUN_ID__`
    /// in the file name makes the derived name unique per run.
    pub fn run_id(&self) -> String {
        self.test_dir_handle()
            .path()
            .file_name()
            .map(|name| {
                name.to_string_lossy()
                    .chars()
                    .filter(|c| c.is_ascii_alphanumeric())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn set_var(&mut self, key: String, value: String) {
        self.variables.insert(key, value);
    }

    fn unset_var(&mut self, key: &str) {
        self.variables.remove(key);
    }

    pub fn get_var(&self, key: &str) -> Option<&String> {
        self.variables.get(key)
    }

    pub fn vars(&self) -> &BTreeMap<String, String> {
        &self.variables
    }
}

pub struct CheckOptions<D: AsyncDB> {
    // validator is used for validate if the result of query equals to expected.
    validator: Validator,
    // normalizer is used to normalize the result text
    normalizer: Normalizer,
    column_type_validator: ColumnTypeValidator<D::ColumnType>,
    sort_mode: Option<SortMode>,
    result_mode: Option<ResultMode>,
    /// 0 means never hashing
    hash_threshold: usize,
    show_column_names: bool,
    flat_values: bool,
    /// When true, all statement/query/system records are treated as async
    /// without needing `async` on each one.
    always_async: bool,
    /// Maximum number of concurrently executing async tasks.
    /// Controlled by `control max-async-connections N` (0 resets to the default of 10).
    max_async_connections: usize,
    compare_mode: CompareMode,
}

impl<D: AsyncDB> Clone for CheckOptions<D> {
    fn clone(&self) -> Self {
        Self {
            validator: self.validator,
            normalizer: self.normalizer,
            column_type_validator: self.column_type_validator,
            sort_mode: self.sort_mode,
            result_mode: self.result_mode,
            hash_threshold: self.hash_threshold,
            show_column_names: self.show_column_names,
            flat_values: self.flat_values,
            always_async: self.always_async,
            max_async_connections: self.max_async_connections,
            compare_mode: self.compare_mode,
        }
    }
}

#[derive(Clone)]
pub struct RunVariables {
    /// Labels for condition `skipif` and `onlyif`.
    labels: HashSet<String>,
    /// Local variables/context for the task.
    locals: RunnerLocals,
    substitution_on: bool,
    query_labels: Arc<Mutex<HashMap<String, Vec<Vec<String>>>>>,
    retry_scale: f64,
}

impl RunVariables {
    fn scale_attempts(&self, attempts: usize) -> usize {
        ((attempts as f64 * self.retry_scale).ceil() as usize).max(1)
    }
}

/// Substitute the input SQL or command with [`Substitution`], if enabled by `control
/// substitution`.
///
/// If `subst_env_vars`, we will use the `subst` crate to support extensive substitutions, incl.
/// `$NAME`, `${NAME}`, `${NAME:default}`. The cost is that we will have to use escape
/// characters, e.g., `\$` & `\\`.
///
/// Otherwise, we just do simple string substitution for `__TEST_DIR__` and `__NOW__`.
/// This is useful for `system` commands: The shell can do the environment variables, and we can
/// write strings like `\n` without escaping.
fn may_substitute(
    vars: &RunVariables,
    input: String,
    subst_env_vars: bool,
) -> Result<String, AnyError> {
    if vars.substitution_on {
        Substitution::new(&vars.locals, subst_env_vars)
            .substitute(&input)
            .map_err(|e| Arc::new(e) as AnyError)
    } else {
        Ok(input)
    }
}

const DEFAULT_MAX_ASYNC_CONNECTIONS: usize = 10;

/// Resolve retry attempts and backoff from a `RetryConfig`, substituting any env-var references.
///
/// Returns `(1, Duration::ZERO)` when no retry config is present or when resolution fails,
/// so callers always get a safe default (one attempt, no sleep).
fn resolve_retry_params(retry: &Option<RetryConfig>, vars: &RunVariables) -> (usize, Duration) {
    let Some(rc) = retry else {
        return (1, Duration::ZERO);
    };
    let attempts = match &rc.attempts {
        RetryAttempts::Count(n) => *n,
        RetryAttempts::EnvVar(var) => may_substitute(vars, var.clone(), true)
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(1),
    };
    let backoff = match &rc.backoff {
        RetryBackoff::Duration(d) => *d,
        RetryBackoff::EnvVar(var) => may_substitute(vars, var.clone(), true)
            .ok()
            .and_then(|s| humantime::parse_duration(&s).ok())
            .unwrap_or(Duration::ZERO),
    };
    (vars.scale_attempts(attempts), backoff)
}

fn resolve_retry(
    retry: &RetryConfig,
    vars: &RunVariables,
    loc: &Location,
) -> Result<(usize, Duration), TestError> {
    let attempts = match &retry.attempts {
        RetryAttempts::Count(n) => *n,
        RetryAttempts::EnvVar(var) => {
            let resolved = may_substitute(vars, var.clone(), true).map_err(|e| {
                TestErrorKind::RetrySubstitutionFailure {
                    variable: var.clone(),
                    err: e,
                }
                .at(loc.clone())
            })?;

            let count = resolved.parse::<usize>().map_err(|_| {
                TestErrorKind::ParseError(ParseErrorKind::InvalidNumber(resolved.clone()))
                    .at(loc.clone())
            })?;

            if count == 0 {
                return Err(
                    TestErrorKind::ParseError(ParseErrorKind::InvalidRetryConfig(
                        "attempt must be greater than 0".to_string(),
                    ))
                    .at(loc.clone()),
                );
            }

            count
        }
    };

    let backoff = match &retry.backoff {
        RetryBackoff::Duration(d) => *d,
        RetryBackoff::EnvVar(var) => {
            let resolved = may_substitute(vars, var.clone(), true).map_err(|e| {
                TestErrorKind::RetrySubstitutionFailure {
                    variable: var.clone(),
                    err: e,
                }
                .at(loc.clone())
            })?;

            humantime::parse_duration(&resolved).map_err(|_| {
                TestErrorKind::ParseError(ParseErrorKind::InvalidDuration(resolved)).at(loc.clone())
            })?
        }
    };

    Ok((vars.scale_attempts(attempts), backoff))
}

fn errored<T: ColumnType>(output: &RecordOutput<T>) -> bool {
    matches!(
        output,
        RecordOutput::Query { error: Some(_), .. } | RecordOutput::Statement { error: Some(_), .. }
    )
}

/// Hands `outcome` to `report`, unless its record did not run.
fn report_outcome<T: ColumnType>(
    report: &mut impl FnMut(RecordOutcome<T>) -> Result<(), TestError>,
    outcome: RecordOutcome<T>,
) -> Result<(), TestError> {
    if matches!(outcome.output, RecordOutput::Nothing) && outcome.error.is_none() {
        return Ok(());
    }
    report(outcome)
}

/// An async record running on a named connection, which it hands back with its outcome.
type NamedTask<D> =
    tokio::task::JoinHandle<(ConnectionTask<D>, RecordOutcome<<D as AsyncDB>::ColumnType>)>;

/// An async record running on a connection of its own, or on none.
type AnonymousTask<T> = tokio::task::JoinHandle<RecordOutcome<T>>;

pub struct TaskContext<D: AsyncDB> {
    vars: RunVariables,
    check_options: CheckOptions<D>,
}

pub struct ConnectionTask<D: AsyncDB> {
    conn: Option<D>,
    context: TaskContext<D>,
    /// Connection-time error to propagate as a query/statement error.
    /// Set when connection establishment fails, allowing `query error` /
    /// `statement error` records to match the connection error.
    pending_error: Option<AnyError>,
    raw_rows: Option<Vec<Vec<String>>>,
}

/// Sqllogictest runner.
pub struct Runner<D: AsyncDB, M: MakeConnection<Conn = D>> {
    conn: Connections<D, M>,
    partitioner: Arc<dyn Partitioner>,
    check_options: CheckOptions<D>,
    vars: RunVariables,
}

async fn acquire_permit(
    semaphore: &Arc<tokio::sync::Semaphore>,
) -> tokio::sync::OwnedSemaphorePermit {
    Arc::clone(semaphore)
        .acquire_owned()
        .await
        .expect("semaphore closed")
}

struct RunningLoop {
    begin: usize,
    variables: Vec<String>,
    iterations: vec::IntoIter<Vec<String>>,
    saved: Vec<Option<String>>,
}

struct LoopWalker {
    ends: HashMap<usize, usize>,
    running: Vec<RunningLoop>,
    next: usize,
    end: usize,
}

impl LoopWalker {
    fn new<T: ColumnType>(records: &[Record<T>], range: Range<usize>) -> Result<Self, TestError> {
        let mut ends = HashMap::new();
        let mut open = vec![];
        for index in range.clone() {
            match &records[index] {
                Record::Loop { .. } => open.push(index),
                Record::EndLoop { loc } => {
                    let begin = open.pop().ok_or_else(|| {
                        TestErrorKind::ParseError(ParseErrorKind::UnmatchedEndLoop).at(loc.clone())
                    })?;
                    ends.insert(begin, index);
                }
                _ => {}
            }
        }
        if let Some(Record::Loop { loc, .. }) = open.last().map(|&begin| &records[begin]) {
            return Err(TestErrorKind::ParseError(ParseErrorKind::UnclosedLoop).at(loc.clone()));
        }
        Ok(Self {
            ends,
            running: vec![],
            next: range.start,
            end: range.end,
        })
    }

    fn next<T: ColumnType>(
        &mut self,
        records: &[Record<T>],
        vars: &mut RunVariables,
    ) -> Result<Option<usize>, TestError> {
        while self.next < self.end {
            let index = self.next;
            match &records[index] {
                Record::Loop {
                    concurrent: true, ..
                } => {
                    self.next = self.ends[&index] + 1;
                    return Ok(Some(index));
                }
                Record::Loop {
                    loc,
                    variables,
                    values,
                    ..
                } => {
                    let mut iterations = loop_iterations(loc, variables, values, vars)?.into_iter();
                    let Some(values) = iterations.next() else {
                        self.next = self.ends[&index] + 1;
                        continue;
                    };
                    let saved = variables
                        .iter()
                        .map(|variable| vars.locals.get_var(variable).cloned())
                        .collect();
                    bind(vars, variables, values);
                    self.running.push(RunningLoop {
                        begin: index,
                        variables: variables.clone(),
                        iterations,
                        saved,
                    });
                    self.next = index + 1;
                }
                Record::EndLoop { .. } => {
                    let running = self.running.last_mut().expect("endloop of a running loop");
                    if let Some(values) = running.iterations.next() {
                        bind(vars, &running.variables, values);
                        self.next = running.begin + 1;
                        continue;
                    }
                    let running = self.running.pop().unwrap();
                    for (variable, value) in running.variables.into_iter().zip(running.saved) {
                        match value {
                            Some(value) => vars.locals.set_var(variable, value),
                            None => vars.locals.unset_var(&variable),
                        }
                    }
                    self.next = index + 1;
                }
                _ => {
                    self.next = index + 1;
                    return Ok(Some(index));
                }
            }
        }
        Ok(None)
    }

    fn end_of(&self, index: usize) -> usize {
        self.ends[&index]
    }

    fn position(&self) -> usize {
        self.next
    }
}

fn loop_iterations(
    loc: &Location,
    variables: &[String],
    values: &LoopValues,
    vars: &RunVariables,
) -> Result<Vec<Vec<String>>, TestError> {
    let fail = |reason: String| TestErrorKind::LoopFail { reason }.at(loc.clone());
    match values {
        LoopValues::Range { start, end } => match variables {
            [_] => Ok((*start..*end).map(|i| vec![i.to_string()]).collect()),
            _ => Err(fail(format!(
                "a loop over integers has one variable, not {}",
                variables.join(",")
            ))),
        },
        LoopValues::List(values) => values
            .iter()
            .map(|value| {
                let value = may_substitute(vars, value.clone(), true)
                    .map_err(|err| fail(err.to_string()))?;
                if variables.len() == 1 {
                    return Ok(vec![value]);
                }
                let parts = value.split(',').map(str::to_owned).collect_vec();
                if parts.len() != variables.len() {
                    return Err(fail(format!(
                        "`{value}` has {} values for the variables {}",
                        parts.len(),
                        variables.join(",")
                    )));
                }
                Ok(parts)
            })
            .collect(),
    }
}

fn bind(vars: &mut RunVariables, variables: &[String], values: Vec<String>) {
    for (variable, value) in variables.iter().zip(values) {
        vars.locals.set_var(variable.clone(), value);
    }
}

fn runs_in_concurrent_loop<T: ColumnType>(record: &Record<T>) -> bool {
    matches!(
        record,
        Record::Statement {
            exec_async: false,
            ..
        } | Record::Query {
            exec_async: false,
            ..
        } | Record::Sleep { .. }
            | Record::Print { .. }
            | Record::Condition(_)
            | Record::ResetLabel { .. }
            | Record::Skipped { .. }
            | Record::Loop {
                concurrent: false,
                ..
            }
            | Record::EndLoop { .. }
            | Record::Include { .. }
            | Record::Injected(_)
            | Record::Subtest { .. }
            | Record::Comment(_)
            | Record::Newline
    )
}

fn parse_result_file(text: &str) -> Result<Vec<Vec<String>>, String> {
    let mut lines = vec![];
    let mut line = vec![];
    let mut value = String::new();
    let mut quoted = false;
    let mut chars = text.chars().peekable();
    fn end_value(line: &mut Vec<String>, value: &mut String, quoted: &mut bool) {
        line.push(match std::mem::take(value) {
            value if value.is_empty() => "NULL".to_owned(),
            value => value,
        });
        *quoted = false;
    }
    while let Some(c) = chars.next() {
        match c {
            '"' if value.is_empty() && !quoted => {
                quoted = true;
                loop {
                    match chars.next() {
                        Some('"') if chars.peek() == Some(&'"') => {
                            chars.next();
                            value.push('"');
                        }
                        Some('"') => break,
                        Some(c) => value.push(c),
                        None => return Err("a quote is not closed".to_owned()),
                    }
                }
            }
            '|' => end_value(&mut line, &mut value, &mut quoted),
            '\n' => {
                if !line.is_empty() || !value.is_empty() || quoted {
                    end_value(&mut line, &mut value, &mut quoted);
                    lines.push(std::mem::take(&mut line));
                } else if lines.first().is_some_and(|header| header.len() == 1) {
                    // An empty line in a file of one column is a row holding NULL, as DuckDB reads it.
                    lines.push(vec!["NULL".to_owned()]);
                }
            }
            '\r' if chars.peek() == Some(&'\n') => {}
            c => value.push(c),
        }
    }
    if !line.is_empty() || !value.is_empty() || quoted {
        end_value(&mut line, &mut value, &mut quoted);
        lines.push(line);
    }
    let mut lines = lines.into_iter();
    let columns = lines.next().ok_or("the file has no header")?.len();
    lines
        .enumerate()
        .map(|(number, line)| {
            if line.len() == columns {
                Ok(line)
            } else {
                Err(format!(
                    "row {} has {} values, the header {columns}",
                    number + 1,
                    line.len()
                ))
            }
        })
        .collect()
}

fn escape(mut rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
    rows.iter_mut().for_each(|row| {
        row.iter_mut().for_each(|cell| {
            *cell = cell.replace("\\", "\\\\");

            *cell = cell
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t")
        });
    });
    rows
}

/// Process raw query rows: strip header, sort, flatten, hash, and escape.
/// `sort_mode` should already be the merged value (record-level `.or(runner-level)`).
fn process_query_rows(
    mut rows: Vec<Vec<String>>,
    sort_mode: Option<SortMode>,
    show_column_names: bool,
    flat_values: bool,
    hash_threshold: usize,
    num_types: usize,
) -> Vec<Vec<String>> {
    let mut column_names_present = true;
    if !show_column_names {
        rows = rows[1..].into();
        column_names_present = false;
    }
    if column_names_present && flat_values {
        rows = rows[1..].into();
        column_names_present = false;
    }

    let mut value_sort = false;
    match sort_mode {
        None | Some(SortMode::NoSort) => {}
        Some(SortMode::RowSort) => {
            // TODO(mkornaukhov) all protocols except from Postgres one should
            // return column names by default
            if column_names_present {
                assert!(!rows.is_empty());
                rows[1..].sort_unstable();
            } else {
                rows.sort_unstable();
            }
        }
        Some(SortMode::ValueSort) => {
            if column_names_present {
                // Column names are useless
                rows = rows[1..].into();
            }
            rows = rows
                .iter()
                .flat_map(|row| row.iter())
                .map(|s| vec![s.to_owned()])
                .collect();
            rows.sort_unstable();
            value_sort = true;
        }
    }

    if !value_sort && flat_values {
        rows = rows
            .iter()
            .flat_map(|row| row.iter())
            .map(|s| vec![s.to_owned()])
            .collect();
    }

    let num_values = if value_sort || flat_values {
        rows.len()
    } else {
        rows.len() * num_types
    };

    if hash_threshold > 0 && num_values > hash_threshold {
        let mut md5 = md5::Md5::new();
        for line in &rows {
            for value in line {
                md5.update(value.as_bytes());
                md5.update(b"\n");
            }
        }
        let hash = format!("{:2x}", md5.finalize());
        rows = vec![vec![format!(
            "{} values hashing to {}",
            rows.len() * rows[0].len(),
            hash
        )]];
    }

    escape(rows)
}

impl<D: AsyncDB> ConnectionTask<D> {
    fn new(
        conn: Option<D>,
        vars: RunVariables,
        check_options: CheckOptions<D>,
        pending_error: Option<AnyError>,
    ) -> Self {
        Self {
            conn,
            context: TaskContext {
                vars,
                check_options,
            },
            pending_error,
            raw_rows: None,
        }
    }

    fn reports_sql_state(&self) -> bool {
        self.conn.as_ref().is_some_and(D::reports_sql_state)
    }

    /// Compare processed query rows (or an error) against the expected outcome.
    /// `rows` must already be processed and escaped via [`process_query_rows`].
    fn compare_query_result(
        &self,
        sql: String,
        loc: Location,
        types: &Vec<D::ColumnType>,
        rows: &[Vec<String>],
        error: Option<Arc<dyn std::error::Error + Send + Sync>>,
        expected: QueryExpect<D::ColumnType>,
    ) -> Result<(), TestError> {
        match (error, expected) {
            (None, QueryExpect::Error(_)) => {
                return Err(TestErrorKind::Ok {
                    sql,
                    kind: RecordKind::Query,
                }
                .at(loc));
            }
            (Some(e), QueryExpect::Error(expected_error)) => {
                let sqlstate = e
                    .downcast_ref::<D::Error>()
                    .and_then(|concrete_err| D::error_sql_state(concrete_err));
                if !expected_error.is_match(
                    &e.to_string(),
                    sqlstate.as_deref(),
                    self.reports_sql_state(),
                ) {
                    return Err(TestErrorKind::ErrorMismatch {
                        sql,
                        err: e,
                        expected_err: expected_error.to_string(),
                        kind: RecordKind::Query,
                        actual_sqlstate: sqlstate,
                    }
                    .at(loc));
                }
            }
            (Some(e), QueryExpect::Results { .. }) => {
                return Err(TestErrorKind::Fail {
                    sql,
                    err: e,
                    kind: RecordKind::Query,
                }
                .at(loc));
            }
            (
                None,
                QueryExpect::Results {
                    types: expected_types,
                    results: expected_results,
                    sort_mode,
                    label,
                    ..
                },
            ) => {
                if !(self.context.check_options.column_type_validator)(types, &expected_types) {
                    return Err(TestErrorKind::QueryResultColumnsMismatch {
                        sql,
                        expected: expected_types.iter().map(|c| c.to_char()).join(""),
                        actual: types.iter().map(|c| c.to_char()).join(""),
                    }
                    .at(loc));
                }

                let sort_mode = sort_mode.or(self.context.check_options.sort_mode);
                if let Some(label) = &label {
                    self.check_label(&sql, &loc, label, sort_mode, types.len())?;
                    if expected_results.is_empty() && !self.context.check_options.flat_values {
                        return Ok(());
                    }
                }
                if let Some(path) = result_file(&expected_results) {
                    return self.check_result_file(sql, loc, path, sort_mode, types, rows);
                }

                let actual_results = match self.context.check_options.result_mode {
                    Some(ResultMode::ValueWise) => rows
                        .iter()
                        .flat_map(|strs| strs.iter())
                        .map(|str| vec![str.to_string()])
                        .collect_vec(),
                    // default to rowwise
                    _ => rows.to_vec(),
                };

                if !(self.context.check_options.validator)(
                    self.context.check_options.normalizer,
                    &actual_results,
                    &expected_results,
                ) && !(self.context.check_options.compare_mode == CompareMode::DuckDB
                    && self.matches_as_duckdb(types, &actual_results, &expected_results, sort_mode))
                {
                    let output_rows = rows.iter().map(|strs| strs.iter().join("\t")).collect_vec();
                    let expected_snapshot = expected_results.join("\n");
                    let actual_snapshot = output_rows.join("\n");
                    let actual = if contains_ignore_marker(&expected_snapshot) {
                        align_with_ignore_marker_checked(&expected_snapshot, &actual_snapshot)
                    } else {
                        actual_snapshot
                    };
                    return Err(TestErrorKind::QueryResultMismatch {
                        sql,
                        expected: expected_snapshot,
                        actual,
                    }
                    .at(loc));
                }
            }
        }
        Ok(())
    }

    fn matches_as_duckdb(
        &self,
        types: &[D::ColumnType],
        actual: &[Vec<String>],
        expected: &[String],
        sort_mode: Option<SortMode>,
    ) -> bool {
        let options = &self.context.check_options;
        let classes = types.iter().map(ColumnType::value_class).collect_vec();
        if let Some((count, hash)) = result_hash(expected) {
            let Some(raw_rows) = &self.raw_rows else {
                return false;
            };
            let expected = format!("{count} values hashing to {hash}");
            return [false, true].into_iter().any(|true_false| {
                let rendered = raw_rows
                    .iter()
                    .enumerate()
                    .map(|(i, row)| {
                        if i == 0 {
                            return row.clone();
                        }
                        row.iter()
                            .enumerate()
                            .map(|(j, value)| {
                                let class = classes.get(j).copied().unwrap_or(ValueClass::Other);
                                duckdb_compare::render(value, class, true_false)
                            })
                            .collect()
                    })
                    .collect();
                let hashed = process_query_rows(
                    rendered,
                    sort_mode,
                    options.show_column_names,
                    options.flat_values,
                    options.hash_threshold,
                    types.len(),
                );
                matches!(hashed.as_slice(), [row] if row.len() == 1 && row[0] == expected)
            });
        }
        if actual.len() != expected.len() {
            return false;
        }
        let columns = classes.len().max(1);
        let header = options.show_column_names
            && !options.flat_values
            && sort_mode != Some(SortMode::ValueSort);
        let value_wise = options.result_mode == Some(ResultMode::ValueWise)
            || options.flat_values
            || sort_mode == Some(SortMode::ValueSort);
        actual
            .iter()
            .zip(expected)
            .enumerate()
            .all(|(i, (row, line))| {
                let cells = line.split('\t').collect_vec();
                cells.len() == row.len()
                    && row
                        .iter()
                        .zip(cells)
                        .enumerate()
                        .all(|(j, (actual, expected))| {
                            let (column, in_header) = if value_wise {
                                (i % columns, header && i < columns)
                            } else {
                                (j, header && i == 0)
                            };
                            let class = if in_header {
                                ValueClass::Other
                            } else {
                                classes.get(column).copied().unwrap_or(ValueClass::Other)
                            };
                            duckdb_value_matches(options.normalizer, actual, expected, class)
                        })
            })
    }

    fn check_label(
        &self,
        sql: &str,
        loc: &Location,
        label: &str,
        sort_mode: Option<SortMode>,
        num_types: usize,
    ) -> Result<(), TestError> {
        let raw_rows = self
            .raw_rows
            .clone()
            .expect("a query with a label keeps its rows");
        let rows = process_query_rows(raw_rows, sort_mode, false, false, 0, num_types);
        let mut labels = self.context.vars.query_labels.lock().unwrap();
        match labels.get(label) {
            None => {
                labels.insert(label.to_owned(), rows);
                Ok(())
            }
            Some(stored) if *stored == rows => Ok(()),
            Some(stored) => Err(TestErrorKind::LabelMismatch {
                sql: sql.to_owned(),
                label: label.to_owned(),
                expected: stored.iter().map(|row| row.join("\t")).join("\n"),
                actual: rows.iter().map(|row| row.join("\t")).join("\n"),
            }
            .at(loc.clone())),
        }
    }

    fn check_result_file(
        &self,
        sql: String,
        loc: Location,
        path: &str,
        sort_mode: Option<SortMode>,
        types: &[D::ColumnType],
        rows: &[Vec<String>],
    ) -> Result<(), TestError> {
        let fail = |reason: String| {
            TestErrorKind::ResultFileFail {
                sql: sql.clone(),
                path: path.to_owned(),
                reason,
            }
            .at(loc.clone())
        };
        let path = may_substitute(&self.context.vars, path.to_owned(), true)
            .map_err(|err| fail(err.to_string()))?;
        let path = Path::new(loc.file())
            .parent()
            .unwrap_or(Path::new(""))
            .join(path);
        let text = std::fs::read_to_string(&path)
            .map_err(|err| fail(format!("{}: {err}", path.display())))?;
        let file_rows = parse_result_file(&text).map_err(fail)?;
        let raw_rows = self
            .raw_rows
            .clone()
            .expect("a query with results in a file keeps its rows");
        let options = &self.context.check_options;
        let expected = process_query_rows(
            raw_rows.into_iter().take(1).chain(file_rows).collect(),
            sort_mode,
            options.show_column_names,
            options.flat_values,
            options.hash_threshold,
            types.len(),
        );
        let lines = expected.iter().map(|row| row.join("\t")).collect_vec();
        if expected != rows
            && !(options.compare_mode == CompareMode::DuckDB
                && self.matches_as_duckdb(types, rows, &lines, sort_mode))
        {
            return Err(TestErrorKind::QueryResultMismatch {
                sql,
                expected: lines.join("\n"),
                actual: rows.iter().map(|row| row.join("\t")).join("\n"),
            }
            .at(loc));
        }
        Ok(())
    }

    async fn run_query_inner(
        &mut self,
        sql: &str,
        conditions: &[Condition],
        should_skip: &impl Fn(&HashSet<String>, &str, &[Condition]) -> bool,
    ) -> QueryResult<D::ColumnType> {
        let sql = match may_substitute(&self.context.vars, sql.to_string(), true) {
            Ok(sql) => sql,
            Err(error) => return QueryResult::Err(error),
        };

        if should_skip(
            &self.context.vars.labels,
            self.conn.as_ref().unwrap().engine_name(),
            conditions,
        ) {
            return QueryResult::Skipped;
        }

        match self.conn.as_mut().unwrap().run(&sql).await {
            Ok(DBOutput::Rows { types, rows }) => QueryResult::Rows { types, rows },
            Ok(DBOutput::StatementComplete(count)) => QueryResult::StatementComplete(count),
            Err(e) => QueryResult::Err(Arc::new(e)),
        }
    }

    pub async fn apply_record(
        &mut self,
        record: Record<D::ColumnType>,
    ) -> RecordOutput<D::ColumnType> {
        tracing::debug!(?record, "testing");
        self.raw_rows = None;
        /// Returns whether we should skip this record, according to given `conditions`.
        fn should_skip(
            labels: &HashSet<String>,
            engine_name: &str,
            conditions: &[Condition],
        ) -> bool {
            conditions.iter().any(|c| {
                c.should_skip(
                    labels
                        .iter()
                        .map(|l| l.as_str())
                        // attach the engine name to the labels
                        .chain(Some(engine_name).filter(|n| !n.is_empty())),
                )
            })
        }

        // If connection establishment failed, propagate it as a query/statement error so
        // `query error` / `statement error` records can match connection-time failures
        // (e.g., TLS handshake errors when connecting with sslmode=require to a plain port).
        // Clone rather than take: retry loops call apply_record multiple times, and conn
        // stays None across attempts, so later attempts would hit an unwrap panic below.
        if let Some(err) = self.pending_error.clone() {
            return match record {
                Record::Statement { conditions, .. } => {
                    if should_skip(&self.context.vars.labels, "", &conditions) {
                        RecordOutput::Nothing
                    } else {
                        RecordOutput::Statement {
                            count: 0,
                            error: Some(err),
                        }
                    }
                }
                Record::Query { conditions, .. } => {
                    if should_skip(&self.context.vars.labels, "", &conditions) {
                        RecordOutput::Nothing
                    } else {
                        RecordOutput::Query {
                            types: vec![],
                            rows: vec![],
                            error: Some(err),
                        }
                    }
                }
                Record::Let { conditions, .. } => {
                    if should_skip(&self.context.vars.labels, "", &conditions) {
                        RecordOutput::Nothing
                    } else {
                        RecordOutput::Let {
                            values: vec![],
                            error: Some(LetError::Fail(err)),
                        }
                    }
                }
                _ => RecordOutput::Nothing,
            };
        }

        match record {
            Record::Statement {
                conditions,
                connection: _,
                sql,

                // compare result in run_async
                expected: _,
                loc: _,
                retry: _,
                exec_async: _,
            } => {
                let sql = match may_substitute(&self.context.vars, sql, true) {
                    Ok(sql) => sql,
                    Err(error) => {
                        return RecordOutput::Statement {
                            count: 0,
                            error: Some(error),
                        }
                    }
                };

                if should_skip(
                    &self.context.vars.labels,
                    self.conn.as_ref().unwrap().engine_name(),
                    &conditions,
                ) {
                    return RecordOutput::Nothing;
                }

                let ret = self.conn.as_mut().unwrap().run(&sql).await;
                match ret {
                    Ok(out) => match out {
                        DBOutput::Rows { types, rows } => RecordOutput::Query {
                            types,
                            rows: escape(rows),
                            error: None,
                        },
                        DBOutput::StatementComplete(count) => {
                            RecordOutput::Statement { count, error: None }
                        }
                    },
                    Err(e) => RecordOutput::Statement {
                        count: 0,
                        error: Some(Arc::new(e)),
                    },
                }
            }
            Record::System {
                conditions,
                command,
                loc: _,
                stdout: expected_stdout,
                retry: _,
                exec_async: _,
            } => {
                if should_skip(&self.context.vars.labels, "", &conditions) {
                    return RecordOutput::Nothing;
                }

                let mut command = match may_substitute(&self.context.vars, command, false) {
                    Ok(command) => command,
                    Err(error) => {
                        return RecordOutput::System {
                            stdout: None,
                            error: Some(error),
                        }
                    }
                };

                let is_background = command.trim().ends_with('&');
                if is_background {
                    command = command.trim_end_matches('&').trim().to_string();
                }

                let mut cmd = if cfg!(target_os = "windows") {
                    let mut cmd = std::process::Command::new("cmd");
                    cmd.arg("/C").arg(&command);
                    cmd
                } else {
                    let mut cmd = std::process::Command::new("bash");
                    cmd.arg("-c").arg(&command);
                    cmd
                };

                if is_background {
                    // Spawn a new process, but don't wait for stdout, otherwise it will block until
                    // the process exits.
                    let error: Option<AnyError> = match cmd.spawn() {
                        Ok(_) => None,
                        Err(e) => Some(Arc::new(e)),
                    };
                    tracing::info!(target:"sqllogictest::system_command", command, "background system command spawned");
                    return RecordOutput::System {
                        error,
                        stdout: None,
                    };
                }

                cmd.stdout(std::process::Stdio::piped());
                cmd.stderr(std::process::Stdio::piped());

                let result = D::run_command(cmd).await;
                #[derive(thiserror::Error, Debug)]
                #[error(
                    "process exited unsuccessfully: {status}\nstdout: {stdout}\nstderr: {stderr}"
                )]
                struct SystemError {
                    status: ExitStatus,
                    stdout: String,
                    stderr: String,
                }

                let mut actual_stdout = None;
                let error: Option<AnyError> = match result {
                    Ok(Output {
                        status,
                        stdout,
                        stderr,
                    }) => {
                        let stdout = String::from_utf8_lossy(&stdout).to_string();
                        let stderr = String::from_utf8_lossy(&stderr).to_string();
                        tracing::info!(target:"sqllogictest::system_command", command, ?status, stdout, stderr, "system command executed");
                        if status.success() {
                            if expected_stdout.is_some() {
                                actual_stdout = Some(stdout);
                            }
                            None
                        } else {
                            Some(Arc::new(SystemError {
                                status,
                                stdout,
                                stderr,
                            }))
                        }
                    }
                    Err(error) => {
                        tracing::error!(target:"sqllogictest::system_command", command, ?error, "failed to run system command");
                        Some(Arc::new(error))
                    }
                };

                RecordOutput::System {
                    error,
                    stdout: actual_stdout,
                }
            }
            Record::Query {
                conditions,
                connection: _,
                sql,

                // compare result in run_async
                expected,
                loc: _,
                retry: _,
                exec_async: _,
            } => {
                let (types, rows) =
                    match self.run_query_inner(&sql, &conditions, &should_skip).await {
                        QueryResult::Rows { types, rows } => (types, rows),
                        QueryResult::StatementComplete(count) => {
                            return RecordOutput::Statement { count, error: None };
                        }
                        QueryResult::Skipped => return RecordOutput::Nothing,
                        QueryResult::Err(e) => {
                            return RecordOutput::Query {
                                error: Some(e),
                                types: vec![],
                                rows: vec![],
                            };
                        }
                    };

                let sort_mode = match &expected {
                    QueryExpect::Results { sort_mode, .. } => *sort_mode,
                    QueryExpect::Error(_) => None,
                }
                .or(self.context.check_options.sort_mode);
                if let QueryExpect::Results { label, results, .. } = &expected {
                    if label.is_some()
                        || result_file(results).is_some()
                        || (self.context.check_options.compare_mode == CompareMode::DuckDB
                            && result_hash(results).is_some())
                    {
                        self.raw_rows = Some(rows.clone());
                    }
                }

                let num_types = types.len();
                RecordOutput::Query {
                    error: None,
                    types,
                    rows: process_query_rows(
                        rows,
                        sort_mode,
                        self.context.check_options.show_column_names,
                        self.context.check_options.flat_values,
                        self.context.check_options.hash_threshold,
                        num_types,
                    ),
                }
            }
            Record::Sleep { duration, .. } => {
                D::sleep(duration).await;
                RecordOutput::Nothing
            }
            Record::Print { text, .. } => {
                println!("{text}");
                RecordOutput::Nothing
            }
            Record::Control(control) => {
                match control {
                    Control::SortMode(sort_mode) => {
                        self.context.check_options.sort_mode = Some(sort_mode);
                    }
                    Control::ResultMode(result_mode) => {
                        self.context.check_options.result_mode = Some(result_mode);
                    }
                    Control::Substitution(on_off) => self.context.vars.substitution_on = on_off,
                    Control::AlwaysAsync(on_off) => {
                        self.context.check_options.always_async = on_off
                    }
                    Control::MaxAsyncConnections(n) => {
                        self.context.check_options.max_async_connections = if n == 0 {
                            DEFAULT_MAX_ASYNC_CONNECTIONS
                        } else {
                            n
                        };
                    }
                    Control::CompareMode(mode) => {
                        self.context.check_options.compare_mode = mode;
                    }
                }

                RecordOutput::Nothing
            }
            Record::HashThreshold { loc: _, threshold } => {
                self.context.check_options.hash_threshold = threshold as usize;
                RecordOutput::Nothing
            }
            Record::ShowColumnNames { loc: _, value } => {
                self.context.check_options.show_column_names = value;
                RecordOutput::Nothing
            }
            Record::FlatValues { loc: _, value } => {
                self.context.check_options.flat_values = value;
                RecordOutput::Nothing
            }
            Record::Halt { loc: _ } => {
                tracing::error!("halt record encountered. It's likely a bug of the runtime.");
                RecordOutput::Nothing
            }
            Record::Wait { loc: _ } => {
                tracing::error!("wait record encountered outside of run_multi_records. It's likely a bug of the runtime.");
                RecordOutput::Nothing
            }
            Record::Let {
                conditions,
                connection: _,
                variables,
                sql,
                loc: _,
            } => {
                let rows = match self.run_query_inner(&sql, &conditions, &should_skip).await {
                    QueryResult::Rows { rows, .. } => rows,
                    QueryResult::StatementComplete(_) => {
                        #[derive(thiserror::Error, Debug)]
                        #[error("expected query result, got statement completion")]
                        struct NotAQueryError;

                        return RecordOutput::Let {
                            values: vec![],
                            error: Some(LetError::Fail(Arc::new(NotAQueryError))),
                        };
                    }
                    QueryResult::Skipped => return RecordOutput::Nothing,
                    QueryResult::Err(e) => {
                        return RecordOutput::Let {
                            values: vec![],
                            error: Some(LetError::Fail(e)),
                        };
                    }
                };

                let rows = rows.get(1..).unwrap_or_default();
                // Check row count: must be exactly 1
                if rows.len() != 1 {
                    return RecordOutput::Let {
                        values: vec![],
                        error: Some(LetError::RowCountMismatch { actual: rows.len() }),
                    };
                }

                let row = &rows[0];
                // Check column count: must match variable count
                if row.len() != variables.len() {
                    return RecordOutput::Let {
                        values: vec![],
                        error: Some(LetError::ColumnCountMismatch {
                            expected: variables.len(),
                            actual: row.len(),
                        }),
                    };
                }

                // Set variables in locals
                for (var, value) in variables.iter().zip(row.iter()) {
                    self.context.vars.locals.set_var(var.clone(), value.clone());
                }

                RecordOutput::Let {
                    values: row.clone(),
                    error: None,
                }
            }
            Record::Include { .. }
            | Record::Newline
            | Record::Comment(_)
            | Record::Subtest { .. }
            | Record::Injected(_)
            | Record::Condition(_)
            | Record::Connection(_)
            | Record::Loop { .. }
            | Record::EndLoop { .. }
            | Record::ResetLabel { .. }
            | Record::Skipped { .. } => RecordOutput::Nothing,
        }
    }

    /// Runs `record` once: what it gave, and whether that meets the record's expectation.
    async fn run_record_async_no_retry(
        &mut self,
        record: Record<D::ColumnType>,
    ) -> (RecordOutput<D::ColumnType>, Result<(), TestError>) {
        if let Record::ResetLabel { loc, label } = &record {
            let stored = self.context.vars.query_labels.lock().unwrap().remove(label);
            let verdict = match stored {
                Some(_) => Ok(()),
                None => Err(TestErrorKind::UnknownLabel {
                    label: label.clone(),
                }
                .at(loc.clone())),
            };
            return (RecordOutput::Nothing, verdict);
        }
        match self.skipped_by_variables(&record) {
            Ok(false) => {}
            Ok(true) => return (RecordOutput::Nothing, Ok(())),
            Err(err) => return (RecordOutput::Nothing, Err(err)),
        }
        let as_run = self.as_run(&record);
        let output = self.apply_record(record).await;
        let verdict = self.check_output(as_run.clone(), &output);
        if verdict.is_ok() || self.context.check_options.compare_mode != CompareMode::DuckDB {
            return (output, verdict);
        }
        let (
            Record::Query { sql, .. },
            RecordOutput::Query {
                types,
                rows,
                error: None,
            },
        ) = (&as_run, &output)
        else {
            return (output, verdict);
        };
        if types.iter().any(|t| t.value_class() != ValueClass::Other) {
            return (output, verdict);
        }
        let Some(conn) = self.conn.as_mut() else {
            return (output, verdict);
        };
        match conn.describe(sql).await {
            Some(described) if described.len() == types.len() => {
                let output = RecordOutput::Query {
                    types: described,
                    rows: rows.clone(),
                    error: None,
                };
                let verdict = self.check_output(as_run, &output);
                (output, verdict)
            }
            _ => (output, verdict),
        }
    }

    fn skipped_by_variables(&self, record: &Record<D::ColumnType>) -> Result<bool, TestError> {
        let (Record::Statement {
            conditions, loc, ..
        }
        | Record::Query {
            conditions, loc, ..
        }
        | Record::System {
            conditions, loc, ..
        }
        | Record::Let {
            conditions, loc, ..
        }) = record
        else {
            return Ok(false);
        };
        let vars = &self.context.vars.locals;
        for condition in conditions {
            let skips = condition
                .skips_by_variables(|name| vars.get_var(name).cloned())
                .map_err(|reason| TestErrorKind::ConditionFail { reason }.at(loc.clone()))?;
            if skips {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn as_run(&self, record: &Record<D::ColumnType>) -> Record<D::ColumnType> {
        let mut record = record.clone();
        let (text, subst_env_vars) = match &mut record {
            Record::Statement { sql, .. } | Record::Query { sql, .. } | Record::Let { sql, .. } => {
                (sql, true)
            }
            Record::System { command, .. } => (command, false),
            _ => return record,
        };
        if let Ok(substituted) = may_substitute(&self.context.vars, text.clone(), subst_env_vars) {
            *text = substituted;
        }
        record
    }

    /// Checks what `record` gave against its expectation.
    fn check_output(
        &self,
        record: Record<D::ColumnType>,
        output: &RecordOutput<D::ColumnType>,
    ) -> Result<(), TestError> {
        match (record, output) {
            (_, RecordOutput::Nothing) => {}
            // Tolerate the mismatched return type...
            (
                Record::Statement {
                    sql, expected, loc, ..
                },
                RecordOutput::Query {
                    error: None, rows, ..
                },
            ) => {
                if let StatementExpect::Error(_) = expected {
                    return Err(TestErrorKind::Ok {
                        sql,
                        kind: RecordKind::Query,
                    }
                    .at(loc));
                }
                if let StatementExpect::Count(expected_count) = expected {
                    if expected_count != rows.len() as u64 {
                        return Err(TestErrorKind::StatementResultMismatch {
                            sql,
                            expected: expected_count,
                            actual: format!("returned {} rows", rows.len()),
                        }
                        .at(loc));
                    }
                }
            }
            (
                Record::Query {
                    loc, sql, expected, ..
                },
                RecordOutput::Statement { error: None, .. },
            ) => match expected {
                QueryExpect::Error(_) => {
                    return Err(TestErrorKind::Ok {
                        sql,
                        kind: RecordKind::Query,
                    }
                    .at(loc))
                }
                QueryExpect::Results { results, .. } if !results.is_empty() => {
                    return Err(TestErrorKind::QueryResultMismatch {
                        sql,
                        expected: results.join("\n"),
                        actual: "".to_string(),
                    }
                    .at(loc))
                }
                QueryExpect::Results { .. } => {}
            },
            (
                Record::Statement {
                    loc,
                    connection: _,
                    conditions: _,
                    sql,
                    expected,
                    retry: _,
                    exec_async: _,
                },
                RecordOutput::Statement { count, error },
            ) => match (error, expected) {
                (None, StatementExpect::Error(_)) => {
                    return Err(TestErrorKind::Ok {
                        sql,
                        kind: RecordKind::Statement,
                    }
                    .at(loc))
                }
                (None, StatementExpect::Count(expected_count)) => {
                    if expected_count != *count {
                        return Err(TestErrorKind::StatementResultMismatch {
                            sql,
                            expected: expected_count,
                            actual: format!("affected {count} rows"),
                        }
                        .at(loc));
                    }
                }
                (None, StatementExpect::Ok | StatementExpect::Maybe(_)) => {}
                (
                    Some(e),
                    StatementExpect::Error(expected_error) | StatementExpect::Maybe(expected_error),
                ) => {
                    let sqlstate = e
                        .downcast_ref::<D::Error>()
                        .and_then(|concrete_err| D::error_sql_state(concrete_err));
                    if !expected_error.is_match(
                        &e.to_string(),
                        sqlstate.as_deref(),
                        self.reports_sql_state(),
                    ) {
                        return Err(TestErrorKind::ErrorMismatch {
                            sql,
                            err: Arc::clone(e),
                            expected_err: expected_error.to_string(),
                            kind: RecordKind::Statement,
                            actual_sqlstate: sqlstate,
                        }
                        .at(loc));
                    }
                }
                (Some(e), StatementExpect::Count(_) | StatementExpect::Ok) => {
                    return Err(TestErrorKind::Fail {
                        sql,
                        err: Arc::clone(e),
                        kind: RecordKind::Statement,
                    }
                    .at(loc));
                }
            },
            (
                Record::Query {
                    loc,
                    conditions: _,
                    connection: _,
                    sql,
                    expected,
                    retry: _,
                    exec_async: _,
                },
                RecordOutput::Query { types, rows, error },
            ) => {
                self.compare_query_result(
                    sql,
                    loc,
                    types,
                    rows,
                    error
                        .clone()
                        .map(|e| e as Arc<dyn std::error::Error + Send + Sync>),
                    expected,
                )?;
            }
            (
                Record::System {
                    loc,
                    conditions: _,
                    command,
                    stdout: expected_stdout,
                    retry: _,
                    exec_async: _,
                },
                RecordOutput::System {
                    error,
                    stdout: actual_stdout,
                },
            ) => {
                if let Some(err) = error {
                    return Err(TestErrorKind::SystemFail {
                        command,
                        err: Arc::clone(err),
                    }
                    .at(loc));
                }
                match (expected_stdout, actual_stdout) {
                    (None, _) => {}
                    (Some(expected_stdout), actual_stdout) => {
                        let actual_stdout = actual_stdout.clone().unwrap_or_default();
                        // TODO: support newlines contained in expected_stdout
                        if expected_stdout != actual_stdout.trim() {
                            return Err(TestErrorKind::SystemStdoutMismatch {
                                command,
                                expected_stdout,
                                actual_stdout,
                            }
                            .at(loc));
                        }
                    }
                }
            }
            (Record::Let { loc, sql, .. }, RecordOutput::Let { error, .. }) => {
                if let Some(err) = error {
                    return Err(TestErrorKind::LetFail {
                        sql,
                        err: err.clone(),
                    }
                    .at(loc));
                }
                // Variables are already set in apply_record
            }
            _ => unreachable!(),
        }

        Ok(())
    }

    /// Runs `record`, retrying it as its `retry` clause says until it meets its expectation:
    /// what the last attempt gave, and whether that meets the expectation.
    pub async fn run_record(
        &mut self,
        record: Record<D::ColumnType>,
    ) -> (RecordOutput<D::ColumnType>, Result<(), TestError>) {
        let (retry, loc) = match &record {
            Record::Statement { retry, loc, .. } => (retry.clone(), loc.clone()),
            Record::Query { retry, loc, .. } => (retry.clone(), loc.clone()),
            Record::System { retry, loc, .. } => (retry.clone(), loc.clone()),
            _ => return self.run_record_async_no_retry(record).await,
        };

        let Some(retry) = retry else {
            return self.run_record_async_no_retry(record).await;
        };

        let (attempts, backoff) = match resolve_retry(&retry, &self.context.vars, &loc) {
            Ok(resolved) => resolved,
            Err(err) => return (RecordOutput::Nothing, Err(err)),
        };

        let mut attempt = 1;
        loop {
            let (output, verdict) = self.run_record_async_no_retry(record.clone()).await;
            if verdict.is_ok() || attempt == attempts {
                return (output, verdict);
            }
            tracing::warn!(
                target: "sqllogictest::retry",
                attempt,
                attempts,
                backoff = ?backoff,
                error = ?verdict,
                "retrying"
            );
            D::sleep(backoff).await;
            attempt += 1;
        }
    }

    async fn run_block(
        &mut self,
        records: &[Record<D::ColumnType>],
        range: Range<usize>,
    ) -> Vec<RecordOutcome<D::ColumnType>> {
        let mut outcomes = vec![];
        let first = range.start;
        let mut walker = match LoopWalker::new(records, range) {
            Ok(walker) => walker,
            Err(err) => {
                outcomes.push(RecordOutcome::new(first, RecordOutput::Nothing, Err(err)));
                return outcomes;
            }
        };
        loop {
            match walker.next(records, &mut self.context.vars) {
                Ok(Some(index)) => {
                    let (output, verdict) = self.run_record(records[index].clone()).await;
                    outcomes.push(RecordOutcome::new(index, output, verdict));
                }
                Ok(None) => break,
                Err(err) => {
                    outcomes.push(RecordOutcome::new(
                        walker.position(),
                        RecordOutput::Nothing,
                        Err(err),
                    ));
                    break;
                }
            }
        }
        outcomes
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn run_record_test(
        &mut self,
        record: Record<D::ColumnType>,
    ) -> (RecordOutput<D::ColumnType>, Result<(), TestError>) {
        block_on_tokio(self.run_record(record))
    }
}

/// What running a statement, a query or a system command gave.
#[derive(Debug)]
pub struct RecordOutcome<T: ColumnType> {
    /// The position of the record among the records run.
    pub index: usize,
    /// What the last attempt to run the record gave.
    pub output: RecordOutput<T>,
    /// Why `output` fails the record's expectation, `None` when it meets it.
    pub error: Option<TestError>,
}

impl<T: ColumnType> RecordOutcome<T> {
    fn new(index: usize, output: RecordOutput<T>, verdict: Result<(), TestError>) -> Self {
        Self {
            index,
            output,
            error: verdict.err(),
        }
    }
}

impl<D: AsyncDB, M: MakeConnection<Conn = D>> Runner<D, M> {
    /// Create a new test runner on the database, with the given connection maker.
    ///
    /// See [`MakeConnection`] for more details.
    pub fn new(make_conn: M) -> Self {
        Runner {
            partitioner: Arc::new(default_partitioner),
            conn: Connections::new(make_conn),
            check_options: CheckOptions {
                validator: default_validator,
                normalizer: default_normalizer,
                column_type_validator: default_column_validator,
                sort_mode: None,
                result_mode: None,
                hash_threshold: 0,
                show_column_names: true,
                flat_values: false,
                always_async: false,
                max_async_connections: DEFAULT_MAX_ASYNC_CONNECTIONS,
                compare_mode: CompareMode::Exact,
            },
            vars: RunVariables {
                labels: HashSet::new(),
                locals: RunnerLocals::default(),
                substitution_on: false,
                query_labels: Default::default(),
                retry_scale: 1.0,
            },
        }
    }

    /// Add a label for condition `skipif` and `onlyif`.
    pub fn add_label(&mut self, label: &str) {
        self.vars.labels.insert(label.to_string());
    }

    /// Set a local variable for substitution.
    pub fn set_var(&mut self, key: String, value: String) {
        self.vars.locals.set_var(key, value);
    }

    /// The values of `__TEST_DIR__` and `__RUN_ID__`, once a record used them: they differ on
    /// every run.
    pub fn per_run_values(&self) -> Vec<String> {
        match self.vars.locals.test_dir.get() {
            Some(_) => vec![self.vars.locals.test_dir(), self.vars.locals.run_id()],
            None => Vec::new(),
        }
    }

    pub fn with_normalizer(&mut self, normalizer: Normalizer) {
        self.check_options.normalizer = normalizer;
    }
    pub fn with_validator(&mut self, validator: Validator) {
        self.check_options.validator = validator;
    }

    pub fn with_column_validator(&mut self, validator: ColumnTypeValidator<D::ColumnType>) {
        self.check_options.column_type_validator = validator;
    }

    /// Set the partitioner for the runner. Only files that match the partitioner will be run.
    ///
    /// This only takes effect when running tests in parallel.
    pub fn with_partitioner(&mut self, partitioner: impl Partitioner + 'static) {
        self.partitioner = Arc::new(partitioner);
    }

    pub fn with_hash_threshold(&mut self, hash_threshold: usize) {
        self.check_options.hash_threshold = hash_threshold;
    }

    pub fn with_show_column_names(&mut self, show_column_names: bool) {
        self.check_options.show_column_names = show_column_names;
    }

    pub fn with_flat_values(&mut self, flat_values: bool) {
        self.check_options.flat_values = flat_values;
    }

    pub fn with_retry_scale(&mut self, retry_scale: f64) {
        self.vars.retry_scale = retry_scale;
    }

    /// Get the named connection from `pending` (if an in-flight task exists for it, wait for it
    /// first and hand its outcome to `report`) or from the connection pool (creating one if
    /// needed), with optional retry.
    async fn get_or_resume_named_conn<F>(
        &mut self,
        conn_name: ConnectionName,
        pending: &mut HashMap<ConnectionName, NamedTask<D>>,
        loc: &Location,
        sql: &str,
        retry: &Option<RetryConfig>,
        report: &mut F,
    ) -> Result<ConnectionTask<D>, TestError>
    where
        D: Send + 'static,
        F: FnMut(RecordOutcome<D::ColumnType>) -> Result<(), TestError>,
    {
        if let Some(handle) = pending.remove(&conn_name) {
            tracing::info!(target: "sqllogictest::wait", ?conn_name, "waiting for async task before reuse");
            let (mut task, outcome) = handle
                .await
                .expect("Background task panicked or was aborted");
            let (passed, errored) = (outcome.error.is_none(), errored(&outcome.output));
            report_outcome(report, outcome)?;
            match task.conn.take() {
                Some(conn) if !conn.is_closed() => {
                    task.conn = Some(conn);
                    task.context.vars = self.vars.clone();
                    task.context.check_options = self.check_options.clone();
                    return Ok(task);
                }
                Some(conn) => {
                    self.conn
                        .put(conn_name.clone(), conn, passed, errored)
                        .await
                }
                None => {}
            }
        }
        let (attempts, backoff) = resolve_retry_params(retry, &self.vars);
        let mut last_err = None;
        let mut conn_opt = None;
        for attempt in 0..attempts {
            match self.conn.get(conn_name.clone()).await {
                Ok(c) => {
                    conn_opt = Some(c);
                    break;
                }
                Err(e) => {
                    tracing::warn!(
                        target: "sqllogictest::retry",
                        attempt = attempt + 1,
                        attempts,
                        backoff = ?backoff,
                        "retrying connection"
                    );
                    last_err = Some(e);
                    if attempt + 1 < attempts {
                        D::sleep(backoff).await;
                    }
                }
            }
        }
        let conn = conn_opt.ok_or_else(|| TestError {
            loc: loc.clone(),
            kind: Box::new(TestErrorKind::Fail {
                sql: sql.to_owned(),
                err: Arc::new(last_err.unwrap()),
                kind: RecordKind::Statement,
            }),
        })?;
        Ok(ConnectionTask::new(
            Some(conn),
            self.vars.clone(),
            self.check_options.clone(),
            None,
        ))
    }

    /// Drain all in-flight named and anonymous async tasks, handing their outcomes to `report`
    /// and returning connections to the pool.
    async fn drain_all_pending<F>(
        &mut self,
        pending: &mut HashMap<ConnectionName, NamedTask<D>>,
        anon_pending: &mut Vec<AnonymousTask<D::ColumnType>>,
        report: &mut F,
    ) -> Result<(), TestError>
    where
        D: Send + 'static,
        F: FnMut(RecordOutcome<D::ColumnType>) -> Result<(), TestError>,
    {
        for (name, handle) in pending.drain() {
            tracing::info!(target: "sqllogictest::wait", ?name, "waiting for async task to complete");
            let (task, outcome) = handle
                .await
                .expect("Background task panicked or was aborted");
            tracing::info!(target: "sqllogictest::wait", ?name, "async task completed");
            let (passed, errored) = (outcome.error.is_none(), errored(&outcome.output));
            report_outcome(report, outcome)?;
            if let Some(conn) = task.conn {
                self.conn.put(name, conn, passed, errored).await;
            }
        }
        for handle in anon_pending.drain(..) {
            let outcome = handle
                .await
                .expect("Background task panicked or was aborted");
            report_outcome(report, outcome)?;
        }
        Ok(())
    }

    /// Run multiple records.
    ///
    /// The runner will stop early once a halt record is seen.
    ///
    /// Records with the `async` flag are dispatched and run concurrently with subsequent records.
    /// A `wait` record (or end of input) awaits all pending `async` tasks and returns connections
    /// to the pool.
    ///
    /// Records that do not need a connection (e.g. `system`, `control`) are run with `conn = None`.
    pub async fn run_multi_records(
        &mut self,
        records: impl IntoIterator<Item = Record<D::ColumnType>>,
    ) -> Result<(), TestError>
    where
        D: Send + 'static,
    {
        self.run_multi_records_reporting(records, |outcome| match outcome.error {
            Some(err) => Err(err),
            None => Ok(()),
        })
        .await
    }

    /// Runs multiple records like [`Runner::run_multi_records`], handing `report` the outcome
    /// of every statement, query and system command that runs, in the order they finish. A
    /// record that fails its expectation stops the run only when `report` returns an error:
    /// otherwise the run goes on, as it does for the records that follow a failed one in an
    /// update of the test files. A `let` that fails always stops the run, since the records
    /// that follow it use its variables.
    pub async fn run_multi_records_reporting(
        &mut self,
        records: impl IntoIterator<Item = Record<D::ColumnType>>,
        mut report: impl FnMut(RecordOutcome<D::ColumnType>) -> Result<(), TestError>,
    ) -> Result<(), TestError>
    where
        D: Send + 'static,
    {
        let report = &mut report;
        let mut semaphore: Arc<tokio::sync::Semaphore> = Arc::new(tokio::sync::Semaphore::new(
            self.check_options.max_async_connections,
        ));

        // exec_async named tasks in-flight, keyed by connection name.
        let mut pending: HashMap<ConnectionName, NamedTask<D>> = HashMap::new();

        // exec_async anonymous tasks in-flight (System or connectionless records).
        let mut anon_pending: Vec<AnonymousTask<D::ColumnType>> = Vec::new();

        let records = Arc::new(records.into_iter().collect_vec());
        let mut walker = LoopWalker::new(&records, 0..records.len())?;
        while let Some(index) = walker.next(&records, &mut self.vars)? {
            let record = records[index].clone();
            if let Record::Halt { .. } = record {
                break;
            }

            // Wait drains all in-flight tasks before continuing.
            if let Record::Wait { .. } = record {
                self.drain_all_pending(&mut pending, &mut anon_pending, report)
                    .await?;
                continue;
            }

            if let Record::Loop { .. } = record {
                self.drain_all_pending(&mut pending, &mut anon_pending, report)
                    .await?;
                self.run_concurrent_loop(&records, index, walker.end_of(index), report)
                    .await?;
                continue;
            }

            let is_exec_async = match &record {
                Record::Statement { exec_async, .. }
                | Record::Query { exec_async, .. }
                | Record::System { exec_async, .. } => {
                    *exec_async || self.check_options.always_async
                }
                _ => false,
            };

            match record {
                // ── Statement / Query ────────────────────────────────────────────────────
                Record::Statement {
                    ref connection,
                    ref sql,
                    ref loc,
                    ref retry,
                    ..
                }
                | Record::Query {
                    ref connection,
                    ref sql,
                    ref loc,
                    ref retry,
                    ..
                } => {
                    let conn_name = connection.clone();

                    if is_exec_async {
                        match &conn_name {
                            ConnectionName::Named { .. } => {
                                // Explicitly named connection: wait for any in-flight task on it,
                                // then spawn the new async task tracked under the same name.
                                let mut task = self
                                    .get_or_resume_named_conn(
                                        conn_name.clone(),
                                        &mut pending,
                                        loc,
                                        sql,
                                        retry,
                                        report,
                                    )
                                    .await?;
                                let permit = acquire_permit(&semaphore).await;
                                let handle = tokio::spawn(async move {
                                    let _permit = permit;
                                    let (output, verdict) = task.run_record(record).await;
                                    (task, RecordOutcome::new(index, output, verdict))
                                });
                                pending.insert(conn_name, handle);
                            }
                            ConnectionName::Default => {
                                // No explicit connection: create a fresh anonymous connection.
                                let conn = self.conn.make_new().await.map_err(|e| TestError {
                                    loc: loc.clone(),
                                    kind: Box::new(TestErrorKind::Fail {
                                        sql: sql.clone(),
                                        err: Arc::new(e),
                                        kind: RecordKind::Statement,
                                    }),
                                })?;
                                let mut task = ConnectionTask::new(
                                    Some(conn),
                                    self.vars.clone(),
                                    self.check_options.clone(),
                                    None,
                                );
                                let permit = acquire_permit(&semaphore).await;
                                let handle = tokio::spawn(async move {
                                    let _permit = permit;
                                    let (output, verdict) = task.run_record(record).await;
                                    RecordOutcome::new(index, output, verdict)
                                });
                                anon_pending.push(handle);
                            }
                        }
                    } else {
                        let (attempts, backoff) = match retry {
                            Some(rc) => resolve_retry(rc, &self.vars, loc)?,
                            None => (1, Duration::ZERO),
                        };
                        let mut last = None;
                        for attempt in 0..attempts {
                            let mut task = match self
                                .get_or_resume_named_conn(
                                    conn_name.clone(),
                                    &mut pending,
                                    loc,
                                    sql,
                                    &None,
                                    report,
                                )
                                .await
                            {
                                Ok(task) => task,
                                Err(conn_err) => match conn_err.kind() {
                                    TestErrorKind::Fail { err, .. } => ConnectionTask::new(
                                        None,
                                        self.vars.clone(),
                                        self.check_options.clone(),
                                        Some(err),
                                    ),
                                    _ => return Err(conn_err),
                                },
                            };
                            let (output, verdict) =
                                task.run_record_async_no_retry(record.clone()).await;
                            self.vars = task.context.vars.clone();
                            self.check_options = task.context.check_options.clone();
                            let passed = verdict.is_ok();
                            if let Some(conn) = task.conn {
                                self.conn
                                    .put(conn_name.clone(), conn, passed, errored(&output))
                                    .await;
                            }
                            if !passed && attempt + 1 < attempts {
                                tracing::warn!(
                                    target: "sqllogictest::retry",
                                    attempt = attempt + 1,
                                    attempts,
                                    backoff = ?backoff,
                                    error = ?verdict,
                                    "retrying"
                                );
                                D::sleep(backoff).await;
                            }
                            last = Some((output, verdict));
                            if passed {
                                break;
                            }
                        }
                        let (output, verdict) = last.expect("a record runs at least once");
                        report_outcome(report, RecordOutcome::new(index, output, verdict))?;
                    }
                }

                // ── Let ──────────────────────────────────────────────────────────────────
                // Let has no exec_async; always runs synchronously on its connection.
                Record::Let {
                    ref connection,
                    ref sql,
                    ref loc,
                    ..
                } => {
                    let conn_name = connection.clone();
                    let mut task = self
                        .get_or_resume_named_conn(
                            conn_name.clone(),
                            &mut pending,
                            loc,
                            sql,
                            &None,
                            report,
                        )
                        .await?;
                    task.run_record(record).await.1?;
                    self.vars = task.context.vars.clone();
                    self.check_options = task.context.check_options.clone();
                    self.conn
                        .put(conn_name, task.conn.unwrap(), true, false)
                        .await;
                }

                // ── System ───────────────────────────────────────────────────────────────
                // System has no connection field; async tasks go into anon_pending.
                _ => {
                    let mut task = ConnectionTask::new(
                        None,
                        self.vars.clone(),
                        self.check_options.clone(),
                        None,
                    );
                    if is_exec_async {
                        let permit = acquire_permit(&semaphore).await;
                        let handle = tokio::spawn(async move {
                            let _permit = permit;
                            let (output, verdict) = task.run_record(record).await;
                            RecordOutcome::new(index, output, verdict)
                        });
                        anon_pending.push(handle);
                    } else {
                        let (output, verdict) = task.run_record(record).await;
                        report_outcome(report, RecordOutcome::new(index, output, verdict))?;
                        self.vars = task.context.vars;
                        let old_limit = self.check_options.max_async_connections;
                        self.check_options = task.context.check_options;
                        // Resync the semaphore if max_async_connections changed (e.g. via a
                        // `control max-async-connections` record).  No tasks are in-flight when
                        // a control record is processed so it is safe to replace the semaphore.
                        if self.check_options.max_async_connections != old_limit {
                            semaphore = Arc::new(tokio::sync::Semaphore::new(
                                self.check_options.max_async_connections,
                            ));
                        }
                    }
                }
            }
        }

        self.drain_all_pending(&mut pending, &mut anon_pending, report)
            .await
    }

    async fn run_concurrent_loop<F>(
        &mut self,
        records: &Arc<Vec<Record<D::ColumnType>>>,
        begin: usize,
        end: usize,
        report: &mut F,
    ) -> Result<(), TestError>
    where
        D: Send + 'static,
        F: FnMut(RecordOutcome<D::ColumnType>) -> Result<(), TestError>,
    {
        let Record::Loop {
            loc,
            variables,
            values,
            ..
        } = &records[begin]
        else {
            unreachable!("not a loop");
        };
        if let Some(record) = records[begin + 1..end]
            .iter()
            .find(|record| !runs_in_concurrent_loop(record))
        {
            let record = record.to_string();
            return Err(TestErrorKind::LoopFail {
                reason: format!(
                    "`{}` cannot run in a concurrent loop",
                    record.lines().next().unwrap_or_default()
                ),
            }
            .at(loc.clone()));
        }
        let iterations = loop_iterations(loc, variables, values, &self.vars)?;
        let mut handles = Vec::with_capacity(iterations.len());
        let mut failure = None;
        for values in iterations {
            let conn = match self.conn.make_new().await {
                Ok(conn) => conn,
                Err(err) => {
                    failure = Some(
                        TestErrorKind::LoopFail {
                            reason: format!("cannot connect for an iteration: {err}"),
                        }
                        .at(loc.clone()),
                    );
                    break;
                }
            };
            let mut vars = self.vars.clone();
            bind(&mut vars, variables, values);
            let mut task = ConnectionTask::new(Some(conn), vars, self.check_options.clone(), None);
            let records = Arc::clone(records);
            handles.push(tokio::spawn(async move {
                let outcomes = task.run_block(&records, begin + 1..end).await;
                if let Some(conn) = task.conn.as_mut() {
                    conn.shutdown().await;
                }
                outcomes
            }));
        }
        let mut outcomes = vec![];
        for handle in handles {
            outcomes.extend(handle.await.expect("an iteration panicked or was aborted"));
        }
        for outcome in outcomes {
            report_outcome(report, outcome)?;
        }
        failure.map_or(Ok(()), Err)
    }

    /// Run multiple records.
    ///
    /// The runner will stop early once a halt record is seen.
    ///
    /// To acquire the result of each record, manually call `run` for each record instead.
    #[cfg(any(test, feature = "testing"))]
    pub fn run_multi_test(
        &mut self,
        records: impl IntoIterator<Item = Record<D::ColumnType>>,
    ) -> Result<(), TestError>
    where
        D: Send + 'static,
    {
        block_on_tokio(self.run_multi_records(records))
    }

    /// Run a sqllogictest script.
    pub async fn run_script(&mut self, script: &str) -> Result<(), TestError>
    where
        D: Send + 'static,
    {
        let records = parse(script).expect("failed to parse sqllogictest");
        self.run_multi_records(records).await
    }

    /// Run a sqllogictest script with a given script name.
    pub async fn run_script_with_name(
        &mut self,
        script: &str,
        name: impl Into<Arc<str>>,
    ) -> Result<(), TestError>
    where
        D: Send + 'static,
    {
        let records = parse_with_name(script, name).expect("failed to parse sqllogictest");
        self.run_multi_records(records).await
    }

    /// Run a sqllogictest file.
    pub async fn run_file(&mut self, filename: impl AsRef<Path>) -> Result<(), TestError>
    where
        D: Send + 'static,
    {
        let records = parse_file(filename)?;
        self.run_multi_records(records).await
    }

    /// Run a sqllogictest script.
    #[cfg(any(test, feature = "testing"))]
    pub fn run_script_test(&mut self, script: &str) -> Result<(), TestError>
    where
        D: Send + 'static,
    {
        block_on_tokio(self.run_script(script))
    }

    /// Run a sqllogictest script with a given script name.
    #[cfg(any(test, feature = "testing"))]
    pub fn run_script_with_name_test(
        &mut self,
        script: &str,
        name: impl Into<Arc<str>>,
    ) -> Result<(), TestError>
    where
        D: Send + 'static,
    {
        block_on_tokio(self.run_script_with_name(script, name))
    }

    /// Run a sqllogictest file.
    #[cfg(any(test, feature = "testing"))]
    pub fn run_file_test(&mut self, filename: impl AsRef<Path>) -> Result<(), TestError>
    where
        D: Send + 'static,
    {
        block_on_tokio(self.run_file(filename))
    }
}

impl<D: AsyncDB, M: MakeConnection<Conn = D>> Runner<D, M> {
    /// Shutdown all connections in the runner.
    pub async fn shutdown_async(&mut self) {
        tracing::debug!("shutting down runner...");
        self.conn.shutdown_all().await;
    }

    /// Shutdown all connections in the runner.
    pub fn shutdown(&mut self) {
        block_on(self.shutdown_async());
    }
}

/// Mode for updating test files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpdateMode {
    /// Update files with actual output, preserving original formatting when content matches.
    Override,
    /// Update files with actual output, normalizing formatting even when content matches.
    OverrideWithFormat,
    /// Reformat files without running queries.
    Format,
    /// When a test fails, prepend a skipif directive with the given label and reason.
    SkipFailed { label: String, reason: String },
}

/// Updates the specified [`Record`] with the [`RecordOutput`] produced
/// by a Database, returning `Some(new_record)`, for [`UpdateMode::Override`] and
/// [`UpdateMode::OverrideWithFormat`].
///
/// A query's new header carries no type letters `column_type_validator` does not check, and
/// a new error is expected under `----`, matched as exact text.
///
/// If an update is not supported or not necessary, returns `None`
#[allow(clippy::too_many_arguments)]
pub fn update_record_with_output<T: ColumnType>(
    record: &Record<T>,
    record_output: &RecordOutput<T>,
    sqlstate: Option<&str>,
    col_separator: &str,
    validator: Validator,
    normalizer: Normalizer,
    column_type_validator: ColumnTypeValidator<T>,
    update_mode: &UpdateMode,
) -> Option<Record<T>> {
    let force_override = matches!(update_mode, UpdateMode::OverrideWithFormat);
    match (record.clone(), record_output) {
        (_, RecordOutput::Nothing) => None,
        (
            Record::Query {
                expected: QueryExpect::Results { results, .. },
                ..
            },
            _,
        ) if result_file(&results).is_some() => None,
        // statement, query
        (
            Record::Statement {
                sql,
                loc,
                conditions,
                connection,
                expected,
                retry,
                exec_async,
            },
            RecordOutput::Query {
                error: None, rows, ..
            },
        ) => {
            // statement ok
            // SELECT ...
            //
            // This case can be used when we want to only ensure the query succeeds,
            // but don't care about the output.
            // DuckDB has a few of these.
            Some(Record::Statement {
                sql,
                loc,
                conditions,
                connection,
                expected: match expected {
                    StatementExpect::Count(_) => StatementExpect::Count(rows.len() as u64),
                    StatementExpect::Ok | StatementExpect::Error(_) => StatementExpect::Ok,
                    maybe @ StatementExpect::Maybe(_) => maybe,
                },
                retry,
                exec_async,
            })
        }
        // query, statement
        (
            Record::Query {
                sql,
                loc,
                conditions,
                connection,
                expected: _,
                retry,
                exec_async,
            },
            RecordOutput::Statement { error: None, count },
        ) => {
            if *count > 0 {
                tracing::warn!(
                    "DB returned StatementComplete({}) for a Query record; preserving Query with empty results",
                    count
                );
            }
            Some(Record::Query {
                sql,
                loc,
                conditions,
                connection,
                expected: QueryExpect::Results {
                    results: Vec::new(),
                    types: Vec::new(),
                    sort_mode: None,
                    result_mode: None,
                    label: None,
                },
                retry,
                exec_async,
            })
        }
        // statement, statement
        (
            Record::Statement {
                loc,
                conditions,
                connection,
                sql,
                expected,
                retry,
                exec_async,
            },
            RecordOutput::Statement { count, error },
        ) => match (error, expected) {
            // Ok
            (None, expected) => Some(Record::Statement {
                sql,
                loc,
                conditions,
                connection,
                expected: match expected {
                    StatementExpect::Count(_) => StatementExpect::Count(*count),
                    StatementExpect::Error(_) | StatementExpect::Ok => StatementExpect::Ok,
                    maybe @ StatementExpect::Maybe(_) => maybe,
                },
                retry,
                exec_async,
            }),
            // Error match
            (
                Some(e),
                StatementExpect::Error(expected_error) | StatementExpect::Maybe(expected_error),
            ) if expected_error
                .message()
                .is_match(&e.to_string(), None, false) =>
            {
                expected_error
                    .with_actual_sqlstate(sqlstate)
                    .map(|error| Record::Statement {
                        sql,
                        expected: match record {
                            Record::Statement {
                                expected: StatementExpect::Maybe(_),
                                ..
                            } => StatementExpect::Maybe(error),
                            _ => StatementExpect::Error(error),
                        },
                        loc,
                        conditions,
                        connection,
                        retry,
                        exec_async,
                    })
            }
            // Error mismatch, update expected error
            (Some(e), r) => {
                let reference = match &r {
                    StatementExpect::Error(e) | StatementExpect::Maybe(e) => Some(e),
                    StatementExpect::Count(_) | StatementExpect::Ok => None,
                };
                let error = ExpectedError::from_actual_error(reference, &e.to_string(), sqlstate);
                Some(Record::Statement {
                    sql,
                    expected: match r {
                        StatementExpect::Maybe(_) => StatementExpect::Maybe(error),
                        _ => StatementExpect::Error(error),
                    },
                    loc,
                    conditions,
                    connection,
                    retry,
                    exec_async,
                })
            }
        },
        // query, query
        (
            Record::Query {
                loc,
                conditions,
                connection,
                sql,
                expected,
                retry,
                exec_async,
            },
            RecordOutput::Query { types, rows, error },
        ) => match (error, expected) {
            // Error match
            (Some(e), QueryExpect::Error(expected_error))
                if expected_error
                    .message()
                    .is_match(&e.to_string(), None, false) =>
            {
                expected_error
                    .with_actual_sqlstate(sqlstate)
                    .map(|error| Record::Query {
                        sql,
                        expected: QueryExpect::Error(error),
                        loc,
                        conditions,
                        connection,
                        retry,
                        exec_async,
                    })
            }
            // Error mismatch
            (Some(e), r) => {
                let reference = match &r {
                    QueryExpect::Error(e) => Some(e),
                    QueryExpect::Results { .. } => None,
                };
                Some(Record::Query {
                    sql,
                    expected: QueryExpect::Error(ExpectedError::from_actual_error(
                        reference,
                        &e.to_string(),
                        sqlstate,
                    )),
                    loc,
                    conditions,
                    connection,
                    retry,
                    exec_async,
                })
            }
            (
                None,
                QueryExpect::Results {
                    label: Some(_),
                    results,
                    ..
                },
            ) if results.is_empty() => None,
            (None, expected) => {
                let results_match = match &expected {
                    QueryExpect::Error(_) => false, // Expected error but got success
                    QueryExpect::Results {
                        results: expected_results,
                        ..
                    } => validator(normalizer, rows, expected_results),
                };

                let results = match &expected {
                    QueryExpect::Results {
                        results: expected_results,
                        ..
                    } if expected_results.iter().any(|l| has_value_regex(l))
                        && expected_results.len() == rows.len() =>
                    {
                        expected_results
                            .iter()
                            .zip(rows)
                            .map(|(line, row)| {
                                if line_matches(normalizer, line, row) {
                                    line.clone()
                                } else {
                                    row.join(col_separator)
                                }
                            })
                            .collect()
                    }
                    // If validation succeeds and formatting normalization is not forced, preserve
                    // original.
                    QueryExpect::Results {
                        results: expected_results,
                        ..
                    } if results_match && !force_override => expected_results.clone(),
                    // If the expected snapshot contains `<slt:ignore>` markers, preserve them
                    // in the override output and only substitute the fragments that diverge.
                    QueryExpect::Results {
                        results: expected_results,
                        ..
                    } if expected_results.iter().any(|l| contains_ignore_marker(l)) => {
                        let actual_rows = rows
                            .iter()
                            .map(|cols| cols.join(col_separator))
                            .collect_vec();
                        // Mirror default_validator: align each row independently when the
                        // counts match, so an ignored cell can't absorb an adjacent row.
                        if expected_results.len() == actual_rows.len() {
                            expected_results
                                .iter()
                                .zip(actual_rows.iter())
                                .map(|(e, a)| align_with_ignore_marker_checked(e, a))
                                .collect()
                        } else {
                            let expected_snapshot = expected_results.join("\n");
                            let actual_snapshot = actual_rows.join("\n");
                            let aligned = align_with_ignore_marker_checked(
                                &expected_snapshot,
                                &actual_snapshot,
                            );
                            aligned.split('\n').map(|s| s.to_string()).collect()
                        }
                    }
                    // Otherwise, regenerate with proper formatting.
                    _ => rows.iter().map(|cols| cols.join(col_separator)).collect(),
                };
                let (sort_mode, result_mode, label) = match expected {
                    QueryExpect::Results {
                        sort_mode,
                        result_mode,
                        label,
                        ..
                    } => (sort_mode, result_mode, label),
                    QueryExpect::Error(_) => (None, None, None),
                };
                Some(Record::Query {
                    sql,
                    loc,
                    conditions,
                    connection,
                    expected: QueryExpect::Results {
                        results,
                        types: header_types(
                            types,
                            sort_mode.is_none() && label.is_some(),
                            column_type_validator,
                        ),
                        sort_mode,
                        result_mode,
                        label,
                    },
                    retry,
                    exec_async,
                })
            }
        },
        (
            Record::System {
                loc,
                conditions,
                command,
                stdout: _,
                retry,
                exec_async,
            },
            RecordOutput::System {
                stdout: actual_stdout,
                error: None,
            },
        ) => Some(Record::System {
            loc,
            conditions,
            command,
            stdout: actual_stdout.clone(),
            retry,
            exec_async,
        }),

        // No update possible, return the original record
        _ => None,
    }
}

/// The type letters of a query header written for columns of the `actual` types: those types
/// when `column_type_validator` checks them, otherwise none, or one `?` per column before a
/// label right after them, which the parser would read as the types.
fn header_types<T: ColumnType>(
    actual: &[T],
    before_label: bool,
    column_type_validator: ColumnTypeValidator<T>,
) -> Vec<T> {
    if !column_type_validator(&actual.to_vec(), &Vec::new()) {
        return actual.to_vec();
    }
    if !before_label {
        return Vec::new();
    }
    actual
        .iter()
        .map(|t| T::from_char('?').unwrap_or_else(|| t.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DefaultColumnType;

    #[test]
    fn a_diff_of_large_results_that_share_nothing_ends_and_is_cut_short() {
        let expected = (0..200_000).map(|i| format!("{i}\n")).collect::<String>();
        let actual = (0..200_000).map(|i| format!("-{i}\n")).collect::<String>();
        let start = std::time::Instant::now();
        let diff = line_diff(&expected, &actual, false);
        assert!(start.elapsed() < Duration::from_secs(30));
        assert_eq!(diff.lines().count(), DIFF_LINES + 1);
        assert!(diff.ends_with(&format!("... {} more lines", 400_000 - DIFF_LINES)));
    }

    #[test]
    fn test_query_replacement_no_changes() {
        let record = "query   I?\n\
                    select * from foo;\n\
                    ----\n\
                    3      4";
        TestCase {
            // keep the input values
            input: record,

            // Model a run that produced a 3,4 as output
            record_output: query_output(
                &[&["3", "4"]],
                vec![DefaultColumnType::Integer, DefaultColumnType::Any],
            ),

            expected: Some(record),
        }
        .run()
    }

    #[test]
    fn test_query_replacement() {
        TestCase {
            // input should be ignored
            input: "query III\n\
                    select * from foo;\n\
                    ----\n\
                    1 2",

            // Model a run that produced a 3,4 as output
            record_output: query_output(
                &[&["3", "4"]],
                vec![DefaultColumnType::Integer, DefaultColumnType::Any],
            ),

            expected: Some(
                "query I?\n\
                 select * from foo;\n\
                 ----\n\
                 3 4",
            ),
        }
        .run()
    }

    #[test]
    fn test_query_replacement_no_input() {
        TestCase {
            // input has no query results
            input: "query\n\
                    select * from foo;\n\
                    ----",

            // Model a run that produced a 3,4 as output
            record_output: query_output(
                &[&["3", "4"]],
                vec![DefaultColumnType::Integer, DefaultColumnType::Any],
            ),

            expected: Some(
                "query I?\n\
                 select * from foo;\n\
                 ----\n\
                 3 4",
            ),
        }
        .run()
    }

    #[test]
    fn test_query_replacement_no_output() {
        TestCase {
            // input has no query results
            input: "query III\n\
                    select * from foo;\n\
                    ----",

            // Model nothing was output
            record_output: RecordOutput::Nothing,

            // No update
            expected: None,
        }
        .run()
    }

    #[test]
    fn test_query_replacement_preserves_ignore_markers() {
        // From improve_override.md: override must keep `<slt:ignore>` markers and only
        // substitute fragments that diverge from actual.
        TestCase {
            input: "query I\n\
                    select * from foo;\n\
                    ----\n\
                    <slt:ignore>\n\
                    2\n\
                    <slt:ignore>\n\
                    8",

            record_output: query_output(
                &[&["1"], &["2"], &["3"], &["4"]],
                vec![DefaultColumnType::Integer],
            ),

            expected: Some(
                "query I\n\
                 select * from foo;\n\
                 ----\n\
                 <slt:ignore>\n\
                 2\n\
                 <slt:ignore>\n\
                 4",
            ),
        }
        .run()
    }

    #[test]
    fn test_query_replacement_preserves_ignore_markers_when_matching() {
        // When actual already matches, override preserves the original expected verbatim.
        TestCase {
            input: "query I\n\
                    select * from foo;\n\
                    ----\n\
                    <slt:ignore>\n\
                    2\n\
                    <slt:ignore>\n\
                    4",

            record_output: query_output(
                &[&["1"], &["2"], &["3"], &["4"]],
                vec![DefaultColumnType::Integer],
            ),

            expected: Some(
                "query I\n\
                 select * from foo;\n\
                 ----\n\
                 <slt:ignore>\n\
                 2\n\
                 <slt:ignore>\n\
                 4",
            ),
        }
        .run()
    }

    #[test]
    fn test_query_replacement_error() {
        TestCase {
            // input has no query results
            input: "query III\n\
                    select * from foo;\n\
                    ----",

            // Model a run that produced a "MyAwesomeDB Error"
            record_output: query_output_error("MyAwesomeDB Error"),

            expected: Some(
                "query error\n\
                 select * from foo;\n\
                 ----\n\
                 TestError: MyAwesomeDB Error",
            ),
        }
        .run()
    }

    #[test]
    fn test_query_replacement_error_multiline() {
        TestCase {
            // input has no query results
            input: "query III\n\
                    select * from foo;\n\
                    ----",

            // Model a run that produced a "MyAwesomeDB Error"
            record_output: query_output_error("MyAwesomeDB Error\n\nCaused by:\n  Inner Error"),

            expected: Some(
                "query error
select * from foo;
----
TestError: MyAwesomeDB Error

Caused by:
  Inner Error",
            ),
        }
        .run()
    }

    #[test]
    fn test_statement_query_output() {
        TestCase {
            // input has no query results
            input: "statement ok\n\
                    create table foo;",

            // Model a run that produced a 3,4 as output
            record_output: query_output(
                &[&["3", "4"]],
                vec![DefaultColumnType::Integer, DefaultColumnType::Any],
            ),

            expected: Some(
                "statement ok\n\
                 create table foo;",
            ),
        }
        .run()
    }

    #[test]
    fn test_query_no_results_output() {
        TestCase {
            // input has no query results
            input: "query III\n\
                    select * from foo;\n\
                    ----",

            // Model a run that produced a query with no results, but scheme is still correct
            record_output: query_output(
                &[],
                vec![
                    DefaultColumnType::Integer,
                    DefaultColumnType::Integer,
                    DefaultColumnType::Integer,
                ],
            ),

            expected: Some(
                "query III\n\
                 select * from foo;",
            ),
        }
        .run()
    }

    #[test]
    fn test_statement_output() {
        TestCase {
            // statement that has no output
            input: "statement ok\n\
                    insert into foo values(2);",

            // Model a run that produced a statement output
            record_output: statement_output(3),

            // Note the the output does not include 3 (statement
            // count) Rationale is if the record is statement count
            // <n>, n will be updated to real count. If the record is
            // statement ok (which means we don't care the number of
            // affected rows), it won't be updated.
            expected: Some(
                "statement ok\n\
                 insert into foo values(2);",
            ),
        }
        .run()
    }

    #[test]
    fn test_statement_error_to_ok() {
        TestCase {
            // statement expected error
            input: "statement error\n\
                    insert into foo values(2);",

            // Model a run that produced a statement output
            record_output: statement_output(3),

            expected: Some(
                "statement ok\n\
                 insert into foo values(2);",
            ),
        }
        .run()
    }

    #[test]
    fn test_statement_error_no_error() {
        TestCase {
            // statement expected error
            input: "statement error\n\
                    insert into foo values(2);",

            // Model a run that produced an error message
            record_output: statement_output_error("foo"),

            // Input didn't have an expected error, so output is not to expect the message, then no
            // update
            expected: None,
        }
        .run()
    }

    #[test]
    fn test_statement_error_new_error() {
        TestCase {
            // statement expected error
            input: "statement error bar\n\
                    insert into foo values(2);",

            // Model a run that produced an error message
            record_output: statement_output_error("foo"),

            // expect the output includes foo
            expected: Some(
                "statement error\n\
                 insert into foo values(2);\n\
                 ----\n\
                 TestError: foo",
            ),
        }
        .run()
    }

    #[test]
    fn test_statement_error_new_error_multiline() {
        TestCase {
            // statement expected error
            input: "statement error bar\n\
                    insert into foo values(2);",

            // Model a run that produced an error message
            record_output: statement_output_error("foo\n\nCaused by:\n  Inner Error"),

            // expect the output includes foo
            expected: Some(
                "statement error
insert into foo values(2);
----
TestError: foo

Caused by:
  Inner Error",
            ),
        }
        .run()
    }

    #[test]
    fn test_statement_error_gets_sqlstate() {
        TestCase {
            input: "statement error foo\n\
                    insert into foo values(2);",
            record_output: statement_output_error("foo"),
            expected: Some(
                "statement error (23505) foo\n\
                 insert into foo values(2);",
            ),
        }
        .run_with_sqlstate(Some("23505"), strict_column_validator)
    }

    #[test]
    fn test_statement_error_without_message_gets_sqlstate() {
        TestCase {
            input: "statement error\n\
                    insert into foo values(2);",
            record_output: statement_output_error("foo"),
            expected: Some(
                "statement error (22012)\n\
                 insert into foo values(2);",
            ),
        }
        .run_with_sqlstate(Some("22012"), strict_column_validator)
    }

    #[test]
    fn test_statement_error_new_error_with_sqlstate() {
        TestCase {
            input: "statement error (42P01) bar\n\
                    insert into foo values(2);",
            record_output: statement_output_error("foo"),
            expected: Some(
                "statement error (42703)\n\
                 insert into foo values(2);\n\
                 ----\n\
                 TestError: foo",
            ),
        }
        .run_with_sqlstate(Some("42703"), strict_column_validator)
    }

    #[test]
    fn test_statement_error_keeps_sqlstate_of_error_without_one() {
        TestCase {
            input: "statement error (42P01) foo\n\
                    insert into foo values(2);",
            record_output: statement_output_error("foo"),
            expected: None,
        }
        .run_with_sqlstate(None, strict_column_validator);
        TestCase {
            input: "statement error (42P01) bar\n\
                    insert into foo values(2);",
            record_output: statement_output_error("foo"),
            expected: Some(
                "statement error (42P01)\n\
                 insert into foo values(2);\n\
                 ----\n\
                 TestError: foo",
            ),
        }
        .run_with_sqlstate(None, strict_column_validator)
    }

    #[test]
    fn test_statement_maybe_gets_sqlstate() {
        TestCase {
            input: "statement maybe foo\n\
                    insert into foo values(2);",
            record_output: statement_output_error("foo"),
            expected: Some(
                "statement maybe (40001) foo\n\
                 insert into foo values(2);",
            ),
        }
        .run_with_sqlstate(Some("40001"), strict_column_validator)
    }

    #[test]
    fn test_query_error_sqlstate() {
        TestCase {
            input: "query error (42601)\n\
                    select 1;\n\
                    ----\n\
                    TestError: foo",
            record_output: query_output_error("foo"),
            expected: None,
        }
        .run_with_sqlstate(Some("42601"), strict_column_validator);
        TestCase {
            input: "query error (42601)\n\
                    select 1;\n\
                    ----\n\
                    TestError: foo",
            record_output: query_output_error("foo"),
            expected: Some(
                "query error (22012)\n\
                 select 1;\n\
                 ----\n\
                 TestError: foo",
            ),
        }
        .run_with_sqlstate(Some("22012"), strict_column_validator)
    }

    #[test]
    fn test_statement_error_ok_to_error() {
        TestCase {
            // statement was ok
            input: "statement ok\n\
                    insert into foo values(2);",

            // Model a run that produced an error message
            record_output: statement_output_error("foo"),

            // expect the output includes foo
            expected: Some(
                "statement error\n\
                 insert into foo values(2);\n\
                 ----\n\
                 TestError: foo",
            ),
        }
        .run()
    }

    #[test]
    fn test_statement_error_ok_to_error_multiline() {
        TestCase {
            // statement was ok
            input: "statement ok\n\
                    insert into foo values(2);",

            // Model a run that produced an error message
            record_output: statement_output_error("foo\n\nCaused by:\n  Inner Error"),

            // expect the output includes foo
            expected: Some(
                "statement error
insert into foo values(2);
----
TestError: foo

Caused by:
  Inner Error",
            ),
        }
        .run()
    }

    #[test]
    fn test_statement_error_special_chars() {
        TestCase {
            // statement expected error
            input: "statement error tbd\n\
                    inser into foo values(2);",

            // Model a run that produced an error message that contains regex special characters
            record_output: statement_output_error(
                "The operation (inser) is not supported. Did you mean [insert]?",
            ),

            // expect the output includes foo
            expected: Some(
                "statement error\n\
                 inser into foo values(2);\n\
                 ----\n\
                 TestError: The operation (inser) is not supported. Did you mean [insert]?",
            ),
        }
        .run()
    }

    #[test]
    fn test_statement_keep_error_regex_when_matches() {
        TestCase {
            // statement expected error
            input: "statement error TestError: The operation \\([a-z]+\\) is not supported.*\n\
                    inser into foo values(2);",

            // Model a run that produced an error message that contains regex special characters
            record_output: statement_output_error(
                "The operation (inser) is not supported. Did you mean [insert]?",
            ),

            // no update expected
            expected: None,
        }
        .run()
    }

    #[test]
    fn test_statement_maybe_stays_maybe() {
        TestCase {
            input: "statement maybe conflict\ninsert into foo values(2);",
            record_output: statement_output_error("deadlock"),
            expected: Some(
                "statement maybe\ninsert into foo values(2);\n----\nTestError: deadlock\n",
            ),
        }
        .run();
        TestCase {
            input: "statement maybe conflict\ninsert into foo values(2);",
            record_output: statement_output_error("write conflict"),
            expected: None,
        }
        .run();
        TestCase {
            input: "statement maybe conflict\ninsert into foo values(2);",
            record_output: statement_output(1),
            expected: Some("statement maybe conflict\ninsert into foo values(2);"),
        }
        .run();
        TestCase {
            input: "statement maybe conflict\nselect 1;",
            record_output: query_output(&[&["1"]], vec![DefaultColumnType::Integer]),
            expected: Some("statement maybe conflict\nselect 1;"),
        }
        .run();
    }

    #[test]
    fn test_query_label_alone_is_left_as_it_is() {
        TestCase {
            input: "query I nosort q1\nselect * from foo;\n----\n",
            record_output: query_output(&[&["1"]], vec![DefaultColumnType::Integer]),
            expected: None,
        }
        .run()
    }

    #[test]
    fn test_query_results_in_a_file_are_never_written() {
        TestCase {
            input: "query I\nselect * from foo;\n----\n<FILE>:data/foo.csv",
            record_output: query_output(&[&["1"]], vec![DefaultColumnType::Integer]),
            expected: None,
        }
        .run();
        TestCase {
            input: "query I\nselect * from foo;\n----\n<FILE>:data/foo.csv",
            record_output: query_output_error("no table foo"),
            expected: None,
        }
        .run()
    }

    #[test]
    fn test_query_replacement_keeps_matching_regex_lines() {
        TestCase {
            input: "query IT\nselect * from foo;\n----\n\
                    1\t<REGEX>:a.*\n2\t<REGEX>:b.*\n3\t<!REGEX>:c.*",
            record_output: query_output(
                &[&["1", "abc"], &["2", "xyz"], &["3", "def"]],
                vec![DefaultColumnType::Integer, DefaultColumnType::Text],
            ),
            expected: Some(
                "query IT\nselect * from foo;\n----\n1\t<REGEX>:a.*\n2 xyz\n3\t<!REGEX>:c.*",
            ),
        }
        .run()
    }

    #[test]
    fn test_default_validator_regex_values() {
        let actual = |rows: &[&[&str]]| {
            rows.iter()
                .map(|row| row.iter().map(|v| v.to_string()).collect_vec())
                .collect_vec()
        };
        let expected = |lines: &[&str]| lines.iter().map(|l| l.to_string()).collect_vec();
        let check = |rows: &[&[&str]], lines: &[&str]| {
            default_validator(default_normalizer, &actual(rows), &expected(lines))
        };
        assert!(check(&[&["a\\nb", "x"]], &["<REGEX>:a\nb\tx"]));
        assert!(check(&[&["a\\tb"]], &["<REGEX>:a\\tb"]));
        assert!(check(&[&["a\\\\b"]], &["<REGEX>:a\\\\b"]));
        assert!(!check(&[&["ab"]], &["<REGEX>:a"]));
        assert!(check(&[&["ab"]], &["<!REGEX>:a"]));
        assert!(!check(&[&["ab"]], &["<REGEX>:("]));
        assert!(check(&[&["v"], &["ab"]], &["v", "<REGEX>:a."]));
        assert!(!check(&[&["v"], &["ab"]], &["<REGEX>:a."]));
        assert!(check(
            &[&["1", "foo bar"]],
            &["<REGEX>:\\d\tfoo<slt:ignore>"]
        ));
        assert!(!check(&[&["1", "x"]], &["<REGEX>:\\d"]));
        assert_eq!(unescape("a\\nb\\\\n\\"), "a\nb\\n\\");
    }

    #[test]
    fn test_parse_result_file() {
        assert_eq!(
            parse_result_file("a|b\r\n1|\"x|\"\"y\"\"\"\n\n|\"\"\n\"multi\nline\"|2").unwrap(),
            vec![
                vec!["1".to_owned(), "x|\"y\"".to_owned()],
                vec!["NULL".to_owned(), "NULL".to_owned()],
                vec!["multi\nline".to_owned(), "2".to_owned()],
            ]
        );
        assert_eq!(parse_result_file("").unwrap_err(), "the file has no header");
        assert_eq!(
            parse_result_file("a\n\"open\n").unwrap_err(),
            "a quote is not closed"
        );
    }

    #[test]
    fn test_query_error_special_chars() {
        TestCase {
            // statement expected error
            input: "query error tbd\n\
                    selec *;",

            // Model a run that produced an error message that contains regex special characters
            record_output: query_output_error(
                "The operation (selec) is not supported. Did you mean [select]?",
            ),

            // expect the output includes foo
            expected: Some(
                "query error\n\
                 selec *;\n\
                 ----\n\
                 TestError: The operation (selec) is not supported. Did you mean [select]?",
            ),
        }
        .run()
    }

    #[test]
    fn test_query_error_special_chars_when_matches() {
        TestCase {
            // statement expected error
            input: "query error TestError: The operation \\([a-z]+\\) is not supported.*\n\
                    selec *;",

            // Model a run that produced an error message that contains regex special characters
            record_output: query_output_error(
                "The operation (selec) is not supported. Did you mean [select]?",
            ),

            // no update expected
            expected: None,
        }
        .run()
    }

    #[test]
    fn test_query_error_to_results_without_unchecked_types() {
        TestCase {
            input: "query error MyAwesomeDB Error\n\
                    select a, b from foo;",
            record_output: query_output(
                &[&["a", "b"], &["3", "4"]],
                vec![DefaultColumnType::Integer, DefaultColumnType::Any],
            ),
            expected: Some(
                "query\n\
                 select a, b from foo;\n\
                 ----\n\
                 a b\n\
                 3 4",
            ),
        }
        .run_with(default_column_validator)
    }

    #[test]
    fn test_query_error_to_results_with_checked_types() {
        TestCase {
            input: "query error\n\
                    select a, b from foo;\n\
                    ----\n\
                    MyAwesomeDB Error",
            record_output: query_output(
                &[&["3", "4"]],
                vec![DefaultColumnType::Integer, DefaultColumnType::Any],
            ),
            expected: Some(
                "query I?\n\
                 select a, b from foo;\n\
                 ----\n\
                 3 4",
            ),
        }
        .run()
    }

    #[test]
    fn test_query_replacement_without_unchecked_types() {
        TestCase {
            input: "query ok retry 3 backoff 1s\n\
                    select a, b from foo;\n\
                    ----\n\
                    a b\n\
                    1 2",
            record_output: query_output(
                &[&["a", "b"], &["3", "4"]],
                vec![DefaultColumnType::Integer, DefaultColumnType::Integer],
            ),
            expected: Some(
                "query retry 3 backoff 1s\n\
                 select a, b from foo;\n\
                 ----\n\
                 a b\n\
                 3 4",
            ),
        }
        .run_with(default_column_validator)
    }

    #[test]
    fn test_query_replacement_with_sort_mode_without_unchecked_types() {
        TestCase {
            input: "query ?? rowsort\n\
                    insert into foo values (1, 2) returning a, b, c;\n\
                    ----\n\
                    a b\n\
                    1 2",
            record_output: query_output(
                &[&["a", "b", "c"], &["1", "2", "3"]],
                vec![
                    DefaultColumnType::Integer,
                    DefaultColumnType::Integer,
                    DefaultColumnType::Integer,
                ],
            ),
            expected: Some(
                "query rowsort\n\
                 insert into foo values (1, 2) returning a, b, c;\n\
                 ----\n\
                 a b c\n\
                 1 2 3",
            ),
        }
        .run_with(default_column_validator)
    }

    #[test]
    fn test_query_replacement_with_label_has_a_type_per_column() {
        TestCase {
            input: "query I my_label\n\
                    select a, b from foo;\n\
                    ----\n\
                    1",
            record_output: query_output(
                &[&["1", "2"]],
                vec![DefaultColumnType::Integer, DefaultColumnType::Integer],
            ),
            expected: Some(
                "query ?? my_label\n\
                 select a, b from foo;\n\
                 ----\n\
                 1 2",
            ),
        }
        .run_with(default_column_validator)
    }

    #[test]
    fn test_statement_error_to_ok_with_rows() {
        TestCase {
            input: "statement error\n\
                    select 1;\n\
                    ----\n\
                    TestError: no",
            record_output: query_output(&[&["?column?"], &["1"]], vec![DefaultColumnType::Any]),
            expected: Some(
                "statement ok\n\
                 select 1;",
            ),
        }
        .run()
    }

    #[test]
    fn test_system_failure_is_left_as_it_is() {
        TestCase {
            input: "system ok\n\
                    echo 1\n\
                    ----\n\
                    1\n",
            record_output: RecordOutput::System {
                stdout: None,
                error: Some(Arc::new(TestError("exit status: 1".to_string()))),
            },
            expected: None,
        }
        .run()
    }

    #[test]
    fn test_record_output_ignoring() {
        let values = ["tmpAbC1".to_string(), "/tmp/.tmpAbC1".to_string()];
        let RecordOutput::Query { rows, error, .. } = RecordOutput::Query {
            types: vec![DefaultColumnType::Text],
            rows: vec![
                vec!["path".to_string()],
                vec!["/tmp/.tmpAbC1/a.parquet".to_string()],
                vec!["db_tmpAbC1".to_string()],
            ],
            error: Some(Arc::new(TestError("'/tmp/.tmpAbC1' is locked".to_string()))),
        }
        .ignoring(&values) else {
            unreachable!()
        };
        assert_eq!(
            rows,
            vec![
                vec!["path".to_string()],
                vec!["<slt:ignore>/a.parquet".to_string()],
                vec!["db_<slt:ignore>".to_string()],
            ]
        );
        assert_eq!(
            error.unwrap().to_string(),
            "TestError: '<slt:ignore>' is locked"
        );
    }

    #[derive(Debug)]
    struct TestCase<'a> {
        input: &'a str,
        record_output: RecordOutput<DefaultColumnType>,
        expected: Option<&'a str>,
    }

    impl TestCase<'_> {
        #[track_caller]
        fn run(self) {
            self.run_with(strict_column_validator)
        }

        #[track_caller]
        fn run_with(self, column_type_validator: ColumnTypeValidator<DefaultColumnType>) {
            self.run_with_sqlstate(None, column_type_validator)
        }

        #[track_caller]
        fn run_with_sqlstate(
            self,
            sqlstate: Option<&str>,
            column_type_validator: ColumnTypeValidator<DefaultColumnType>,
        ) {
            let Self {
                input,
                record_output,
                expected,
            } = self;
            println!("TestCase");
            println!("**input:\n{input}\n");
            println!("**record_output:\n{record_output:#?}\n");
            println!("**expected:\n{}\n", expected.unwrap_or(""));
            let input = parse_to_record(input);
            let expected = expected.map(parse_to_record);
            let output = update_record_with_output(
                &input,
                &record_output,
                sqlstate,
                " ",
                default_validator,
                default_normalizer,
                column_type_validator,
                &UpdateMode::Override,
            );

            assert_eq!(
                &output,
                &expected,
                "\n\noutput:\n\n{}\n\nexpected:\n\n{}",
                output
                    .as_ref()
                    .map(|r| r.to_string())
                    .unwrap_or_else(|| "None".into()),
                expected
                    .as_ref()
                    .map(|r| r.to_string())
                    .unwrap_or_else(|| "None".into()),
            );
        }
    }

    fn parse_to_record(s: &str) -> Record<DefaultColumnType> {
        let mut records = parse(s).unwrap();
        assert_eq!(records.len(), 1);
        records.pop().unwrap()
    }

    /// Returns a RecordOutput that models the successful execution of a query
    fn query_output(
        rows: &[&[&str]],
        types: Vec<DefaultColumnType>,
    ) -> RecordOutput<DefaultColumnType> {
        let rows = rows
            .iter()
            .map(|cols| cols.iter().map(|c| c.to_string()).collect::<Vec<_>>())
            .collect::<Vec<_>>();

        RecordOutput::Query {
            types,
            rows,
            error: None,
        }
    }

    /// Returns a RecordOutput that models the error of a query
    fn query_output_error(error_message: &str) -> RecordOutput<DefaultColumnType> {
        RecordOutput::Query {
            types: vec![],
            rows: vec![],
            error: Some(Arc::new(TestError(error_message.to_string()))),
        }
    }

    fn statement_output(count: u64) -> RecordOutput<DefaultColumnType> {
        RecordOutput::Statement { count, error: None }
    }

    /// RecordOutput that models a statement with error
    fn statement_output_error(error_message: &str) -> RecordOutput<DefaultColumnType> {
        RecordOutput::Statement {
            count: 0,
            error: Some(Arc::new(TestError(error_message.to_string()))),
        }
    }

    #[derive(Debug)]
    struct TestError(String);
    impl std::error::Error for TestError {}
    impl std::fmt::Display for TestError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "TestError: {}", self.0)
        }
    }

    #[test]
    fn test_default_validator_ignore_simple() {
        let normalizer = default_normalizer;
        let actual = vec![vec!["foo".to_string(), "bar".to_string()]];
        let expected = vec!["foo<slt:ignore>bar".to_string()];
        assert!(default_validator(normalizer, &actual, &expected));
    }

    #[test]
    fn test_default_validator_ignore_multiple_fragments() {
        let normalizer = default_normalizer;
        let actual = vec![vec![
            "one".to_string(),
            "two".to_string(),
            "three".to_string(),
        ]];
        let expected = vec!["one<slt:ignore>three".to_string()];
        assert!(default_validator(normalizer, &actual, &expected));
    }

    #[test]
    fn test_default_validator_ignore_fail() {
        let normalizer = default_normalizer;
        let actual = vec![vec![
            "alpha".to_string(),
            "beta".to_string(),
            "gamma".to_string(),
        ]];
        let expected = vec!["alpha<slt:ignore>delta".to_string()];
        assert!(!default_validator(normalizer, &actual, &expected));
    }

    #[test]
    fn test_expected_error_multiline_ignore() {
        let err = ExpectedError::Multiline(
            "db error: ERROR: unrecognized configuration <slt:ignore>".to_string(),
        );
        assert!(err.is_match(
            r#"db error: ERROR: unrecognized configuration parameter "non_existed_variable""#,
            None,
            false
        ));
        assert!(!err.is_match("some other error", None, false));
    }

    #[test]
    fn test_expected_error_multiline_ignore_trailing() {
        // Marker at end allows any trailing content
        let err = ExpectedError::Multiline("db error: ERROR: <slt:ignore>".to_string());
        assert!(err.is_match("db error: ERROR: something unexpected here", None, false));
        assert!(!err.is_match("completely different message", None, false));
    }

    #[test]
    fn every_mismatch_of_a_file_shows_without_colors_too() {
        let mismatch = |sql: &str| TestErrorKind::QueryResultMismatch {
            sql: sql.into(),
            expected: "1".into(),
            actual: "2".into(),
        };
        let kinds = vec![mismatch("SELECT 1"), mismatch("SELECT 2")];
        for colorize in [false, true] {
            let text = TestErrorKind::CompositeMismatch {
                kinds: kinds.clone(),
            }
            .display(colorize)
            .to_string();
            assert!(text.starts_with("Multiple record mismatches (2 errors)\n"));
            assert!(text.contains("[SQL] SELECT 1\n") && text.contains("[SQL] SELECT 2\n"));
        }
    }
}
