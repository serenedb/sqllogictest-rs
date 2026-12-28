//! Sqllogictest parser.

use std::fmt;
use std::iter::Peekable;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use itertools::Itertools;
use regex::Regex;

use crate::ColumnType;

const RESULTS_DELIMITER: &str = "----";

pub(crate) const IGNORE_MARKER: &str = "<slt:ignore>";

pub(crate) const REGEX_PREFIX: &str = "<REGEX>:";
pub(crate) const NOT_REGEX_PREFIX: &str = "<!REGEX>:";
pub(crate) const FILE_PREFIX: &str = "<FILE>:";

/// Returns true if the given snapshot contains the ignore marker.
pub(crate) fn contains_ignore_marker(s: &str) -> bool {
    s.contains(IGNORE_MARKER)
}

pub(crate) fn result_file(results: &[String]) -> Option<&str> {
    match results {
        [line] => line.strip_prefix(FILE_PREFIX),
        _ => None,
    }
}

pub(crate) fn result_hash(results: &[String]) -> Option<(usize, &str)> {
    let [line] = results else {
        return None;
    };
    let (count, hash) = line.trim().split_once(" values hashing to ")?;
    let count = count.parse().ok()?;
    (hash.len() == 32 && hash.bytes().all(|b| b.is_ascii_hexdigit())).then_some((count, hash))
}

pub(crate) fn is_regex(text: &str) -> bool {
    text.starts_with(REGEX_PREFIX) || text.starts_with(NOT_REGEX_PREFIX)
}

pub(crate) struct ValueRegex {
    regex: Regex,
    matches: bool,
}

impl ValueRegex {
    pub(crate) fn parse(text: &str) -> Option<Result<Self, regex::Error>> {
        let (pattern, matches) = if let Some(pattern) = text.strip_prefix(REGEX_PREFIX) {
            (pattern, true)
        } else {
            (text.strip_prefix(NOT_REGEX_PREFIX)?, false)
        };
        Some(
            regex::RegexBuilder::new(&format!(r"\A(?:{pattern})\z"))
                .dot_matches_new_line(true)
                .build()
                .map(|regex| Self { regex, matches }),
        )
    }

    pub(crate) fn accepts(&self, value: &str) -> bool {
        self.regex.is_match(value) == self.matches
    }
}

/// The location in source file.
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct Location {
    file: Arc<str>,
    line: u32,
    upper: Option<Arc<Location>>,
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.file, self.line)?;

        let mut upper = self.upper.as_ref();
        while let Some(location) = upper {
            write!(f, "\nat {}:{}", location.file, location.line)?;
            upper = location.upper.as_ref();
        }

        Ok(())
    }
}

impl Location {
    /// File path.
    pub fn file(&self) -> &str {
        &self.file
    }

    /// Line number.
    pub fn line(&self) -> u32 {
        self.line
    }

    fn new(file: impl Into<Arc<str>>, line: u32) -> Self {
        Self {
            file: file.into(),
            line,
            upper: None,
        }
    }

    /// Returns the location of next line.
    #[must_use]
    fn next_line(mut self) -> Self {
        self.line += 1;
        self
    }

    /// Returns the location of next level file.
    fn include(&self, file: &str) -> Self {
        Self {
            file: file.into(),
            line: 0,
            upper: Some(Arc::new(self.clone())),
        }
    }

    /// Reuse upper field for chain of locations
    pub fn add_next_location(&mut self, next: Arc<Self>) {
        self.upper = Some(next);
    }
}

/// Retry attempts configuration
#[derive(Debug, Clone, PartialEq)]
pub enum RetryAttempts {
    /// Direct numeric value
    Count(usize),
    /// Environment variable name to read from (includes '$' prefix)
    EnvVar(String),
}

impl std::fmt::Display for RetryAttempts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RetryAttempts::Count(n) => write!(f, "{}", n),
            RetryAttempts::EnvVar(var) => write!(f, "{}", var),
        }
    }
}

/// Retry backoff configuration
#[derive(Debug, Clone, PartialEq)]
pub enum RetryBackoff {
    /// Direct duration value
    Duration(Duration),
    /// Environment variable name to read from (includes '$' prefix)
    EnvVar(String),
}

impl std::fmt::Display for RetryBackoff {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RetryBackoff::Duration(d) => write!(f, "{}", format_duration(*d)),
            RetryBackoff::EnvVar(var) => write!(f, "{}", var),
        }
    }
}

/// Formats a duration as the single token the parser reads back: `1s500ms`, where
/// [`humantime::format_duration`] writes `1s 500ms`.
fn format_duration(d: Duration) -> String {
    humantime::format_duration(d).to_string().replace(' ', "")
}

/// Configuration for retry behavior
#[derive(Debug, Clone, PartialEq)]
pub struct RetryConfig {
    /// Number of retry attempts
    pub attempts: RetryAttempts,
    /// Duration to wait between retries
    pub backoff: RetryBackoff,
}

/// Expectation for a statement.
#[derive(Debug, Clone, PartialEq)]
pub enum StatementExpect {
    /// Statement should succeed.
    Ok,
    /// Statement should succeed and affect the given number of rows.
    Count(u64),
    /// Statement should fail with the given error message.
    Error(ExpectedError),
    Maybe(ExpectedError),
}

#[derive(Debug, Clone, PartialEq)]
pub enum LoopValues {
    Range { start: i64, end: i64 },
    List(Vec<String>),
}

/// Expectation for a query.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryExpect<T: ColumnType> {
    /// Query should succeed and return the given results.
    Results {
        types: Vec<T>,
        sort_mode: Option<SortMode>,
        result_mode: Option<ResultMode>,
        label: Option<String>,
        results: Vec<String>,
    },
    /// Query should fail with the given error message.
    Error(ExpectedError),
}

impl<T: ColumnType> QueryExpect<T> {
    /// Creates a new [`QueryExpect`] with empty results.
    fn empty_results() -> Self {
        Self::Results {
            types: Vec::new(),
            sort_mode: None,
            result_mode: None,
            label: None,
            results: Vec::new(),
        }
    }
}

/// A single directive in a sqllogictest file.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Record<T: ColumnType> {
    /// An include copies all records from another files.
    Include {
        loc: Location,
        /// A glob pattern
        filename: String,
    },
    /// A statement is an SQL command that is to be evaluated but from which we do not expect to
    /// get results (other than success or failure).
    Statement {
        loc: Location,
        conditions: Vec<Condition>,
        connection: Connection,
        /// The SQL command.
        sql: String,
        expected: StatementExpect,
        /// Optional retry configuration
        retry: Option<RetryConfig>,
        /// If true, the runner will not wait for the result and will process the next record
        /// immediately. Use a `wait` record to wait for all pending async queries.
        exec_async: bool,
    },
    /// A query is an SQL command from which we expect to receive results. The result set might be
    /// empty.
    Query {
        loc: Location,
        conditions: Vec<Condition>,
        connection: Connection,
        /// The SQL command.
        sql: String,
        expected: QueryExpect<T>,
        /// Optional retry configuration
        retry: Option<RetryConfig>,
        /// If true, the runner will not wait for the result and will process the next record
        /// immediately. Use a `wait` record to wait for all pending async queries.
        exec_async: bool,
    },
    /// A wait record waits for all pending `async` queries to complete before proceeding.
    Wait {
        loc: Location,
    },
    /// A system command is an external command that is to be executed by the shell. Currently it
    /// must succeed and the output is ignored.
    #[non_exhaustive]
    System {
        loc: Location,
        conditions: Vec<Condition>,
        /// The external command.
        command: String,
        stdout: Option<String>,
        /// Optional retry configuration
        retry: Option<RetryConfig>,
        /// If true, the runner will not wait for the result and will process the next record
        /// immediately. Use a `wait` record to wait for all pending async system commands.
        exec_async: bool,
    },
    /// A sleep period.
    Sleep {
        loc: Location,
        duration: Duration,
    },
    /// Print a message to stdout.
    Print {
        loc: Location,
        text: String,
    },
    /// Subtest.
    Subtest {
        loc: Location,
        name: String,
    },
    /// A halt record merely causes sqllogictest to ignore the rest of the test script.
    /// For debugging use only.
    Halt {
        loc: Location,
    },
    /// Control statements.
    Control(Control),
    /// Set the maximum number of result values that will be accepted
    /// for a query.  If the number of result values exceeds this number,
    /// then an MD5 hash is computed of all values, and the resulting hash
    /// is the only result.
    ///
    /// If the threshold is 0, then hashing is never used.
    HashThreshold {
        loc: Location,
        threshold: u64,
    },
    /// Show column names or not. True by default.
    ShowColumnNames {
        loc: Location,
        value: bool,
    },
    /// Flatten all result values into a single column, instead of preserving the row structure.
    /// When enabled, the output will be a single column containing all values, regardless of their
    /// original row grouping.
    FlatValues {
        loc: Location,
        value: bool,
    },
    /// Condition statements, including `onlyif` and `skipif`.
    Condition(Condition),
    /// Connection statements to specify the connection to use for the following statement.
    Connection(Connection),
    Comment(Vec<String>),
    Newline,
    /// Internally injected record which should not occur in the test file.
    Injected(Injected),
    /// A let record binds SQL query results to variables.
    /// The query must return exactly 1 row with N columns matching the N variable names.
    Let {
        loc: Location,
        conditions: Vec<Condition>,
        connection: Connection,
        /// Variable names to bind the results to.
        variables: Vec<String>,
        /// The SQL query to execute.
        sql: String,
    },
    Loop {
        loc: Location,
        concurrent: bool,
        variables: Vec<String>,
        values: LoopValues,
    },
    EndLoop {
        loc: Location,
    },
    ResetLabel {
        loc: Location,
        label: String,
    },
    Skipped {
        loc: Location,
        reason: String,
        lines: Vec<String>,
        closed: bool,
    },
}

impl<T: ColumnType> Record<T> {
    /// Unparses the record to its string representation in the test file.
    ///
    /// # Panics
    /// If the record is an internally injected record which should not occur in the test file.
    pub fn unparse(&self, w: &mut impl std::io::Write) -> std::io::Result<()> {
        write!(w, "{self}")
    }
}

/// As is the standard for Display, does not print any trailing
/// newline except for records that always end with a blank line such
/// as Query and Statement.
impl<T: ColumnType> std::fmt::Display for Record<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Record::Include { loc: _, filename } => {
                write!(f, "include {filename}")
            }
            Record::Statement {
                loc: _,
                conditions: _,
                connection: _,
                sql,
                expected,
                retry,
                exec_async,
            } => {
                write!(f, "statement ")?;
                if *exec_async {
                    write!(f, "async ")?;
                }
                match expected {
                    StatementExpect::Ok => write!(f, "ok")?,
                    StatementExpect::Count(cnt) => write!(f, "count {cnt}")?,
                    StatementExpect::Error(err) => err.fmt_inline(f, "error")?,
                    StatementExpect::Maybe(err) => err.fmt_inline(f, "maybe")?,
                }
                if let Some(retry) = retry {
                    write!(f, " retry {} backoff {}", retry.attempts, retry.backoff)?;
                }
                writeln!(f)?;
                // statement always end with a blank line
                writeln!(f, "{sql}")?;

                if let StatementExpect::Error(err) | StatementExpect::Maybe(err) = expected {
                    err.fmt_multiline(f)?;
                }
                Ok(())
            }
            Record::Query {
                loc: _,
                conditions: _,
                connection: _,
                sql,
                expected,
                retry,
                exec_async,
            } => {
                write!(f, "query")?;
                if *exec_async {
                    write!(f, " async")?;
                }
                match expected {
                    QueryExpect::Results {
                        types,
                        sort_mode,
                        label,
                        ..
                    } => {
                        let types_str = types.iter().map(|c| c.to_char()).join("");
                        if !types_str.is_empty() {
                            write!(f, " {}", types_str)?;
                        }
                        if let Some(sort_mode) = sort_mode {
                            write!(f, " {}", sort_mode.as_str())?;
                        }
                        if let Some(label) = label {
                            write!(f, " {label}")?;
                        }
                    }
                    QueryExpect::Error(err) => {
                        write!(f, " ")?;
                        err.fmt_inline(f, "error")?
                    }
                }
                if let Some(retry) = retry {
                    write!(f, " retry {} backoff {}", retry.attempts, retry.backoff)?;
                }
                writeln!(f)?;
                writeln!(f, "{sql}")?;

                match expected {
                    QueryExpect::Results { results, .. } => {
                        write!(f, "{}", RESULTS_DELIMITER)?;
                        for result in results {
                            write!(f, "\n{result}")?;
                        }

                        // query always ends with a blank line
                        writeln!(f)?
                    }
                    QueryExpect::Error(err) => err.fmt_multiline(f)?,
                }
                Ok(())
            }
            Record::System {
                loc: _,
                conditions: _,
                command,
                stdout,
                retry,
                exec_async,
            } => {
                write!(f, "system ")?;
                if *exec_async {
                    write!(f, "async ")?;
                }
                write!(f, "ok")?;
                if let Some(retry) = retry {
                    write!(f, " retry {} backoff {}", retry.attempts, retry.backoff)?;
                }
                writeln!(f, "\n{command}")?;
                if let Some(stdout) = stdout {
                    writeln!(f, "----\n{}\n", stdout.trim())?;
                }
                Ok(())
            }
            Record::Sleep { loc: _, duration } => {
                write!(f, "sleep {}", format_duration(*duration))
            }
            Record::Print { loc: _, text } => {
                write!(f, "print {text}")
            }
            Record::Subtest { loc: _, name } => {
                write!(f, "subtest {name}")
            }
            Record::Halt { loc: _ } => {
                write!(f, "halt")
            }
            Record::Wait { loc: _ } => {
                write!(f, "wait")
            }
            Record::Control(c) => match c {
                Control::SortMode(m) => write!(f, "control sortmode {}", m.as_str()),
                Control::ResultMode(m) => write!(f, "control resultmode {}", m.as_str()),
                Control::Substitution(s) => write!(f, "control substitution {}", s.as_str()),
                Control::AlwaysAsync(s) => write!(f, "control always-async {}", s.as_str()),
                Control::MaxAsyncConnections(n) => write!(f, "control max-async-connections {}", n),
                Control::CompareMode(m) => write!(f, "control comparemode {}", m.as_str()),
            },
            Record::Condition(cond) => match cond {
                Condition::OnlyIf { label, comments } => {
                    write!(f, "onlyif {label}")?;
                    if !comments.is_empty() {
                        write!(f, " {}", comments.join(" "))?;
                    }
                    Ok(())
                }
                Condition::SkipIf { label, comments } => {
                    write!(f, "skipif {label}")?;
                    if !comments.is_empty() {
                        write!(f, " {}", comments.join(" "))?;
                    }
                    Ok(())
                }
            },
            Record::Connection(conn) => {
                if *conn == Connection::Default {
                    return write!(f, "connection default");
                }
                if let Connection::Named {
                    name,
                    ssl_mode,
                    port,
                    user,
                    password,
                    database,
                } = conn
                {
                    write!(f, "connection {name}")?;
                    // Only emit sslmode when non-default so existing .slt files
                    // round-trip without change.
                    if !matches!(ssl_mode, SslMode::Disable) {
                        write!(f, " sslmode={}", ssl_mode.as_str())?;
                    }
                    // Only emit port when explicitly set.
                    if !matches!(port, DBPort::Plain) {
                        write!(f, " port={}", port.as_str())?;
                    }
                    if let Some(user) = user {
                        write!(f, " user={user}")?;
                    }
                    if let Some(password) = password {
                        write!(f, " password={password}")?;
                    }
                    if let Some(database) = database {
                        write!(f, " database={database}")?;
                    }
                }
                Ok(())
            }
            Record::HashThreshold { loc: _, threshold } => {
                write!(f, "hash-threshold {threshold}")
            }
            Record::ShowColumnNames { loc: _, value } => {
                write!(f, "show-column-names {value}")
            }
            Record::FlatValues { loc: _, value } => {
                write!(f, "flat-values {value}")
            }
            Record::Comment(comment) => {
                let mut iter = comment.iter();
                write!(f, "#{}", iter.next().unwrap().trim_end())?;
                for line in iter {
                    write!(f, "\n#{}", line.trim_end())?;
                }
                Ok(())
            }
            Record::Newline => Ok(()), // Display doesn't end with newline
            Record::Injected(p) => panic!("unexpected injected record: {p:?}"),
            Record::Let {
                loc: _,
                conditions: _,
                connection: _,
                variables,
                sql,
            } => {
                write!(f, "let {}\n{sql}\n", variables.join(", "))
            }
            Record::Loop {
                loc: _,
                concurrent,
                variables,
                values,
            } => {
                let concurrent = if *concurrent { "concurrent" } else { "" };
                let variables = variables.join(",");
                match values {
                    LoopValues::Range { start, end } => {
                        write!(f, "{concurrent}loop {variables} {start} {end}")
                    }
                    LoopValues::List(values) => {
                        write!(f, "{concurrent}foreach {variables} {}", values.join(" "))
                    }
                }
            }
            Record::EndLoop { loc: _ } => write!(f, "endloop"),
            Record::ResetLabel { loc: _, label } => write!(f, "reset label {label}"),
            Record::Skipped {
                loc: _,
                reason,
                lines,
                closed,
            } => {
                write!(f, "mode skip")?;
                if !reason.is_empty() {
                    write!(f, " {reason}")?;
                }
                for line in lines {
                    write!(f, "\n{line}")?;
                }
                if *closed {
                    write!(f, "\nmode unskip")?;
                }
                Ok(())
            }
        }
    }
}

/// Returns true if `actual` matches `expected`, treating `<slt:ignore>` as a wildcard that
/// matches any substring. Each non-empty fragment between markers must appear in `actual` in
/// order. If `expected` contains no marker the comparison falls back to exact equality.
pub(crate) fn match_with_ignore_marker(expected: &str, actual: &str) -> bool {
    let fragments: Vec<&str> = expected.split(IGNORE_MARKER).collect();
    if fragments.len() == 1 {
        return expected == actual;
    }
    let allow_leading_data = fragments[0].is_empty();
    let allow_trailing_data = fragments[fragments.len() - 1].is_empty();

    let mut pos = 0;
    let mut at_start = true;
    for frag in fragments.iter().filter(|f| !f.is_empty()) {
        let Some(idx) = actual[pos..].find(frag) else {
            tracing::error!(
                "mismatch at: {}\nexpected: {}\nactual: {}",
                pos,
                frag,
                &actual[pos..]
            );
            return false;
        };
        if at_start && !allow_leading_data && idx > 0 {
            tracing::error!(
                "data found before first expected fragment:\nleading: {}\nexpected: {}",
                &actual[..idx],
                frag
            );
            return false;
        }
        at_start = false;
        pos += idx + frag.len();
    }
    if pos < actual.len() && !allow_trailing_data {
        tracing::error!(
            "extra data found after last expected fragment:\nremaining: {}",
            &actual[pos..]
        );
        return false;
    }
    true
}

/// Aligns `actual` against `expected` line-by-line
pub(crate) fn align_with_ignore_marker(expected: &str, actual: &str) -> String {
    // Takes expected marker-free and actual substring and tries to build new substring in output.
    // Depending on marker position, tries to eagerly adsorb suffix or prefix.
    fn transform<'a>(
        exp: &str,
        act: &'a str,
        has_left_marker: bool,
        has_right_marker: bool,
    ) -> &'a str {
        let act = if has_left_marker {
            std::iter::once(exp.len())
                .chain(exp.char_indices().rev().map(|(i, _)| i))
                .find_map(|end| act.find(&exp[..end]).map(|pos| &act[pos..]))
                .unwrap_or(act)
        } else {
            act
        };

        if has_right_marker {
            exp.char_indices()
                .find_map(|(i, _)| {
                    let suffix = &exp[i..];
                    act.rfind(suffix).map(|pos| &act[..pos + suffix.len()])
                })
                .unwrap_or(act)
        } else {
            act
        }
    }

    fn widen<'a>(source: &'a str, prev: &str, next: &str) -> &'a str {
        let start = prev.as_ptr() as usize - source.as_ptr() as usize;
        let total = prev.len() + IGNORE_MARKER.len() + next.len();
        &source[start..start + total]
    }

    let starts_with_ignore = expected.starts_with(IGNORE_MARKER);
    let ends_with_ignore = expected.ends_with(IGNORE_MARKER);

    let expected_chunks: Vec<_> = expected.split(IGNORE_MARKER).collect();
    let chunks_count = expected_chunks.len();

    let mut resp: Vec<&str> = Vec::with_capacity(chunks_count + 1);
    let mut pending: Option<&str> = None;
    let mut actual_rem = actual;

    for (i, chunk) in expected_chunks.into_iter().enumerate() {
        let found = if ends_with_ignore && i + 1 == chunks_count {
            Some(actual_rem.len())
        } else {
            actual_rem.find(chunk)
        };
        let Some(pos) = found else {
            pending = Some(match pending {
                Some(prev) => widen(expected, prev, chunk),
                None => chunk,
            });
            continue;
        };

        if let Some(prev) = pending.take() {
            resp.push(transform(prev, &actual_rem[..pos], i != 1, true));
            resp.push(chunk);
        } else if i == 0 && pos > 0 && !starts_with_ignore {
            resp.push(&actual_rem[..pos + chunk.len()]);
        } else {
            resp.push(chunk);
        }
        actual_rem = &actual_rem[pos + chunk.len()..];
    }

    let trailing_unmatched = pending.is_none() && !actual_rem.is_empty() && !ends_with_ignore;

    if let Some(prev) = pending {
        resp.push(transform(prev, actual_rem, chunks_count != 0, false));
    }

    let mut result = resp.into_iter().join(IGNORE_MARKER);
    if trailing_unmatched {
        result.push_str(actual_rem);
    }
    result
}

/// [`align_with_ignore_marker`] with a defensive post-check: the aligned string is itself
/// a wildcard pattern (it still carries `<slt:ignore>` markers), and a correct alignment
/// must match `actual` when read through those markers. If it doesn't, alignment produced
/// something inconsistent with actual — warn and fall back to the raw `actual`.
pub(crate) fn align_with_ignore_marker_checked(expected: &str, actual: &str) -> String {
    let aligned = align_with_ignore_marker(expected, actual);
    if !match_with_ignore_marker(&aligned, actual) {
        tracing::error!(
            target: "sqllogictest::align",
            "Aligned pattern does not match actual; falling back to raw actual.\nactual: {actual}\naligned: {aligned}",
        );
        return actual.to_string();
    }
    aligned
}

/// Expected error message after `error` or under `----`.
#[derive(Debug, Clone)]
pub enum ExpectedError {
    /// No expected error message.
    ///
    /// Any error message is considered as a match.
    Empty,
    /// An inline regular expression after `error`.
    ///
    /// The actual error message that matches the regex is considered as a match.
    Inline(Regex),
    /// A multiline error message under `----`, ends with 2 consecutive empty lines.
    ///
    /// The actual error message that's exactly the same as the expected one is considered as a
    /// match.
    Multiline(String),
    SqlState(String, Box<ExpectedError>),
}

impl ExpectedError {
    fn parse_inline_tokens(tokens: &[&str]) -> Result<Self, ParseErrorKind> {
        let (sqlstate, tokens) = Self::split_sqlstate(tokens);
        Ok(Self::new(sqlstate, Self::new_inline(tokens.join(" "))?))
    }

    fn split_sqlstate<'a, 'b>(tokens: &'a [&'b str]) -> (Option<String>, &'a [&'b str]) {
        let sqlstate = tokens.first().and_then(|token| {
            regex::Regex::new(r"^\(([0-9A-Z]{5})\)$")
                .unwrap()
                .captures(token)
                .and_then(|captures| captures.get(1))
                .map(|sqlstate| sqlstate.as_str().to_string())
        });
        match sqlstate {
            Some(sqlstate) => (Some(sqlstate), &tokens[1..]),
            None => (None, tokens),
        }
    }

    fn new(sqlstate: Option<String>, message: Self) -> Self {
        match sqlstate {
            Some(sqlstate) => Self::SqlState(sqlstate, Box::new(message)),
            None => message,
        }
    }

    pub fn message(&self) -> &Self {
        match self {
            Self::SqlState(_, message) => message,
            message => message,
        }
    }

    pub fn sqlstate(&self) -> Option<&str> {
        match self {
            Self::SqlState(sqlstate, _) => Some(sqlstate),
            _ => None,
        }
    }

    fn set_message(&mut self, message: Self) {
        match self {
            Self::SqlState(_, current) => **current = message,
            current => *current = message,
        }
    }

    /// Creates an inline expected error message from a regex string.
    ///
    /// If the regex is empty, it's considered as [`ExpectedError::Empty`].
    fn new_inline(regex: String) -> Result<Self, ParseErrorKind> {
        if regex.is_empty() {
            Ok(Self::Empty)
        } else {
            let regex =
                Regex::new(&regex).map_err(|_| ParseErrorKind::InvalidErrorMessage(regex))?;
            Ok(Self::Inline(regex))
        }
    }

    fn is_empty(&self) -> bool {
        matches!(self.message(), Self::Empty)
    }

    fn fmt_inline(&self, f: &mut fmt::Formatter<'_>, keyword: &str) -> fmt::Result {
        write!(f, "{keyword}")?;
        if let Some(sqlstate) = self.sqlstate() {
            write!(f, " ({sqlstate})")?;
        }
        if let Self::Inline(regex) = self.message() {
            write!(f, " {regex}")?;
        }
        Ok(())
    }

    /// Unparses the expected message with `----`, if it's multiline.
    fn fmt_multiline(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Self::Multiline(results) = self.message() {
            writeln!(f, "{}", RESULTS_DELIMITER)?;
            writeln!(f, "{}", results.trim())?;
            writeln!(f)?; // another empty line to indicate the end of multiline message
        }
        Ok(())
    }

    pub fn is_match(&self, err: &str, sqlstate: Option<&str>, reports_sqlstate: bool) -> bool {
        match self {
            Self::Empty => true,
            Self::Inline(regex) => regex.is_match(err),
            Self::Multiline(results) => match ValueRegex::parse(results) {
                Some(regex) => {
                    regex.is_ok_and(|regex| regex.accepts(&format!("{}\n", err.trim_end())))
                }
                None => match_with_ignore_marker(results.trim(), err.trim()),
            },
            Self::SqlState(expected_state, message) => {
                let state_matches = match sqlstate {
                    Some(state) => state == expected_state,
                    None => !reports_sqlstate,
                };
                state_matches && message.is_match(err, sqlstate, reports_sqlstate)
            }
        }
    }

    /// Creates an expected error message from the actual error message. Used by the runner
    /// to update the test cases with `--override`.
    ///
    /// The message is expected under `----` and matched as exact text, also when the
    /// reference is an inline regex: a reference under `----` keeps its `<slt:ignore>`
    /// markers where they still fit, so only the fragments that diverge change.
    pub fn from_actual_error(
        reference: Option<&Self>,
        actual_err: &str,
        actual_sqlstate: Option<&str>,
    ) -> Self {
        let trimmed_err = actual_err.trim();
        let body = match reference.map(Self::message) {
            Some(Self::Multiline(ref_body)) if contains_ignore_marker(ref_body) => {
                align_with_ignore_marker_checked(ref_body.trim(), trimmed_err)
            }
            _ => trimmed_err.to_string(),
        };
        let sqlstate = actual_sqlstate.or_else(|| reference.and_then(Self::sqlstate));
        // Even if the actual error is empty, we still use `Multiline` to indicate that
        // an exact empty error is expected, instead of any error by `Empty`.
        Self::new(sqlstate.map(str::to_owned), Self::Multiline(body))
    }

    pub fn with_actual_sqlstate(&self, actual_sqlstate: Option<&str>) -> Option<Self> {
        let actual_sqlstate = actual_sqlstate?;
        if self.sqlstate() == Some(actual_sqlstate) {
            return None;
        }
        Some(Self::new(
            Some(actual_sqlstate.to_owned()),
            self.message().clone(),
        ))
    }
}

impl std::fmt::Display for ExpectedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExpectedError::Empty => write!(f, "(any)"),
            ExpectedError::Inline(regex) => write!(f, "(regex) {}", regex),
            ExpectedError::Multiline(results) => write!(f, "(multiline) {}", results.trim()),
            ExpectedError::SqlState(sqlstate, message) => {
                write!(f, "(sqlstate) {} {}", sqlstate, message)
            }
        }
    }
}

impl PartialEq for ExpectedError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Empty, Self::Empty) => true,
            (Self::Inline(l0), Self::Inline(r0)) => l0.as_str() == r0.as_str(),
            (Self::Multiline(l0), Self::Multiline(r0)) => l0 == r0,
            (Self::SqlState(l0, l1), Self::SqlState(r0, r1)) => l0 == r0 && l1 == r1,
            _ => false,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
#[non_exhaustive]
pub enum Control {
    /// Control sort mode.
    SortMode(SortMode),
    /// control result mode.
    ResultMode(ResultMode),
    /// Control whether or not to substitute variables in the SQL.
    Substitution(bool),
    /// When on, all subsequent statement/query/system records are treated as async
    /// without needing to write `async` on each one.
    AlwaysAsync(bool),
    /// Limit the number of concurrently executing async tasks.
    /// `0` clears the limit (unlimited).
    MaxAsyncConnections(usize),
    CompareMode(CompareMode),
}

trait ControlItem: Sized {
    /// Try to parse from string.
    fn try_from_str(s: &str) -> Result<Self, ParseErrorKind>;

    /// Convert to string.
    fn as_str(&self) -> &'static str;
}

impl ControlItem for bool {
    fn try_from_str(s: &str) -> Result<Self, ParseErrorKind> {
        match s {
            "on" => Ok(true),
            "off" => Ok(false),
            _ => Err(ParseErrorKind::InvalidControl(s.to_string())),
        }
    }

    fn as_str(&self) -> &'static str {
        if *self {
            "on"
        } else {
            "off"
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Injected {
    /// Pseudo control command to indicate the begin of an include statement. Automatically
    /// injected by sqllogictest parser.
    BeginInclude(String),
    /// Pseudo control command to indicate the end of an include statement. Automatically injected
    /// by sqllogictest parser.
    EndInclude(String),
}

/// The condition to run a query.
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Condition {
    /// The statement or query is evaluated only if the label is seen.
    OnlyIf {
        label: String,
        comments: Vec<String>,
    },
    /// The statement or query is not evaluated if the label is seen.
    SkipIf {
        label: String,
        comments: Vec<String>,
    },
}

impl Condition {
    /// Evaluate condition on given `label`, returns whether to skip this record.
    pub(crate) fn should_skip<'a>(&'a self, labels: impl IntoIterator<Item = &'a str>) -> bool {
        match self {
            Condition::OnlyIf { label, .. } | Condition::SkipIf { label, .. }
                if VariableCondition::is(label) =>
            {
                false
            }
            Condition::OnlyIf { label, .. } => !labels.into_iter().contains(&label.as_str()),
            Condition::SkipIf { label, .. } => labels.into_iter().contains(&label.as_str()),
        }
    }

    pub(crate) fn skips_by_variables(
        &self,
        value_of: impl Fn(&str) -> Option<String>,
    ) -> Result<bool, String> {
        let (label, skip_if) = match self {
            Condition::OnlyIf { label, .. } => (label, false),
            Condition::SkipIf { label, .. } => (label, true),
        };
        if !VariableCondition::is(label) {
            return Ok(false);
        }
        for condition in VariableCondition::parse(label)? {
            let value = value_of(&condition.variable).ok_or_else(|| {
                format!("variable {} of `{label}` is not set", condition.variable)
            })?;
            if condition.holds(&value)? == skip_if {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Comparison {
    NotEqual,
    GreaterOrEqual,
    Greater,
    LessOrEqual,
    Less,
    Equal,
}

const COMPARISONS: [(&str, Comparison); 6] = [
    ("<>", Comparison::NotEqual),
    (">=", Comparison::GreaterOrEqual),
    (">", Comparison::Greater),
    ("<=", Comparison::LessOrEqual),
    ("<", Comparison::Less),
    ("=", Comparison::Equal),
];

#[derive(Debug, Clone, PartialEq, Eq)]
struct VariableCondition {
    variable: String,
    comparison: Comparison,
    value: String,
}

impl VariableCondition {
    fn is(label: &str) -> bool {
        label.contains(['<', '>', '='])
    }

    fn parse(label: &str) -> Result<Vec<Self>, String> {
        label
            .split("&&")
            .map(|part| {
                let (operator, comparison) = COMPARISONS
                    .iter()
                    .find(|(operator, _)| part.contains(operator))
                    .ok_or_else(|| format!("`{part}` of `{label}` compares nothing"))?;
                let [variable, value] = part.split(operator).collect_vec()[..] else {
                    return Err(format!(
                        "`{part}` of `{label}` is not <variable>{operator}<value>"
                    ));
                };
                let variable = variable.trim();
                if !is_valid_variable_name(variable) {
                    return Err(format!("`{variable}` of `{label}` is not a variable name"));
                }
                Ok(Self {
                    variable: variable.to_owned(),
                    comparison: *comparison,
                    value: value.trim().to_owned(),
                })
            })
            .collect()
    }

    fn holds(&self, actual: &str) -> Result<bool, String> {
        let number = |text: &str| {
            text.parse::<i64>()
                .map_err(|_| format!("`{text}` compared to {} is not an integer", self.variable))
        };
        Ok(match self.comparison {
            Comparison::Equal => actual == self.value,
            Comparison::NotEqual => actual != self.value,
            Comparison::Greater => number(actual)? > number(&self.value)?,
            Comparison::GreaterOrEqual => number(actual)? >= number(&self.value)?,
            Comparison::Less => number(actual)? < number(&self.value)?,
            Comparison::LessOrEqual => number(actual)? <= number(&self.value)?,
        })
    }
}

/// SSL mode for a named connection.
#[derive(Default, Debug, PartialEq, Eq, Hash, Clone)]
pub enum SslMode {
    /// No TLS. This is the default.
    #[default]
    Disable,
    /// Attempt TLS, fall back to plain if unavailable.
    Prefer,
    /// Require TLS; fail if unavailable.
    Require,
}

impl SslMode {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "disable" => Some(Self::Disable),
            "prefer" => Some(Self::Prefer),
            "require" => Some(Self::Require),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Prefer => "prefer",
            Self::Require => "require",
        }
    }
}

#[derive(Default, Debug, PartialEq, Eq, Hash, Clone)]
pub enum DBPort {
    #[default]
    Plain,
    Ssl,
}

impl DBPort {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "plain" => Some(Self::Plain),
            "ssl" => Some(Self::Ssl),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Plain => "plain",
            Self::Ssl => "ssl",
        }
    }
}

/// The connection to use for the following statement.
#[derive(Default, Debug, PartialEq, Eq, Hash, Clone)]
pub enum Connection {
    /// The default connection if not specified or if the name is "default".
    #[default]
    Default,
    /// A named connection with an optional SSL mode, port, and user override.
    Named {
        name: String,
        /// SSL mode for this connection. Defaults to [`SslMode::Disable`].
        ssl_mode: SslMode,
        /// Port to use
        port: DBPort,
        /// Login user override (e.g. `user=alice`). `None` uses the runner's
        /// configured default user. Lets a test run statements as a second
        /// role, which is required to exercise authorization/RBAC.
        user: Option<String>,
        /// Login password override (e.g. `password=secret`). `None` uses the
        /// runner's configured default password. Lets a test authenticate (or
        /// deliberately fail to authenticate) with a specific password.
        password: Option<String>,
        /// Target database override (e.g. `database=other`). `None` uses the
        /// runner's configured default database. Lets a test open a specific
        /// database, which is required to exercise per-database privileges
        /// (e.g. CONNECT).
        database: Option<String>,
    },
}

impl Connection {
    fn new(
        name: impl AsRef<str>,
        ssl_mode: SslMode,
        port: DBPort,
        user: Option<String>,
        password: Option<String>,
        database: Option<String>,
    ) -> Self {
        match name.as_ref() {
            "default" => Self::Default,
            name => Self::Named {
                name: name.to_owned(),
                ssl_mode,
                port,
                user,
                password,
                database,
            },
        }
    }
}

/// Whether to apply sorting before checking the results of a query.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum SortMode {
    /// The default option. The results appear in exactly the order in which they were received
    /// from the database engine.
    NoSort,
    /// Gathers all output from the database engine then sorts it by rows.
    RowSort,
    /// It works like rowsort except that it does not honor row groupings. Each individual result
    /// value is sorted on its own.
    ValueSort,
}

impl ControlItem for SortMode {
    fn try_from_str(s: &str) -> Result<Self, ParseErrorKind> {
        match s {
            "nosort" => Ok(Self::NoSort),
            "rowsort" => Ok(Self::RowSort),
            "valuesort" => Ok(Self::ValueSort),
            _ => Err(ParseErrorKind::InvalidSortMode(s.to_string())),
        }
    }

    fn as_str(&self) -> &'static str {
        match self {
            Self::NoSort => "nosort",
            Self::RowSort => "rowsort",
            Self::ValueSort => "valuesort",
        }
    }
}

/// Whether the results should be parsed as value-wise or row-wise
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum ResultMode {
    /// Results are in a single column
    ValueWise,
    /// The default option where results are in columns separated by spaces
    RowWise,
}

impl ControlItem for ResultMode {
    fn try_from_str(s: &str) -> Result<Self, ParseErrorKind> {
        match s {
            "rowwise" => Ok(Self::RowWise),
            "valuewise" => Ok(Self::ValueWise),
            _ => Err(ParseErrorKind::InvalidSortMode(s.to_string())),
        }
    }

    fn as_str(&self) -> &'static str {
        match self {
            Self::RowWise => "rowwise",
            Self::ValueWise => "valuewise",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy, Default)]
pub enum CompareMode {
    #[default]
    Exact,
    DuckDB,
}

impl ControlItem for CompareMode {
    fn try_from_str(s: &str) -> Result<Self, ParseErrorKind> {
        match s {
            "exact" => Ok(Self::Exact),
            "duckdb" => Ok(Self::DuckDB),
            _ => Err(ParseErrorKind::InvalidControl(s.to_string())),
        }
    }

    fn as_str(&self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::DuckDB => "duckdb",
        }
    }
}

impl fmt::Display for ResultMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// The error type for parsing sqllogictest.
#[derive(thiserror::Error, Debug, PartialEq, Eq, Clone)]
#[error("parse error at {loc}: {kind}")]
pub struct ParseError {
    kind: ParseErrorKind,
    loc: Location,
}

impl ParseError {
    /// Returns the corresponding [`ParseErrorKind`] for this error.
    pub fn kind(&self) -> ParseErrorKind {
        self.kind.clone()
    }

    /// Returns the location from which the error originated.
    pub fn location(&self) -> Location {
        self.loc.clone()
    }
}

/// The error kind for parsing sqllogictest.
#[derive(thiserror::Error, Debug, Eq, PartialEq, Clone)]
#[non_exhaustive]
pub enum ParseErrorKind {
    #[error("unexpected token: {0:?}")]
    UnexpectedToken(String),
    #[error("unexpected EOF")]
    UnexpectedEOF,
    #[error("invalid sort mode: {0:?}")]
    InvalidSortMode(String),
    #[error("invalid line: {0:?}")]
    InvalidLine(String),
    #[error("invalid type character: {0:?} in type string")]
    InvalidType(char),
    #[error("invalid number: {0:?}")]
    InvalidNumber(String),
    #[error("invalid bool: {0:?}")]
    InvalidBool(String),
    #[error("invalid error message: {0:?}")]
    InvalidErrorMessage(String),
    #[error("duplicated error messages after error` and under `----`")]
    DuplicatedErrorMessage,
    #[error("invalid retry config: {0:?}")]
    InvalidRetryConfig(String),
    #[error("statement should have no result, use `query` instead")]
    StatementHasResults,
    #[error("invalid duration: {0:?}")]
    InvalidDuration(String),
    #[error("invalid control: {0:?}")]
    InvalidControl(String),
    #[error("invalid include file pattern: {0}")]
    InvalidIncludeFile(String),
    #[error("no files found for include file pattern: {0:?}")]
    EmptyIncludeFile(String),
    #[error("no such file")]
    FileNotFound,
    #[error("invalid variable name: {0:?}")]
    InvalidVariableName(String),
    #[error("invalid condition: {0}")]
    InvalidCondition(String),
    #[error("a condition must come right before a statement, query, system or let")]
    MisplacedCondition,
    #[error("loop without endloop")]
    UnclosedLoop,
    #[error("endloop without loop")]
    UnmatchedEndLoop,
    #[error("mode unskip without mode skip")]
    UnmatchedUnskip,
    #[error("statement maybe needs the error it accepts")]
    MissingExpectedError,
}

impl ParseErrorKind {
    fn at(self, loc: Location) -> ParseError {
        ParseError { kind: self, loc }
    }
}

/// Parse a sqllogictest script into a list of records.
pub fn parse<T: ColumnType>(script: &str) -> Result<Vec<Record<T>>, ParseError> {
    parse_with_name(script, "<unknown>")
}

/// Parse a sqllogictest script into a list of records with a given script name.
pub fn parse_with_name<T: ColumnType>(
    script: &str,
    name: impl Into<Arc<str>>,
) -> Result<Vec<Record<T>>, ParseError> {
    Ok(parse_with_spans(script, name)?
        .into_iter()
        .map(|(record, _)| record)
        .collect())
}

/// A record and the lines of its script it was parsed from: 0-based, the end exclusive, the
/// empty lines that end the record included.
pub type SpannedRecord<T> = (Record<T>, Range<usize>);

/// Parses a script like [`parse_with_name`], pairing every record with the lines it was parsed
/// from. An `include` is not expanded.
pub fn parse_with_spans<T: ColumnType>(
    script: &str,
    name: impl Into<Arc<str>>,
) -> Result<Vec<SpannedRecord<T>>, ParseError> {
    parse_inner(&Location::new(name, 0), script)
}

#[allow(clippy::collapsible_match)]
fn parse_inner<T: ColumnType>(
    loc: &Location,
    script: &str,
) -> Result<Vec<SpannedRecord<T>>, ParseError> {
    let mut lines = script.lines().enumerate().peekable();
    let mut records = vec![];
    let mut spans = vec![];
    let mut first_line = 0;
    let mut conditions = vec![];
    let mut connection = Connection::Default;
    let mut comments = vec![];
    let mut open_loops = vec![];

    while let Some((num, line)) = lines.next() {
        spans.resize(records.len(), first_line..num);
        if let Some(text) = line.strip_prefix('#') {
            if comments.is_empty() {
                first_line = num;
            }
            comments.push(text.to_string());
            if lines.peek().is_none() {
                // Special handling for the case where the last line is a comment.
                records.push(Record::Comment(comments));
                spans.push(first_line..num + 1);
                break;
            }
            continue;
        }
        if !comments.is_empty() {
            records.push(Record::Comment(comments));
            spans.push(first_line..num);
            comments = vec![];
        }
        first_line = num;

        if line.is_empty() {
            records.push(Record::Newline);
            continue;
        }

        let mut loc = loc.clone();
        loc.line = num as u32 + 1;

        let tokens: Vec<&str> = line.split_whitespace().collect();
        match tokens.as_slice() {
            [] => continue,
            ["include", included, _rest @ ..] => records.push(Record::Include {
                loc,
                filename: included.to_string(),
            }),
            ["halt", _rest @ ..] => {
                records.push(Record::Halt { loc });
            }
            ["subtest", name, _rest @ ..] => {
                records.push(Record::Subtest {
                    loc,
                    name: name.to_string(),
                });
            }
            ["sleep", dur, _rest @ ..] => {
                records.push(Record::Sleep {
                    duration: humantime::parse_duration(dur).map_err(|_| {
                        ParseErrorKind::InvalidDuration(dur.to_string()).at(loc.clone())
                    })?,
                    loc,
                });
            }
            ["print", rest @ ..] => {
                records.push(Record::Print {
                    text: rest.join(" "),
                    loc,
                });
            }
            [kind @ ("skipif" | "onlyif"), label, rest @ ..] => {
                if VariableCondition::is(label) {
                    VariableCondition::parse(label)
                        .map_err(|e| ParseErrorKind::InvalidCondition(e).at(loc.clone()))?;
                }
                let label = label.to_string();
                let comments = rest.iter().map(|s| s.to_string()).collect();
                let cond = if *kind == "skipif" {
                    Condition::SkipIf { label, comments }
                } else {
                    Condition::OnlyIf { label, comments }
                };
                conditions.push(cond.clone());
                records.push(Record::Condition(cond));
            }
            [kind @ ("loop" | "concurrentloop" | "foreach" | "concurrentforeach"), variables, values @ ..] =>
            {
                if !conditions.is_empty() {
                    return Err(ParseErrorKind::MisplacedCondition.at(loc));
                }
                let concurrent = kind.starts_with("concurrent");
                let variables = variables.split(',').map(str::to_owned).collect_vec();
                if let Some(bad) = variables.iter().find(|v| !is_valid_variable_name(v)) {
                    return Err(ParseErrorKind::InvalidVariableName(bad.clone()).at(loc));
                }
                let values = match values {
                    [start, end] if kind.ends_with("loop") && variables.len() == 1 => {
                        let number = |text: &str| {
                            text.parse::<i64>().map_err(|_| {
                                ParseErrorKind::InvalidNumber(text.to_owned()).at(loc.clone())
                            })
                        };
                        LoopValues::Range {
                            start: number(start)?,
                            end: number(end)?,
                        }
                    }
                    [_, ..] if kind.ends_with("foreach") => {
                        LoopValues::List(values.iter().map(|v| v.to_string()).collect())
                    }
                    _ => return Err(ParseErrorKind::InvalidLine(line.into()).at(loc)),
                };
                open_loops.push(loc.clone());
                records.push(Record::Loop {
                    loc,
                    concurrent,
                    variables,
                    values,
                });
            }
            ["endloop"] => {
                if !conditions.is_empty() {
                    return Err(ParseErrorKind::MisplacedCondition.at(loc));
                }
                if open_loops.pop().is_none() {
                    return Err(ParseErrorKind::UnmatchedEndLoop.at(loc));
                }
                records.push(Record::EndLoop { loc });
            }
            ["reset", "label", label] => {
                if !conditions.is_empty() {
                    return Err(ParseErrorKind::MisplacedCondition.at(loc));
                }
                records.push(Record::ResetLabel {
                    loc,
                    label: label.to_string(),
                });
            }
            ["mode", "skip", reason @ ..] => {
                if !conditions.is_empty() {
                    return Err(ParseErrorKind::MisplacedCondition.at(loc));
                }
                let mut depth = 1;
                let mut skipped = vec![];
                let mut closed = false;
                for (_, line) in &mut lines {
                    match line.split_whitespace().collect_vec()[..] {
                        ["mode", "skip", ..] => depth += 1,
                        ["mode", "unskip"] => {
                            depth -= 1;
                            if depth == 0 {
                                closed = true;
                                break;
                            }
                        }
                        _ => {}
                    }
                    skipped.push(line.to_owned());
                }
                records.push(Record::Skipped {
                    loc,
                    reason: reason.join(" "),
                    lines: skipped,
                    closed,
                });
            }
            ["mode", "unskip"] => return Err(ParseErrorKind::UnmatchedUnskip.at(loc)),
            ["connection", name, rest @ ..] => {
                let ssl_mode = rest
                    .iter()
                    .find_map(|token| token.strip_prefix("sslmode="))
                    .map(|val| {
                        SslMode::parse(val).ok_or_else(|| {
                            ParseErrorKind::InvalidControl(format!(
                                "unknown sslmode value: {val:?}, expected disable | prefer | require"
                            ))
                            .at(loc.clone())
                        })
                    })
                    .transpose()?
                    .unwrap_or_default();

                let port = rest
                    .iter()
                    .find_map(|token| token.strip_prefix("port="))
                    .map(|val| {
                        DBPort::parse(val).ok_or_else(|| {
                            ParseErrorKind::InvalidControl(format!(
                                "unknown port value: {val:?}, expected plain | ssl"
                            ))
                            .at(loc.clone())
                        })
                    })
                    .transpose()?
                    .unwrap_or_default();
                let user = rest
                    .iter()
                    .find_map(|token| token.strip_prefix("user="))
                    .map(|val| val.to_owned());
                let password = rest
                    .iter()
                    .find_map(|token| token.strip_prefix("password="))
                    .map(|val| val.to_owned());
                let database = rest
                    .iter()
                    .find_map(|token| token.strip_prefix("database="))
                    .map(|val| val.to_owned());
                let conn = Connection::new(name, ssl_mode, port, user, password, database);
                connection = conn.clone();
                records.push(Record::Connection(conn));
            }
            ["statement", res @ ..] => {
                let (exec_async, res) = if res.first() == Some(&"async") {
                    (true, &res[1..])
                } else {
                    (false, res)
                };
                let (mut expected, res) = match res {
                    ["ok", retry @ ..] => (StatementExpect::Ok, retry),
                    [kind @ ("error" | "maybe"), res @ ..] => {
                        let expect = |error| match *kind {
                            "error" => StatementExpect::Error(error),
                            _ => StatementExpect::Maybe(error),
                        };
                        let (sqlstate, retry) = ExpectedError::split_sqlstate(res);
                        if retry.len() == 4 && retry[0] == "retry" && retry[2] == "backoff" {
                            // `statement error retry <num> backoff <duration>`
                            // To keep syntax simple, let's assume the error message must be
                            // multiline.
                            (
                                expect(ExpectedError::new(sqlstate, ExpectedError::Empty)),
                                retry,
                            )
                        } else {
                            let error = ExpectedError::parse_inline_tokens(res)
                                .map_err(|e| e.at(loc.clone()))?;
                            (expect(error), &[][..])
                        }
                    }
                    ["count", count_str, retry @ ..] => {
                        let count = count_str.parse::<u64>().map_err(|_| {
                            ParseErrorKind::InvalidNumber((*count_str).into()).at(loc.clone())
                        })?;
                        (StatementExpect::Count(count), retry)
                    }
                    _ => return Err(ParseErrorKind::InvalidLine(line.into()).at(loc)),
                };

                let retry = parse_retry_config(res).map_err(|e| e.at(loc.clone()))?;

                let (sql, has_results) = parse_lines(&mut lines, &loc, Some(RESULTS_DELIMITER))?;

                if has_results {
                    if let StatementExpect::Error(e) | StatementExpect::Maybe(e) = &mut expected {
                        // If no inline error message is specified, it might be a multiline error.
                        if e.is_empty() {
                            e.set_message(
                                parse_multiline_error(&mut lines).map_err(|e| e.at(loc.clone()))?,
                            );
                        } else {
                            return Err(ParseErrorKind::DuplicatedErrorMessage.at(loc.clone()));
                        }
                    } else {
                        return Err(ParseErrorKind::StatementHasResults.at(loc.clone()));
                    }
                }
                if expected == StatementExpect::Maybe(ExpectedError::Empty) {
                    return Err(ParseErrorKind::MissingExpectedError.at(loc));
                }

                records.push(Record::Statement {
                    loc,
                    conditions: std::mem::take(&mut conditions),
                    connection: std::mem::take(&mut connection),
                    sql,
                    expected,
                    retry,
                    exec_async,
                });
            }
            ["query", res @ ..] => {
                let (exec_async, res) = if res.first() == Some(&"async") {
                    (true, &res[1..])
                } else {
                    (false, res)
                };
                let (mut expected, res) = match res {
                    ["error", res @ ..] => {
                        let (sqlstate, retry) = ExpectedError::split_sqlstate(res);
                        if retry.len() == 4 && retry[0] == "retry" && retry[2] == "backoff" {
                            // `query error retry <num> backoff <duration>`
                            // To keep syntax simple, let's assume
                            // the error message must be multiline.
                            (
                                QueryExpect::Error(ExpectedError::new(
                                    sqlstate,
                                    ExpectedError::Empty,
                                )),
                                retry,
                            )
                        } else {
                            let error = ExpectedError::parse_inline_tokens(res)
                                .map_err(|e| e.at(loc.clone()))?;
                            (QueryExpect::Error(error), &[][..])
                        }
                    }
                    [type_str, rest @ ..] => {
                        // query [async] [<type-string>] [<sort-mode>] [<label>] [retry <attempts> backoff <backoff>]
                        let no_types =
                            SortMode::try_from_str(type_str).is_ok() || *type_str == "retry";
                        let (types, res) = if no_types {
                            (Vec::new(), res)
                        } else {
                            let types = type_str
                                .chars()
                                .map(|ch| {
                                    T::from_char(ch).ok_or_else(|| {
                                        ParseErrorKind::InvalidType(ch).at(loc.clone())
                                    })
                                })
                                .try_collect()?;
                            (types, rest)
                        };
                        let sort_mode = res.first().and_then(|&s| SortMode::try_from_str(s).ok()); // Could be `retry` or label

                        // To support `retry`, we assume the label must *not* be "retry"
                        let label_start = if sort_mode.is_some() { 1 } else { 0 };
                        let res = &res[label_start..];
                        let label = res.first().and_then(|&s| {
                            if s != "retry" {
                                Some(s.to_owned())
                            } else {
                                None // `retry` is not a valid label
                            }
                        });

                        let retry_start = if label.is_some() { 1 } else { 0 };
                        let res = &res[retry_start..];
                        (
                            QueryExpect::Results {
                                types,
                                sort_mode,
                                result_mode: None,
                                label,
                                results: Vec::new(),
                            },
                            res,
                        )
                    }
                    [] => (QueryExpect::empty_results(), &[][..]),
                };

                let retry = parse_retry_config(res).map_err(|e| e.at(loc.clone()))?;

                // The SQL for the query is found on second and subsequent lines of the record
                // up to first line of the form "----" or until the end of the record.
                let (sql, has_result) = parse_lines(&mut lines, &loc, Some(RESULTS_DELIMITER))?;
                if has_result {
                    match &mut expected {
                        // Lines following the "----" are expected results of the query, one value
                        // per line.
                        QueryExpect::Results { results, .. } => {
                            for (_, line) in &mut lines {
                                if line.is_empty() {
                                    break;
                                }
                                results.push(line.to_string());
                            }
                        }
                        // If no inline error message is specified, it might be a multiline error.
                        QueryExpect::Error(e) => {
                            if e.is_empty() {
                                e.set_message(
                                    parse_multiline_error(&mut lines)
                                        .map_err(|e| e.at(loc.clone()))?,
                                );
                            } else {
                                return Err(ParseErrorKind::DuplicatedErrorMessage.at(loc.clone()));
                            }
                        }
                    }
                }
                records.push(Record::Query {
                    loc,
                    conditions: std::mem::take(&mut conditions),
                    connection: std::mem::take(&mut connection),
                    sql,
                    expected,
                    retry,
                    exec_async,
                });
            }
            ["wait"] => {
                records.push(Record::Wait { loc });
            }
            ["system", rest @ ..] => {
                let (exec_async, rest) = if rest.first() == Some(&"async") {
                    (true, &rest[1..])
                } else {
                    (false, rest)
                };
                let res = match rest {
                    ["ok", res @ ..] => res,
                    _ => return Err(ParseErrorKind::InvalidLine(line.into()).at(loc)),
                };
                let retry = parse_retry_config(res).map_err(|e| e.at(loc.clone()))?;

                // TODO: we don't support asserting error message for system command
                // The command is found on second and subsequent lines of the record
                // up to first line of the form "----" or until the end of the record.
                let (command, has_result) = parse_lines(&mut lines, &loc, Some(RESULTS_DELIMITER))?;
                let stdout = if has_result {
                    Some(parse_multiple_result(&mut lines))
                } else {
                    None
                };
                records.push(Record::System {
                    loc,
                    conditions: std::mem::take(&mut conditions),
                    command,
                    stdout,
                    retry,
                    exec_async,
                });
            }
            ["control", res @ ..] => match res {
                ["resultmode", result_mode] => match ResultMode::try_from_str(result_mode) {
                    Ok(result_mode) => {
                        records.push(Record::Control(Control::ResultMode(result_mode)))
                    }
                    Err(k) => return Err(k.at(loc)),
                },
                ["sortmode", sort_mode] => match SortMode::try_from_str(sort_mode) {
                    Ok(sort_mode) => records.push(Record::Control(Control::SortMode(sort_mode))),
                    Err(k) => return Err(k.at(loc)),
                },
                ["substitution", on_off] => match bool::try_from_str(on_off) {
                    Ok(on_off) => records.push(Record::Control(Control::Substitution(on_off))),
                    Err(k) => return Err(k.at(loc)),
                },
                ["always-async", on_off] => match bool::try_from_str(on_off) {
                    Ok(on_off) => records.push(Record::Control(Control::AlwaysAsync(on_off))),
                    Err(k) => return Err(k.at(loc)),
                },
                ["comparemode", mode] => match CompareMode::try_from_str(mode) {
                    Ok(mode) => records.push(Record::Control(Control::CompareMode(mode))),
                    Err(k) => return Err(k.at(loc)),
                },
                ["max-async-connections", n] => match n.parse::<usize>() {
                    Ok(n) => records.push(Record::Control(Control::MaxAsyncConnections(n))),
                    Err(_) => return Err(ParseErrorKind::InvalidLine(line.into()).at(loc)),
                },
                _ => return Err(ParseErrorKind::InvalidLine(line.into()).at(loc)),
            },
            ["hash-threshold", threshold, _rest @ ..] => {
                records.push(Record::HashThreshold {
                    loc: loc.clone(),
                    threshold: threshold.parse::<u64>().map_err(|_| {
                        ParseErrorKind::InvalidNumber((*threshold).into()).at(loc.clone())
                    })?,
                });
            }
            ["show-column-names", value, _rest @ ..] => records.push(Record::ShowColumnNames {
                loc: loc.clone(),
                value: value
                    .parse::<bool>()
                    .map_err(|_| ParseErrorKind::InvalidBool((*value).into()).at(loc.clone()))?,
            }),
            ["flat-values", value, _rest @ ..] => records.push(Record::FlatValues {
                loc: loc.clone(),
                value: value
                    .parse::<bool>()
                    .map_err(|_| ParseErrorKind::InvalidBool((*value).into()).at(loc.clone()))?,
            }),
            ["let", rest @ ..] => {
                // Parse: let var1, var2, ... followed by SQL
                // Join the rest of the tokens and parse the variable list
                let rest_str = rest.join(" ");
                let rest_str = rest_str.trim();

                if rest_str.is_empty() {
                    return Err(ParseErrorKind::InvalidLine(line.into()).at(loc));
                }

                // Extract variable names separated by commas
                let variables: Vec<String> = rest_str
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();

                if variables.is_empty() {
                    return Err(ParseErrorKind::InvalidLine(line.into()).at(loc));
                }

                // Validate variable names (must be valid identifiers)
                for var in &variables {
                    if !is_valid_variable_name(var) {
                        return Err(ParseErrorKind::InvalidVariableName(var.clone()).at(loc));
                    }
                }

                // Parse the SQL body (following lines until empty line)
                let (sql, _has_results) = parse_lines(&mut lines, &loc, None)?;

                records.push(Record::Let {
                    loc,
                    conditions: std::mem::take(&mut conditions),
                    connection: std::mem::take(&mut connection),
                    variables,
                    sql,
                });
            }
            _ => return Err(ParseErrorKind::InvalidLine(line.into()).at(loc)),
        }
    }
    if let Some(loc) = open_loops.pop() {
        return Err(ParseErrorKind::UnclosedLoop.at(loc));
    }
    spans.resize(records.len(), first_line..script.lines().count());
    Ok(records.into_iter().zip(spans).collect())
}

/// Parse a sqllogictest file. The included scripts are inserted after the `include` record.
pub fn parse_file<T: ColumnType>(filename: impl AsRef<Path>) -> Result<Vec<Record<T>>, ParseError> {
    let filename = filename.as_ref().to_str().unwrap();
    parse_file_inner(Location::new(filename, 0))
}

fn parse_file_inner<T: ColumnType>(loc: Location) -> Result<Vec<Record<T>>, ParseError> {
    let path = Path::new(loc.file());
    if !path.exists() {
        return Err(ParseErrorKind::FileNotFound.at(loc.clone()));
    }
    let script = std::fs::read_to_string(path).unwrap();
    let mut records = vec![];
    for (rec, _) in parse_inner(&loc, &script)? {
        records.push(rec.clone());

        if let Record::Include { filename, loc } = rec {
            let complete_filename = {
                let mut path_buf = path.to_path_buf();
                path_buf.pop();
                path_buf.push(filename.clone());
                path_buf.as_os_str().to_string_lossy().to_string()
            };

            let mut iter = glob::glob(&complete_filename)
                .map_err(|e| ParseErrorKind::InvalidIncludeFile(e.to_string()).at(loc.clone()))?
                .peekable();
            if iter.peek().is_none() {
                return Err(ParseErrorKind::EmptyIncludeFile(filename).at(loc.clone()));
            }
            for included_file in iter {
                let included_file = included_file.map_err(|e: glob::GlobError| {
                    ParseErrorKind::InvalidIncludeFile(e.to_string()).at(loc.clone())
                })?;
                let included_file = included_file.as_os_str().to_string_lossy().to_string();

                records.push(Record::Injected(Injected::BeginInclude(
                    included_file.clone(),
                )));
                records.extend(parse_file_inner(loc.include(&included_file))?);
                records.push(Record::Injected(Injected::EndInclude(included_file)));
            }
        }
    }
    Ok(records)
}

/// Check if a variable name is valid.
/// A valid variable name starts with a letter or underscore, and contains only alphanumeric
/// characters and underscores.
fn is_valid_variable_name(name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let mut chars = name.chars();
    let first = chars.next().unwrap();
    if !first.is_ascii_alphabetic() && first != '_' {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Parse one or more lines until empty line or a delimiter.
fn parse_lines<'a>(
    lines: &mut impl Iterator<Item = (usize, &'a str)>,
    loc: &Location,
    delimiter: Option<&str>,
) -> Result<(String, bool), ParseError> {
    let mut found_delimiter = false;
    let mut out = match lines.next() {
        Some((_, line)) => Ok(line.into()),
        None => Err(ParseErrorKind::UnexpectedEOF.at(loc.clone().next_line())),
    }?;

    for (_, line) in lines {
        if line.is_empty() {
            break;
        }
        if let Some(delimiter) = delimiter {
            if line == delimiter {
                found_delimiter = true;
                break;
            }
        }
        out += "\n";
        out += line;
    }

    Ok((out, found_delimiter))
}

/// Parse multiline output under `----`.
fn parse_multiple_result<'a>(
    lines: &mut Peekable<impl Iterator<Item = (usize, &'a str)>>,
) -> String {
    let mut results = String::new();

    while let Some((_, line)) = lines.next() {
        // 2 consecutive empty lines
        if line.is_empty() && lines.peek().map(|(_, l)| l.is_empty()).unwrap_or(true) {
            lines.next();
            break;
        }
        results += line;
        results.push('\n');
    }

    results.trim().to_string()
}

/// Parse multiline error message under `----`.
fn parse_multiline_error<'a>(
    lines: &mut Peekable<impl Iterator<Item = (usize, &'a str)>>,
) -> Result<ExpectedError, ParseErrorKind> {
    let message = parse_multiple_result(lines);
    if let Some(Err(e)) = ValueRegex::parse(&message) {
        return Err(ParseErrorKind::InvalidErrorMessage(format!(
            "{message}: {e}"
        )));
    }
    Ok(ExpectedError::Multiline(message))
}

/// Parse retry configuration from tokens
///
/// The retry configuration is optional and can be specified as:
///
/// ```text
/// ... retry 3 backoff 1s
/// ```
fn parse_retry_config(tokens: &[&str]) -> Result<Option<RetryConfig>, ParseErrorKind> {
    if tokens.is_empty() {
        return Ok(None);
    }

    let mut iter = tokens.iter().peekable();

    // Check if we have retry clause
    match iter.next() {
        Some(&"retry") => {}
        Some(token) => return Err(ParseErrorKind::UnexpectedToken(token.to_string())),
        None => return Ok(None),
    }

    // Parse number of attempts (can be numeric or environment variable)
    let attempts = match iter.next() {
        Some(attempts_str) => {
            if attempts_str.starts_with('$') {
                // Environment variable reference (store with '$' prefix)
                RetryAttempts::EnvVar(attempts_str.to_string())
            } else {
                // Try to parse as numeric value
                let count = attempts_str
                    .parse::<usize>()
                    .map_err(|_| ParseErrorKind::InvalidNumber(attempts_str.to_string()))?;
                if count == 0 {
                    return Err(ParseErrorKind::InvalidRetryConfig(
                        "attempt must be greater than 0".to_string(),
                    ));
                }
                RetryAttempts::Count(count)
            }
        }
        None => {
            return Err(ParseErrorKind::InvalidRetryConfig(
                "expected a positive number of attempts or environment variable".to_string(),
            ))
        }
    };

    // Expect "backoff" keyword
    match iter.next() {
        Some(&"backoff") => {}
        Some(token) => return Err(ParseErrorKind::UnexpectedToken(token.to_string())),
        None => {
            return Err(ParseErrorKind::InvalidRetryConfig(
                "expected keyword backoff".to_string(),
            ))
        }
    }

    // Parse backoff duration (can be duration or environment variable)
    let backoff_str = match iter.next() {
        Some(s) => s,
        None => {
            return Err(ParseErrorKind::InvalidRetryConfig(
                "expected backoff duration or environment variable".to_string(),
            ))
        }
    };

    let backoff = if backoff_str.starts_with('$') {
        // Environment variable reference (store with '$' prefix)
        RetryBackoff::EnvVar(backoff_str.to_string())
    } else {
        // Parse as duration
        let duration = humantime::parse_duration(backoff_str)
            .map_err(|_| ParseErrorKind::InvalidDuration(backoff_str.to_string()))?;
        RetryBackoff::Duration(duration)
    };

    // No more tokens should be present
    if iter.next().is_some() {
        return Err(ParseErrorKind::UnexpectedToken("extra tokens".to_string()));
    }

    Ok(Some(RetryConfig { attempts, backoff }))
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;
    use crate::DefaultColumnType;

    #[test]
    fn test_trailing_comment() {
        let script = "\
# comment 1
#  comment 2
";
        let records = parse::<DefaultColumnType>(script).unwrap();
        assert_eq!(
            records,
            vec![Record::Comment(vec![
                " comment 1".to_string(),
                "  comment 2".to_string(),
            ]),]
        );
    }

    #[test]
    fn test_include_glob() {
        let records =
            parse_file::<DefaultColumnType>("../tests/slt/include/include_1.slt").unwrap();
        assert_eq!(17, records.len());
    }

    #[test]
    fn test_basic() {
        parse_roundtrip::<DefaultColumnType>("../tests/slt/basic.slt")
    }

    #[test]
    fn test_condition() {
        parse_roundtrip::<DefaultColumnType>("../tests/slt/condition.slt")
    }

    #[test]
    fn test_file_level_sort_mode() {
        parse_roundtrip::<DefaultColumnType>("../tests/slt/file_level_sort_mode.slt")
    }

    #[test]
    fn test_rowsort() {
        parse_roundtrip::<DefaultColumnType>("../tests/slt/rowsort.slt")
    }

    #[test]
    fn test_valuesort() {
        parse_roundtrip::<DefaultColumnType>("../tests/slt/valuesort.slt")
    }

    #[test]
    fn test_sort_mode_without_types() {
        let records = parse::<DefaultColumnType>("query rowsort\nSELECT 1\n----\n1\n").unwrap();
        let Record::Query {
            expected: QueryExpect::Results {
                types, sort_mode, ..
            },
            ..
        } = &records[0]
        else {
            panic!("not a query: {:?}", records[0]);
        };
        assert!(types.is_empty());
        assert_eq!(*sort_mode, Some(SortMode::RowSort));
        assert_eq!(records[0].to_string(), "query rowsort\nSELECT 1\n----\n1\n");
    }

    #[test]
    fn test_substitution() {
        parse_roundtrip::<DefaultColumnType>("../tests/substitution/basic.slt")
    }

    #[test]
    fn test_test_dir_escape() {
        parse_roundtrip::<DefaultColumnType>("../tests/test_dir_escape/test_dir_escape.slt")
    }

    #[test]
    fn test_validator() {
        parse_roundtrip::<DefaultColumnType>("../tests/validator/validator.slt")
    }

    #[test]
    fn test_custom_type() {
        parse_roundtrip::<CustomColumnType>("../tests/custom_type/custom_type.slt")
    }

    #[test]
    fn test_system_command() {
        parse_roundtrip::<DefaultColumnType>("../tests/system_command/system_command.slt")
    }

    #[test]
    fn test_fail_unknown_type() {
        let script = "\
query IA
select * from unknown_type
----
";

        let error_kind = parse::<CustomColumnType>(script).unwrap_err().kind;

        assert_eq!(error_kind, ParseErrorKind::InvalidType('A'));
    }

    #[test]
    fn test_parse_no_types() {
        let script = "\
query
select * from foo;
----
";
        let records = parse::<DefaultColumnType>(script).unwrap();

        assert_eq!(
            records,
            vec![Record::Query {
                loc: Location::new("<unknown>", 1),
                conditions: vec![],
                connection: Connection::Default,
                sql: "select * from foo;".to_string(),
                expected: QueryExpect::empty_results(),
                retry: None,
                exec_async: false,
            }]
        );
    }

    #[test]
    fn test_parse_with_spans() {
        let script = "\
# a comment
# on two lines
connection default
statement ok
SELECT 1


query rowsort
SELECT 2
----
?column?
2

\x20\x20
statement error
SELECT 3
----
db error: ERROR: first line

second line


# the last line";
        let spans = parse_with_spans::<DefaultColumnType>(script, "test")
            .unwrap()
            .into_iter()
            .map(|(record, span)| (record.to_string().lines().next().map(str::to_owned), span))
            .collect::<Vec<_>>();
        let line = |text: &str| Some(text.to_owned());
        assert_eq!(
            spans,
            vec![
                (line("# a comment"), 0..2),
                (line("connection default"), 2..3),
                (line("statement ok"), 3..6),
                (None, 6..7),
                (line("query rowsort"), 7..13),
                (line("statement error"), 14..22),
                (line("# the last line"), 22..23),
            ]
        );
    }

    #[test]
    fn test_query_retry_without_types() {
        let script = "query retry 3 backoff 1s\nSELECT 1\n----\n?column?\n1\n";
        let records = parse::<DefaultColumnType>(script).unwrap();
        let Record::Query {
            expected: QueryExpect::Results { types, label, .. },
            retry: Some(retry),
            ..
        } = &records[0]
        else {
            panic!("not a query with a retry: {:?}", records[0]);
        };
        assert!(types.is_empty());
        assert_eq!(*label, None);
        assert_eq!(retry.attempts, RetryAttempts::Count(3));
        assert_eq!(records[0].to_string(), script);
    }

    #[test]
    fn test_connection_default_roundtrip() {
        let script = "connection default\nstatement ok\nSELECT 1\n";
        let records = parse::<DefaultColumnType>(script).unwrap();
        assert_eq!(records[0], Record::Connection(Connection::Default));
        assert_eq!(records[0].to_string(), "connection default");
    }

    #[test]
    fn test_duration_roundtrip() {
        let script = "statement ok retry 3 backoff 1500ms\nSELECT 1\n\nsleep 2001ms\n";
        let records = parse::<DefaultColumnType>(script).unwrap();
        let unparsed = records.iter().map(|r| r.to_string()).join("\n");
        assert_eq!(
            unparsed,
            "statement ok retry 3 backoff 1s500ms\nSELECT 1\n\nsleep 2s1ms"
        );
        assert_eq!(parse::<DefaultColumnType>(&unparsed).unwrap(), records);
    }

    #[test]
    fn test_error_from_actual_error_is_under_delimiter() {
        let actual = "db error: ERROR: relation \"t\" does not exist (1.5)";
        let expected = ExpectedError::Multiline(actual.to_owned());
        assert_eq!(
            ExpectedError::from_actual_error(None, actual, None),
            expected
        );
        let inline = ExpectedError::new_inline("relation .* missing".to_owned()).unwrap();
        assert_eq!(
            ExpectedError::from_actual_error(Some(&inline), actual, None),
            expected
        );
        let ignoring =
            ExpectedError::Multiline("db error: ERROR: relation <slt:ignore> is gone".to_owned());
        assert_eq!(
            ExpectedError::from_actual_error(Some(&ignoring), actual, None),
            ExpectedError::Multiline(
                "db error: ERROR: relation <slt:ignore> does not exist (1.5)".to_owned()
            )
        );
        let with_sqlstate = ExpectedError::SqlState("42P01".to_owned(), Box::new(expected.clone()));
        assert_eq!(
            ExpectedError::from_actual_error(None, actual, Some("42P01")),
            with_sqlstate
        );
        assert_eq!(
            ExpectedError::from_actual_error(
                Some(&ExpectedError::SqlState(
                    "42P01".to_owned(),
                    Box::new(ignoring)
                )),
                actual,
                None
            ),
            ExpectedError::SqlState(
                "42P01".to_owned(),
                Box::new(ExpectedError::Multiline(
                    "db error: ERROR: relation <slt:ignore> does not exist (1.5)".to_owned()
                ))
            )
        );
        assert_eq!(
            ExpectedError::from_actual_error(Some(&with_sqlstate), actual, Some("42703")),
            ExpectedError::SqlState("42703".to_owned(), Box::new(expected))
        );
    }

    #[test]
    fn test_expected_error_sqlstate_format() {
        assert_eq!(
            ExpectedError::parse_inline_tokens(&["(42P01)"]).unwrap(),
            ExpectedError::SqlState("42P01".to_owned(), Box::new(ExpectedError::Empty))
        );
        assert_eq!(
            ExpectedError::parse_inline_tokens(&["(HY000)"]).unwrap(),
            ExpectedError::SqlState("HY000".to_owned(), Box::new(ExpectedError::Empty))
        );
        assert_eq!(
            ExpectedError::parse_inline_tokens(&["(42P01)", "does", "not", "exist"]).unwrap(),
            ExpectedError::SqlState(
                "42P01".to_owned(),
                Box::new(ExpectedError::Inline(Regex::new("does not exist").unwrap()))
            )
        );

        for non_sqlstate in ["(42p01)", "(42P0)", "(42P011)", "(12_45)", "(12-45)"] {
            assert!(matches!(
                ExpectedError::parse_inline_tokens(&[non_sqlstate]).unwrap(),
                ExpectedError::Inline(_)
            ));
        }
        assert!(matches!(
            ExpectedError::parse_inline_tokens(&["does", "(42P01)"]).unwrap(),
            ExpectedError::Inline(_)
        ));
    }

    #[test]
    fn test_expected_error_sqlstate_and_message() {
        let script = "\
statement error (42P01)
SELECT * FROM t
----
db error: ERROR: relation \"t\" does not exist


query error (42703) column .* does not exist
SELECT x FROM u

statement error (40001) retry 3 backoff 1s
UPDATE v SET a = 1
----
db error: ERROR: could not serialize access


statement error (22012)
SELECT 1 / 0
";
        let records = parse::<DefaultColumnType>(script).unwrap();
        let errors = records
            .iter()
            .filter_map(|record| match record {
                Record::Statement {
                    expected: StatementExpect::Error(e),
                    ..
                }
                | Record::Query {
                    expected: QueryExpect::Error(e),
                    ..
                } => Some(e.clone()),
                _ => None,
            })
            .collect_vec();
        assert_eq!(
            errors,
            vec![
                ExpectedError::SqlState(
                    "42P01".to_owned(),
                    Box::new(ExpectedError::Multiline(
                        "db error: ERROR: relation \"t\" does not exist".to_owned()
                    ))
                ),
                ExpectedError::SqlState(
                    "42703".to_owned(),
                    Box::new(ExpectedError::Inline(
                        Regex::new("column .* does not exist").unwrap()
                    ))
                ),
                ExpectedError::SqlState(
                    "40001".to_owned(),
                    Box::new(ExpectedError::Multiline(
                        "db error: ERROR: could not serialize access".to_owned()
                    ))
                ),
                ExpectedError::SqlState("22012".to_owned(), Box::new(ExpectedError::Empty)),
            ]
        );
        let unparsed = records.iter().map(|r| r.to_string()).join("\n");
        assert_eq!(parse::<DefaultColumnType>(&unparsed).unwrap(), records);

        let error = &errors[0];
        let message = "db error: ERROR: relation \"t\" does not exist";
        assert!(error.is_match(message, Some("42P01"), true));
        assert!(!error.is_match(message, Some("42703"), true));
        assert!(!error.is_match(message, None, true));
        assert!(error.is_match(message, None, false));
        assert!(!error.is_match("db error: ERROR: other", Some("42P01"), true));
        assert!(!error.is_match("db error: ERROR: other", None, false));
    }

    #[test]
    fn test_expected_error_with_actual_sqlstate() {
        let inline = ExpectedError::Inline(Regex::new("does not exist").unwrap());
        assert_eq!(inline.with_actual_sqlstate(None), None);
        assert_eq!(
            inline.with_actual_sqlstate(Some("42P01")),
            Some(ExpectedError::SqlState(
                "42P01".to_owned(),
                Box::new(inline.clone())
            ))
        );
        let with_sqlstate = ExpectedError::SqlState("42P01".to_owned(), Box::new(inline.clone()));
        assert_eq!(with_sqlstate.with_actual_sqlstate(Some("42P01")), None);
        assert_eq!(
            with_sqlstate.with_actual_sqlstate(Some("42703")),
            Some(ExpectedError::SqlState(
                "42703".to_owned(),
                Box::new(inline)
            ))
        );
    }

    /// Verifies Display impl is consistent with parsing by ensuring
    /// roundtrip parse(unparse(parse())) is consistent
    #[track_caller]
    fn parse_roundtrip<T: ColumnType>(filename: impl AsRef<Path>) {
        let filename = filename.as_ref();
        let records = parse_file::<T>(filename).expect("parsing to complete");

        let unparsed = records
            .iter()
            .map(|record| record.to_string())
            .collect::<Vec<_>>();

        let output_contents = unparsed.join("\n");

        // The original and parsed records should be logically equivalent
        let mut output_file = tempfile::NamedTempFile::new().expect("Error creating tempfile");
        output_file
            .write_all(output_contents.as_bytes())
            .expect("Unable to write file");
        output_file.flush().unwrap();

        let output_path = output_file.into_temp_path();
        let reparsed_records =
            parse_file(&output_path).expect("reparsing to complete successfully");

        let records = normalize_filename(records);
        let reparsed_records = normalize_filename(reparsed_records);

        pretty_assertions::assert_eq!(records, reparsed_records, "Mismatch in reparsed records");
    }

    /// Replaces the actual filename in all Records with
    /// "__FILENAME__" so different files with the same contents can
    /// compare equal
    fn normalize_filename<T: ColumnType>(records: Vec<Record<T>>) -> Vec<Record<T>> {
        records
            .into_iter()
            .map(|mut record| {
                match &mut record {
                    Record::Include { loc, .. } => normalize_loc(loc),
                    Record::Statement { loc, .. } => normalize_loc(loc),
                    Record::System { loc, .. } => normalize_loc(loc),
                    Record::Query { loc, .. } => normalize_loc(loc),
                    Record::Sleep { loc, .. } => normalize_loc(loc),
                    Record::Subtest { loc, .. } => normalize_loc(loc),
                    Record::Halt { loc, .. } => normalize_loc(loc),
                    Record::HashThreshold { loc, .. } => normalize_loc(loc),
                    Record::ShowColumnNames { loc, .. } => normalize_loc(loc),
                    Record::FlatValues { loc, .. } => normalize_loc(loc),
                    Record::Let { loc, .. } => normalize_loc(loc),
                    Record::Print { loc, .. } => normalize_loc(loc),
                    Record::Wait { loc, .. } => normalize_loc(loc),
                    Record::Loop { loc, .. } => normalize_loc(loc),
                    Record::EndLoop { loc } => normalize_loc(loc),
                    Record::ResetLabel { loc, .. } => normalize_loc(loc),
                    Record::Skipped { loc, .. } => normalize_loc(loc),
                    // even though these variants don't include a
                    // location include them in this match statement
                    // so if new variants are added, this match
                    // statement must be too.
                    Record::Condition(_)
                    | Record::Connection(_)
                    | Record::Comment(_)
                    | Record::Control(_)
                    | Record::Newline
                    | Record::Injected(_) => {}
                };
                record
            })
            .collect()
    }

    // Normalize a location
    fn normalize_loc(loc: &mut Location) {
        loc.file = Arc::from("__FILENAME__");
    }

    #[derive(Debug, PartialEq, Eq, Clone)]
    pub enum CustomColumnType {
        Integer,
        Boolean,
    }

    impl ColumnType for CustomColumnType {
        fn from_char(value: char) -> Option<Self> {
            match value {
                'I' => Some(Self::Integer),
                'B' => Some(Self::Boolean),
                _ => None,
            }
        }

        fn to_char(&self) -> char {
            match self {
                Self::Integer => 'I',
                Self::Boolean => 'B',
            }
        }
    }

    #[test]
    fn test_statement_retry() {
        parse_roundtrip::<DefaultColumnType>("../tests/no_run/statement_retry.slt")
    }

    #[test]
    fn test_query_retry() {
        parse_roundtrip::<DefaultColumnType>("../tests/no_run/query_retry.slt")
    }

    #[test]
    fn test_async_roundtrip() {
        parse_roundtrip::<DefaultColumnType>("../tests/no_run/async.slt")
    }

    #[test]
    fn test_parse_statement_async() {
        let script = "statement async ok\ninsert into t values (1)\n";
        let records = parse::<DefaultColumnType>(script).unwrap();
        assert_eq!(records.len(), 1);
        match &records[0] {
            Record::Statement {
                exec_async,
                expected,
                ..
            } => {
                assert!(*exec_async, "expected async=true");
                assert_eq!(*expected, StatementExpect::Ok);
            }
            _ => panic!("expected Statement record"),
        }
    }

    #[test]
    fn test_parse_statement_no_async_by_default() {
        let script = "statement ok\ninsert into t values (1)\n";
        let records = parse::<DefaultColumnType>(script).unwrap();
        assert_eq!(records.len(), 1);
        match &records[0] {
            Record::Statement { exec_async, .. } => {
                assert!(!*exec_async, "expected async=false by default");
            }
            _ => panic!("expected Statement record"),
        }
    }

    #[test]
    fn test_parse_query_async() {
        let script = "query async I\nselect id from t\n----\n1\n";
        let records = parse::<DefaultColumnType>(script).unwrap();
        assert_eq!(records.len(), 1);
        match &records[0] {
            Record::Query {
                exec_async,
                expected,
                ..
            } => {
                assert!(*exec_async, "expected async=true");
                match expected {
                    QueryExpect::Results { types, .. } => {
                        assert_eq!(types.len(), 1);
                    }
                    _ => panic!("expected Results"),
                }
            }
            _ => panic!("expected Query record"),
        }
    }

    #[test]
    fn test_parse_query_async_with_sort_mode() {
        let script = "query async I rowsort\nselect id from t\n----\n1\n";
        let records = parse::<DefaultColumnType>(script).unwrap();
        assert_eq!(records.len(), 1);
        match &records[0] {
            Record::Query {
                exec_async,
                expected,
                ..
            } => {
                assert!(*exec_async);
                match expected {
                    QueryExpect::Results { sort_mode, .. } => {
                        assert_eq!(*sort_mode, Some(SortMode::RowSort));
                    }
                    _ => panic!("expected Results"),
                }
            }
            _ => panic!("expected Query record"),
        }
    }

    #[test]
    fn test_parse_query_async_with_label() {
        let script = "query async I rowsort my_label\nselect id from t\n----\n1\n";
        let records = parse::<DefaultColumnType>(script).unwrap();
        assert_eq!(records.len(), 1);
        match &records[0] {
            Record::Query {
                exec_async,
                expected,
                ..
            } => {
                assert!(*exec_async);
                match expected {
                    QueryExpect::Results {
                        label, sort_mode, ..
                    } => {
                        assert_eq!(label.as_deref(), Some("my_label"));
                        assert_eq!(*sort_mode, Some(SortMode::RowSort));
                    }
                    _ => panic!("expected Results"),
                }
            }
            _ => panic!("expected Query record"),
        }
    }

    #[test]
    fn test_parse_wait() {
        let script = "wait\n";
        let records = parse::<DefaultColumnType>(script).unwrap();
        assert_eq!(records.len(), 1);
        assert!(matches!(records[0], Record::Wait { .. }));
    }

    #[test]
    fn test_async_display_roundtrip() {
        let cases = [
            "statement async ok\ninsert into t\n\n",
            "statement async count 3\ninsert into t\n\n",
            "query async I\nselect id from t\n----\n1\n\n",
            "query async I rowsort\nselect id from t\n----\n1\n\n",
            "query async I rowsort my_label\nselect id from t\n----\n1\n\n",
            "wait",
        ];
        for case in cases {
            let records = parse::<DefaultColumnType>(case)
                .unwrap_or_else(|e| panic!("failed to parse {case:?}: {e}"));
            let displayed = records
                .iter()
                .map(|r| r.to_string())
                .collect::<Vec<_>>()
                .join("\n");
            let reparsed = parse::<DefaultColumnType>(&displayed)
                .unwrap_or_else(|e| panic!("failed to reparse {displayed:?}: {e}"));
            assert_eq!(
                records.len(),
                reparsed.len(),
                "length mismatch for {case:?}"
            );
        }
    }

    #[test]
    fn test_let_parsing() {
        let script = "\
let id
SELECT 1
";
        let records = parse::<DefaultColumnType>(script).unwrap();
        assert_eq!(records.len(), 1);
        match &records[0] {
            Record::Let { variables, sql, .. } => {
                assert_eq!(variables, &["id".to_string()]);
                assert_eq!(sql, "SELECT 1");
            }
            _ => panic!("expected Let record"),
        }
    }

    #[test]
    fn test_let_parsing_multiple_vars() {
        let script = "\
let id, name, value
SELECT 1, 'hello', 42
";
        let records = parse::<DefaultColumnType>(script).unwrap();
        assert_eq!(records.len(), 1);
        match &records[0] {
            Record::Let { variables, sql, .. } => {
                assert_eq!(
                    variables,
                    &["id".to_string(), "name".to_string(), "value".to_string()]
                );
                assert_eq!(sql, "SELECT 1, 'hello', 42");
            }
            _ => panic!("expected Let record"),
        }
    }

    #[test]
    fn test_let_parsing_roundtrip() {
        let script = "\
let id
SELECT 1
";
        let records = parse::<DefaultColumnType>(script).unwrap();
        let unparsed = records[0].to_string();
        let reparsed = parse::<DefaultColumnType>(&unparsed).unwrap();
        assert_eq!(records.len(), reparsed.len());
        match (&records[0], &reparsed[0]) {
            (
                Record::Let {
                    variables: v1,
                    sql: s1,
                    ..
                },
                Record::Let {
                    variables: v2,
                    sql: s2,
                    ..
                },
            ) => {
                assert_eq!(v1, v2);
                assert_eq!(s1, s2);
            }
            _ => panic!("expected Let records"),
        }
    }

    #[test]
    fn test_let_parsing_error_empty_vars() {
        let script = "\
let
SELECT 1
";
        let err = parse::<DefaultColumnType>(script).unwrap_err();
        assert!(matches!(err.kind(), ParseErrorKind::InvalidLine(_)));
    }

    #[test]
    fn test_let_parsing_error_invalid_var_name() {
        let script = "\
let 123invalid
SELECT 1
";
        let err = parse::<DefaultColumnType>(script).unwrap_err();
        assert!(matches!(err.kind(), ParseErrorKind::InvalidVariableName(_)));
    }

    #[test]
    fn test_is_valid_variable_name() {
        assert!(is_valid_variable_name("foo"));
        assert!(is_valid_variable_name("_bar"));
        assert!(is_valid_variable_name("foo123"));
        assert!(is_valid_variable_name("__TEST_DIR__"));
        assert!(!is_valid_variable_name(""));
        assert!(!is_valid_variable_name("123"));
        assert!(!is_valid_variable_name("foo-bar"));
        assert!(!is_valid_variable_name("foo bar"));
    }

    #[test]
    fn test_duckdb_records_roundtrip() {
        parse_roundtrip::<DefaultColumnType>("../tests/no_run/duckdb_records.slt")
    }

    #[test]
    fn test_parse_loops() {
        let script = "\
loop i -1 2
foreach a,b 1,x 2,y
concurrentforeach t INTEGER VARCHAR
concurrentloop j 0 0
endloop
endloop
endloop
endloop
";
        let records = parse::<DefaultColumnType>(script)
            .unwrap()
            .into_iter()
            .filter_map(|record| match record {
                Record::Loop {
                    concurrent,
                    variables,
                    values,
                    ..
                } => Some(Some((concurrent, variables.join(","), values))),
                Record::EndLoop { .. } => Some(None),
                _ => None,
            })
            .collect_vec();
        let list =
            |values: &[&str]| LoopValues::List(values.iter().map(|v| v.to_string()).collect());
        assert_eq!(
            records,
            vec![
                Some((
                    false,
                    "i".to_owned(),
                    LoopValues::Range { start: -1, end: 2 }
                )),
                Some((false, "a,b".to_owned(), list(&["1,x", "2,y"]))),
                Some((true, "t".to_owned(), list(&["INTEGER", "VARCHAR"]))),
                Some((true, "j".to_owned(), LoopValues::Range { start: 0, end: 0 })),
                None,
                None,
                None,
                None,
            ]
        );
    }

    #[test]
    fn test_parse_mode_skip() {
        let script = "\
mode skip
not a record
mode skip nested
mode unskip
still skipped
mode unskip

statement ok
SELECT 1

mode skip to the end
query
";
        let records = parse_with_spans::<DefaultColumnType>(script, "test")
            .unwrap()
            .into_iter()
            .filter(|(record, _)| !matches!(record, Record::Newline))
            .collect_vec();
        let [(first, first_span), (_, _), (last, last_span)] = &records[..] else {
            panic!("unexpected records: {records:?}");
        };
        let Record::Skipped {
            reason,
            lines,
            closed,
            ..
        } = first
        else {
            panic!("not skipped: {first:?}");
        };
        assert_eq!(reason, "");
        assert_eq!(
            lines,
            &[
                "not a record",
                "mode skip nested",
                "mode unskip",
                "still skipped"
            ]
        );
        assert!(closed);
        assert_eq!(first_span, &(0..6));
        let Record::Skipped {
            reason,
            lines,
            closed,
            ..
        } = last
        else {
            panic!("not skipped: {last:?}");
        };
        assert_eq!(reason, "to the end");
        assert_eq!(lines, &["query"]);
        assert!(!closed);
        assert_eq!(last_span, &(10..12));
        assert_eq!(last.to_string(), "mode skip to the end\nquery");
    }

    #[test]
    fn test_parse_statement_maybe() {
        let records = parse::<DefaultColumnType>(
            "\
statement maybe
SELECT 1
----
<REGEX>:.*conflict.*


statement maybe (40001)
SELECT 2

statement maybe conflict
SELECT 3
",
        )
        .unwrap();
        let expected = records
            .iter()
            .filter_map(|record| match record {
                Record::Statement { expected, .. } => Some(expected.clone()),
                _ => None,
            })
            .collect_vec();
        assert_eq!(
            expected,
            vec![
                StatementExpect::Maybe(ExpectedError::Multiline("<REGEX>:.*conflict.*".to_owned())),
                StatementExpect::Maybe(ExpectedError::SqlState(
                    "40001".to_owned(),
                    Box::new(ExpectedError::Empty)
                )),
                StatementExpect::Maybe(ExpectedError::Inline(Regex::new("conflict").unwrap())),
            ]
        );
    }

    #[test]
    fn test_parse_variable_conditions() {
        let records = parse::<DefaultColumnType>(
            "\
onlyif i>=1&&t<>VARCHAR
skipif duckdb
statement ok
SELECT 1
",
        )
        .unwrap();
        let Record::Statement { conditions, .. } = &records[2] else {
            panic!("not a statement: {:?}", records[2]);
        };
        let value_of = |name: &str| match name {
            "i" => Some("2".to_owned()),
            "t" => Some("INTEGER".to_owned()),
            _ => None,
        };
        assert_eq!(conditions[0].skips_by_variables(value_of), Ok(false));
        assert!(!conditions[0].should_skip(["duckdb"]));
        assert_eq!(conditions[1].skips_by_variables(value_of), Ok(false));
        assert!(conditions[1].should_skip(["duckdb"]));
        let value_of = |name: &str| (name == "i").then(|| "0".to_owned());
        assert_eq!(conditions[0].skips_by_variables(value_of), Ok(true));
        let value_of = |name: &str| (name == "i").then(|| "1".to_owned());
        assert_eq!(
            conditions[0].skips_by_variables(value_of),
            Err("variable t of `i>=1&&t<>VARCHAR` is not set".to_owned())
        );
        let value_of = |_: &str| Some("one".to_owned());
        assert_eq!(
            conditions[0].skips_by_variables(value_of),
            Err("`one` compared to i is not an integer".to_owned())
        );
    }

    #[test]
    fn test_variable_conditions_like_duckdb() {
        let skips = |condition: &str, value: &str| {
            let record = parse::<DefaultColumnType>(&format!("{condition}\nstatement ok\nx\n"))
                .unwrap()
                .remove(1);
            let Record::Statement { conditions, .. } = record else {
                panic!("not a statement");
            };
            conditions[0]
                .skips_by_variables(|_| Some(value.to_owned()))
                .unwrap()
        };
        assert!(!skips("onlyif v=a", "a"));
        assert!(skips("onlyif v=a", "b"));
        assert!(skips("onlyif v<>a", "a"));
        assert!(!skips("onlyif v>9", "10"));
        assert!(skips("onlyif v>10", "10"));
        assert!(!skips("onlyif v>=10", "10"));
        assert!(!skips("onlyif v<11", "10"));
        assert!(skips("onlyif v<=9", "10"));
        assert!(!skips("onlyif v<=-1", "-1"));
        assert!(skips("skipif v=a", "a"));
        assert!(!skips("skipif v=a", "b"));
        assert!(skips("skipif v=a&&v=b", "a"));
        assert!(skips("skipif v=a&&v=b", "b"));
        assert!(!skips("skipif v=a&&v=b", "c"));
        assert!(skips("onlyif v=a&&v=b", "a"));
    }

    #[test]
    fn test_parse_duckdb_record_errors() {
        let error = |script: &str| parse::<DefaultColumnType>(script).unwrap_err();
        let at = |script: &str| {
            let error = error(script);
            (error.kind(), error.location().line())
        };
        assert_eq!(
            at("statement ok\nSELECT 1\n\nloop i 0 3\n"),
            (ParseErrorKind::UnclosedLoop, 4)
        );
        assert_eq!(
            at("loop i 0 3\nloop j 0 3\nendloop\n"),
            (ParseErrorKind::UnclosedLoop, 1)
        );
        assert_eq!(at("endloop\n"), (ParseErrorKind::UnmatchedEndLoop, 1));
        assert_eq!(
            at("loop i 0\nendloop\n"),
            (ParseErrorKind::InvalidLine("loop i 0".to_owned()), 1)
        );
        assert_eq!(
            at("loop i 0 3 4\nendloop\n"),
            (ParseErrorKind::InvalidLine("loop i 0 3 4".to_owned()), 1)
        );
        assert_eq!(
            at("loop i,j 0 3\nendloop\n"),
            (ParseErrorKind::InvalidLine("loop i,j 0 3".to_owned()), 1)
        );
        assert_eq!(
            at("foreach i\nendloop\n"),
            (ParseErrorKind::InvalidLine("foreach i".to_owned()), 1)
        );
        assert_eq!(
            at("loop i x 3\nendloop\n"),
            (ParseErrorKind::InvalidNumber("x".to_owned()), 1)
        );
        assert_eq!(
            at("foreach 1i a\nendloop\n"),
            (ParseErrorKind::InvalidVariableName("1i".to_owned()), 1)
        );
        for line in ["loop i 0 1", "endloop", "reset label q", "mode skip"] {
            let script = format!("loop i 0 1\nskipif postgres\n{line}\nendloop\nendloop\n");
            assert_eq!(
                at(&script),
                (ParseErrorKind::MisplacedCondition, 3),
                "{line}"
            );
        }
        assert_eq!(at("mode unskip\n"), (ParseErrorKind::UnmatchedUnskip, 1));
        assert_eq!(
            at("mode output_hash\n"),
            (
                ParseErrorKind::InvalidLine("mode output_hash".to_owned()),
                1
            )
        );
        assert_eq!(
            at("statement maybe\nSELECT 1\n"),
            (ParseErrorKind::MissingExpectedError, 1)
        );
        assert!(matches!(
            error("onlyif i=>1\nstatement ok\nSELECT 1\n").kind(),
            ParseErrorKind::InvalidCondition(_)
        ));
        assert!(matches!(
            error("statement error\nSELECT 1\n----\n<REGEX>:(\n\n").kind(),
            ParseErrorKind::InvalidErrorMessage(_)
        ));
    }

    #[test]
    fn test_align_no_marker_returns_actual() {
        assert_eq!(align_with_ignore_marker("foo\nbar", "baz\nqux"), "baz\nqux");
    }

    #[test]
    fn test_align_all_fragments_match() {
        let expected = "foo<slt:ignore>bar";
        let actual = "foobazbar";
        assert_eq!(align_with_ignore_marker(expected, actual), expected);
    }

    #[test]
    fn test_align_trailing_fragment_replaced_by_last_line() {
        // From improve_override.md: user's motivating example.
        let expected = "<slt:ignore>\n2\n<slt:ignore>\n8";
        let actual = "1\n2\n3\n4";
        assert_eq!(
            align_with_ignore_marker(expected, actual),
            "<slt:ignore>\n2\n<slt:ignore>\n4"
        );
    }

    #[test]
    fn test_align_trailing_marker_consumes_remainder() {
        let expected = "foo<slt:ignore>";
        let actual = "foobarbaz";
        assert_eq!(align_with_ignore_marker(expected, actual), expected);
    }

    #[test]
    fn test_align_trailing_marker_keeps_replaced_fragment() {
        let expected = "error: old wording.<slt:ignore>";
        let actual = "error: new wording\nDETAIL: more";
        assert_eq!(
            align_with_ignore_marker_checked(expected, actual),
            "error: new wording\nDETAIL: more<slt:ignore>"
        );
    }

    #[test]
    fn test_align_trailing_marker_cuts_after_shared_suffix() {
        let expected = "error: old reason, see log<slt:ignore>";
        let actual = "error: new reason, see log 42";
        assert_eq!(
            align_with_ignore_marker_checked(expected, actual),
            "error: new reason, see log<slt:ignore>"
        );
    }

    #[test]
    fn test_align_leading_fragment_mismatch_uses_lookahead() {
        let expected = "header\n<slt:ignore>\nfoo";
        let actual = "differentheader\nline1\nfoo";
        assert_eq!(
            align_with_ignore_marker(expected, actual),
            "differentheader\n<slt:ignore>\nfoo"
        );
    }

    #[test]
    fn test_align_middle_literal_mismatch_line_based() {
        let expected = "line1\n<slt:ignore>\nlineX\n<slt:ignore>\nline3";
        let actual = "line1\nfoo\nlineDifferent\nbar\nline3";
        // Line-based: markers each absorb one line; the mismatched literal is substituted.
        assert_eq!(
            align_with_ignore_marker(expected, actual),
            "line1\n<slt:ignore>\nlineDifferent\n<slt:ignore>\nline3"
        );
    }

    #[test]
    fn test_align_line_based_appends_extra_actual_rows() {
        // User-reported case: expected is shorter than actual; extras should be appended
        // so the override captures rows the original expected didn't account for.
        let expected = "col1\n1\n<slt:ignore>\n3\n<slt:ignore>\n9";
        let actual = "col1\n1\n2\n4\n8\n9\n10";
        assert_eq!(
            align_with_ignore_marker(expected, actual),
            "col1\n1\n<slt:ignore>\n4\n<slt:ignore>\n9\n10"
        );
    }

    #[test]
    fn test_align_single_line_inline_marker() {
        // Single-line expected with an inline marker: the line is preserved verbatim and
        // the marker absorbs the whole actual.
        let expected = "foo<slt:ignore>bar";
        let actual = "foobazbar";
        assert_eq!(align_with_ignore_marker(expected, actual), expected);
    }

    #[test]
    fn test_align_inline_marker_inside_multiline_preserves_line() {
        // Box-drawing case from the user bug report: the line containing the inline marker
        // must survive the alignment with its surrounding `│` characters intact, while the
        // non-marker lines around it still get substituted from actual.
        let expected = "│ header │\n\
                        │       <slt:ignore>     │\n\
                        │ 0.01s  │";
        let actual = "│ header │\n\
                      │       0.726s            │\n\
                      │ 0.00s  │";
        assert_eq!(
            align_with_ignore_marker(expected, actual),
            "│ header │\n\
             │       <slt:ignore>     │\n\
             │ 0.00s  │"
        );
    }

    #[test]
    fn test_align_inline_marker_substituted_when_surroundings_differ() {
        // If the non-marker parts of the inline marker line no longer match the actual
        // line, we substitute with the actual line so the diff surfaces the structural
        // change.
        let expected = "prefix\n│   <slt:ignore>   │\nsuffix";
        let actual = "prefix\nwildly different\nsuffix";
        assert_eq!(
            align_with_ignore_marker(expected, actual),
            "prefix\nwildly different\nsuffix"
        );
    }

    #[test]
    fn test_align_roundtrip_when_match_succeeds() {
        // If the ignore marker already matches, aligning should produce the original expected.
        let expected = "alpha\n<slt:ignore>\nbeta";
        let actual = "alpha\nwhatever\nin\nbetween\nbeta";
        assert!(match_with_ignore_marker(expected, actual));
        assert_eq!(align_with_ignore_marker(expected, actual), expected);
    }
}
