use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use sqllogictest::{AsyncDB, ColumnType, DBOutput, DefaultColumnType, Runner, TestError};

struct FakeDB {
    log: Arc<Mutex<Vec<String>>>,
    meeting: Arc<tokio::sync::Barrier>,
}

#[derive(Debug)]
struct FakeDBError(String);

impl std::fmt::Display for FakeDBError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for FakeDBError {}

#[async_trait]
impl AsyncDB for FakeDB {
    type Error = FakeDBError;
    type ColumnType = DefaultColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<DefaultColumnType>, FakeDBError> {
        let (command, argument) = sql.split_once(' ').unwrap_or((sql, ""));
        match command {
            "rows" => {
                let rows: Vec<Vec<String>> = argument
                    .split(';')
                    .map(|row| row.split('|').map(|v| v.replace("\\n", "\n")).collect())
                    .collect();
                let header = (1..=rows[0].len()).map(|i| format!("c{i}")).collect();
                Ok(DBOutput::Rows {
                    types: vec![DefaultColumnType::Any; rows[0].len()],
                    rows: std::iter::once(header).chain(rows).collect(),
                })
            }
            "typed" => {
                let (letters, values) = argument.split_once(' ').unwrap();
                let rows: Vec<Vec<String>> = values
                    .split(';')
                    .map(|row| row.split('|').map(str::to_owned).collect())
                    .collect();
                let header = (1..=rows[0].len()).map(|i| format!("c{i}")).collect();
                Ok(DBOutput::Rows {
                    types: letters
                        .chars()
                        .map(|c| DefaultColumnType::from_char(c).unwrap())
                        .collect(),
                    rows: std::iter::once(header).chain(rows).collect(),
                })
            }
            "none" => Ok(DBOutput::Rows {
                types: vec![DefaultColumnType::Any],
                rows: vec![vec!["c1".to_owned()]],
            }),
            "log" => {
                self.log.lock().unwrap().push(argument.to_owned());
                Ok(DBOutput::StatementComplete(0))
            }
            "fail" => Err(FakeDBError(argument.replace("\\n", "\n"))),
            "meet" => tokio::time::timeout(Duration::from_secs(10), self.meeting.wait())
                .await
                .map(|_| DBOutput::StatementComplete(0))
                .map_err(|_| FakeDBError("nobody came".to_owned())),
            _ => Err(FakeDBError(format!("unknown command: {sql}"))),
        }
    }

    async fn shutdown(&mut self) {}

    async fn sleep(dur: Duration) {
        tokio::time::sleep(dur).await
    }
}

async fn run(script: &str, meeting: usize) -> (Vec<String>, Vec<TestError>) {
    run_with(script, meeting, |runner| {
        runner.set_var("outer".to_owned(), "7".to_owned());
    })
    .await
}

async fn run_with(
    script: &str,
    meeting: usize,
    prepare: impl FnOnce(&mut Runner<FakeDB, MakeFakeDB>),
) -> (Vec<String>, Vec<TestError>) {
    let log = Arc::new(Mutex::new(vec![]));
    let mut runner = Runner::new(MakeFakeDB {
        log: log.clone(),
        meeting: Arc::new(tokio::sync::Barrier::new(meeting)),
    });
    prepare(&mut runner);
    let mut errors = vec![];
    let records = sqllogictest::parse_with_name(script, "test.slt").unwrap();
    runner
        .run_multi_records_reporting(records, |outcome| {
            errors.extend(outcome.error);
            Ok(())
        })
        .await
        .unwrap();
    let log = log.lock().unwrap().clone();
    (log, errors)
}

struct MakeFakeDB {
    log: Arc<Mutex<Vec<String>>>,
    meeting: Arc<tokio::sync::Barrier>,
}

impl sqllogictest::MakeConnection for MakeFakeDB {
    type Conn = FakeDB;
    type MakeFuture = std::future::Ready<Result<FakeDB, FakeDBError>>;

    fn make(
        &mut self,
        _: sqllogictest::SslMode,
        _: sqllogictest::DBPort,
        _: Option<String>,
        _: Option<String>,
        _: Option<String>,
    ) -> Self::MakeFuture {
        std::future::ready(Ok(FakeDB {
            log: self.log.clone(),
            meeting: self.meeting.clone(),
        }))
    }
}

fn messages(errors: &[TestError]) -> Vec<String> {
    errors.iter().map(|error| error.to_string()).collect()
}

#[tokio::test]
async fn serial_loops_bind_their_variables() {
    let (log, errors) = run(
        "\
control substitution on

loop i 0 2
foreach a,b 1,x 2,y
statement ok
log ${i}${a}${b}

endloop
endloop

loop outer 3 3
statement ok
log never

endloop

loop outer -1 0
statement ok
log ${outer}

endloop

foreach v ${outer}x y
statement ok
log ${v}

endloop

statement ok
log ${outer}
",
        1,
    )
    .await;
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(
        log,
        ["01x", "02y", "11x", "12y", "-1", "7x", "y", "7"].map(str::to_owned)
    );
}

#[tokio::test]
async fn a_loop_variable_is_unset_after_the_loop() {
    let (log, errors) = run(
        "\
control substitution on

loop fresh 0 1
statement ok
log ${fresh}

endloop

statement ok
log ${fresh}
",
        1,
    )
    .await;
    assert_eq!(log, ["0"]);
    let [error] = &messages(&errors)[..] else {
        panic!("{errors:?}");
    };
    assert!(error.contains("fresh"), "{error}");
}

#[tokio::test]
async fn every_failing_iteration_is_reported_with_its_sql() {
    let (_, errors) = run(
        "\
control substitution on

loop i 0 3
skipif i=1
statement ok
fail ${i}

endloop
",
        1,
    )
    .await;
    let messages = messages(&errors);
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert!(messages[0].contains("[SQL] fail 0"), "{}", messages[0]);
    assert!(messages[1].contains("[SQL] fail 2"), "{}", messages[1]);
    assert!(messages[1].contains("test.slt:5"), "{}", messages[1]);
}

#[tokio::test]
async fn a_foreach_value_needs_a_part_per_variable() {
    let mut runner = Runner::new(MakeFakeDB {
        log: Default::default(),
        meeting: Arc::new(tokio::sync::Barrier::new(1)),
    });
    let error = runner
        .run_script("foreach a,b 1,2,3\nstatement ok\nlog ${a}\n\nendloop\n")
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("`1,2,3` has 3 values for the variables a,b"),
        "{error}"
    );
}

#[tokio::test]
async fn conditions_on_variables() {
    let (log, errors) = run(
        "\
control substitution on

loop i 0 5
onlyif i>=2
skipif i=3
skipif i>3&&i<0
statement ok
log ${i}

endloop

onlyif unset>1
statement ok
log never
",
        1,
    )
    .await;
    assert_eq!(log, ["2"]);
    let [error] = &messages(&errors)[..] else {
        panic!("{errors:?}");
    };
    assert!(
        error.contains("variable unset of `unset>1` is not set"),
        "{error}"
    );
}

#[tokio::test]
async fn concurrent_iterations_run_at_the_same_time() {
    let (log, errors) = run(
        "\
control substitution on

concurrentloop i 0 4
statement ok
log ${i}a

statement ok
meet

statement ok
log ${i}b

endloop

statement ok
log after
",
        4,
    )
    .await;
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(log.len(), 9, "{log:?}");
    assert_eq!(log[8], "after");
    for i in 0..4 {
        let at = |text: String| log.iter().position(|entry| *entry == text).unwrap();
        assert!(at(format!("{i}a")) < at(format!("{i}b")), "{log:?}");
    }
    assert!(log[..4].iter().all(|entry| entry.ends_with('a')), "{log:?}");
}

#[tokio::test]
async fn a_concurrent_foreach_runs_serial_loops_and_shares_labels() {
    let (log, errors) = run(
        "\
control substitution on

concurrentforeach t a b
loop i 0 2
statement ok
log ${t}${i}

query T nosort same
rows x;y
----

endloop
endloop

query T rowsort same
rows y;x
----
",
        1,
    )
    .await;
    assert!(errors.is_empty(), "{errors:?}");
    let mut log = log;
    log.sort();
    assert_eq!(log, ["a0", "a1", "b0", "b1"]);
}

#[tokio::test]
async fn a_concurrent_loop_refuses_records_that_change_the_run() {
    for (record, line) in [
        ("let x\nrows 1\n", "let x"),
        (
            "connection other\nstatement ok\nlog x\n",
            "connection other",
        ),
        ("statement async ok\nlog x\n", "statement async ok"),
        ("concurrentloop j 0 1\nendloop\n", "concurrentloop j 0 1"),
        ("control substitution off\n", "control substitution off"),
    ] {
        let script = format!("concurrentloop i 0 2\n{record}\nendloop\n");
        let mut runner = Runner::new(MakeFakeDB {
            log: Default::default(),
            meeting: Arc::new(tokio::sync::Barrier::new(1)),
        });
        let error = runner.run_script(&script).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("`{line}` cannot run in a concurrent loop")),
            "{error}"
        );
    }
}

#[tokio::test]
async fn labels_compare_the_rows_of_queries() {
    let (_, errors) = run(
        "\
query T nosort q
rows 1;2
----

query T rowsort q
rows 2;1
----

query T nosort q
rows 2;1
----

query T nosort q
rows 1;2
----
c1
3

reset label q

query TT nosort q
rows 3|4
----
c1	c2
3	4

query TT nosort q
rows 3|4
----

reset label q

reset label q
",
        1,
    )
    .await;
    let messages = messages(&errors);
    assert_eq!(messages.len(), 3, "{messages:?}");
    assert!(
        messages[0].contains("differs from the rows stored under label q")
            && messages[0].contains("test.slt:9"),
        "{}",
        messages[0]
    );
    assert!(
        messages[1].contains("query result mismatch") && messages[1].contains("test.slt:13"),
        "{}",
        messages[1]
    );
    assert!(
        messages[2].contains("reset label q: no query stored rows under it")
            && messages[2].contains("test.slt:33"),
        "{}",
        messages[2]
    );
}

#[tokio::test]
async fn under_flat_values_a_labelled_query_without_values_expects_no_rows() {
    let (_, errors) = run_with(
        "\
query T rowsort q
rows 1
----

query T rowsort r
none
----
",
        1,
        |runner| {
            runner.with_show_column_names(false);
            runner.with_flat_values(true);
        },
    )
    .await;
    let messages = messages(&errors);
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert!(
        messages[0].contains("query result mismatch") && messages[0].contains("test.slt:1"),
        "{}",
        messages[0]
    );
}

#[tokio::test]
async fn statement_maybe_accepts_success_or_the_expected_error() {
    let (log, errors) = run(
        "\
statement maybe
log fine
----
conflict


statement maybe
fail write conflict on t
----
<REGEX>:.*conflict.*


statement maybe (40001)
log fine too

statement maybe conflict
fail write conflict

statement maybe conflict
fail something else
",
        1,
    )
    .await;
    assert_eq!(log, ["fine", "fine too"]);
    let [error] = &messages(&errors)[..] else {
        panic!("{errors:?}");
    };
    assert!(
        error.contains("is expected to fail with error") && error.contains("something else"),
        "{error}"
    );
}

#[tokio::test]
async fn regex_values_match_whole_values() {
    let (_, errors) = run(
        "\
query TT
rows plan\\nSEQ_SCAN\\nend|b
----
c1	c2
<REGEX>:plan\\n.*SCAN.*	b

query TT
rows plan\\nSEQ_SCAN|b
----
c1	c2
<!REGEX>:.*FILTER.*	<REGEX>:[a-c]

query TT
rows plan|b
----
c1	c2
<REGEX>:pla	b

query TT
rows plan|b
----
c1	c2
<!REGEX>:p.*	b

query TT
rows plan|b
----
c1	c2
<REGEX>:plan
",
        1,
    )
    .await;
    let messages = messages(&errors);
    assert_eq!(messages.len(), 3, "{messages:?}");
    for (message, line) in messages.iter().zip([13, 19, 25]) {
        assert!(
            message.contains("query result mismatch")
                && message.contains(&format!("test.slt:{line}")),
            "{message}"
        );
    }
}

#[tokio::test]
async fn regex_errors_match_the_whole_message_and_a_newline() {
    let (_, errors) = run(
        "\
statement error
fail Binder Error: column x not found
----
<REGEX>:Binder Error: .* not found.*


query error
fail Parser Error: syntax
----
<!REGEX>:.*Binder.*


statement error
fail Binder Error: column x not found
----
<REGEX>:Binder Error: column x not found


statement maybe
fail multi\\nline
----
<REGEX>:multi\\nline\\n
",
        1,
    )
    .await;
    let [error] = &messages(&errors)[..] else {
        panic!("{errors:?}");
    };
    assert!(error.contains("test.slt:13"), "{error}");
}

#[tokio::test]
async fn mode_skip_skips_its_lines() {
    let (log, errors) = run(
        "\
mode skip
statement ok
log skipped

mode skip nested
garbage that does not parse
mode unskip
mode unskip

statement ok
log run

mode skip to the end
statement ok
log never
",
        1,
    )
    .await;
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(log, ["run"]);
}

#[tokio::test]
async fn results_in_a_file_compare_as_duckdb_in_its_mode() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("r.csv"),
        "qty|price\n380456|35785.70930693735\n",
    )
    .unwrap();
    let test = dir.path().join("t.slt");
    std::fs::write(
        &test,
        "\
query DR
typed DR 380456.00|35785.709306937344
----
<FILE>:r.csv

control comparemode duckdb

query DR
typed DR 380456.00|35785.709306937344
----
<FILE>:r.csv

query DR
typed DR 380457.00|35785.709306937344
----
<FILE>:r.csv
",
    )
    .unwrap();
    let mut runner = Runner::new(MakeFakeDB {
        log: Default::default(),
        meeting: Arc::new(tokio::sync::Barrier::new(1)),
    });
    let mut errors = vec![];
    runner
        .run_multi_records_reporting(sqllogictest::parse_file(&test).unwrap(), |outcome| {
            errors.extend(outcome.error);
            Ok(())
        })
        .await
        .unwrap();
    let messages = messages(&errors);
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert!(
        messages[0].contains("query result mismatch") && messages[0].contains("t.slt:1"),
        "{}",
        messages[0]
    );
    assert!(
        messages[1].contains("query result mismatch") && messages[1].contains("t.slt:13"),
        "{}",
        messages[1]
    );
}

#[tokio::test]
async fn an_empty_line_in_a_file_of_one_column_is_a_null_row() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("one.csv"), "avg\n\n").unwrap();
    std::fs::write(dir.path().join("two.csv"), "x\n1\n\n").unwrap();
    let test = dir.path().join("t.slt");
    std::fs::write(
        &test,
        "\
query T
rows NULL
----
<FILE>:one.csv

query T
rows 1;NULL
----
<FILE>:two.csv

query T
rows 1
----
<FILE>:two.csv
",
    )
    .unwrap();
    let mut runner = Runner::new(MakeFakeDB {
        log: Default::default(),
        meeting: Arc::new(tokio::sync::Barrier::new(1)),
    });
    let mut errors = vec![];
    runner
        .run_multi_records_reporting(sqllogictest::parse_file(&test).unwrap(), |outcome| {
            errors.extend(outcome.error);
            Ok(())
        })
        .await
        .unwrap();
    let messages = messages(&errors);
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert!(
        messages[0].contains("query result mismatch") && messages[0].contains("t.slt:11"),
        "{}",
        messages[0]
    );
}

#[tokio::test]
async fn results_in_a_file() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    std::fs::write(
        dir.path().join("data/r.csv"),
        "name|other\n1|\"a\"\"b\"\n2|\n\n\"3\"|\"\"\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("data/bad.csv"), "a|b\n1\n").unwrap();
    let test = dir.path().join("t.slt");
    std::fs::write(
        &test,
        "\
control substitution on

query TT rowsort
rows 2|NULL;1|a\"b;3|NULL
----
<FILE>:data/r.csv

show-column-names false

query TT
rows 1|a\"b;2|NULL;3|NULL
----
<FILE>:${dir}/r.csv

query TT
rows 1|a\"b
----
<FILE>:data/r.csv

query TT
rows 1|a\"b
----
<FILE>:data/missing.csv

query TT
rows 1|a\"b
----
<FILE>:data/bad.csv
",
    )
    .unwrap();
    let mut runner = Runner::new(MakeFakeDB {
        log: Default::default(),
        meeting: Arc::new(tokio::sync::Barrier::new(1)),
    });
    runner.set_var("dir".to_owned(), "data".to_owned());
    let mut errors = vec![];
    runner
        .run_multi_records_reporting(sqllogictest::parse_file(&test).unwrap(), |outcome| {
            errors.extend(outcome.error);
            Ok(())
        })
        .await
        .unwrap();
    let messages = messages(&errors);
    assert_eq!(messages.len(), 3, "{messages:?}");
    assert!(
        messages[0].contains("query result mismatch") && messages[0].contains("t.slt:15"),
        "{}",
        messages[0]
    );
    assert!(
        messages[1].contains("cannot read the expected results data/missing.csv"),
        "{}",
        messages[1]
    );
    assert!(
        messages[2].contains("row 1 has 1 values, the header 2"),
        "{}",
        messages[2]
    );
}
