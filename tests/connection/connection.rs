use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use sqllogictest::{DBOutput, DefaultColumnType};

#[derive(Default)]
struct Server {
    generation: AtomicUsize,
    sessions: AtomicUsize,
    startup: usize,
    refusals: AtomicUsize,
}

struct Session {
    server: Arc<Server>,
    generation: usize,
    dropped: bool,
    value: String,
}

#[derive(Debug)]
struct FakeError(String);

impl std::fmt::Display for FakeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for FakeError {}

impl sqllogictest::DB for Session {
    type Error = FakeError;
    type ColumnType = DefaultColumnType;

    fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>, FakeError> {
        if self.is_closed() {
            return Err(FakeError("connection closed".into()));
        }
        if sql == "restart" {
            self.server.generation.fetch_add(1, Ordering::SeqCst);
            self.server
                .refusals
                .store(self.server.startup, Ordering::SeqCst);
            return Err(FakeError("connection closed".into()));
        }
        if sql == "drop" {
            self.dropped = true;
        } else if let Some(value) = sql.strip_prefix("set ") {
            self.value = value.to_owned();
        } else if let Some(value) = sql.strip_prefix("expect") {
            if self.value != value.trim() {
                return Err(FakeError(format!("the session holds '{}'", self.value)));
            }
        }
        Ok(DBOutput::StatementComplete(0))
    }

    fn is_closed(&self) -> bool {
        self.dropped || self.generation != self.server.generation.load(Ordering::SeqCst)
    }
}

fn runner(
    server: &Arc<Server>,
) -> sqllogictest::Runner<Session, impl sqllogictest::MakeConnection<Conn = Session>> {
    let server = server.clone();
    sqllogictest::Runner::new(move |_, _, _, _, _| {
        let session = if server.refusals.load(Ordering::SeqCst) > 0 {
            server.refusals.fetch_sub(1, Ordering::SeqCst);
            Err(FakeError("connection refused".into()))
        } else {
            server.sessions.fetch_add(1, Ordering::SeqCst);
            Ok(Session {
                server: server.clone(),
                generation: server.generation.load(Ordering::SeqCst),
                dropped: false,
                value: String::new(),
            })
        };
        async move { session }
    })
}

fn run(script: &str) -> (Result<(), sqllogictest::TestError>, usize) {
    let server = Arc::new(Server::default());
    let result = runner(&server).run_script_test(script);
    (result, server.sessions.load(Ordering::SeqCst))
}

fn run_restarting(
    script: &str,
    startup: usize,
    retry_scale: f64,
) -> Result<(), sqllogictest::TestError> {
    let server = Arc::new(Server {
        startup,
        ..Server::default()
    });
    let mut runner = runner(&server);
    runner.with_retry_scale(retry_scale);
    runner.run_script_test(script)
}

#[test]
fn a_retry_waits_for_a_restart_as_many_times_longer_as_its_scale() {
    let script = "\
statement error connection closed
restart

statement ok retry 2 backoff 0s
expect
";
    run_restarting(script, 4, 1.0).expect_err("two attempts end while the server starts");
    run_restarting(script, 4, 3.0).expect("six attempts outlast the four refused connections");
}

#[test]
fn a_scaled_retry_waits_for_the_session_of_an_async_record_too() {
    let script = "\
connection con1
statement async error connection closed
restart

connection con1
statement async ok retry 2 backoff 0s
expect

wait
";
    run_restarting(script, 4, 1.0)
        .expect_err("two connection attempts end while the server starts");
    run_restarting(script, 4, 2.2).expect("4.4 attempts round up to the five that reach it");
}

#[test]
fn an_open_session_keeps_its_state() {
    let (result, sessions) = run("\
statement ok
set a

connection con1
statement ok
set b

connection default
statement ok
expect a

connection con1
statement ok
expect b
");
    result.expect("both sessions keep their values");
    assert_eq!(sessions, 2);
}

#[test]
fn a_restart_opens_every_session_anew() {
    let (result, sessions) = run("\
statement ok
set a

connection con1
statement ok
set b

connection default
statement error connection closed
restart

statement ok
expect

connection con1
statement ok
expect
");
    result.expect("the records after the restart run on new sessions");
    assert_eq!(sessions, 4);
}

#[test]
fn a_restart_in_a_loop_needs_no_new_connection_names() {
    let (result, sessions) = run("\
loop i 0 3

statement ok
set a

statement error connection closed
restart

statement ok
expect

endloop
");
    result.expect("each pass runs on the session its restart opened");
    assert_eq!(sessions, 4);
}

#[test]
fn an_async_record_that_loses_its_session_hands_on_a_new_one() {
    let (result, sessions) = run("\
connection con1
statement ok
set a

connection con1
statement async error connection closed
restart

connection con1
statement ok
expect
");
    result.expect("the record after the async restart runs on a new session");
    assert_eq!(sessions, 2);
}

#[tokio::test]
async fn a_session_closed_with_no_record_expecting_it_fails_the_next_record() {
    let server = Arc::new(Server::default());
    let records = sqllogictest::parse_with_name(
        "\
connection con1
statement ok
set b

statement ok
set a

statement ok
drop

statement ok
expect a

statement ok
expect

connection con1
statement ok
expect b
",
        "test.slt",
    )
    .unwrap();
    let mut errors = vec![];
    runner(&server)
        .run_multi_records_reporting(records, |outcome| {
            errors.extend(outcome.error.map(|error| error.to_string()));
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].contains("connection closed") && errors[0].contains("test.slt:11"),
        "{}",
        errors[0]
    );
    assert_eq!(server.sessions.load(Ordering::SeqCst), 3);
}
