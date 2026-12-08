use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use sqllogictest::{DBOutput, DefaultColumnType};

#[derive(Default)]
struct Server {
    generation: AtomicUsize,
    sessions: AtomicUsize,
}

struct Session {
    server: Arc<Server>,
    generation: usize,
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
            return Err(FakeError("connection closed".into()));
        }
        if let Some(value) = sql.strip_prefix("set ") {
            self.value = value.to_owned();
        } else if let Some(value) = sql.strip_prefix("expect") {
            if self.value != value.trim() {
                return Err(FakeError(format!("the session holds '{}'", self.value)));
            }
        }
        Ok(DBOutput::StatementComplete(0))
    }

    fn is_closed(&self) -> bool {
        self.generation != self.server.generation.load(Ordering::SeqCst)
    }
}

fn run(script: &str) -> (Result<(), sqllogictest::TestError>, usize) {
    let server = Arc::new(Server::default());
    let make = server.clone();
    let mut runner = sqllogictest::Runner::new(move |_, _, _, _, _| {
        make.sessions.fetch_add(1, Ordering::SeqCst);
        let session = Session {
            server: make.clone(),
            generation: make.generation.load(Ordering::SeqCst),
            value: String::new(),
        };
        async move { Ok(session) }
    });
    let result = runner.run_script_test(script);
    (result, server.sessions.load(Ordering::SeqCst))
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
