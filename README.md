# Sqllogictest-rs

[![Crate](https://img.shields.io/crates/v/sqllogictest.svg)](https://crates.io/crates/sqllogictest)
[![Docs](https://docs.rs/sqllogictest/badge.svg)](https://docs.rs/sqllogictest)
[![CI](https://github.com/risinglightdb/sqllogictest-rs/workflows/CI/badge.svg?branch=main)](https://github.com/risinglightdb/sqllogictest-rs/actions)

[Sqllogictest][Sqllogictest] is a testing framework to verify the correctness of an SQL database.

This repository provides two crates:
- `sqllogictest` is a library containing sqllogictest parser and runner.
- `sqllogictest-bin` is a CLI tool to run sqllogictests.

[Sqllogictest]: https://www.sqlite.org/sqllogictest/doc/trunk/about.wiki

## Use the library

Refer to the [rustdoc](https://docs.rs/sqllogictest/latest/sqllogictest/). 

## Use the CLI tool

The CLI tool supports many useful features:
- Colorful diff output
- Automatically update test files according to the actual output
- JUnit format test result report
- Parallel execution isolated with different databases
- ...

To install the binary:

```sh
cargo install sqllogictest-bin
```

You can use it as follows:

```sh
# run scripts in `test` directory against postgres with default connection settings
sqllogictest './test/**/*.slt'
# run the tests, and rewrite the records whose output differs from their expectation with the
# actual output: every other line of the files keeps its text
sqllogictest './test/**/*.slt' --override
```

You can find more options in `sqllogictest --help` .

> **Note**
>
> The CLI tool supports postgres, mysql and, built with the `duckdb` feature, duckdb.

The postgres engines' driver names the statements it prepares `s<digits>` on the test's own connection, so a test never names its prepared statements `s<digits>`.

### The duckdb engine

`--engine duckdb` runs each file on a new in-memory database of DuckDB's C library, all connections of the file on that database, as DuckDB's own runner does. It prints values as SereneDB sends them in the PostgreSQL protocol's text format, so one expected result serves both: the time zone starts as `Etc/UTC`, a failure is DuckDB's error message. Values of types SereneDB never sends (`UNION`, `VARIANT`, `BIGNUM`, the inet extension's `INET`) fail the query.

The engine links DuckDB's shared library: build with `DUCKDB_LIB_DIR=<the directory of libduckdb.so> cargo build --features duckdb`, and test with `cargo test -p sqllogictest-engines --features duckdb`. Extensions load from `--duckdb-extensions <dir>` (or `SLT_DUCKDB_EXTENSIONS`) and are never installed.

## `.slt` Test File Format Cookbook

Test files often have the `.slt` extension and use a dialect of Sqlite [Sqllogictest].

Some commonly used features of `sqlparser-rs` are show below, and many more
are illustrated in the files in the [tests](./tests) directory.

### Run a statement that should succeed

```text
# Comments begin with '#'
statement ok
CREATE TABLE foo AS VALUES(1,2),(2,3);
```

### Run a query that should succeed

```text
# 'II' means two integer output columns
# rowsort means to sort the output before comparing
query II rowsort
SELECT * FROM foo;
----
3 4
4 5
```

### Extension: Ignore volatile parts of output

You can use `<slt:ignore>` to skip the volatile parts of the output. This is helpful for e.g., testing the format
of `EXPLAIN`-like statements.

```text
query T
EXPLAIN SELECT * FROM foo;
----
Seq Scan on t  (cost=<slt:ignore> rows=<slt:ignore> width=<slt:ignore>)
   Filter: (x > 1)  
```

### Extension: Run a query/statement that should fail with the expected error message

The syntax:
- Do not check the error message: `[statement|query] error`
- Single line error message (regexp match): `[statement|query] error <regex>`
- Match SQLSTATE (exact match): `[statement|query] error (<SQLSTATE>)`, followed by an inline regex or a multiline message under `----` to check the message too
- Multiline error message (exact match): Use `----`.

A database whose errors carry a SQLSTATE (`DB::error_sql_state` / `AsyncDB::error_sql_state`) and that says so (`DB::reports_sql_state` / `AsyncDB::reports_sql_state`, as the PostgreSQL and MySQL engines do) fails a record whose error has another SQLSTATE or none. On a database that reports none, such as the duckdb engine, an error without a SQLSTATE is checked by its message alone, so one record serves both. `--override` writes the SQLSTATE of the error into the record and keeps its message as it is when it still matches.

```text
# Ensure that the statement errors and that the error
# message contains 'Multiple object drop not supported'
statement error Multiple object drop not supported
DROP VIEW foo, bar;

# Ensure that the statement errors and that the SQLSTATE is exactly the expected one.
statement error (42P01)
SELECT * FROM non_existent_table;

# Ensure that the SQLSTATE is the expected one and the message matches the regex.
statement error (42P01) does not exist
SELECT * FROM non_existent_table;

# Ensure that the SQLSTATE is the expected one and the message is the expected one.
statement error (42P01)
SELECT * FROM non_existent_table;
----
db error: ERROR: relation "non_existent_table" does not exist


# The output error message must be the exact match of the expected one to pass the test,
# except for the leading and trailing whitespaces.
# Empty lines (not consecutive) are allowed in the expected error message. As a result, the message must end with 2 consecutive empty lines.
query error
SELECT 1/0;
----
db error: ERROR: Failed to execute query

Caused by these errors:
1: Failed to evaluate expression: 1/0
2: Division by zero


# The next record begins here after 2 blank lines.
```

### Extension: Run external shell commands

This is useful for manipulating some external resources during the test.

```text
system ok
exit 0

# The runner will check the exit code of the command, and this will fail.
system ok
exit 1

# Check the output of the command. Same as `error`, empty lines (not consecutive) are allowed, and 2 consecutive empty lines ends the result.
system ok
echo $'Hello\n\nWorld'
----
Hello

World


# The next record begins here after 2 blank lines.

# Environment variables are supported.
system ok
echo $USER
----
xxchan
```

### Extension: Retry

```text
query I retry 3 backoff 5s
SELECT id FROM test;
----
1

query error retry 3 backoff 5s
SELECT id FROM test;
----
database error: table not found


statement ok retry 3 backoff 5s
UPDATE test SET id = 1;

statement error
UPDATE test SET value = value + 1; 
----
database error: table not found
```

Due to the limitation of syntax, the retry clause can't be used along with the single-line regex error message extension.

### Extension: Environment variable substitution in query and statement

It needs to be enabled by adding `control substitution on` to the test file.

```
control substitution on

# see https://docs.rs/subst/latest/subst/ for all features
query TTTT
SELECT
  '$foo'                -- short
, '${foo}'              -- long
, '${bar:default}'      -- default value
, '${bar:$foo-default}' -- recursive default value
FROM baz;
----
...
```

Besides, there're some special variables supported:
- `$__TEST_DIR__`: the path to a temporary directory specific to the current test case. 
  This can be helpful if you need to manipulate some external resources during the test.
- `$__NOW__`: the current Unix timestamp in nanoseconds.
- `$__DATABASE__`: the name of the current database.

```
control substitution on

statement ok
COPY (SELECT * FROM foo) TO '$__TEST_DIR__/foo.txt';

system ok
echo "foo" > "$__TEST_DIR__/foo.txt"
```

> [!NOTE]
>
> When substitution is on, `\$` before a name or `{` writes a literal `$`. Any other backslash, and a `$` that starts no variable, stay as written.
>
> `system` commands don't support the advanced substitution features of the [subst](https://docs.rs/subst/latest/subst/) crate,
> and excaping is also not needed.
> Environment variables are supported by the shell, and special variables are still supported by plain string substitution.

### Extension: Bind query results to variables with `let`

The `let` record allows you to execute a SQL query and bind the results to variables for use in subsequent queries.
This is useful when you need to capture dynamic values (like auto-generated IDs) from the database.

```text
control substitution on

# Execute a query that returns exactly 1 row with 1 column, bind result to 'id'
let id
SELECT id FROM users WHERE name = 'alice'

# Multiple variables can be bound from a single query
let user_id, user_name, user_email
SELECT id, name, email FROM users WHERE id = 1

# Use the bound variable in subsequent queries
query TTT
SELECT $user_id, $user_name, $user_email
----
1 alice alice@example.com
```

**Requirements:**
- The query must return exactly **1 row**.
- The number of columns must match the number of variables.
- `let` requires `control substitution on` to be enabled for variable usage, but the `let` statement itself will execute regardless.

### Extension: Loops

Loop variables are variables like the ones `let` binds: `control substitution on` makes `${var}` take their values.

```text
control substitution on

# i takes 0, 1 and 2
loop i 0 3
statement ok
INSERT INTO t VALUES (${i})

endloop

# each value in turn; with several variables, each value splits on `,`
foreach type,value INTEGER,1 VARCHAR,'a'
query T
SELECT ${value}::${type}
----
...

endloop

# every iteration at the same time, each on a new connection of its own
concurrentloop i 0 10
statement maybe
UPDATE t SET x = x + ${i}
----
<REGEX>:.*conflict.*


endloop
```

- The SQL of a record ends only at an empty line, so an `endloop` right after a statement needs one before it, as in DuckDB.
- The values of `foreach` are substituted when the loop starts. A loop over integers runs no iteration when the start is not below the end.
- After `endloop` a loop variable has its value from before the loop again, or is unset.
- A body may hold any record, loops included. The body of a concurrent loop may hold statements, queries, `sleep`, `print`, conditions, `reset label`, `mode skip` and serial loops; `endloop` waits for all iterations.
- `--override` rewrites a record a loop runs only when all its runs fail and give the same new text.

### Extension: Conditions on variables

```text
onlyif i>=2
skipif type=VARCHAR
statement ok
...
```

The operators are `<>`, `>=`, `<=`, `>`, `<` and `=`: `=` and `<>` compare text, the others integers. `a=1&&b=2` is two conditions, as in DuckDB. A record runs when every `onlyif` holds and no `skipif` holds; it fails when a variable is not set.

### Extension: Skip a region

The lines between `mode skip` and `mode unskip` are neither parsed nor run. Regions nest; one without `mode unskip` lasts to the end of the file.

```text
mode skip
statement ok
SELECT not_supported_yet()

mode unskip
```

### Extension: A statement that may fail

`statement maybe` passes when the statement succeeds or fails with the expected error, given in any form `statement error` takes, which it needs.

```text
statement maybe
INSERT INTO t VALUES (1)
----
<REGEX>:.*write-write conflict.*


```

### Extension: Regular expressions

A value of the expected results starting with `<REGEX>:` passes when the regular expression matches the whole value, one starting with `<!REGEX>:` when it doesn't; `.` matches newlines, and the value is matched before newlines and tabs are escaped. A line holding such a value has its values separated by tabs. In an expected error under `----`, the expression matches the whole message followed by a newline.

```text
query TT
EXPLAIN SELECT * FROM t
----
physical_plan	<REGEX>:.*SEQ_SCAN.*

statement error
SELECT * FROM missing
----
<REGEX>:.*does not exist.*


```

### Extension: Expected results in a file

```text
query IT rowsort
SELECT * FROM t
----
<FILE>:data/t.csv
```

The path is relative to the directory of the test file. Values are separated by `|`, `"` quotes a value, an empty value is NULL, and the first line is a header, which is not compared. In a file of one column, an empty line is a row holding NULL, as DuckDB reads it. The rows of the file go through the sort mode and the hash threshold like the rows of the query, and under `control comparemode duckdb` they compare as DuckDB's runner does. `--override` never rewrites them.

### Extension: Query labels

```text
query I nosort before
SELECT count(*) FROM t
----

reset label before
```

The first query with a label stores its rows, sorted by its sort mode and without column names; every later query with that label must give the same rows. Expected rows under `----` are still checked when present; with flat values (`--flat-values`, sqlite's corpus) an empty `----` section expects no rows, as sqlite's runner reads it. `reset label` forgets the rows; a label nothing stored fails.

### Extension: DuckDB's value comparison

```text
control comparemode duckdb
```

From this record on, a value that differs from the expected one as text still passes when DuckDB's runner accepts it: in an integer column both round to the same integer, in a numeric column both are the same number (`4950` and `4950.000000`), in a floating-point column the expected value is within 1% of the actual one, and in a boolean column both are true or false, spelled `t`, `true` or `1`, or `f`, `false` or `0`. `N values hashing to H` passes when the values printed as DuckDB prints them (booleans as `1`/`0` or `true`/`false`, floating-point numbers with `.0` or an exponent, arrays as `[a, b]`) hash to `H`. Column types come from the result, or, when the protocol gives none, from preparing the query. `control comparemode exact`, the default, compares text only.


## Used by

- [RisingLight](https://github.com/risinglightdb/risinglight): An OLAP database system for educational purpose
- [RisingWave](https://github.com/risingwavelabs/risingwave): The next-generation streaming database in the cloud
- [DataFusion](https://github.com/apache/arrow-datafusion): Apache Arrow DataFusion SQL Query Engine
- [Databend](https://github.com/datafuselabs/databend): A powerful cloud data warehouse
- [CnosDB](https://github.com/cnosdb/cnosdb): Open Source Distributed Time Series Database

## Contributing

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.

Contributors should add a Signed-off-by line for [Developer Certificate of Origin](https://github.com/probot/dco#how-it-works)
in their commits. Use `git commit -s` to sign off commits.

## License

This project is available under the terms of either the [Apache 2.0 license](LICENSE-APACHE) or the [MIT license](LICENSE-MIT).

## Editor syntax highlighting

`tools/vscode-sqllogic/` is a small declarative VSCode extension that colors
`.test` files: SQL bodies as SQL, sqllogictest-rs directives as keywords, `#`
comments as comments. It lives here rather than in a consuming repository
because the directives it highlights are this crate's syntax.

Build and install it, then reload the window:

```bash
tools/vscode-sqllogic/package.sh
code --install-extension tools/vscode-sqllogic/sqllogic-0.1.0.vsix
```

From a repository that vendors this crate as a submodule, prefix both paths
with the submodule directory -- in SereneDB, `third_party/sqllogictest-rs/`.

The `code` CLI is only on `$PATH` inside VSCode's own integrated terminal. Over
SSH, or in any other shell, call the server's own copy instead:

```bash
"$(ls -td ~/.vscode-server/cli/servers/*/server | head -1)/bin/code-server" \
  --install-extension tools/vscode-sqllogic/sqllogic-0.1.0.vsix --force
```

Dropping the folder into `~/.vscode-server/extensions/` does **not** work --
VSCode only loads extensions recorded in the `extensions.json` beside them,
which is what the CLI install writes.

`tools/vscode-sqllogic/README.md` covers the rest: which scopes get which
color, how to set file associations outside the default globs, and how to swap
in a different SQL grammar.
