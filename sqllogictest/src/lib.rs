//! [Sqllogictest][Sqllogictest] parser and runner.
//!
//! This crate supports multiple extensions beyond the original sqllogictest format.
//! See the [README](https://github.com/risinglightdb/sqllogictest-rs#slt-test-file-format-cookbook) for more information.
//!
//! [Sqllogictest]: https://www.sqlite.org/sqllogictest/doc/trunk/about.wiki
//!
//! # Usage
//!
//! For how to use the CLI tool backed by this library, see the [README](https://github.com/risinglightdb/sqllogictest-rs#use-the-cli-tool).
//!
//! For using the crate as a lib, and implement your custom driver, see below.
//!
//! Implement [`DB`] trait for your database structure:
//!
//! ```
//! struct MyDatabase {
//!     // fields
//! }
//!
//! #[derive(thiserror::Error, Debug, PartialEq, Eq, Clone)]
//! enum MyError {
//!     // variants
//! }
//!
//! impl sqllogictest::DB for MyDatabase {
//!     type Error = MyError;
//!     // Or define your own column type
//!     type ColumnType = sqllogictest::DefaultColumnType;
//!     fn run(
//!         &mut self,
//!         sql: &str,
//!     ) -> Result<sqllogictest::DBOutput<Self::ColumnType>, Self::Error> {
//!         // TODO
//!         Ok(sqllogictest::DBOutput::StatementComplete(0))
//!     }
//! }
//!
//! // Then create a `Runner` on your database instance, and run the tests:
//! let mut tester = sqllogictest::Runner::new(|_, _, _, _, _| async {
//!     let db = MyDatabase {
//!         // fields
//!     };
//!     Ok(db)
//! });
//! let _ = tester.run_file("../tests/slt/basic.slt");
//!
//! // You can also parse the script and execute the records separately:
//! let records = sqllogictest::parse_file("../tests/slt/basic.slt").unwrap();
//! let _ = tester.run_multi_records(records);
//! ```

pub mod column_type;
pub mod connection;
mod duckdb_compare;
pub mod harness;
pub mod parser;
pub mod runner;
pub mod substitution;

pub use self::column_type::*;
pub use self::connection::*;
pub use self::parser::*;
pub use self::runner::*;
