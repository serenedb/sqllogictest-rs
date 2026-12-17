use std::fmt::Display;
use std::path::PathBuf;
#[cfg(feature = "duckdb")]
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use clap::ValueEnum;
use sqllogictest::parser::{DBPort, SslMode};
use sqllogictest::{AsyncDB, DBOutput, DefaultColumnType};
#[cfg(feature = "duckdb")]
use sqllogictest_engines::duckdb::{DuckDb, DuckDbDatabase};
use sqllogictest_engines::external::ExternalDriver;
use sqllogictest_engines::mysql::{MySql, MySqlConfig};
use sqllogictest_engines::postgres::to_pg_ssl_mode;
use sqllogictest_engines::postgres::{PostgresConfig, PostgresExtended, PostgresSimple};
use tokio::process::Command;

use super::{DBConfig, Result};

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum EngineType {
    Mysql,
    #[value(alias = "pg-wire-simple")]
    Postgres,
    #[value(alias = "pg-wire-extended")]
    PostgresExtended,
    External,
    Duckdb,
}

#[derive(Clone, Debug)]
pub enum EngineConfig {
    MySql,
    Postgres,
    PostgresExtended,
    External(String),
    Duckdb(DuckDbConfig),
}

#[derive(Clone, Debug)]
pub struct DuckDbConfig {
    #[cfg(feature = "duckdb")]
    extensions: Option<PathBuf>,
    #[cfg(feature = "duckdb")]
    database: Option<Arc<DuckDbDatabase>>,
}

impl DuckDbConfig {
    #[cfg(feature = "duckdb")]
    pub fn new(extensions: Option<PathBuf>) -> anyhow::Result<Self> {
        Ok(Self {
            extensions,
            database: None,
        })
    }

    #[cfg(not(feature = "duckdb"))]
    pub fn new(_extensions: Option<PathBuf>) -> anyhow::Result<Self> {
        anyhow::bail!("this sqllogictest is built without the `duckdb` feature")
    }
}

impl EngineConfig {
    pub fn for_file(&self) -> anyhow::Result<Self> {
        match self {
            #[cfg(feature = "duckdb")]
            EngineConfig::Duckdb(config) => Ok(EngineConfig::Duckdb(DuckDbConfig {
                extensions: config.extensions.clone(),
                database: Some(DuckDbDatabase::open(config.extensions.as_deref())?),
            })),
            other => Ok(other.clone()),
        }
    }

    pub fn has_server(&self) -> bool {
        !matches!(self, EngineConfig::Duckdb(_))
    }

    pub fn database_name(&self, configured: &str) -> String {
        match self {
            EngineConfig::Duckdb(_) => "memory".into(),
            _ => configured.into(),
        }
    }
}

impl Display for EngineConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineConfig::MySql => write!(f, "mysql"),
            EngineConfig::Postgres => write!(f, "pg-wire-simple"),
            EngineConfig::PostgresExtended => write!(f, "pg-wire-extended"),
            EngineConfig::External(cmd) => write!(f, "external({cmd})"),
            EngineConfig::Duckdb(_) => write!(f, "duckdb"),
        }
    }
}

pub(crate) enum Engines {
    MySql(MySql),
    Postgres(PostgresSimple),
    PostgresExtended(PostgresExtended),
    External(ExternalDriver),
    #[cfg(feature = "duckdb")]
    Duckdb(DuckDb),
}

impl From<&DBConfig> for MySqlConfig {
    fn from(config: &DBConfig) -> Self {
        let (host, port) = config.random_addr();
        let database_url = format!(
            "mysql://{}:{}@{}:{}/{}",
            config.user, config.pass, host, port, config.db
        );
        MySqlConfig::from_url(&database_url).unwrap()
    }
}

fn make_connect_opts(
    config: &DBConfig,
    ssl_mode: SslMode,
    port_override: DBPort,
    user_override: Option<&str>,
    password_override: Option<&str>,
    database_override: Option<&str>,
) -> PostgresConfig {
    let (host, port) = config.random_addr();
    let port = if port_override == DBPort::Ssl && config.ssl_port != 0 {
        config.ssl_port
    } else {
        port
    };

    let mut pg_config = PostgresConfig::new();
    pg_config
        .host(host)
        .port(port)
        // A per-connection `database=` override (from a `connection ...
        // database=db` record) lets a test open a specific database; otherwise
        // the runner's configured default database is used.
        .dbname(database_override.unwrap_or(&config.db))
        // A per-connection `user=` override (from a `connection ... user=role`
        // record) lets a test authenticate as a second role; otherwise the
        // runner's configured default user is used.
        .user(user_override.unwrap_or(&config.user))
        // A per-connection `password=` override lets a test authenticate (or
        // deliberately fail) with a specific password; otherwise the runner's
        // configured default password is used.
        .password(password_override.unwrap_or(&config.pass));
    if let Some(options) = &config.options {
        pg_config.options(options);
    }
    pg_config.ssl_mode(to_pg_ssl_mode(ssl_mode));
    pg_config
}

impl From<&DBConfig> for PostgresConfig {
    fn from(config: &DBConfig) -> Self {
        make_connect_opts(config, SslMode::Disable, DBPort::Plain, None, None, None)
    }
}

pub(crate) async fn connect(
    engine: &EngineConfig,
    config: &DBConfig,
    ssl_mode: SslMode,
    port: DBPort,
    user: Option<String>,
    password: Option<String>,
    database: Option<String>,
) -> Result<Engines, EnginesError> {
    let user = user.as_deref();
    let password = password.as_deref();
    let database = database.as_deref();
    Ok(match engine {
        EngineConfig::MySql => Engines::MySql(
            MySql::connect(config.into())
                .await
                .map_err(EnginesError::without_state)?,
        ),
        EngineConfig::Postgres => Engines::Postgres(
            PostgresSimple::connect(make_connect_opts(
                config, ssl_mode, port, user, password, database,
            ))
            .await
            .map_err(EnginesError::without_state)?,
        ),
        EngineConfig::PostgresExtended => Engines::PostgresExtended(
            PostgresExtended::connect(make_connect_opts(
                config, ssl_mode, port, user, password, database,
            ))
            .await
            .map_err(EnginesError::without_state)?,
        ),
        EngineConfig::External(cmd_tmpl) => {
            let (host, port) = config.random_addr();
            let cmd_str = cmd_tmpl
                .replace("{db}", database.unwrap_or(&config.db))
                .replace("{host}", host)
                .replace("{port}", &port.to_string())
                .replace("{user}", user.unwrap_or(&config.user))
                .replace("{pass}", password.unwrap_or(&config.pass));
            let mut cmd = Command::new("bash");
            cmd.args(["-c", &cmd_str]);
            Engines::External(
                ExternalDriver::connect(cmd)
                    .await
                    .map_err(EnginesError::without_state)?,
            )
        }
        EngineConfig::Duckdb(config) => {
            if user.is_some() || password.is_some() || database.is_some() {
                return Err(EnginesError::without_state(anyhow::anyhow!(
                    "the duckdb engine has no users, passwords or other databases"
                )));
            }
            connect_duckdb(config)?
        }
    })
}

#[cfg(feature = "duckdb")]
fn connect_duckdb(config: &DuckDbConfig) -> Result<Engines, EnginesError> {
    let database = config.database.clone().ok_or_else(|| {
        EnginesError::without_state(anyhow::anyhow!("the duckdb engine has no database open"))
    })?;
    Ok(Engines::Duckdb(
        DuckDb::connect(database).map_err(EnginesError::without_state)?,
    ))
}

#[cfg(not(feature = "duckdb"))]
fn connect_duckdb(_config: &DuckDbConfig) -> Result<Engines, EnginesError> {
    Err(EnginesError::without_state(anyhow::anyhow!(
        "this sqllogictest is built without the `duckdb` feature"
    )))
}

#[derive(Debug)]
pub(crate) struct EnginesError {
    error: anyhow::Error,
    sqlstate: Option<String>,
}

impl EnginesError {
    fn without_state(error: impl Into<anyhow::Error>) -> Self {
        Self {
            error: error.into(),
            sqlstate: None,
        }
    }
}

impl Display for EnginesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

impl std::error::Error for EnginesError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.error.source()
    }
}

macro_rules! dispatch_engines {
    ($impl:expr, $inner:ident, $body:tt) => {{
        match $impl {
            Engines::MySql($inner) => $body,
            Engines::Postgres($inner) => $body,
            Engines::PostgresExtended($inner) => $body,
            Engines::External($inner) => $body,
            #[cfg(feature = "duckdb")]
            Engines::Duckdb($inner) => $body,
        }
    }};
}

fn error_sql_state<E: AsyncDB>(_engine: &E, error: &E::Error) -> Option<String> {
    E::error_sql_state(error)
}

#[async_trait]
impl AsyncDB for Engines {
    type Error = EnginesError;
    type ColumnType = DefaultColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>, Self::Error> {
        dispatch_engines!(self, e, {
            e.run(sql).await.map_err(|error| EnginesError {
                sqlstate: error_sql_state(e, &error),
                error: anyhow::Error::from(error),
            })
        })
    }

    fn engine_name(&self) -> &str {
        dispatch_engines!(self, e, { e.engine_name() })
    }

    async fn sleep(dur: Duration) {
        tokio::time::sleep(dur).await
    }

    async fn run_command(command: std::process::Command) -> std::io::Result<std::process::Output> {
        Command::from(command).output().await
    }

    async fn shutdown(&mut self) {
        dispatch_engines!(self, e, { e.shutdown().await })
    }

    fn error_sql_state(err: &Self::Error) -> Option<String> {
        err.sqlstate.clone()
    }

    fn reports_sql_state(&self) -> bool {
        dispatch_engines!(self, e, { e.reports_sql_state() })
    }

    fn is_closed(&self) -> bool {
        dispatch_engines!(self, e, { e.is_closed() })
    }

    fn describe<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> futures::future::BoxFuture<'a, Option<Vec<Self::ColumnType>>> {
        dispatch_engines!(self, e, { e.describe(sql) })
    }
}
