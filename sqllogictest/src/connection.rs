use std::collections::HashMap;
use std::future::IntoFuture;

use futures::future::join_all;
use futures::Future;

use crate::{AsyncDB, Connection as ConnectionName, DBPort, SslMode};

/// Trait for making connections to an [`AsyncDB`].
///
/// This is introduced to allow querying the database with different connections
/// (then generally different sessions) in a single test file with `connection` records.
pub trait MakeConnection {
    /// The database type.
    type Conn: AsyncDB;
    /// The future returned by [`MakeConnection::make`].
    type MakeFuture: Future<Output = Result<Self::Conn, <Self::Conn as AsyncDB>::Error>>;

    /// Creates a new connection to the database using the given [`SslMode`],
    /// optional port override, and optional login-user / login-password /
    /// database override.
    fn make(
        &mut self,
        ssl_mode: SslMode,
        port: DBPort,
        user: Option<String>,
        password: Option<String>,
        database: Option<String>,
    ) -> Self::MakeFuture;
}

/// Make connections directly from a closure returning a future.
///
/// The closure receives the [`SslMode`], optional port override, and optional
/// login-user / login-password / database override so callers can configure
/// TLS, routing, the authenticating credentials, and the target database per
/// connection.
impl<D: AsyncDB, F, Fut> MakeConnection for F
where
    F: FnMut(SslMode, DBPort, Option<String>, Option<String>, Option<String>) -> Fut,
    Fut: IntoFuture<Output = Result<D, D::Error>>,
{
    type Conn = D;
    type MakeFuture = Fut::IntoFuture;

    fn make(
        &mut self,
        ssl_mode: SslMode,
        port: DBPort,
        user: Option<String>,
        password: Option<String>,
        database: Option<String>,
    ) -> Self::MakeFuture {
        self(ssl_mode, port, user, password, database).into_future()
    }
}

/// Connections established in a [`Runner`](crate::Runner).
pub(crate) struct Connections<D, M> {
    make_conn: M,
    conns: HashMap<ConnectionName, D>,
    expected_closures: u64,
    opened_after: HashMap<ConnectionName, u64>,
}

impl<D: AsyncDB, M: MakeConnection<Conn = D>> Connections<D, M> {
    pub fn new(make_conn: M) -> Self {
        Connections {
            make_conn,
            conns: HashMap::new(),
            expected_closures: 0,
            opened_after: HashMap::new(),
        }
    }

    /// Get a connection by name. Make a new connection if it doesn't exist, or if the server
    /// closed it and a record passed on an error since it was opened, as the record that
    /// restarts the server does. A connection closed with no such record is handed out as it is,
    /// so the record fails.
    ///
    /// The [`SslMode`] from the [`ConnectionName`] is forwarded to
    /// [`MakeConnection::make`] only when creating a new connection — it is
    /// ignored on cache hits since the connection is already established.
    pub async fn get(&mut self, name: ConnectionName) -> Result<D, D::Error> {
        if let Some(mut conn) = self.conns.remove(&name) {
            if !conn.is_closed() || self.opened_after.get(&name) == Some(&self.expected_closures) {
                return Ok(conn);
            }
            conn.shutdown().await;
        }
        let (ssl_mode, port, user, password, database) = match &name {
            ConnectionName::Named {
                ssl_mode,
                port,
                user,
                password,
                database,
                ..
            } => (
                ssl_mode.clone(),
                port.clone(),
                user.clone(),
                password.clone(),
                database.clone(),
            ),
            ConnectionName::Default => (SslMode::Disable, DBPort::Plain, None, None, None),
        };
        let conn = self
            .make_conn
            .make(ssl_mode, port, user, password, database)
            .await?;
        self.opened_after.insert(name, self.expected_closures);
        Ok(conn)
    }

    pub async fn put(&mut self, name: ConnectionName, mut conn: D, passed: bool, errored: bool) {
        if !conn.is_closed() || (passed && !errored) {
            self.conns.insert(name, conn);
            return;
        }
        if passed {
            self.expected_closures += 1;
        }
        conn.shutdown().await;
    }

    pub async fn make_new(&mut self) -> Result<D, D::Error> {
        self.make_conn
            .make(SslMode::Disable, DBPort::Plain, None, None, None)
            .await
    }

    /// Shutdown all connections.
    pub async fn shutdown_all(&mut self) {
        join_all(self.conns.values_mut().map(|conn| conn.shutdown())).await;
    }
}
