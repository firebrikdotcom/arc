//! PostgreSQL-backed [`AccessLogger`]: read-access entries of every server in
//! one table, searchable by record, person and time.

use crate::schema_check::{columns, misfit, Table};
use crate::sqlx;
use arc_core::access_log::{
    AccessLogCursor, AccessLogEntry, AccessLogError, AccessLogFailure, AccessLogPage,
    AccessLogPrivacy, AccessLogQuery, AccessLogger, AccessedResource, Identity, PurposeOfUse,
    Sensitivity,
};
use async_trait::async_trait;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgRow, PoolConnection};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection, PgExecutor, Postgres, Row as _};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

const ACCESS_LOG_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS access_log (
    id                  BIGSERIAL PRIMARY KEY,
    access_id           TEXT      NOT NULL UNIQUE,
    timestamp_utc_us    BIGINT    NOT NULL,
    actor_id            TEXT      NOT NULL,
    resource_kind       TEXT      NOT NULL,
    resource_identifier TEXT      NOT NULL,
    entry_json          JSONB     NOT NULL
);
CREATE INDEX IF NOT EXISTS access_log_resource_idx
    ON access_log (resource_kind, resource_identifier, timestamp_utc_us DESC, id DESC);
CREATE INDEX IF NOT EXISTS access_log_actor_idx
    ON access_log (actor_id, timestamp_utc_us DESC, id DESC);
CREATE INDEX IF NOT EXISTS access_log_time_idx
    ON access_log (timestamp_utc_us DESC, id DESC);
"#;

/// Whether everything in [`ACCESS_LOG_SCHEMA`] is there already. Repeating the
/// DDL would lock out writers of the other servers behind any long statement.
const SCHEMA_EXISTS: &str = "SELECT to_regclass('access_log') IS NOT NULL \
     AND to_regclass('access_log_resource_idx') IS NOT NULL \
     AND to_regclass('access_log_actor_idx') IS NOT NULL \
     AND to_regclass('access_log_time_idx') IS NOT NULL";

/// Serializes concurrent schema creation across processes (arbitrary, stable).
const SCHEMA_LOCK: i64 = 0x6172_635f_6163_6c67; // "arc_aclg"

/// Longest actor id, and longest resource kind plus identifier, in bytes. An
/// index row cannot be larger than about 2700 bytes.
const MAX_INDEXED_BYTES: usize = 2_048;

/// The logger's own pool, so that logging cannot use up the application's.
const MAX_CONNECTIONS: u32 = 4;

/// Rows [`PostgresAccessLogger::purge_before`] deletes per statement.
const PURGE_BATCH: i64 = 1_000;

/// How long [`PostgresAccessLogger::initialize_schema`] waits for the other
/// servers that start at the same time.
const SCHEMA_WAIT: Duration = Duration::from_secs(30);

const CONNECT: &str = "postgres access log: could not connect";
const PREPARE: &str = "postgres access log: could not prepare the access_log table";
const CHECK: &str = "postgres access log: could not check the access_log table";
const SAVE: &str = "postgres access log: could not save the entry";
const SEARCH: &str = "postgres access log: could not search entries";
const READ: &str = "postgres access log: could not read an entry";
const DELETE: &str = "postgres access log: could not delete entries";

/// An error without SQL, values or the database URL.
fn failed(action: &'static str, error: &sqlx::Error) -> AccessLogError {
    AccessLogError::Database {
        action,
        reason: reason(error),
    }
}

fn reason(error: &sqlx::Error) -> AccessLogFailure {
    use std::io::ErrorKind;
    match error {
        sqlx::Error::Database(error) => error
            .code()
            .and_then(|code| code.as_bytes().try_into().ok())
            .filter(|code: &[u8; 5]| code.iter().all(u8::is_ascii_alphanumeric))
            .map_or(AccessLogFailure::Other, AccessLogFailure::SqlState),
        sqlx::Error::PoolTimedOut => AccessLogFailure::Timeout,
        sqlx::Error::Configuration(_) => AccessLogFailure::Configuration,
        sqlx::Error::Tls(_) => AccessLogFailure::Tls,
        sqlx::Error::Io(error) => match error.kind() {
            ErrorKind::ConnectionRefused => AccessLogFailure::Refused,
            ErrorKind::TimedOut => AccessLogFailure::Timeout,
            // How rustls reports a failed handshake, such as a bad certificate.
            ErrorKind::InvalidData => AccessLogFailure::Tls,
            // The standard library has no kind for a failed name lookup.
            _ if error.to_string().starts_with("failed to lookup address") => AccessLogFailure::Dns,
            _ => AccessLogFailure::Network,
        },
        sqlx::Error::Decode(_)
        | sqlx::Error::ColumnDecode { .. }
        | sqlx::Error::ColumnNotFound(_) => AccessLogFailure::Unreadable,
        _ => AccessLogFailure::Other,
    }
}

/// Postgres text cannot hold a NUL character.
fn reject_nul<'a>(texts: impl IntoIterator<Item = &'a str>) -> Result<(), AccessLogError> {
    if texts.into_iter().any(|text| text.contains('\0')) {
        return Err(AccessLogError::Validation(
            "access log text must not contain a NUL character".into(),
        ));
    }
    Ok(())
}

/// Who may take a connection.
enum Slot {
    /// Every connection of the pool: a request waits for the write.
    Any,
    /// Only half of them, so that slow searches cannot hold up writes.
    Limited,
}

/// A connection that gives its place in the pool back in bounded time.
///
/// sqlx tests a returned connection in the background without a time limit. On
/// a network that stopped answering that test never ends, and the place would
/// be lost until the operating system gives up on the TCP connection.
struct Lease {
    connection: PoolConnection<Postgres>,
    permit: Option<OwnedSemaphorePermit>,
    timeout: Duration,
}

impl Drop for Lease {
    fn drop(&mut self) {
        // From here the returned future owns the connection: dropping it, also
        // without a runtime to run it, closes the connection and frees the place.
        let returned = self.connection.return_to_pool();
        let (permit, timeout) = (self.permit.take(), self.timeout);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = tokio::time::timeout(timeout, returned).await;
                drop(permit);
            });
        }
    }
}

type Operation<'c, T> = Pin<Box<dyn Future<Output = Result<T, sqlx::Error>> + Send + 'c>>;

/// Access logger that stores entries in the `access_log` table of a
/// PostgreSQL database. `Ok(())` from
/// [`log_access`](AccessLogger::log_access) means the insert is committed.
///
/// There are no retries and no in-memory fallback. A call that is cancelled or
/// times out can still have committed its entry.
///
/// Searches and [`purge_before`](Self::purge_before) together use at most half
/// of the pool's connections (at least one); the others stay free for writes.
#[derive(Clone)]
pub struct PostgresAccessLogger {
    pool: PgPool,
    privacy: AccessLogPrivacy,
    /// Longest wait for a connection. An operation may take twice as long,
    /// connection included.
    timeout: Duration,
    schema_wait: Duration,
    /// For [`Slot::Limited`].
    limited: Arc<Semaphore>,
}

impl PostgresAccessLogger {
    /// Connect to `url` with a pool of at most four connections. Waiting for a
    /// connection and running a statement may each take `busy_timeout`. Call
    /// [`Self::initialize_schema`] before first use.
    ///
    /// # Errors
    ///
    /// [`AccessLogError::Validation`] for a timeout outside 1..=30000 ms,
    /// [`AccessLogError::Database`] when the database cannot be reached.
    pub async fn open(
        url: &str,
        privacy: AccessLogPrivacy,
        busy_timeout: Duration,
    ) -> Result<Self, AccessLogError> {
        let timeout_ms = busy_timeout.as_millis();
        if !(1..=30_000).contains(&timeout_ms) {
            return Err(AccessLogError::Validation(
                "access log busy timeout must be 1..=30000 ms".into(),
            ));
        }
        let options: PgConnectOptions = url.parse().map_err(|e| failed(CONNECT, &e))?;
        let connected = PgPoolOptions::new()
            .max_connections(MAX_CONNECTIONS)
            .acquire_timeout(busy_timeout)
            .after_connect(move |conn, _| {
                Box::pin(async move {
                    sqlx::query("SELECT set_config('statement_timeout', $1, false)")
                        .bind(timeout_ms.to_string())
                        .execute(conn)
                        .await
                        .map(drop)
                })
            })
            .connect_with(options.clone())
            .await;
        match connected {
            Ok(pool) => Ok(Self::with_pool(pool, privacy)),
            // The pool retries a refused connection until its time is up and
            // then reports only that; one direct attempt tells the reason.
            Err(sqlx::Error::PoolTimedOut) => {
                let attempt = PgConnection::connect_with(&options);
                let error = match tokio::time::timeout(busy_timeout, attempt).await {
                    Ok(Err(error)) => error,
                    _ => sqlx::Error::PoolTimedOut,
                };
                Err(failed(CONNECT, &error))
            }
            Err(error) => Err(failed(CONNECT, &error)),
        }
    }

    /// Build a logger from an existing pool. Its acquire timeout takes the
    /// place of `busy_timeout`. Set a `statement_timeout` on the pool's
    /// connections yourself, as [`open`](Self::open) does: without one, a
    /// search that times out here keeps running in Postgres.
    pub fn with_pool(pool: PgPool, privacy: AccessLogPrivacy) -> Self {
        let options = pool.options();
        let limited = (options.get_max_connections() / 2).max(1);
        Self {
            timeout: options.get_acquire_timeout(),
            schema_wait: SCHEMA_WAIT,
            limited: Arc::new(Semaphore::new(limited as usize)),
            pool,
            privacy,
        }
    }

    /// Check that the tables this store uses are there, without changing anything or taking a lock:
    /// for a server in standby (`SchemaSetup::CheckOnly` in `arc-stack`).
    ///
    /// # Errors
    ///
    /// A table or column is missing, or has another type; the message names all of them. Also a database error.
    pub async fn check_schema(&self) -> Result<(), AccessLogError> {
        let required: [Table; 1] = [(
            "access_log",
            columns![
                "id",
                "access_id",
                "timestamp_utc_us",
                "actor_id",
                "resource_kind",
                "resource_identifier",
                "entry_json",
            ],
        )];
        let misfit = self
            .run(CHECK, Slot::Any, self.timeout, |conn| {
                Box::pin(async move { misfit(conn, &required).await })
            })
            .await?;
        misfit.map_or(Ok(()), |misfit| Err(AccessLogError::Validation(misfit)))
    }

    /// Create the `access_log` table and its indexes if absent, then prove
    /// that this role can write and read entries (with an insert that is
    /// rolled back). Idempotent and safe to run from several servers at once.
    ///
    /// # Errors
    ///
    /// [`AccessLogError::Database`] when the table cannot be created or used,
    /// for example without rights or because another `access_log` table exists.
    pub async fn initialize_schema(&self) -> Result<(), AccessLogError> {
        let (entry, json) = AccessLogPrivacy::default().prepare(
            Identity::new("system"),
            AccessedResource::new("access_log", "startup-check", Sensitivity::Internal),
            PurposeOfUse::Operations,
            None,
        )?;
        let limit = self
            .schema_wait
            .saturating_add(self.timeout.saturating_mul(2));
        self.run(PREPARE, Slot::Any, limit, |conn| {
            Box::pin(async move {
                let mut tx = conn.begin().await?;
                lock_schema(&mut tx).await?;
                let exists: bool = sqlx::query_scalar(SCHEMA_EXISTS)
                    .fetch_one(&mut *tx)
                    .await?;
                if !exists {
                    sqlx::raw_sql(ACCESS_LOG_SCHEMA).execute(&mut *tx).await?;
                }
                tx.commit().await?;

                let mut tx = conn.begin().await?;
                insert(&mut *tx, &entry, json).await?;
                let sql = format!("SELECT {ENTRY_COLUMNS} FROM access_log WHERE access_id = $1");
                let row = sqlx::query(AssertSqlSafe(sql))
                    .bind(entry.access_id.to_string())
                    .fetch_one(&mut *tx)
                    .await?;
                // A table of another origin can take the entry and still not
                // give it back in the form that searches need.
                read_row(&row)?;
                tx.rollback().await
            })
        })
        .await
    }

    /// Delete the entries older than `cutoff_us` (UTC microseconds) and return
    /// how many. Nothing calls this by itself. It deletes in batches, each
    /// committed on its own, so after an error run it again to continue. The
    /// role needs the `DELETE` right on the table.
    ///
    /// # Errors
    ///
    /// [`AccessLogError::Database`] when a batch fails.
    pub async fn purge_before(&self, cutoff_us: i64) -> Result<u64, AccessLogError> {
        let mut deleted = 0;
        loop {
            let batch = self
                .run(DELETE, Slot::Limited, self.deadline(), |conn| {
                    Box::pin(async move {
                        sqlx::query(
                            "DELETE FROM access_log WHERE id IN (\
                                 SELECT id FROM access_log WHERE timestamp_utc_us < $1 \
                                 ORDER BY timestamp_utc_us, id LIMIT $2)",
                        )
                        .bind(cutoff_us)
                        .bind(PURGE_BATCH)
                        .execute(conn)
                        .await
                    })
                })
                .await?
                .rows_affected();
            deleted += batch;
            if batch < PURGE_BATCH as u64 {
                return Ok(deleted);
            }
        }
    }

    fn deadline(&self) -> Duration {
        self.timeout.saturating_mul(2)
    }

    /// Run one operation on a connection of the pool within `limit`, so a
    /// network that stops answering can hold neither a request nor a
    /// connection for ever. Everything that uses the pool goes through here.
    async fn run<T>(
        &self,
        action: &'static str,
        slot: Slot,
        limit: Duration,
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T>,
    ) -> Result<T, AccessLogError> {
        let started = Instant::now();
        let mut lease = tokio::time::timeout(self.timeout, self.lease(slot))
            .await
            .unwrap_or(Err(sqlx::Error::PoolTimedOut))
            .map_err(|e| failed(action, &e))?;
        let left = limit.saturating_sub(started.elapsed());
        match tokio::time::timeout(left, operation(&mut lease.connection)).await {
            Ok(result) => result.map_err(|e| failed(action, &e)),
            Err(_) => {
                // Not even `statement_timeout` brought an answer: do not wait
                // for this connection any longer.
                lease.timeout = Duration::ZERO;
                Err(failed(action, &sqlx::Error::PoolTimedOut))
            }
        }
    }

    async fn lease(&self, slot: Slot) -> Result<Lease, sqlx::Error> {
        let permit = match slot {
            Slot::Any => None,
            Slot::Limited => Some(
                self.limited
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| sqlx::Error::PoolClosed)?,
            ),
        };
        Ok(Lease {
            connection: self.pool.acquire().await?,
            permit,
            timeout: self.timeout,
        })
    }
}

/// Take the lock that lets one server at a time create the table. Several
/// servers can start together and wait for each other here.
async fn lock_schema(conn: &mut PgConnection) -> Result<(), sqlx::Error> {
    // A server cut off while it holds the lock must not keep the others from
    // starting until TCP gives up, so Postgres ends its idle transaction.
    sqlx::raw_sql(
        "SET LOCAL statement_timeout = '30s'; \
         SET LOCAL idle_in_transaction_session_timeout = '3s'",
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(SCHEMA_LOCK)
        .execute(conn)
        .await
        .map(drop)
}

/// What [`read_row`] needs.
const ENTRY_COLUMNS: &str = "id, timestamp_utc_us, entry_json::text AS entry_json";

fn read_row(row: &PgRow) -> Result<(AccessLogCursor, AccessLogEntry), sqlx::Error> {
    let cursor = AccessLogCursor::new(row.try_get("timestamp_utc_us")?, row.try_get("id")?);
    let json: String = row.try_get("entry_json")?;
    let entry = serde_json::from_str(&json).map_err(|e| sqlx::Error::Decode(e.into()))?;
    Ok((cursor, entry))
}

async fn insert(
    executor: impl PgExecutor<'_>,
    entry: &AccessLogEntry,
    json: String,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO access_log (access_id, timestamp_utc_us, actor_id, resource_kind, \
                                 resource_identifier, entry_json) \
         VALUES ($1, $2, $3, $4, $5, $6::text::jsonb)",
    )
    .bind(entry.access_id.to_string())
    .bind(entry.timestamp_utc_us)
    .bind(entry.actor.actor_id.clone())
    .bind(entry.resource.kind.clone())
    .bind(entry.resource.identifier.clone())
    .bind(json)
    .execute(executor)
    .await
    .map(drop)
}

/// The search statement: only the filters in use, so that each combination is
/// planned on its own index. Values are always bound, never part of the text.
fn search_sql(query: &AccessLogQuery) -> String {
    let mut parameters = 0;
    let mut next = || {
        parameters += 1;
        format!("${parameters}")
    };
    let mut conditions = Vec::new();
    if query.resource.is_some() {
        conditions.push(format!(
            "resource_kind = {} AND resource_identifier = {}",
            next(),
            next()
        ));
    }
    if query.actor_id.is_some() {
        conditions.push(format!("actor_id = {}", next()));
    }
    if query.from_us.is_some() {
        conditions.push(format!("timestamp_utc_us >= {}", next()));
    }
    if query.to_us.is_some() {
        conditions.push(format!("timestamp_utc_us < {}", next()));
    }
    if query.after.is_some() {
        conditions.push(format!("(timestamp_utc_us, id) < ({}, {})", next(), next()));
    }
    let filter = if conditions.is_empty() {
        String::new()
    } else {
        format!("WHERE {} ", conditions.join(" AND "))
    };
    format!(
        "SELECT {ENTRY_COLUMNS} FROM access_log {filter}\
         ORDER BY timestamp_utc_us DESC, id DESC LIMIT {}",
        next()
    )
}

#[async_trait]
impl AccessLogger for PostgresAccessLogger {
    async fn log_access(
        &self,
        actor: Identity,
        resource: AccessedResource,
        purpose: PurposeOfUse,
        correlation_id: Option<Uuid>,
    ) -> Result<(), AccessLogError> {
        let (entry, json) = self
            .privacy
            .prepare(actor, resource, purpose, correlation_id)?;
        let AccessLogEntry {
            actor, resource, ..
        } = &entry;
        reject_nul(
            [&actor.actor_id, &resource.kind, &resource.identifier]
                .into_iter()
                .chain(&resource.fields)
                .chain(&actor.source_ip)
                .chain(&actor.user_agent)
                .map(String::as_str),
        )?;
        if entry.actor.actor_id.len() > MAX_INDEXED_BYTES
            || entry.resource.kind.len() + entry.resource.identifier.len() > MAX_INDEXED_BYTES
        {
            return Err(AccessLogError::Validation(format!(
                "actor id and resource name must each fit in {MAX_INDEXED_BYTES} bytes"
            )));
        }
        self.run(SAVE, Slot::Any, self.deadline(), |conn| {
            Box::pin(async move { insert(conn, &entry, json).await })
        })
        .await
    }

    async fn search(&self, query: &AccessLogQuery) -> Result<AccessLogPage, AccessLogError> {
        query.validate()?;
        reject_nul(
            (query.resource.iter())
                .flat_map(|(kind, identifier)| [kind, identifier])
                .chain(&query.actor_id)
                .map(String::as_str),
        )?;
        let mut statement = sqlx::query(AssertSqlSafe(search_sql(query)));
        // Bind in the order `search_sql` numbers the parameters.
        if let Some((kind, identifier)) = &query.resource {
            statement = statement.bind(kind.clone()).bind(identifier.clone());
        }
        if let Some(actor_id) = &query.actor_id {
            statement = statement.bind(actor_id.clone());
        }
        if let Some(from) = query.from_us {
            statement = statement.bind(from);
        }
        if let Some(to) = query.to_us {
            statement = statement.bind(to);
        }
        if let Some(after) = query.after {
            statement = statement.bind(after.timestamp_utc_us()).bind(after.id());
        }
        // One more than the page tells whether there is a next page.
        statement = statement.bind(i64::from(query.limit) + 1);

        let limit = query.limit as usize;
        let rows = self
            .run(SEARCH, Slot::Limited, self.deadline(), |conn| {
                Box::pin(async move { statement.fetch_all(conn).await })
            })
            .await?;
        let mut entries = Vec::with_capacity(rows.len().min(limit));
        let mut last = None;
        for row in rows.iter().take(limit) {
            let (cursor, entry) = read_row(row).map_err(|e| failed(READ, &e))?;
            entries.push(entry);
            last = Some(cursor);
        }
        Ok(AccessLogPage::new(
            entries,
            last.filter(|_| rows.len() > limit),
        ))
    }
}

/// Run against a live PostgreSQL database when `ARC_POSTGRES_TEST_DATABASE_URL`
/// is set (each test in its own schema); otherwise each test returns early.
///
/// The tests with a database are serial, like the others of this crate: a statement that waits or
/// sleeps holds a snapshot, `CREATE INDEX CONCURRENTLY` waits for it in every schema of the
/// database, and the index tests give up after a `lock_timeout` of 2 s.
#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{watch, Barrier};
    use tokio::task::JoinSet;

    /// The limit of the loggers. Also those that must run into it get this much, so that a slow
    /// machine still has time to open them and to start everything that has to wait together.
    const TIMEOUT: Duration = Duration::from_secs(5);
    /// Ends a test that waits for something that never happens.
    const NEVER: Duration = Duration::from_secs(30);

    /// A fresh schema, and a URL whose connections use only that schema.
    struct Isolated {
        admin: PgPool,
        schema: String,
        url: String,
    }

    impl Isolated {
        async fn new() -> Option<Self> {
            let base = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
            let schema = format!("arc_access_log_test_{}", Uuid::new_v4().simple());
            let separator = if base.contains('?') { '&' } else { '?' };
            let url = format!("{base}{separator}options=-csearch_path%3D{schema}");
            let admin = PgPoolOptions::new()
                .max_connections(1)
                .connect(&base)
                .await
                .unwrap();
            let test = Self { admin, schema, url };
            test.exec(&format!("CREATE SCHEMA {}", test.schema)).await;
            Some(test)
        }

        async fn exec(&self, sql: &str) {
            sqlx::raw_sql(AssertSqlSafe(sql.to_string()))
                .execute(&self.admin)
                .await
                .unwrap();
        }

        /// A logger with its own pool, like one server.
        async fn server(&self, privacy: AccessLogPrivacy) -> PostgresAccessLogger {
            let logger = PostgresAccessLogger::open(&self.url, privacy, TIMEOUT)
                .await
                .unwrap();
            logger.initialize_schema().await.unwrap();
            logger
        }

        async fn logger(&self) -> PostgresAccessLogger {
            self.server(AccessLogPrivacy::default()).await
        }

        async fn finish(self) {
            self.exec(&format!("DROP SCHEMA {} CASCADE", self.schema))
                .await;
        }
    }

    async fn read(logger: &dyn AccessLogger, actor: &str, record: &str) {
        logger
            .log_access(
                Identity::new(actor),
                AccessedResource::new("Patient", record, Sensitivity::Phi).with_fields(["name"]),
                PurposeOfUse::Treatment,
                Some(Uuid::nil()),
            )
            .await
            .unwrap();
    }

    /// Insert an entry with a chosen time.
    async fn read_at(logger: &PostgresAccessLogger, actor: &str, record: &str, time: i64) {
        let (mut entry, _) = AccessLogPrivacy::default()
            .prepare(
                Identity::new(actor),
                AccessedResource::new("Patient", record, Sensitivity::Phi),
                PurposeOfUse::Treatment,
                None,
            )
            .unwrap();
        entry.timestamp_utc_us = time;
        let json = serde_json::to_string(&entry).unwrap();
        insert(&logger.pool, &entry, json).await.unwrap();
    }

    fn patient(record: &str) -> AccessLogQuery {
        AccessLogQuery {
            resource: Some(("Patient".into(), record.into())),
            ..AccessLogQuery::default()
        }
    }

    /// `actor/record@time` of every entry on the page.
    fn summary(page: &AccessLogPage) -> Vec<String> {
        page.entries
            .iter()
            .map(|e| {
                format!(
                    "{}/{}@{}",
                    e.actor.actor_id, e.resource.identifier, e.timestamp_utc_us
                )
            })
            .collect()
    }

    async fn seeded(test: &Isolated) -> PostgresAccessLogger {
        let logger = test.logger().await;
        for (actor, record, time) in [
            ("alice", "1", 10),
            ("bob", "1", 20),
            ("alice", "2", 30),
            ("alice", "1", 40),
        ] {
            read_at(&logger, actor, record, time).await;
        }
        logger
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn log_access_round_trips_entry() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger: Arc<dyn AccessLogger> = Arc::new(test.logger().await);
        read(logger.as_ref(), "alice", "42").await;
        let page = logger.search(&AccessLogQuery::default()).await.unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.next, None);
        let entry = &page.entries[0];
        assert_eq!(entry.actor, Identity::new("alice"));
        assert_eq!(entry.resource.kind, "Patient");
        assert_eq!(entry.resource.identifier, "42");
        assert_eq!(entry.resource.fields, ["name"]);
        assert_eq!(entry.resource.sensitivity, Sensitivity::Phi);
        assert_eq!(entry.purpose, PurposeOfUse::Treatment);
        assert_eq!(entry.correlation_id, Some(Uuid::nil()));
        assert!(entry.timestamp_utc_us > 0);
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn two_loggers_share_one_table() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let (one, two) = (test.logger().await, test.logger().await);
        read(&one, "alice", "42").await;
        read(&two, "bob", "42").await;
        for logger in [&one, &two] {
            let page = logger.search(&patient("42")).await.unwrap();
            let mut actors: Vec<_> = page.entries.iter().map(|e| &e.actor.actor_id).collect();
            actors.sort();
            assert_eq!(actors, ["alice", "bob"]);
        }
        test.finish().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[serial_test::serial]
    async fn concurrent_initialization_is_safe() {
        const SERVERS: usize = 12;
        for _ in 0..4 {
            let Some(test) = Isolated::new().await else {
                return;
            };
            let barrier = Arc::new(Barrier::new(SERVERS));
            let mut tasks = Vec::new();
            for _ in 0..SERVERS {
                let logger =
                    PostgresAccessLogger::open(&test.url, AccessLogPrivacy::default(), TIMEOUT)
                        .await
                        .unwrap();
                let barrier = barrier.clone();
                tasks.push(tokio::spawn(async move {
                    barrier.wait().await;
                    logger.initialize_schema().await.map(|()| logger)
                }));
            }
            let mut loggers = Vec::new();
            for task in tasks {
                loggers.push(task.await.unwrap().unwrap());
            }
            read(&loggers[0], "alice", "42").await;
            let page = loggers[SERVERS - 1]
                .search(&AccessLogQuery::default())
                .await
                .unwrap();
            assert_eq!(page.entries.len(), 1, "the startup check leaves no entry");
            test.finish().await;
        }
    }

    /// A server that starts must not wait for, or hold up, writers of the
    /// others: the DDL is skipped when the table is complete.
    #[tokio::test]
    #[serial_test::serial]
    async fn a_server_cut_off_during_startup_does_not_stop_the_others() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let cut_off = PostgresAccessLogger::open(&test.url, AccessLogPrivacy::default(), TIMEOUT)
            .await
            .unwrap();
        let mut tx = cut_off.pool.begin().await.unwrap();
        lock_schema(&mut tx).await.unwrap();
        // The first server says nothing more, and its connection stays open. Postgres ends its
        // transaction after 3 s idle; without that, the second server's 30 s statement timeout
        // would fail it. NEVER leaves room for a loaded machine.
        tokio::time::timeout(NEVER, test.logger())
            .await
            .expect("a second server starts although the first one holds the lock");
        drop(tx);
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn initialization_does_not_block_behind_writers() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test.logger().await;
        let mut writer = logger.pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE access_log IN ROW EXCLUSIVE MODE")
            .execute(&mut *writer)
            .await
            .unwrap();
        tokio::time::timeout(TIMEOUT * 2, test.logger())
            .await
            .expect("a second server starts while a write is open");
        writer.rollback().await.unwrap();
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn initialization_fails_when_the_table_is_unusable() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        test.exec(&format!(
            "CREATE TABLE {}.access_log (id BIGINT, note TEXT)",
            test.schema
        ))
        .await;
        let logger = PostgresAccessLogger::open(&test.url, AccessLogPrivacy::default(), TIMEOUT)
            .await
            .unwrap();
        assert!(matches!(
            logger.initialize_schema().await,
            Err(AccessLogError::Database { .. })
        ));
        // Complete table, but every insert is refused.
        test.exec(&format!("DROP TABLE {}.access_log", test.schema))
            .await;
        logger.initialize_schema().await.unwrap();
        test.exec(&format!(
            "ALTER TABLE {}.access_log ADD CONSTRAINT closed CHECK (false)",
            test.schema
        ))
        .await;
        assert!(matches!(
            logger.initialize_schema().await,
            Err(AccessLogError::Database { .. })
        ));
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn search_by_resource() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = seeded(&test).await;
        let page = logger.search(&patient("1")).await.unwrap();
        assert_eq!(summary(&page), ["alice/1@40", "bob/1@20", "alice/1@10"]);
        let other_kind = AccessLogQuery {
            resource: Some(("Order".into(), "1".into())),
            ..AccessLogQuery::default()
        };
        assert!(logger.search(&other_kind).await.unwrap().entries.is_empty());
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn search_by_actor() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = seeded(&test).await;
        let query = AccessLogQuery {
            actor_id: Some("alice".into()),
            ..AccessLogQuery::default()
        };
        let page = logger.search(&query).await.unwrap();
        assert_eq!(summary(&page), ["alice/1@40", "alice/2@30", "alice/1@10"]);
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn search_by_date_range() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = seeded(&test).await;
        let range = |from_us, to_us| AccessLogQuery {
            from_us,
            to_us,
            ..AccessLogQuery::default()
        };
        // The start is included, the end is not.
        let page = logger.search(&range(Some(20), Some(40))).await.unwrap();
        assert_eq!(summary(&page), ["alice/2@30", "bob/1@20"]);
        let page = logger.search(&range(Some(30), None)).await.unwrap();
        assert_eq!(summary(&page), ["alice/1@40", "alice/2@30"]);
        let page = logger.search(&range(None, Some(20))).await.unwrap();
        assert_eq!(summary(&page), ["alice/1@10"]);
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn search_combines_filters() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = seeded(&test).await;
        let mut query = AccessLogQuery {
            actor_id: Some("alice".into()),
            from_us: Some(5),
            to_us: Some(41),
            limit: 1,
            ..patient("1")
        };
        let first = logger.search(&query).await.unwrap();
        assert_eq!(summary(&first), ["alice/1@40"]);
        query.after = first.next;
        let second = logger.search(&query).await.unwrap();
        assert_eq!(summary(&second), ["alice/1@10"]);
        assert_eq!(second.next, None);
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn paging_is_stable_while_rows_arrive() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test.logger().await;
        for time in 1..=6 {
            read_at(&logger, "alice", "1", time).await;
        }
        let mut query = AccessLogQuery {
            limit: 2,
            ..patient("1")
        };
        let mut seen = Vec::new();
        for page_number in 0.. {
            let page = logger.search(&query).await.unwrap();
            seen.extend(page.entries.iter().map(|e| e.timestamp_utc_us));
            let Some(next) = page.next else { break };
            // Clients carry the cursor as text.
            query.after = Some(next.to_string().parse().unwrap());
            read_at(&logger, "alice", "1", 100 + page_number).await;
        }
        assert_eq!(seen, [6, 5, 4, 3, 2, 1]);
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn equal_timestamps_are_not_skipped() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test.logger().await;
        for actor in ["a", "b", "c", "d", "e"] {
            read_at(&logger, actor, "1", 7).await;
        }
        let mut query = AccessLogQuery {
            limit: 2,
            ..AccessLogQuery::default()
        };
        let mut seen = Vec::new();
        loop {
            let page = logger.search(&query).await.unwrap();
            seen.extend(page.entries.iter().map(|e| e.actor.actor_id.clone()));
            query.after = page.next;
            if query.after.is_none() {
                break;
            }
        }
        assert_eq!(seen, ["e", "d", "c", "b", "a"]);
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn invalid_query_is_rejected() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test.logger().await;
        for query in [
            AccessLogQuery {
                limit: 0,
                ..AccessLogQuery::default()
            },
            AccessLogQuery {
                limit: 201,
                ..AccessLogQuery::default()
            },
            AccessLogQuery {
                from_us: Some(2),
                to_us: Some(2),
                ..AccessLogQuery::default()
            },
        ] {
            assert!(matches!(
                logger.search(&query).await,
                Err(AccessLogError::Validation(_))
            ));
        }
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn privacy_flags_drop_ip_and_user_agent() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let actor = Identity {
            actor_id: "alice".into(),
            session_id: Some("SECRET-TOKEN".into()),
            source_ip: Some("192.0.2.1".into()),
            user_agent: Some("agent".into()),
        };
        for (include, record) in [(false, "off"), (true, "on")] {
            let privacy = AccessLogPrivacy {
                include_source_ip: include,
                include_user_agent: include,
            };
            let logger = test.server(privacy).await;
            logger
                .log_access(
                    actor.clone(),
                    AccessedResource::new("Patient", record, Sensitivity::Phi),
                    PurposeOfUse::Treatment,
                    None,
                )
                .await
                .unwrap();
            let page = logger.search(&patient(record)).await.unwrap();
            let stored = &page.entries[0].actor;
            assert_eq!(stored.session_id, None);
            assert_eq!(stored.source_ip.as_deref(), include.then_some("192.0.2.1"));
            assert_eq!(stored.user_agent.as_deref(), include.then_some("agent"));
        }
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn oversized_names_are_rejected_and_the_largest_fit() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test.logger().await;
        // Random text, which Postgres cannot compress to fit an index row.
        let noise: String = (0..64)
            .map(|_| Uuid::new_v4().simple().to_string())
            .collect();
        let log = |actor: String, record: String| {
            logger.log_access(
                Identity::new(actor),
                AccessedResource::new("P", record, Sensitivity::Phi),
                PurposeOfUse::Treatment,
                None,
            )
        };
        assert_eq!(noise.len(), MAX_INDEXED_BYTES);
        log(noise.clone(), noise[1..].to_string()).await.unwrap();
        for (actor, record) in [
            (format!("{noise}x"), "1".to_string()),
            ("alice".to_string(), noise.clone()),
        ] {
            assert!(matches!(
                log(actor, record).await,
                Err(AccessLogError::Validation(_))
            ));
        }
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn a_blocked_write_gives_up_and_recovers() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test.logger().await;
        let mut lock = test.admin.begin().await.unwrap();
        sqlx::raw_sql(AssertSqlSafe(format!(
            "LOCK TABLE {}.access_log IN ACCESS EXCLUSIVE MODE",
            test.schema
        )))
        .execute(&mut *lock)
        .await
        .unwrap();
        let write = tokio::time::timeout(NEVER, try_read(&logger)).await;
        let error = write.expect("it gives up").unwrap_err();
        assert!(matches!(error, AccessLogError::Database { .. }));
        lock.rollback().await.unwrap();
        read(&logger, "alice", "1").await;
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn errors_contain_no_entry_data() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test.logger().await;
        test.exec(&format!(
            "ALTER TABLE {}.access_log ADD CONSTRAINT closed CHECK (false)",
            test.schema
        ))
        .await;
        let error = logger
            .log_access(
                Identity::new("PRIVATE-ACTOR"),
                AccessedResource::new("Patient", "PRIVATE-RECORD", Sensitivity::Phi),
                PurposeOfUse::Treatment,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "access log sink failed: postgres access log: could not save the entry (SQLSTATE 23514)"
        );
        test.exec(&format!("DROP TABLE {}.access_log", test.schema))
            .await;
        let error = logger.search(&patient("PRIVATE-RECORD")).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "access log sink failed: postgres access log: could not search entries (SQLSTATE 42P01)"
        );
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn connect_errors_give_a_safe_reason() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let (_, server) = test.url.split_once('@').unwrap();
        for (url, reason) in [
            (
                "postgres://PRIVATE-USER:PRIVATE-PASSWORD@127.0.0.1:1/PRIVATE-DB".to_string(),
                "connection refused",
            ),
            (
                "postgres://PRIVATE-USER:PRIVATE-PASSWORD@private-host.invalid/PRIVATE-DB".into(),
                "host name not found",
            ),
            (
                format!("postgres://PRIVATE-USER:PRIVATE-PASSWORD@{server}"),
                "authentication failed, SQLSTATE 28P01",
            ),
            // The test server has no TLS.
            (
                format!("postgres://PRIVATE-USER:PRIVATE-PASSWORD@{server}&sslmode=require"),
                "TLS failed",
            ),
            (
                "postgres://PRIVATE-USER:PRIVATE-PASSWORD@private-host:PRIVATE-PORT/x".into(),
                "invalid connection settings",
            ),
        ] {
            let opened = PostgresAccessLogger::open(&url, AccessLogPrivacy::default(), TIMEOUT);
            let error = opened.await.err().expect(reason);
            for text in [error.to_string(), format!("{error:?}")] {
                assert!(!text.to_lowercase().contains("private"), "{text}");
            }
            assert_eq!(
                error.to_string(),
                format!(
                    "access log sink failed: postgres access log: could not connect ({reason})"
                )
            );
        }
        test.finish().await;
    }

    /// A TCP proxy in front of the test server. [`Proxy::silence`] is a network
    /// cut that nobody is told about: the connections made before stay open and
    /// carry nothing any more, while new ones work.
    struct Proxy {
        address: SocketAddr,
        cut: watch::Sender<()>,
        accepting: tokio::task::JoinHandle<()>,
    }

    impl Proxy {
        async fn start(server: String) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (cut, silenced) = watch::channel(());
            let accepting = tokio::spawn(async move {
                // Aborted, and so closed, together with this task.
                let mut connections = JoinSet::new();
                loop {
                    let (mut client, _) = listener.accept().await.unwrap();
                    let server = server.clone();
                    let mut silenced = silenced.clone();
                    silenced.mark_unchanged();
                    connections.spawn(async move {
                        let mut server = TcpStream::connect(server).await.unwrap();
                        let cut = tokio::select! {
                            _ = tokio::io::copy_bidirectional(&mut client, &mut server) => false,
                            changed = silenced.changed() => changed.is_ok(),
                        };
                        if cut {
                            std::future::pending::<()>().await;
                        }
                    });
                }
            });
            Self {
                address,
                cut,
                accepting,
            }
        }

        fn silence(&self) {
            self.cut.send(()).unwrap();
        }
    }

    impl Isolated {
        /// A proxy, and a logger that reaches the server only through it.
        async fn behind_proxy(&self) -> (Proxy, PostgresAccessLogger) {
            let (login, rest) = self.url.split_once('@').unwrap();
            let (server, database) = rest.split_once('/').unwrap();
            let server = if server.contains(':') {
                server.to_string()
            } else {
                format!("{server}:5432")
            };
            let proxy = Proxy::start(server).await;
            let url = format!("{login}@{}/{database}", proxy.address);
            let logger = PostgresAccessLogger::open(&url, AccessLogPrivacy::default(), TIMEOUT)
                .await
                .unwrap();
            logger.initialize_schema().await.unwrap();
            (proxy, logger)
        }

        /// Hold everything that touches the table until the transaction ends.
        async fn lock_table(&self) -> sqlx::Transaction<'static, Postgres> {
            let mut lock = self.admin.begin().await.unwrap();
            sqlx::raw_sql(AssertSqlSafe(format!(
                "LOCK TABLE {}.access_log IN ACCESS EXCLUSIVE MODE",
                self.schema
            )))
            .execute(&mut *lock)
            .await
            .unwrap();
            lock
        }

        /// Wait until `count` statements wait for the table lock. It gives up after a while,
        /// so that a statement that never arrives fails the test instead of hanging it.
        async fn wait_for_blocked(&self, lock: &mut PgConnection, count: i64) {
            let sql = format!(
                "SELECT count(*) FROM pg_locks \
                 WHERE NOT granted AND relation = '{}.access_log'::regclass",
                self.schema
            );
            let mut blocked = 0;
            tokio::time::timeout(TIMEOUT * 2, async {
                while blocked != count {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    blocked = sqlx::query_scalar(AssertSqlSafe(sql.clone()))
                        .fetch_one(&mut *lock)
                        .await
                        .unwrap();
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!("{count} statements never waited for the table together, last {blocked}")
            });
        }
    }

    async fn try_read(logger: &PostgresAccessLogger) -> Result<(), AccessLogError> {
        logger
            .log_access(
                Identity::new("alice"),
                AccessedResource::new("Patient", "1", Sensitivity::Phi),
                PurposeOfUse::Treatment,
                None,
            )
            .await
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn writes_recover_after_a_silent_network_cut() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let (proxy, logger) = test.behind_proxy().await;
        let mut lock = test.lock_table().await;
        let writes: Vec<_> = (0..MAX_CONNECTIONS)
            .map(|_| {
                let logger = logger.clone();
                tokio::spawn(async move { try_read(&logger).await })
            })
            .collect();
        test.wait_for_blocked(&mut lock, MAX_CONNECTIONS.into())
            .await;
        proxy.silence();
        lock.rollback().await.unwrap();
        for write in writes {
            assert!(matches!(
                write.await.unwrap(),
                Err(AccessLogError::Database {
                    action: SAVE,
                    reason: AccessLogFailure::Timeout
                })
            ));
        }
        // The server is reachable again: the very next write works.
        try_read(&logger).await.unwrap();
        proxy.accepting.abort();
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn no_operation_keeps_its_connection_after_a_silent_network_cut() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let (proxy, mut logger) = test.behind_proxy().await;
        logger.schema_wait = Duration::ZERO;
        let mut lock = test.lock_table().await;
        let spawn = |operation: &'static str| {
            let logger = logger.clone();
            tokio::spawn(async move {
                match operation {
                    "search" => logger.search(&AccessLogQuery::default()).await.map(drop),
                    "purge" => logger.purge_before(1).await.map(drop),
                    "start" => logger.initialize_schema().await,
                    _ => try_read(&logger).await,
                }
            })
        };
        let bounded = ["search", "purge", "start"].map(spawn);
        let cancelled = spawn("write");
        test.wait_for_blocked(&mut lock, MAX_CONNECTIONS.into())
            .await;
        proxy.silence();
        // Like a client that goes away while its request is running.
        cancelled.abort();
        lock.rollback().await.unwrap();
        for operation in bounded {
            let result = tokio::time::timeout(NEVER, operation).await;
            assert!(result.expect("it gives up").unwrap().is_err());
        }
        // Closed at once, not after another `TIMEOUT` of waiting for the silent server.
        let _ = tokio::time::timeout(TIMEOUT / 2, async {
            while logger.pool.size() > 0 || logger.limited.available_permits() < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert_eq!(logger.pool.size(), 0, "no place in the pool is lost");
        assert_eq!(logger.limited.available_permits(), 2);
        proxy.accepting.abort();
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn slow_searches_leave_connections_for_writes() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test.logger().await;
        read(&logger, "alice", "1").await;
        // Every search now sleeps until its statement timeout; inserts do not.
        test.exec(&format!(
            "ALTER TABLE {0}.access_log RENAME TO entries; \
             CREATE VIEW {0}.access_log AS \
                 SELECT * FROM {0}.entries WHERE pg_sleep(30) IS NOT NULL",
            test.schema
        ))
        .await;
        // A first group that could take every connection, and a second one that
        // waits in line before the writes when the first group ends. Tasks start in
        // the order they are spawned, and the semaphore serves them in that order.
        let searches: Vec<_> = (0..MAX_CONNECTIONS + 12)
            .map(|_| {
                let logger = logger.clone();
                tokio::spawn(async move { logger.search(&AccessLogQuery::default()).await })
            })
            .collect();
        // Write only once searches hold every connection they may take, and the others wait.
        let sleeping = "SELECT count(*) FROM pg_stat_activity \
                        WHERE wait_event = 'PgSleep' AND query ILIKE '%access_log%'";
        let limit = i64::from((MAX_CONNECTIONS / 2).max(1));
        tokio::time::timeout(NEVER, async {
            loop {
                let count: i64 = sqlx::query_scalar(sleeping)
                    .fetch_one(&test.admin)
                    .await
                    .unwrap();
                if count == limit && logger.limited.available_permits() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the searches never took their connections");
        for _ in 0..5 {
            let (one, two) = tokio::join!(try_read(&logger), try_read(&logger));
            one.unwrap();
            two.unwrap();
        }
        for search in searches {
            assert!(matches!(
                search.await.unwrap(),
                Err(AccessLogError::Database { action: SEARCH, .. })
            ));
        }
        test.finish().await;
    }

    /// The columns are right and the insert works, but `id` stays empty.
    #[tokio::test]
    #[serial_test::serial]
    async fn initialization_fails_when_entries_cannot_be_read_back() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test.logger().await;
        test.exec(&format!(
            "ALTER TABLE {0}.access_log DROP CONSTRAINT access_log_pkey; \
             ALTER TABLE {0}.access_log ALTER COLUMN id DROP DEFAULT, \
                                        ALTER COLUMN id DROP NOT NULL",
            test.schema
        ))
        .await;
        assert!(matches!(
            logger.initialize_schema().await,
            Err(AccessLogError::Database {
                action: PREPARE,
                reason: AccessLogFailure::Unreadable
            })
        ));
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn a_nul_character_is_a_validation_error() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test.logger().await;
        for (actor, kind, record, field) in [
            ("a\0", "Patient", "1", "name"),
            ("alice", "Pat\0ient", "1", "name"),
            ("alice", "Patient", "\u{0}1", "name"),
            ("alice", "Patient", "1", "na\0me"),
        ] {
            let resource =
                AccessedResource::new(kind, record, Sensitivity::Phi).with_fields([field]);
            assert!(matches!(
                logger
                    .log_access(
                        Identity::new(actor),
                        resource,
                        PurposeOfUse::Treatment,
                        None
                    )
                    .await,
                Err(AccessLogError::Validation(_))
            ));
        }
        let by_actor = AccessLogQuery {
            actor_id: Some("a\0".into()),
            ..AccessLogQuery::default()
        };
        for query in [patient("1\0"), by_actor] {
            assert!(matches!(
                logger.search(&query).await,
                Err(AccessLogError::Validation(_))
            ));
        }
        test.finish().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn purge_before_removes_only_older() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = seeded(&test).await;
        assert_eq!(logger.purge_before(30).await.unwrap(), 2);
        let page = logger.search(&AccessLogQuery::default()).await.unwrap();
        assert_eq!(summary(&page), ["alice/1@40", "alice/2@30"]);

        // More than one batch.
        test.exec(&format!(
            "INSERT INTO {}.access_log (access_id, timestamp_utc_us, actor_id, resource_kind, \
                 resource_identifier, entry_json) \
             SELECT 'bulk-' || n, 1, 'a', 'b', 'c', '{{}}' FROM generate_series(1, 2500) n",
            test.schema
        ))
        .await;
        assert_eq!(logger.purge_before(30).await.unwrap(), 2500);
        assert_eq!(logger.purge_before(30).await.unwrap(), 0);
        test.finish().await;
    }

    #[test]
    fn search_sql_numbers_its_parameters_in_bind_order() {
        let sql = search_sql(&AccessLogQuery {
            actor_id: Some("alice".into()),
            from_us: Some(1),
            to_us: Some(2),
            after: Some(AccessLogCursor::new(1, 1)),
            ..patient("1")
        });
        let positions: Vec<_> = (1..=8)
            .map(|n| sql.find(&format!("${n}")).unwrap())
            .collect();
        assert!(positions.is_sorted(), "{sql}");
    }
}
