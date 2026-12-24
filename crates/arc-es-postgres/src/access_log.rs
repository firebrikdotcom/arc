//! PostgreSQL-backed [`AccessLogger`]: read-access entries of every server in
//! one table, searchable by record, person and time.

use crate::sqlx;
use arc_core::access_log::{
    AccessLogCursor, AccessLogEntry, AccessLogError, AccessLogPage, AccessLogPrivacy,
    AccessLogQuery, AccessLogger, AccessedResource, Identity, PurposeOfUse, Sensitivity,
};
use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, PgExecutor, Row as _};
use std::future::Future;
use std::time::Duration;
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

/// An error without SQL, values or the database URL: a fixed text and, when
/// the server reported one, its SQLSTATE.
fn failed(action: &str, error: &sqlx::Error) -> AccessLogError {
    let code = error.as_database_error().and_then(|e| e.code());
    AccessLogError::Sink(match code {
        Some(code) => format!("postgres access log: {action} (SQLSTATE {code})"),
        None => format!("postgres access log: {action}"),
    })
}

/// Access logger that stores entries in the `access_log` table of a
/// PostgreSQL database. `Ok(())` from
/// [`log_access`](AccessLogger::log_access) means the insert is committed.
///
/// There are no retries and no in-memory fallback. A call that is cancelled or
/// times out can still have committed its entry.
#[derive(Clone)]
pub struct PostgresAccessLogger {
    pool: PgPool,
    privacy: AccessLogPrivacy,
    /// Longest wait for one operation, connection included.
    deadline: Option<Duration>,
}

impl PostgresAccessLogger {
    /// Connect to `url` with a pool of at most four connections. Waiting for a
    /// connection and running a statement may each take `busy_timeout`. Call
    /// [`Self::initialize_schema`] before first use.
    ///
    /// # Errors
    ///
    /// [`AccessLogError::Validation`] for a timeout outside 1..=30000 ms,
    /// [`AccessLogError::Sink`] when the database cannot be reached.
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
        let pool = PgPoolOptions::new()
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
            .connect(url)
            .await
            .map_err(|e| failed("could not connect", &e))?;
        Ok(Self {
            pool,
            privacy,
            deadline: Some(busy_timeout * 2),
        })
    }

    /// Build a logger from an existing pool, whose own timeouts apply.
    pub fn with_pool(pool: PgPool, privacy: AccessLogPrivacy) -> Self {
        Self {
            pool,
            privacy,
            deadline: None,
        }
    }

    /// Create the `access_log` table and its indexes if absent, then prove
    /// that this role can write and read entries (with an insert that is
    /// rolled back). Idempotent and safe to run from several servers at once.
    ///
    /// # Errors
    ///
    /// [`AccessLogError::Sink`] when the table cannot be created or used, for
    /// example without rights or because another `access_log` table exists.
    pub async fn initialize_schema(&self) -> Result<(), AccessLogError> {
        let failed = |e: sqlx::Error| failed("could not prepare the access_log table", &e);
        let mut tx = self.pool.begin().await.map_err(failed)?;
        // Several servers can start together and wait for each other here.
        sqlx::query("SET LOCAL statement_timeout = '30s'")
            .execute(&mut *tx)
            .await
            .map_err(failed)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(SCHEMA_LOCK)
            .execute(&mut *tx)
            .await
            .map_err(failed)?;
        let exists: bool = sqlx::query_scalar(SCHEMA_EXISTS)
            .fetch_one(&mut *tx)
            .await
            .map_err(failed)?;
        if !exists {
            sqlx::raw_sql(ACCESS_LOG_SCHEMA)
                .execute(&mut *tx)
                .await
                .map_err(failed)?;
        }
        tx.commit().await.map_err(failed)?;

        let (entry, json) = AccessLogPrivacy::default().prepare(
            Identity::new("system"),
            AccessedResource::new("access_log", "startup-check", Sensitivity::Internal),
            PurposeOfUse::Operations,
            None,
        )?;
        let mut tx = self.pool.begin().await.map_err(failed)?;
        insert(&mut *tx, &entry, json).await.map_err(failed)?;
        sqlx::query("SELECT id, timestamp_utc_us, entry_json FROM access_log WHERE access_id = $1")
            .bind(entry.access_id.to_string())
            .fetch_one(&mut *tx)
            .await
            .map_err(failed)?;
        tx.rollback().await.map_err(failed)
    }

    /// Delete the entries older than `cutoff_us` (UTC microseconds) and return
    /// how many. Nothing calls this by itself. It deletes in batches, each
    /// committed on its own, so after an error run it again to continue.
    ///
    /// # Errors
    ///
    /// [`AccessLogError::Sink`] when a batch fails.
    pub async fn purge_before(&self, cutoff_us: i64) -> Result<u64, AccessLogError> {
        let mut deleted = 0;
        loop {
            let batch = self
                .bounded("could not delete entries", async {
                    sqlx::query(
                        "DELETE FROM access_log WHERE id IN (\
                             SELECT id FROM access_log WHERE timestamp_utc_us < $1 \
                             ORDER BY timestamp_utc_us, id LIMIT $2)",
                    )
                    .bind(cutoff_us)
                    .bind(PURGE_BATCH)
                    .execute(&self.pool)
                    .await
                })
                .await?
                .rows_affected();
            deleted += batch;
            if batch < PURGE_BATCH as u64 {
                return Ok(deleted);
            }
        }
    }

    /// Run one database operation within the deadline, so a network that stops
    /// answering cannot hold a request for ever.
    async fn bounded<T>(
        &self,
        action: &str,
        operation: impl Future<Output = Result<T, sqlx::Error>>,
    ) -> Result<T, AccessLogError> {
        let result = match self.deadline {
            Some(deadline) => tokio::time::timeout(deadline, operation)
                .await
                .unwrap_or(Err(sqlx::Error::PoolTimedOut)),
            None => operation.await,
        };
        result.map_err(|e| failed(action, &e))
    }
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
        "SELECT id, timestamp_utc_us, entry_json::text AS entry_json FROM access_log {filter}\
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
        if entry.actor.actor_id.len() > MAX_INDEXED_BYTES
            || entry.resource.kind.len() + entry.resource.identifier.len() > MAX_INDEXED_BYTES
        {
            return Err(AccessLogError::Validation(format!(
                "actor id and resource name must each fit in {MAX_INDEXED_BYTES} bytes"
            )));
        }
        self.bounded("could not save the entry", insert(&self.pool, &entry, json))
            .await
    }

    async fn search(&self, query: &AccessLogQuery) -> Result<AccessLogPage, AccessLogError> {
        query.validate()?;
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
            .bounded("could not search entries", statement.fetch_all(&self.pool))
            .await?;
        let unreadable =
            || AccessLogError::Sink("postgres access log: could not read an entry".into());
        let mut entries = Vec::with_capacity(rows.len().min(limit));
        let mut last = None;
        for row in rows.iter().take(limit) {
            let id: i64 = row.try_get("id").map_err(|_| unreadable())?;
            let timestamp: i64 = row.try_get("timestamp_utc_us").map_err(|_| unreadable())?;
            let json: String = row.try_get("entry_json").map_err(|_| unreadable())?;
            entries.push(serde_json::from_str(&json).map_err(|_| unreadable())?);
            last = Some(AccessLogCursor::new(timestamp, id));
        }
        Ok(AccessLogPage {
            entries,
            next: last.filter(|_| rows.len() > limit),
        })
    }
}

/// Run against a live PostgreSQL database when `ARC_POSTGRES_TEST_DATABASE_URL`
/// is set (each test in its own schema); otherwise each test returns early.
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::sync::Barrier;

    const TIMEOUT: Duration = Duration::from_secs(5);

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
        async fn server(
            &self,
            privacy: AccessLogPrivacy,
            timeout: Duration,
        ) -> PostgresAccessLogger {
            let logger = PostgresAccessLogger::open(&self.url, privacy, timeout)
                .await
                .unwrap();
            logger.initialize_schema().await.unwrap();
            logger
        }

        async fn logger(&self) -> PostgresAccessLogger {
            self.server(AccessLogPrivacy::default(), TIMEOUT).await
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
        tokio::time::timeout(Duration::from_secs(5), test.logger())
            .await
            .expect("a second server starts while a write is open");
        writer.rollback().await.unwrap();
        test.finish().await;
    }

    #[tokio::test]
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
            Err(AccessLogError::Sink(_))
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
            Err(AccessLogError::Sink(_))
        ));
        test.finish().await;
    }

    #[tokio::test]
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
            let logger = test.server(privacy, TIMEOUT).await;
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
    async fn a_blocked_write_gives_up_and_recovers() {
        let Some(test) = Isolated::new().await else {
            return;
        };
        let logger = test
            .server(AccessLogPrivacy::default(), Duration::from_millis(300))
            .await;
        let mut lock = test.admin.begin().await.unwrap();
        sqlx::raw_sql(AssertSqlSafe(format!(
            "LOCK TABLE {}.access_log IN ACCESS EXCLUSIVE MODE",
            test.schema
        )))
        .execute(&mut *lock)
        .await
        .unwrap();
        let started = std::time::Instant::now();
        let error = logger
            .log_access(
                Identity::new("alice"),
                AccessedResource::new("Patient", "1", Sensitivity::Phi),
                PurposeOfUse::Treatment,
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, AccessLogError::Sink(_)));
        assert!(started.elapsed() < Duration::from_secs(3));
        lock.rollback().await.unwrap();
        read(&logger, "alice", "1").await;
        test.finish().await;
    }

    #[tokio::test]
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
        let Err(error) = PostgresAccessLogger::open(
            "postgres://arc:PRIVATE-PASSWORD@127.0.0.1:1/arc",
            AccessLogPrivacy::default(),
            Duration::from_millis(100),
        )
        .await
        else {
            panic!("nothing listens on port 1");
        };
        assert_eq!(
            error.to_string(),
            "access log sink failed: postgres access log: could not connect"
        );
        test.finish().await;
    }

    #[tokio::test]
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
