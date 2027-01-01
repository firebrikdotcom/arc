//! Waiting for the session advisory lock that serializes schema setup across processes.
//!
//! [`PostgresEventStore::initialize_schema`](crate::PostgresEventStore::initialize_schema)
//! polls the lock with `pg_try_advisory_lock`. By default it waits with no limit (a concurrent
//! index build on a large table can take minutes) and logs a warning every
//! [`DEFAULT_SCHEMA_LOCK_WARN_INTERVAL`] naming the session that holds the lock. An optional
//! limit, [`SCHEMA_LOCK_TIMEOUT_ENV`] or [`SchemaLockPolicy::with_timeout`], turns a wait
//! past it into an error that names the holder.

use crate::sqlx;
use arc_core::event_store::{EventStoreError, EventStoreResult};
use sqlx::Row as _;
use std::fmt;
use std::time::{Duration, Instant};

/// Environment variable with the longest wait for the schema lock, in whole seconds. Unset,
/// empty or `0` means no limit.
pub const SCHEMA_LOCK_TIMEOUT_ENV: &str = "ARC_SCHEMA_LOCK_TIMEOUT_SECS";

/// How often a waiting setup tries the schema lock again.
pub const DEFAULT_SCHEMA_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// How often a waiting setup logs a warning that names the holder.
pub const DEFAULT_SCHEMA_LOCK_WARN_INTERVAL: Duration = Duration::from_secs(30);

/// The longest query text a warning or error quotes, in characters.
const QUERY_PREVIEW_CHARS: usize = 200;

/// How schema setup waits for the schema lock held by another process.
///
/// The default waits with no limit, polls every [`DEFAULT_SCHEMA_LOCK_POLL_INTERVAL`] and
/// warns every [`DEFAULT_SCHEMA_LOCK_WARN_INTERVAL`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SchemaLockPolicy {
    timeout: Option<Duration>,
    poll_interval: Duration,
    warn_interval: Duration,
}

impl Default for SchemaLockPolicy {
    fn default() -> Self {
        Self {
            timeout: None,
            poll_interval: DEFAULT_SCHEMA_LOCK_POLL_INTERVAL,
            warn_interval: DEFAULT_SCHEMA_LOCK_WARN_INTERVAL,
        }
    }
}

impl SchemaLockPolicy {
    /// The default policy with the limit from [`SCHEMA_LOCK_TIMEOUT_ENV`]
    /// (`ARC_SCHEMA_LOCK_TIMEOUT_SECS`).
    ///
    /// # Errors
    ///
    /// A value that is not a whole number of seconds, or is not valid Unicode.
    pub fn from_env() -> EventStoreResult<Self> {
        match std::env::var(SCHEMA_LOCK_TIMEOUT_ENV) {
            Ok(value) => Self::from_env_value(Some(&value)),
            Err(std::env::VarError::NotPresent) => Self::from_env_value(None),
            Err(error) => Err(EventStoreError::other(format!(
                "{SCHEMA_LOCK_TIMEOUT_ENV}: {error}"
            ))),
        }
    }

    /// [`Self::from_env`] for the variable's value: `None`, empty or `0` means no limit.
    ///
    /// # Errors
    ///
    /// A value that is not a whole number of seconds.
    pub fn from_env_value(value: Option<&str>) -> EventStoreResult<Self> {
        let timeout = match value.map(str::trim) {
            None | Some("") => None,
            Some(text) => {
                let secs = text.parse::<u64>().map_err(|_| {
                    EventStoreError::other(format!(
                        "{SCHEMA_LOCK_TIMEOUT_ENV} must be a whole number of seconds \
                         (unset, empty or 0 for no limit), not `{text}`"
                    ))
                })?;
                Some(Duration::from_secs(secs))
            }
        };
        Ok(Self::default().with_timeout(timeout))
    }

    /// The longest wait for the lock; `None` or zero waits with no limit.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout.filter(|limit| !limit.is_zero());
        self
    }

    /// How often to try the lock again (at least 1 ms).
    #[must_use]
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval.max(Duration::from_millis(1));
        self
    }

    /// How often to warn while waiting (at least 1 ms).
    #[must_use]
    pub fn with_warn_interval(mut self, interval: Duration) -> Self {
        self.warn_interval = interval.max(Duration::from_millis(1));
        self
    }

    /// The longest wait for the lock, or `None` for no limit.
    #[must_use]
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }
}

/// The session holding the schema lock or a lock on `events`, from `pg_locks` and `pg_stat_activity`. Fields this
/// role may not read (another user's session without `pg_read_all_stats`) are `None`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LockHolder {
    pub(crate) pid: Option<i32>,
    application_name: Option<String>,
    state: Option<String>,
    state_secs: Option<f64>,
    xact_secs: Option<f64>,
    wait_event: Option<String>,
    query: Option<String>,
}

impl fmt::Display for LockHolder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.pid {
            Some(pid) => write!(f, "pid {pid}")?,
            None => f.write_str("a prepared transaction")?,
        }
        if let Some(name) = self.application_name.as_deref().filter(|n| !n.is_empty()) {
            write!(f, ", application_name {name:?}")?;
        }
        if let Some(state) = &self.state {
            write!(f, ", state {state:?}")?;
            if let Some(secs) = self.state_secs {
                write!(f, " for {secs:.0}s")?;
            }
        }
        if let Some(secs) = self.xact_secs {
            write!(f, ", transaction open {secs:.0}s")?;
        }
        if let Some(wait) = &self.wait_event {
            write!(f, ", waiting on {wait}")?;
        }
        if let Some(query) = &self.query {
            write!(f, ", query {query:?}")?;
        }
        Ok(())
    }
}

/// Granted holder of the advisory lock `key` in the current database. A bigint key is stored
/// as `classid` (high 32 bits), `objid` (low 32 bits) and `objsubid = 1`.
const LOCK_HOLDER: &str = "SELECT l.pid, a.application_name, a.state, \
       EXTRACT(EPOCH FROM now() - a.state_change)::float8 AS state_secs, \
       EXTRACT(EPOCH FROM now() - a.xact_start)::float8 AS xact_secs, \
       CASE WHEN a.wait_event IS NULL THEN NULL \
            ELSE a.wait_event_type || '/' || a.wait_event END AS wait_event, \
       left(a.query, $3) AS query \
     FROM pg_locks l \
     LEFT JOIN pg_stat_activity a ON a.pid = l.pid \
     WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1 \
       AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
       AND l.classid::bigint = $1 AND l.objid::bigint = $2 \
     LIMIT 1";

/// The session holding the advisory lock `key`, or `None` when nobody holds it (the holder
/// released it or ended since the last attempt).
pub(crate) async fn lock_holder(
    conn: &mut sqlx::PgConnection,
    key: i64,
) -> EventStoreResult<Option<LockHolder>> {
    let classid = (key >> 32) & 0xFFFF_FFFF;
    let objid = key & 0xFFFF_FFFF;
    let row = sqlx::query(LOCK_HOLDER)
        .bind(classid)
        .bind(objid)
        .bind(QUERY_PREVIEW_CHARS as i32)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|error| EventStoreError::database(error.to_string()))?;
    row.map(|row| holder(&row)).transpose()
}

/// The oldest transaction with a lock on `events` that conflicts with ACCESS EXCLUSIVE ($1 true)
/// or SHARE ROW EXCLUSIVE.
const EVENTS_LOCK_HOLDER: &str = "SELECT l.pid, a.application_name, a.state, \
       EXTRACT(EPOCH FROM now() - a.state_change)::float8 AS state_secs, \
       EXTRACT(EPOCH FROM now() - a.xact_start)::float8 AS xact_secs, \
       CASE WHEN a.wait_event IS NULL THEN NULL \
            ELSE a.wait_event_type || '/' || a.wait_event END AS wait_event, \
       left(a.query, $2) AS query \
     FROM pg_locks l \
     LEFT JOIN pg_stat_activity a ON a.pid = l.pid \
     WHERE l.locktype = 'relation' AND l.granted AND l.relation = 'events'::regclass \
       AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
       AND l.pid IS DISTINCT FROM pg_backend_pid() \
       AND ($1 OR l.mode NOT IN ('AccessShareLock', 'RowShareLock')) \
     ORDER BY a.xact_start NULLS LAST \
     LIMIT 1";

/// A description of the session whose lock on `events` is in the way of a change to its trigger,
/// for a log line or error.
pub(crate) async fn describe_events_lock(
    conn: &mut sqlx::PgConnection,
    needs_exclusive: bool,
) -> String {
    let row = sqlx::query(EVENTS_LOCK_HOLDER)
        .bind(needs_exclusive)
        .bind(QUERY_PREVIEW_CHARS as i32)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|error| EventStoreError::database(error.to_string()));
    match row.and_then(|row| row.map(|row| holder(&row)).transpose()) {
        Ok(Some(holder)) => holder.to_string(),
        Ok(None) => "a session that has just finished".to_string(),
        Err(error) => format!("an unknown session (holder lookup failed: {error})"),
    }
}

fn holder(row: &sqlx::postgres::PgRow) -> EventStoreResult<LockHolder> {
    let get_text = |column: &str| -> EventStoreResult<Option<String>> {
        row.try_get::<Option<String>, _>(column)
            .map_err(|error| EventStoreError::database(error.to_string()))
    };
    let get_secs = |column: &str| -> EventStoreResult<Option<f64>> {
        row.try_get::<Option<f64>, _>(column)
            .map_err(|error| EventStoreError::database(error.to_string()))
    };
    Ok(LockHolder {
        pid: row
            .try_get::<Option<i32>, _>("pid")
            .map_err(|error| EventStoreError::database(error.to_string()))?,
        application_name: get_text("application_name")?,
        state: get_text("state")?,
        state_secs: get_secs("state_secs")?,
        xact_secs: get_secs("xact_secs")?,
        wait_event: get_text("wait_event")?,
        query: get_text("query")?.map(|query| one_line(&query)),
    })
}

/// `query` on one line, with runs of whitespace collapsed, at most [`QUERY_PREVIEW_CHARS`].
fn one_line(query: &str) -> String {
    let collapsed = query.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() > QUERY_PREVIEW_CHARS {
        let cut: String = collapsed.chars().take(QUERY_PREVIEW_CHARS).collect();
        format!("{cut}...")
    } else {
        collapsed
    }
}

/// A description of the holder for a log line or error; a failed lookup does not stop the
/// wait.
async fn describe_holder(conn: &mut sqlx::PgConnection, key: i64) -> String {
    match lock_holder(conn, key).await {
        Ok(Some(holder)) => holder.to_string(),
        Ok(None) => {
            "no session (the holder released the lock or ended since the last attempt)".to_string()
        }
        Err(error) => format!("an unknown session (holder lookup failed: {error})"),
    }
}

async fn try_lock(conn: &mut sqlx::PgConnection, key: i64) -> EventStoreResult<bool> {
    sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
        .bind(key)
        .fetch_one(&mut *conn)
        .await
        .map_err(|error| EventStoreError::database(error.to_string()))
}

/// Take the session advisory lock `key` on `conn` under `policy`.
///
/// Polls with the non-blocking form: a session blocked in `pg_advisory_lock` keeps a snapshot
/// open, and `CREATE INDEX CONCURRENTLY` in the holder waits for it (deadlock). A holder that
/// died released the lock with its session.
///
/// # Errors
///
/// A database error, or a wait past the policy's limit (naming the holder).
pub(crate) async fn acquire(
    conn: &mut sqlx::PgConnection,
    key: i64,
    policy: SchemaLockPolicy,
) -> EventStoreResult<()> {
    let started = Instant::now();
    let mut next_warning = policy.warn_interval;
    loop {
        if try_lock(conn, key).await? {
            return Ok(());
        }
        let waited = started.elapsed();
        if let Some(limit) = policy.timeout {
            if waited >= limit {
                let holder = match lock_holder(conn, key).await {
                    // The holder let go after the last attempt: one more try.
                    Ok(None) if try_lock(conn, key).await? => return Ok(()),
                    Ok(None) => "an unknown session (it changed during the lookup)".to_string(),
                    Ok(Some(holder)) => holder.to_string(),
                    Err(error) => format!("an unknown session (holder lookup failed: {error})"),
                };
                return Err(EventStoreError::database(format!(
                    "gave up after {waited_secs}s waiting for the event store schema lock \
                     ({SCHEMA_LOCK_TIMEOUT_ENV}={limit_secs}), held by {holder}; another \
                     process is setting up the schema or building idx_events_type_id. Let it \
                     finish, end that session, or raise {SCHEMA_LOCK_TIMEOUT_ENV} (0 or unset \
                     waits with no limit)",
                    waited_secs = waited.as_secs(),
                    limit_secs = limit.as_secs(),
                )));
            }
        }
        if waited >= next_warning {
            while next_warning <= waited {
                next_warning += policy.warn_interval;
            }
            let holder = describe_holder(conn, key).await;
            tracing::warn!(
                waited_secs = waited.as_secs(),
                holder = %holder,
                "still waiting for another process to finish setting up the event store schema; \
                 the schema lock is held by {holder}"
            );
        }
        tokio::time::sleep(policy.poll_interval).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlx::postgres::{PgPool, PgPoolOptions};
    use crate::{PostgresEventStore, EVENTS_SCHEMA_LOCK};
    use std::sync::{Arc, Mutex};

    #[test]
    fn unset_empty_and_zero_mean_no_limit() {
        for value in [None, Some(""), Some("  "), Some("0"), Some(" 0 ")] {
            let policy = SchemaLockPolicy::from_env_value(value).unwrap();
            assert_eq!(policy.timeout(), None, "{value:?}");
            assert_eq!(policy, SchemaLockPolicy::default());
        }
    }

    #[test]
    fn a_positive_whole_number_is_the_limit_in_seconds() {
        let policy = SchemaLockPolicy::from_env_value(Some(" 45 ")).unwrap();
        assert_eq!(policy.timeout(), Some(Duration::from_secs(45)));
    }

    #[test]
    fn an_invalid_value_fails_naming_the_variable() {
        for value in ["-1", "1.5", "ten", "30s", "99999999999999999999"] {
            let error = SchemaLockPolicy::from_env_value(Some(value))
                .unwrap_err()
                .to_string();
            assert!(error.contains(SCHEMA_LOCK_TIMEOUT_ENV), "{error}");
            assert!(error.contains(value), "{error}");
        }
    }

    #[test]
    #[serial_test::serial]
    fn from_env_reads_the_variable() {
        let previous = std::env::var_os(SCHEMA_LOCK_TIMEOUT_ENV);
        std::env::set_var(SCHEMA_LOCK_TIMEOUT_ENV, "7");
        let set = SchemaLockPolicy::from_env();
        std::env::set_var(SCHEMA_LOCK_TIMEOUT_ENV, "soon");
        let invalid = SchemaLockPolicy::from_env();
        std::env::remove_var(SCHEMA_LOCK_TIMEOUT_ENV);
        let unset = SchemaLockPolicy::from_env();
        if let Some(value) = previous {
            std::env::set_var(SCHEMA_LOCK_TIMEOUT_ENV, value);
        }
        assert_eq!(set.unwrap().timeout(), Some(Duration::from_secs(7)));
        assert!(invalid.is_err());
        assert_eq!(unset.unwrap().timeout(), None);
    }

    #[test]
    fn zero_or_tiny_intervals_are_clamped() {
        let policy = SchemaLockPolicy::default()
            .with_timeout(Some(Duration::ZERO))
            .with_poll_interval(Duration::ZERO)
            .with_warn_interval(Duration::ZERO);
        assert_eq!(policy.timeout(), None);
        assert_eq!(policy.poll_interval, Duration::from_millis(1));
        assert_eq!(policy.warn_interval, Duration::from_millis(1));
    }

    #[test]
    fn long_queries_are_shown_on_one_truncated_line() {
        let query = format!("SELECT\n   1,\t{}", "x".repeat(500));
        let shown = one_line(&query);
        assert!(shown.starts_with("SELECT 1, x"));
        assert!(shown.ends_with("..."));
        assert_eq!(shown.chars().count(), QUERY_PREVIEW_CHARS + 3);
    }

    /// Warnings logged by this crate, as `field=value` text.
    #[derive(Clone, Default)]
    struct Warnings(Arc<Mutex<Vec<String>>>);

    struct Fields<'a>(&'a mut String);

    impl tracing::field::Visit for Fields<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
            use std::fmt::Write as _;
            let _ = write!(self.0, "{}={:?} ", field.name(), value);
        }
    }

    impl tracing::Subscriber for Warnings {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let metadata = event.metadata();
            if *metadata.level() == tracing::Level::WARN
                && metadata.target().starts_with("arc_es_postgres")
            {
                let mut text = String::new();
                event.record(&mut Fields(&mut text));
                self.0.lock().unwrap().push(text);
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    async fn live_pool() -> Option<PgPool> {
        let url = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
        Some(
            PgPoolOptions::new()
                .max_connections(1)
                .connect(&url)
                .await
                .unwrap(),
        )
    }

    /// A session of its own that holds the schema lock; returns it and its pid.
    async fn hold_schema_lock(
        pool: &PgPool,
    ) -> (sqlx_core::pool::PoolConnection<sqlx::Postgres>, i32) {
        let mut holder = pool.acquire().await.unwrap();
        sqlx::query("SET application_name = 'arc-test-schema-lock-holder'")
            .execute(&mut *holder)
            .await
            .unwrap();
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(EVENTS_SCHEMA_LOCK)
            .fetch_one(&mut *holder)
            .await
            .unwrap();
        assert!(locked, "another session already holds the schema lock");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *holder)
            .await
            .unwrap();
        (holder, pid)
    }

    async fn release(mut holder: sqlx_core::pool::PoolConnection<sqlx::Postgres>) {
        let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(EVENTS_SCHEMA_LOCK)
            .fetch_one(&mut *holder)
            .await
            .unwrap();
        assert!(unlocked);
    }

    async fn live_store() -> Option<PostgresEventStore> {
        let url = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
        Some(PostgresEventStore::new(&url).await.unwrap())
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_lock_holder_names_the_session_and_none_once_released() {
        let (Some(pool), Some(store)) = (live_pool().await, live_store().await) else {
            return;
        };
        let (holder, pid) = hold_schema_lock(&pool).await;
        let mut conn = store.pool().acquire().await.unwrap();
        let found = lock_holder(&mut conn, EVENTS_SCHEMA_LOCK)
            .await
            .unwrap()
            .expect("the holder is found");
        assert_eq!(found.pid, Some(pid));
        let shown = found.to_string();
        assert!(shown.contains("arc-test-schema-lock-holder"), "{shown}");
        assert!(shown.contains("state"), "{shown}");
        release(holder).await;
        assert_eq!(
            lock_holder(&mut conn, EVENTS_SCHEMA_LOCK).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_a_wait_past_the_limit_fails_naming_the_holder() {
        let (Some(pool), Some(store)) = (live_pool().await, live_store().await) else {
            return;
        };
        let (holder, pid) = hold_schema_lock(&pool).await;
        let store = store.with_schema_lock_policy(
            SchemaLockPolicy::default()
                .with_timeout(Some(Duration::from_millis(300)))
                .with_poll_interval(Duration::from_millis(20)),
        );
        let started = Instant::now();
        let error = store.initialize_schema().await.unwrap_err().to_string();
        assert!(started.elapsed() < Duration::from_secs(10));
        release(holder).await;
        assert!(error.contains(&format!("pid {pid}")), "{error}");
        assert!(error.contains(SCHEMA_LOCK_TIMEOUT_ENV), "{error}");
        // The failed setup released nothing it did not hold, and the next one succeeds.
        store.initialize_schema().await.unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_with_no_limit_it_warns_repeatedly_and_succeeds_after_release() {
        let (Some(pool), Some(store)) = (live_pool().await, live_store().await) else {
            return;
        };
        let warnings = Warnings::default();
        let _guard = tracing::subscriber::set_default(warnings.clone());
        let (holder, pid) = hold_schema_lock(&pool).await;
        let store = store.with_schema_lock_policy(
            SchemaLockPolicy::default()
                .with_poll_interval(Duration::from_millis(20))
                .with_warn_interval(Duration::from_millis(100)),
        );
        let (initialized, ()) = tokio::join!(store.initialize_schema(), async {
            tokio::time::sleep(Duration::from_millis(550)).await;
            release(holder).await;
        });
        initialized.expect("setup succeeds once the holder releases the lock");
        let logged = warnings.0.lock().unwrap().clone();
        let naming: Vec<_> = logged
            .iter()
            .filter(|line| line.contains(&format!("pid {pid}")))
            .collect();
        assert!(naming.len() >= 2, "repeated warnings: {logged:?}");
        assert!(
            naming.iter().all(|line| line.contains("waited_secs=")),
            "{logged:?}"
        );
    }
}
