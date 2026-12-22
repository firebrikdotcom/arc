//! The advisory lock under which Arc's PostgreSQL schema setup runs, shared with
//! `arc_es_postgres::PostgresEventStore::initialize_schema`.
//!
//! The store's setup builds `idx_events_type_id` with `CREATE INDEX CONCURRENTLY` (and drops an
//! INVALID one with `DROP INDEX CONCURRENTLY`), which waits for every transaction with an older
//! snapshot. This crate's migration, run at the same time, would block in its transaction on a
//! lock the build holds while the build waits for that transaction: PostgreSQL aborts one side
//! as a deadlock. On a new database, the two would also race to create the same tables. Both
//! take this lock first, so they take turns.
//!
//! The wait follows `arc_es_postgres`'s `SchemaLockPolicy` (a dev-dependency only, so the few
//! lines are repeated here; the tests check both behave alike): no limit by default, a warning
//! every 30 s naming the session that holds the lock, and an optional limit,
//! [`SCHEMA_LOCK_TIMEOUT_ENV`], past which the wait fails naming the holder.

use std::time::Duration;

/// The session advisory lock key; the same value as `arc_es_postgres`'s
/// `EVENTS_SCHEMA_LOCK`, which the `postgres` tests check by holding it and watching
/// `initialize_schema` wait.
#[cfg(feature = "postgres")]
#[doc(hidden)]
pub const SCHEMA_LOCK: i64 = 0x4172_6349_6478_0001;

/// Environment variable with the longest wait for the schema lock, in whole seconds; the one
/// `arc_es_postgres` reads. Unset, empty or `0` means no limit.
pub const SCHEMA_LOCK_TIMEOUT_ENV: &str = "ARC_SCHEMA_LOCK_TIMEOUT_SECS";

/// [`SCHEMA_LOCK_TIMEOUT_ENV`]'s value as a limit: `None`, empty (or blank) or `0` is no limit,
/// a whole number is seconds.
///
/// # Errors
///
/// A value that is not a whole number of seconds, in a message naming the variable.
#[doc(hidden)]
pub fn parse_schema_lock_timeout(value: Option<&str>) -> Result<Option<Duration>, String> {
    match value.map(str::trim) {
        None | Some("") => Ok(None),
        Some(text) => {
            let secs = text.parse::<u64>().map_err(|_| {
                format!(
                    "{SCHEMA_LOCK_TIMEOUT_ENV} must be a whole number of seconds \
                     (unset, empty or 0 for no limit), not `{text}`"
                )
            })?;
            Ok(Some(Duration::from_secs(secs)).filter(|limit| !limit.is_zero()))
        }
    }
}

#[cfg(feature = "postgres")]
pub(crate) use postgres::{try_with_lock, with_lock};

#[cfg(feature = "postgres")]
mod postgres {
    use std::fmt::Write as _;
    use std::time::{Duration, Instant};

    use laravel::db::AnyConnection;
    use laravel::db::sqlx::{self, Connection as _, PgConnection, Postgres, Row as _};

    use super::{SCHEMA_LOCK, SCHEMA_LOCK_TIMEOUT_ENV};

    /// How often a waiting setup tries the lock again.
    const POLL_INTERVAL: Duration = Duration::from_millis(100);

    /// How often a waiting setup logs a warning that names the holder.
    const WARN_INTERVAL: Duration = Duration::from_secs(30);

    /// The longest query text a warning or error quotes, in characters.
    const QUERY_PREVIEW_CHARS: usize = 200;

    /// A session connection of `connection`'s database that never returns to the pool, so
    /// whatever happens to its holder (an error, or a cancelled future that drops it), the
    /// lock is released with its session.
    async fn session(connection: &AnyConnection) -> laravel::Result<PgConnection> {
        let pooled = connection
            .clone()
            .outside_transaction()
            .typed::<Postgres>()?
            .acquire()
            .await?;
        Ok(pooled.detach())
    }

    async fn try_lock(session: &mut PgConnection) -> laravel::Result<bool> {
        sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
            .bind(SCHEMA_LOCK)
            .fetch_one(&mut *session)
            .await
            .map_err(laravel::Error::from)
    }

    /// Release the lock and close `session`. When the unlock fails, dropping the connection
    /// ends its session, which releases the lock.
    async fn release(mut session: PgConnection) {
        let unlocked = sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(SCHEMA_LOCK)
            .execute(&mut session)
            .await;
        if unlocked.is_ok() {
            let _ = session.close().await;
        }
    }

    /// The granted holder of the schema lock in the current database, as `arc_es_postgres`
    /// looks it up. A bigint key is stored as `classid` (high 32 bits), `objid` (low 32 bits)
    /// and `objsubid = 1`.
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

    /// The session holding the lock, described for a log line or error (pid,
    /// `application_name`, state and for how long, open transaction, wait event, query), or
    /// `None` when nobody holds it. Fields this role may not read are left out.
    async fn lock_holder(session: &mut PgConnection) -> laravel::Result<Option<String>> {
        let row = sqlx::query(LOCK_HOLDER)
            .bind((SCHEMA_LOCK >> 32) & 0xFFFF_FFFF)
            .bind(SCHEMA_LOCK & 0xFFFF_FFFF)
            .bind(QUERY_PREVIEW_CHARS as i32)
            .fetch_optional(&mut *session)
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let text = |column: &str| row.try_get::<Option<String>, _>(column);
        let secs = |column: &str| row.try_get::<Option<f64>, _>(column);
        let mut shown = match row.try_get::<Option<i32>, _>("pid")? {
            Some(pid) => format!("pid {pid}"),
            None => "a prepared transaction".to_owned(),
        };
        if let Some(name) = text("application_name")?.filter(|name| !name.is_empty()) {
            let _ = write!(shown, ", application_name {name:?}");
        }
        if let Some(state) = text("state")? {
            let _ = write!(shown, ", state {state:?}");
            if let Some(secs) = secs("state_secs")? {
                let _ = write!(shown, " for {secs:.0}s");
            }
        }
        if let Some(secs) = secs("xact_secs")? {
            let _ = write!(shown, ", transaction open {secs:.0}s");
        }
        if let Some(wait) = text("wait_event")? {
            let _ = write!(shown, ", waiting on {wait}");
        }
        if let Some(query) = text("query")? {
            let _ = write!(shown, ", query {:?}", one_line(&query));
        }
        Ok(Some(shown))
    }

    /// `query` on one line, with runs of whitespace collapsed, at most
    /// [`QUERY_PREVIEW_CHARS`].
    fn one_line(query: &str) -> String {
        let collapsed = query.split_whitespace().collect::<Vec<_>>().join(" ");
        if collapsed.chars().count() > QUERY_PREVIEW_CHARS {
            let cut: String = collapsed.chars().take(QUERY_PREVIEW_CHARS).collect();
            format!("{cut}...")
        } else {
            collapsed
        }
    }

    /// Run `work` holding the lock, on a session connection of its own beside
    /// `connection`'s pool, waiting for it as long as another process holds it, up to
    /// `timeout` (`None`: no limit).
    ///
    /// The wait polls `pg_try_advisory_lock` from here, outside any transaction: a session
    /// blocked in `pg_advisory_lock`, or one waiting inside a transaction, keeps a snapshot or
    /// transaction open that the holder's `CREATE INDEX CONCURRENTLY` would wait for. A holder
    /// that died released the lock with its session. Every 30 s it logs a warning naming the
    /// holder.
    ///
    /// # Errors
    ///
    /// A database error, `work`'s error, or a wait past `timeout` (naming the holder).
    pub(crate) async fn with_lock<T>(
        connection: &AnyConnection,
        timeout: Option<Duration>,
        work: impl AsyncFnOnce() -> laravel::Result<T>,
    ) -> laravel::Result<T> {
        let mut session = session(connection).await?;
        acquire(&mut session, timeout, POLL_INTERVAL, WARN_INTERVAL).await?;
        let result = work().await;
        release(session).await;
        result
    }

    async fn acquire(
        session: &mut PgConnection,
        timeout: Option<Duration>,
        poll_interval: Duration,
        warn_interval: Duration,
    ) -> laravel::Result<()> {
        let started = Instant::now();
        let mut next_warning = warn_interval;
        loop {
            if try_lock(session).await? {
                return Ok(());
            }
            let waited = started.elapsed();
            if let Some(limit) = timeout
                && waited >= limit
            {
                let holder = match lock_holder(session).await {
                    // The holder let go after the last attempt: one more try.
                    Ok(None) if try_lock(session).await? => return Ok(()),
                    Ok(None) => "an unknown session (it changed during the lookup)".to_owned(),
                    Ok(Some(holder)) => holder,
                    Err(error) => format!("an unknown session (holder lookup failed: {error})"),
                };
                return Err(laravel::Error::msg(format!(
                    "gave up after {waited_secs}s waiting for Arc's event store schema lock \
                     ({SCHEMA_LOCK_TIMEOUT_ENV}={limit_secs}), held by {holder}; another \
                     process is setting up the schema or building idx_events_type_id. Let it \
                     finish, end that session, or raise {SCHEMA_LOCK_TIMEOUT_ENV} (0 or unset \
                     waits with no limit)",
                    waited_secs = waited.as_secs(),
                    limit_secs = limit.as_secs(),
                )));
            }
            if waited >= next_warning {
                while next_warning <= waited {
                    next_warning += warn_interval;
                }
                let holder = match lock_holder(session).await {
                    Ok(Some(holder)) => holder,
                    Ok(None) => "no session (the holder released the lock or ended since the \
                                 last attempt)"
                        .to_owned(),
                    Err(error) => format!("an unknown session (holder lookup failed: {error})"),
                };
                tracing::warn!(
                    waited_secs = waited.as_secs(),
                    holder = %holder,
                    "still waiting for another process to finish setting up Arc's event store \
                     schema; the schema lock is held by {holder}"
                );
            }
            tokio::time::sleep(poll_interval).await;
        }
    }

    /// Run `work` holding the lock if no other process holds it; `None` when one does (it is
    /// setting up the schema right now).
    pub(crate) async fn try_with_lock<T>(
        connection: &AnyConnection,
        work: impl AsyncFnOnce() -> laravel::Result<T>,
    ) -> laravel::Result<Option<T>> {
        let mut session = session(connection).await?;
        if !try_lock(&mut session).await? {
            let _ = session.close().await;
            return Ok(None);
        }
        let result = work().await;
        release(session).await;
        result.map(Some)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn long_queries_are_shown_on_one_truncated_line() {
            let query = format!("SELECT\n   1,\t{}", "x".repeat(500));
            let shown = one_line(&query);
            assert!(shown.starts_with("SELECT 1, x"));
            assert!(shown.ends_with("..."));
            assert_eq!(shown.chars().count(), QUERY_PREVIEW_CHARS + 3);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unset_empty_and_zero_mean_no_limit() {
        for value in [None, Some(""), Some("  "), Some("0"), Some(" 0 ")] {
            assert_eq!(parse_schema_lock_timeout(value), Ok(None), "{value:?}");
        }
    }

    #[test]
    fn a_positive_whole_number_is_the_limit_in_seconds() {
        assert_eq!(
            parse_schema_lock_timeout(Some(" 45 ")),
            Ok(Some(Duration::from_secs(45)))
        );
    }

    #[test]
    fn an_invalid_value_fails_naming_the_variable() {
        for value in ["-1", "1.5", "ten", "30s", "99999999999999999999"] {
            let error = parse_schema_lock_timeout(Some(value)).unwrap_err();
            assert!(error.contains(SCHEMA_LOCK_TIMEOUT_ENV), "{error}");
            assert!(error.contains(value), "{error}");
        }
    }
}
