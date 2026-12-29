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

    use laravel::config::database::{ConnectionConfig, Database, Endpoint, Source};
    use laravel::db::{AssertSqlSafe, Connection, DatabaseManager};

    use super::{SCHEMA_LOCK, SCHEMA_LOCK_TIMEOUT_ENV};
    use crate::sql;

    /// How often a waiting setup tries the lock again.
    const POLL_INTERVAL: Duration = Duration::from_millis(100);

    /// How often a waiting setup logs a warning that names the holder.
    const WARN_INTERVAL: Duration = Duration::from_secs(30);

    /// The longest query text a warning or error quotes, in characters.
    const QUERY_PREVIEW_CHARS: usize = 200;

    /// The session the lock is taken on, and the [`sql::PG_IDENTITY`] it must be on.
    struct LockSession {
        connection: Connection,
        expected: String,
    }

    /// A session of the database `connection` writes to, beside `connection`'s pools: an
    /// unregistered connection of its own whose pool holds one physical connection, never
    /// closed for being idle or old, so every query of the lock holder runs in the same
    /// PostgreSQL session until that connection breaks: Laravel then runs the query again on a
    /// new one, possibly on another server, so [`try_lock`] checks the server again. Whatever
    /// happens to its holder (an error, or a cancelled future that drops it), dropping the last
    /// handle closes that session, which releases the lock.
    ///
    /// Since 0.3, Laravel for Rust has no detachable pooled connection, which this used before
    /// (it came with `sqlx`); an unregistered connection is its own way to get a dedicated
    /// session.
    ///
    /// The lock is per database, so the session must be on the one `connection` writes to,
    /// which isn't always the configured one: under `refresh_database`, Laravel moves a test's
    /// connection to a copy of it (a slot, such as `app_1`; the configured database need not
    /// exist), while `configuration()` still returns the configured source. So the session
    /// asks the connection for its database and connects to that one, and fails rather than
    /// lock another.
    ///
    /// A session is accepted only on the same server as `connection`'s writer: the same
    /// [`sql::PG_IDENTITY`] (database, schema, server address and port), and not in recovery.
    /// A name alone isn't enough: the source can be a hot standby of the write endpoint with the
    /// same database name, where `pg_try_advisory_lock` succeeds and excludes nothing.
    async fn session(connection: &Connection) -> laravel::Result<LockSession> {
        let app = connection.clone().outside_transaction();
        let database = current_database(&app).await?;
        let expected = identity(&app).await?;
        let mut config = connection.configuration().clone();
        config.max_connections = 1;
        config.idle_timeout = None;
        config.max_lifetime = None;
        // Reads go to the writer, where the lock is taken and looked up.
        config.read = None;
        config.source = with_database(&config.source, &database)?;
        let candidates = candidates(config);
        let last = candidates.len() - 1;
        let mut found = Vec::with_capacity(2);
        for (index, (endpoint, config)) in candidates.into_iter().enumerate() {
            // Its own manager: the session is unregistered and shares no query listeners or
            // transactions with the application's connections.
            let manager = DatabaseManager::new(&Database::default(), ".");
            let session = manager.connect(config)?.outside_transaction();
            let verdict = match server(&session).await {
                Ok((identity, in_recovery)) => accept(&expected, &identity, in_recovery),
                Err(error) => Err(format!("an error ({error})")),
            };
            match verdict {
                Ok(()) => {
                    return Ok(LockSession {
                        connection: session,
                        expected,
                    });
                }
                Err(reason) => {
                    if index < last {
                        tracing::debug!(
                            connection = connection.name(),
                            endpoint,
                            reason = %reason,
                            "Arc's event store schema lock can't use a session on {endpoint}; \
                             trying the next candidate"
                        );
                    }
                    found.push(format!("{endpoint}: {reason}"));
                }
            }
            session.close().await;
        }
        Err(laravel::Error::msg(format!(
            "couldn't open a session on {} (the one Arc's tables are in, which connection `{}` \
             writes to) for Arc's event store schema lock; its configuration led to {}",
            describe(&expected),
            connection.name(),
            found.join(", then ")
        )))
    }

    /// The configurations to try for the lock's session, in order: one per host of the write
    /// endpoint (a failover list is tried in random order by Laravel, so a single candidate on
    /// the whole endpoint could land on another server than the app's writer), then the source
    /// alone, since a test's slot replaces the source and the write endpoint both, so the slot is
    /// the source with its database renamed.
    fn candidates(config: ConnectionConfig) -> Vec<(String, ConnectionConfig)> {
        let mut candidates = Vec::new();
        if let Some(write) = config.write.clone() {
            let single = write.hosts.len() == 1;
            for (index, host) in write.hosts.into_iter().enumerate() {
                let mut candidate = config.clone();
                candidate.write = Some(Endpoint { hosts: vec![host] });
                let name = if single {
                    "the write endpoint".to_owned()
                } else {
                    format!("write host {}", index + 1)
                };
                candidates.push((name, candidate));
            }
            if candidates.is_empty() {
                candidates.push(("the write endpoint".to_owned(), config.clone()));
            }
        }
        let mut source = config;
        source.write = None;
        candidates.push(("the source".to_owned(), source));
        candidates
    }

    /// Whether a session on the server `found` (in recovery or not) may take the lock for a
    /// writer on `expected`, both [`sql::PG_IDENTITY`] values; the reason when it may not.
    fn accept(expected: &str, found: &str, in_recovery: bool) -> Result<(), String> {
        if found != expected {
            Err(describe(found))
        } else if in_recovery {
            Err(format!("{} in recovery (a standby)", describe(found)))
        } else {
            Ok(())
        }
    }

    /// A [`sql::PG_IDENTITY`] value for a message: database, schema and server, without
    /// credentials (it has none).
    fn describe(identity: &str) -> String {
        let mut fields = identity.rsplitn(3, '|');
        let (port, address, rest) = (fields.next(), fields.next(), fields.next());
        let (Some(port), Some(address), Some((database, schema))) =
            (port, address, rest.and_then(|rest| rest.split_once('|')))
        else {
            return format!("{identity:?}");
        };
        let server = if address.is_empty() {
            "a local socket".to_owned()
        } else {
            format!("{address}:{port}")
        };
        format!("database {database:?} (schema {schema:?}) on {server}")
    }

    /// The database `connection`'s writer is on.
    async fn current_database(connection: &Connection) -> laravel::Result<String> {
        connection
            .query("SELECT current_database()")
            .use_write_connection()
            .scalar::<String>()
            .await?
            .ok_or_else(|| laravel::Error::msg("PostgreSQL returned no current_database()"))
    }

    /// [`sql::PG_IDENTITY`] of `connection`'s writer.
    async fn identity(connection: &Connection) -> laravel::Result<String> {
        connection
            .query(sql::PG_IDENTITY)
            .use_write_connection()
            .scalar::<String>()
            .await?
            .ok_or_else(|| laravel::Error::msg("PostgreSQL returned no server identity"))
    }

    /// [`sql::PG_IDENTITY`] of `session`'s server, and whether it is in recovery.
    async fn server(session: &Connection) -> laravel::Result<(String, bool)> {
        let identity = identity(session).await?;
        let in_recovery = session
            .query("SELECT pg_is_in_recovery()")
            .use_write_connection()
            .scalar::<bool>()
            .await?
            .unwrap_or(false);
        Ok((identity, in_recovery))
    }

    /// `source` naming the database `database`. A URL gets a `dbname` parameter, which Laravel
    /// reads after the URL's path, so it wins.
    fn with_database(source: &Source, database: &str) -> laravel::Result<Source> {
        match source {
            Source::Postgres(options) => Ok(Source::Postgres(options.clone().database(database))),
            Source::Url(url) => {
                let (url, fragment) = url
                    .split_once('#')
                    .map_or((url.as_str(), None), |(url, fragment)| {
                        (url, Some(fragment))
                    });
                let separator = if url.contains('?') { '&' } else { '?' };
                let mut renamed = format!("{url}{separator}dbname={}", form_encode(database));
                if let Some(fragment) = fragment {
                    renamed.push('#');
                    renamed.push_str(fragment);
                }
                Ok(Source::Url(renamed))
            }
            #[allow(unreachable_patterns)]
            _ => Err(laravel::Error::msg(
                "Arc's event store schema lock needs a PostgreSQL connection",
            )),
        }
    }

    /// `value` as an `application/x-www-form-urlencoded` query value.
    fn form_encode(value: &str) -> String {
        let mut encoded = String::with_capacity(value.len());
        for byte in value.bytes() {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                encoded.push(char::from(byte));
            } else {
                let _ = write!(encoded, "%{byte:02X}");
            }
        }
        encoded
    }

    /// Try the lock, reading the server's identity in the same statement: the session may have
    /// reconnected to another server since [`session`] checked it. The error drops the session,
    /// and with it a lock taken there.
    async fn try_lock(session: &LockSession) -> laravel::Result<bool> {
        let row = session
            .connection
            .query(AssertSqlSafe(format!(
                "SELECT ({}) AS identity, pg_is_in_recovery() AS in_recovery, \
                 pg_try_advisory_lock($1) AS locked",
                sql::PG_IDENTITY
            )))
            .bind(SCHEMA_LOCK)
            .use_write_connection()
            .select_one()
            .await?
            .ok_or_else(|| laravel::Error::msg("PostgreSQL returned no lock attempt"))?;
        let identity: String = row.try_get("identity")?;
        accept(&session.expected, &identity, row.try_get("in_recovery")?).map_err(|reason| {
            laravel::Error::msg(format!(
                "the session for Arc's event store schema lock reconnected to {reason}, not to \
                 {}, which the application writes to",
                describe(&session.expected)
            ))
        })?;
        row.try_get("locked")
    }

    /// Release the lock and close `session`, which ends its PostgreSQL session; when the
    /// unlock fails, that releases the lock anyway.
    async fn release(session: Connection) {
        let unlocked = session
            .query("SELECT pg_advisory_unlock($1)")
            .bind(SCHEMA_LOCK)
            .use_write_connection()
            .scalar::<bool>()
            .await;
        match unlocked {
            Ok(Some(true)) => {}
            // The session that took the lock ended before this (its connection broke): the lock
            // went with it, and this unlock ran on a new session.
            Ok(_) => tracing::warn!(
                "Arc's event store schema lock was released before its work finished: the \
                 session holding it ended"
            ),
            Err(error) => tracing::warn!(%error, "couldn't release Arc's event store schema \
                 lock; closing its session releases it"),
        }
        session.close().await;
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
    async fn lock_holder(session: &Connection) -> laravel::Result<Option<String>> {
        let row = session
            .query(LOCK_HOLDER)
            .bind((SCHEMA_LOCK >> 32) & 0xFFFF_FFFF)
            .bind(SCHEMA_LOCK & 0xFFFF_FFFF)
            .bind(QUERY_PREVIEW_CHARS as i32)
            .use_write_connection()
            .select_one()
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let text = |column: &str| row.try_get::<Option<String>>(column);
        let secs = |column: &str| row.try_get::<Option<f64>>(column);
        let mut shown = match row.try_get::<Option<i32>>("pid")? {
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
        connection: &Connection,
        timeout: Option<Duration>,
        work: impl AsyncFnOnce() -> laravel::Result<T>,
    ) -> laravel::Result<T> {
        let session = session(connection).await?;
        acquire(&session, timeout, POLL_INTERVAL, WARN_INTERVAL).await?;
        let result = work().await;
        release(session.connection).await;
        result
    }

    async fn acquire(
        session: &LockSession,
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
                let holder = match lock_holder(&session.connection).await {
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
                let holder = match lock_holder(&session.connection).await {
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
        connection: &Connection,
        work: impl AsyncFnOnce() -> laravel::Result<T>,
    ) -> laravel::Result<Option<T>> {
        let session = session(connection).await?;
        if !try_lock(&session).await? {
            session.connection.close().await;
            return Ok(None);
        }
        let result = work().await;
        release(session.connection).await;
        result.map(Some)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn each_write_host_is_a_candidate_before_the_source() {
            let mut config = ConnectionConfig::new("postgres://u@src/app");
            config.write = Some(Endpoint::hosts(["pg1:5432", "pg2:5432"]));
            let found = candidates(config);
            let names: Vec<_> = found.iter().map(|(name, _)| name.as_str()).collect();
            assert_eq!(names, ["write host 1", "write host 2", "the source"]);
            let hosts =
                |config: &ConnectionConfig| config.write.as_ref().map(|write| write.hosts.len());
            assert_eq!(hosts(&found[0].1), Some(1));
            assert_eq!(hosts(&found[1].1), Some(1));
            assert_eq!(hosts(&found[2].1), None);
        }

        #[test]
        fn one_write_host_or_none_keeps_the_old_candidates() {
            let mut config = ConnectionConfig::new("postgres://u@src/app");
            let none = candidates(config.clone());
            assert_eq!(none.len(), 1);
            assert_eq!(none[0].0, "the source");
            config.write = Some(Endpoint::new("postgres://u@w/app"));
            let one = candidates(config);
            let names: Vec<_> = one.iter().map(|(name, _)| name.as_str()).collect();
            assert_eq!(names, ["the write endpoint", "the source"]);
        }

        #[test]
        fn a_url_names_the_database_in_a_dbname_parameter() {
            let renamed =
                |url: &str| match with_database(&Source::Url(url.into()), "app_1 x").unwrap() {
                    Source::Url(url) => url,
                    _ => unreachable!(),
                };
            assert_eq!(
                renamed("postgres://u@h/app"),
                "postgres://u@h/app?dbname=app_1%20x"
            );
            assert_eq!(
                renamed("postgres://u@h/app?sslmode=disable#f"),
                "postgres://u@h/app?sslmode=disable&dbname=app_1%20x#f"
            );
        }

        #[test]
        fn typed_options_name_the_database() {
            let source =
                Source::Postgres(laravel::config::database::PostgresOptions::new().database("app"));
            let Source::Postgres(options) = with_database(&source, "app_1").unwrap() else {
                unreachable!()
            };
            assert_eq!(options.database.as_deref(), Some("app_1"));
        }

        const WRITER: &str = "app|public|10.0.0.1|5432";

        #[test]
        fn a_session_on_the_writers_server_is_accepted() {
            assert_eq!(accept(WRITER, WRITER, false), Ok(()));
            assert_eq!(accept("app|public||", "app|public||", false), Ok(()));
        }

        #[test]
        fn the_same_database_name_on_another_server_is_rejected() {
            for other in [
                "app|public|10.0.0.2|5432",
                "app|public|10.0.0.1|5433",
                "app|public||",
            ] {
                let reason = accept(WRITER, other, false).unwrap_err();
                assert_eq!(reason, describe(other), "{other}");
            }
            assert!(accept("app|public||", WRITER, false).is_err());
            assert!(accept(WRITER, "app_1|public|10.0.0.1|5432", false).is_err());
        }

        #[test]
        fn a_server_in_recovery_is_rejected() {
            let reason = accept(WRITER, WRITER, true).unwrap_err();
            assert!(reason.contains("in recovery"), "{reason}");
            assert!(reason.contains("10.0.0.1:5432"), "{reason}");
        }

        #[test]
        fn identities_are_described_by_database_schema_and_server() {
            assert_eq!(
                describe(WRITER),
                r#"database "app" (schema "public") on 10.0.0.1:5432"#
            );
            assert_eq!(
                describe("a|b|c|public||"),
                r#"database "a" (schema "b|c|public") on a local socket"#
            );
            assert_eq!(describe("odd"), r#""odd""#);
        }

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
