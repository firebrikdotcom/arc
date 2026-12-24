//! [`ArcConfig`] and [`ArcServiceProvider`].

use std::path::PathBuf;

use arc_core::event_store::{EventStoreError, EventStoreResult};
use arc_core::integrity::parse_sign_actor;
use arc_core::retry::RetryPolicy;
use laravel::config::{Config, Env, Section};
use laravel::container::{Container, Registrar};
use laravel::db::{Connection, DatabaseManager};
use laravel::foundation::ServiceProvider;

use crate::sql::{self, Dialect};

use crate::{ArcLaravelEventBus, DEFAULT_GROUP_WAIT, Delivery, GroupCommit, LaravelEventStore};

laravel::db::migrations!(pub fn migrations = "database/migrations");

/// Arc's settings, read from the environment.
#[derive(Debug, Clone, Section)]
pub struct ArcConfig {
    /// The Laravel database connection holding Arc's tables. Unset means the default
    /// connection, which is also the one `db::transaction` uses: keep them the same so
    /// appends join the application's transactions.
    #[env("ARC_DB_CONNECTION")]
    pub connection: Option<String>,

    /// HMAC key (at least 32 bytes, used as raw bytes) that signs appended events and is
    /// verified on every load. Falls back to [`event_integrity_key`](Self::event_integrity_key).
    /// Both unset disables integrity signing.
    #[env("ARC_EVENT_INTEGRITY_KEY")]
    pub integrity_key: Option<String>,

    /// Identifier stored with each signature, for key rotation. Falls back to
    /// [`event_integrity_key_id`](Self::event_integrity_key_id), then `default`.
    #[env("ARC_EVENT_INTEGRITY_KEY_ID")]
    pub integrity_key_id: Option<String>,

    /// `EVENT_INTEGRITY_KEY`, the variable Arc's own stack (`arc-stack`) reads, so an Arc
    /// process and a Laravel app sharing one file sign with the same key.
    #[env("EVENT_INTEGRITY_KEY")]
    pub event_integrity_key: Option<String>,

    /// `EVENT_INTEGRITY_KEY_ID`, as `arc-stack` reads it.
    #[env("EVENT_INTEGRITY_KEY_ID")]
    pub event_integrity_key_id: Option<String>,

    /// `true` makes the signatures of new events cover their `actor_id` too. Falls back to
    /// [`event_integrity_sign_actor`](Self::event_integrity_sign_actor); both unset is off.
    /// Fails boot without an integrity key, or when it is not true or false.
    #[env("ARC_EVENT_INTEGRITY_SIGN_ACTOR")]
    pub integrity_sign_actor: Option<String>,

    /// `EVENT_INTEGRITY_SIGN_ACTOR`, as `arc-stack` reads it.
    #[env("EVENT_INTEGRITY_SIGN_ACTOR")]
    pub event_integrity_sign_actor: Option<String>,

    /// Milliseconds an event must age before `pending_publications` returns it, so a relay
    /// doesn't redeliver events still being delivered after their commit, after-response
    /// delivery included. Unset means
    /// [`DEFAULT_PUBLICATION_GRACE`](crate::DEFAULT_PUBLICATION_GRACE) (5 s).
    #[env("ARC_PUBLICATION_GRACE_MS")]
    pub publication_grace_ms: Option<u64>,

    /// Milliseconds an acknowledgement may stay only in memory before a background flush
    /// persists it, batched with the others, in a transaction of its own (commands never write
    /// acknowledgements). Unset means
    /// [`DEFAULT_ACK_FLUSH_INTERVAL`](crate::DEFAULT_ACK_FLUSH_INTERVAL) (250 ms). Must be
    /// below the grace window unless the window is zero.
    #[env("ARC_PUBLICATION_ACK_FLUSH_MS")]
    pub publication_ack_flush_ms: Option<u64>,

    /// When the registered [`ArcLaravelEventBus`] runs its inner Arc handlers and the
    /// `ArcEventDispatched` listeners: `after_response` (unset; in the background, after the
    /// command returns) or `before_response` (inline after the commit, before the command
    /// returns). `ArcEventCommitted` listeners always run before the response.
    #[env("ARC_EVENT_DELIVERY")]
    pub event_delivery: Option<String>,

    /// Group commit: at most this many standalone commands (dispatched outside any
    /// transaction) share one transaction and one commit. Unset or `1` is off; `0` and values
    /// above [`MAX_GROUP_COMMANDS`](crate::MAX_GROUP_COMMANDS) fail boot. Recommended on SQLite.
    /// On PostgreSQL leave it off unless hot-stream contention dominates: there it roughly
    /// matches throughput with lower tail latency, but spread workloads get about 2.5x fewer
    /// requests a second and higher latency (see `docs/laravel.md`).
    #[env("ARC_GROUP_COMMIT_MAX_COMMANDS")]
    pub group_commit_max_commands: Option<u64>,

    /// With group commit on, how long the first queued command waits for others at most.
    /// Unset means [`DEFAULT_GROUP_WAIT`](crate::DEFAULT_GROUP_WAIT) (2 ms); above
    /// [`MAX_GROUP_WAIT`](crate::MAX_GROUP_WAIT) fails boot.
    #[env("ARC_GROUP_COMMIT_MAX_WAIT_MS")]
    pub group_commit_max_wait_ms: Option<u64>,

    /// How many times a command that failed with a transient database error (SQLite
    /// `BUSY`/`LOCKED`, PostgreSQL 40001, 40P01 or 55P03) runs again, outside any
    /// transaction: `0..=20`, `0` turns retrying off. Unset means 5. Out of range fails boot.
    #[env("ARC_BUSY_RETRY_ATTEMPTS")]
    pub busy_retry_attempts: Option<u64>,

    /// The longest pause between two attempts, in milliseconds (`10..=10000`). Pauses start
    /// at 10 ms and double, with jitter. Unset means 500. Out of range fails boot.
    #[env("ARC_BUSY_RETRY_MAX_MS")]
    pub busy_retry_max_ms: Option<u64>,

    /// No retry starts a pause that would end later than this many milliseconds after the
    /// first attempt (`1..=600000`); the last attempt can add up to the database's busy or lock
    /// timeout. Unset means 15000. Out of range fails boot.
    #[env("ARC_BUSY_RETRY_BUDGET_MS")]
    pub busy_retry_budget_ms: Option<u64>,

    /// Keep Arc's tables in their own database, on the `ARC_DB_CONNECTION` connection,
    /// instead of the application's. Appends then commit on their own, before (and
    /// regardless of) the application's transaction; see `docs/laravel.md` for the trade-offs.
    /// Boot fails when it is set without `ARC_DB_CONNECTION`, when that connection is the
    /// application's database (the same SQLite file, or the same PostgreSQL database and
    /// schema on the same server), and when `ARC_DB_CONNECTION` names another connection
    /// without it.
    #[env("ARC_SEPARATE_DATABASE", default = false)]
    pub separate_database: bool,

    /// PostgreSQL: the longest wait, in whole seconds, for another process's schema setup
    /// (this crate's migration or `arc_es_postgres`'s `initialize_schema`, which reads the same
    /// variable) before the migration fails with an error naming the session holding the
    /// lock. Unset, empty or `0` waits with no limit, warning every 30 s. Not a whole number
    /// fails boot.
    #[env("ARC_SCHEMA_LOCK_TIMEOUT_SECS")]
    pub schema_lock_timeout_secs: Option<String>,
}

const SEPARATE_WITHOUT_CONNECTION: &str = "ARC_SEPARATE_DATABASE is set but ARC_DB_CONNECTION \
     isn't: name the connection that holds Arc's own database";

fn set(value: Option<&String>) -> Option<&str> {
    value
        .map(String::as_str)
        .filter(|value| !value.trim().is_empty())
}

impl ArcConfig {
    /// Build the event store this configuration describes.
    ///
    /// # Errors
    ///
    /// Fails when the integrity key is shorter than 32 bytes, on invalid group-commit or retry
    /// settings, when `ARC_SEPARATE_DATABASE`
    /// is set without `ARC_DB_CONNECTION`, or when a non-zero grace window isn't longer than
    /// the acknowledgement flush interval.
    pub fn event_store(&self) -> EventStoreResult<LaravelEventStore> {
        let store = match (self.connection_name(), self.separate_database) {
            (Some(name), true) => LaravelEventStore::separate(name),
            (Some(name), false) => LaravelEventStore::on_connection(name),
            (None, true) => return Err(EventStoreError::other(SEPARATE_WITHOUT_CONNECTION)),
            (None, false) => LaravelEventStore::new(),
        };
        let store = match self.publication_grace_ms {
            Some(ms) => store.with_publication_grace(std::time::Duration::from_millis(ms)),
            None => store,
        };
        let store = match self.publication_ack_flush_ms {
            Some(ms) => store.with_ack_flush_interval(std::time::Duration::from_millis(ms)),
            None => store,
        };
        // Acknowledgements must be persisted before another process's relay considers the
        // event pending. A zero window turns the window off on purpose (tests).
        if !store.publication_grace().is_zero()
            && store.publication_grace() <= store.ack_flush_interval()
        {
            return Err(EventStoreError::other(format!(
                "ARC_PUBLICATION_GRACE_MS ({} ms) must be greater than \
                 ARC_PUBLICATION_ACK_FLUSH_MS ({} ms), or another process's relay redelivers \
                 events already delivered",
                store.publication_grace().as_millis(),
                store.ack_flush_interval().as_millis()
            )));
        }
        let store = match self.group_commit()? {
            Some(group) => store.with_group_commit(group),
            None => store,
        };
        let store = store.with_retry_policy(self.retry_policy()?);
        let store = match self.key() {
            Some(key) => store.with_integrity_key(key.as_bytes(), self.key_id())?,
            None => store,
        };
        let (variable, sign_actor) = self.sign_actor_setting()?;
        if sign_actor && !store.has_integrity() {
            return Err(EventStoreError::other(format!(
                "{variable} needs ARC_EVENT_INTEGRITY_KEY or EVENT_INTEGRITY_KEY"
            )));
        }
        store.with_actor_signing(sign_actor)
    }

    /// The group-commit settings, or `None` when off.
    ///
    /// # Errors
    ///
    /// Fails when `ARC_GROUP_COMMIT_MAX_COMMANDS` is 0 or too large, or
    /// `ARC_GROUP_COMMIT_MAX_WAIT_MS` is too long.
    pub fn group_commit(&self) -> EventStoreResult<Option<GroupCommit>> {
        let max_commands = self.group_commit_max_commands.unwrap_or(1);
        let max_wait = self
            .group_commit_max_wait_ms
            .map_or(DEFAULT_GROUP_WAIT, std::time::Duration::from_millis);
        let group = GroupCommit::new(
            usize::try_from(max_commands).unwrap_or(usize::MAX),
            max_wait,
        )?;
        Ok(group.is_on().then_some(group))
    }

    /// The retry policy for transient database errors, from `ARC_BUSY_RETRY_ATTEMPTS`,
    /// `ARC_BUSY_RETRY_MAX_MS` and `ARC_BUSY_RETRY_BUDGET_MS`.
    ///
    /// # Errors
    ///
    /// Fails when a value is out of range.
    pub fn retry_policy(&self) -> EventStoreResult<RetryPolicy> {
        let defaults = RetryPolicy::default();
        let attempts = self
            .busy_retry_attempts
            .unwrap_or(u64::from(defaults.max_retries));
        RetryPolicy::from_settings(
            u32::try_from(attempts).unwrap_or(u32::MAX),
            self.busy_retry_max_ms
                .unwrap_or(defaults.max_delay.as_millis() as u64),
            self.busy_retry_budget_ms
                .unwrap_or(defaults.budget.as_millis() as u64),
        )
        .map_err(|error| EventStoreError::other(error.to_string()))
    }

    /// `ARC_EVENT_DELIVERY`, parsed.
    ///
    /// # Errors
    ///
    /// Fails on a value other than `after_response` or `before_response`.
    pub fn delivery(&self) -> EventStoreResult<Delivery> {
        self.event_delivery
            .as_deref()
            .unwrap_or_default()
            .parse()
            .map_err(EventStoreError::other)
    }

    /// The event bus this configuration describes: no Arc handlers, Laravel listeners only,
    /// with [`delivery`](Self::delivery).
    ///
    /// # Errors
    ///
    /// Fails on a malformed `ARC_EVENT_DELIVERY`.
    pub fn event_bus(&self) -> EventStoreResult<ArcLaravelEventBus> {
        Ok(ArcLaravelEventBus::default().with_delivery(self.delivery()?))
    }

    /// `ARC_SCHEMA_LOCK_TIMEOUT_SECS` as a limit; `None` waits with no limit.
    ///
    /// # Errors
    ///
    /// Fails, naming the variable, on a value that is not a whole number of seconds.
    pub fn schema_lock_timeout(&self) -> EventStoreResult<Option<std::time::Duration>> {
        crate::schema_lock::parse_schema_lock_timeout(self.schema_lock_timeout_secs.as_deref())
            .map_err(EventStoreError::other)
    }

    /// `ARC_DB_CONNECTION`, when set to a non-blank name.
    #[must_use]
    pub fn connection_name(&self) -> Option<&str> {
        set(self.connection.as_ref())
    }

    /// The integrity key in effect: `ARC_EVENT_INTEGRITY_KEY`, else `EVENT_INTEGRITY_KEY`.
    #[must_use]
    pub fn key(&self) -> Option<&str> {
        set(self.integrity_key.as_ref()).or_else(|| set(self.event_integrity_key.as_ref()))
    }

    /// The key id in effect: `ARC_EVENT_INTEGRITY_KEY_ID`, else `EVENT_INTEGRITY_KEY_ID`, else
    /// `default` (arc-stack's default).
    #[must_use]
    pub fn key_id(&self) -> String {
        set(self.integrity_key_id.as_ref())
            .or_else(|| set(self.event_integrity_key_id.as_ref()))
            .unwrap_or("default")
            .to_owned()
    }

    /// Whether new signatures cover the actor: `ARC_EVENT_INTEGRITY_SIGN_ACTOR`, else
    /// `EVENT_INTEGRITY_SIGN_ACTOR`, else `false`.
    ///
    /// # Errors
    ///
    /// Fails, naming the variable, on a value that is not true or false.
    pub fn sign_actor(&self) -> EventStoreResult<bool> {
        self.sign_actor_setting().map(|(_, on)| on)
    }

    /// The variable in effect and its value.
    fn sign_actor_setting(&self) -> EventStoreResult<(&'static str, bool)> {
        let (variable, value) = match set(self.integrity_sign_actor.as_ref()) {
            Some(value) => ("ARC_EVENT_INTEGRITY_SIGN_ACTOR", Some(value)),
            None => (
                "EVENT_INTEGRITY_SIGN_ACTOR",
                set(self.event_integrity_sign_actor.as_ref()),
            ),
        };
        let on = parse_sign_actor(variable, value).map_err(EventStoreError::other)?;
        Ok((variable, on))
    }
}

/// Registers Arc's configuration, migrations, event store and event bus.
///
/// - `config`: loads [`ArcConfig`] from the environment.
/// - `register`: adds the migrations and binds [`LaravelEventStore`] and
///   [`ArcLaravelEventBus`] (Laravel listeners only, with `ARC_EVENT_DELIVERY`) as
///   singletons. Replace the bus in `with_services` to add Arc handlers.
/// - `boot`: fails on a malformed integrity key or actor signing setting, `ARC_EVENT_DELIVERY`, `ARC_BUSY_RETRY_*` or
///   `ARC_SCHEMA_LOCK_TIMEOUT_SECS` setting, a connection that
///   isn't SQLite or PostgreSQL (or whose cargo feature is off), a partially migrated database
///   (on PostgreSQL, unless another process is creating Arc's tables right now), `ARC_DB_CONNECTION` naming a connection other than the
///   default without `ARC_SEPARATE_DATABASE`, or `ARC_SEPARATE_DATABASE` without
///   `ARC_DB_CONNECTION` or on the application's own database file. When none of Arc's tables exist yet it only logs a
///   warning, so `migrate` can still run.
pub struct ArcServiceProvider;

impl ServiceProvider for ArcServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.migrations().add(migrations());
        app.singleton(async |app: Container| {
            Ok(app.config().section::<ArcConfig>().event_store()?)
        });
        app.singleton(async |app: Container| {
            Ok(app.config().section::<ArcConfig>().event_bus()?)
        });
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let config = app.config().section::<ArcConfig>();
        let store = config.event_store()?;
        config.delivery()?;
        config.schema_lock_timeout()?;
        let manager = app.resolve::<DatabaseManager>().await?;
        let connection = store.connection_in(&manager)?;
        Dialect::of(connection.driver())?;
        check_database_choice(config, &manager, &connection).await?;
        let missing = LaravelEventStore::missing_tables(&connection).await?;
        match missing.len() {
            0 => Ok(()),
            n if n == crate::store::TABLES.len() => {
                tracing::warn!("Arc's event store tables don't exist yet; run `migrate`");
                Ok(())
            }
            _ => partially_migrated(&connection, missing).await,
        }
    }
}

/// The schema lock limit for the migration: `ARC_SCHEMA_LOCK_TIMEOUT_SECS` from the
/// application's configuration (its `.env` included), or from the process's environment
/// outside an application.
#[cfg(feature = "postgres")]
pub(crate) fn schema_lock_timeout() -> laravel::Result<Option<std::time::Duration>> {
    let value = if laravel_core::context::Context::current().is_some() {
        laravel::config()
            .section::<ArcConfig>()
            .schema_lock_timeout_secs
            .clone()
    } else {
        std::env::var(crate::SCHEMA_LOCK_TIMEOUT_ENV).ok()
    };
    crate::schema_lock::parse_schema_lock_timeout(value.as_deref()).map_err(laravel::Error::msg)
}

/// Boot on a database where only some of Arc's tables exist. That fails, unless on PostgreSQL
/// another process (this crate's migration or `arc_es_postgres`'s `initialize_schema`) is
/// creating them right now: it holds the schema lock, so boot only warns.
async fn partially_migrated(
    connection: &Connection,
    missing: Vec<&'static str>,
) -> laravel::Result<()> {
    let partial = |missing: Vec<&'static str>| {
        Err(laravel::Error::msg(format!(
            "Arc's database is partially migrated: missing tables {missing:?}"
        )))
    };
    #[cfg(feature = "postgres")]
    if connection.driver() == laravel::db::Driver::Postgres {
        // Checked again under the lock: the holder may have finished in between.
        let checked = crate::schema_lock::try_with_lock(connection, async || {
            LaravelEventStore::missing_tables(connection).await
        })
        .await?;
        return match checked {
            None => {
                tracing::warn!(
                    "another process is setting up Arc's event store tables (missing {missing:?})"
                );
                Ok(())
            }
            Some(missing) if missing.is_empty() => Ok(()),
            Some(missing) if missing.len() == crate::store::TABLES.len() => {
                tracing::warn!("Arc's event store tables don't exist yet; run `migrate`");
                Ok(())
            }
            Some(missing) => partial(missing),
        };
    }
    #[cfg(not(feature = "postgres"))]
    let _ = connection;
    partial(missing)
}

/// Boot-time guard for the connection choice. Without `ARC_SEPARATE_DATABASE`, Arc's tables
/// must be on the default connection, the one `db::transaction` uses, so appends join the
/// application's transactions. With it, they must be in a database of their own: another
/// SQLite file, or on PostgreSQL another database or schema (or server).
async fn check_database_choice(
    config: &ArcConfig,
    manager: &DatabaseManager,
    connection: &Connection,
) -> laravel::Result<()> {
    let default = manager.default_connection()?;
    let Some(name) = config.connection_name() else {
        return Ok(());
    };
    if !config.separate_database {
        if name != default.name() {
            return Err(laravel::Error::msg(format!(
                "ARC_DB_CONNECTION names `{name}`, not the default connection `{}`: Arc's \
                 appends wouldn't join db::transaction. Unset ARC_DB_CONNECTION, or set \
                 ARC_SEPARATE_DATABASE=true to keep Arc's tables in a database of their own",
                default.name()
            )));
        }
        return Ok(());
    }
    let dialect = Dialect::of(connection.driver())?;
    // Different drivers never share a database.
    let shared = name == default.name()
        || Dialect::of(default.driver()).ok() == Some(dialect) && {
            let arc = identity(connection, dialect).await?;
            arc.is_some() && arc == identity(&default, dialect).await?
        };
    if shared {
        return Err(laravel::Error::msg(format!(
            "ARC_SEPARATE_DATABASE is set, but connection `{name}` opens the application's own \
             database: point it at a database of its own, or unset ARC_SEPARATE_DATABASE \
             and ARC_DB_CONNECTION so appends join the application's transactions"
        )));
    }
    Ok(())
}

/// What identifies the database a connection writes to: on SQLite the canonical path of its
/// main database file (`None` for an in-memory database), on PostgreSQL its database, schema,
/// server address and port.
async fn identity(connection: &Connection, dialect: Dialect) -> laravel::Result<Option<String>> {
    match dialect {
        Dialect::Sqlite => {
            let file: Option<String> = connection
                .query("SELECT file FROM pragma_database_list WHERE name = 'main'")
                .scalar()
                .await?;
            Ok(file.filter(|file| !file.is_empty()).map(|file| {
                let path = PathBuf::from(file);
                std::fs::canonicalize(&path)
                    .unwrap_or(path)
                    .display()
                    .to_string()
            }))
        }
        Dialect::Postgres => {
            connection
                .query(sql::PG_IDENTITY)
                .use_write_connection()
                .scalar()
                .await
        }
    }
}
