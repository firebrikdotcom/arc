//! Shared assembly of the event-sourced stack — `EventStore`, in-process
//! `EventBus`, `ReadModelStore`, `ProjectionEngine`, and `CommandBus`.
//!
//! Generic over the domain aggregate `A`: the framework never names a concrete
//! aggregate. Applications supply `A` and their projectors; the runtime server
//! (`commands::serve`) and CLI utilities drive the same wiring.

#[cfg(any(feature = "sqlite", feature = "postgres"))]
use crate::config;
use crate::config::{DatabaseConfig, DatabaseDriver};
use crate::ProjectorReg;
use arc_core::aggregate::Aggregate;
use arc_core::command_bus::{CommandBus, SnapshotPolicy};
use arc_core::delivery::Delivery;
use arc_core::event_bus::{EventBus, InProcessEventBus};
use arc_core::event_store::EventStore;
use arc_core::projection::{ProjectionEngine, ProjectionEngineHandler};
use arc_core::read_model_store::ReadModelStore;
use arc_core::retry::RetryPolicy;
#[cfg(feature = "sqlite")]
use arc_es_sqlite::{SqliteEventStore, SqliteReadModelStore};
use std::io;
use std::sync::Arc;

#[cfg(feature = "postgres")]
pub use arc_es_postgres::WriteGuard;

/// Bundle of constructed components — the parts external code keeps a
/// handle on after wiring.
pub struct EsStack<A: Aggregate> {
    pub command_bus: CommandBus<A>,
    pub read_model_store: Arc<dyn ReadModelStore>,
    /// Held so callers that want to drive `rebuild_all()` can do so. CLI
    /// utilities ignore it; the runtime server keeps a clone.
    #[allow(dead_code)]
    pub projection_engine: Arc<ProjectionEngine>,
}

/// Share one constructed stack with multiple adapters. The caller owns startup
/// projection rebuilding before making the stack available to those adapters.
pub struct SharedStack<A: Aggregate> {
    /// The shared command bus.
    pub command_bus: Arc<CommandBus<A>>,
    /// The shared projection read store.
    pub read_model_store: Arc<dyn ReadModelStore>,
    /// The projection engine, including the caller-owned rebuild operation.
    pub projection_engine: Arc<ProjectionEngine>,
}

impl<A: Aggregate> Clone for SharedStack<A> {
    fn clone(&self) -> Self {
        Self {
            command_bus: self.command_bus.clone(),
            read_model_store: self.read_model_store.clone(),
            projection_engine: self.projection_engine.clone(),
        }
    }
}

impl<A: Aggregate> From<EsStack<A>> for SharedStack<A> {
    fn from(stack: EsStack<A>) -> Self {
        Self {
            command_bus: Arc::new(stack.command_bus),
            read_model_store: stack.read_model_store,
            projection_engine: stack.projection_engine,
        }
    }
}

/// Boxed storage seam shared by every entry point. The command bus and the
/// projection engine each own an independent handle to the same backend so the
/// write path and replay path do not contend on one connection wrapper.
pub struct EsStores {
    pub command_event_store: Box<dyn EventStore>,
    pub projection_event_store: Box<dyn EventStore>,
    pub read_model_store: Arc<dyn ReadModelStore>,
}

/// What [`build_stores_with`] does with the schema of the database.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SchemaSetup {
    /// Create or upgrade what the stores own, as [`build_stores`] does.
    #[default]
    Run,
    /// Change nothing: fail when a table or a column is missing. A server that starts in standby
    /// asks for it, because another one is writing.
    CheckOnly,
}

/// Options of [`build_stores_with`].
#[non_exhaustive]
#[derive(Clone, Default)]
pub struct StoreOptions {
    /// What to do with the schema.
    pub schema: SchemaSetup,
    /// Checked in every write transaction of the event store. PostgreSQL only.
    #[cfg(feature = "postgres")]
    pub write_guard: Option<Arc<dyn WriteGuard>>,
}

impl StoreOptions {
    /// What [`build_stores`] uses: the schema is set up, and there is no write guard.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Change what to do with the schema.
    #[must_use]
    pub fn with_schema(mut self, schema: SchemaSetup) -> Self {
        self.schema = schema;
        self
    }

    /// Check `guard` in every write transaction of the event store
    /// (`PostgresEventStore::with_write_guard`). Give the stores of every aggregate the same `Arc`:
    /// a transaction over two aggregates needs one guard.
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn with_write_guard(mut self, guard: Arc<dyn WriteGuard>) -> Self {
        self.write_guard = Some(guard);
        self
    }
}

/// Construct the event store and read-model store for the selected driver.
/// Domain code never sees the concrete type — only `Box<dyn EventStore>` and
/// `Arc<dyn ReadModelStore>`.
///
/// Reads the `EVENT_INTEGRITY_*` settings and `ARC_EVENTS_APPEND_ONLY` from the process
/// environment. The latter installs or repairs (`true`) the append-only trigger on `events`;
/// `false` or unset, the trigger stays as it is (only [`remove_events_append_only`] removes it).
/// With `ARC_FORGETTABLE_PAYLOADS` on, PostgreSQL creates the tables for forgettable payload
/// fields; SQLite checks that its migration created them.
pub async fn build_stores(
    driver: DatabaseDriver,
    database_url: &str,
) -> Result<EsStores, Box<dyn std::error::Error>> {
    build_with_options(driver, database_url, StoreOptions::default()).await
}

/// [`build_stores`] with options: for an application that gives its event store a write guard, for
/// example with `ArcAppBuilder::register_aggregate_with_stores`. Guide: `docs/server-hooks.md`.
///
/// # Errors
///
/// As [`build_stores`]; `InvalidInput` for a write guard with SQLite, which has none.
pub async fn build_stores_with(
    driver: DatabaseDriver,
    database_url: &str,
    options: StoreOptions,
) -> io::Result<EsStores> {
    #[cfg(feature = "postgres")]
    if driver == DatabaseDriver::Sqlite && options.write_guard.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a write guard needs PostgreSQL; the SQLite event store has none",
        ));
    }
    build_with_options(driver, database_url, options)
        .await
        .map_err(|error| match error.downcast::<io::Error>() {
            Ok(error) => *error,
            Err(error) => io::Error::other(error.to_string()),
        })
}

async fn build_with_options(
    driver: DatabaseDriver,
    database_url: &str,
    options: StoreOptions,
) -> Result<EsStores, Box<dyn std::error::Error>> {
    match driver {
        DatabaseDriver::Sqlite => build_sqlite_stores(database_url, options).await,
        DatabaseDriver::Postgres => build_postgres_stores(database_url, options).await,
    }
}

/// Check every setting that [`build_stores`] reads from the environment, without opening the
/// database: `EVENT_INTEGRITY_*`, `ARC_EVENTS_APPEND_ONLY`, `ARC_FORGETTABLE_PAYLOADS` and, for
/// PostgreSQL, `ARC_SCHEMA_LOCK_TIMEOUT_SECS`. A server calls it before it does anything that an
/// invalid setting would waste.
///
/// # Errors
///
/// `InvalidInput`, naming the variable.
pub fn check_store_settings(driver: DatabaseDriver) -> io::Result<()> {
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    {
        config::events_append_only()?;
        config::forgettable_payloads()?;
        if let Some((key, ..)) = config::event_integrity()? {
            arc_core::integrity::HmacSha256Chain::new(key).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("EVENT_INTEGRITY_KEY: {error}"),
                )
            })?;
        }
    }
    #[cfg(feature = "postgres")]
    if driver == DatabaseDriver::Postgres {
        arc_es_postgres::SchemaLockPolicy::from_env()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
    }
    #[cfg(not(feature = "postgres"))]
    let _ = driver;
    Ok(())
}

#[cfg(feature = "sqlite")]
async fn build_sqlite_stores(
    database_url: &str,
    options: StoreOptions,
) -> Result<EsStores, Box<dyn std::error::Error>> {
    let event_store = build_sqlite_event_store(database_url, options.schema).await?;
    let read_model_store = SqliteReadModelStore::new(database_url).await?;
    if options.schema == SchemaSetup::CheckOnly {
        read_model_store.check_schema().await?;
    }
    let read_model_store: Arc<dyn ReadModelStore> = Arc::new(read_model_store);

    Ok(EsStores {
        command_event_store: Box::new(event_store.clone()),
        projection_event_store: Box::new(event_store),
        read_model_store,
    })
}

#[cfg(feature = "sqlite")]
async fn build_sqlite_event_store(
    database_url: &str,
    schema: SchemaSetup,
) -> Result<SqliteEventStore, Box<dyn std::error::Error>> {
    let append_only = config::events_append_only()?;
    let forgettable = config::forgettable_payloads()?;
    let event_store = match config::event_integrity()? {
        Some((key, key_id, sign_actor)) => {
            SqliteEventStore::new_with_integrity_key(database_url, key, key_id)
                .await?
                .with_actor_signing(sign_actor)?
        }
        None => SqliteEventStore::new(database_url).await?,
    };
    match schema {
        SchemaSetup::Run => event_store.apply_append_only(append_only).await?,
        SchemaSetup::CheckOnly => event_store.check_schema().await?,
    }
    Ok(event_store.with_forgettable_payloads(forgettable).await?)
}

/// Remove Arc's append-only trigger from `events`, once: what an app's `events append-only off`
/// command does. Returns whether there was one. `ARC_EVENTS_APPEND_ONLY` only ever installs it, so
/// a process started with `false` cannot remove it for every server by mistake; a process that
/// starts with `true` later installs it again. Guide: `docs/append-only-events.md`.
///
/// # Errors
///
/// The driver is not built in, or the database refuses (for example a role that does not own
/// `events`).
pub async fn remove_events_append_only(
    driver: DatabaseDriver,
    database_url: &str,
) -> Result<bool, Box<dyn std::error::Error>> {
    match driver {
        #[cfg(feature = "sqlite")]
        DatabaseDriver::Sqlite => {
            let store = SqliteEventStore::new(database_url).await?;
            Ok(store.remove_append_only().await?)
        }
        #[cfg(feature = "postgres")]
        DatabaseDriver::Postgres => {
            let store = arc_es_postgres::PostgresEventStore::new(database_url).await?;
            let removed = store.remove_append_only().await;
            store.pool().close().await;
            Ok(removed?)
        }
        #[allow(unreachable_patterns)]
        other => {
            let _ = database_url;
            Err(format!(
                "DATABASE_DRIVER={} requires building with the `{}` cargo feature",
                other.as_str(),
                other.as_str()
            )
            .into())
        }
    }
}

#[cfg(not(feature = "sqlite"))]
async fn build_sqlite_stores(
    _database_url: &str,
    _options: StoreOptions,
) -> Result<EsStores, Box<dyn std::error::Error>> {
    Err("DATABASE_DRIVER=sqlite requires building with the `sqlite` cargo feature".into())
}

#[cfg(feature = "postgres")]
async fn build_postgres_stores(
    database_url: &str,
    options: StoreOptions,
) -> Result<EsStores, Box<dyn std::error::Error>> {
    use arc_es_postgres::{PostgresEventStore, PostgresReadModelStore};

    let append_only = config::events_append_only()?;
    let forgettable = config::forgettable_payloads()?;
    let mut event_store = match config::event_integrity()? {
        Some((key, key_id, sign_actor)) => {
            PostgresEventStore::new_with_integrity_key(database_url, key, key_id)
                .await?
                .with_actor_signing(sign_actor)?
        }
        None => PostgresEventStore::new(database_url).await?,
    }
    .with_append_only(append_only)
    .with_forgettable_payloads(forgettable);
    if let Some(guard) = options.write_guard {
        event_store = event_store.with_write_guard(guard);
    }
    match options.schema {
        SchemaSetup::Run => event_store.initialize_schema().await?,
        SchemaSetup::CheckOnly => event_store.check_schema().await?,
    }

    let read_model_store_impl = PostgresReadModelStore::new(database_url).await?;
    match options.schema {
        SchemaSetup::Run => read_model_store_impl.initialize_schema().await?,
        SchemaSetup::CheckOnly => read_model_store_impl.check_schema().await?,
    }
    let read_model_store: Arc<dyn ReadModelStore> = Arc::new(read_model_store_impl);

    Ok(EsStores {
        command_event_store: Box::new(event_store.clone()),
        projection_event_store: Box::new(event_store),
        read_model_store,
    })
}

#[cfg(not(feature = "postgres"))]
async fn build_postgres_stores(
    _database_url: &str,
    _options: StoreOptions,
) -> Result<EsStores, Box<dyn std::error::Error>> {
    Err("DATABASE_DRIVER=postgres requires building with the `postgres` cargo feature".into())
}

/// Build the in-process stack for the configured driver, registering the
/// supplied projectors against the in-process bus so writes drive their views
/// synchronously. Used by CLI utilities (`migrate --seed`, `seed`) and tests.
///
/// The backend is resolved from `database_url` and the optional
/// `DATABASE_DRIVER` assertion by [`DatabaseConfig::resolve`], so a driver that
/// disagrees with the URL is an error.
pub async fn build<A: Aggregate>(
    database_url: &str,
    projectors: Vec<ProjectorReg>,
    snapshot_policy: Option<SnapshotPolicy>,
) -> Result<EsStack<A>, Box<dyn std::error::Error>> {
    let config = DatabaseConfig::resolve(
        std::env::var("DATABASE_DRIVER").ok().as_deref(),
        Some(database_url),
    )?;
    build_with_driver(config.driver, &config.url, projectors, snapshot_policy).await
}

/// Build an in-process stack using an explicitly selected database driver.
/// The caller is responsible for rebuilding projections when required.
///
/// Only the driver is explicit. The SQLite and Postgres event stores still read
/// `EVENT_INTEGRITY_KEY`, `EVENT_INTEGRITY_KEY_ID` and `EVENT_INTEGRITY_SIGN_ACTOR`
/// from the process environment; when they are unset, events are stored unsigned. They
/// read `ARC_EVENTS_APPEND_ONLY` the same way; when it is unset or `false`, the append-only
/// trigger stays as it is.
/// They read `ARC_FORGETTABLE_PAYLOADS` too; when it is unset, a command with forgettable fields is
/// refused.
pub async fn build_with_driver<A: Aggregate>(
    driver: DatabaseDriver,
    database_url: &str,
    projectors: Vec<ProjectorReg>,
    snapshot_policy: Option<SnapshotPolicy>,
) -> Result<EsStack<A>, Box<dyn std::error::Error>> {
    let stores = build_stores(driver, database_url).await?;
    let read_model_store = stores.read_model_store.clone();

    let mut engine = ProjectionEngine::new(stores.projection_event_store);
    for reg in projectors {
        engine.register_projector(reg.projector, read_model_store.clone(), reg.view);
    }
    let engine = Arc::new(engine);

    // Projections always run before dispatch returns, so callers read their own writes.
    // The main bus (empty here; subscribe nothing else to the stack) follows
    // `ARC_EVENT_DELIVERY`.
    let mut projections = InProcessEventBus::new();
    projections
        .subscribe(Box::new(ProjectionEngineHandler::new(engine.clone())))
        .await?;

    let command_bus = apply_snapshot_policy(
        CommandBus::<A>::new(
            stores.command_event_store,
            Box::new(InProcessEventBus::new()),
        )
        .with_before_response(Box::new(projections))
        .with_delivery(Delivery::from_env()?)
        .with_retry_policy(RetryPolicy::from_env()?),
        snapshot_policy,
    );

    Ok(EsStack {
        command_bus,
        read_model_store,
        projection_engine: engine,
    })
}

/// Apply a snapshot policy to a command bus. `None` keeps the bus default,
/// [`SnapshotPolicy::EveryNEvents(5)`]: a snapshot every 5 events. Pass
/// `Some(SnapshotPolicy::Disabled)` to turn snapshots off.
pub fn apply_snapshot_policy<A: Aggregate>(
    command_bus: CommandBus<A>,
    policy: Option<SnapshotPolicy>,
) -> CommandBus<A> {
    match policy {
        Some(p) => command_bus.with_snapshot_policy(p),
        None => command_bus,
    }
}

#[cfg(all(test, any(not(feature = "sqlite"), not(feature = "postgres"))))]
mod backend_tests {
    use super::*;

    #[cfg(not(feature = "sqlite"))]
    #[tokio::test]
    async fn disabled_sqlite_reports_a_feature_error() {
        let error = match build_stores(DatabaseDriver::Sqlite, "unused").await {
            Ok(_) => panic!("disabled SQLite unexpectedly succeeded"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("sqlite"));
    }

    #[cfg(not(feature = "postgres"))]
    #[tokio::test]
    async fn disabled_postgres_reports_a_feature_error() {
        let error = match build_stores(DatabaseDriver::Postgres, "unused").await {
            Ok(_) => panic!("disabled Postgres unexpectedly succeeded"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("postgres"));
    }
}

#[cfg(all(test, feature = "postgres"))]
mod postgres_tests {
    use super::*;
    use serial_test::serial;

    /// Sets process environment variables and restores their previous
    /// values on drop, even when the test panics.
    struct EnvVars(Vec<(&'static str, Option<std::ffi::OsString>)>);
    impl EnvVars {
        fn set(vars: &[(&'static str, &str)]) -> Self {
            let saved = vars
                .iter()
                .map(|(key, value)| {
                    let previous = std::env::var_os(key);
                    std::env::set_var(key, value);
                    (*key, previous)
                })
                .collect();
            Self(saved)
        }
    }
    impl Drop for EnvVars {
        fn drop(&mut self) {
            for (key, previous) in &self.0 {
                match previous {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }

    // Serial: `build_stores` reads `EVENT_INTEGRITY_KEY`, which the signing
    // test below sets for the whole process.
    #[tokio::test]
    #[serial]
    async fn postgres_initializes_storage_schema_when_test_database_is_available() {
        // Postgres integration is exercised only when ARC_POSTGRES_TEST_DATABASE_URL is set (CI sets it).
        let Ok(url) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
            return;
        };
        let stores = build_stores(DatabaseDriver::Postgres, &url).await.unwrap();
        stores
            .command_event_store
            .load_stream("arc_stack_schema_probe", "absent")
            .await
            .unwrap();
        stores
            .command_event_store
            .load_snapshot_for("arc_stack_schema_probe", "absent")
            .await
            .unwrap();
    }

    /// `EVENT_INTEGRITY_KEY` signs events on the Postgres path exactly like
    /// SQLite. Runs in its own schema so a signed chain never meets unsigned
    /// history from other tests.
    #[tokio::test]
    #[serial]
    async fn postgres_signs_events_when_an_integrity_key_is_configured() {
        use arc_core::event::{Event, NewEvent};
        use arc_core::event_store::VersionCheck;
        use sqlx_core::row::Row;
        use sqlx_core::sql_str::AssertSqlSafe;
        use sqlx_postgres::PgPoolOptions;

        let Ok(base) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
            return;
        };
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&base)
            .await
            .unwrap();
        let schema = format!("arc_stack_signing_{}", uuid::Uuid::new_v4().simple());
        sqlx_core::raw_sql::raw_sql(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let separator = if base.contains('?') { '&' } else { '?' };
        let url = format!("{base}{separator}options=-csearch_path%3D{schema}");

        let env = EnvVars::set(&[
            (
                "EVENT_INTEGRITY_KEY",
                "arc-stack-postgres-signing-test-key-0123456789",
            ),
            ("EVENT_INTEGRITY_KEY_ID", "stack-test"),
        ]);
        let stores = build_stores(DatabaseDriver::Postgres, &url).await;
        drop(env);
        let stores = stores.unwrap();

        let event = Event::new(NewEvent {
            aggregate_type: "Signed",
            aggregate_id: "s1",
            sequence: 1,
            event_type: "SignedCreated",
            payload: serde_json::json!({ "n": 1 }),
        })
        .with_audit(arc_core::audit::AuditMetadata::system());
        stores
            .command_event_store
            .append("s1", VersionCheck::New, vec![event])
            .await
            .unwrap();

        let rows = sqlx_core::query::query(AssertSqlSafe(format!(
            "SELECT integrity_signature, integrity_key_id FROM {schema}.events"
        )))
        .fetch_all(&admin)
        .await
        .unwrap();
        sqlx_core::raw_sql::raw_sql(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        let signature: Option<String> = rows[0].get("integrity_signature");
        let key_id: Option<String> = rows[0].get("integrity_key_id");
        assert!(
            signature.is_some_and(|s| !s.is_empty()),
            "event was not signed"
        );
        assert_eq!(key_id.as_deref(), Some("stack-test"));
    }
}
