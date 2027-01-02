//! Arc framework runtime.
//!
//! Holds the reusable web/runtime machinery — Actix middleware, Tera helpers,
//! the event-sourced stack wiring, the websocket transport, and the server
//! bootstrap — behind a builder seam. Applications depend on this crate by
//! version and plug their own aggregate, projectors, and routes in through
//! [`ArcApp::builder`]. No concrete domain type lives here: the runtime is
//! generic over [`arc_core::aggregate::Aggregate`].

use std::any::TypeId;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::{env, fs};

use actix_web::web::{self, ServiceConfig};
use arc_core::aggregate::Aggregate;
use arc_core::command_bus::SnapshotPolicy;
use arc_core::projection::Projector;
use tracing::{debug, error, info};

pub mod helpers {
    pub mod access_log;
    pub mod access_log_config;
    pub mod audit_context;
    pub mod config;
    pub mod csrf;
    pub mod database;
    pub mod es_stack;
    pub mod general;
    pub mod jwt;
    pub mod rate_limit;
    pub mod session;
    pub mod template;
}

pub mod http {
    pub mod middlewares {
        pub mod auth_middleware;
        pub mod idle_timeout_middleware;
        pub mod jwt_middleware;
        pub mod rate_limit_middleware;
        pub mod security_headers;
    }
    pub mod errors;
}

pub mod commands;
mod server;
pub mod ui;
pub mod websocket;

pub use commands::serve::{ProjectionEngines, StoresFuture};
pub use server::{Activation, FlushFailure, Ready, ServerHandle, ServerState, ShutdownReport};
pub use ui::{UiContribution, UiHost, UiRegistry};

/// Shared application state accessible by request handlers via `web::Data`.
#[derive(Debug)]
pub struct AppState {
    pub app_name: Mutex<String>,
}

#[cfg(feature = "postgres")]
pub use arc_stack::es_stack::WriteGuard;
pub use arc_stack::es_stack::{build_stores_with, check_store_settings, SchemaSetup, StoreOptions};
pub use arc_stack::ProjectorReg;

/// Entry point to the framework. Applications register one or more aggregate
/// types, their projectors, and routes, then drive the result with
/// [`ArcAppBuilder::serve`].
pub struct ArcApp;

impl ArcApp {
    pub fn builder() -> ArcAppBuilder {
        let (control, activations) = server::Control::new();
        ArcAppBuilder {
            aggregates: Vec::new(),
            routes: Vec::new(),
            app_data: Vec::new(),
            plugin_names: Vec::new(),
            plugins: Vec::new(),
            ui_host: None,
            ui_contributions: Vec::new(),
            database: None,
            control,
            activations,
            hooks: server::Hooks::default(),
            refuse_writes: Vec::new(),
        }
    }
}

type RoutesFn = dyn Fn(&mut ServiceConfig) + Send + Sync + 'static;
type AppDataFn = dyn Fn(&mut ServiceConfig) + Send + Sync + 'static;
type AggregateBuildFuture =
    Pin<Box<dyn Future<Output = std::io::Result<commands::serve::Built>> + Send + 'static>>;
type AggregateBuildFn = dyn FnOnce(
        Vec<ProjectorReg>,
        Option<SnapshotPolicy>,
        commands::serve::AggregateSetup,
    ) -> AggregateBuildFuture
    + Send
    + 'static;

struct AggregateRegistration {
    type_id: TypeId,
    aggregate_type: &'static str,
    projectors: Vec<ProjectorReg>,
    snapshot_policy: Option<SnapshotPolicy>,
    build: Box<AggregateBuildFn>,
    supplied_stack: bool,
    /// Whether the application builds the stores (a supplied stack has its own too).
    supplied_stores: bool,
    /// Projection names of a supplied stack's engine (its projectors are not
    /// in `projectors`).
    supplied_projections: Vec<String>,
    /// A supplied stack whose command bus has no write refusal.
    supplied_without_refusal: bool,
}

impl AggregateRegistration {
    /// Names of the projections this registration's engine runs.
    pub(crate) fn projection_names(&self) -> Vec<&str> {
        if self.supplied_stack {
            self.supplied_projections
                .iter()
                .map(String::as_str)
                .collect()
        } else {
            self.projectors
                .iter()
                .map(|reg| reg.projector.name())
                .collect()
        }
    }
}

impl AggregateRegistration {
    /// `factory` builds the stores; without one they are Arc's own.
    fn new<A: Aggregate + 'static>(factory: Option<Arc<commands::serve::StoreFactory>>) -> Self {
        Self {
            type_id: TypeId::of::<A>(),
            aggregate_type: A::aggregate_type(),
            projectors: Vec::new(),
            snapshot_policy: None,
            supplied_stack: false,
            supplied_stores: factory.is_some(),
            supplied_projections: Vec::new(),
            supplied_without_refusal: false,
            build: Box::new(|projectors, snapshot_policy, setup| {
                Box::pin(commands::serve::build_aggregate_runtime::<A>(
                    projectors,
                    snapshot_policy,
                    factory,
                    setup,
                ))
            }),
        }
    }
}

/// Application builder holding type-erased registrations for every aggregate
/// served by the process. Each registration produces its own typed
/// `CommandBus<A>` while sharing the configured storage backend.
pub struct ArcAppBuilder {
    aggregates: Vec<AggregateRegistration>,
    routes: Vec<Arc<RoutesFn>>,
    app_data: Vec<Arc<AppDataFn>>,
    plugin_names: Vec<&'static str>,
    plugins: Vec<Arc<dyn ArcPlugin>>,
    ui_host: Option<UiHost>,
    ui_contributions: Vec<UiContribution>,
    database: Option<helpers::config::DatabaseDriver>,
    control: Arc<server::Control>,
    activations: server::Activations,
    hooks: server::Hooks,
    refuse_writes: Vec<commands::serve::WriteCheck>,
}

/// Setup-time inputs shared by installed capability packages.
pub struct PluginSetupContext<'a> {
    pub database_url: &'a str,
    pub project_root: &'a Path,
}

/// Compile-time extension package registered through [`ArcAppBuilder`].
///
/// Plugins remain ordinary Cargo dependencies: registration is explicit,
/// typed, and visible in application code. Implementations may add routes,
/// aggregates, projectors, and other builder-supported capabilities.
#[async_trait::async_trait]
pub trait ArcPlugin: Send + Sync + 'static {
    /// Stable identifier used for collision detection and diagnostics.
    fn name(&self) -> &'static str;

    /// Contribute this package's capabilities to the application builder.
    fn register(&self, builder: ArcAppBuilder) -> ArcAppBuilder;

    /// Run package-owned migrations and idempotent setup work.
    async fn setup(&self, _context: &PluginSetupContext<'_>) -> std::io::Result<()> {
        Ok(())
    }

    /// Refuse to start: [`ArcAppBuilder::serve`] calls it for every plugin, in order, before it
    /// opens a store or a listener. For settings that do not parse and for schema that the
    /// plugin's setup did not create yet; the message says what to do.
    async fn check(&self) -> std::io::Result<()> {
        Ok(())
    }
}

impl ArcAppBuilder {
    /// Pin the database backend the application was created with
    /// (`arc new --database sqlite|postgres` writes this call). [`Self::serve`]
    /// and [`Self::setup_plugins`] then refuse a `DATABASE_URL` /
    /// `DATABASE_DRIVER` that names another backend, before opening anything.
    pub fn database(mut self, driver: helpers::config::DatabaseDriver) -> Self {
        self.database = Some(driver);
        self
    }

    /// Resolve `DATABASE_URL` / `DATABASE_DRIVER` (with `url` replacing
    /// `DATABASE_URL` when given) and check the pinned backend, if any.
    fn resolve_database(
        &self,
        url: Option<&str>,
    ) -> std::io::Result<helpers::config::DatabaseConfig> {
        let driver = env::var("DATABASE_DRIVER").ok();
        let env_url = env::var("DATABASE_URL").ok();
        helpers::config::DatabaseConfig::resolve_pinned(
            driver.as_deref(),
            url.or(env_url.as_deref()),
            self.database,
        )
    }

    /// Register the application's sole browser UI host.
    pub fn register_ui_host(mut self, host: UiHost) -> Self {
        if self.ui_host.is_some() {
            self.ui_contributions
                .push(UiContribution::duplicate_host(host.owner));
        } else {
            self.ui_host = Some(host);
        }
        self
    }

    /// Register namespaced templates and shell metadata from a capability.
    pub fn register_ui(mut self, contribution: UiContribution) -> Self {
        self.ui_contributions.push(contribution);
        self
    }

    /// Validate and build the immutable UI registry without starting a server.
    pub fn build_ui_registry(&self) -> Result<Option<UiRegistry>, ui::UiError> {
        UiRegistry::build(self.ui_host.as_ref(), &self.ui_contributions)
    }
    /// Register a writable aggregate type. Arc creates and injects a distinct
    /// `CommandBus<A>` for every call.
    pub fn register_aggregate<A: Aggregate + 'static>(self) -> Self {
        self.add_aggregate::<A>(AggregateRegistration::new::<A>(None))
    }

    /// [`Self::register_aggregate`] with stores that the application builds, for example with a
    /// PostgreSQL write guard. Projectors, the snapshot policy and `EVENT_BUS=nats` work as with
    /// Arc's own stores. Guide: `docs/server-hooks.md`.
    ///
    /// ```ignore
    /// .register_aggregate_with_stores::<Order>(move |schema| {
    ///     let (url, guard) = (url.clone(), guard.clone());
    ///     Box::pin(async move {
    ///         let options = StoreOptions::new().with_schema(schema).with_write_guard(guard);
    ///         arc_web::build_stores_with(DatabaseDriver::Postgres, &url, options).await
    ///     })
    /// })
    /// ```
    ///
    /// `factory` runs after the startup hooks. Its argument says what to do with the schema; pass it
    /// on, or follow it when you build the stores in another way.
    ///
    /// The stores and `DATABASE_URL` must name the same database: the JWT sessions and the check
    /// that the database exists use `DATABASE_URL`. With `EVENT_BUS=nats`, an event store without
    /// durable publication stops the start.
    pub fn register_aggregate_with_stores<A: Aggregate + 'static>(
        self,
        factory: impl Fn(SchemaSetup) -> StoresFuture + Send + Sync + 'static,
    ) -> Self {
        self.add_aggregate::<A>(AggregateRegistration::new::<A>(Some(Arc::new(factory))))
    }

    fn add_aggregate<A: Aggregate + 'static>(
        mut self,
        registration: AggregateRegistration,
    ) -> Self {
        assert!(
            !self
                .aggregates
                .iter()
                .any(|registration| registration.type_id == TypeId::of::<A>()),
            "aggregate type {} is already registered",
            A::aggregate_type()
        );
        self.aggregates.push(registration);
        self
    }

    /// Register a caller-built stack for this aggregate, sharing its handles
    /// with HTTP handlers. The caller must sync projections at startup
    /// (`stack.projection_engine.sync_all()`). The one exception is
    /// `ARC_PROJECTIONS_REBUILD`: [`Self::serve`] force-rebuilds the stack's
    /// projections it names (or all of them for `all`) before serving. While
    /// serving, the stack's engine also gets the periodic catch-up pass
    /// (`ARC_PROJECTIONS_CATCH_UP_SECS`, catch-up only, never a rebuild), and
    /// its projection names must not repeat another registration's.
    /// Projectors and snapshot policy must be configured when building the stack.
    ///
    /// A supplied stack uses the in-process event bus only. When `EVENT_BUS`
    /// selects anything else (for example `EVENT_BUS=nats`), [`Self::serve`]
    /// fails before binding with an `InvalidInput` error naming the aggregate
    /// and the variable; use [`Self::register_aggregate`] for a NATS deployment.
    ///
    /// The stack and `DATABASE_URL`/`DATABASE_DRIVER` must name the same
    /// database: the server's health check and its JWT session store still
    /// read those variables, not the database the stack was built on.
    pub fn register_aggregate_with_stack<A: Aggregate + 'static>(
        self,
        stack: helpers::es_stack::SharedStack<A>,
    ) -> Self {
        self.add_aggregate::<A>(AggregateRegistration {
            type_id: TypeId::of::<A>(),
            aggregate_type: A::aggregate_type(),
            projectors: Vec::new(),
            snapshot_policy: None,
            supplied_stack: true,
            supplied_stores: true,
            supplied_projections: stack.projection_engine.projection_names(),
            supplied_without_refusal: !stack.command_bus.has_write_refusal(),
            build: Box::new(move |_, _, setup| {
                Box::pin(async move {
                    commands::serve::force_supplied_rebuilds(
                        A::aggregate_type(),
                        &stack.projection_engine,
                        &setup.forced,
                    )
                    .await?;
                    let runtime = commands::serve::BuiltAggregateRuntime::new(
                        stack.command_bus,
                        stack.read_model_store,
                        stack.projection_engine,
                    );
                    Ok((runtime, Vec::new()))
                })
            }),
        })
    }

    /// Register all projectors for the most recently registered aggregate.
    pub fn register_projectors(mut self, projectors: Vec<ProjectorReg>) -> Self {
        self.current_aggregate_mut().projectors.extend(projectors);
        self
    }

    /// Register a single projector for the most recently registered aggregate.
    pub fn register_projector(
        mut self,
        projector: impl Projector + 'static,
        view: impl Into<String>,
    ) -> Self {
        self.current_aggregate_mut()
            .projectors
            .push(ProjectorReg::new(projector, view));
        self
    }

    /// Mount the application's own routes. Framework handlers (static assets,
    /// websocket, health) are exported from this crate for the closure to
    /// reference; the application owns which routes it mounts.
    pub fn register_routes<F>(mut self, f: F) -> Self
    where
        F: Fn(&mut ServiceConfig) + Send + Sync + 'static,
    {
        self.routes.push(Arc::new(f));
        self
    }

    /// Inject shared typed state contributed by an application or plugin.
    pub fn register_data<T>(mut self, data: Arc<T>) -> Self
    where
        T: ?Sized + Send + Sync + 'static,
    {
        let data = web::Data::from(data);
        self.app_data.push(Arc::new(move |cfg| {
            cfg.app_data(data.clone());
        }));
        self
    }

    /// Register a compile-time capability package.
    pub fn register_plugin<P: ArcPlugin>(mut self, plugin: P) -> Self {
        let name = plugin.name();
        assert!(
            !self.plugin_names.contains(&name),
            "plugin {name} is already registered"
        );
        self.plugin_names.push(name);
        let plugin = Arc::new(plugin);
        let mut builder = plugin.register(self);
        builder.plugins.push(plugin);
        builder
    }

    /// Run setup hooks for every registered capability package in order.
    ///
    /// The database named by `context.database_url` and `DATABASE_DRIVER` is
    /// validated first (including the backend pinned with [`Self::database`]);
    /// a disagreement fails before any plugin opens a connection.
    pub async fn setup_plugins(&self, context: &PluginSetupContext<'_>) -> std::io::Result<()> {
        self.resolve_database(Some(context.database_url))?;
        for plugin in &self.plugins {
            plugin.setup(context).await.map_err(|error| {
                std::io::Error::new(
                    error.kind(),
                    format!("plugin {} setup failed: {error}", plugin.name()),
                )
            })?;
        }
        Ok(())
    }

    /// Snapshot policy for the most recently registered aggregate. `None` keeps
    /// the default (a snapshot every 5 events); use
    /// `Some(SnapshotPolicy::Disabled)` to turn snapshots off.
    pub fn snapshot_policy(mut self, policy: Option<SnapshotPolicy>) -> Self {
        self.current_aggregate_mut().snapshot_policy = policy;
        self
    }

    fn current_aggregate_mut(&mut self) -> &mut AggregateRegistration {
        let registration = self.aggregates.last_mut().unwrap_or_else(|| {
            panic!(
                "register_aggregate::<A>() must be called before registering projectors or a snapshot policy"
            )
        });
        assert!(!registration.supplied_stack, "projectors and snapshot policy cannot be configured on a supplied stack; configure them when building it");
        registration
    }

    /// Refuse every command while `refuse` returns `true`: the server goes on serving reads. Several
    /// checks can be added; one that refuses is enough. Guide: `docs/server-hooks.md`.
    ///
    /// A refused command fails with
    /// [`CommandBusError::WritesRefused`](arc_core::command_bus::CommandBusError::WritesRefused),
    /// which [`AppError`](http::errors::AppError) answers with 503. It applies to every aggregate;
    /// one with a supplied stack needs the same check on its own command bus
    /// ([`CommandBus::with_write_refusal`](arc_core::command_bus::CommandBus::with_write_refusal)),
    /// or [`Self::serve`] refuses to start.
    ///
    /// The check runs for every command, so let it read a flag.
    pub fn refuse_writes_when(mut self, refuse: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.refuse_writes.push(Arc::new(refuse));
        self
    }

    /// Open the port without changing the database, and refuse writes until the application calls
    /// [`ServerHandle::activate`]: for a new copy that serves reads while the old one still is the
    /// writer. Guide: `docs/server-hooks.md`.
    ///
    /// The schema is only checked, and a missing table or column stops the start. Projections are
    /// not synced, and the publication relay and the catch-up do not run. Commands fail as with
    /// [`Self::refuse_writes_when`]; recording or revoking a JWT session, external projection
    /// deliveries and rebuilds are refused too, and answered with 503 by Arc's handlers.
    ///
    /// Aggregates of a supplied stack cannot start in standby.
    pub fn start_in_standby(self) -> Self {
        self.control.start_in_standby();
        self
    }

    /// A handle that stops or activates the server from application code ([`ServerHandle::stop`],
    /// [`ServerHandle::activate`]), for example when its writer lock is lost or won. Take it before [`Self::serve`]; every handle is the same one.
    /// Guide: `docs/server-hooks.md`.
    ///
    /// With a handle, `serve` listens for SIGTERM, SIGINT and SIGQUIT itself, also before the port
    /// opens: a signal then cancels the start, and `serve` returns `Ok(())`.
    pub fn server_handle(&self) -> ServerHandle {
        ServerHandle::taken(&self.control)
    }

    /// Run `hook` before Arc opens a database connection or a port, for example to take a writer
    /// lock. Guide: `docs/server-hooks.md`.
    ///
    /// Every setting of Arc is checked before, and the plugins' [`ArcPlugin::check`] runs after.
    /// Several hooks run one after another, in registration order. An error stops the start, and
    /// [`Self::serve`] returns it. A hook that waits is dropped when the server is asked to stop
    /// ([`Self::server_handle`], SIGTERM, SIGINT, SIGQUIT), so it must not block the thread, and
    /// what it holds must be released by dropping it.
    pub fn on_startup<F, Fut>(mut self, hook: F) -> Self
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = std::io::Result<()>> + Send + 'static,
    {
        self.hooks.startup.push(Box::new(|| Box::pin(hook())));
        self
    }

    /// Run `hook` once, when the server answers requests: for example to register this copy with a
    /// load balancer. An HTTP request to this server made from the hook succeeds. Guide:
    /// `docs/server-hooks.md`.
    ///
    /// It never runs when the start fails. An error stops the server the way
    /// [`ServerHandle::stop`] does, and [`Self::serve`] returns it. Several hooks run one after
    /// another, in registration order. A hook that is still running when the server stops is
    /// dropped. Work that goes on for the life of the server belongs in a task of its own.
    pub fn on_ready<F, Fut>(mut self, hook: F) -> Self
    where
        F: FnOnce(Ready) -> Fut + Send + 'static,
        Fut: Future<Output = std::io::Result<()>> + Send + 'static,
    {
        self.hooks
            .ready
            .push(Box::new(|ready| Box::pin(hook(ready))));
        self
    }

    /// Run `hook` once Arc's own work has stopped, for example to release a writer lock. It gets a
    /// report of what did not end in time. Guide: `docs/server-hooks.md`.
    ///
    /// By then the HTTP server, the publication relay and the projection catch-up have ended, the
    /// deliveries are done and the publication acknowledgements are stored.
    ///
    /// It runs on every return of [`Self::serve`] after at least one startup hook succeeded
    /// ([`Self::on_startup`]), or, without startup hooks, after the settings were found valid: also
    /// when the start failed or was cancelled, and after a panic. It does not run when the future of
    /// `serve` is dropped.
    ///
    /// Several hooks run in reverse registration order, each one even when another failed. `serve`
    /// returns the error that stopped the server, or else the first one of a shutdown hook. Arc sets
    /// no time limit for a hook.
    pub fn on_shutdown<F, Fut>(mut self, hook: F) -> Self
    where
        F: FnOnce(ShutdownReport) -> Fut + Send + 'static,
        Fut: Future<Output = std::io::Result<()>> + Send + 'static,
    {
        self.hooks
            .shutdown
            .push(Box::new(|report| Box::pin(hook(report))));
        self
    }

    /// Boot the HTTP server with every registered aggregate and the
    /// application's routes.
    ///
    /// Every setting is checked first: one that does not parse, a `DATABASE_DRIVER` that
    /// disagrees with `DATABASE_URL`, or a backend other than the one pinned
    /// with [`Self::database`], fails before any connection or listener.
    pub async fn serve(self, app_url: String, app_port: u16) -> std::io::Result<()> {
        commands::lifecycle::run(self, app_url, app_port).await
    }
}

/// Verifies database availability for the configured driver. The
/// configuration is resolved first and an invalid one exits with code 1. For
/// file-backed drivers (SQLite) this checks the `DATABASE_URL` file exists and
/// exits with code 1 if missing. Connection-string drivers (Postgres) skip the
/// filesystem check.
pub fn check_database_health() {
    let checked =
        helpers::config::DatabaseConfig::from_env().and_then(|config| check_database_file(&config));
    if let Err(error) = checked {
        error!("{error}");
        std::process::exit(1);
    }
}

/// Whether the database file of a file-backed driver exists.
pub(crate) fn check_database_file(config: &helpers::config::DatabaseConfig) -> std::io::Result<()> {
    info!("Checking database health");
    let driver = config.driver;

    if !driver.is_file_backed() {
        debug!(
            driver = driver.as_str(),
            "Database driver uses a connection string; skipping filesystem check"
        );
        return Ok(());
    }

    // In-memory SQLite has no file to check.
    let Some(database) = config.sqlite_path() else {
        return Ok(());
    };
    if !fs::exists(&database)? {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!(
                "Database file not found at: {}. Please run `cargo run migrate` to create the database",
                database.display()
            ),
        ));
    }
    debug!("Database file found at: {}", database.display());
    Ok(())
}

/// Copies `.env.example` to `.env` when no `.env` file is present.
pub fn check_app_health() {
    info!("Checking app health");
    if !fs::exists(PathBuf::from(".env")).unwrap() {
        info!("Creating .env file from .env.example");
        fs::copy(PathBuf::from(".env.example"), PathBuf::from(".env"))
            .expect("Failed to copy .env.example to .env");
    }
}

/// Fails fast if required environment variables are missing.
pub fn validate_environment() {
    let required_vars = ["APP_URL", "SECRET_KEY", "DATABASE_URL"];
    let mut missing = Vec::new();
    for var in required_vars {
        if env::var(var).is_err() {
            missing.push(var);
        }
    }
    if !missing.is_empty() {
        error!(
            "Missing required environment variables: {}. Check your .env file.",
            missing.join(", ")
        );
        std::process::exit(1);
    }
    debug!("All required environment variables present");
}

/// The server can run in a task of a multi-threaded runtime.
const _: fn(ArcAppBuilder) = |app| {
    fn is_send(_: impl Send) {}
    is_send(app.serve(String::new(), 0));
};

#[cfg(test)]
mod database_pin_tests {
    use super::*;
    use helpers::config::DatabaseDriver;
    use serial_test::serial;

    struct EnvGuard;
    impl EnvGuard {
        fn set(driver: Option<&str>, url: Option<&str>) -> Self {
            for (key, value) in [("DATABASE_DRIVER", driver), ("DATABASE_URL", url)] {
                match value {
                    Some(value) => env::set_var(key, value),
                    None => env::remove_var(key),
                }
            }
            EnvGuard
        }
    }
    impl Drop for EnvGuard {
        fn drop(&mut self) {
            env::remove_var("DATABASE_DRIVER");
            env::remove_var("DATABASE_URL");
            env::remove_var("SECRET_KEY");
        }
    }

    fn context(url: &str) -> PluginSetupContext<'_> {
        PluginSetupContext {
            database_url: url,
            project_root: Path::new("."),
        }
    }

    #[actix_web::test]
    #[serial]
    async fn setup_plugins_refuses_a_url_of_another_backend() {
        let _env = EnvGuard::set(None, None);
        let error = ArcApp::builder()
            .database(DatabaseDriver::Postgres)
            .setup_plugins(&context("database/database.sqlite"))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "this application was created with --database postgres, but DATABASE_URL names a sqlite database"
        );
        let error = ArcApp::builder()
            .database(DatabaseDriver::Sqlite)
            .setup_plugins(&context("postgres://arc@127.0.0.1:1/arc"))
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "this application was created with --database sqlite, but DATABASE_URL names a postgres database"
        );
    }

    #[actix_web::test]
    #[serial]
    async fn setup_plugins_refuses_a_disagreeing_driver_without_a_pin() {
        let _env = EnvGuard::set(Some("postgres"), None);
        let error = ArcApp::builder()
            .setup_plugins(&context("app.sqlite"))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(error
            .to_string()
            .starts_with("DATABASE_DRIVER=postgres does not match"));
        drop(_env);
        let _env = EnvGuard::set(None, None);
        ArcApp::builder()
            .database(DatabaseDriver::Sqlite)
            .setup_plugins(&context("app.sqlite"))
            .await
            .unwrap();
    }

    struct Refuses;

    #[async_trait::async_trait]
    impl ArcPlugin for Refuses {
        fn name(&self) -> &'static str {
            "refuses"
        }
        fn register(&self, builder: ArcAppBuilder) -> ArcAppBuilder {
            builder
        }
        async fn check(&self) -> std::io::Result<()> {
            Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "the table is missing; run `make setup`",
            ))
        }
    }

    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct Nothing;
    struct Nobody;
    impl arc_core::aggregate::Command for Nobody {
        fn aggregate_id(&self) -> &str {
            "nobody"
        }
    }
    #[async_trait::async_trait]
    impl Aggregate for Nothing {
        type Command = Nobody;
        type Event = ();
        type Error = std::fmt::Error;
        fn aggregate_type() -> &'static str {
            "Nothing"
        }
        fn version(&self) -> i64 {
            0
        }
        async fn handle(&self, _: Nobody) -> Result<Vec<arc_core::event::Event>, Self::Error> {
            Ok(Vec::new())
        }
        fn apply(&mut self, _: &arc_core::event::Event) {}
    }

    /// Before the database file: the settings come first, and they are valid here.
    #[actix_web::test]
    #[serial]
    async fn serve_runs_the_checks_of_plugins_first() {
        let _env = EnvGuard::set(None, Some("app-never-created.sqlite"));
        env::set_var("SECRET_KEY", "0123456789abcdef".repeat(4));
        let error = ArcApp::builder()
            .register_plugin(Refuses)
            .register_aggregate::<Nothing>()
            .register_routes(|_| {})
            .serve("127.0.0.1".into(), 0)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        assert_eq!(
            error.to_string(),
            "plugin refuses cannot start: the table is missing; run `make setup`"
        );
        assert!(!Path::new("app-never-created.sqlite").exists());
    }

    #[actix_web::test]
    #[serial]
    async fn serve_refuses_a_pinned_mismatch_before_listening() {
        let _env = EnvGuard::set(Some("sqlite"), Some("app-never-created.sqlite"));
        let error = ArcApp::builder()
            .database(DatabaseDriver::Postgres)
            .serve("127.0.0.1".into(), 0)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "this application was created with --database postgres, but DATABASE_URL names a sqlite database"
        );
        assert!(!Path::new("app-never-created.sqlite").exists());

        let _env = EnvGuard::set(None, None);
        let error = ArcApp::builder()
            .database(DatabaseDriver::Postgres)
            .serve("127.0.0.1".into(), 0)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "this application was created with --database postgres, but DATABASE_URL is not set"
        );
    }
}
