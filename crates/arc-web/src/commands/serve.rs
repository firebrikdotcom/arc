use crate::helpers::config::{DatabaseConfig, DatabaseDriver};
use crate::helpers::es_stack;
use crate::helpers::rate_limit;
use crate::http::middlewares::rate_limit_middleware::GlobalRateLimit;
use crate::websocket::server::WsServer;
use crate::{AggregateRegistration, AppState, ProjectorReg, UiRegistry};
use actix::prelude::*;
use actix_session::storage::CookieSessionStore;
use actix_session::{config::PersistentSession, SessionMiddleware};
use actix_web::cookie::{time::Duration, Key, SameSite};
use actix_web::middleware::{Compress, DefaultHeaders, NormalizePath};
use actix_web::web::ServiceConfig;
use actix_web::{web, App, HttpServer};
use std::env;
use std::io;
use std::sync::Mutex;
use std::time::Duration as StdDuration;
use tracing::{info, warn};

use arc_core::aggregate::Aggregate;
use arc_core::command_bus::{CommandBus, SnapshotPolicy};
use arc_core::delivery::Delivery;
#[cfg(feature = "nats")]
use arc_core::event_bus::TwoLaneEventBus;
use arc_core::event_bus::{EventBus, InProcessEventBus};
use arc_core::projection::{
    ForcedRebuild, ProjectionEngine, ProjectionEngineHandler, ProjectionError, ProjectionResult,
    SyncReport,
};
use arc_core::retry::RetryPolicy;
use arc_core::session::SessionStore;
#[cfg(feature = "nats")]
use arc_es_nats::NatsEventBus;
use arc_es_sqlite::SqliteSessionStore;
use std::sync::Arc;

type RoutesFn = dyn Fn(&mut ServiceConfig) + Send + Sync + 'static;

type AppDataFn = dyn Fn(&mut ServiceConfig) + Send + Sync + 'static;

/// Type-erased Actix application data for one registered aggregate. The
/// captured closure retains the concrete `web::Data<CommandBus<A>>` type so
/// Actix can later satisfy handlers requesting that exact bus.
pub(crate) struct BuiltAggregateRuntime {
    configure: Arc<AppDataFn>,
    projection_engine: Arc<ProjectionEngine>,
    publication_relay: Option<BackgroundTask>,
    projection_catch_up: Option<BackgroundTask>,
    shutdown: Arc<ShutdownFn>,
}

type ShutdownFn = dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync;

/// How long graceful shutdown waits for after-response deliveries.
const DELIVERY_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// A background loop that is aborted when its handle is dropped. The
/// publication relay lives exactly as long as its aggregate runtime (pending
/// entries remain durable if shutdown interrupts a publish before its
/// acknowledgement); `run` stops the projection catch-up loops when the HTTP
/// server stops (an interrupted pass commits nothing partial).
pub(crate) struct BackgroundTask(tokio::task::JoinHandle<()>);

impl Drop for BackgroundTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The application data of all registered aggregates.
fn configure_aggregates(runtimes: &[BuiltAggregateRuntime], cfg: &mut ServiceConfig) {
    let engines = runtimes.iter().map(|r| r.projection_engine.clone());
    cfg.app_data(web::Data::new(ProjectionEngines(engines.collect())));
    for runtime in runtimes {
        runtime.configure(cfg);
    }
}

/// The projections of every aggregate that the application registered, for handlers:
/// `web::Data<arc_web::ProjectionEngines>`.
///
/// Every aggregate has a [`ProjectionEngine`] of its own, and `web::Data<ProjectionEngine>` is only
/// the one of the aggregate that was registered last.
pub struct ProjectionEngines(Vec<Arc<ProjectionEngine>>);

impl ProjectionEngines {
    /// The names of all projections ([`Projector::name`](arc_core::projection::Projector::name)).
    pub fn projection_names(&self) -> Vec<String> {
        self.0
            .iter()
            .flat_map(|engine| engine.projection_names())
            .collect()
    }

    /// [`ProjectionEngine::rebuild_projection`], whichever aggregate the projection belongs to.
    ///
    /// # Errors
    ///
    /// When no projection has this name, with the names that exist, and when the rebuild fails.
    pub async fn rebuild_projection(&self, name: &str) -> ProjectionResult<()> {
        let has_it = |engine: &&Arc<ProjectionEngine>| {
            let mut names = engine.projection_names().into_iter();
            names.any(|registered| registered == name)
        };
        match self.0.iter().find(has_it) {
            Some(engine) => engine.rebuild_projection(name).await,
            None => Err(ProjectionError::other(format!(
                "Projection not found: {name}; registered projections: {}",
                self.projection_names().join(", ")
            ))),
        }
    }
}

/// How projections are brought up to date at startup and while serving.
/// Read once by `run`, before any database connection.
#[derive(Clone, Debug, Default)]
pub(crate) struct ProjectionStartup {
    /// `ARC_PROJECTIONS_REBUILD`.
    pub(crate) forced: ForcedRebuild,
    /// `ARC_PROJECTIONS_CATCH_UP_SECS`; `None` disables the periodic pass.
    pub(crate) catch_up_every: Option<StdDuration>,
}

impl BuiltAggregateRuntime {
    pub(crate) fn new<A: Aggregate + 'static>(
        command_bus: Arc<CommandBus<A>>,
        read_model_store: Arc<dyn arc_core::read_model_store::ReadModelStore>,
        projection_engine: Arc<ProjectionEngine>,
    ) -> Self {
        let shutdown_bus = command_bus.clone();
        let command_bus_data = web::Data::from(command_bus);
        let read_model_store_data = web::Data::from(read_model_store);
        let projection_engine_data = web::Data::from(projection_engine.clone());

        Self {
            projection_engine,
            publication_relay: None,
            projection_catch_up: None,
            // Let queued after-response deliveries finish, then persist buffered
            // publication acknowledgements. Whatever is cut off stays pending (durable)
            // or is lost (in-process, after-response).
            shutdown: Arc::new(move || {
                let bus = shutdown_bus.clone();
                Box::pin(async move {
                    if tokio::time::timeout(DELIVERY_SHUTDOWN_TIMEOUT, bus.wait_for_deliveries())
                        .await
                        .is_err()
                    {
                        warn!(
                            aggregate_type = A::aggregate_type(),
                            "after-response deliveries still running at shutdown"
                        );
                    }
                    if let Err(error) = bus.flush_publications().await {
                        warn!(aggregate_type = A::aggregate_type(), %error,
                            "publication acknowledgements not flushed at shutdown; they will be redelivered");
                    }
                })
            }),
            configure: Arc::new(move |cfg| {
                cfg.app_data(command_bus_data.clone())
                    .app_data(read_model_store_data.clone())
                    .app_data(projection_engine_data.clone());
            }),
        }
    }

    fn configure(&self, cfg: &mut ServiceConfig) {
        (self.configure)(cfg);
    }

    async fn shutdown(&self) {
        (self.shutdown)().await;
    }

    /// Run the periodic catch-up pass for `engine` while this runtime is
    /// served (`None` disables it).
    pub(crate) fn with_projection_catch_up(
        mut self,
        aggregate_type: &'static str,
        engine: Arc<ProjectionEngine>,
        every: Option<StdDuration>,
    ) -> Self {
        self.projection_catch_up =
            every.map(|every| start_projection_catch_up(aggregate_type, engine, every));
        self
    }
}

/// One info line for the sync, one error line per projection or aggregate
/// that could not be brought up to date.
fn log_sync_report(aggregate_type: &str, report: &SyncReport) {
    info!(
        aggregate_type,
        rebuilt = ?report.rebuilt,
        caught_up_events = report.caught_up_events,
        failures = report.failures.len(),
        "Projections synced from event store"
    );
    for failure in &report.failures {
        let (failed_type, failed_id) = failure
            .aggregate
            .as_ref()
            .map_or(("", ""), |(t, id)| (t.as_str(), id.as_str()));
        tracing::error!(
            aggregate_type,
            projection = %failure.projection,
            failed_aggregate_type = failed_type,
            failed_aggregate_id = failed_id,
            error = %failure.error,
            "Projection could not be synced at startup; its read model keeps its last committed state"
        );
    }
}

/// Operator switch: projections to rebuild at startup whatever their
/// checkpoints say (comma-separated names, or `all`).
pub(crate) const PROJECTIONS_REBUILD_ENV: &str = "ARC_PROJECTIONS_REBUILD";

/// Read [`PROJECTIONS_REBUILD_ENV`] and check every name it lists against the
/// projections registered across all aggregates. An unknown name fails
/// startup before any database connection.
pub(crate) fn forced_rebuild_from_env<'a>(
    registered: impl IntoIterator<Item = &'a str>,
) -> io::Result<ForcedRebuild> {
    let forced = env::var(PROJECTIONS_REBUILD_ENV)
        .map(|value| ForcedRebuild::parse(&value))
        .unwrap_or_default();
    let registered: Vec<&str> = registered.into_iter().collect();
    let unknown = forced.unknown(registered.iter().copied());
    if !unknown.is_empty() {
        let mut known = registered;
        known.sort_unstable();
        known.dedup();
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{PROJECTIONS_REBUILD_ENV} names unknown projection(s): {}; registered projections: {} \
                 (or use `all`)",
                unknown.join(", "),
                if known.is_empty() {
                    "none".to_string()
                } else {
                    known.join(", ")
                }
            ),
        ));
    }
    if forced != ForcedRebuild::None {
        warn!(
            selection = ?forced,
            "{PROJECTIONS_REBUILD_ENV} is set: the selected projections are rebuilt at every \
             start until it is removed"
        );
    }
    Ok(forced)
}

/// Seconds between periodic catch-up passes while serving; `0` disables them.
pub(crate) const PROJECTIONS_CATCH_UP_ENV: &str = "ARC_PROJECTIONS_CATCH_UP_SECS";

/// Default for [`PROJECTIONS_CATCH_UP_ENV`]. A pass with nothing pending is
/// one read per projection of its handled event types (through the
/// `event_type` index) joined to its checkpoints, so its cost grows with
/// that projection's events, not with the whole log.
pub(crate) const DEFAULT_CATCH_UP_SECS: u64 = 60;

/// Read [`PROJECTIONS_CATCH_UP_ENV`]: unset or empty means
/// [`DEFAULT_CATCH_UP_SECS`], `0` disables the pass, anything but a whole
/// number of seconds fails startup.
pub(crate) fn catch_up_interval_from_env() -> io::Result<Option<StdDuration>> {
    let value = env::var(PROJECTIONS_CATCH_UP_ENV).unwrap_or_default();
    let value = value.trim();
    let secs = if value.is_empty() {
        DEFAULT_CATCH_UP_SECS
    } else {
        value.parse::<u64>().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{PROJECTIONS_CATCH_UP_ENV} must be a whole number of seconds (0 disables the \
                     periodic projection catch-up), got {value:?}"
                ),
            )
        })?
    };
    Ok((secs > 0).then(|| StdDuration::from_secs(secs)))
}

/// Fail startup when two registrations (or one registration twice) run a
/// projection of the same name: a projection's name is its checkpoint
/// identity, so they would share one marker and one set of checkpoints, and
/// one engine's rebuild would count as the other's.
pub(crate) fn ensure_distinct_projection_names(
    registrations: &[AggregateRegistration],
) -> io::Result<()> {
    let shared = arc_core::projection::find_shared_projection_name(registrations.iter().flat_map(
        |registration| {
            registration
                .projection_names()
                .into_iter()
                .map(|name| (registration.aggregate_type, name))
        },
    ));
    match shared {
        Some(shared) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            shared.to_string(),
        )),
        None => Ok(()),
    }
}

/// Start the periodic catch-up pass for one aggregate's engine. Passes run
/// one after another (a slow pass delays the next instead of overlapping
/// it); an error or a panic in a pass is logged and the next pass runs.
pub(crate) fn start_projection_catch_up(
    aggregate_type: &'static str,
    engine: Arc<ProjectionEngine>,
    every: StdDuration,
) -> BackgroundTask {
    use futures::FutureExt;
    info!(
        aggregate_type,
        every_secs = every.as_secs_f64(),
        "Periodic projection catch-up enabled"
    );
    BackgroundTask(tokio::spawn(async move {
        // The startup sync just caught up: the first pass waits one interval.
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            let pass = std::panic::AssertUnwindSafe(engine.catch_up_all()).catch_unwind();
            match pass.await {
                Ok(Ok(report)) => log_catch_up_report(aggregate_type, &report),
                Ok(Err(error)) => tracing::error!(
                    aggregate_type,
                    error = %error,
                    "Periodic projection catch-up failed; the next pass retries"
                ),
                Err(_) => tracing::error!(
                    aggregate_type,
                    "Periodic projection catch-up panicked; the next pass retries"
                ),
            }
        }
    }))
}

fn log_catch_up_report(aggregate_type: &str, report: &SyncReport) {
    if report.caught_up_events > 0 {
        info!(
            aggregate_type,
            caught_up_events = report.caught_up_events,
            "Periodic projection catch-up applied events that live delivery missed"
        );
    }
    for failure in &report.failures {
        let (failed_type, failed_id) = failure
            .aggregate
            .as_ref()
            .map_or(("", ""), |(t, id)| (t.as_str(), id.as_str()));
        warn!(
            aggregate_type,
            projection = %failure.projection,
            failed_aggregate_type = failed_type,
            failed_aggregate_id = failed_id,
            error = %failure.error,
            "Periodic projection catch-up left a projection or aggregate behind; the next pass \
             retries it"
        );
    }
}

/// Apply [`PROJECTIONS_REBUILD_ENV`] to a caller-supplied stack, whose
/// startup sync is otherwise the caller's: force-rebuild each selected
/// projection of its engine. A failure fails startup.
pub(crate) async fn force_supplied_rebuilds(
    aggregate_type: &str,
    engine: &ProjectionEngine,
    forced: &ForcedRebuild,
) -> io::Result<()> {
    for name in engine
        .projection_names()
        .into_iter()
        .filter(|name| forced.includes(name))
    {
        engine.rebuild_projection(&name).await.map_err(|error| {
            io::Error::other(format!(
                "forced rebuild of projection {name} failed at startup for aggregate \
                 {aggregate_type}: {error}"
            ))
        })?;
        info!(aggregate_type, projection = %name, "Forced projection rebuild finished");
    }
    Ok(())
}

/// Build the typed runtime for one aggregate registration.
pub(crate) async fn build_aggregate_runtime<A: Aggregate + 'static>(
    projectors: Vec<ProjectorReg>,
    snapshot_policy: Option<SnapshotPolicy>,
    startup: ProjectionStartup,
) -> io::Result<BuiltAggregateRuntime> {
    // Validated by `ArcAppBuilder::serve` before any registration is built.
    let database = DatabaseConfig::from_env()?;
    let stores = es_stack::build_stores(database.driver, &database.url)
        .await
        .map_err(|error| io::Error::other(format!("failed to initialize stores: {error}")))?;
    let read_model_store = stores.read_model_store.clone();

    let mut projection_engine = ProjectionEngine::new(stores.projection_event_store);
    for reg in projectors {
        projection_engine.register_projector(reg.projector, read_model_store.clone(), reg.view);
    }
    let projection_engine = Arc::new(projection_engine);

    // Catch up from checkpoints; rebuild only projections never built or
    // built by another projector version (ADR 0006). Both bus modes sync,
    // before the bus is connected: under EVENT_BUS=nats this is what applies
    // a projector version bump and catches up events Benthos dead-lettered.
    // Benthos deliveries that arrive meanwhile are safe: every write is a
    // checkpoint compare-and-set, and a reset refuses to run twice.
    // Projections named in ARC_PROJECTIONS_REBUILD are rebuilt first, at the
    // running version, replacing newer rows (the rollback recovery).
    let report = projection_engine
        .sync_all_with(&startup.forced)
        .await
        .map_err(|error| {
            io::Error::other(format!(
                "projection sync failed at startup for aggregate {}: {error}",
                A::aggregate_type()
            ))
        })?;
    log_sync_report(A::aggregate_type(), &report);

    let event_bus_mode = event_bus_mode();
    let delivery =
        Delivery::from_env().map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let retry_policy = RetryPolicy::from_env()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let event_bus = build_event_bus(&event_bus_mode).await?;
    let mut projections = None;
    if event_bus_mode == EventBusMode::InProcess {
        // Projections run before the response whatever ARC_EVENT_DELIVERY says, so pages
        // rendered right after a write (users_view, the session user, admin lists) read
        // their own writes.
        let mut bus = InProcessEventBus::new();
        bus.subscribe(Box::new(ProjectionEngineHandler::new(
            projection_engine.clone(),
        )))
        .await
        .map_err(|error| {
            io::Error::other(format!("failed to subscribe projection engine: {error}"))
        })?;
        projections = Some(bus);
    } else {
        info!(
            aggregate_type = A::aggregate_type(),
            "EVENT_BUS=nats selected; Benthos owns durable projection and event-handler delivery"
        );
    }

    let mut command_bus = es_stack::apply_snapshot_policy(
        CommandBus::<A>::new(stores.command_event_store, event_bus),
        snapshot_policy,
    )
    .with_delivery(delivery)
    .with_retry_policy(retry_policy)
    // After-response tasks live on the main runtime, which outlives the Actix workers, so
    // shutdown can wait for them.
    .with_delivery_runtime(tokio::runtime::Handle::current());
    if let Some(projections) = projections {
        command_bus = command_bus.with_before_response(Box::new(projections));
    }
    info!(
        aggregate_type = A::aggregate_type(),
        delivery = delivery.as_str(),
        "Event delivery timing"
    );
    let command_bus = if event_bus_mode == EventBusMode::Nats {
        command_bus.with_durable_publication().map_err(|error| {
            io::Error::other(format!("durable event publication is unavailable: {error}"))
        })?
    } else {
        command_bus
    };
    let command_bus = Arc::new(command_bus);
    // In both bus modes: applies events that live delivery skipped (an older
    // instance's VersionAhead skip, a dead-lettered Benthos delivery)
    // without waiting for the aggregate's next event or a restart.
    let mut runtime = BuiltAggregateRuntime::new(
        command_bus.clone(),
        read_model_store,
        projection_engine.clone(),
    )
    .with_projection_catch_up(
        A::aggregate_type(),
        projection_engine,
        startup.catch_up_every,
    );
    if event_bus_mode == EventBusMode::Nats {
        runtime.publication_relay = Some(start_publication_relay(command_bus));
    }
    Ok(runtime)
}

fn start_publication_relay<A: Aggregate + 'static>(
    command_bus: Arc<CommandBus<A>>,
) -> BackgroundTask {
    BackgroundTask(tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            // The first tick is immediate, recovering entries from a previous
            // process even if no new command arrives after restart.
            interval.tick().await;
            let outcome = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                command_bus.relay_pending_publications(100),
            )
            .await;
            match outcome {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => warn!(aggregate_type = A::aggregate_type(), error = ?error,
                    "Event publication remains queued for retry"),
                Err(_) => warn!(
                    aggregate_type = A::aggregate_type(),
                    "Event publication timed out; pending entries will be retried"
                ),
            }
        }
    }))
}

/// Reject a caller-supplied stack unless `EVENT_BUS` selects the in-process bus.
/// Every `arc_stack::es_stack` builder wires an in-process bus, so under another bus
/// the stack's events would never reach it and durable handlers would never run.
pub(crate) fn ensure_supplied_stack_event_bus(aggregate_type: &str) -> io::Result<()> {
    if event_bus_mode() == EventBusMode::InProcess {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!(
            "aggregate {aggregate_type} is registered with register_aggregate_with_stack, \
             which supports only the in-process event bus; unset EVENT_BUS or set \
             EVENT_BUS=inprocess (EVENT_BUS=nats requires register_aggregate::<A>())"
        ),
    ))
}

/// Starts the Actix-Web HTTP server with every registered aggregate.
pub(crate) async fn run(
    database: DatabaseConfig,
    app_url: String,
    app_port: u16,
    registrations: Vec<AggregateRegistration>,
    routes: Vec<Arc<RoutesFn>>,
    plugin_app_data: Vec<Arc<AppDataFn>>,
    ui_registry: Option<Arc<UiRegistry>>,
) -> io::Result<()> {
    // Before any connection: a shared or unknown name, or a bad interval,
    // must not get as far as a sync.
    ensure_distinct_projection_names(&registrations)?;
    let startup = ProjectionStartup {
        forced: forced_rebuild_from_env(
            registrations
                .iter()
                .flat_map(AggregateRegistration::projection_names),
        )?,
        catch_up_every: catch_up_interval_from_env()?,
    };
    let security_headers = crate::http::middlewares::security_headers::SecurityHeaders::from_env()?;
    // A non-secret process marker lets test/operations clients prove they
    // reached the instance they launched, rather than an old listener.
    let instance_id = env::var("ARC_INSTANCE_ID")
        .ok()
        .map(|value| {
            actix_web::http::header::HeaderValue::from_str(&value).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid ARC_INSTANCE_ID response header: {error}"),
                )
            })
        })
        .transpose()?;
    crate::check_database_health();

    let secret_key = Key::from(
        env::var("SECRET_KEY")
            .expect("SECRET_KEY must be set")
            .as_bytes(),
    );

    let app_env = env::var("APP_ENV").unwrap_or_else(|_| "development".to_string());
    let is_production = app_env == "production";

    let browser_session_ttl = crate::helpers::session::browser_session_ttl_seconds()?;
    let session_domain = env::var("SESSION_DOMAIN").ok();

    let same_site_str = env::var("SESSION_SAME_SITE").unwrap_or_else(|_| "Lax".to_string());
    let same_site = match same_site_str.as_str() {
        "Strict" => SameSite::Strict,
        "None" => SameSite::None,
        _ => SameSite::Lax,
    };

    info!(
        environment = app_env,
        secure = is_production,
        same_site = ?same_site,
        domain = ?session_domain,
        "Configuring session middleware"
    );

    if !is_production && app_url == "0.0.0.0" {
        warn!(
            "Running in development mode with 0.0.0.0 - sessions will work across network. \
            Ensure APP_ENV=production for production deployments!"
        );
    }

    let ws_server = WsServer::new().start();

    let login_rate_limiter = rate_limit::create_rate_limiter();
    let global_rate_limiter = rate_limit::create_global_rate_limiter();

    let driver = database.driver;
    info!(driver = driver.as_str(), "Selected database driver");
    if driver == DatabaseDriver::Postgres
        && env::var("ACCESS_LOG_DRIVER").is_ok_and(|value| value == "sqlite")
    {
        warn!(
            "ACCESS_LOG_DRIVER=sqlite keeps the durable access journal in a SQLite file \
             of this server although this application stores everything else in PostgreSQL; \
             ACCESS_LOG_DRIVER=postgres keeps the entries of every server in the database"
        );
    }

    // Check every supplied stack before any registration builds or connects to
    // NATS, so the error does not depend on registration order.
    for registration in &registrations {
        if registration.supplied_stack {
            ensure_supplied_stack_event_bus(registration.aggregate_type)?;
        }
    }
    let mut aggregate_runtimes = Vec::with_capacity(registrations.len());
    for registration in registrations {
        info!(
            aggregate_type = registration.aggregate_type,
            "Registering aggregate runtime"
        );
        aggregate_runtimes.push(
            (registration.build)(
                registration.projectors,
                registration.snapshot_policy,
                startup.clone(),
            )
            .await?,
        );
    }
    // Held here, not by the server's app factory, so the loops stop when the
    // server stops (dropping a handle aborts its loop).
    let projection_catch_ups: Vec<BackgroundTask> = aggregate_runtimes
        .iter_mut()
        .filter_map(|runtime| runtime.projection_catch_up.take())
        .collect();
    let aggregate_runtimes = Arc::new(aggregate_runtimes);

    let access_logger =
        crate::helpers::access_log_config::build_access_logger(|key| env::var(key).ok()).await?;
    let access_logger_data = web::Data::from(access_logger);

    // Server-side JWT session registry, kept in the application's one database.
    let session_store = build_session_store(&database).await?;
    let session_store_data = web::Data::from(session_store);

    let shutdown_runtimes = aggregate_runtimes.clone();
    let served = HttpServer::new(move || {
        let response_defaults = match &instance_id {
            Some(value) => DefaultHeaders::new().add(("X-Arc-Instance-Id", value.clone())),
            None => DefaultHeaders::new(),
        };
        let mut session_middleware =
            SessionMiddleware::builder(CookieSessionStore::default(), secret_key.clone())
                .cookie_name("arc_session".to_string())
                .cookie_http_only(true)
                .cookie_same_site(same_site)
                .session_lifecycle(
                    PersistentSession::default()
                        .session_ttl(Duration::seconds(i64::from(browser_session_ttl))),
                );

        if is_production {
            session_middleware = session_middleware.cookie_secure(true);
        } else {
            session_middleware = session_middleware.cookie_secure(false);
        }

        if let Some(ref domain) = session_domain {
            session_middleware = session_middleware.cookie_domain(Some(domain.clone()));
        }

        let routes = routes.clone();
        let plugin_app_data = plugin_app_data.clone();
        let aggregate_runtimes = aggregate_runtimes.clone();
        let ui_registry = ui_registry.clone();

        App::new()
            .wrap(response_defaults)
            .wrap(tracing_actix_web::TracingLogger::default())
            .wrap(GlobalRateLimit)
            .wrap(Compress::default())
            .wrap(session_middleware.build())
            .wrap(NormalizePath::trim())
            // Outermost: also covers middleware redirects and rate-limit responses.
            .wrap(security_headers.middleware())
            .app_data(web::Data::new(global_rate_limiter.clone()))
            .app_data(web::Data::new(login_rate_limiter.clone()))
            .app_data(web::Data::new(AppState {
                app_name: Mutex::from(env::var("APP_NAME").unwrap_or_else(|_| "".to_string())),
            }))
            .app_data(access_logger_data.clone())
            .app_data(session_store_data.clone())
            .app_data(web::Data::new(ws_server.clone()))
            .configure(move |cfg| {
                if let Some(registry) = &ui_registry {
                    cfg.app_data(web::Data::from(registry.clone()));
                }
                configure_aggregates(&aggregate_runtimes, cfg);
                for register_data in &plugin_app_data {
                    register_data.as_ref()(cfg);
                }
                for register_routes in &routes {
                    register_routes.as_ref()(cfg);
                }
            })
    })
    .bind((app_url, app_port))?
    .run()
    .await;
    drop(projection_catch_ups);

    for runtime in shutdown_runtimes.iter() {
        runtime.shutdown().await;
    }
    served
}

/// The JWT session registry for the resolved backend.
async fn build_session_store(database: &DatabaseConfig) -> io::Result<Arc<dyn SessionStore>> {
    let failed = |error: arc_core::session::SessionStoreError| {
        io::Error::other(format!(
            "failed to initialize the JWT session store: {error}"
        ))
    };
    match database.driver {
        DatabaseDriver::Sqlite => Ok(Arc::new(
            SqliteSessionStore::new(&database.url)
                .await
                .map_err(failed)?,
        )),
        #[cfg(feature = "postgres")]
        DatabaseDriver::Postgres => {
            let store = arc_es_postgres::PostgresSessionStore::new(&database.url)
                .await
                .map_err(failed)?;
            store.initialize_schema().await.map_err(failed)?;
            Ok(Arc::new(store))
        }
        #[cfg(not(feature = "postgres"))]
        DatabaseDriver::Postgres => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "DATABASE_URL is a PostgreSQL URL, but this binary was built without the \
             `postgres` cargo feature",
        )),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EventBusMode {
    InProcess,
    Nats,
}

fn event_bus_mode() -> EventBusMode {
    let event_bus = env::var("EVENT_BUS")
        .unwrap_or_else(|_| "inprocess".to_string())
        .to_ascii_lowercase();

    match event_bus.as_str() {
        "inprocess" => EventBusMode::InProcess,
        "nats" => EventBusMode::Nats,
        other => {
            warn!(
                event_bus = other,
                "Unknown EVENT_BUS value; falling back to inprocess"
            );
            EventBusMode::InProcess
        }
    }
}

async fn build_event_bus(mode: &EventBusMode) -> io::Result<Box<dyn EventBus>> {
    match mode {
        EventBusMode::InProcess => Ok(Box::new(InProcessEventBus::new())),
        EventBusMode::Nats => build_nats_event_bus().await,
    }
}

#[cfg(feature = "nats")]
async fn build_nats_event_bus() -> io::Result<Box<dyn EventBus>> {
    let nats_url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());
    let nats_stream = env::var("NATS_STREAM").unwrap_or_else(|_| "EVENTS".to_string());
    let async_bus = Arc::new(NatsEventBus::new(&nats_url, &nats_stream).await.map_err(
        |error| io::Error::other(format!("failed to initialize NATS event bus: {error}")),
    )?);

    info!(
        nats_url = nats_url,
        nats_stream = nats_stream,
        "Using NATS JetStream event bus"
    );

    Ok(Box::new(TwoLaneEventBus::with_async_bus(async_bus)))
}

#[cfg(not(feature = "nats"))]
async fn build_nats_event_bus() -> io::Result<Box<dyn EventBus>> {
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "EVENT_BUS=nats requires building with the nats cargo feature",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{post, test, App, HttpResponse};
    use arc_core::aggregate::{Aggregate, Command};
    use arc_core::command_bus::CommandContext;
    use arc_core::event::{Event, NewEvent};
    use arc_core::event_store::{EventStore, InMemoryEventStore};
    use arc_core::projection::{ProjectionError, ProjectionResult, Projector};
    use arc_core::read_model_store::{InMemoryReadModelStore, ReadModelStore, Upsert};
    use async_trait::async_trait;
    use serde_json::json;
    use thiserror::Error;

    #[derive(Debug, Error)]
    #[error("command failed")]
    struct AggregateError;

    macro_rules! aggregate {
        ($aggregate:ident, $command:ident, $aggregate_type:literal, $event_type:literal) => {
            #[derive(Default, serde::Serialize, serde::Deserialize)]
            struct $aggregate {
                version: i64,
            }

            #[derive(Clone)]
            struct $command {
                id: String,
            }

            impl Command for $command {
                fn aggregate_id(&self) -> &str {
                    &self.id
                }
            }

            #[async_trait]
            impl Aggregate for $aggregate {
                type Command = $command;
                type Event = ();
                type Error = AggregateError;

                fn aggregate_type() -> &'static str {
                    $aggregate_type
                }

                fn version(&self) -> i64 {
                    self.version
                }

                async fn handle(&self, command: Self::Command) -> Result<Vec<Event>, Self::Error> {
                    Ok(vec![Event::new(NewEvent {
                        aggregate_type: Self::aggregate_type(),
                        aggregate_id: command.id,
                        sequence: self.version + 1,
                        event_type: $event_type,
                        payload: json!({}),
                    })])
                }

                fn apply(&mut self, event: &Event) {
                    self.version = event.sequence;
                }
            }
        };
    }

    aggregate!(ProductAggregate, CreateProduct, "Product", "ProductCreated");
    aggregate!(OrderAggregate, PlaceOrder, "Order", "OrderPlaced");

    #[derive(Clone)]
    struct RecoveryStore {
        inner: InMemoryEventStore,
        pending: Arc<tokio::sync::Mutex<Vec<Event>>>,
    }

    #[async_trait]
    impl EventStore for RecoveryStore {
        async fn append(
            &self,
            id: &str,
            version: arc_core::event_store::VersionCheck,
            events: Vec<Event>,
        ) -> arc_core::event_store::EventStoreResult<()> {
            self.inner.append(id, version, events).await
        }
        async fn load(&self, id: &str) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
            self.inner.load(id).await
        }
        async fn load_from(
            &self,
            id: &str,
            from: i64,
        ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
            self.inner.load_from(id, from).await
        }
        async fn stream_all(
            &self,
            from: i64,
        ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
            self.inner.stream_all(from).await
        }
        async fn get_version(&self, id: &str) -> arc_core::event_store::EventStoreResult<i64> {
            self.inner.get_version(id).await
        }
        async fn pending_publications(
            &self,
            aggregate_type: &str,
            limit: usize,
        ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
            Ok(self
                .pending
                .lock()
                .await
                .iter()
                .filter(|e| e.aggregate_type == aggregate_type)
                .take(limit)
                .cloned()
                .collect())
        }
        async fn acknowledge_publication(
            &self,
            id: uuid::Uuid,
        ) -> arc_core::event_store::EventStoreResult<()> {
            self.pending
                .lock()
                .await
                .retain(|event| event.event_id != id);
            Ok(())
        }
    }

    struct RecoveringBus {
        attempts: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl EventBus for RecoveringBus {
        async fn publish(&self, _: Vec<Event>) -> arc_core::event_bus::EventBusResult<()> {
            if self
                .attempts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                == 0
            {
                Err(arc_core::event_bus::EventBusError::other(
                    "broker unavailable",
                ))
            } else {
                Ok(())
            }
        }
        async fn subscribe(
            &mut self,
            _: Box<dyn arc_core::event_bus::EventHandler>,
        ) -> arc_core::event_bus::EventBusResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn runtime_relay_recovers_without_new_commands_and_stops_on_drop() {
        let event = Event::new(NewEvent {
            aggregate_type: "Product",
            aggregate_id: "recovery",
            sequence: 1,
            event_type: "ProductCreated",
            payload: json!({}),
        });
        let store = RecoveryStore {
            inner: InMemoryEventStore::new(),
            pending: Arc::new(tokio::sync::Mutex::new(vec![event])),
        };
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let command_bus = Arc::new(CommandBus::<ProductAggregate>::new(
            Box::new(store.clone()),
            Box::new(RecoveringBus {
                attempts: attempts.clone(),
            }),
        ));
        let weak_bus = Arc::downgrade(&command_bus);
        let relay = start_publication_relay(command_bus.clone());
        drop(command_bus);
        tokio::time::timeout(std::time::Duration::from_secs(4), async {
            while !store.pending.lock().await.is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("runtime must retry queued work without a new dispatch");
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
        drop(relay);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while weak_bus.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping runtime must release its relay task");
    }

    struct RecordingProjector {
        event_type: &'static str,
        table: &'static str,
    }

    #[async_trait]
    impl Projector for RecordingProjector {
        fn name(&self) -> &str {
            self.table
        }

        fn handles(&self) -> Vec<String> {
            vec![self.event_type.to_string()]
        }

        async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
            store
                .upsert(Upsert::new(
                    self.table,
                    &event.aggregate_id,
                    json!({
                        "id": event.aggregate_id.clone(),
                        "version": event.sequence,
                    }),
                ))
                .await
                .map_err(|error| ProjectionError::other(error.to_string()))
        }
    }

    async fn runtime<A: Aggregate + 'static>(
        event_store: InMemoryEventStore,
        read_model_store: Arc<InMemoryReadModelStore>,
        event_type: &'static str,
        table: &'static str,
    ) -> BuiltAggregateRuntime {
        let mut engine = ProjectionEngine::new(Box::new(event_store.clone()));
        engine.register_projector(
            Box::new(RecordingProjector { event_type, table }),
            read_model_store.clone(),
            table,
        );
        let engine = Arc::new(engine);
        let mut bus = InProcessEventBus::new();
        bus.subscribe(Box::new(ProjectionEngineHandler::new(engine.clone())))
            .await
            .unwrap();
        let command_bus = CommandBus::<A>::new(Box::new(event_store), Box::new(bus));
        BuiltAggregateRuntime::new(Arc::new(command_bus), read_model_store, engine)
    }

    /// A newer projector rebuilt `products_view` (marker at version 2) and
    /// then this version-1 instance was started: in-process commands must
    /// still succeed, and `ARC_PROJECTIONS_REBUILD` recovers the projection.
    #[tokio::test]
    #[serial_test::serial]
    async fn a_newer_projection_does_not_fail_commands_and_the_switch_rebuilds_it() {
        use arc_core::read_model_store::{
            CheckpointKey, ProjectionReset, ReadModelBatch, ResetCondition,
        };
        let event_store = InMemoryEventStore::new();
        let read_models = Arc::new(InMemoryReadModelStore::new());
        read_models
            .commit_batch(ReadModelBatch {
                reset: Some(ProjectionReset {
                    projection: "products_view".into(),
                    table: "products_view".into(),
                    version: 2,
                    condition: ResetCondition::Always,
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut engine = ProjectionEngine::new(Box::new(event_store.clone()));
        engine.register_projector(
            Box::new(RecordingProjector {
                event_type: "ProductCreated",
                table: "products_view",
            }),
            read_models.clone(),
            "products_view",
        );
        let engine = Arc::new(engine);
        let mut bus = InProcessEventBus::new();
        bus.subscribe(Box::new(ProjectionEngineHandler::new(engine.clone())))
            .await
            .unwrap();
        let commands =
            CommandBus::<ProductAggregate>::new(Box::new(event_store.clone()), Box::new(bus));

        commands
            .dispatch(
                CreateProduct { id: "p1".into() },
                CommandContext::for_actor("test"),
            )
            .await
            .expect("the event is stored, so the command must succeed");
        assert_eq!(
            event_store
                .load_stream("Product", "p1")
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(read_models
            .get("products_view", "p1")
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            read_models
                .checkpoint(&CheckpointKey::new("products_view", "Product", "p1"))
                .await
                .unwrap(),
            None
        );

        std::env::set_var(PROJECTIONS_REBUILD_ENV, " products_view ");
        let forced = forced_rebuild_from_env(["products_view"]);
        std::env::remove_var(PROJECTIONS_REBUILD_ENV);
        let report = engine.sync_all_with(&forced.unwrap()).await.unwrap();
        assert_eq!(report.rebuilt, vec!["products_view".to_string()]);
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        assert!(read_models
            .get("products_view", "p1")
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            read_models
                .checkpoint_versions("products_view")
                .await
                .unwrap(),
            Some((1, 1))
        );

        commands
            .dispatch(
                CreateProduct { id: "p2".into() },
                CommandContext::for_actor("test"),
            )
            .await
            .unwrap();
        assert!(read_models
            .get("products_view", "p2")
            .await
            .unwrap()
            .is_some());
    }

    #[actix_web::test]
    #[serial_test::serial]
    async fn an_unknown_projection_in_the_rebuild_switch_fails_startup() {
        std::env::set_var("DATABASE_DRIVER", "sqlite");
        std::env::set_var("DATABASE_URL", "rebuild-switch-never-created.sqlite");
        std::env::set_var(PROJECTIONS_REBUILD_ENV, "products_view,Nope");
        let error = crate::ArcApp::builder()
            .register_aggregate::<ProductAggregate>()
            .register_projector(
                RecordingProjector {
                    event_type: "ProductCreated",
                    table: "products_view",
                },
                "products_view",
            )
            .register_routes(|_| {})
            .serve("127.0.0.1".into(), 0)
            .await
            .unwrap_err();
        for key in ["DATABASE_DRIVER", "DATABASE_URL", PROJECTIONS_REBUILD_ENV] {
            std::env::remove_var(key);
        }
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "ARC_PROJECTIONS_REBUILD names unknown projection(s): Nope; registered projections: \
             products_view (or use `all`)"
        );
        assert!(!std::path::Path::new("rebuild-switch-never-created.sqlite").exists());

        for value in ["", " , ", "all", "products_view"] {
            std::env::set_var(PROJECTIONS_REBUILD_ENV, value);
            let parsed = forced_rebuild_from_env(["products_view"]);
            std::env::remove_var(PROJECTIONS_REBUILD_ENV);
            parsed.unwrap_or_else(|error| panic!("{value:?}: {error}"));
        }
    }

    /// `RecordingProjector` at another projector version.
    struct Versioned(RecordingProjector, i64);

    #[async_trait]
    impl Projector for Versioned {
        fn name(&self) -> &str {
            self.0.name()
        }
        fn handles(&self) -> Vec<String> {
            self.0.handles()
        }
        fn version(&self) -> i64 {
            self.1
        }
        async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
            self.0.apply(event, store).await
        }
    }

    fn products_engine(
        event_store: Box<dyn EventStore>,
        read_models: Arc<InMemoryReadModelStore>,
        version: i64,
    ) -> Arc<ProjectionEngine> {
        let mut engine = ProjectionEngine::new(event_store);
        engine.register_projector(
            Box::new(Versioned(
                RecordingProjector {
                    event_type: "ProductCreated",
                    table: "products_view",
                },
                version,
            )),
            read_models,
            "products_view",
        );
        Arc::new(engine)
    }

    async fn wait_for_row(read_models: &InMemoryReadModelStore, id: &str) -> bool {
        tokio::time::timeout(StdDuration::from_secs(3), async {
            while read_models
                .get("products_view", id)
                .await
                .unwrap()
                .is_none()
            {
                tokio::time::sleep(StdDuration::from_millis(5)).await;
            }
        })
        .await
        .is_ok()
    }

    /// Rolling deploy: an up-to-date (version 2) instance built
    /// `products_view`; an older (version 1) instance takes a command and
    /// skips its event in-process. The up-to-date instance's periodic pass
    /// applies it without a restart or another event; dropping the handle
    /// stops the loop.
    #[tokio::test]
    #[serial_test::serial]
    async fn the_periodic_catch_up_applies_a_skipped_event_without_a_restart() {
        let event_store = InMemoryEventStore::new();
        let read_models = Arc::new(InMemoryReadModelStore::new());
        let newer = products_engine(Box::new(event_store.clone()), read_models.clone(), 2);
        newer.sync_all().await.unwrap();

        let older = products_engine(Box::new(event_store.clone()), read_models.clone(), 1);
        let mut bus = InProcessEventBus::new();
        bus.subscribe(Box::new(ProjectionEngineHandler::new(older)))
            .await
            .unwrap();
        CommandBus::<ProductAggregate>::new(Box::new(event_store.clone()), Box::new(bus))
            .dispatch(
                CreateProduct { id: "p1".into() },
                CommandContext::for_actor("test"),
            )
            .await
            .expect("the older instance skips the event, the command succeeds");
        assert!(read_models
            .get("products_view", "p1")
            .await
            .unwrap()
            .is_none());

        let weak = Arc::downgrade(&newer);
        let task = start_projection_catch_up("Product", newer, StdDuration::from_millis(20));
        assert!(
            wait_for_row(&read_models, "p1").await,
            "the periodic pass must apply the skipped event"
        );
        drop(task);
        tokio::time::timeout(StdDuration::from_secs(1), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping the handle must stop the catch-up loop");
    }

    /// An event store whose projection reads fail while `failing` is set.
    #[derive(Clone)]
    struct FlakyStore {
        inner: InMemoryEventStore,
        failing: Arc<std::sync::atomic::AtomicBool>,
        reads: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl EventStore for FlakyStore {
        async fn append(
            &self,
            id: &str,
            version: arc_core::event_store::VersionCheck,
            events: Vec<Event>,
        ) -> arc_core::event_store::EventStoreResult<()> {
            self.inner.append(id, version, events).await
        }
        async fn load(&self, id: &str) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
            self.inner.load(id).await
        }
        async fn load_from(
            &self,
            id: &str,
            from: i64,
        ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
            self.inner.load_from(id, from).await
        }
        async fn stream_all(
            &self,
            from: i64,
        ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
            self.inner.stream_all(from).await
        }
        async fn stream_for_projection(
            &self,
            event_types: &[String],
            read: arc_core::event_store::ProjectionRead<'_>,
        ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
            use std::sync::atomic::Ordering;
            self.reads.fetch_add(1, Ordering::SeqCst);
            if self.failing.load(Ordering::SeqCst) {
                return Err(arc_core::event_store::EventStoreError::database(
                    "database is locked",
                ));
            }
            self.inner.stream_for_projection(event_types, read).await
        }
        async fn get_version(&self, id: &str) -> arc_core::event_store::EventStoreResult<i64> {
            self.inner.get_version(id).await
        }
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// A pass whose read fails is logged at error level, the loop goes on,
    /// and the next pass applies the pending event.
    #[tokio::test]
    #[serial_test::serial]
    async fn a_failing_catch_up_pass_is_logged_and_the_next_one_runs() {
        use std::sync::atomic::Ordering;
        let store = FlakyStore {
            inner: InMemoryEventStore::new(),
            failing: Arc::default(),
            reads: Arc::default(),
        };
        let read_models = Arc::new(InMemoryReadModelStore::new());
        let engine = products_engine(Box::new(store.clone()), read_models.clone(), 1);
        engine.sync_all().await.unwrap();
        // Stored by a command whose bus has no projection subscribed, as when
        // live delivery missed the event.
        CommandBus::<ProductAggregate>::new(
            Box::new(store.clone()),
            Box::new(InProcessEventBus::new()),
        )
        .dispatch(
            CreateProduct { id: "p1".into() },
            CommandContext::for_actor("test"),
        )
        .await
        .unwrap();
        store.failing.store(true, Ordering::SeqCst);
        let reads_before = store.reads.load(Ordering::SeqCst);

        let logs = Captured::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let _task = start_projection_catch_up("Product", engine, StdDuration::from_millis(20));
        tokio::time::timeout(StdDuration::from_secs(3), async {
            while store.reads.load(Ordering::SeqCst) < reads_before + 2 {
                tokio::time::sleep(StdDuration::from_millis(5)).await;
            }
        })
        .await
        .expect("the loop must go on after a failed pass");
        assert!(read_models
            .get("products_view", "p1")
            .await
            .unwrap()
            .is_none());
        store.failing.store(false, Ordering::SeqCst);
        assert!(
            wait_for_row(&read_models, "p1").await,
            "a later pass must apply the event"
        );

        // The pass logs after its commit, which made the row visible.
        let text = || String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let _ = tokio::time::timeout(StdDuration::from_secs(3), async {
            while !text().contains("caught_up_events=1") {
                tokio::time::sleep(StdDuration::from_millis(5)).await;
            }
        })
        .await;
        let text = text();
        assert!(
            text.contains("ERROR") && text.contains("Periodic projection catch-up failed"),
            "{text}"
        );
        assert!(text.contains("database is locked"), "{text}");
        assert!(
            text.contains("Periodic projection catch-up applied events")
                && text.contains("caught_up_events=1"),
            "{text}"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn the_catch_up_interval_defaults_to_a_minute_and_zero_disables_it() {
        let parse = |value: Option<&str>| {
            match value {
                Some(value) => std::env::set_var(PROJECTIONS_CATCH_UP_ENV, value),
                None => std::env::remove_var(PROJECTIONS_CATCH_UP_ENV),
            }
            let parsed = catch_up_interval_from_env();
            std::env::remove_var(PROJECTIONS_CATCH_UP_ENV);
            parsed
        };
        assert_eq!(parse(None).unwrap(), Some(StdDuration::from_secs(60)));
        assert_eq!(parse(Some("")).unwrap(), Some(StdDuration::from_secs(60)));
        assert_eq!(
            parse(Some(" 15 ")).unwrap(),
            Some(StdDuration::from_secs(15))
        );
        assert_eq!(parse(Some("0")).unwrap(), None);
        for bad in ["-1", "1.5", "60s", "soon"] {
            let error = parse(Some(bad)).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{bad}");
            assert!(
                error.to_string().contains(PROJECTIONS_CATCH_UP_ENV),
                "{error}"
            );
        }
    }

    /// `0` starts no loop: a pending event stays pending.
    #[tokio::test]
    async fn a_disabled_catch_up_starts_no_loop() {
        let event_store = InMemoryEventStore::new();
        let read_models = Arc::new(InMemoryReadModelStore::new());
        let engine = products_engine(Box::new(event_store.clone()), read_models.clone(), 1);
        let runtime = runtime::<ProductAggregate>(
            event_store,
            read_models,
            "ProductCreated",
            "products_view",
        )
        .await
        .with_projection_catch_up("Product", engine.clone(), None);
        assert!(runtime.projection_catch_up.is_none());
        assert_eq!(Arc::strong_count(&engine), 1, "no loop holds the engine");
        let runtime = runtime.with_projection_catch_up(
            "Product",
            engine.clone(),
            Some(StdDuration::from_secs(60)),
        );
        assert!(runtime.projection_catch_up.is_some());
    }

    #[actix_web::test]
    #[serial_test::serial]
    async fn a_bad_catch_up_interval_fails_startup_before_any_connection() {
        std::env::set_var("DATABASE_DRIVER", "sqlite");
        std::env::set_var("DATABASE_URL", "catch-up-interval-never-created.sqlite");
        std::env::set_var(PROJECTIONS_CATCH_UP_ENV, "soon");
        let error = crate::ArcApp::builder()
            .register_aggregate::<ProductAggregate>()
            .register_routes(|_| {})
            .serve("127.0.0.1".into(), 0)
            .await
            .unwrap_err();
        for key in ["DATABASE_DRIVER", "DATABASE_URL", PROJECTIONS_CATCH_UP_ENV] {
            std::env::remove_var(key);
        }
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(
            error.to_string().contains(PROJECTIONS_CATCH_UP_ENV),
            "{error}"
        );
        assert!(!std::path::Path::new("catch-up-interval-never-created.sqlite").exists());
    }

    /// Two registrations whose projectors share a name would share one
    /// marker and one set of checkpoints: startup fails before any
    /// connection, naming the projection and both aggregates.
    #[actix_web::test]
    #[serial_test::serial]
    async fn two_registrations_sharing_a_projection_name_fail_startup() {
        std::env::set_var("DATABASE_DRIVER", "sqlite");
        std::env::set_var("DATABASE_URL", "shared-projection-never-created.sqlite");
        let shared = || RecordingProjector {
            event_type: "ProductCreated",
            table: "catalog_view",
        };
        let error = crate::ArcApp::builder()
            .register_aggregate::<ProductAggregate>()
            .register_projector(shared(), "catalog_view")
            .register_aggregate::<OrderAggregate>()
            .register_projector(
                RecordingProjector {
                    event_type: "OrderPlaced",
                    table: "orders_view",
                },
                "orders_view",
            )
            .register_projector(shared(), "catalog_view")
            .register_routes(|_| {})
            .serve("127.0.0.1".into(), 0)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "projection catalog_view is registered by aggregates Product and Order; a \
             projection's name is its checkpoint identity, so each registration needs \
             projectors with their own names"
        );

        // A supplied stack's engine counts too.
        let event_store = InMemoryEventStore::new();
        let read_models = Arc::new(InMemoryReadModelStore::new());
        let runtime_engine = products_engine(Box::new(event_store.clone()), read_models.clone(), 1);
        let stack = arc_stack::es_stack::SharedStack {
            command_bus: Arc::new(CommandBus::<OrderAggregate>::new(
                Box::new(event_store),
                Box::new(InProcessEventBus::new()),
            )),
            read_model_store: read_models,
            projection_engine: runtime_engine,
        };
        let error = crate::ArcApp::builder()
            .register_aggregate::<ProductAggregate>()
            .register_projector(
                RecordingProjector {
                    event_type: "ProductCreated",
                    table: "products_view",
                },
                "products_view",
            )
            .register_aggregate_with_stack(stack)
            .register_routes(|_| {})
            .serve("127.0.0.1".into(), 0)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(
            error.to_string().starts_with(
                "projection products_view is registered by aggregates Product and Order;"
            ),
            "{error}"
        );

        // One registration naming it twice is named as such.
        let error = crate::ArcApp::builder()
            .register_aggregate::<ProductAggregate>()
            .register_projector(shared(), "catalog_view")
            .register_projector(shared(), "catalog_view")
            .register_routes(|_| {})
            .serve("127.0.0.1".into(), 0)
            .await
            .unwrap_err();
        for key in ["DATABASE_DRIVER", "DATABASE_URL"] {
            std::env::remove_var(key);
        }
        assert!(
            error
                .to_string()
                .starts_with("projection catalog_view is registered twice by aggregate Product;"),
            "{error}"
        );
        assert!(!std::path::Path::new("shared-projection-never-created.sqlite").exists());
    }

    #[post("/products")]
    async fn create_product(bus: web::Data<CommandBus<ProductAggregate>>) -> HttpResponse {
        bus.dispatch(
            CreateProduct {
                id: "shared-id".to_string(),
            },
            CommandContext::for_actor("test"),
        )
        .await
        .unwrap();
        HttpResponse::Created().finish()
    }

    #[post("/orders")]
    async fn place_order(bus: web::Data<CommandBus<OrderAggregate>>) -> HttpResponse {
        bus.dispatch(
            PlaceOrder {
                id: "shared-id".to_string(),
            },
            CommandContext::for_actor("test"),
        )
        .await
        .unwrap();
        HttpResponse::Created().finish()
    }

    #[actix_web::test]
    async fn injects_two_typed_command_buses_and_keeps_streams_separate() {
        let event_store = InMemoryEventStore::new();
        let read_model_store = Arc::new(InMemoryReadModelStore::new());
        let products = runtime::<ProductAggregate>(
            event_store.clone(),
            read_model_store.clone(),
            "ProductCreated",
            "products_view",
        )
        .await;
        let orders = runtime::<OrderAggregate>(
            event_store.clone(),
            read_model_store.clone(),
            "OrderPlaced",
            "orders_view",
        )
        .await;

        let app = test::init_service(App::new().configure(move |cfg| {
            products.configure(cfg);
            orders.configure(cfg);
            cfg.service(create_product).service(place_order);
        }))
        .await;

        let product_response = test::call_service(
            &app,
            test::TestRequest::post().uri("/products").to_request(),
        )
        .await;
        let order_response =
            test::call_service(&app, test::TestRequest::post().uri("/orders").to_request()).await;
        assert!(product_response.status().is_success());
        assert!(order_response.status().is_success());

        assert_eq!(
            event_store
                .load_stream("Product", "shared-id")
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            event_store
                .load_stream("Order", "shared-id")
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(read_model_store
            .get("products_view", "shared-id")
            .await
            .unwrap()
            .is_some());
        assert!(read_model_store
            .get("orders_view", "shared-id")
            .await
            .unwrap()
            .is_some());
    }

    #[post("/rebuild/{projection}")]
    async fn rebuild(
        projection: web::Path<String>,
        engines: web::Data<crate::ProjectionEngines>,
    ) -> HttpResponse {
        match engines.rebuild_projection(&projection).await {
            Ok(()) => HttpResponse::Ok().finish(),
            Err(error) => HttpResponse::NotFound().body(error.to_string()),
        }
    }

    /// `web::Data<ProjectionEngine>` is only the engine of the last aggregate.
    #[actix_web::test]
    async fn a_handler_reaches_the_projections_of_every_aggregate() {
        let event_store = InMemoryEventStore::new();
        let read_models = Arc::new(InMemoryReadModelStore::new());
        let (events, models) = (event_store.clone(), read_models.clone());
        let products =
            runtime::<ProductAggregate>(events, models, "ProductCreated", "products_view").await;
        let (events, models) = (event_store, read_models.clone());
        let orders = runtime::<OrderAggregate>(events, models, "OrderPlaced", "orders_view").await;
        let runtimes = vec![products, orders];
        let app = test::init_service(App::new().configure(move |cfg| {
            configure_aggregates(&runtimes, cfg);
            cfg.service(create_product)
                .service(place_order)
                .service(rebuild);
        }))
        .await;
        let post = async |uri: &str| {
            test::call_service(&app, test::TestRequest::post().uri(uri).to_request()).await
        };
        for (create, view) in [("/products", "products_view"), ("/orders", "orders_view")] {
            assert!(post(create).await.status().is_success());
            read_models.truncate(view).await.unwrap();
            assert!(post(&format!("/rebuild/{view}"))
                .await
                .status()
                .is_success());
            let row = read_models.get(view, "shared-id").await.unwrap();
            assert!(row.is_some(), "{view}");
        }
        let unknown = test::read_body(post("/rebuild/products").await).await;
        assert_eq!(
            unknown,
            "Projection error: Projection not found: products; registered projections: \
             products_view, orders_view"
        );
    }

    // ---- build_session_store ----

    fn jwt_record(expires_at_us: i64) -> arc_core::session::SessionRecord {
        arc_core::session::SessionRecord {
            jti: uuid::Uuid::new_v4(),
            actor_id: format!("actor-{}", uuid::Uuid::new_v4().simple()),
            created_at_us: 1,
            expires_at_us,
            revoked_at_us: None,
        }
    }

    #[tokio::test]
    async fn session_store_sqlite_is_backed_by_the_configured_file() {
        use diesel::connection::SimpleConnection;
        use diesel::{Connection, SqliteConnection};

        let dir = std::env::temp_dir().join(format!(
            "arc-serve-session-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("app.sqlite");
        let url = path.to_string_lossy().into_owned();

        // The SQLite store uses the migration-owned jwt_sessions table. arc-web
        // embeds no migrations, so create it with the same DDL as
        // migrations/2026-04-26-000002_create_jwt_sessions/up.sql. The DDL is
        // inline because a packaged crate cannot read files outside itself.
        {
            let mut conn = SqliteConnection::establish(&url).unwrap();
            conn.batch_execute(
                "CREATE TABLE jwt_sessions (
                    jti TEXT NOT NULL PRIMARY KEY,
                    actor_id TEXT NOT NULL,
                    created_at_us BIGINT NOT NULL,
                    expires_at_us BIGINT NOT NULL,
                    revoked_at_us BIGINT
                );
                CREATE INDEX idx_jwt_sessions_actor_id ON jwt_sessions(actor_id);
                CREATE INDEX idx_jwt_sessions_expires_at ON jwt_sessions(expires_at_us);",
            )
            .unwrap();
        }

        let database = DatabaseConfig::resolve(Some("sqlite"), Some(&url)).unwrap();
        assert_eq!(database.driver, DatabaseDriver::Sqlite);
        let store = build_session_store(&database).await.unwrap();
        let record = jwt_record(10);
        store.record_session(record.clone()).await.unwrap();
        assert!(store.is_valid(record.jti, 2).await.unwrap());

        // A second store opened on the same file sees the row, so the
        // registry lives in that file.
        let reopened = build_session_store(&database).await.unwrap();
        reopened.revoke(record.jti, 3).await.unwrap();
        assert!(!store.is_valid(record.jti, 4).await.unwrap());
        drop((store, reopened));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "postgres")]
    mod session_store_postgres {
        use super::*;
        use sqlx_core::row::Row;
        use sqlx_core::sql_str::AssertSqlSafe;
        use sqlx_postgres::PgPoolOptions;

        /// A fresh schema that is dropped (CASCADE) when the guard goes out of
        /// scope, including when an assertion panics.
        struct Schema {
            base: String,
            name: String,
        }

        impl Schema {
            async fn create(base: &str) -> Self {
                let admin = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(base)
                    .await
                    .unwrap();
                let name = format!("arc_serve_session_{}", uuid::Uuid::new_v4().simple());
                sqlx_core::raw_sql::raw_sql(AssertSqlSafe(format!("CREATE SCHEMA {name}")))
                    .execute(&admin)
                    .await
                    .unwrap();
                admin.close().await;
                Self {
                    base: base.to_string(),
                    name,
                }
            }

            /// The base URL confined to this schema through `search_path`.
            fn url(&self) -> String {
                let separator = if self.base.contains('?') { '&' } else { '?' };
                format!(
                    "{}{separator}options=-csearch_path%3D{}",
                    self.base, self.name
                )
            }

            async fn jwt_sessions_exists(&self, in_schema: &str) -> bool {
                let admin = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&self.base)
                    .await
                    .unwrap();
                let row = sqlx_core::query::query(
                    "SELECT count(*) FROM information_schema.tables \
                     WHERE table_schema = $1 AND table_name = 'jwt_sessions'",
                )
                .bind(in_schema.to_string())
                .fetch_one(&admin)
                .await
                .unwrap();
                admin.close().await;
                row.get::<i64, _>(0) == 1
            }
        }

        impl Drop for Schema {
            fn drop(&mut self) {
                let base = self.base.clone();
                let name = self.name.clone();
                // Drop can run while a test runtime is active or unwinding, so
                // clean up on a separate thread with its own runtime.
                let _ = std::thread::spawn(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(async {
                            let admin = PgPoolOptions::new()
                                .max_connections(1)
                                .connect(&base)
                                .await
                                .unwrap();
                            sqlx_core::raw_sql::raw_sql(AssertSqlSafe(format!(
                                "DROP SCHEMA IF EXISTS {name} CASCADE"
                            )))
                            .execute(&admin)
                            .await
                            .unwrap();
                            admin.close().await;
                        });
                })
                .join();
            }
        }

        fn test_url() -> Option<String> {
            std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn session_store_postgres_creates_and_uses_jwt_sessions() {
            let Some(base) = test_url() else { return };
            let schema = Schema::create(&base).await;
            let database = DatabaseConfig::resolve(Some("postgres"), Some(&schema.url())).unwrap();
            assert_eq!(database.driver, DatabaseDriver::Postgres);

            let store = build_session_store(&database).await.unwrap();
            assert!(
                schema.jwt_sessions_exists(&schema.name).await,
                "jwt_sessions was not created in the Postgres schema"
            );
            let record = jwt_record(i64::MAX);
            store.record_session(record.clone()).await.unwrap();
            assert!(store.is_valid(record.jti, 2).await.unwrap());
            store.revoke(record.jti, 3).await.unwrap();

            // A second store built through the same URL sees the revocation:
            // the registry is the Postgres table, not process-local state,
            // and building twice is idempotent.
            let reopened = build_session_store(&database).await.unwrap();
            assert!(!reopened.is_valid(record.jti, 4).await.unwrap());
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn session_store_postgres_never_creates_a_sqlite_file() {
            let Some(base) = test_url() else { return };
            let schema = Schema::create(&base).await;
            let database = DatabaseConfig::resolve(Some("postgres"), Some(&schema.url())).unwrap();

            let dir = std::env::temp_dir().join(format!(
                "arc-serve-session-sidecar-{}",
                uuid::Uuid::new_v4().simple()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let retired = dir.join("sessions.sqlite");
            let relative_default = std::path::Path::new("database/sessions.sqlite");
            let relative_existed = relative_default.exists();

            // Retired configuration: it must have no effect.
            std::env::set_var("SESSION_DATABASE_URL", &retired);
            let result = build_session_store(&database).await;
            std::env::remove_var("SESSION_DATABASE_URL");

            let sqlite_created = retired.exists();
            let dir_entries = std::fs::read_dir(&dir).map(|d| d.count()).unwrap_or(0);
            let relative_now = relative_default.exists();
            let _ = std::fs::remove_dir_all(&dir);
            result.unwrap();
            assert!(!sqlite_created, "created {}", retired.display());
            assert_eq!(dir_entries, 0);
            assert_eq!(
                relative_now, relative_existed,
                "the relative default sessions.sqlite appeared"
            );
        }
    }

    #[cfg(not(feature = "postgres"))]
    #[tokio::test]
    async fn session_store_postgres_without_the_feature_is_unsupported() {
        // `DatabaseConfig::resolve` rejects this combination itself, so flip
        // the public driver field to reach the factory's own guard.
        let mut database = DatabaseConfig::resolve(Some("sqlite"), Some("unused.sqlite")).unwrap();
        database.driver = DatabaseDriver::Postgres;
        let error = match build_session_store(&database).await {
            Ok(_) => panic!("disabled PostgreSQL unexpectedly succeeded"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        assert!(error.to_string().contains("postgres"), "{error}");
    }
}
