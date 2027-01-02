//! What `ArcAppBuilder::serve` does, in order: check every setting, build the stores and sync the
//! projections, serve, and drain. The steps are those of ADR 0011.
use crate::commands::serve::{
    build_session_store, catch_up_interval_from_env, configure_aggregates, drain,
    ensure_distinct_projection_names, ensure_supplied_stack_event_bus, event_bus_mode,
    forced_rebuild_from_env, AggregateSetup, BackgroundTask, BuiltAggregateRuntime, WriteCheck,
};
use crate::commands::standby::{self, Activator, StandbySessionStore};
use crate::helpers::access_log_config::AccessLogSettings;
use crate::helpers::config::{DatabaseConfig, DatabaseDriver};
use crate::helpers::rate_limit;
use crate::http::middlewares::{
    rate_limit_middleware::GlobalRateLimit, security_headers::SecurityHeaders,
};
use crate::server::{
    answer, run_hook, run_ready_hooks, Activation, Activations, Control, Hooks, Ready, ServerState,
    ShutdownHook, ShutdownReport, SignalListener, StopKind,
};
use crate::websocket::server::WsServer;
use crate::{check_store_settings, AppState, ArcAppBuilder, ArcPlugin, SchemaSetup, UiRegistry};
use actix::prelude::*;
use actix_session::storage::CookieSessionStore;
use actix_session::{config::PersistentSession, SessionMiddleware};
use actix_web::cookie::{time::Duration, Key, SameSite};
use actix_web::dev::Server;
use actix_web::middleware::{Compress, DefaultHeaders, NormalizePath};
use actix_web::{web, App, HttpServer};
use arc_core::access_log::AccessLogger;
use arc_core::delivery::Delivery;
use arc_core::projection::SyncFailure;
use arc_core::retry::RetryPolicy;
use arc_core::session::SessionStore;
use futures::FutureExt;
use std::env;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;
use tracing::{error, info, warn};

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

/// One check that refuses when any of `checks` does.
fn any_of(checks: Vec<WriteCheck>) -> Option<WriteCheck> {
    (!checks.is_empty()).then(|| Arc::new(move || checks.iter().any(|refuse| refuse())) as _)
}

/// Everything that `serve` reads from the environment, checked without opening a connection.
struct Settings {
    aggregates: AggregateSetup,
    /// `ARC_PROJECTIONS_CATCH_UP_SECS`; `None` disables the periodic pass.
    catch_up_every: Option<StdDuration>,
    access_log: AccessLogSettings,
    http: HttpSettings,
}

/// What the HTTP server's app factory needs, in every worker.
#[derive(Clone)]
struct HttpSettings {
    security_headers: SecurityHeaders,
    instance_id: Option<actix_web::http::header::HeaderValue>,
    secret_key: Key,
    is_production: bool,
    browser_session_ttl: u32,
    session_domain: Option<String>,
    same_site: SameSite,
    ui_registry: Option<Arc<UiRegistry>>,
}

impl Settings {
    /// Every check that needs no connection, so that a wrong setting is reported before the
    /// database is opened.
    fn read(app: &ArcAppBuilder) -> io::Result<Self> {
        let database = app.resolve_database(None)?;
        if app.aggregates.is_empty() {
            return Err(invalid(
                "ArcAppBuilder::serve requires at least one register_aggregate::<A>() call",
            ));
        }
        if app.routes.is_empty() {
            return Err(invalid(
                "ArcAppBuilder::serve requires at least one route registration",
            ));
        }
        let ui_registry = app.build_ui_registry().map_err(io::Error::other)?;
        ensure_distinct_projection_names(&app.aggregates)?;
        let forced = forced_rebuild_from_env(
            app.aggregates
                .iter()
                .flat_map(|aggregate| aggregate.projection_names()),
        )?;
        let catch_up_every = catch_up_interval_from_env()?;
        let http = HttpSettings::read(ui_registry.map(Arc::new))?;
        let event_bus = event_bus_mode()?;
        // Before any registration is built, so the error does not depend on their order.
        for aggregate in app.aggregates.iter().filter(|a| a.supplied_stack) {
            ensure_supplied_stack_event_bus(aggregate.aggregate_type, event_bus)?;
        }
        let access_log = AccessLogSettings::read(|key| env::var(key).ok())?;
        let mut refuse_writes = app.refuse_writes.clone();
        let standby = app.control.starts_in_standby().then(|| {
            let control = app.control.clone();
            Arc::new(move || control.refuses_writes()) as WriteCheck
        });
        if let Some(waiting) = &standby {
            check_standby(app, &database, &access_log)?;
            refuse_writes.push(waiting.clone());
        }
        let refuse_writes = any_of(refuse_writes);
        if refuse_writes.is_some() {
            if let Some(stack) = app.aggregates.iter().find(|a| a.supplied_without_refusal) {
                return Err(invalid(format!(
                    "aggregate {} is registered with register_aggregate_with_stack, and the command \
                     bus of its stack has no check of its own: refuse_writes_when does not reach it. \
                     Build the bus with CommandBus::with_write_refusal and the same check",
                    stack.aggregate_type
                )));
            }
        }
        // A supplied stack has both already.
        let (delivery, retry_policy) = if app.aggregates.iter().all(|a| a.supplied_stack) {
            (Delivery::default(), RetryPolicy::default())
        } else {
            (
                Delivery::from_env().map_err(invalid)?,
                RetryPolicy::from_env().map_err(|error| invalid(error.to_string()))?,
            )
        };
        if !app.aggregates.iter().all(|a| a.supplied_stores) {
            check_store_settings(database.driver)?;
        }
        Ok(Self {
            aggregates: AggregateSetup {
                database,
                forced,
                event_bus,
                delivery,
                retry_policy,
                refuse_writes,
                standby,
            },
            catch_up_every,
            access_log,
            http,
        })
    }
}

/// What cannot start in standby.
fn check_standby(
    app: &ArcAppBuilder,
    database: &DatabaseConfig,
    access_log: &AccessLogSettings,
) -> io::Result<()> {
    if let Some(stack) = app.aggregates.iter().find(|a| a.supplied_stack) {
        return Err(invalid(format!(
            "aggregate {} is registered with register_aggregate_with_stack, which cannot start in \
             standby: the schema of its stack is set up already. Use register_aggregate or \
             register_aggregate_with_stores",
            stack.aggregate_type
        )));
    }
    if let (AccessLogSettings::Sqlite { path, .. }, Some(file)) =
        (access_log, database.sqlite_path())
    {
        if standby::same_file(path, &file) {
            return Err(invalid(
                "ACCESS_LOG_SQLITE_PATH is the database of the application. Opening the journal \
                 would change that database, which a server in standby must not: give the journal a \
                 file of its own",
            ));
        }
    }
    Ok(())
}

impl HttpSettings {
    fn read(ui_registry: Option<Arc<UiRegistry>>) -> io::Result<Self> {
        let security_headers = SecurityHeaders::from_env()?;
        // A non-secret process marker lets test/operations clients prove they
        // reached the instance they launched, rather than an old listener.
        let instance_id = env::var("ARC_INSTANCE_ID")
            .ok()
            .map(|value| {
                actix_web::http::header::HeaderValue::from_str(&value).map_err(|error| {
                    invalid(format!("invalid ARC_INSTANCE_ID response header: {error}"))
                })
            })
            .transpose()?;
        let secret_key = Key::from(
            env::var("SECRET_KEY")
                .expect("SECRET_KEY must be set")
                .as_bytes(),
        );
        let app_env = env::var("APP_ENV").unwrap_or_else(|_| "development".to_string());
        let is_production = app_env == "production";
        let browser_session_ttl = crate::helpers::session::browser_session_ttl_seconds()?;
        let session_domain = env::var("SESSION_DOMAIN").ok();
        let same_site = match env::var("SESSION_SAME_SITE").as_deref() {
            Ok("Strict") => SameSite::Strict,
            Ok("None") => SameSite::None,
            _ => SameSite::Lax,
        };
        info!(
            environment = app_env,
            secure = is_production,
            same_site = ?same_site,
            domain = ?session_domain,
            "Configuring session middleware"
        );
        Ok(Self {
            security_headers,
            instance_id,
            secret_key,
            is_production,
            browser_session_ttl,
            session_domain,
            same_site,
            ui_registry,
        })
    }
}

/// [`ArcAppBuilder::serve`].
pub(crate) async fn run(mut app: ArcAppBuilder, app_url: String, app_port: u16) -> io::Result<()> {
    let mut server = Lifecycle::new(app.control.clone(), &app.hooks);
    let _signals = server
        .hooked
        .then(|| SignalListener::start(app.control.clone()))
        .transpose()?;
    let settings = Settings::read(&app)?;
    server.shutdown_hooks = std::mem::take(&mut app.hooks.shutdown);
    let served = AssertUnwindSafe(server.start_and_serve(app, settings, (app_url, app_port)))
        .catch_unwind()
        .await;
    server.finish(served).await
}

/// How long requests in progress get to finish (Actix's default).
const REQUEST_SHUTDOWN_TIMEOUT: StdDuration = StdDuration::from_secs(30);

/// What a start has built so far. It is kept apart from the code that builds it, so that a start
/// that fails half way is drained too.
struct Lifecycle {
    control: Arc<Control>,
    /// Whether the application uses a hook or a handle. Without, Actix handles the signals and
    /// nothing can cancel the start, as before there were hooks.
    hooked: bool,
    runtimes: Vec<BuiltAggregateRuntime>,
    background: Vec<BackgroundTask>,
    /// What the startup sync could not bring up to date.
    sync_failures: Vec<SyncFailure>,
    /// `ARC_PROJECTIONS_CATCH_UP_SECS`.
    catch_up_every: Option<StdDuration>,
    /// For a start in standby, once everything is built.
    activator: Option<Activator>,
    /// Whether this copy has accepted commands.
    was_active: bool,
    shutdown_hooks: Vec<ShutdownHook>,
    /// Whether the shutdown hooks run: a startup hook may have taken something, or there is none.
    shutdown_due: bool,
    /// The HTTP server while it runs.
    server: Option<Server>,
    report: ShutdownReport,
}

impl Drop for Lifecycle {
    /// When the `serve` future is dropped while it serves, close the port: Actix would go on
    /// serving on its own threads, but it stops only while its future is polled.
    fn drop(&mut self) {
        if let (Some(server), Ok(runtime)) =
            (self.server.take(), tokio::runtime::Handle::try_current())
        {
            self.control.enter(ServerState::Stopping);
            let control = self.control.clone();
            drop(server.handle().stop(false));
            runtime.spawn(async move {
                let _ = server.await;
                control.enter(ServerState::Stopped);
            });
        } else {
            self.control.enter(ServerState::Stopped);
        }
    }
}

impl Lifecycle {
    fn new(control: Arc<Control>, hooks: &Hooks) -> Self {
        Self {
            hooked: control.handle_taken() || control.starts_in_standby() || !hooks.is_empty(),
            control,
            runtimes: Vec::new(),
            background: Vec::new(),
            sync_failures: Vec::new(),
            catch_up_every: None,
            activator: None,
            was_active: false,
            shutdown_hooks: Vec::new(),
            shutdown_due: hooks.startup.is_empty(),
            server: None,
            report: ShutdownReport::new(),
        }
    }

    /// Everything from the startup hooks to the end of the HTTP server. A start that was cancelled
    /// is `Ok`.
    async fn start_and_serve(
        &mut self,
        mut app: ArcAppBuilder,
        settings: Settings,
        address: (String, u16),
    ) -> io::Result<()> {
        let control = self.control.clone();
        for hook in std::mem::take(&mut app.hooks.startup) {
            match control.unless_stopped(run_hook("startup", hook)).await {
                Some(done) => done?,
                None => return self.cancelled(),
            }
            self.shutdown_due = true;
        }
        match control.unless_stopped(check_plugins(&app.plugins)).await {
            Some(checked) => checked?,
            None => return self.cancelled(),
        }
        if self.hooked {
            crate::check_database_file(&settings.aggregates.database)?;
        } else {
            crate::check_database_health();
        }

        self.catch_up_every = settings.catch_up_every;
        let http = settings.http.clone();
        let built = control.unless_stopped(self.build(&mut app, settings)).await;
        // A stop that came while the last step finished counts too: no port is opened then.
        let (Some(built), None) = (built, control.stop_requested()) else {
            return self.cancelled();
        };
        let (server, addresses) = self.bind(&app, http, built?, address)?;
        if self.activator.is_some() {
            control.enter(ServerState::Standby);
        } else {
            self.become_active();
        }
        let failures = std::mem::take(&mut self.sync_failures);
        let ready = Ready::new(addresses, &control, failures);
        let ready = run_ready_hooks(app.hooks.ready, ready);
        self.server = Some(server);
        self.serve(ready, app.activations).await
    }

    /// The end of a start that a stop cut off.
    fn cancelled(&mut self) -> io::Result<()> {
        self.report.work_cut_off = true;
        Ok(())
    }

    /// Start the background loops and accept writes: in one go, so that nothing is half done.
    fn become_active(&mut self) {
        for runtime in &self.runtimes {
            self.background
                .extend(runtime.start_background(self.catch_up_every));
        }
        self.was_active = true;
        self.control.accept_writes();
        self.control.enter(ServerState::Active);
    }

    /// Run the HTTP server until it ends, is asked to stop, or the ready hook fails. Meanwhile,
    /// activate it when somebody asks for that.
    async fn serve(
        &mut self,
        ready: impl Future<Output = io::Result<()>>,
        mut activations: Activations,
    ) -> io::Result<()> {
        let mut ready = Some(Box::pin(ready));
        let mut activating = None;
        let mut waiting = Vec::new();
        let mut activated = None;
        let mut outcome = Ok(());
        let stop = loop {
            tokio::select! {
                biased;
                stop = self.control.stopped() => break stop,
                // The first poll starts the workers, before the ready hook runs.
                ended = self.server.as_mut().expect("serving") => {
                    self.server = None;
                    self.report.work_cut_off |= activating.is_some();
                    return ended;
                }
                done = async { activating.as_mut().expect("checked").await }, if activating.is_some() => {
                    activating = None;
                    let outcome: io::Result<_> = done;
                    let outcome = outcome.map(Activation::new);
                    match &outcome {
                        Ok(activation) => {
                            self.become_active();
                            info!("activated: this server accepts writes now");
                            activated = Some(activation.clone());
                        }
                        Err(error) => {
                            self.control.enter(ServerState::Standby);
                            error!("the activation failed, and the server stays in standby: {error}");
                        }
                    }
                    answer(&mut waiting, &outcome);
                }
                done = async { ready.as_mut().expect("checked").await }, if ready.is_some() => {
                    ready = None;
                    if done.is_err() {
                        outcome = done;
                        break StopKind::Handle;
                    }
                }
                Some(waiter) = activations.recv() => {
                    waiting.push(waiter);
                    if let Some(activation) = &activated {
                        answer(&mut waiting, &Ok(Activation::clone(activation)));
                    } else if let (None, Some(activator)) = (&activating, &self.activator) {
                        info!("activating");
                        self.control.enter(ServerState::Activating);
                        activating = Some(Box::pin(standby::activate(activator.clone())));
                    }
                }
            }
        };
        // All of this before the wait for the server: a request that is in progress can be waiting
        // for the activation, and hears now that there will be none.
        self.report.work_cut_off |= activating.is_some();
        drop((ready, activating, waiting, activations));
        self.control.enter(ServerState::Stopping);
        let asked = std::time::Instant::now();
        let graceful = stop != StopKind::Forced;
        let server = self.server.as_mut().expect("serving");
        drop(server.handle().stop(graceful));
        let ended = server.await;
        self.server = None;
        // Actix does not say whether it cut a request off.
        self.report.work_cut_off |= !graceful || asked.elapsed() >= REQUEST_SHUTDOWN_TIMEOUT;
        outcome.and(ended)
    }

    /// Open the stores and sync the projections.
    async fn build(
        &mut self,
        app: &mut ArcAppBuilder,
        settings: Settings,
    ) -> io::Result<(Arc<dyn AccessLogger>, Arc<dyn SessionStore>)> {
        let database = settings.aggregates.database.clone();
        info!(
            driver = database.driver.as_str(),
            "Selected database driver"
        );
        if database.driver == DatabaseDriver::Postgres
            && matches!(settings.access_log, AccessLogSettings::Sqlite { .. })
        {
            warn!(
                "ACCESS_LOG_DRIVER=sqlite keeps the durable access journal in a SQLite file \
                 of this server although this application stores everything else in PostgreSQL; \
                 ACCESS_LOG_DRIVER=postgres keeps the entries of every server in the database"
            );
        }
        for aggregate in std::mem::take(&mut app.aggregates) {
            info!(
                aggregate_type = aggregate.aggregate_type,
                "Registering aggregate runtime"
            );
            let (runtime, sync_failures) = (aggregate.build)(
                aggregate.projectors,
                aggregate.snapshot_policy,
                settings.aggregates.clone(),
            )
            .await?;
            self.runtimes.push(runtime);
            self.sync_failures.extend(sync_failures);
        }
        let standby = settings.aggregates.standby.is_some();
        let schema = if standby {
            SchemaSetup::CheckOnly
        } else {
            SchemaSetup::Run
        };
        let access_logger = settings.access_log.clone().open(schema).await?;
        // Server-side JWT session registry, kept in the application's one database.
        let mut session_store = build_session_store(&database, schema).await?;
        if standby {
            session_store = Arc::new(StandbySessionStore {
                inner: session_store,
                control: self.control.clone(),
            });
            self.activator = Some(Activator {
                runtimes: self.runtimes.clone(),
                database,
                access_log: settings.access_log,
                forced: settings.aggregates.forced,
            });
        }
        Ok((access_logger, session_store))
    }

    /// End the server after the serving phase, or after a start that failed or was cancelled:
    /// drain, then run the shutdown hooks. Returns the error that stopped the server, or else the
    /// first one of a hook.
    async fn finish(mut self, served: std::thread::Result<io::Result<()>>) -> io::Result<()> {
        // Only after a panic while it served.
        if let Some(server) = self.server.take() {
            self.report.work_cut_off = true;
            drop(server.handle().stop(false));
            // It can be what panicked, and then it does so again.
            let _ = AssertUnwindSafe(server).catch_unwind().await;
        }
        self.drain().await;
        let mut hooks = Ok(());
        if self.shutdown_due {
            for hook in std::mem::take(&mut self.shutdown_hooks).into_iter().rev() {
                let report = self.report.clone();
                hooks = hooks.and(run_hook("shutdown", || hook(report)).await);
            }
        }
        self.control.enter(ServerState::Stopped);
        // Last, because this can end the process: Actix does the same when it handles the signals.
        // Also for a signal during the start: later ones do nothing any more, so a process that
        // waits in `System::run` would never end.
        if matches!(
            self.control.stop_requested(),
            Some(StopKind::Graceful | StopKind::Forced)
        ) {
            if let Some(system) = System::try_current() {
                system.stop();
            }
        }
        match served {
            Ok(served) => served.and(hooks),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// Stop the background loops, then drain every aggregate.
    async fn drain(&mut self) {
        self.control.enter(ServerState::Stopping);
        let runtimes: &[_] = if self.was_active { &self.runtimes } else { &[] };
        drain(
            std::mem::take(&mut self.background),
            runtimes,
            &mut self.report,
        )
        .await;
    }

    /// Open the port. The returned server answers once it is polled.
    fn bind(
        &self,
        app: &ArcAppBuilder,
        http: HttpSettings,
        (access_logger, session_store): (Arc<dyn AccessLogger>, Arc<dyn SessionStore>),
        (app_url, app_port): (String, u16),
    ) -> io::Result<(Server, Vec<SocketAddr>)> {
        if !http.is_production && app_url == "0.0.0.0" {
            warn!(
                "Running in development mode with 0.0.0.0 - sessions will work across network. \
            Ensure APP_ENV=production for production deployments!"
            );
        }
        let routes = app.routes.clone();
        let plugin_app_data = app.app_data.clone();
        let ws_server = WsServer::new().start();
        let login_rate_limiter = rate_limit::create_rate_limiter();
        let global_rate_limiter = rate_limit::create_global_rate_limiter();
        let access_logger = web::Data::from(access_logger);
        let session_store = web::Data::from(session_store);
        let runtimes: Arc<[_]> = self.runtimes.clone().into();

        let mut server = HttpServer::new(move || {
            let response_defaults = match &http.instance_id {
                Some(value) => DefaultHeaders::new().add(("X-Arc-Instance-Id", value.clone())),
                None => DefaultHeaders::new(),
            };
            let mut session_middleware =
                SessionMiddleware::builder(CookieSessionStore::default(), http.secret_key.clone())
                    .cookie_name("arc_session".to_string())
                    .cookie_http_only(true)
                    .cookie_same_site(http.same_site)
                    .cookie_secure(http.is_production)
                    .session_lifecycle(
                        PersistentSession::default()
                            .session_ttl(Duration::seconds(i64::from(http.browser_session_ttl))),
                    );
            if let Some(domain) = &http.session_domain {
                session_middleware = session_middleware.cookie_domain(Some(domain.clone()));
            }

            let routes = routes.clone();
            let plugin_app_data = plugin_app_data.clone();
            let runtimes = runtimes.clone();
            let ui_registry = http.ui_registry.clone();

            App::new()
                .wrap(response_defaults)
                .wrap(tracing_actix_web::TracingLogger::default())
                .wrap(GlobalRateLimit)
                .wrap(Compress::default())
                .wrap(session_middleware.build())
                .wrap(NormalizePath::trim())
                // Outermost: also covers middleware redirects and rate-limit responses.
                .wrap(http.security_headers.middleware())
                .app_data(web::Data::new(global_rate_limiter.clone()))
                .app_data(web::Data::new(login_rate_limiter.clone()))
                .app_data(web::Data::new(AppState {
                    app_name: Mutex::from(env::var("APP_NAME").unwrap_or_else(|_| "".to_string())),
                }))
                .app_data(access_logger.clone())
                .app_data(session_store.clone())
                .app_data(web::Data::new(ws_server.clone()))
                .configure(move |cfg| {
                    if let Some(registry) = &ui_registry {
                        cfg.app_data(web::Data::from(registry.clone()));
                    }
                    configure_aggregates(&runtimes, cfg);
                    for register_data in &plugin_app_data {
                        register_data.as_ref()(cfg);
                    }
                    for register_routes in &routes {
                        register_routes.as_ref()(cfg);
                    }
                })
        })
        .shutdown_timeout(REQUEST_SHUTDOWN_TIMEOUT.as_secs())
        .bind((app_url, app_port))?;
        if self.hooked {
            server = server.disable_signals();
        }
        let addresses = server.addrs();
        Ok((server.run(), addresses))
    }
}

async fn check_plugins(plugins: &[Arc<dyn ArcPlugin>]) -> io::Result<()> {
    for plugin in plugins {
        plugin.check().await.map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("plugin {} cannot start: {error}", plugin.name()),
            )
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::FlushFailure;
    use arc_core::aggregate::{Aggregate, Command};
    use arc_core::command_bus::{CommandBus, CommandContext};
    use arc_core::event::{Event, NewEvent};
    use arc_core::event_bus::{EventBus, EventBusResult, EventHandler, InProcessEventBus};
    use arc_core::event_store::{
        EventStore, EventStoreError, EventStoreResult, InMemoryEventStore, VersionCheck,
    };
    use arc_core::projection::ProjectionEngine;
    use arc_core::read_model_store::InMemoryReadModelStore;
    use async_trait::async_trait;
    use tokio::sync::Semaphore;

    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct Item;
    #[derive(Clone)]
    struct Create;
    impl Command for Create {
        fn aggregate_id(&self) -> &str {
            "1"
        }
    }
    fn created() -> Event {
        Event::new(NewEvent {
            aggregate_type: "Item",
            aggregate_id: "1",
            sequence: 1,
            event_type: "Created",
            payload: serde_json::json!({}),
        })
    }
    #[async_trait]
    impl Aggregate for Item {
        type Command = Create;
        type Event = ();
        type Error = std::fmt::Error;
        fn aggregate_type() -> &'static str {
            "Item"
        }
        fn version(&self) -> i64 {
            0
        }
        async fn handle(&self, _: Create) -> Result<Vec<Event>, Self::Error> {
            Ok(vec![created()])
        }
        fn apply(&mut self, _: &Event) {}
    }

    #[derive(Clone, Default)]
    struct Journal(Arc<Mutex<Vec<&'static str>>>);
    impl Journal {
        fn add(&self, entry: &'static str) {
            self.0.lock().unwrap().push(entry);
        }
        fn entries(&self) -> Vec<&'static str> {
            self.0.lock().unwrap().clone()
        }
    }

    /// A store with one event to relay, whose flush is written down and can fail.
    struct Store {
        inner: InMemoryEventStore,
        journal: Journal,
        flush: Flush,
    }
    #[derive(Clone, Copy)]
    enum Flush {
        Succeeds,
        Fails,
        Hangs,
        Panics,
    }
    #[async_trait]
    impl EventStore for Store {
        async fn append(
            &self,
            id: &str,
            version: VersionCheck,
            events: Vec<Event>,
        ) -> EventStoreResult<()> {
            self.inner.append(id, version, events).await
        }
        async fn load(&self, id: &str) -> EventStoreResult<Vec<Event>> {
            self.inner.load(id).await
        }
        async fn load_from(&self, id: &str, from: i64) -> EventStoreResult<Vec<Event>> {
            self.inner.load_from(id, from).await
        }
        async fn stream_all(&self, from: i64) -> EventStoreResult<Vec<Event>> {
            self.inner.stream_all(from).await
        }
        async fn get_version(&self, id: &str) -> EventStoreResult<i64> {
            self.inner.get_version(id).await
        }
        async fn pending_publications(&self, _: &str, _: usize) -> EventStoreResult<Vec<Event>> {
            Ok(vec![created()])
        }
        async fn acknowledge_publications(&self, _: &[uuid::Uuid]) -> EventStoreResult<()> {
            self.journal.add("the pass ends");
            Ok(())
        }
        async fn flush_publications(&self) -> EventStoreResult<()> {
            self.journal.add("flush");
            match self.flush {
                Flush::Succeeds => Ok(()),
                Flush::Fails => Err(EventStoreError::database("the disk is full")),
                Flush::Hangs => std::future::pending().await,
                Flush::Panics => panic!("a bug in the store"),
            }
        }
    }

    /// Every publish waits until the test lets it go on.
    #[derive(Clone)]
    struct HeldBus {
        entered: Arc<Semaphore>,
        opened: Arc<Semaphore>,
    }
    impl HeldBus {
        fn new() -> Self {
            Self {
                entered: Arc::new(Semaphore::new(0)),
                opened: Arc::new(Semaphore::new(0)),
            }
        }
    }
    #[async_trait]
    impl EventBus for HeldBus {
        async fn publish(&self, _: Vec<Event>) -> EventBusResult<()> {
            self.entered.add_permits(1);
            self.opened.acquire().await.unwrap().forget();
            Ok(())
        }
        async fn subscribe(&mut self, _: Box<dyn EventHandler>) -> EventBusResult<()> {
            Ok(())
        }
    }

    /// A server in its serving phase with one aggregate, whose shutdown hook writes itself down and
    /// sends its report.
    fn serving(
        journal: &Journal,
        bus: impl EventBus + 'static,
        flush: Flush,
    ) -> (
        Lifecycle,
        Arc<CommandBus<Item>>,
        std::sync::mpsc::Receiver<ShutdownReport>,
    ) {
        let store = Store {
            inner: InMemoryEventStore::new(),
            journal: journal.clone(),
            flush,
        };
        let bus = Arc::new(
            CommandBus::<Item>::new(Box::new(store), Box::new(bus))
                .with_delivery(Delivery::AfterResponse),
        );
        let runtime = BuiltAggregateRuntime::new(
            bus.clone(),
            Arc::new(InMemoryReadModelStore::new()),
            Arc::new(ProjectionEngine::new(Box::new(InMemoryEventStore::new()))),
        );
        let mut server = Lifecycle::new(Control::new().0, &Hooks::default());
        server.runtimes.push(runtime.with_relay(bus.clone()));
        server.was_active = true;
        let (reports, received) = std::sync::mpsc::channel();
        let hook = journal.clone();
        server.shutdown_hooks.push(Box::new(move |report| {
            Box::pin(async move {
                hook.add("hook");
                reports.send(report).unwrap();
                Ok(())
            })
        }));
        (server, bus, received)
    }

    #[tokio::test]
    async fn drain_waits_for_a_running_relay_pass_before_the_flush() {
        let journal = Journal::default();
        let bus = HeldBus::new();
        let (mut server, _, report) = serving(&journal, bus.clone(), Flush::Succeeds);
        server.background = server.runtimes[0].start_background(None);
        bus.entered.acquire().await.unwrap().forget();
        let mut finish = Box::pin(server.finish(Ok(Ok(()))));
        // Long enough for a drain that does not wait.
        for _ in 0..100 {
            assert!((&mut finish).now_or_never().is_none());
            tokio::task::yield_now().await;
        }
        assert!(journal.entries().is_empty(), "{:?}", journal.entries());
        bus.opened.add_permits(1);
        finish.await.unwrap();
        assert_eq!(journal.entries(), ["the pass ends", "flush", "hook"]);
        assert!(report.recv().unwrap().is_clean());
    }

    #[tokio::test(start_paused = true)]
    async fn drain_reports_a_pass_that_does_not_end() {
        let journal = Journal::default();
        let (mut server, _, report) = serving(&journal, InProcessEventBus::new(), Flush::Succeeds);
        let started = Arc::new(Semaphore::new(0));
        let pass = started.clone();
        let interval = tokio::time::interval(StdDuration::from_secs(1));
        server
            .background
            .push(BackgroundTask::every(interval, move || {
                pass.add_permits(1);
                std::future::pending()
            }));
        started.acquire().await.unwrap().forget();
        let asked = tokio::time::Instant::now();
        server.finish(Ok(Ok(()))).await.unwrap();
        assert_eq!(asked.elapsed().as_secs(), 10);
        let report = report.recv().unwrap();
        assert!(report.background_timed_out);
        assert!(!report.is_clean());
        assert!(report.deliveries_timed_out.is_empty());
        assert_eq!(Arc::strong_count(&started), 1, "the loop is gone");
    }

    #[tokio::test(start_paused = true)]
    async fn report_names_timed_out_deliveries_and_failed_flushes() {
        let journal = Journal::default();
        let (server, bus, report) = serving(&journal, HeldBus::new(), Flush::Fails);
        bus.dispatch(Create, CommandContext::for_actor("test"))
            .await
            .unwrap();
        server.finish(Ok(Ok(()))).await.unwrap();
        let report = report.recv().unwrap();
        assert_eq!(report.deliveries_timed_out, ["Item"]);
        assert_eq!(
            report.flush_failures,
            [FlushFailure::new(
                "Item",
                "Database error: the disk is full"
            )]
        );
        assert!(!report.background_timed_out && !report.work_cut_off);
        assert!(!report.is_clean());
    }

    /// A store that hangs, or has a bug, keeps neither the other aggregates nor the hooks from
    /// their turn.
    #[tokio::test(start_paused = true)]
    async fn a_flush_that_hangs_or_panics_is_reported_and_the_hook_runs() {
        for (flush, seconds, text) in [
            (Flush::Hangs, 10, "did not end within 10 seconds"),
            (Flush::Panics, 0, "panicked: a bug in the store"),
        ] {
            let journal = Journal::default();
            let (mut server, _, report) = serving(&journal, InProcessEventBus::new(), flush);
            let (mut other, _, _) = serving(&journal, InProcessEventBus::new(), Flush::Succeeds);
            server.runtimes.append(&mut other.runtimes);
            let asked = tokio::time::Instant::now();
            server.finish(Ok(Ok(()))).await.unwrap();
            assert_eq!(asked.elapsed().as_secs(), seconds);
            assert_eq!(journal.entries(), ["flush", "flush", "hook"]);
            let report = report.recv().unwrap();
            let [failure] = &report.flush_failures[..] else {
                panic!("{report:?}");
            };
            assert_eq!(failure.aggregate_type, "Item");
            assert!(failure.error.contains(text), "{failure:?}");
            assert!(!report.is_clean());
        }
    }

    #[tokio::test]
    async fn shutdown_hook_runs_after_a_server_error() {
        let journal = Journal::default();
        let (server, _, _report) = serving(&journal, InProcessEventBus::new(), Flush::Succeeds);
        let control = server.control.clone();
        let error = server
            .finish(Ok(Err(io::Error::other("accept failed"))))
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "accept failed");
        assert_eq!(journal.entries(), ["flush", "hook"]);
        assert_eq!(
            crate::ServerHandle::taken(&control).state(),
            ServerState::Stopped
        );
    }

    #[tokio::test]
    async fn shutdown_hook_runs_after_a_panic_which_goes_on() {
        let journal = Journal::default();
        let (server, _, _report) = serving(&journal, InProcessEventBus::new(), Flush::Succeeds);
        let finished = AssertUnwindSafe(server.finish(Err(Box::new("a bug"))))
            .catch_unwind()
            .await;
        assert_eq!(*finished.unwrap_err().downcast::<&str>().unwrap(), "a bug");
        assert_eq!(journal.entries(), ["flush", "hook"]);
    }
}
