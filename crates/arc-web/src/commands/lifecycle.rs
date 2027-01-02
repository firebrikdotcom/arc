//! What `ArcAppBuilder::serve` does, in order: check every setting, build the stores and sync the
//! projections, serve, and drain. The steps are those of ADR 0010.
use crate::commands::serve::{
    build_session_store, catch_up_interval_from_env, configure_aggregates, drain,
    ensure_distinct_projection_names, ensure_supplied_stack_event_bus, event_bus_mode,
    forced_rebuild_from_env, AggregateSetup, BackgroundTask, BuiltAggregateRuntime,
};
use crate::helpers::access_log_config::AccessLogSettings;
use crate::helpers::config::DatabaseDriver;
use crate::helpers::{es_stack, rate_limit};
use crate::http::middlewares::{
    rate_limit_middleware::GlobalRateLimit, security_headers::SecurityHeaders,
};
use crate::server::{
    run_hook, Control, Hooks, ServerState, ShutdownReport, SignalListener, StopKind,
};
use crate::websocket::server::WsServer;
use crate::{AppState, ArcAppBuilder, ArcPlugin, UiRegistry};
use actix::prelude::*;
use actix_session::storage::CookieSessionStore;
use actix_session::{config::PersistentSession, SessionMiddleware};
use actix_web::cookie::{time::Duration, Key, SameSite};
use actix_web::dev::Server;
use actix_web::middleware::{Compress, DefaultHeaders, NormalizePath};
use actix_web::{web, App, HttpServer};
use arc_core::access_log::AccessLogger;
use arc_core::delivery::Delivery;
use arc_core::retry::RetryPolicy;
use arc_core::session::SessionStore;
use std::env;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;
use tracing::{info, warn};

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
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
        // A supplied stack has both already.
        let (delivery, retry_policy) = if app.aggregates.iter().all(|a| a.supplied_stack) {
            (Delivery::default(), RetryPolicy::default())
        } else {
            (
                Delivery::from_env().map_err(invalid)?,
                RetryPolicy::from_env().map_err(|error| invalid(error.to_string()))?,
            )
        };
        if !app.aggregates.iter().all(|a| a.supplied_stack) {
            es_stack::check_store_settings(database.driver)?;
        }
        let access_log = AccessLogSettings::read(|key| env::var(key).ok())?;
        Ok(Self {
            aggregates: AggregateSetup {
                database,
                forced,
                event_bus,
                delivery,
                retry_policy,
            },
            catch_up_every,
            access_log,
            http,
        })
    }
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
pub(crate) async fn run(app: ArcAppBuilder, app_url: String, app_port: u16) -> io::Result<()> {
    let mut server = Lifecycle::new(app.control.clone(), &app.hooks);
    let _signals = server
        .hooked
        .then(|| SignalListener::start(app.control.clone()))
        .transpose()?;
    let settings = Settings::read(&app)?;
    let served = server
        .start_and_serve(app, settings, (app_url, app_port))
        .await;
    server.drain().await;
    // Last, because this can end the process: Actix does the same when it handles the signals.
    if server.stopped_by_signal {
        if let Some(system) = System::try_current() {
            system.stop();
        }
    }
    served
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
    /// Whether this copy has accepted commands.
    was_active: bool,
    /// Whether a signal ended the serving phase.
    stopped_by_signal: bool,
    report: ShutdownReport,
}

impl Drop for Lifecycle {
    /// Also when the `serve` future is dropped.
    fn drop(&mut self) {
        self.control.enter(ServerState::Stopped);
    }
}

impl Lifecycle {
    fn new(control: Arc<Control>, hooks: &Hooks) -> Self {
        Self {
            hooked: control.handle_taken() || !hooks.is_empty(),
            control,
            runtimes: Vec::new(),
            background: Vec::new(),
            was_active: false,
            stopped_by_signal: false,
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
                None => return Ok(()),
            }
        }
        match control.unless_stopped(check_plugins(&app.plugins)).await {
            Some(checked) => checked?,
            None => return Ok(()),
        }
        if self.hooked {
            crate::check_database_file(&settings.aggregates.database)?;
        } else {
            crate::check_database_health();
        }

        let catch_up_every = settings.catch_up_every;
        let http = settings.http.clone();
        let built = control.unless_stopped(self.build(&mut app, settings)).await;
        // A stop that came while the last step finished counts too: no port is opened then.
        let (Some(built), None) = (built, control.stop_requested()) else {
            self.report.work_cut_off = true;
            return Ok(());
        };
        let server = self.bind(&app, http, built?, address)?;
        for runtime in &self.runtimes {
            self.background
                .extend(runtime.start_background(catch_up_every));
        }
        self.was_active = true;
        control.enter(ServerState::Active);
        self.serve(server).await
    }

    /// Run the HTTP server until it ends or is asked to stop.
    async fn serve(&mut self, mut server: Server) -> io::Result<()> {
        let stop = tokio::select! {
            biased;
            stop = self.control.stopped() => stop,
            // The first poll starts the workers.
            ended = &mut server => return ended,
        };
        self.control.enter(ServerState::Stopping);
        self.stopped_by_signal = stop != StopKind::Handle;
        let asked = std::time::Instant::now();
        let graceful = stop != StopKind::Forced;
        drop(server.handle().stop(graceful));
        let ended = server.await;
        // Actix does not say whether it cut a request off.
        self.report.work_cut_off |= !graceful || asked.elapsed() >= REQUEST_SHUTDOWN_TIMEOUT;
        ended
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
            let (runtime, _) = (aggregate.build)(
                aggregate.projectors,
                aggregate.snapshot_policy,
                settings.aggregates.clone(),
            )
            .await?;
            self.runtimes.push(runtime);
        }
        let access_logger = settings.access_log.open().await?;
        // Server-side JWT session registry, kept in the application's one database.
        let session_store = build_session_store(&database).await?;
        Ok((access_logger, session_store))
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
    ) -> io::Result<Server> {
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
        Ok(server.run())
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
