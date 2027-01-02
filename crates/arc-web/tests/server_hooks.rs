//! The server hooks of `ArcAppBuilder` (ADR 0011), on SQLite.
use actix_web::dev::{Service, ServiceRequest, ServiceResponse, Transform};
use actix_web::web;
use arc_core::command_bus::SnapshotPolicy;
use arc_web::helpers::config::DatabaseDriver;
use arc_web::{build_stores_with, StoreOptions};
use arc_web::{ArcApp, ArcAppBuilder, ArcPlugin, Ready, ServerState};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

#[path = "support/app.rs"]
mod app;
#[path = "support/env_guard.rs"]
mod env_guard;

use app::*;

// ---- stop (#56)

#[actix_web::test]
async fn stop_before_serve_opens_no_port() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let port = free_port();
    let app = app(Items::default());
    let handle = app.server_handle();
    assert_eq!(handle.state(), ServerState::Starting);
    handle.stop();
    // A taken port would be an error, if it were opened.
    let _taken = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
    soon("serve", app.serve("127.0.0.1".into(), port))
        .await
        .unwrap();
    assert_eq!(handle.state(), ServerState::Stopped);
}

/// Start a server with a request in progress, end it with `stop`, and check that the request still
/// gets its answer.
async fn finishes_a_request_in_progress(stop: impl FnOnce(&arc_web::ServerHandle)) {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let gate = Gate::new();
    let app = slow_route(app(Items::default()), &gate);
    let handle = app.server_handle();
    let (serving, address) = start_on_port(app).await;
    assert_eq!(handle.state(), ServerState::Active);

    let slow = actix_web::rt::spawn(async move { request(address, "GET", "/slow").await });
    gate.entered().await;
    stop(&handle);
    // The port closes while the request is still waiting.
    soon("the port to close", async {
        while tokio::net::TcpStream::connect(address).await.is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(handle.state(), ServerState::Stopping);
    assert!(!serving.is_finished());
    gate.open();
    let response = slow.await.unwrap();
    assert!(response.ends_with("finished"), "{response}");
    end(serving).await.unwrap();
    assert_eq!(handle.state(), ServerState::Stopped);
}

#[actix_web::test]
async fn stop_lets_a_request_in_progress_finish() {
    finishes_a_request_in_progress(|handle| handle.stop()).await;
}

#[cfg(unix)]
#[actix_web::test]
async fn sigterm_with_hooks_lets_a_request_finish() {
    finishes_a_request_in_progress(|_| signal("TERM")).await;
}

#[actix_web::test]
async fn stop_twice_is_harmless() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let app = app(Items::default());
    let (handle, other) = (app.server_handle(), app.server_handle());
    let (serving, _) = start_on_port(app).await;
    handle.stop();
    other.stop();
    end(serving).await.unwrap();
    handle.clone().stop();
    assert_eq!(other.state(), ServerState::Stopped);
}

#[actix_web::test]
async fn stop_from_a_request_handler_answers_and_stops() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let app = app(Items::default());
    let handle = app.server_handle();
    let app = app.register_routes(move |cfg| {
        let handle = handle.clone();
        cfg.route(
            "/stop",
            web::post().to(move || {
                handle.stop();
                async { "stopping" }
            }),
        );
    });
    let (serving, address) = start_on_port(app).await;
    let response = request(address, "POST", "/stop").await;
    assert!(response.ends_with("stopping"), "{response}");
    end(serving).await.unwrap();
}

#[cfg(unix)]
#[actix_web::test]
async fn sigterm_without_hooks_still_stops_the_server() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let (serving, _) = start_on_port(app(Items::default())).await;
    signal("TERM");
    end(serving).await.unwrap();
}

/// SIGINT does not wait for requests in progress, as without hooks.
#[cfg(unix)]
#[actix_web::test]
async fn sigint_cuts_requests_off() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let gate = Gate::new();
    let app = slow_route(app(Items::default()), &gate);
    let _handle = app.server_handle();
    let (serving, address) = start_on_port(app).await;
    let slow = actix_web::rt::spawn(async move { try_request(address, "GET", "/slow").await });
    gate.entered().await;
    signal("INT");
    // A stop that waits for the request ends after 30 seconds, when Actix drops it.
    tokio::time::timeout(std::time::Duration::from_secs(15), end(serving))
        .await
        .expect("SIGINT waited for the request")
        .unwrap();
    let cut_off = soon("the connection to end", slow).await.unwrap();
    assert!(!cut_off.is_ok_and(|answer| answer.contains("finished")));
}

// ---- the startup hook (#58)

/// What happened, in order.
#[derive(Clone, Default)]
struct Journal(Arc<Mutex<Vec<String>>>);
impl Journal {
    fn add(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }
    fn entries(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

/// The hook creates the database file: `serve` cannot have opened it before.
#[actix_web::test]
async fn startup_hook_runs_before_database_and_port() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::missing();
    let _env = settings(database.url(), &[]);
    let path = database.url().to_owned();
    let port = free_port();
    let (ran, hook_ran) = oneshot::channel();
    let app = app(Items::default());
    let handle = app.server_handle();
    let app = app.on_startup(move || async move {
        assert!(!std::path::Path::new(&path).exists());
        assert!(std::net::TcpStream::connect(("127.0.0.1", port)).is_err());
        create_sqlite(&path);
        let _ = ran.send(());
        Ok(())
    });
    let serving = actix_web::rt::spawn(app.serve("127.0.0.1".into(), port));
    soon("the hook", hook_ran).await.unwrap();
    soon("the port", async {
        while tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err()
        {
            assert!(!serving.is_finished());
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        status(([127, 0, 0, 1], port).into(), "POST", "/items/1").await,
        201
    );
    handle.stop();
    end(serving).await.unwrap();
}

#[actix_web::test]
async fn startup_hook_error_is_returned() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let error = app(Items::default())
        .on_startup(|| async { Err(io::Error::new(io::ErrorKind::WouldBlock, "no lock")) })
        .on_startup(|| async { panic!("the first hook failed") })
        .serve("127.0.0.1".into(), 0)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    assert_eq!(error.to_string(), "no lock");

    let error = app(Items::default())
        .on_startup(|| async { panic!("no {}", "luck") })
        .serve("127.0.0.1".into(), 0)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "startup hook panicked: no luck");
}

#[actix_web::test]
async fn invalid_settings_fail_before_the_startup_hook() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::missing();
    for (name, value) in [
        ("ARC_EVENT_DELIVERY", "sometimes"),
        ("ARC_BUSY_RETRY_ATTEMPTS", "many"),
        ("ACCESS_LOG_DRIVER", "paper"),
        ("EVENT_INTEGRITY_SIGN_ACTOR", "true"),
        ("EVENT_INTEGRITY_KEY", "short"),
        ("ARC_EVENTS_APPEND_ONLY", "perhaps"),
        ("ARC_FORGETTABLE_PAYLOADS", "perhaps"),
        ("ARC_PROJECTIONS_CATCH_UP_SECS", "soon"),
    ] {
        let _env = settings(database.url(), &[(name, value)]);
        let journal = Journal::default();
        let hook = journal.clone();
        let error = app(Items::default())
            .on_startup(move || async move {
                hook.add("startup");
                Err(io::Error::other("the setting was not checked"))
            })
            .serve("127.0.0.1".into(), 0)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(name), "{name}: {error}");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{name}");
        assert!(journal.entries().is_empty(), "{name}");
    }
    assert!(!std::path::Path::new(database.url()).exists());
}

/// End a start whose hook waits for ever with `stop`. The hook is dropped, and no port was opened.
async fn cancels_a_waiting_startup_hook(stop: impl FnOnce(&arc_web::ServerHandle)) {
    struct Held(Journal);
    impl Drop for Held {
        fn drop(&mut self) {
            self.0.add("released");
        }
    }
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let journal = Journal::default();
    let held = Held(journal.clone());
    let (waiting, hook_waits) = oneshot::channel();
    let app = app(Items::default());
    let handle = app.server_handle();
    let app = app
        .on_startup(move || async move {
            let _held = held;
            let _ = waiting.send(());
            std::future::pending().await
        })
        .on_startup(|| async { panic!("the first hook never ended") });
    let port = free_port();
    let _taken = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
    let serving = actix_web::rt::spawn(app.serve("127.0.0.1".into(), port));
    soon("the hook", hook_waits).await.unwrap();
    stop(&handle);
    end(serving).await.unwrap();
    assert_eq!(journal.entries(), ["released"]);
}

#[actix_web::test]
async fn stop_cancels_a_waiting_startup_hook() {
    cancels_a_waiting_startup_hook(|handle| handle.stop()).await;
}

#[cfg(unix)]
#[actix_web::test]
async fn sigterm_cancels_a_waiting_startup_hook() {
    cancels_a_waiting_startup_hook(|_| signal("TERM")).await;
}

/// A process that spawned `serve` and waits in `System::run` ends with a signal during the start.
#[cfg(unix)]
#[actix_web::test]
async fn sigterm_during_the_start_ends_the_actix_system() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let (waiting, hook_waits) = oneshot::channel();
    let (ended, system_ended) = oneshot::channel();
    let app = app(Items::default()).on_startup(move || async move {
        let _ = waiting.send(());
        std::future::pending().await
    });
    std::thread::spawn(move || {
        let system = actix_web::rt::System::new();
        system
            .runtime()
            .spawn(app.serve("127.0.0.1".into(), free_port()));
        let _ = ended.send(system.run().map_err(|error| error.to_string()));
    });
    soon("the hook", hook_waits).await.unwrap();
    signal("TERM");
    soon("the system", system_ended).await.unwrap().unwrap();
}

/// Actix serves on threads of its own, which do not end with the future.
#[actix_web::test]
async fn dropping_the_serve_future_closes_the_port() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let (serving, ready) = start(app(Items::default())).await;
    let (address, handle) = (ready.addresses()[0], ready.handle());
    assert_eq!(status(address, "GET", "/items/1").await, 404);
    serving.abort();
    assert!(serving.await.unwrap_err().is_cancelled());
    soon("the server to stop", async {
        while handle.state() != ServerState::Stopped {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(std::net::TcpStream::connect(address).is_err());
}

// ---- the shutdown hook (#57)

/// Adds "startup" and "shutdown", with the state of the report, to `journal`.
fn journaled(app: ArcAppBuilder, journal: &Journal) -> ArcAppBuilder {
    let (startup, shutdown) = (journal.clone(), journal.clone());
    app.on_startup(move || async move {
        startup.add("startup");
        Ok(())
    })
    .on_shutdown(move |report| async move {
        shutdown.add(format!("shutdown, clean: {}", report.is_clean()));
        Ok(())
    })
}

const CLEAN: [&str; 2] = ["startup", "shutdown, clean: true"];

async fn runs_the_shutdown_hook(stop: impl FnOnce(&arc_web::ServerHandle)) {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let journal = Journal::default();
    let app = journaled(app(Items::default()), &journal);
    let handle = app.server_handle();
    let (serving, address) = start_on_port(app).await;
    assert_eq!(status(address, "POST", "/items/1").await, 201);
    assert_eq!(journal.entries(), ["startup"]);
    stop(&handle);
    end(serving).await.unwrap();
    assert_eq!(journal.entries(), CLEAN);
}

#[actix_web::test]
async fn shutdown_hook_runs_after_stop() {
    runs_the_shutdown_hook(|handle| handle.stop()).await;
}

#[cfg(unix)]
#[actix_web::test]
async fn shutdown_hook_runs_after_sigterm() {
    runs_the_shutdown_hook(|_| signal("TERM")).await;
}

/// Stops a start that waits at `gate`, which nobody opens.
async fn stops_a_start_at(gate: &Gate, app: ArcAppBuilder) {
    let journal = Journal::default();
    let app = journaled(app, &journal).on_ready(must_not_be_ready);
    let handle = app.server_handle();
    let port = free_port();
    let serving = actix_web::rt::spawn(app.serve("127.0.0.1".into(), port));
    gate.entered().await;
    assert_eq!(handle.state(), ServerState::Starting);
    handle.stop();
    end(serving).await.unwrap();
    // A statement of the start can still be running.
    assert_eq!(journal.entries(), ["startup", "shutdown, clean: false"]);
    assert_eq!(handle.state(), ServerState::Stopped);
    assert!(std::net::TcpStream::connect(("127.0.0.1", port)).is_err());
}

#[actix_web::test]
async fn stop_cancels_a_start_that_builds_its_stores() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let gate = Gate::new();
    let waiting = gate.clone();
    let app = ArcApp::builder()
        .register_aggregate_with_stores::<Item>(move |_| {
            let gate = waiting.clone();
            Box::pin(async move {
                gate.pass().await;
                panic!("the start goes on");
            })
        })
        .register_routes(routes);
    stops_a_start_at(&gate, app).await;
}

#[actix_web::test]
async fn stop_cancels_a_start_that_syncs_its_projections() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.append("1").await;
    let _env = settings(database.url(), &[]);
    let gate = Gate::new();
    let app = app(Items {
        gate: Some(gate.clone()),
        ..Items::default()
    });
    stops_a_start_at(&gate, app).await;
    assert!(!database.has_row("1").await);
}

/// Middleware that cannot be set up: no worker of the HTTP server starts, after the port is bound.
struct Broken;
impl<S> Transform<S, ServiceRequest> for Broken
where
    S: Service<ServiceRequest, Response = ServiceResponse, Error = actix_web::Error>,
{
    type Response = ServiceResponse;
    type Error = actix_web::Error;
    type Transform = S;
    type InitError = ();
    type Future = std::future::Ready<Result<S, ()>>;
    fn new_transform(&self, _: S) -> Self::Future {
        std::future::ready(Err(()))
    }
}

#[actix_web::test]
async fn an_error_of_the_http_server_ends_serve_and_runs_the_shutdown_hook() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let app = app(Items::default())
        .register_routes(|cfg| {
            cfg.service(web::resource("/broken").wrap(Broken));
        })
        .on_ready(must_not_be_ready);
    let handle = app.server_handle();
    let error = fails_after_the_startup_hook(app, 0).await;
    assert!(
        error.to_string().contains("can not start server"),
        "{error}"
    );
    assert_eq!(handle.state(), ServerState::Stopped);
}

/// A start that fails with `app` after its startup hook; returns the error.
async fn fails_after_the_startup_hook(app: ArcAppBuilder, port: u16) -> io::Error {
    let journal = Journal::default();
    let serve = journaled(app, &journal).serve("127.0.0.1".into(), port);
    let error = soon("serve", serve).await.unwrap_err();
    assert_eq!(journal.entries(), CLEAN, "{error}");
    error
}

#[actix_web::test]
async fn shutdown_hook_runs_when_a_plugin_check_fails() {
    struct Refuses;
    #[async_trait::async_trait]
    impl ArcPlugin for Refuses {
        fn name(&self) -> &'static str {
            "refuses"
        }
        fn register(&self, builder: ArcAppBuilder) -> ArcAppBuilder {
            builder
        }
        async fn check(&self) -> io::Result<()> {
            Err(io::Error::other("no table"))
        }
    }
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let app = app(Items::default()).register_plugin(Refuses);
    let error = fails_after_the_startup_hook(app, 0).await;
    assert_eq!(error.to_string(), "plugin refuses cannot start: no table");
}

/// What the step was doing can still be running, for example a statement of it.
#[actix_web::test]
async fn a_cancelled_startup_hook_or_plugin_check_is_in_the_report() {
    struct Waits(Arc<Gate>);
    #[async_trait::async_trait]
    impl ArcPlugin for Waits {
        fn name(&self) -> &'static str {
            "waits"
        }
        fn register(&self, builder: ArcAppBuilder) -> ArcAppBuilder {
            builder
        }
        async fn check(&self) -> io::Result<()> {
            self.0.pass().await;
            Ok(())
        }
    }
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    for in_plugin in [false, true] {
        let gate = Gate::new();
        let waiting = gate.clone();
        let journal = Journal::default();
        let app = journaled(app(Items::default()), &journal).on_ready(must_not_be_ready);
        let app = if in_plugin {
            app.register_plugin(Waits(waiting))
        } else {
            app.on_startup(move || async move {
                waiting.pass().await;
                Ok(())
            })
        };
        let handle = app.server_handle();
        let serving = actix_web::rt::spawn(app.serve("127.0.0.1".into(), 0));
        gate.entered().await;
        handle.stop();
        end(serving).await.unwrap();
        assert_eq!(journal.entries(), ["startup", "shutdown, clean: false"]);
    }
}

#[actix_web::test]
async fn shutdown_hook_runs_when_the_port_is_taken() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    let error = fails_after_the_startup_hook(app(Items::default()), port).await;
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
}

#[actix_web::test]
async fn shutdown_hook_runs_when_the_database_file_is_missing() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::missing();
    let _env = settings(database.url(), &[]);
    let error = fails_after_the_startup_hook(app(Items::default()), 0).await;
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert!(error.to_string().contains(database.url()), "{error}");
}

#[actix_web::test]
async fn shutdown_hook_runs_when_the_second_startup_hook_fails() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let journal = Journal::default();
    let error = journaled(app(Items::default()), &journal)
        .on_startup(|| async { Err(io::Error::other("second")) })
        .serve("127.0.0.1".into(), 0)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "second");
    assert_eq!(journal.entries(), CLEAN);
}

#[actix_web::test]
async fn a_failed_first_startup_hook_runs_no_shutdown_hook() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let journal = Journal::default();
    let app = app(Items::default()).on_startup(|| async { Err(io::Error::other("first")) });
    let error = journaled(app, &journal)
        .serve("127.0.0.1".into(), 0)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "first");
    assert!(journal.entries().is_empty());
}

#[actix_web::test]
async fn hooks_run_in_order_and_shutdown_in_reverse() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let journal = Journal::default();
    let mut app = app(Items::default());
    for name in ["a", "b", "c"] {
        let (startup, shutdown) = (journal.clone(), journal.clone());
        app = app
            .on_startup(move || async move {
                startup.add(format!("{name} starts"));
                Ok(())
            })
            .on_shutdown(move |_| async move {
                shutdown.add(format!("{name} ends"));
                match name {
                    "a" => Err(io::Error::other("a failed")),
                    "b" => Err(io::Error::other("b failed")),
                    _ => panic!("c failed"),
                }
            });
    }
    let handle = app.server_handle();
    let (serving, _) = start_on_port(app).await;
    handle.stop();
    // Every hook ran, and the first failure is the result.
    let error = end(serving).await.unwrap_err();
    assert_eq!(error.to_string(), "shutdown hook panicked: c failed");
    assert_eq!(
        journal.entries(),
        ["a starts", "b starts", "c starts", "c ends", "b ends", "a ends"]
    );
}

/// A projector that panics stops the start with a panic, as before; the hook still runs.
#[actix_web::test]
async fn shutdown_hook_runs_when_the_start_panics() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.append("1").await;
    let _env = settings(database.url(), &[]);
    let journal = Journal::default();
    let app = app(Items {
        fail_for: Some("panic"),
        ..Items::default()
    });
    database.append("panic").await;
    let serve = journaled(app, &journal).serve("127.0.0.1".into(), 0);
    let panic = actix_web::rt::spawn(serve).await.unwrap_err();
    assert!(panic.is_panic());
    assert_eq!(journal.entries(), CLEAN);
}

// ---- the ready hook (#59)

#[actix_web::test]
async fn ready_hook_can_call_the_server() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.append("before").await;
    let _env = settings(database.url(), &[]);
    let journal = Journal::default();
    let hook = journal.clone();
    let app = app(Items::default()).on_ready(move |ready| async move {
        let address = ready.addresses()[0];
        // The event that was not projected yet is.
        hook.add(format!(
            "read {}",
            status(address, "GET", "/items/before").await
        ));
        hook.add(format!(
            "write {}",
            status(address, "POST", "/items/1").await
        ));
        assert_eq!(ready.state(), ServerState::Active);
        assert!(ready.projection_failures().is_empty());
        ready.handle().stop();
        Ok(())
    });
    soon("serve", app.serve("127.0.0.1".into(), 0))
        .await
        .unwrap();
    assert_eq!(journal.entries(), ["read 200", "write 201"]);
}

#[actix_web::test]
async fn ready_reports_the_real_port() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let (serving, ready) = start(app(Items::default())).await;
    let [address] = ready.addresses() else {
        panic!("{ready:?}");
    };
    assert_ne!(address.port(), 0);
    assert_eq!(status(*address, "GET", "/items/1").await, 404);
    ready.handle().stop();
    end(serving).await.unwrap();
}

fn must_not_be_ready(_: Ready) -> std::future::Ready<io::Result<()>> {
    panic!("the server is not ready")
}

#[actix_web::test]
async fn ready_hook_does_not_run_when_sync_fails() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.execute("DROP TABLE projection_checkpoints");
    let _env = settings(database.url(), &[]);
    let app = app(Items::default()).on_ready(must_not_be_ready);
    let error = fails_after_the_startup_hook(app, 0).await;
    assert!(
        error.to_string().contains("projection sync failed"),
        "{error}"
    );
}

#[actix_web::test]
async fn ready_hook_does_not_run_when_the_port_is_taken() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    let app = app(Items::default()).on_ready(must_not_be_ready);
    let error = fails_after_the_startup_hook(app, port).await;
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
}

/// The first hook fails while a request is in progress: the request still gets its answer.
#[actix_web::test]
async fn ready_hook_error_stops_the_server_and_is_returned() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let gate = Gate::new();
    let (slow, answered) = oneshot::channel();
    let waiting = gate.clone();
    let app = slow_route(app(Items::default()), &gate)
        .on_ready(move |ready| async move {
            let address = ready.addresses()[0];
            tokio::spawn(async move { slow.send(request(address, "GET", "/slow").await) });
            waiting.entered().await;
            waiting.open();
            Err(io::Error::new(
                io::ErrorKind::HostUnreachable,
                "no load balancer",
            ))
        })
        .on_ready(must_not_be_ready);
    let error = fails_after_the_startup_hook(app, 0).await;
    assert_eq!(error.kind(), io::ErrorKind::HostUnreachable);
    assert_eq!(error.to_string(), "no load balancer");
    assert!(answered.await.unwrap().ends_with("finished"));
}

#[actix_web::test]
async fn a_panicking_ready_hook_stops_the_server() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let app = app(Items::default()).on_ready(|_| async { panic!("a bug") });
    let error = fails_after_the_startup_hook(app, 0).await;
    assert_eq!(error.to_string(), "ready hook panicked: a bug");
}

/// A ready hook that never ends does not keep the server from stopping.
#[actix_web::test]
async fn stop_drops_a_waiting_ready_hook() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let app = app(Items::default()).on_ready(|ready| async move {
        ready.handle().stop();
        std::future::pending().await
    });
    soon("serve", app.serve("127.0.0.1".into(), 0))
        .await
        .unwrap();
}

#[actix_web::test]
async fn ready_lists_projections_that_failed_to_sync() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.append("good").await;
    let _env = settings(database.url(), &[]);
    // Built once, so that the next start catches up each aggregate by itself.
    let (serving, ready) = start(app(Items::default())).await;
    ready.handle().stop();
    end(serving).await.unwrap();
    database.append("bad").await;
    let (serving, ready) = start(app(Items {
        fail_for: Some("bad"),
        ..Items::default()
    }))
    .await;
    let [failure] = ready.projection_failures() else {
        panic!("{ready:?}");
    };
    assert_eq!(failure.projection, "items");
    assert_eq!(failure.aggregate, Some(("Item".into(), "bad".into())));
    ready.handle().stop();
    end(serving).await.unwrap();
}

// ---- supplied stores (#60)

#[actix_web::test]
async fn supplied_stores_keep_projectors_and_snapshot_policy() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.append("before").await;
    let _env = settings(database.url(), &[]);
    let url = database.url().to_owned();
    let app = ArcApp::builder()
        .register_aggregate_with_stores::<Item>(move |schema| {
            let url = url.clone();
            Box::pin(async move {
                let options = StoreOptions::new().with_schema(schema);
                build_stores_with(DatabaseDriver::Sqlite, &url, options).await
            })
        })
        .snapshot_policy(Some(SnapshotPolicy::EveryNEvents(2)))
        .register_projector(Items::default(), "items")
        .register_routes(routes);
    let (serving, ready) = start(app).await;
    let address = ready.addresses()[0];
    assert_eq!(status(address, "GET", "/items/before").await, 200);
    assert_eq!(status(address, "POST", "/items/1").await, 201);
    assert_eq!(status(address, "GET", "/items/1").await, 200);
    assert_eq!(database.count("snapshots"), 0);
    assert_eq!(status(address, "POST", "/items/1").await, 201);
    assert_eq!(database.count("snapshots"), 1);
    ready.handle().stop();
    end(serving).await.unwrap();
}

/// Needs no NATS server: the store is refused before Arc connects, and before the sync.
#[cfg(feature = "nats")]
#[actix_web::test]
async fn nats_with_stores_without_durable_publication_fails_before_the_port() {
    use arc_core::{event_store::InMemoryEventStore, read_model_store::InMemoryReadModelStore};
    use arc_web::helpers::es_stack::EsStores;
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[("EVENT_BUS", "nats")]);
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let app = ArcApp::builder()
        .register_aggregate_with_stores::<Item>(|_| {
            Box::pin(async {
                Ok(EsStores {
                    command_event_store: Box::new(InMemoryEventStore::new()),
                    projection_event_store: Box::new(InMemoryEventStore::new()),
                    read_model_store: Arc::new(InMemoryReadModelStore::new()),
                })
            })
        })
        .register_routes(routes);
    let port = taken.local_addr().unwrap().port();
    let error = fails_after_the_startup_hook(app, port).await;
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert!(
        error
            .to_string()
            .contains("durable event publication is unavailable"),
        "{error}"
    );
}

/// The factory is the application's: it runs after the startup hook, and its error ends the start.
#[actix_web::test]
async fn a_failing_store_factory_ends_the_start() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let app = ArcApp::builder()
        .register_aggregate_with_stores::<Item>(|_| {
            Box::pin(async { Err(io::Error::new(io::ErrorKind::TimedOut, "no stores")) })
        })
        .register_routes(routes);
    let error = fails_after_the_startup_hook(app, 0).await;
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(error.to_string(), "failed to initialize stores: no stores");
}

// ---- refused writes (#61)

#[actix_web::test]
async fn refused_writes_answer_503_while_reads_succeed() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let flag = Arc::new(AtomicBool::new(false));
    let refuse = flag.clone();
    // Two checks: one that refuses is enough.
    let app = app(Items::default())
        .refuse_writes_when(move || refuse.load(Ordering::SeqCst))
        .refuse_writes_when(|| false);
    let (serving, ready) = start(app).await;
    let address = ready.addresses()[0];
    assert_eq!(status(address, "POST", "/items/1").await, 201);
    flag.store(true, Ordering::SeqCst);
    for id in ["1", "2"] {
        let response = request(address, "POST", &format!("/items/{id}")).await;
        assert_eq!(status_of(&response), 503);
        assert!(response.contains("WritesRefused"), "{response}");
    }
    assert_eq!(status(address, "GET", "/items/1").await, 200);
    assert_eq!(database.count("events"), 1);
    ready.handle().stop();
    end(serving).await.unwrap();
}

#[actix_web::test]
async fn writes_resume_when_the_check_allows_them() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let flag = Arc::new(AtomicBool::new(true));
    let refuse = flag.clone();
    let app = app(Items::default()).refuse_writes_when(move || refuse.load(Ordering::SeqCst));
    let (serving, ready) = start(app).await;
    let address = ready.addresses()[0];
    assert_eq!(status(address, "POST", "/items/1").await, 503);
    assert_eq!(database.count("events"), 0);
    flag.store(false, Ordering::SeqCst);
    assert_eq!(status(address, "POST", "/items/1").await, 201);
    assert_eq!(status(address, "GET", "/items/1").await, 200);
    ready.handle().stop();
    end(serving).await.unwrap();
}

#[actix_web::test]
async fn activate_without_standby_is_an_error() {
    let app = app(Items::default());
    let error = app.server_handle().activate().await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert!(error.to_string().contains("start_in_standby"), "{error}");
}
