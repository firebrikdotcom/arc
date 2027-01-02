//! The server hooks of `ArcAppBuilder` (ADR 0010), on SQLite.
use actix_web::web;
use arc_web::ServerState;
use std::io;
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
    end(serving).await.unwrap();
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
