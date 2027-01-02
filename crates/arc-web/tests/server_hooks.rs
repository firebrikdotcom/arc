//! The server hooks of `ArcAppBuilder` (ADR 0010), on SQLite.
use actix_web::web;
use arc_web::ServerState;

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
