//! `ArcAppBuilder::start_in_standby` and `ServerHandle::activate` (ADR 0011), on SQLite.
use actix_web::{web, HttpResponse};
use arc_core::projection::ExternalProjectionError;
use arc_core::session::{SessionRecord, SessionStore, SessionStoreError};
use arc_web::helpers::config::DatabaseDriver;
use arc_web::helpers::es_stack;
use arc_web::{build_stores_with, SchemaSetup, StoreOptions};
use arc_web::{ArcApp, ArcAppBuilder, ProjectionEngines, ServerState};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;
use uuid::Uuid;

#[path = "support/app.rs"]
mod app;
#[path = "support/env_guard.rs"]
mod env_guard;

use app::*;

impl Database {
    /// Every table, index and trigger, and the number of rows of each table.
    fn contents(&self) -> Vec<String> {
        use diesel::{Connection, RunQueryDsl};
        #[derive(diesel::QueryableByName)]
        struct Object {
            #[diesel(sql_type = diesel::sql_types::Text)]
            kind: String,
            #[diesel(sql_type = diesel::sql_types::Text)]
            name: String,
        }
        let mut db = diesel::SqliteConnection::establish(self.url()).unwrap();
        let objects: Vec<Object> = diesel::sql_query(
            "SELECT type AS kind, name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY 1, 2",
        )
        .load(&mut db)
        .unwrap();
        objects
            .iter()
            .map(|object| match object.kind.as_str() {
                "table" => format!("{}: {}", object.name, self.count(&object.name)),
                kind => format!("{kind} {}", object.name),
            })
            .collect()
    }

    fn has_trigger(&self) -> bool {
        self.contents()
            .iter()
            .any(|object| object.starts_with("trigger"))
    }
}

/// What the routes of `arc-auth-jwt` and the projection endpoint do with these stores.
fn protected_routes(cfg: &mut web::ServiceConfig) {
    fn answered<T>(outcome: Result<T, SessionStoreError>) -> HttpResponse {
        match outcome {
            Ok(_) => HttpResponse::Ok().finish(),
            Err(SessionStoreError::Sink(_)) => HttpResponse::ServiceUnavailable().finish(),
            Err(_) => HttpResponse::NotFound().finish(),
        }
    }
    cfg.route(
        "/login/{jti}",
        web::post().to(
            |jti: web::Path<Uuid>, sessions: web::Data<dyn SessionStore>| async move {
                let record = SessionRecord {
                    jti: *jti,
                    actor_id: "someone".into(),
                    created_at_us: 1,
                    expires_at_us: i64::MAX,
                    revoked_at_us: None,
                };
                answered(sessions.record_session(record).await)
            },
        ),
    )
    .route(
        "/logout/{jti}",
        web::post().to(
            |jti: web::Path<Uuid>, sessions: web::Data<dyn SessionStore>| async move {
                answered(sessions.revoke(*jti, 2).await)
            },
        ),
    )
    .route(
        "/session/{jti}",
        web::get().to(
            |jti: web::Path<Uuid>, sessions: web::Data<dyn SessionStore>| async move {
                match sessions.is_valid(*jti, 2).await {
                    Ok(true) => HttpResponse::Ok().finish(),
                    Ok(false) => HttpResponse::Unauthorized().finish(),
                    Err(_) => HttpResponse::InternalServerError().finish(),
                }
            },
        ),
    )
    .route(
        "/rebuild",
        web::post().to(|engines: web::Data<ProjectionEngines>| async move {
            match engines.rebuild_projection("items").await {
                Ok(()) => HttpResponse::Ok().finish(),
                Err(error) => HttpResponse::Conflict().body(error.to_string()),
            }
        }),
    )
    .route(
        "/rebuild-all",
        web::post().to(
            |engine: web::Data<arc_core::projection::ProjectionEngine>| async move {
                match engine.rebuild_all().await {
                    Ok(()) => HttpResponse::Ok().finish(),
                    Err(error) => HttpResponse::Conflict().body(error.to_string()),
                }
            },
        ),
    )
    .route(
        "/deliver",
        web::post().to(
            |engine: web::Data<arc_core::projection::ProjectionEngine>| async move {
                // Refused before it is looked up. Otherwise it would be missing.
                let event = arc_core::event::Event::new(arc_core::event::NewEvent {
                    aggregate_type: "Item",
                    aggregate_id: "unknown",
                    sequence: 1,
                    event_type: "Created",
                    payload: serde_json::json!({}),
                });
                match engine.process_external_delivery(&event).await {
                    Err(ExternalProjectionError::EventStore(_)) => {
                        HttpResponse::ServiceUnavailable().finish()
                    }
                    Err(ExternalProjectionError::MissingEvent) => HttpResponse::NotFound().finish(),
                    _ => HttpResponse::InternalServerError().finish(),
                }
            },
        ),
    );
}

#[actix_web::test]
async fn standby_serves_reads_and_refuses_commands() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    // The copy that is the writer before.
    let old_session = Uuid::new_v4();
    let (serving, ready) = start(app(Items::default()).register_routes(protected_routes)).await;
    let address = ready.addresses()[0];
    assert_eq!(status(address, "POST", "/items/1").await, 201);
    let login = format!("/login/{old_session}");
    assert_eq!(status(address, "POST", &login).await, 200);
    ready.handle().stop();
    end(serving).await.unwrap();

    let standby = app(Items::default())
        .register_routes(protected_routes)
        .start_in_standby();
    let (serving, ready) = start(standby).await;
    let address = ready.addresses()[0];
    assert_eq!(ready.state(), ServerState::Standby);
    let new_session = Uuid::new_v4();
    let login = format!("/login/{new_session}");
    let logout = format!("/logout/{old_session}");
    let session = format!("/session/{old_session}");
    for (method, path, expected) in [
        ("GET", "/items/1", 200),
        ("POST", "/items/1", 503),
        ("POST", "/items/2", 503),
        ("GET", session.as_str(), 200),
        ("POST", login.as_str(), 503),
        ("POST", logout.as_str(), 503),
        ("GET", session.as_str(), 200),
        ("POST", "/rebuild", 409),
        ("POST", "/rebuild-all", 409),
        ("POST", "/deliver", 503),
    ] {
        assert_eq!(status(address, method, path).await, expected, "{path}");
    }
    assert_eq!(database.count("events"), 1);

    ready.handle().activate().await.unwrap();
    for (method, path, expected) in [
        ("POST", "/items/2", 201),
        ("POST", login.as_str(), 200),
        ("POST", logout.as_str(), 200),
        ("GET", session.as_str(), 401),
        ("POST", "/rebuild", 200),
        ("POST", "/rebuild-all", 200),
        ("POST", "/deliver", 404),
        ("GET", "/items/1", 200),
    ] {
        assert_eq!(status(address, method, path).await, expected, "{path}");
    }
    ready.handle().stop();
    end(serving).await.unwrap();
}

/// With everything on that a normal start would change or repair.
#[actix_web::test]
async fn standby_changes_nothing_in_the_database() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.append("unprojected").await;
    let _env = settings(
        database.url(),
        &[
            ("ARC_EVENTS_APPEND_ONLY", "true"),
            ("ARC_PROJECTIONS_CATCH_UP_SECS", "1"),
            ("ARC_PROJECTIONS_REBUILD", "all"),
        ],
    );
    let before = database.contents();
    let (serving, ready) = start(app(Items::default()).start_in_standby()).await;
    let address = ready.addresses()[0];
    assert_eq!(status(address, "GET", "/items/unprojected").await, 404);
    // Longer than the interval of the catch-up: this test is about something that must not come.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    assert_eq!(status(address, "GET", "/items/unprojected").await, 404);
    assert_eq!(status(address, "POST", "/items/1").await, 503);
    assert_eq!(database.contents(), before);
    ready.handle().stop();
    end(serving).await.unwrap();
    assert_eq!(database.contents(), before);
}

#[actix_web::test]
async fn standby_fails_on_a_missing_table_or_view() {
    let _lock = ENV_LOCK.lock().await;
    for (change, missing) in [
        ("DROP TABLE snapshots", "snapshots"),
        ("DROP TABLE jwt_sessions", "jwt_sessions"),
        (
            "DROP TABLE projection_checkpoints",
            "projection_checkpoints",
        ),
        ("DROP TABLE items", "view items"),
        (
            "ALTER TABLE events DROP COLUMN integrity_key_id; DROP TABLE event_publication_acks",
            "events.integrity_key_id, event_publication_acks",
        ),
    ] {
        let database = Database::new();
        database.execute(change);
        let before = database.contents();
        let _env = settings(database.url(), &[]);
        let ended = Arc::new(AtomicBool::new(false));
        let hook = ended.clone();
        let serve = app(Items::default())
            .start_in_standby()
            .on_ready(|_| async { panic!("the schema does not fit") })
            .on_shutdown(move |_| async move {
                hook.store(true, Ordering::SeqCst);
                Ok(())
            })
            .serve("127.0.0.1".into(), 0);
        let error = soon("serve", serve).await.unwrap_err();
        assert!(error.to_string().contains(missing), "{change}: {error}");
        assert!(ended.load(Ordering::SeqCst), "{change}");
        assert_eq!(database.contents(), before, "{change}");
    }
}

#[actix_web::test]
async fn activation_sets_up_syncs_and_then_accepts_writes() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.append("before").await;
    let _env = settings(database.url(), &[("ARC_EVENTS_APPEND_ONLY", "true")]);
    let gate = Gate::new();
    let standby = app(Items {
        gate: Some(gate.clone()),
        ..Items::default()
    })
    .start_in_standby();
    let (serving, ready) = start(standby).await;
    let address = ready.addresses()[0];
    let handle = ready.handle();
    let activation = tokio::spawn({
        let handle = handle.clone();
        async move { handle.activate().await }
    });
    // In the middle of the sync: the schema is set up, and writes are still refused.
    gate.entered().await;
    assert_eq!(handle.state(), ServerState::Activating);
    assert!(database.has_trigger());
    assert_eq!(status(address, "POST", "/items/1").await, 503);
    assert_eq!(status(address, "GET", "/items/before").await, 404);
    gate.open();
    let activation = soon("the activation", activation).await.unwrap().unwrap();
    assert!(activation.projection_failures.is_empty());
    assert_eq!(handle.state(), ServerState::Active);
    assert_eq!(status(address, "GET", "/items/before").await, 200);
    gate.open();
    assert_eq!(status(address, "POST", "/items/1").await, 201);
    assert_eq!(status(address, "GET", "/items/1").await, 200);
    // Again: the same answer, and no second sync, which would wait at the gate.
    soon("the answer", handle.activate()).await.unwrap();
    handle.stop();
    end(serving).await.unwrap();
}

/// Arc's SQLite stores, which record every schema setup they are asked for. `fail` ends one.
fn recorded(
    database: &Database,
    setups: &Arc<Mutex<Vec<SchemaSetup>>>,
    fail: &Arc<AtomicUsize>,
) -> ArcAppBuilder {
    let (url, setups, fail) = (database.url().to_owned(), setups.clone(), fail.clone());
    ArcApp::builder()
        .register_aggregate_with_stores::<Item>(move |schema| {
            let url = url.clone();
            setups.lock().unwrap().push(schema);
            let fails = schema == SchemaSetup::Run
                && fail.load(Ordering::SeqCst) > 0
                && fail.fetch_sub(1, Ordering::SeqCst) > 0;
            Box::pin(async move {
                if fails {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "no lock"));
                }
                let options = StoreOptions::new().with_schema(schema);
                build_stores_with(DatabaseDriver::Sqlite, &url, options).await
            })
        })
        .register_projector(Items::default(), "items")
        .register_routes(routes)
        .start_in_standby()
}

#[actix_web::test]
async fn a_failed_activation_keeps_refusing_and_can_be_repeated() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.append("before").await;
    let _env = settings(database.url(), &[]);
    let (setups, fail) = (Arc::default(), Arc::new(AtomicUsize::new(1)));
    let (serving, ready) = start(recorded(&database, &setups, &fail)).await;
    let address = ready.addresses()[0];
    let handle = ready.handle();
    let error = handle.activate().await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(error.to_string().contains("no lock"), "{error}");
    assert_eq!(handle.state(), ServerState::Standby);
    assert_eq!(status(address, "POST", "/items/1").await, 503);
    assert_eq!(status(address, "GET", "/items/before").await, 404);

    handle.activate().await.unwrap();
    assert_eq!(handle.state(), ServerState::Active);
    assert_eq!(status(address, "POST", "/items/1").await, 201);
    assert_eq!(status(address, "GET", "/items/before").await, 200);
    use SchemaSetup::{CheckOnly, Run};
    assert_eq!(*setups.lock().unwrap(), [CheckOnly, Run, Run]);
    handle.stop();
    end(serving).await.unwrap();
}

/// A projector with a bug panics in a start. In an activation, that must not end the server.
#[actix_web::test]
async fn a_panic_in_an_activation_is_its_error() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.append("panic").await;
    let _env = settings(database.url(), &[]);
    let standby = app(Items {
        fail_for: Some("panic"),
        ..Items::default()
    })
    .start_in_standby();
    let (serving, ready) = start(standby).await;
    let error = ready.handle().activate().await.unwrap_err();
    assert!(error.to_string().contains("panicked"), "{error}");
    assert_eq!(ready.handle().state(), ServerState::Standby);
    let address = ready.addresses()[0];
    assert_eq!(status(address, "GET", "/items/panic").await, 404);
    ready.handle().stop();
    end(serving).await.unwrap();
}

/// A readiness route answers by the state of the handle.
#[actix_web::test]
async fn state_tells_standby_and_active_apart() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    for (standby, first) in [(false, ServerState::Active), (true, ServerState::Standby)] {
        let mut app = app(Items::default());
        if standby {
            app = app.start_in_standby();
        }
        let handle = app.server_handle();
        let route = handle.clone();
        let app = app.register_routes(move |cfg| {
            let handle = route.clone();
            cfg.route(
                "/state",
                web::get().to(move || {
                    let state = format!("{:?}", handle.state());
                    async { state }
                }),
            );
        });
        assert_eq!(handle.state(), ServerState::Starting);
        let (serving, ready) = start(app).await;
        let address = ready.addresses()[0];
        assert_eq!((ready.state(), handle.state()), (first, first));
        let body = request(address, "GET", "/state").await;
        assert!(body.ends_with(&format!("{first:?}")), "{body}");
        if standby {
            handle.activate().await.unwrap();
            let body = request(address, "GET", "/state").await;
            assert!(body.ends_with("Active"), "{body}");
        }
        handle.stop();
        end(serving).await.unwrap();
        assert_eq!(handle.state(), ServerState::Stopped);
    }
}

#[actix_web::test]
async fn stop_in_standby_runs_the_shutdown_hook() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let (reports, report) = oneshot::channel();
    let standby = app(Items::default())
        .start_in_standby()
        .on_shutdown(move |report| async move {
            reports.send(report).unwrap();
            Ok(())
        });
    let (serving, ready) = start(standby).await;
    ready.handle().stop();
    end(serving).await.unwrap();
    assert!(report.await.unwrap().is_clean());
    let error = ready.handle().activate().await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Interrupted);
}

/// The one who waits is a request handler: the server waits for the request, so the request must
/// not wait for the server.
#[actix_web::test]
async fn stop_during_activation_answers_its_caller() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    database.append("before").await;
    let _env = settings(database.url(), &[]);
    let gate = Gate::new();
    let (reports, report) = oneshot::channel();
    let standby = app(Items {
        gate: Some(gate.clone()),
        ..Items::default()
    })
    .start_in_standby()
    .on_shutdown(move |report| async move {
        reports.send(report).unwrap();
        Ok(())
    });
    let handle = standby.server_handle();
    let activate = handle.clone();
    let standby = standby.register_routes(move |cfg| {
        let handle = activate.clone();
        cfg.route(
            "/activate",
            web::post().to(move || {
                let handle = handle.clone();
                async move {
                    let error = handle.activate().await.unwrap_err();
                    format!("{:?}", error.kind())
                }
            }),
        );
    });
    let (serving, ready) = start(standby).await;
    let address = ready.addresses()[0];
    let asked = tokio::spawn(async move { request(address, "POST", "/activate").await });
    gate.entered().await;
    handle.stop();
    let body = soon("the answer", asked).await.unwrap();
    assert!(body.ends_with("Interrupted"), "{body}");
    end(serving).await.unwrap();
    let report = report.await.unwrap();
    assert!(report.work_cut_off && !report.is_clean());
}

#[actix_web::test]
async fn activation_before_the_port_opens_waits() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let gate = Gate::new();
    let hook = gate.clone();
    let standby = app(Items::default())
        .start_in_standby()
        .on_startup(move || async move {
            hook.pass().await;
            Ok(())
        });
    let handle = standby.server_handle();
    let mut activation = Box::pin(handle.activate());
    let starting = tokio::spawn(async move {
        gate.entered().await;
        gate
    });
    // Polled once: the request is made before the server starts.
    assert!(
        tokio::time::timeout(std::time::Duration::ZERO, &mut activation)
            .await
            .is_err()
    );
    let (sent, ready) = oneshot::channel();
    let serving = actix_web::rt::spawn(
        standby
            .on_ready(|ready| async move {
                let _ = sent.send(ready.state());
                Ok(())
            })
            .serve("127.0.0.1".into(), 0),
    );
    let gate = soon("the startup hook", starting).await.unwrap();
    assert_eq!(handle.state(), ServerState::Starting);
    gate.open();
    soon("the activation", activation).await.unwrap();
    // The ready hook saw the standby that was there when the port opened.
    assert_eq!(ready.await.unwrap(), ServerState::Standby);
    assert_eq!(handle.state(), ServerState::Active);
    handle.stop();
    end(serving).await.unwrap();
}

/// A builder that is dropped, and a start that fails, answer too.
#[actix_web::test]
async fn activation_of_a_server_that_never_runs_fails() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::missing();
    let _env = settings(database.url(), &[]);
    let standby = app(Items::default()).start_in_standby();
    let handle = standby.server_handle();
    let waiting = handle.activate();
    drop(standby);
    let error = soon("the answer", waiting).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Interrupted);

    let standby = app(Items::default()).start_in_standby();
    let handle = standby.server_handle();
    let waiting = tokio::spawn(async move { handle.activate().await });
    standby.serve("127.0.0.1".into(), 0).await.unwrap_err();
    let error = soon("the answer", waiting).await.unwrap().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Interrupted);
}

#[actix_web::test]
async fn standby_refuses_a_supplied_stack() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    let stack: es_stack::SharedStack<Item> =
        es_stack::build_with_driver(DatabaseDriver::Sqlite, database.url(), vec![], None)
            .await
            .unwrap()
            .into();
    let error = ArcApp::builder()
        .register_aggregate_with_stack(stack)
        .register_routes(routes)
        .start_in_standby()
        .serve("127.0.0.1".into(), 0)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert!(error.to_string().contains("standby"), "{error}");
}

/// Opening the journal creates its table: that must not be in the database of the writer.
#[actix_web::test]
async fn standby_refuses_an_access_journal_in_the_application_database() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let journal = Database::missing();
    for (path, starts) in [(database.url(), false), (journal.url(), true)] {
        let _env = settings(
            database.url(),
            &[
                ("ACCESS_LOG_DRIVER", "sqlite"),
                ("ACCESS_LOG_SQLITE_PATH", path),
            ],
        );
        let before = database.contents();
        let standby = app(Items::default()).start_in_standby();
        if starts {
            let (serving, ready) = start(standby).await;
            ready.handle().stop();
            end(serving).await.unwrap();
        } else {
            let error = standby.serve("127.0.0.1".into(), 0).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(
                error.to_string().contains("ACCESS_LOG_SQLITE_PATH"),
                "{error}"
            );
        }
        assert_eq!(database.contents(), before);
    }
}

#[actix_web::test]
async fn a_read_in_standby_is_written_to_the_access_journal() {
    let _lock = ENV_LOCK.lock().await;
    let (database, journal) = (Database::new(), Database::missing());
    let _env = settings(
        database.url(),
        &[
            ("ACCESS_LOG_DRIVER", "sqlite"),
            ("ACCESS_LOG_SQLITE_PATH", journal.url()),
        ],
    );
    let before = database.contents();
    let app = app(Items::default())
        .register_routes(audited_route)
        .start_in_standby();
    let (serving, ready) = start(app).await;
    assert_eq!(journal.count("access_log"), 0);
    let address = ready.addresses()[0];
    assert_eq!(status(address, "GET", "/audited/1").await, 200);
    assert_eq!(journal.count("access_log"), 1);
    assert_eq!(database.contents(), before);
    ready.handle().stop();
    end(serving).await.unwrap();
}

/// A rolling deploy with one writer: the new copy starts next to the old one.
#[actix_web::test]
async fn handover_keeps_reads_succeeding() {
    let _lock = ENV_LOCK.lock().await;
    let database = Database::new();
    let _env = settings(database.url(), &[]);
    // The lock belongs to the application. The old copy holds it from its startup hook on.
    let writer = Arc::new(tokio::sync::Mutex::new(()));
    let held = Arc::new(Mutex::new(None));
    let (lock, keep, release) = (writer.clone(), held.clone(), held.clone());
    let old = app(Items::default())
        .on_startup(move || async move {
            *keep.lock().unwrap() = Some(lock.lock_owned().await);
            Ok(())
        })
        .on_shutdown(move |report| async move {
            assert!(report.is_clean());
            release.lock().unwrap().take();
            Ok(())
        });
    let (old_serving, old) = start(old).await;
    let old_address = old.addresses()[0];
    assert_eq!(status(old_address, "POST", "/items/1").await, 201);

    let copies = Arc::new(Mutex::new(vec![old_address]));
    let finished = Arc::new(AtomicBool::new(false));
    let client = tokio::spawn(read_until(finished.clone(), copies.clone(), "/items/1"));

    // The new copy waits for the lock while it serves reads, and then activates itself.
    let (active, activated) = oneshot::channel();
    let lock = writer.clone();
    let new = app(Items::default())
        .start_in_standby()
        .on_ready(move |ready| async move {
            tokio::spawn(async move {
                let guard = lock.lock_owned().await;
                let _ = active.send((ready.handle().activate().await, guard));
            });
            Ok(())
        });
    let (new_serving, new) = start(new).await;
    let new_address = new.addresses()[0];
    copies.lock().unwrap().push(new_address);
    assert_eq!(status(new_address, "POST", "/items/2").await, 503);
    assert_eq!(status(old_address, "POST", "/items/2").await, 201);

    old.handle().stop();
    end(old_serving).await.unwrap();
    let (outcome, _guard) = soon("the activation", activated).await.unwrap();
    outcome.unwrap();
    assert_eq!(status(new_address, "POST", "/items/3").await, 201);
    for id in ["1", "2", "3"] {
        let path = format!("/items/{id}");
        assert_eq!(status(new_address, "GET", &path).await, 200);
    }
    assert_eq!(database.count("events"), 3);
    finished.store(true, Ordering::SeqCst);
    assert!(soon("the client", client).await.unwrap() > 0);
    new.handle().stop();
    end(new_serving).await.unwrap();
}
