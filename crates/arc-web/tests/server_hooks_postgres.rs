//! The server hooks of `ArcAppBuilder` (ADR 0011) on PostgreSQL. Against a live database when
//! `ARC_POSTGRES_TEST_DATABASE_URL` is set; otherwise the tests return early.
#![cfg(feature = "postgres")]
use actix_web::web;
use arc_core::aggregate::{Aggregate, Command};
use arc_core::command_bus::{CommandBus, CommandBusError, CommandContext, SnapshotPolicy};
use arc_core::event::{Event, NewEvent};
use arc_core::event_store::{EventStoreError, EventStoreResult, VersionCheck};
use arc_web::helpers::config::DatabaseDriver;
use arc_web::http::errors::AppError;
use arc_web::{build_stores_with, StoreOptions, WriteGuard};
use arc_web::{ArcApp, ArcAppBuilder, ServerHandle};
use sqlx_core::{
    connection::Connection as _, query::query, query_scalar::query_scalar, raw_sql::raw_sql,
};
use sqlx_postgres::PgConnection;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;

#[path = "support/app.rs"]
mod app;
#[path = "support/env_guard.rs"]
mod env_guard;
#[path = "support/postgres.rs"]
mod postgres;

use app::*;
use postgres::Schema;

/// Refuses every write while the flag is set.
struct Refuse(Arc<AtomicBool>);
#[async_trait::async_trait]
impl WriteGuard for Refuse {
    async fn check(&self, _: &mut PgConnection) -> EventStoreResult<()> {
        if self.0.load(Ordering::SeqCst) {
            return Err(EventStoreError::WritesRefused);
        }
        Ok(())
    }
}

/// [`app`] with Arc's stores on `schema`, and `guard` in them.
fn guarded(schema: &Schema, guard: Arc<dyn WriteGuard>) -> ArcAppBuilder {
    let url = schema.url.clone();
    ArcApp::builder()
        .register_aggregate_with_stores::<Item>(move |setup| {
            let (url, guard) = (url.clone(), guard.clone());
            Box::pin(async move {
                let options = StoreOptions::new()
                    .with_schema(setup)
                    .with_write_guard(guard);
                build_stores_with(DatabaseDriver::Postgres, &url, options).await
            })
        })
        .register_projector(Items::default(), "items")
        .register_routes(routes)
}

/// Run `inside` with the command bus of a running server.
async fn with_bus<T: Send + 'static>(
    app: ArcAppBuilder,
    inside: impl AsyncFnOnce(Arc<CommandBus<Item>>, std::net::SocketAddr) -> T,
) -> T {
    let (send, bus) = oneshot::channel();
    let slot = BusSlot(std::sync::Mutex::new(Some(send)));
    let app = app.register_routes(|cfg| {
        cfg.route(
            "/bus",
            web::get().to(
                |bus: web::Data<CommandBus<Item>>, slot: web::Data<BusSlot>| async move {
                    let _ = slot
                        .0
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap()
                        .send(bus.into_inner());
                    "sent"
                },
            ),
        );
    });
    let (serving, ready) = start(app.register_data(Arc::new(slot))).await;
    let address = ready.addresses()[0];
    request(address, "GET", "/bus").await;
    let result = inside(bus.await.unwrap(), address).await;
    ready.handle().stop();
    end(serving).await.unwrap();
    result
}
struct BusSlot(std::sync::Mutex<Option<oneshot::Sender<Arc<CommandBus<Item>>>>>);

fn ctx() -> CommandContext {
    CommandContext::for_actor("test")
}

#[actix_web::test]
async fn a_refusing_write_guard_stores_nothing() {
    let _lock = ENV_LOCK.lock().await;
    let Some(schema) = Schema::with_view().await else {
        return;
    };
    let _env = settings(&schema.url, &[("ARC_FORGETTABLE_PAYLOADS", "true")]);
    let refuse = Arc::new(AtomicBool::new(false));
    let app = guarded(&schema, Arc::new(Refuse(refuse.clone())))
        .snapshot_policy(Some(SnapshotPolicy::EveryNEvents(1)));
    with_bus(app, async |bus, address| {
        let event = bus.dispatch(Create("1".into()), ctx()).await.unwrap();
        // An event for the relay, stored before the guard refuses.
        let mut queued = event[0].clone();
        queued.event_id = uuid::Uuid::new_v4();
        queued.aggregate_id = "queued".into();
        let id = queued.event_id;
        let store = bus.event_store();
        store
            .append_to_with_publication("Item", "queued", VersionCheck::New, vec![queued])
            .await
            .unwrap();
        let before = schema.contents().await;
        let cursor = "SELECT last_event_id FROM event_publication_cursors";
        let cursor_before = schema.number(cursor).await;
        assert_eq!(schema.count("snapshots").await, 1);

        refuse.store(true, Ordering::SeqCst);
        // With a snapshot due.
        let error = bus.dispatch(Create("1".into()), ctx()).await.unwrap_err();
        assert!(error.is_writes_refused(), "{error}");
        assert_eq!(status(address, "POST", "/items/2").await, 503);
        let error = bus.erase_subject("somebody").await.unwrap_err();
        assert!(matches!(error, EventStoreError::WritesRefused), "{error}");
        store.acknowledge_publications(&[id]).await.unwrap();
        let error = store.flush_publications().await.unwrap_err();
        assert!(matches!(error, EventStoreError::WritesRefused), "{error}");
        assert_eq!(schema.contents().await, before);
        assert_eq!(schema.number(cursor).await, cursor_before);
        assert_eq!(status(address, "GET", "/items/1").await, 200);

        refuse.store(false, Ordering::SeqCst);
        store.flush_publications().await.unwrap();
        assert!(schema.number(cursor).await > cursor_before);
    })
    .await;
}

/// The same aggregate with stores of its own each time, as two registrations have.
async fn bus_with(schema: &Schema, guard: Arc<dyn WriteGuard>) -> CommandBus<Item> {
    let options = StoreOptions::new().with_write_guard(guard);
    let stores = build_stores_with(DatabaseDriver::Postgres, &schema.url, options)
        .await
        .unwrap();
    CommandBus::new(
        stores.command_event_store,
        Box::new(arc_core::event_bus::InProcessEventBus::new()),
    )
}

#[actix_web::test]
async fn a_transaction_over_two_aggregates_shares_one_guard() {
    let _lock = ENV_LOCK.lock().await;
    let Some(schema) = Schema::empty().await else {
        return;
    };
    let _env = settings(&schema.url, &[]);
    let refuse = Arc::new(AtomicBool::new(false));
    let guard: Arc<dyn WriteGuard> = Arc::new(Refuse(refuse.clone()));
    let first = &bus_with(&schema, guard.clone()).await;
    let second = &bus_with(&schema, guard).await;
    let other = &bus_with(&schema, Arc::new(Refuse(Arc::default()))).await;
    async fn both(
        first: &CommandBus<Item>,
        second: &CommandBus<Item>,
        ids: [&'static str; 2],
    ) -> Result<(), CommandBusError> {
        first
            .transaction(|tx| async move {
                tx.dispatch(first, Create(ids[0].into()), ctx()).await?;
                tx.dispatch(second, Create(ids[1].into()), ctx()).await?;
                Ok(())
            })
            .await
    }
    both(first, second, ["a", "b"]).await.unwrap();
    assert_eq!(schema.count("events").await, 2);

    let error = both(first, other, ["c", "d"]).await.unwrap_err();
    assert!(error.to_string().contains("write guard"), "{error}");
    refuse.store(true, Ordering::SeqCst);
    let error = both(first, second, ["e", "f"]).await.unwrap_err();
    assert!(error.is_writes_refused(), "{error}");
    assert_eq!(schema.count("events").await, 2);
}

/// An aggregate of another type than [`Item`].
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Label(i64);
#[derive(Clone)]
struct Attach(String);
impl Command for Attach {
    fn aggregate_id(&self) -> &str {
        &self.0
    }
}
#[async_trait::async_trait]
impl Aggregate for Label {
    type Command = Attach;
    type Event = ();
    type Error = ItemError;
    fn aggregate_type() -> &'static str {
        "Label"
    }
    fn version(&self) -> i64 {
        self.0
    }
    async fn handle(&self, command: Attach) -> Result<Vec<Event>, ItemError> {
        Ok(vec![Event::new(NewEvent {
            aggregate_type: "Label",
            aggregate_id: &command.0,
            sequence: self.0 + 1,
            event_type: "Attached",
            payload: serde_json::json!({}),
        })])
    }
    fn apply(&mut self, event: &Event) {
        self.0 = event.sequence;
    }
}

#[actix_web::test]
async fn a_server_saves_two_aggregate_types_under_one_guard_or_neither() {
    let _lock = ENV_LOCK.lock().await;
    let Some(schema) = Schema::with_view().await else {
        return;
    };
    let _env = settings(&schema.url, &[]);
    let refuse = Arc::new(AtomicBool::new(false));
    let guard: Arc<dyn WriteGuard> = Arc::new(Refuse(refuse.clone()));
    async fn both(
        id: web::Path<String>,
        items: web::Data<CommandBus<Item>>,
        labels: web::Data<CommandBus<Label>>,
    ) -> Result<&'static str, AppError> {
        let (id, items, labels) = (&id, &items, &labels);
        items
            .transaction(|tx| async move {
                tx.dispatch(items, Create(id.to_string()), ctx()).await?;
                tx.dispatch(labels, Attach(id.to_string()), ctx()).await?;
                Ok::<_, CommandBusError>(())
            })
            .await?;
        Ok("saved")
    }
    let url = schema.url.clone();
    let app = guarded(&schema, guard.clone())
        .register_aggregate_with_stores::<Label>(move |setup| {
            let options = StoreOptions::new()
                .with_schema(setup)
                .with_write_guard(guard.clone());
            let url = url.clone();
            Box::pin(
                async move { build_stores_with(DatabaseDriver::Postgres, &url, options).await },
            )
        })
        .register_routes(|cfg| {
            cfg.route("/both/{id}", web::post().to(both));
        });
    let (serving, ready) = start(app).await;
    let address = ready.addresses()[0];
    let saved = |kind: &str| format!("SELECT COUNT(*) FROM events WHERE aggregate_type = '{kind}'");

    assert_eq!(status(address, "POST", "/both/1").await, 200);
    assert_eq!(schema.number(&saved("Item")).await, 1);
    assert_eq!(schema.number(&saved("Label")).await, 1);

    refuse.store(true, Ordering::SeqCst);
    assert_eq!(status(address, "POST", "/both/2").await, 503);
    assert_eq!(schema.count("events").await, 2);
    assert_eq!(status(address, "GET", "/items/2").await, 404);
    ready.handle().stop();
    end(serving).await.unwrap();
}

// ---- standby (#62)

/// A schema that a normal start has set up, with one event that is not projected yet.
async fn prepared() -> Option<Schema> {
    let schema = Schema::with_view().await?;
    let _env = settings(&schema.url, &[("ACCESS_LOG_DRIVER", "postgres")]);
    let (serving, ready) = start(app(Items::default())).await;
    ready.handle().stop();
    end(serving).await.unwrap();
    append(
        &arc_es_postgres::PostgresEventStore::with_pool(schema.pool.clone()),
        "unprojected",
    )
    .await;
    Some(schema)
}

#[actix_web::test]
async fn standby_changes_nothing_in_the_database() {
    let _lock = ENV_LOCK.lock().await;
    let Some(schema) = prepared().await else {
        return;
    };
    let _env = settings(
        &schema.url,
        &[
            ("ACCESS_LOG_DRIVER", "postgres"),
            ("ARC_EVENTS_APPEND_ONLY", "true"),
            ("ARC_PROJECTIONS_CATCH_UP_SECS", "1"),
            ("ARC_PROJECTIONS_REBUILD", "all"),
        ],
    );
    let before = schema.contents().await;
    let standby = app(Items::default())
        .register_routes(audited_route)
        .start_in_standby();
    let (serving, ready) = start(standby).await;
    let address = ready.addresses()[0];
    // Longer than the interval of the catch-up: this test is about something that must not come.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    assert_eq!(status(address, "GET", "/items/unprojected").await, 404);
    assert_eq!(status(address, "POST", "/items/1").await, 503);
    assert_eq!(schema.contents().await, before);
    // The one thing that standby writes: who read regulated data.
    assert_eq!(schema.count("access_log").await, 0);
    assert_eq!(status(address, "GET", "/audited/1").await, 200);
    assert_eq!(schema.count("access_log").await, 1);
    schema.execute("DELETE FROM access_log").await;
    ready.handle().stop();
    end(serving).await.unwrap();
    assert_eq!(schema.contents().await, before);
}

#[actix_web::test]
async fn standby_names_missing_schema_and_creates_nothing() {
    let _lock = ENV_LOCK.lock().await;
    for (change, missing) in [
        ("DROP TABLE items", "view items"),
        ("DROP TABLE jwt_sessions", "jwt_sessions"),
        ("DROP TABLE access_log", "access_log"),
        (
            "DROP TABLE projection_checkpoints",
            "projection_checkpoints",
        ),
        (
            "ALTER TABLE events DROP COLUMN integrity_key_id; \
             ALTER TABLE events ALTER COLUMN payload TYPE JSONB; DROP TABLE snapshots",
            "events.payload as json (it is jsonb), events.integrity_key_id, snapshots",
        ),
        // Nothing of Arc's is left.
        (
            "DROP TABLE events, snapshots, event_publications, event_publication_cursors, \
             event_publication_acks, projection_checkpoints, jwt_sessions, access_log, users_view",
            "events, snapshots, event_publication_cursors, event_publication_acks",
        ),
    ] {
        let Some(schema) = prepared().await else {
            return;
        };
        schema.execute(change).await;
        let before = schema.contents().await;
        let _env = settings(&schema.url, &[("ACCESS_LOG_DRIVER", "postgres")]);
        let serve = app(Items::default())
            .start_in_standby()
            .on_ready(|_| async { panic!("the schema does not fit") })
            .serve("127.0.0.1".into(), 0);
        let error = soon("serve", serve).await.unwrap_err();
        assert!(error.to_string().contains(missing), "{change}: {error}");
        assert_eq!(schema.contents().await, before, "{change}");
    }
}

#[actix_web::test]
async fn activation_sets_up_syncs_and_then_accepts_writes() {
    let _lock = ENV_LOCK.lock().await;
    let Some(schema) = prepared().await else {
        return;
    };
    let _env = settings(
        &schema.url,
        &[
            ("ACCESS_LOG_DRIVER", "postgres"),
            ("ARC_EVENTS_APPEND_ONLY", "true"),
        ],
    );
    let gate = Gate::new();
    let standby = app(Items {
        gate: Some(gate.clone()),
        ..Items::default()
    })
    .start_in_standby();
    let (serving, ready) = start(standby).await;
    let (address, handle) = (ready.addresses()[0], ready.handle());
    let activation = tokio::spawn({
        let handle = handle.clone();
        async move { handle.activate().await }
    });
    gate.entered().await;
    let triggers = schema.contents().await;
    let trigger = |object: &String| object.starts_with("trigger arc_events");
    assert!(triggers.iter().any(trigger), "{triggers:?}");
    assert_eq!(status(address, "POST", "/items/1").await, 503);
    assert_eq!(status(address, "GET", "/items/unprojected").await, 404);
    gate.open();
    soon("the activation", activation).await.unwrap().unwrap();
    assert_eq!(status(address, "GET", "/items/unprojected").await, 200);
    gate.open();
    assert_eq!(status(address, "POST", "/items/1").await, 201);
    handle.stop();
    end(serving).await.unwrap();
}

/// The fence of `docs/server-hooks.md`: the writer's number is in the database, and every write
/// checks it in its own transaction.
struct Epoch(Arc<AtomicI64>);
#[async_trait::async_trait]
impl WriteGuard for Epoch {
    async fn check(&self, conn: &mut PgConnection) -> EventStoreResult<()> {
        let current: i64 = query_scalar("SELECT epoch FROM writer FOR SHARE")
            .fetch_one(conn)
            .await
            .map_err(|error| EventStoreError::database(error.to_string()))?;
        if current == self.0.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(EventStoreError::WritesRefused)
        }
    }
}

// The code of `docs/server-hooks.md`, with one change: a lock for each test schema.

const ANSWER: Duration = Duration::from_secs(5);

/// PostgreSQL ends the session, and with it the lock, 25 seconds after it last heard from a lost host.
const KEEPALIVE: &str = "SET tcp_keepalives_idle = 10; SET tcp_keepalives_interval = 5; \
    SET tcp_keepalives_count = 3; SET tcp_user_timeout = 25000";

async fn take_lock(url: &str) -> PgConnection {
    loop {
        match tokio::time::timeout(ANSWER, try_lock(url)).await {
            Ok(Ok(Some(lock))) => return lock,
            Ok(Ok(None)) => {}
            Ok(Err(error)) => tracing::warn!(%error, "cannot ask for the writer lock"),
            Err(_) => tracing::warn!("no answer about the writer lock"),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn try_lock(url: &str) -> Result<Option<PgConnection>, sqlx_core::Error> {
    let mut connection = PgConnection::connect(url).await?;
    raw_sql(KEEPALIVE).execute(&mut connection).await?;
    let taken: bool = query_scalar("SELECT pg_try_advisory_lock(hashtext(current_schema()))")
        .fetch_one(&mut connection)
        .await?;
    if taken {
        return Ok(Some(connection));
    }
    connection.close().await?;
    Ok(None)
}

async fn hold(mut lock: PgConnection, server: ServerHandle, mut release: oneshot::Receiver<()>) {
    loop {
        tokio::select! {
            _ = &mut release => break,
            () = tokio::time::sleep(ANSWER) => {
                let alive = query("SELECT 1").execute(&mut lock);
                let answer = tokio::time::timeout(ANSWER, alive).await;
                if !matches!(answer, Ok(Ok(_))) {
                    server.stop();
                    return;
                }
            }
        }
    }
    let _ = lock.close().await;
}

/// Become the writer: writes of the one before are refused from here on.
async fn next_epoch(lock: &mut PgConnection, epoch: &AtomicI64) -> std::io::Result<()> {
    let next = query_scalar("UPDATE writer SET epoch = epoch + 1 RETURNING epoch").fetch_one(lock);
    let mine: i64 = tokio::time::timeout(Duration::from_secs(30), next)
        .await?
        .map_err(std::io::Error::other)?;
    epoch.store(mine, Ordering::SeqCst);
    Ok(())
}

/// The lock in the startup hook.
fn locked(app: ArcAppBuilder, url: &str, epoch: Arc<AtomicI64>) -> ArcAppBuilder {
    let server = app.server_handle();
    let (release, released) = oneshot::channel();
    let lock_url = url.to_owned();
    app.on_startup(move || async move {
        let mut lock = take_lock(&lock_url).await;
        next_epoch(&mut lock, &epoch).await?;
        tokio::spawn(hold(lock, server, released));
        Ok(())
    })
    .on_shutdown(move |_| async move {
        let _ = release.send(());
        Ok(())
    })
}

/// The lock in standby. `activated` gets what `activate` returned.
fn locked_in_standby(
    app: ArcAppBuilder,
    url: &str,
    epoch: Arc<AtomicI64>,
    activated: oneshot::Sender<std::io::Result<()>>,
) -> ArcAppBuilder {
    let (release, mut released) = oneshot::channel();
    let lock_url = url.to_owned();
    app.start_in_standby()
        .on_ready(move |ready| async move {
            let server = ready.handle();
            tokio::spawn(async move {
                let mut lock = tokio::select! {
                    lock = take_lock(&lock_url) => lock,
                    _ = &mut released => return,
                };
                if let Err(error) = next_epoch(&mut lock, &epoch).await {
                    tracing::error!(%error, "no epoch");
                    return server.stop();
                }
                tokio::spawn(hold(lock, server.clone(), released));
                let outcome = server.activate().await;
                if let Err(error) = &outcome {
                    tracing::error!(%error, "not activated");
                    server.stop();
                }
                let _ = activated.send(outcome.map(drop));
            });
            Ok(())
        })
        .on_shutdown(move |_| async move {
            let _ = release.send(());
            Ok(())
        })
}

const WRITER: &str = "CREATE TABLE writer (epoch BIGINT NOT NULL); INSERT INTO writer VALUES (0)";

/// End the session that has the lock, as a failover or an administrator does.
async fn end_lock_session(schema: &Schema) {
    let ended = schema
        .number(
            "SELECT COUNT(pg_terminate_backend(pid)) FROM pg_locks WHERE locktype = 'advisory' \
             AND objsubid = 1 AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
             AND ((classid::bigint << 32) | objid::bigint) = hashtext(current_schema())",
        )
        .await;
    assert_eq!(ended, 1);
}

/// The settings are in force on the connection of the lock, and with the `DATABASE_URL` of the guide.
/// On a Unix socket they would read as 0.
#[actix_web::test]
async fn a_lost_host_ends_its_sessions_soon() {
    let Some(schema) = Schema::empty().await else {
        return;
    };
    let url = format!(
        "{}&options=-c%20tcp_keepalives_idle%3D10%20-c%20tcp_keepalives_interval%3D5\
         %20-c%20tcp_keepalives_count%3D3%20-c%20tcp_user_timeout%3D25000",
        schema.url
    );
    for mut connection in [
        take_lock(&schema.url).await,
        PgConnection::connect(&url).await.unwrap(),
    ] {
        let settings: String = query_scalar(
            "SELECT concat_ws(' ', current_setting('tcp_keepalives_idle'), \
             current_setting('tcp_keepalives_interval'), current_setting('tcp_keepalives_count'), \
             current_setting('tcp_user_timeout'))",
        )
        .fetch_one(&mut connection)
        .await
        .unwrap();
        assert_eq!(settings, "10 5 3 25000");
        connection.close().await.unwrap();
    }
}

/// A lock that is lost stops the server, also in the middle of an activation.
#[actix_web::test]
async fn a_lost_lock_stops_the_server() {
    let _lock = ENV_LOCK.lock().await;
    let Some(schema) = prepared().await else {
        return;
    };
    schema.execute(WRITER).await;
    let _env = settings(&schema.url, &[]);
    let first = guarded(&schema, Arc::new(Refuse(Arc::default())));
    let (serving, _ready) = start(locked(first, &schema.url, Arc::default())).await;
    end_lock_session(&schema).await;
    end(serving).await.unwrap();

    append(
        &arc_es_postgres::PostgresEventStore::with_pool(schema.pool.clone()),
        "not synced",
    )
    .await;
    let gate = Gate::new();
    let waiting = Items {
        gate: Some(gate.clone()),
        ..Items::default()
    };
    let (sent, activated) = oneshot::channel();
    let app = locked_in_standby(app(waiting), &schema.url, Arc::default(), sent);
    let (serving, _ready) = start(app).await;
    gate.entered().await;
    end_lock_session(&schema).await;
    end(serving).await.unwrap();
    let error = soon("the activation", activated)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::Interrupted);
}

/// Two copies, an advisory lock on a connection of its own, and the fence.
#[actix_web::test]
async fn handover_keeps_reads_succeeding() {
    let _lock = ENV_LOCK.lock().await;
    let Some(schema) = prepared().await else {
        return;
    };
    schema.execute(WRITER).await;
    let _env = settings(&schema.url, &[]);

    let old_epoch = Arc::new(AtomicI64::new(-1));
    let old = guarded(&schema, Arc::new(Epoch(old_epoch.clone())));
    let old = locked(old, &schema.url, old_epoch);
    let (old_serving, old) = start(old).await;
    let old_address = old.addresses()[0];
    assert_eq!(status(old_address, "POST", "/items/1").await, 201);

    let copies = Arc::new(Mutex::new(vec![old_address]));
    let finished = Arc::new(AtomicBool::new(false));
    let client = tokio::spawn(read_until(finished.clone(), copies.clone(), "/items/1"));

    let new_epoch = Arc::new(AtomicI64::new(-1));
    let (active, activated) = oneshot::channel();
    let new = guarded(&schema, Arc::new(Epoch(new_epoch.clone())));
    let new = locked_in_standby(new, &schema.url, new_epoch, active);
    let (new_serving, new) = start(new).await;
    let new_address = new.addresses()[0];
    copies.lock().unwrap().push(new_address);
    assert_eq!(status(new_address, "POST", "/items/2").await, 503);
    assert_eq!(status(old_address, "POST", "/items/2").await, 201);

    old.handle().stop();
    end(old_serving).await.unwrap();
    soon("the activation", activated).await.unwrap().unwrap();
    assert_eq!(status(new_address, "POST", "/items/3").await, 201);
    for id in ["unprojected", "1", "2", "3"] {
        let path = format!("/items/{id}");
        assert_eq!(status(new_address, "GET", &path).await, 200);
    }
    assert_eq!(schema.count("events").await, 4);

    // A copy that believes that it is the writer, and is not any more.
    schema.execute("UPDATE writer SET epoch = epoch + 1").await;
    assert_eq!(status(new_address, "POST", "/items/4").await, 503);
    assert_eq!(schema.count("events").await, 4);
    finished.store(true, Ordering::SeqCst);
    assert!(soon("the client", client).await.unwrap() > 0);
    new.handle().stop();
    end(new_serving).await.unwrap();
}
