//! The server hooks of `ArcAppBuilder` (ADR 0010) on PostgreSQL. Against a live database when
//! `ARC_POSTGRES_TEST_DATABASE_URL` is set; otherwise the tests return early.
#![cfg(feature = "postgres")]
use actix_web::web;
use arc_core::command_bus::{CommandBus, CommandBusError, CommandContext, SnapshotPolicy};
use arc_core::event_store::{EventStoreError, EventStoreResult, VersionCheck};
use arc_web::helpers::config::DatabaseDriver;
use arc_web::helpers::es_stack::{build_stores_with, StoreOptions, WriteGuard};
use arc_web::{ArcApp, ArcAppBuilder};
use sqlx_postgres::PgConnection;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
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
            return Err(EventStoreError::other("the guard refuses"));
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
        assert!(error.to_string().contains("the guard refuses"), "{error}");
        assert_eq!(status(address, "POST", "/items/2").await, 500);
        let error = bus.erase_subject("somebody").await.unwrap_err();
        assert!(error.to_string().contains("the guard refuses"), "{error}");
        store.acknowledge_publications(&[id]).await.unwrap();
        let error = store.flush_publications().await.unwrap_err();
        assert!(error.to_string().contains("the guard refuses"), "{error}");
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
    assert!(error.to_string().contains("the guard refuses"), "{error}");
    assert_eq!(schema.count("events").await, 2);
}
