//! A request that is dropped after its commit (a client that disconnected, a timeout, a
//! cancelled task) leaves its events committed but not delivered. They stay pending: the
//! publication cursor stops below them, and only a relay
//! (`arc_core::publication::relay_pending_publications`) delivers them, in this process or after
//! a restart. Nothing else ever does, so an application must schedule one.
#[macro_use]
mod common;

use std::sync::Arc;
use std::time::Duration;

use arc_core::command_bus::{CommandBus, CommandContext};
use arc_core::event::Event as ArcEvent;
use arc_core::event_bus::{EventBus, EventBusResult, EventHandler};
use arc_core::event_store::EventStore;
use arc_core::publication::relay_pending_publications;
use arc_laravel::{ArcLaravelEventBus, LaravelCommandBus, LaravelEventStore, wait_for_deliveries};
use async_trait::async_trait;
use common::*;
use laravel::testing::prelude::*;

fn ctx() -> CommandContext {
    CommandContext::for_actor("tester")
}

/// A before-response bus that never returns for the `dropped` account: the dispatch sits
/// between its commit and its delivery until the caller drops it.
struct Stuck(Arc<tokio::sync::Notify>);

#[async_trait]
impl EventBus for Stuck {
    async fn publish(&self, events: Vec<ArcEvent>) -> EventBusResult<()> {
        if events.iter().any(|event| event.aggregate_id == "dropped") {
            // Delivery starts after the commit: tell the test, then never return.
            self.0.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(())
    }

    async fn subscribe(&mut self, _: Box<dyn EventHandler>) -> EventBusResult<()> {
        Ok(())
    }
}

async fn commands(
    app: &Application,
    entered: Arc<tokio::sync::Notify>,
) -> LaravelCommandBus<Account> {
    let store = (*app.resolve::<LaravelEventStore>().await).clone();
    let bus = (*app.resolve::<ArcLaravelEventBus>().await).clone();
    let inner = CommandBus::new(Box::new(store.clone()), Box::new(bus.clone()))
        .with_durable_publication()
        .unwrap()
        .with_before_response(Box::new(Stuck(entered)));
    LaravelCommandBus::new(inner, store).with_event_bus(&bus)
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_request_leaves_its_event_pending_until_a_relay_delivers_it() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = (*app.resolve::<LaravelEventStore>().await).clone();
        let bus = (*app.resolve::<ArcLaravelEventBus>().await).clone();
        let entered = Arc::new(tokio::sync::Notify::new());
        let commands = commands(&app, Arc::clone(&entered)).await;
        let records = app.resolve::<Records>().await;

        app.scope(async || {
            // The request is dropped right after its commit.
            // Dropped once the commit is known to be done: the stuck bus is entered after it.
            // The overall timeout only turns a hang into a failure.
            tokio::time::timeout(Duration::from_secs(60), async {
                let dispatch = commands.dispatch(AccountCommand::Open { id: "dropped".into() }, ctx());
                tokio::select! {
                    result = dispatch => panic!("the dispatch finished: {result:?}"),
                    () = entered.notified() => {}
                }
            })
            .await
            .expect("the dispatch reached its delivery");
            assert_eq!(count("events", "WHERE aggregate_id = 'dropped'").await, 1);

            // Later commands are delivered and acknowledged as usual.
            for id in ["later-1", "later-2"] {
                commands
                    .dispatch(AccountCommand::Open { id: id.into() }, ctx())
                    .await
                    .unwrap();
            }
            wait_for_deliveries().await;
            store.flush_publication_cursor().await.unwrap();
            let seen = records.all();
            assert_eq!(seen.len(), 2, "the dropped event was not delivered: {seen:?}");

            // ... but the cursor cannot pass the event nobody delivered, however long it idles.
            let dropped_id: i64 = app_db()
                .query(q("SELECT id FROM events WHERE aggregate_id = 'dropped'"))
                .scalar::<i64>()
                .await
                .unwrap()
                .unwrap();
            let head = count("events", "").await;
            assert_eq!(cursor("Account").await, Some(dropped_id - 1));
            tokio::time::sleep(Duration::from_millis(600)).await;
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(cursor("Account").await, Some(dropped_id - 1));
            assert!(dropped_id < head);

            // Only the dropped event is pending.
            let pending = store.pending_publications("Account", 10).await.unwrap();
            assert_eq!(
                pending.iter().map(|e| e.aggregate_id.as_str()).collect::<Vec<_>>(),
                ["dropped"]
            );
        })
        .await;

        // A restart: a new application on the same database finds it and a relay delivers it.
        drop(app);
        let app = configure(&db.url()).create();
        let store = (*app.resolve::<LaravelEventStore>().await).clone();
        let bus_after = (*app.resolve::<ArcLaravelEventBus>().await).clone();
        let records = app.resolve::<Records>().await;
        drop(bus);
        app.scope(async || {
            let delivered = relay_pending_publications(&store, &bus_after, "Account", 100)
                .await
                .unwrap();
            assert_eq!(delivered, 1);
            wait_for_deliveries().await;
            store.flush_publication_cursor().await.unwrap();
            let seen = records.all();
            assert_eq!(seen.len(), 1, "{seen:?}");
            assert!(store.pending_publications("Account", 10).await.unwrap().is_empty());
            let head: i64 = app_db()
                .query(q("SELECT MAX(id) FROM events"))
                .scalar::<i64>()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(cursor("Account").await, Some(head));
        })
        .await;
    }
}
