//! The server hooks of `ArcAppBuilder` (ADR 0011) with `EVENT_BUS=nats`, against a `nats-server`
//! that the test starts. Without the binary the tests return early.
#![cfg(feature = "nats")]
use arc_core::audit::AuditMetadata;
use arc_core::event_store::{EventStore, VersionCheck};
use arc_core::publication::DEFAULT_PUBLICATION_GRACE;
use arc_web::helpers::config::DatabaseDriver;
use arc_web::{build_stores_with, ArcApp, StoreOptions};
use std::time::Duration;

#[path = "support/app.rs"]
mod app;
#[path = "support/env_guard.rs"]
mod env_guard;
#[path = "support/nats.rs"]
mod nats;

use app::*;
use nats::Nats;

const STREAM: &str = "HOOKS";

/// Wait until every event in the database is published and acknowledged.
async fn relayed(database: &Database) {
    let store = arc_es_sqlite::SqliteEventStore::new(database.url())
        .await
        .unwrap()
        .with_publication_grace(Duration::ZERO);
    soon("the relay", async {
        while !store
            .pending_publications("Item", 10)
            .await
            .unwrap()
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

#[actix_web::test]
async fn supplied_stores_publish_to_nats() {
    let _lock = ENV_LOCK.lock().await;
    let Some(nats) = Nats::start().await else {
        return;
    };
    let database = Database::new();
    let _env = settings(
        database.url(),
        &[
            ("EVENT_BUS", "nats"),
            ("NATS_URL", &nats.url),
            ("NATS_STREAM", STREAM),
        ],
    );
    let url = database.url().to_owned();
    let app = ArcApp::builder()
        .register_aggregate_with_stores::<Item>(move |schema| {
            let url = url.clone();
            Box::pin(async move {
                let options = StoreOptions::new().with_schema(schema);
                build_stores_with(DatabaseDriver::Sqlite, &url, options).await
            })
        })
        .register_projector(Items::default(), "items")
        .register_routes(routes);
    let (serving, ready) = start(app).await;
    assert_eq!(status(ready.addresses()[0], "POST", "/items/1").await, 201);
    ready.handle().stop();
    end(serving).await.unwrap();
    // The flush at the end stored the acknowledgement.
    relayed(&database).await;
    assert_eq!(nats.published(STREAM).await, ["1"]);
}

#[actix_web::test]
async fn standby_relays_nothing_until_activation() {
    let _lock = ENV_LOCK.lock().await;
    let Some(nats) = Nats::start().await else {
        return;
    };
    let database = Database::new();
    // Stored by the old writer, which could not publish it any more.
    let store = arc_es_sqlite::SqliteEventStore::new(database.url())
        .await
        .unwrap();
    let event = created("waiting", 1).with_audit(AuditMetadata::test_default());
    store
        .append_to_with_publication("Item", "waiting", VersionCheck::New, vec![event])
        .await
        .unwrap();
    let _env = settings(
        database.url(),
        &[
            ("EVENT_BUS", "nats"),
            ("NATS_URL", &nats.url),
            ("NATS_STREAM", STREAM),
        ],
    );
    let (serving, ready) = start(app(Items::default()).start_in_standby()).await;
    // Longer than the relay's interval and its grace: this is about something that must not come.
    tokio::time::sleep(DEFAULT_PUBLICATION_GRACE + Duration::from_millis(2500)).await;
    assert!(nats.published(STREAM).await.is_empty());
    ready.handle().activate().await.unwrap();
    relayed(&database).await;
    assert_eq!(nats.published(STREAM).await, ["waiting"]);
    ready.handle().stop();
    end(serving).await.unwrap();
}
