//! A slow flush must not pile up one background task per acknowledgement. Under write
//! contention every flush waits for the database, and acknowledgements keep arriving: a task
//! per acknowledgement, each holding its context and queued behind the flush, grew the process
//! by several KB per event (a load test measured about 40 MB of parked tasks in 30 seconds).
#![cfg(feature = "sqlite")]
#[macro_use]
mod common;

use std::time::Duration;

use arc_core::event_store::{EventStore, VersionCheck};
use arc_laravel::LaravelEventStore;
use common::*;
use diesel::connection::SimpleConnection;
use diesel::{Connection, SqliteConnection};
use serde_json::json;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acknowledgements_during_a_slow_flush_share_one_background_task() {
    let db = TestDb::sqlite();
    let app = configure(&format!("{}&busy_timeout=1500", db.url())).create();
    migrate(&app).await;
    let store = (*app.resolve::<LaravelEventStore>().await).clone();

    app.scope(async || {
        let mut ids = Vec::new();
        for n in 0..60 {
            let id = format!("acct-{n}");
            let event = stamped_event("Account", &id, 1, "AccountOpened", json!({}));
            store
                .append_to_with_publication("Account", &id, VersionCheck::New, vec![event.clone()])
                .await
                .unwrap();
            ids.push(event.event_id);
        }

        // Another connection holds the write lock: every flush waits for it.
        let mut holder = SqliteConnection::establish(&db.file()).unwrap();
        holder.batch_execute("BEGIN IMMEDIATE").unwrap();
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1800));
            holder.batch_execute("ROLLBACK").unwrap();
        });

        // Acknowledgements arrive for 1.2 s, while the first flush is blocked on the lock.
        for id in &ids {
            store.acknowledge_publications(&[*id]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let tasks = store.publication_flush_tasks();
        assert!(
            tasks <= 2,
            "{tasks} flush tasks for {} acknowledgements",
            ids.len()
        );
        release.join().unwrap();

        // Everything is persisted in the end, and the cursor passes it all.
        eventually(async || {
            store.flush_publication_cursor().await.is_ok()
                && cursor("Account").await == Some(count("events", "").await)
        })
        .await;
        assert!(
            store
                .pending_publications("Account", 100)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(store.publication_flush_tasks() <= 3);
    })
    .await;
}
