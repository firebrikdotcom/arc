//! Cursor-based publication: one `event_publication_cursors` row per aggregate type, moved
//! over contiguous delivered events, never past an undelivered one.
#[macro_use]
mod common;

use std::sync::Arc;
use std::time::Duration;

use arc_core::command_bus::CommandContext;
use arc_core::event_store::{EventStore, VersionCheck};
use arc_core::publication::relay_pending_publications;
use arc_laravel::LaravelCommandBus;
use arc_laravel::{ArcLaravelEventBus, LaravelEventStore, command_bus};
use common::*;
use laravel::db;
use laravel::testing::prelude::*;
use serde_json::json;

async fn store(app: &Application) -> LaravelEventStore {
    (*app.resolve::<LaravelEventStore>().await).clone()
}

async fn publish(store: &LaravelEventStore, id: &str) -> arc_core::event::Event {
    let event = stamped_event("Account", id, 1, "AccountOpened", json!({}));
    store
        .append_to_with_publication("Account", id, VersionCheck::New, vec![event.clone()])
        .await
        .unwrap();
    event
}

async fn pending_ids(store: &LaravelEventStore, aggregate_type: &str) -> Vec<String> {
    store
        .pending_publications(aggregate_type, 100)
        .await
        .unwrap()
        .into_iter()
        .map(|event| event.aggregate_id)
        .collect()
}

backend_tests! {
    #[tokio::test]
    async fn a_later_delivery_does_not_move_the_cursor_past_an_undelivered_event() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        app.scope(async || {
            let a = publish(&store, "a").await;
            let b = publish(&store, "b").await;
            // B delivered, A's delivery failed.
            store.acknowledge_publication(b.event_id).await.unwrap();
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(cursor("Account").await, Some(row_id(a.event_id).await - 1));

            // B's acknowledgement is persisted, so the relay delivers only A.
            assert_eq!(count("event_publication_acks", "").await, 1);
            let (bus, recorder) = recording_bus().await;
            let relayed = relay_pending_publications(&store, &bus, "Account", 100)
                .await
                .unwrap();
            assert_eq!(relayed, 1);
            // The relay's acknowledgement waits for the after-response delivery.
            arc_laravel::wait_for_deliveries().await;
            assert_eq!(*recorder.seen.lock().unwrap(), ["arc AccountOpened 1"]);
            // Passed acknowledgements are deleted.
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(count("event_publication_acks", "").await, 0);
            assert!(pending_ids(&store, "Account").await.is_empty());
            assert_eq!(cursor("Account").await, Some(row_id(b.event_id).await));
            assert_eq!(count("event_publications", "").await, 0);
        })
        .await;
    }
}

/// SQLite only: PostgreSQL's `BIGSERIAL` never gives an id back.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn rolled_back_ids_are_reused_so_no_hole_hides_behind_a_committed_id() {
    let db = TestDb::new();
    let app = db.migrated().await;
    let store = store(&app).await;
    app.scope(async || {
        publish(&store, "first").await;

        // A savepoint that rolls back gives its id back to the next insert.
        let (rolled_back, reused) = db::transaction(async |_| {
            let inner: laravel::Result<i64> = db::transaction(async |_| {
                let event = publish(&store, "undone").await;
                let id = row_id(event.event_id).await;
                Err(laravel::Error::msg(format!("roll back {id}")))
            })
            .await;
            let rolled_back: i64 = inner
                .unwrap_err()
                .to_string()
                .trim_start_matches("roll back ")
                .parse()
                .unwrap();
            let kept = publish(&store, "kept").await;
            Ok((rolled_back, row_id(kept.event_id).await))
        })
        .await
        .unwrap();
        assert_eq!(rolled_back, reused);

        // So does a whole transaction that rolls back.
        let result: laravel::Result<()> = db::transaction(async |_| {
            publish(&store, "doomed").await;
            Err(laravel::Error::msg("roll back"))
        })
        .await;
        assert!(result.is_err());
        let next = publish(&store, "next").await;
        assert_eq!(row_id(next.event_id).await, reused + 1);

        assert_eq!(
            pending_ids(&store, "Account").await,
            ["first", "kept", "next"]
        );
    })
    .await;
}

backend_tests! {
    #[tokio::test]
    async fn appends_never_flush_so_an_app_rollback_keeps_acknowledgements_in_memory() {
        let db = TestDb::new();
        // No background flush within the test.
        let app = process(&db, "3600000");
        migrate(&app).await;
        let store = store(&app).await;
        app.scope(async || {
            let first = publish(&store, "first").await;
            let first_id = row_id(first.event_id).await;
            // The first published append's background flush seeds the cursor.
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(cursor("Account").await, Some(first_id - 1));
            store.acknowledge_publication(first.event_id).await.unwrap();

            let result: laravel::Result<()> = db::transaction(async |_| {
                publish(&store, "doomed").await;
                // The append doesn't persist the acknowledgement or move the cursor.
                assert_eq!(cursor("Account").await, Some(first_id - 1));
                assert_eq!(count("event_publication_acks", "").await, 0);
                Err(laravel::Error::msg("roll back"))
            })
            .await;
            assert!(result.is_err());
            assert_eq!(cursor("Account").await, Some(first_id - 1));

            // The acknowledgement is still in memory: the next flush moves the cursor.
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(cursor("Account").await, Some(first_id));
            assert!(pending_ids(&store, "Account").await.is_empty());
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_fresh_store_redelivers_acknowledgements_that_were_never_flushed() {
        let db = TestDb::new();
        // A crash before the acknowledgement was persisted: no flush within the test.
        let app = db
            .configure()
            .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
            .create();
        migrate(&app).await;
        let store = store(&app).await;
        app.scope(async || {
            let event = publish(&store, "lost").await;
            // The first published append seeded the cursor in its own transaction...
            // ...but this acknowledgement would wait an hour.
            store.acknowledge_publication(event.event_id).await.unwrap();
        })
        .await;

        // Another process (a fresh application) doesn't know about the acknowledgement.
        let other = db.app();
        let other_store = (*other.resolve::<LaravelEventStore>().await).clone();
        other
            .scope(async || assert_eq!(pending_ids(&other_store, "Account").await, ["lost"]))
            .await;

        // Flushed, it is gone for everyone.
        app.scope(async || store.flush_publication_cursor().await.unwrap())
            .await;
        other
            .scope(async || assert!(pending_ids(&other_store, "Account").await.is_empty()))
            .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn the_first_published_append_does_not_replay_history() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        app.scope(async || {
            for id in ["old-1", "old-2"] {
                let event = stamped_event("Account", id, 1, "AccountOpened", json!({}));
                store
                    .append_to("Account", id, VersionCheck::New, vec![event])
                    .await
                    .unwrap();
            }
            assert!(pending_ids(&store, "Account").await.is_empty());
            assert_eq!(cursor("Account").await, None);

            let new = publish(&store, "new").await;
            // The append seeded the cursor in its own transaction.
            assert_eq!(
                cursor("Account").await,
                Some(row_id(new.event_id).await - 1)
            );
            // Plain appends after the cursor exists are pending too.
            let later = stamped_event("Account", "plain", 1, "AccountOpened", json!({}));
            store
                .append_to("Account", "plain", VersionCheck::New, vec![later])
                .await
                .unwrap();
            assert_eq!(pending_ids(&store, "Account").await, ["new", "plain"]);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn aggregate_types_have_independent_cursors() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        app.scope(async || {
            let account = publish(&store, "acc").await;
            let order = stamped_event("Order", "o", 1, "OrderPlaced", json!({}));
            store
                .append_to_with_publication("Order", "o", VersionCheck::New, vec![order.clone()])
                .await
                .unwrap();
            // Order's delivery moves Order's cursor although Account's event, older, is pending.
            store.acknowledge_publication(order.event_id).await.unwrap();
            assert!(pending_ids(&store, "Order").await.is_empty());
            assert_eq!(cursor("Order").await, Some(row_id(order.event_id).await));
            assert_eq!(pending_ids(&store, "Account").await, ["acc"]);
            assert_eq!(
                cursor("Account").await,
                Some(row_id(account.event_id).await - 1)
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn the_grace_window_hides_events_still_being_delivered() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let patient = store
            .clone()
            .with_publication_grace(Duration::from_secs(3600));
        assert_eq!(patient.publication_grace(), Duration::from_secs(3600));
        app.scope(async || {
            let mut old = stamped_event("Account", "old", 1, "AccountOpened", json!({}));
            old.audit.timestamp_utc_us -= 2 * 3600 * 1_000_000;
            store
                .append_to_with_publication("Account", "old", VersionCheck::New, vec![old])
                .await
                .unwrap();
            publish(&store, "fresh").await;
            // A future stamp (clock skew) doesn't hold back the events after it.
            let mut skewed = stamped_event("Account", "skewed", 1, "AccountOpened", json!({}));
            skewed.audit.timestamp_utc_us += 2 * 3600 * 1_000_000;
            store
                .append_to_with_publication("Account", "skewed", VersionCheck::New, vec![skewed])
                .await
                .unwrap();
            let mut older = stamped_event("Account", "older", 1, "AccountOpened", json!({}));
            older.audit.timestamp_utc_us -= 2 * 3600 * 1_000_000;
            store
                .append_to_with_publication("Account", "older", VersionCheck::New, vec![older])
                .await
                .unwrap();

            // The window stops at the first young event, keeping append order.
            assert_eq!(pending_ids(&patient, "Account").await, ["old"]);
            assert_eq!(
                pending_ids(&store, "Account").await,
                ["old", "fresh", "skewed", "older"]
            );
            // Deliver "old" and "fresh": the patient relay now reaches the skewed and older events.
            for event in store.pending_publications("Account", 2).await.unwrap() {
                store.acknowledge_publication(event.event_id).await.unwrap();
            }
            assert_eq!(pending_ids(&patient, "Account").await, ["skewed", "older"]);
        })
        .await;

        assert_eq!(
            LaravelEventStore::new().publication_grace(),
            arc_laravel::DEFAULT_PUBLICATION_GRACE
        );
    }
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_deliveries_move_the_cursor_to_the_last_event() {
        let db = TestDb::new();
        let app = db.configure_contended().create();
        migrate(&app).await;
        let store = store(&app).await;
        let bus = ArcLaravelEventBus::default();
        let commands: Arc<LaravelCommandBus<Account>> = Arc::new(command_bus(&store, &bus).unwrap());

        let tasks: Vec<_> = (0..16)
            .map(|n| {
                let app = app.clone();
                let commands = Arc::clone(&commands);
                tokio::spawn(async move {
                    app.scope(async || {
                        db::transaction(async |_| {
                            create_widget("w").await?;
                            commands
                                .dispatch(
                                    AccountCommand::Open {
                                        id: format!("c-{n}"),
                                    },
                                    CommandContext::for_actor("t"),
                                )
                                .await?;
                            Ok(())
                        })
                        .await
                    })
                    .await
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        app.scope(async || {
            store.flush_publication_cursor().await.unwrap();
            assert!(pending_ids(&store, "Account").await.is_empty());
            assert_eq!(cursor("Account").await, Some(16));
            assert_eq!(count("event_publications", "").await, 0);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_dropped_cursor_row_is_recreated_by_the_next_flush() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        app.scope(async || {
            let before = publish(&store, "before").await;
            store.flush_publication_cursor().await.unwrap();
            // A database reset (migrate:fresh) leaves the process running with its caches.
            db::default_connection()
                .unwrap()
                .query("DELETE FROM event_publication_cursors")
                .statement()
                .await
                .unwrap();
            publish(&store, "after").await;
            // The flush reseeds the cursor below the first event this process published and
            // hasn't seen delivered.
            assert_eq!(pending_ids(&store, "Account").await, ["before", "after"]);
            assert_eq!(
                cursor("Account").await,
                Some(row_id(before.event_id).await - 1)
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_crash_right_after_the_first_published_commit_still_relays_the_event() {
        let db = TestDb::new();
        let a = process(&db, "3600000");
        migrate(&a).await;
        let a_store = store(&a).await;
        // A commits the type's first published event and stops before any flush or delivery.
        let event = a.scope(async || publish(&a_store, "a-1").await).await;
        drop(a_store);
        drop(a);

        let b = process(&db, "3600000");
        let b_store = store(&b).await;
        b.scope(async || {
            assert_eq!(pending_ids(&b_store, "Account").await, ["a-1"]);
            let (bus, recorder) = recording_bus().await;
            assert_eq!(
                relay_pending_publications(&b_store, &bus, "Account", 10)
                    .await
                    .unwrap(),
                1
            );
            arc_laravel::wait_for_deliveries().await;
            assert_eq!(*recorder.seen.lock().unwrap(), ["arc AccountOpened 1"]);
            b_store.flush_publication_cursor().await.unwrap();
            assert_eq!(cursor("Account").await, Some(row_id(event.event_id).await));
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn processes_seeding_one_type_keep_the_cursor_below_both() {
        let db = TestDb::new();
        let a = process(&db, "3600000");
        migrate(&a).await;
        let b = process(&db, "3600000");
        let a_store = store(&a).await;
        let b_store = store(&b).await;
        let first = a.scope(async || publish(&a_store, "a-1").await).await;
        b.scope(async || publish(&b_store, "b-1").await).await;
        a.scope(async || {
            assert_eq!(
                cursor("Account").await,
                Some(row_id(first.event_id).await - 1)
            );
            assert_eq!(pending_ids(&a_store, "Account").await, ["a-1", "b-1"]);
        })
        .await;
    }
}

/// A second application on the same file: another process, with its own in-memory state.
fn process(db: &TestDb, ack_flush_ms: &str) -> Application {
    db.configure()
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", ack_flush_ms)
        .create()
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn another_process_sees_acknowledgements_once_the_flush_interval_passed() {
        let db = TestDb::new();
        let a = process(&db, "50");
        migrate(&a).await;
        let b = process(&db, "50");
        let a_store = store(&a).await;
        let b_store = store(&b).await;
        let commands: LaravelCommandBus<Account> =
            command_bus(&a_store, &ArcLaravelEventBus::default()).unwrap();

        a.scope(async || {
            for n in 0..3 {
                commands
                    .dispatch(
                        AccountCommand::Open {
                            id: format!("p-{n}"),
                        },
                        CommandContext::for_actor("t"),
                    )
                    .await
                    .unwrap();
            }
        })
        .await;
        // A is now quiet: its deferred flush persists the last acknowledgements.
        tokio::time::sleep(Duration::from_millis(400)).await;
        b.scope(async || {
            assert!(pending_ids(&b_store, "Account").await.is_empty());
            assert_eq!(cursor("Account").await, Some(3));
            assert_eq!(count("event_publication_acks", "").await, 0);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_background_flush_persists_acknowledgements_without_an_explicit_flush() {
        let db = TestDb::new();
        let app = process(&db, "0");
        migrate(&app).await;
        let store = store(&app).await;
        app.scope(async || {
            let event = publish(&store, "now").await;
            store.acknowledge_publication(event.event_id).await.unwrap();
            // No relay or explicit flush runs: the background flush moves the cursor.
            let id = row_id(event.event_id).await;
            eventually(async || cursor("Account").await == Some(id)).await;
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn boot_rejects_a_grace_window_not_longer_than_the_ack_flush_interval() {
        let db = TestDb::new();
        let error = db
            .configure()
            .with_env("ARC_PUBLICATION_GRACE_MS", "200")
            .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "200")
            .create()
            .boot()
            .await
            .expect_err("grace must exceed the ack flush interval");
        assert!(
            format!("{error:?}").contains("ARC_PUBLICATION_ACK_FLUSH_MS"),
            "{error:?}"
        );
        db.configure()
            .with_env("ARC_PUBLICATION_GRACE_MS", "201")
            .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "200")
            .create()
            .boot()
            .await
            .expect("a longer window boots");
    }
}

backend_tests! {
    /// Cost of durable acknowledgements per command: `cargo test --test cursor -- --ignored
    /// --nocapture`. Compares the batched default (250 ms) with persisting every acknowledgement
    /// in its own transaction (interval 0).
    #[tokio::test]
    #[ignore = "benchmark"]
    async fn measure_ack_flush_cost() {
        for interval in ["250", "0"] {
            let db = TestDb::new();
            let app = process(&db, interval);
            migrate(&app).await;
            let store = store(&app).await;
            let commands: LaravelCommandBus<Account> =
                command_bus(&store, &ArcLaravelEventBus::default()).unwrap();
            let n = 300;
            let elapsed = app
                .scope(async || {
                    let started = std::time::Instant::now();
                    for i in 0..n {
                        commands
                            .dispatch(
                                AccountCommand::Open {
                                    id: format!("m-{i}"),
                                },
                                CommandContext::for_actor("t"),
                            )
                            .await
                            .unwrap();
                    }
                    started.elapsed()
                })
                .await;
            println!(
                "ack flush {interval} ms: {n} commands in {elapsed:?} ({:?}/command)",
                elapsed / n
            );
        }
    }
}

/// SQLite only: holds the database file's write lock from another connection.
///
/// The first background flush runs 100 ms after the acknowledgement, and each of its attempts
/// meets the 50 ms busy timeout up to three times; the lock is held for 400 ms, past the first
/// flush, so only a retry can persist the acknowledgement.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_background_flush_is_retried_on_its_own() {
    use diesel::connection::SimpleConnection;
    use diesel::{Connection, RunQueryDsl, SqliteConnection};

    #[derive(diesel::QueryableByName)]
    struct Cursor {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::BigInt>)]
        last_event_id: Option<i64>,
    }

    let db = TestDb::sqlite();
    let app = configure(&format!("{}&busy_timeout=50", db.url()))
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "100")
        .with_env("ARC_EVENT_DELIVERY", "before_response")
        .create();
    migrate(&app).await;
    let store = store(&app).await;
    let commands: LaravelCommandBus<Account> =
        command_bus(&store, &*app.resolve::<ArcLaravelEventBus>().await).unwrap();

    app.scope(async || {
        // A round in which the first flush committed before the holder took the lock (a
        // stalled machine) would test nothing: it is set up again with another account.
        let mut rounds = 0;
        let (id, held) = loop {
            rounds += 1;
            assert!(rounds <= 5, "the first flush beat the lock holder {rounds} times");
            let events = commands
                .dispatch(
                    AccountCommand::Open {
                        id: format!("retry-{rounds}"),
                    },
                    CommandContext::for_actor("t"),
                )
                .await
                .unwrap();
            let id = row_id(events[0].event_id).await;
            // The acknowledgement is in memory; another process now takes the write lock. A
            // flush of an earlier round may hold it this instant: wait for that one.
            let mut holder = SqliteConnection::establish(&db.file()).unwrap();
            holder.batch_execute("PRAGMA busy_timeout = 5000").unwrap();
            holder.batch_execute("BEGIN IMMEDIATE").unwrap();
            let cursor = diesel::sql_query(
                "SELECT last_event_id FROM event_publication_cursors \
                 WHERE aggregate_type = 'Account'",
            )
            .load::<Cursor>(&mut holder)
            .unwrap()
            .first()
            .and_then(|cursor| cursor.last_event_id);
            if cursor.is_some_and(|cursor| cursor >= id) {
                holder.batch_execute("ROLLBACK").unwrap();
                continue;
            }
            let held = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(400));
                holder.batch_execute("ROLLBACK").unwrap();
            });
            break (id, held);
        };
        // No dispatch, acknowledgement, relay or explicit flush follows.
        // A read can itself meet the busy timeout while the lock is held: count it as "not yet".
        eventually(async || {
            db::default_connection()
                .unwrap()
                .query("SELECT last_event_id FROM event_publication_cursors WHERE aggregate_type = 'Account'")
                .scalar::<i64>()
                .await
                .is_ok_and(|cursor| cursor == Some(id))
        })
        .await;
        held.join().unwrap();
    })
    .await;
}
