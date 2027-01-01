//! Arc commands and Laravel model writes in one `db::transaction`.
#[macro_use]
mod common;

use std::sync::Arc;
use std::time::Duration;

use arc_core::command_bus::{CommandBusError, CommandContext};
use arc_core::event_bus::EventBus;
use arc_core::event_store::{EventStore, EventStoreError, VersionCheck};
use arc_core::publication::relay_pending_publications;
use arc_laravel::LaravelCommandBus;
use arc_laravel::{ArcLaravelEventBus, LaravelEventStore, command_bus};
use async_trait::async_trait;
use common::*;
use laravel::db;
use laravel::testing::prelude::*;
use serde_json::json;

fn ctx() -> CommandContext {
    CommandContext::for_actor("tester")
}

async fn store(app: &Application) -> LaravelEventStore {
    (*app.resolve::<LaravelEventStore>().await).clone()
}

async fn records(app: &Application) -> Vec<String> {
    app.resolve::<Records>().await.all()
}

fn open(id: &str) -> AccountCommand {
    AccountCommand::Open { id: id.into() }
}

fn deposit(id: &str, amount: i64) -> AccountCommand {
    AccountCommand::Deposit {
        id: id.into(),
        amount,
    }
}

backend_tests! {
    #[tokio::test]
    async fn model_and_command_commit_together_and_deliver_after_commit() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let (bus, recorder) = recording_bus().await;
        let commands: LaravelCommandBus<Account> = command_bus(&store, &bus).unwrap();
        let records_service = app.resolve::<Records>().await;

        app.scope(async || {
            db::transaction(async |_| {
                create_widget("first").await?;
                commands.dispatch(open("acc-1"), ctx()).await?;
                // Still inside the transaction: nothing has been delivered yet.
                assert!(records_service.all().is_empty());
                assert!(recorder.seen.lock().unwrap().is_empty());
                Ok(())
            })
            .await
            .unwrap();

            assert_eq!(count("widgets", "").await, 1);
            assert_eq!(count("events", "").await, 1);
            assert_eq!(count("event_publications", "").await, 0);
            // Delivered and acknowledged after the commit: a flush moves the cursor past it.
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(cursor("Account").await, Some(1));
            assert!(
                store
                    .pending_publications("Account", 10)
                    .await
                    .unwrap()
                    .is_empty()
            );
        })
        .await;

        assert_eq!(*recorder.seen.lock().unwrap(), ["arc AccountOpened 1"]);
        // The Laravel listener ran after the commit and saw the committed widget.
        assert_eq!(records(&app).await, ["laravel AccountOpened 1 (widgets 1)"]);
    }
}

backend_tests! {
    #[tokio::test]
    async fn rollback_discards_model_events_markers_and_deliveries() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let (bus, recorder) = recording_bus().await;
        let commands: LaravelCommandBus<Account> = command_bus(&store, &bus).unwrap();

        app.scope(async || {
            let result: laravel::Result<()> = db::transaction(async |_| {
                create_widget("doomed").await?;
                commands.dispatch(open("acc-rb"), ctx()).await?;
                commands.dispatch(deposit("acc-rb", 10), ctx()).await?;
                Err(laravel::Error::msg("the handler fails after both writes"))
            })
            .await;
            assert!(result.is_err());

            assert_eq!(count("widgets", "").await, 0);
            assert_eq!(count("events", "").await, 0);
            assert_eq!(count("event_publications", "").await, 0);
            assert_eq!(cursor("Account").await, None);
        })
        .await;

        assert!(
            recorder.seen.lock().unwrap().is_empty(),
            "no Arc handler ran"
        );
        assert!(records(&app).await.is_empty(), "no Laravel listener ran");
    }
}

backend_tests! {
    #[tokio::test]
    async fn business_rule_rejection_rolls_back_the_model_write() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let commands: LaravelCommandBus<Account> =
            command_bus(&store, &ArcLaravelEventBus::default()).unwrap();

        app.scope(async || {
            commands.dispatch(open("acc-rule"), ctx()).await.unwrap();
            let result: laravel::Result<()> = db::transaction(async |_| {
                create_widget("rejected").await?;
                commands.dispatch(deposit("acc-rule", 0), ctx()).await?;
                Ok(())
            })
            .await;
            let error = result.unwrap_err();
            assert!(
                error.to_string().contains("deposit must be positive")
                    || format!("{error:?}").contains("deposit must be positive"),
                "{error:?}"
            );
            assert_eq!(count("widgets", "").await, 0);
            assert_eq!(count("events", "").await, 1);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn standalone_append_commits_on_its_own() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;

        app.scope(async || {
            store
                .append_to(
                    "Account",
                    "solo",
                    VersionCheck::New,
                    vec![stamped_event(
                        "Account",
                        "solo",
                        1,
                        "AccountOpened",
                        json!({}),
                    )],
                )
                .await
                .unwrap();
        })
        .await;

        // A second application on the same file sees the committed row.
        let other = db.app();
        other
            .scope(async || assert_eq!(count("events", "WHERE aggregate_id = 'solo'").await, 1))
            .await;
    }
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_appends_at_the_same_version_yield_one_winner_and_conflicts() {
        // Laravel's default SQLite journal mode for a database file (WAL in Laravel for Rust
        // 0.4); PostgreSQL has none.
        race_appends(None, "wal").await;
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_appends_in_rollback_journal_mode_yield_one_winner_and_conflicts() {
    race_appends(Some("delete"), "delete").await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_appends_in_wal_mode_yield_one_winner_and_conflicts() {
    race_appends(Some("wal"), "wal").await;
}

async fn race_appends(journal: Option<&str>, expected_mode: &str) {
    let db = TestDb::new();
    let url = match journal {
        Some(mode) => format!("{}&journal_mode={mode}", db.url()),
        None => db.url(),
    };
    let app = configure(&url).create();
    migrate(&app).await;
    let store = store(&app).await;
    if !is_postgres() {
        app.scope(async || {
            assert_eq!(journal_mode().await, expected_mode);
        })
        .await;
    }

    // Several rounds, so a lock upgrade race would show up as SQLITE_BUSY.
    for round in 0..10 {
        let stream = format!("race-{round}");
        app.scope(async || {
            store
                .append_to(
                    "Account",
                    &stream,
                    VersionCheck::New,
                    vec![stamped_event(
                        "Account",
                        &stream,
                        1,
                        "AccountOpened",
                        json!({}),
                    )],
                )
                .await
                .unwrap();
        })
        .await;

        let tasks: Vec<_> = (0..16)
            .map(|n| {
                let app = app.clone();
                let store = store.clone();
                let stream = stream.clone();
                tokio::spawn(async move {
                    app.scope(async || {
                        store
                            .append_to(
                                "Account",
                                &stream,
                                VersionCheck::Expected(1),
                                vec![stamped_event(
                                    "Account",
                                    &stream,
                                    2,
                                    "Deposited",
                                    json!({ "amount": n }),
                                )],
                            )
                            .await
                    })
                    .await
                })
            })
            .collect();

        let mut wins = 0;
        for task in tasks {
            match task.await.unwrap() {
                Ok(()) => wins += 1,
                Err(EventStoreError::ConcurrencyConflict {
                    expected: 1,
                    actual: 2,
                    ..
                }) => {}
                Err(other) => panic!("only version conflicts may surface, got {other:?}"),
            }
        }
        assert_eq!(wins, 1);
    }
}

/// SQLite only: its single writer serializes the transactions. On PostgreSQL concurrent
/// commands on one aggregate are optimistic, and all but one get a concurrency conflict.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_commands_in_app_transactions_serialize_without_busy_errors() {
    let db = TestDb::new();
    let app = db.configure_contended().create();
    migrate(&app).await;
    let store = store(&app).await;
    let bus = ArcLaravelEventBus::default();
    let commands: Arc<LaravelCommandBus<Account>> = Arc::new(command_bus(&store, &bus).unwrap());
    app.scope(async || commands.dispatch(open("busy"), ctx()).await.unwrap())
        .await;

    let tasks: Vec<_> = (1..=8)
        .map(|amount| {
            let app = app.clone();
            let commands = Arc::clone(&commands);
            tokio::spawn(async move {
                app.scope(async || {
                    // The command runs first, so its stream read is the transaction's first
                    // statement; the store takes the write lock before reading.
                    db::transaction(async |_| {
                        commands.dispatch(deposit("busy", amount), ctx()).await?;
                        create_widget("deposit").await?;
                        Ok(())
                    })
                    .await
                })
                .await
            })
        })
        .collect();
    for task in tasks {
        task.await
            .unwrap()
            .expect("no SQLITE_BUSY or conflict reaches the caller");
    }

    app.scope(async || {
        let events = store.load_stream("Account", "busy").await.unwrap();
        assert_eq!(events.len(), 9);
        let total: i64 = events
            .iter()
            .filter_map(|e| e.payload["amount"].as_i64())
            .sum();
        assert_eq!(total, 36);
        assert_eq!(count("widgets", "").await, 8);
    })
    .await;
}

backend_tests! {
    #[tokio::test]
    async fn savepoint_version_checks_see_the_app_transactions_own_writes() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;

        app.scope(async || {
            db::transaction(async |_| {
                create_widget("holder").await?;
                let first = stamped_event("Account", "sp", 1, "AccountOpened", json!({}));
                store
                    .append_to("Account", "sp", VersionCheck::New, vec![first])
                    .await
                    .unwrap();
                let second = stamped_event("Account", "sp", 2, "Deposited", json!({ "amount": 1 }));
                store
                    .append_to("Account", "sp", VersionCheck::Expected(1), vec![second])
                    .await
                    .unwrap();

                // A stale expectation fails inside the savepoint; the outer transaction goes on.
                let stale = stamped_event("Account", "sp", 2, "Deposited", json!({ "amount": 2 }));
                let conflict = store
                    .append_to("Account", "sp", VersionCheck::Expected(1), vec![stale])
                    .await;
                assert!(matches!(
                    conflict,
                    Err(EventStoreError::ConcurrencyConflict {
                        expected: 1,
                        actual: 2,
                        ..
                    })
                ));
                assert_eq!(store.get_stream_version("Account", "sp").await.unwrap(), 2);
                Ok(())
            })
            .await
            .unwrap();

            assert_eq!(count("events", "WHERE aggregate_id = 'sp'").await, 2);
            assert_eq!(count("widgets", "").await, 1);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_failed_append_rolls_back_only_its_savepoint() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;

        app.scope(async || {
            if is_postgres() {
                exec(
                    "CREATE FUNCTION reject_append() RETURNS trigger LANGUAGE plpgsql AS \
                     $$ BEGIN RAISE EXCEPTION 'injected append failure'; END $$",
                )
                .await;
                exec(
                    "CREATE TRIGGER reject_append BEFORE INSERT ON events FOR EACH ROW \
                     WHEN (NEW.aggregate_id = 'sp-fail') EXECUTE FUNCTION reject_append()",
                )
                .await;
            } else {
                exec(
                    "CREATE TRIGGER reject_append BEFORE INSERT ON events \
                     WHEN NEW.aggregate_id = 'sp-fail' \
                     BEGIN SELECT RAISE(ABORT, 'injected append failure'); END",
                )
                .await;
            }
            db::transaction(async |_| {
                create_widget("kept").await?;
                let event = stamped_event("Account", "sp-fail", 1, "AccountOpened", json!({}));
                let failed = store
                    .append_to_with_publication("Account", "sp-fail", VersionCheck::New, vec![event])
                    .await;
                assert!(matches!(failed, Err(EventStoreError::DatabaseError { .. })));
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(count("widgets", "").await, 1);
            assert_eq!(count("events", "").await, 0);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_writer_outside_the_app_transaction_waits_and_then_sees_its_events() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();

        let holder = {
            let app = app.clone();
            let store = store.clone();
            tokio::spawn(async move {
                app.scope(async || {
                    db::transaction(async |_| {
                        create_widget("holder").await?;
                        let event = stamped_event("Account", "held", 1, "AccountOpened", json!({}));
                        store
                            .append_to("Account", "held", VersionCheck::New, vec![event])
                            .await
                            .unwrap();
                        locked_tx.send(()).unwrap();
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        Ok(())
                    })
                    .await
                })
                .await
            })
        };
        locked_rx.await.unwrap();

        let contender = app
            .scope(async || {
                let event = stamped_event("Account", "held", 1, "AccountOpened", json!({}));
                store
                    .append_to("Account", "held", VersionCheck::New, vec![event])
                    .await
            })
            .await;
        holder.await.unwrap().unwrap();
        assert!(matches!(
            contender,
            Err(EventStoreError::ConcurrencyConflict {
                expected: 0,
                actual: 1,
                ..
            })
        ));
    }
}

/// A trait boxed by `async_trait`, like Arc's `EventStore`.
#[async_trait]
trait Probe: Send + Sync {
    async fn widgets(&self) -> i64;
}

struct WidgetProbe;

#[async_trait]
impl Probe for WidgetProbe {
    async fn widgets(&self) -> i64 {
        count("widgets", "").await
    }
}

backend_tests! {
    #[tokio::test]
    async fn async_trait_calls_keep_the_task_local_transaction() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store: Box<dyn EventStore> = Box::new(store(&app).await);
        let probe: Box<dyn Probe> = Box::new(WidgetProbe);

        app.scope(async || {
            let result: laravel::Result<()> = db::transaction(async |_| {
                create_widget("uncommitted").await?;
                // The boxed future runs on this task, so it joins the open transaction and
                // sees the uncommitted row.
                assert_eq!(probe.widgets().await, 1);
                let event = stamped_event("Account", "boxed", 1, "AccountOpened", json!({}));
                store
                    .append_to("Account", "boxed", VersionCheck::New, vec![event])
                    .await
                    .unwrap();
                assert_eq!(
                    store.load_stream("Account", "boxed").await.unwrap().len(),
                    1
                );
                Err(laravel::Error::msg("roll back"))
            })
            .await;
            assert!(result.is_err());
            assert_eq!(probe.widgets().await, 0);
            assert!(
                store
                    .load_stream("Account", "boxed")
                    .await
                    .unwrap()
                    .is_empty()
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn published_events_are_pending_in_order_until_the_cursor_passes_them() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;

        app.scope(async || {
            let a1 = stamped_event("Account", "a", 1, "AccountOpened", json!({}));
            let b1 = stamped_event("Account", "b", 1, "AccountOpened", json!({}));
            let a2 = stamped_event("Account", "a", 2, "Deposited", json!({ "amount": 5 }));
            let other = stamped_event("Order", "o", 1, "OrderPlaced", json!({}));
            store
                .append_to_with_publication("Account", "a", VersionCheck::New, vec![a1.clone()])
                .await
                .unwrap();
            store
                .append_to_with_publication("Account", "b", VersionCheck::New, vec![b1.clone()])
                .await
                .unwrap();
            store
                .append_to_with_publication("Account", "a", VersionCheck::Expected(1), vec![a2.clone()])
                .await
                .unwrap();
            store
                .append_to_with_publication("Order", "o", VersionCheck::New, vec![other])
                .await
                .unwrap();

            let pending = store.pending_publications("Account", 100).await.unwrap();
            let ids: Vec<_> = pending.iter().map(|e| e.event_id).collect();
            assert_eq!(ids, [a1.event_id, b1.event_id, a2.event_id]);
            assert_eq!(
                store
                    .pending_publications("Account", 2)
                    .await
                    .unwrap()
                    .len(),
                2
            );

            // b1 is delivered but a1 isn't: the cursor can't pass a1, and b1's persisted
            // acknowledgement keeps it out of the pending list.
            store.acknowledge_publication(b1.event_id).await.unwrap();
            let ids: Vec<_> = store
                .pending_publications("Account", 100)
                .await
                .unwrap()
                .iter()
                .map(|e| e.event_id)
                .collect();
            assert_eq!(ids, [a1.event_id, a2.event_id]);
            assert_eq!(cursor("Account").await, Some(row_id(a1.event_id).await - 1));

            // Once a1 is delivered the cursor moves over a1 and b1.
            store.acknowledge_publication(a1.event_id).await.unwrap();
            let ids: Vec<_> = store
                .pending_publications("Account", 100)
                .await
                .unwrap()
                .iter()
                .map(|e| e.event_id)
                .collect();
            assert_eq!(ids, [a2.event_id]);
            assert_eq!(cursor("Account").await, Some(row_id(b1.event_id).await));
            // No marker rows are written.
            assert_eq!(count("event_publications", "").await, 0);
            assert_eq!(
                store
                    .pending_publications("Order", 100)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn failed_before_response_delivery_fails_the_transaction_and_skips_the_rest() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let (recording, recorder) = recording_bus().await;
        let failing = ArcLaravelEventBus::new(Arc::clone(recording.inner()))
            .with_before_response(Arc::new(FailingBus));
        let commands: LaravelCommandBus<Account> = command_bus(&store, &failing).unwrap();

        app.scope(async || {
            let result: laravel::Result<()> = db::transaction(async |_| {
                create_widget("committed").await?;
                commands.dispatch(open("before"), ctx()).await?;
                Ok(())
            })
            .await;
            let error = result.unwrap_err();
            assert!(error.is::<db::AfterCommitError>(), "{error:?}");
            assert_eq!(count("widgets", "").await, 1);
            assert_eq!(count("events", "").await, 1);
            arc_laravel::wait_for_deliveries().await;
            // Nothing after the response ran, and the event is pending.
            assert!(recorder.seen.lock().unwrap().is_empty());
            assert_eq!(
                store
                    .pending_publications("Account", 100)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        })
        .await;
        assert!(records(&app).await.is_empty());
    }
}

backend_tests! {
    #[tokio::test]
    async fn failed_after_response_delivery_keeps_events_pending_for_the_relay() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let failing = ArcLaravelEventBus::new(Arc::new(FailingBus));
        let commands: LaravelCommandBus<Account> = command_bus(&store, &failing).unwrap();

        app.scope(async || {
            // The command and its transaction succeed: delivery fails after the response.
            db::transaction(async |_| {
                create_widget("committed").await?;
                commands.dispatch(open("relay"), ctx()).await?;
                Ok(())
            })
            .await
            .unwrap();
            arc_laravel::wait_for_deliveries().await;
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(count("event_publication_acks", "").await, 0);
            assert_eq!(count("widgets", "").await, 1);
            assert_eq!(count("events", "").await, 1);
            assert_eq!(
                store
                    .pending_publications("Account", 100)
                    .await
                    .unwrap()
                    .len(),
                1
            );

            // Outside a transaction the command still succeeds: the events are committed and
            // stay pending for the relay.
            commands.dispatch(deposit("relay", 7), ctx()).await.unwrap();
            arc_laravel::wait_for_deliveries().await;
            let pending = store.pending_publications("Account", 100).await.unwrap();
            assert_eq!(
                pending.iter().map(|e| e.sequence).collect::<Vec<_>>(),
                [1, 2]
            );

            let (bus, recorder) = recording_bus().await;
            let relayed = relay_pending_publications(&store, &bus, "Account", 100)
                .await
                .unwrap();
            assert_eq!(relayed, 2);
            arc_laravel::wait_for_deliveries().await;
            assert_eq!(
                *recorder.seen.lock().unwrap(),
                ["arc AccountOpened 1", "arc Deposited 2"]
            );
            assert!(
                store
                    .pending_publications("Account", 100)
                    .await
                    .unwrap()
                    .is_empty()
            );
        })
        .await;
        // The relay also reached the Laravel listener.
        assert_eq!(
            records(&app).await,
            [
                "laravel AccountOpened 1 (widgets 1)",
                "laravel Deposited 2 (widgets 1)"
            ]
        );
    }
}

backend_tests! {
    #[tokio::test]
    async fn the_bus_does_not_take_handlers_through_the_wrapper() {
        let mut bus = ArcLaravelEventBus::default();
        let (_, recorder) = recording_bus().await;
        assert!(bus.subscribe(Box::new(recorder)).await.is_err());
    }
}

backend_tests! {
    #[tokio::test]
    async fn command_errors_keep_their_arc_type() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let commands: LaravelCommandBus<Account> =
            command_bus(&store, &ArcLaravelEventBus::default()).unwrap();
        app.scope(async || {
            let error = commands
                .dispatch(deposit("nope", 1), ctx())
                .await
                .unwrap_err();
            assert!(matches!(error, CommandBusError::HandleFailed { .. }));
        })
        .await;
    }
}

backend_tests! {
    /// Arc's multi-aggregate `CommandBus::transaction` needs `EventStore::append_batch`, which
    /// `LaravelEventStore` does not offer: the first command is refused with
    /// `EventStoreError::Unsupported` and nothing is stored. (`LaravelCommandBus::transaction` is
    /// the Laravel `db::transaction` that covers several commands instead.)
    #[tokio::test]
    async fn arc_command_bus_transactions_are_unsupported_and_store_nothing() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let (bus, recorder) = recording_bus().await;
        let commands: LaravelCommandBus<Account> = command_bus(&store, &bus).unwrap();
        app.scope(async || {
            let arc_bus: &arc_core::command_bus::CommandBus<Account> = &commands;
            let error = arc_bus
                .transaction(|tx| async move {
                    tx.dispatch(arc_bus, open("acc-1"), ctx()).await?;
                    tx.dispatch(arc_bus, open("acc-2"), ctx()).await
                })
                .await
                .unwrap_err();
            assert!(
                matches!(
                    error,
                    CommandBusError::AppendFailed {
                        source: EventStoreError::Unsupported,
                        ..
                    }
                ),
                "{error:?}"
            );
            assert_eq!(count("events", "").await, 0);
            assert_eq!(count("event_publications", "").await, 0);
            // A plain command still works.
            commands.dispatch(open("acc-1"), ctx()).await.unwrap();
            assert_eq!(count("events", "").await, 1);
            // Delivery runs after the response by default: wait for it.
            arc_laravel::wait_for_deliveries().await;
        })
        .await;
        assert_eq!(*recorder.seen.lock().unwrap(), ["arc AccountOpened 1"]);
    }
}
