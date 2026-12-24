//! Snapshots written by `append_request` in the append's own transaction, sealed with a MAC
//! when an integrity key is configured.
#[macro_use]
mod common;

use arc_core::command_bus::{CommandContext, SnapshotPolicy};
use arc_core::event_store::{AppendRequest, EventStore, EventStoreError, VersionCheck};
use arc_core::snapshot::Snapshot;
use arc_laravel::LaravelCommandBus;
use arc_laravel::{ArcLaravelEventBus, LaravelEventStore, command_bus};
use common::*;
use laravel::db;
use laravel::testing::prelude::*;
use serde_json::json;

async fn store(app: &Application) -> LaravelEventStore {
    (*app.resolve::<LaravelEventStore>().await).clone()
}

fn ctx() -> CommandContext {
    CommandContext::for_actor("tester")
}

fn deposit(id: &str, amount: i64) -> AccountCommand {
    AccountCommand::Deposit {
        id: id.into(),
        amount,
    }
}

/// A command bus that snapshots with every command, to test the snapshot write itself.
fn every_command(store: &LaravelEventStore) -> LaravelCommandBus<Account> {
    command_bus(store, &ArcLaravelEventBus::default())
        .unwrap()
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(1))
}

async fn snapshot_version(store: &LaravelEventStore, id: &str) -> Option<i64> {
    store
        .load_snapshot_for("Account", id)
        .await
        .unwrap()
        .map(|snapshot| snapshot.version)
}

/// Reject every snapshot insert with "injected snapshot failure".
async fn reject_snapshots() {
    if is_postgres() {
        exec(
            "CREATE FUNCTION reject_snapshot() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'injected snapshot failure'; END $$",
        )
        .await;
        exec(
            "CREATE TRIGGER reject_snapshot BEFORE INSERT ON snapshots \
             FOR EACH ROW EXECUTE FUNCTION reject_snapshot()",
        )
        .await;
    } else {
        exec(
            "CREATE TRIGGER reject_snapshot BEFORE INSERT ON snapshots \
             BEGIN SELECT RAISE(ABORT, 'injected snapshot failure'); END",
        )
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn the_default_snapshots_once_five_events_accumulated() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let commands: LaravelCommandBus<Account> =
            command_bus(&store, &ArcLaravelEventBus::default()).unwrap();
        app.scope(async || {
            commands
                .dispatch(AccountCommand::Open { id: "s".into() }, ctx())
                .await
                .unwrap();
            // Events 1 to 4: no snapshot yet.
            for amount in [5, 7, 1] {
                commands
                    .dispatch(deposit("s", amount), ctx())
                    .await
                    .unwrap();
                assert_eq!(snapshot_version(&store, "s").await, None);
            }
            // The fifth event writes one with its events.
            commands.dispatch(deposit("s", 2), ctx()).await.unwrap();
            let snapshot = store
                .load_snapshot_for("Account", "s")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(snapshot.version, 5);
            assert_eq!(snapshot.state["revision"], json!(1));
            assert_eq!(snapshot.state["state"]["balance"], json!(15));

            // The next commands resume from it and its tail; the tenth event writes the next one.
            for _ in 6..10 {
                commands.dispatch(deposit("s", 1), ctx()).await.unwrap();
                assert_eq!(snapshot_version(&store, "s").await, Some(5));
            }
            commands.dispatch(deposit("s", 1), ctx()).await.unwrap();
            let snapshot = store
                .load_snapshot_for("Account", "s")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (snapshot.version, snapshot.state["state"]["balance"].clone()),
                (10, json!(20))
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_failed_snapshot_write_rolls_back_the_append() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let commands = every_command(&store);
        app.scope(async || {
            reject_snapshots().await;
            let error = commands
                .dispatch(AccountCommand::Open { id: "x".into() }, ctx())
                .await
                .unwrap_err();
            assert!(
                format!("{error:?}").contains("injected snapshot failure"),
                "{error:?}"
            );
            assert_eq!(count("events", "").await, 0);
            assert_eq!(count("snapshots", "").await, 0);
            assert_eq!(cursor("Account").await, None);
            assert!(
                store
                    .pending_publications("Account", 10)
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
    async fn an_app_rollback_discards_the_snapshot() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        let commands = every_command(&store);
        app.scope(async || {
            let result: laravel::Result<()> = db::transaction(async |_| {
                create_widget("doomed").await?;
                commands
                    .dispatch(AccountCommand::Open { id: "rb".into() }, ctx())
                    .await?;
                assert_eq!(count("snapshots", "").await, 1);
                Err(laravel::Error::msg("roll back"))
            })
            .await;
            assert!(result.is_err());
            assert_eq!(count("events", "").await, 0);
            assert_eq!(count("snapshots", "").await, 0);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_snapshot_for_a_conflicting_append_is_not_written() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        app.scope(async || {
            let first = stamped_event("Account", "c", 1, "AccountOpened", json!({}));
            store
                .append_to("Account", "c", VersionCheck::New, vec![first])
                .await
                .unwrap();
            let stale = stamped_event("Account", "c", 1, "AccountOpened", json!({}));
            let result = store
                .append_request(AppendRequest {
                    aggregate_type: "Account",
                    aggregate_id: "c",
                    version_check: VersionCheck::New,
                    events: vec![stale],
                    snapshot: Some(Snapshot::new("c", "Account", 1, json!({ "state": 1 }))),
                    queue_publication: true,
                    personal: Vec::new(),
                })
                .await;
            assert!(matches!(
                result,
                Err(EventStoreError::ConcurrencyConflict {
                    expected: 0,
                    actual: 1,
                    ..
                })
            ));
            assert_eq!(count("snapshots", "").await, 0);

            // A multi-event batch that collides past its first event rolls back entirely.
            let batch = vec![
                stamped_event("Account", "c", 2, "Deposited", json!({ "amount": 1 })),
                stamped_event("Account", "c", 3, "Deposited", json!({ "amount": 2 })),
            ];
            exec(
                "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, \
                 payload, \"timestamp\", actor_id, timestamp_utc_us, correlation_id) VALUES \
                 ('00000000-0000-0000-0000-000000000003', 'Account', 'c', 3, 'Injected', '{}', 0, \
                 'test', 0, '00000000-0000-0000-0000-000000000000')",
            )
            .await;
            let result = store
                .append_request(AppendRequest {
                    aggregate_type: "Account",
                    aggregate_id: "c",
                    version_check: VersionCheck::Expected(1),
                    events: batch,
                    snapshot: Some(Snapshot::new("c", "Account", 3, json!({ "state": 3 }))),
                    queue_publication: false,
                    personal: Vec::new(),
                })
                .await;
            assert!(matches!(
                result,
                Err(EventStoreError::ConcurrencyConflict {
                    expected: 1,
                    actual: 3,
                    ..
                })
            ));
            assert_eq!(count("events", "WHERE sequence = 2").await, 0);
            assert_eq!(count("snapshots", "").await, 0);

            // An expectation past the stream's end is a conflict too, not a gap.
            let ahead = stamped_event("Account", "short", 6, "Deposited", json!({}));
            let first = stamped_event("Account", "short", 1, "AccountOpened", json!({}));
            store
                .append_to("Account", "short", VersionCheck::New, vec![first])
                .await
                .unwrap();
            assert!(matches!(
                store
                    .append_to("Account", "short", VersionCheck::Expected(5), vec![ahead])
                    .await,
                Err(EventStoreError::ConcurrencyConflict {
                    expected: 5,
                    actual: 1,
                    ..
                })
            ));
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn sealed_snapshots_are_verified_and_tampered_ones_replay() {
        let db = TestDb::new();
        let app = db.app_with_key();
        migrate(&app).await;
        let store = store(&app).await;
        assert!(store.has_integrity());
        let commands = every_command(&store);
        app.scope(async || {
            commands
                .dispatch(AccountCommand::Open { id: "m".into() }, ctx())
                .await
                .unwrap();
            commands.dispatch(deposit("m", 10), ctx()).await.unwrap();

            // The stored row carries the MAC; loads strip it.
            let raw: String = app_db()
                .query(if is_postgres() {
                    "SELECT state::text FROM snapshots WHERE aggregate_id = 'm'"
                } else {
                    "SELECT state FROM snapshots WHERE aggregate_id = 'm'"
                })
                .scalar()
                .await
                .unwrap()
                .unwrap();
            let raw: serde_json::Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(raw["key_id"], json!("test-key"));
            assert!(raw["mac"].is_string());
            let loaded = store
                .load_snapshot_for("Account", "m")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(loaded.state["state"]["balance"], json!(10));
            assert!(loaded.state.get("mac").is_none());
            assert_eq!(
                store.load_snapshot("m").await.unwrap().map(|s| s.version),
                Some(2)
            );

            // Tamper with the balance: the snapshot is ignored and the command replays.
            exec(if is_postgres() {
                "UPDATE snapshots SET state = jsonb_set(state, '{state,balance}', '1000000') \
                 WHERE aggregate_id = 'm'"
            } else {
                "UPDATE snapshots SET state = json_set(state, '$.state.balance', 1000000) \
                 WHERE aggregate_id = 'm'"
            })
            .await;
            assert!(
                store
                    .load_snapshot_for("Account", "m")
                    .await
                    .unwrap()
                    .is_none()
            );
            commands.dispatch(deposit("m", 1), ctx()).await.unwrap();
            let loaded = store
                .load_snapshot_for("Account", "m")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(loaded.state["state"]["balance"], json!(11));

            // An unsigned snapshot is ignored too.
            exec(if is_postgres() {
                "UPDATE snapshots SET state = state - 'mac' WHERE aggregate_id = 'm'"
            } else {
                "UPDATE snapshots SET state = json_remove(state, '$.mac') WHERE aggregate_id = 'm'"
            })
            .await;
            assert!(
                store
                    .load_snapshot_for("Account", "m")
                    .await
                    .unwrap()
                    .is_none()
            );

            // save_snapshot seals as well, against the event at the snapshot's version.
            store
                .save_snapshot(&Snapshot::new(
                    "m",
                    "Account",
                    3,
                    json!({ "revision": 1, "state": { "version": 3, "opened": true, "balance": 11 } }),
                ))
                .await
                .unwrap();
            assert!(
                store
                    .load_snapshot_for("Account", "m")
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(matches!(
                store
                    .save_snapshot(&Snapshot::new("m", "Account", 99, json!({ "revision": 1 })))
                    .await,
                Err(EventStoreError::Integrity { .. })
            ));
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn an_older_snapshot_never_replaces_a_newer_one() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        app.scope(async || {
            let at =
                |version: i64, state: serde_json::Value| Snapshot::new("s", "Account", version, state);
            store
                .save_snapshot(&at(10, json!({ "n": 1 })))
                .await
                .unwrap();
            // An older snapshot is ignored without an error.
            store
                .save_snapshot(&at(5, json!({ "n": 2 })))
                .await
                .unwrap();
            let stored = store
                .load_snapshot_for("Account", "s")
                .await
                .unwrap()
                .unwrap();
            assert_eq!((stored.version, stored.state), (10, json!({ "n": 1 })));
            // An equal version still rewrites.
            store
                .save_snapshot(&at(10, json!({ "n": 3 })))
                .await
                .unwrap();
            let stored = store
                .load_snapshot_for("Account", "s")
                .await
                .unwrap()
                .unwrap();
            assert_eq!((stored.version, stored.state), (10, json!({ "n": 3 })));
        })
        .await;
    }
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Person {
    version: i64,
}

#[async_trait::async_trait]
impl arc_core::aggregate::Aggregate for Person {
    type Command = AccountCommand;
    type Event = ();
    type Error = AccountError;
    fn aggregate_type() -> &'static str {
        "Person"
    }
    fn version(&self) -> i64 {
        self.version
    }
    async fn handle(&self, _: AccountCommand) -> Result<Vec<arc_core::event::Event>, AccountError> {
        Ok(vec![stamped_event(
            "Person",
            "p",
            self.version + 1,
            "Registered",
            json!({ "name": "Zyxgard" }),
        )])
    }
    fn apply(&mut self, event: &arc_core::event::Event) {
        self.version = event.sequence;
    }
    fn forgettable(_: &arc_core::event::Event) -> Option<arc_core::personal::Forgettable> {
        Some(arc_core::personal::Forgettable::new("p", ["name"]))
    }
}

backend_tests! {
    /// This store has no place for forgettable fields: it refuses them, and never saves them in
    /// plain text or without their values.
    #[tokio::test]
    async fn forgettable_fields_are_refused() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = store(&app).await;
        app.scope(async || {
            let bus: LaravelCommandBus<Person> =
                command_bus(&store, &ArcLaravelEventBus::default()).unwrap();
            let error = bus.dispatch(deposit("p", 1), ctx()).await.unwrap_err().to_string();
            assert!(error.contains("arc-laravel"), "{error}");
            assert!(!error.contains("Zyxgard"), "{error}");

            let event = stamped_event("Person", "p", 1, "Registered", json!({ "name": "Zyxgard" }));
            let (events, personal) =
                arc_core::personal::split::<Person>(vec![event]).unwrap();
            let error = store
                .append_request(AppendRequest {
                    aggregate_type: "Person",
                    aggregate_id: "p",
                    version_check: VersionCheck::New,
                    events,
                    snapshot: None,
                    queue_publication: false,
                    personal,
                })
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains("arc-laravel cannot store"), "{error}");
            assert_eq!(count("events", "").await, 0);
        })
        .await;
    }
}
