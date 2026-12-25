//! `arc_es_sqlite::SqliteEventStore`'s unit tests (crates/arc-es-sqlite/src/lib.rs), ported so
//! both stores are held to the same contract. Names match the originals. Two pool tests are
//! not ported (see the crate README); `laravel_connections_have_a_bounded_busy_timeout`
//! replaces the first.
#[macro_use]
mod common;

use std::sync::Mutex;

use arc_core::audit::AuditMetadata;
use arc_core::command_bus::{CommandBus, CommandContext};
use arc_core::event::{Event, NewEvent};
use arc_core::event_bus::{EventBus, EventBusError, EventBusResult, EventHandler};
use arc_core::event_store::{EventStore, EventStoreError, InMemoryEventStore, VersionCheck};
use arc_core::publication::relay_pending_publications;
use arc_core::snapshot::Snapshot;
use arc_laravel::LaravelEventStore;
use async_trait::async_trait;
use common::*;
use serde_json::json;
use uuid::Uuid;

/// Run `test` inside a Laravel context on a migrated database.
async fn with_store(integrity: bool, test: impl AsyncFnOnce(LaravelEventStore)) {
    let db = TestDb::new();
    let app = if integrity {
        db.app_with_key()
    } else {
        db.app()
    };
    migrate(&app).await;
    let store = (*app.resolve::<LaravelEventStore>().await).clone();
    app.scope(async || test(store).await).await;
}

/// Run `sql` on the default connection; returns the rows it changed.
async fn exec_count(sql: &str) -> u64 {
    app_db()
        .query(q(sql))
        .statement()
        .await
        .unwrap()
        .rows_affected()
}

#[derive(Default)]
struct PublicationBus {
    fail_ack: std::sync::atomic::AtomicBool,
    delivered: Mutex<Vec<Event>>,
}

#[async_trait]
impl EventBus for PublicationBus {
    async fn publish(&self, events: Vec<Event>) -> EventBusResult<()> {
        self.delivered.lock().unwrap().extend(events);
        if self.fail_ack.load(std::sync::atomic::Ordering::SeqCst) {
            Err(EventBusError::other("injected lost broker ack"))
        } else {
            Ok(())
        }
    }

    async fn subscribe(&mut self, _: Box<dyn EventHandler>) -> EventBusResult<()> {
        Ok(())
    }
}

backend_tests! {
    #[tokio::test]
    async fn durable_command_returns_committed_success_after_publish_ack_failure() {
        with_store(false, async |store| {
            let offline_bus = PublicationBus::default();
            offline_bus
                .fail_ack
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let command_bus =
                CommandBus::<Account>::new(Box::new(store.clone()), Box::new(offline_bus))
                    .with_durable_publication()
                    .unwrap();
            let committed = command_bus
                .dispatch(
                    AccountCommand::Open {
                        id: "command-recovery".into(),
                    },
                    CommandContext::for_actor("test"),
                )
                .await
                .unwrap();
            assert_eq!(committed.len(), 1);
            assert_eq!(
                store.pending_publications("Account", 100).await.unwrap(),
                committed
            );
            let recovered_bus = PublicationBus::default();
            assert_eq!(
                relay_pending_publications(&store, &recovered_bus, "Account", 100)
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(*recovered_bus.delivered.lock().unwrap(), committed);
            assert!(
                store
                    .pending_publications("Account", 100)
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
    async fn durable_publication_survives_reopen_and_lost_ack_with_same_event_id() {
        let db = TestDb::new();
        let event = stamped_event("User", "recover", 1, "UserCreated", json!({"name": "Ada"}))
            .with_stored_timestamp_precision();
        {
            let app = db.app();
            migrate(&app).await;
            let store = app.resolve::<LaravelEventStore>().await;
            app.scope(async || {
                store
                    .append_to_with_publication(
                        "User",
                        "recover",
                        VersionCheck::New,
                        vec![event.clone()],
                    )
                    .await
                    .unwrap();
                let other = stamped_event("Product", "other", 1, "ProductCreated", json!({}));
                store
                    .append_to_with_publication("Product", "other", VersionCheck::New, vec![other])
                    .await
                    .unwrap();
            })
            .await;
            // Dropping the application models a process stopping after commit, before it
            // ever attempts publication.
        }
        let app = db.app();
        let store = app.resolve::<LaravelEventStore>().await;
        app.scope(async || {
            assert_eq!(
                store.pending_publications("User", 0).await.unwrap().len(),
                0
            );
            assert_eq!(
                store.pending_publications("User", 1).await.unwrap(),
                vec![event.clone()]
            );
            let bus = PublicationBus::default();
            bus.fail_ack
                .store(true, std::sync::atomic::Ordering::SeqCst);
            assert!(
                relay_pending_publications(&*store, &bus, "User", 100)
                    .await
                    .is_err()
            );
            assert_eq!(
                store.pending_publications("User", 100).await.unwrap(),
                vec![event.clone()]
            );
            bus.fail_ack
                .store(false, std::sync::atomic::Ordering::SeqCst);
            assert_eq!(
                relay_pending_publications(&*store, &bus, "User", 100)
                    .await
                    .unwrap(),
                1
            );
            assert!(
                store
                    .pending_publications("User", 100)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                store
                    .pending_publications("Product", 100)
                    .await
                    .unwrap()
                    .len(),
                1
            );
            assert_eq!(
                *bus.delivered.lock().unwrap(),
                vec![event.clone(), event.clone()]
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_failed_insert_rolls_back_the_whole_published_append() {
        with_store(false, async |store| {
            if is_postgres() {
                exec(
                    "CREATE FUNCTION reject_second() RETURNS trigger LANGUAGE plpgsql AS \
                     $$ BEGIN RAISE EXCEPTION 'injected append failure'; END $$",
                )
                .await;
                exec(
                    "CREATE TRIGGER reject_second BEFORE INSERT ON events FOR EACH ROW \
                     WHEN (NEW.sequence = 2) EXECUTE FUNCTION reject_second()",
                )
                .await;
            } else {
                exec(
                    "CREATE TRIGGER reject_second BEFORE INSERT ON events WHEN NEW.sequence = 2 \
                     BEGIN SELECT RAISE(ABORT, 'injected append failure'); END",
                )
                .await;
            }
            let events = vec![
                stamped_event("User", "rollback", 1, "UserCreated", json!({})),
                stamped_event("User", "rollback", 2, "UserRenamed", json!({})),
            ];
            assert!(
                store
                    .append_to_with_publication("User", "rollback", VersionCheck::New, events)
                    .await
                    .is_err()
            );
            assert!(
                store
                    .load_stream("User", "rollback")
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(
                store
                    .pending_publications("User", 100)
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
    async fn test_append_and_load_single_event() {
        with_store(false, async |store| {
            let event = stamped_event(
                "User",
                "user-123",
                1,
                "UserCreated",
                json!({ "name": "Alice" }),
            );
            store
                .append("user-123", VersionCheck::New, vec![event])
                .await
                .unwrap();
            let loaded = store.load("user-123").await.unwrap();
            assert_eq!(loaded.len(), 1);
            assert_eq!(loaded[0].aggregate_id, "user-123");
            assert_eq!(loaded[0].event_type, "UserCreated");
            assert_eq!(loaded[0].sequence, 1);
            assert_eq!(loaded[0].audit.actor_id, "test");
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn load_event_uses_complete_stream_identity_and_sequence() {
        with_store(false, async |store| {
            let event = stamped_event("User", "shared-id", 1, "UserCreated", json!({"v": 1}));
            store
                .append_to("User", "shared-id", VersionCheck::New, vec![event.clone()])
                .await
                .unwrap();
            store
                .append_to(
                    "Product",
                    "shared-id",
                    VersionCheck::New,
                    vec![stamped_event(
                        "Product",
                        "shared-id",
                        1,
                        "ProductCreated",
                        json!({}),
                    )],
                )
                .await
                .unwrap();
            let loaded = store.load_event("User", "shared-id", 1).await.unwrap();
            assert_eq!(loaded.map(|e| e.event_id), Some(event.event_id));
            assert_eq!(
                store.load_event("Order", "shared-id", 1).await.unwrap(),
                None
            );
            assert_eq!(
                store.load_event("User", "shared-id", 2).await.unwrap(),
                None
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn in_memory_and_sqlite_stores_return_the_same_timestamp() {
        with_store(false, async |sqlite| {
            let memory = InMemoryEventStore::new();
            let mut event = stamped_event("User", "precision-user", 1, "UserCreated", json!({}));
            event.timestamp = 1_700_000_000_789;
            for store in [&sqlite as &dyn EventStore, &memory as &dyn EventStore] {
                store
                    .append_to(
                        "User",
                        "precision-user",
                        VersionCheck::New,
                        vec![event.clone()],
                    )
                    .await
                    .unwrap();
            }
            let from_sqlite = sqlite
                .load_event("User", "precision-user", 1)
                .await
                .unwrap();
            let from_memory = memory
                .load_event("User", "precision-user", 1)
                .await
                .unwrap();
            assert_eq!(
                from_sqlite.as_ref().map(|e| e.timestamp),
                Some(1_700_000_000_000)
            );
            assert_eq!(from_memory, from_sqlite);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn load_event_verifies_the_persisted_integrity_signature() {
        with_store(true, async |store| {
            let mut first = stamped_event("User", "integrity-user", 1, "UserCreated", json!({"v": 1}));
            first.timestamp = 1_700_000_000_000;
            let mut second = stamped_event("User", "integrity-user", 2, "UserUpdated", json!({"v": 2}));
            second.timestamp = 1_700_000_001_000;
            store
                .append_to(
                    "User",
                    "integrity-user",
                    VersionCheck::New,
                    vec![first, second.clone()],
                )
                .await
                .unwrap();
            assert_eq!(
                store.load_event("User", "integrity-user", 2).await.unwrap(),
                Some(second)
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn same_instance_id_is_isolated_by_aggregate_type() {
        with_store(false, async |store| {
            store
                .append_to(
                    "Product",
                    "shared-id",
                    VersionCheck::New,
                    vec![stamped_event(
                        "Product",
                        "shared-id",
                        1,
                        "ProductCreated",
                        json!({}),
                    )],
                )
                .await
                .unwrap();
            store
                .append_to(
                    "Order",
                    "shared-id",
                    VersionCheck::New,
                    vec![stamped_event(
                        "Order",
                        "shared-id",
                        1,
                        "OrderPlaced",
                        json!({}),
                    )],
                )
                .await
                .unwrap();
            assert_eq!(
                store.load_stream("Product", "shared-id").await.unwrap()[0].event_type,
                "ProductCreated"
            );
            assert_eq!(
                store.load_stream("Order", "shared-id").await.unwrap()[0].event_type,
                "OrderPlaced"
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_append_multiple_events() {
        with_store(false, async |store| {
            let events = vec![
                stamped_event("User", "user-456", 1, "UserCreated", json!({})),
                stamped_event("User", "user-456", 2, "ProfileUpdated", json!({})),
                stamped_event("User", "user-456", 3, "EmailChanged", json!({})),
            ];
            store
                .append("user-456", VersionCheck::New, events)
                .await
                .unwrap();
            let loaded = store.load("user-456").await.unwrap();
            assert_eq!(loaded.len(), 3);
            assert_eq!(loaded[0].sequence, 1);
            assert_eq!(loaded[2].sequence, 3);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_integrity_append_persists_signatures() {
        with_store(true, async |store| {
            store
                .append(
                    "signed-1",
                    VersionCheck::New,
                    vec![
                        stamped_event("User", "signed-1", 1, "UserCreated", json!({})),
                        stamped_event("User", "signed-1", 2, "ProfileUpdated", json!({})),
                    ],
                )
                .await
                .unwrap();
            let rows = app_db()
                .query(
                    "SELECT integrity_signature, integrity_key_id FROM events \
                     WHERE aggregate_id = 'signed-1' ORDER BY sequence",
                )
                .select()
                .await
                .unwrap();
            assert_eq!(rows.len(), 2);
            for row in rows {
                let signature: Option<String> = row.try_get(0).unwrap();
                let key_id: Option<String> = row.try_get(1).unwrap();
                assert_eq!(signature.as_deref().map(str::len), Some(64));
                assert_eq!(key_id.as_deref(), Some("test-key"));
            }
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_integrity_load_rejects_tampered_payload() {
        with_store(true, async |store| {
            store
                .append(
                    "tamper-1",
                    VersionCheck::New,
                    vec![stamped_event(
                        "User",
                        "tamper-1",
                        1,
                        "UserCreated",
                        json!({"ok": true}),
                    )],
                )
                .await
                .unwrap();
            exec("UPDATE events SET payload = '{\"ok\": false}' WHERE aggregate_id = 'tamper-1'").await;
            let err = store.load("tamper-1").await.unwrap_err();
            assert!(matches!(err, EventStoreError::Integrity { .. }), "{err:?}");
            assert!(matches!(
                store.load_event("User", "tamper-1", 1).await,
                Err(EventStoreError::Integrity { .. })
            ));
        })
        .await;
    }
}

/// Every way to read the stream `actor` from `sequence` on. True when it verifies.
async fn actor_reads(store: &LaravelEventStore, sequence: i64) -> Vec<(&'static str, bool)> {
    use arc_core::event_store::{EventStoreResult, ProjectionRead};
    let ok = |result: EventStoreResult<usize>| match result {
        Ok(found) => {
            assert!(found > 0);
            true
        }
        Err(EventStoreError::Integrity { .. }) => false,
        Err(error) => panic!("{error:?}"),
    };
    let len = |events: Vec<Event>| events.len();
    let handles = ["UserCreated".to_string()];
    vec![
        ("load", ok(store.load("actor").await.map(len))),
        (
            "load_from",
            ok(store.load_from("actor", sequence).await.map(len)),
        ),
        (
            "load_stream",
            ok(store.load_stream("User", "actor").await.map(len)),
        ),
        (
            "load_stream_from",
            ok(store
                .load_stream_from("User", "actor", sequence)
                .await
                .map(len)),
        ),
        (
            "load_event",
            ok(store
                .load_event("User", "actor", sequence)
                .await
                .map(|event| event.iter().count())),
        ),
        ("stream_all", ok(store.stream_all(0).await.map(len))),
        (
            "pending",
            ok(store.pending_publications("User", 10).await.map(len)),
        ),
        (
            "projection",
            ok(store
                .stream_for_projection(&handles, ProjectionRead::All)
                .await
                .map(len)),
        ),
    ]
}

backend_tests! {
    #[tokio::test]
    async fn changed_actor_breaks_v2_chain() {
        with_store(true, async |off| {
            let on = off.clone().with_actor_signing(true).unwrap();
            // Both formats in one stream: 1 without the actor, 2 and 3 with it, 4 without.
            for (store, sequences) in [(&off, vec![1]), (&on, vec![2, 3]), (&off, vec![4])] {
                let check = match sequences[0] - 1 {
                    0 => VersionCheck::New,
                    version => VersionCheck::Expected(version),
                };
                let events = sequences
                    .iter()
                    .map(|n| stamped_event("User", "actor", *n, "UserCreated", json!({})))
                    .collect();
                store
                    .append_to_with_publication("User", "actor", check, events)
                    .await
                    .unwrap();
            }
            let actor = off.load_event("User", "actor", 1).await.unwrap().unwrap();
            let actor = actor.audit.actor_id;
            for (sequence, covered) in [(1, false), (2, true), (3, true), (4, false)] {
                for store in [&off, &on] {
                    for (path, verifies) in actor_reads(store, sequence).await {
                        assert!(verifies, "{path} {sequence}");
                    }
                }
                exec(&format!(
                    "UPDATE events SET actor_id = 'someone-else' WHERE sequence = {sequence}"
                ))
                .await;
                for store in [&off, &on] {
                    for (path, verifies) in actor_reads(store, sequence).await {
                        assert_eq!(verifies, !covered, "{path} {sequence}");
                    }
                }
                // Removing or adding the marker does not hide it.
                let changed = if covered {
                    "substr(integrity_signature, 4)"
                } else {
                    "'v2:' || integrity_signature"
                };
                let original: String = app_db()
                    .query(q(&format!(
                        "SELECT integrity_signature FROM events WHERE sequence = {sequence}"
                    )))
                    .select_one()
                    .await
                    .unwrap()
                    .unwrap()
                    .try_get(0)
                    .unwrap();
                assert_eq!(original.starts_with("v2:"), covered);
                exec(&format!(
                    "UPDATE events SET integrity_signature = {changed} WHERE sequence = {sequence}"
                ))
                .await;
                for (path, verifies) in actor_reads(&on, sequence).await {
                    assert!(!verifies, "{path} {sequence}");
                }
                exec(&format!(
                    "UPDATE events SET integrity_signature = '{original}', actor_id = '{actor}' \
                     WHERE sequence = {sequence}"
                ))
                .await;
            }
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn snapshot_with_v2_base_verifies() {
        with_store(true, async |off| {
            let on = off.clone().with_actor_signing(true).unwrap();
            let event = stamped_event("User", "snap", 1, "UserCreated", json!({}));
            on.append_to("User", "snap", VersionCheck::New, vec![event]).await.unwrap();
            let snapshot = Snapshot::new("snap", "User", 1, json!({ "state": {} }));
            on.save_snapshot(&snapshot).await.unwrap();
            for store in [&off, &on] {
                let loaded = store.load_snapshot_for("User", "snap").await.unwrap();
                assert_eq!(loaded.unwrap().state, snapshot.state);
            }
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_integrity_load_rejects_missing_signature() {
        with_store(true, async |store| {
            store
                .append(
                    "missing-sig",
                    VersionCheck::New,
                    vec![stamped_event(
                        "User",
                        "missing-sig",
                        1,
                        "UserCreated",
                        json!({}),
                    )],
                )
                .await
                .unwrap();
            exec("UPDATE events SET integrity_signature = NULL WHERE aggregate_id = 'missing-sig'")
                .await;
            let err = store.load("missing-sig").await.unwrap_err();
            assert!(matches!(err, EventStoreError::Integrity { .. }), "{err:?}");
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_integrity_load_from_uses_previous_signature() {
        with_store(true, async |store| {
            store
                .append(
                    "load-from-signed",
                    VersionCheck::New,
                    vec![
                        stamped_event("User", "load-from-signed", 1, "UserCreated", json!({})),
                        stamped_event("User", "load-from-signed", 2, "ProfileUpdated", json!({})),
                    ],
                )
                .await
                .unwrap();
            let loaded = store.load_from("load-from-signed", 2).await.unwrap();
            assert_eq!(loaded.len(), 1);
            assert_eq!(loaded[0].sequence, 2);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_integrity_stream_all_verifies_per_aggregate() {
        with_store(true, async |store| {
            for (id, check, sequence) in [
                ("signed-a", VersionCheck::New, 1),
                ("signed-b", VersionCheck::New, 1),
                ("signed-a", VersionCheck::Expected(1), 2),
            ] {
                store
                    .append(
                        id,
                        check,
                        vec![stamped_event("User", id, sequence, "E", json!({}))],
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(store.stream_all(0).await.unwrap().len(), 3);
            // From a later position, the first event's chain is resumed from the stored row.
            assert_eq!(store.stream_all(3).await.unwrap().len(), 1);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_optimistic_concurrency_control() {
        with_store(false, async |store| {
            store
                .append(
                    "user-789",
                    VersionCheck::New,
                    vec![stamped_event(
                        "User",
                        "user-789",
                        1,
                        "UserCreated",
                        json!({}),
                    )],
                )
                .await
                .unwrap();
            store
                .append(
                    "user-789",
                    VersionCheck::Expected(1),
                    vec![stamped_event(
                        "User",
                        "user-789",
                        2,
                        "ProfileUpdated",
                        json!({}),
                    )],
                )
                .await
                .unwrap();
            let result = store
                .append(
                    "user-789",
                    VersionCheck::Expected(1),
                    vec![stamped_event(
                        "User",
                        "user-789",
                        3,
                        "EmailChanged",
                        json!({}),
                    )],
                )
                .await;
            assert!(matches!(
                result,
                Err(EventStoreError::ConcurrencyConflict {
                    expected: 1,
                    actual: 2,
                    ..
                })
            ));
        })
        .await;
    }
}

fn user_event(id: &str, sequence: i64) -> Event {
    stamped_event("User", id, sequence, "Changed", json!({}))
}

fn is_duplicate(result: &Result<(), EventStoreError>, id: Uuid) -> bool {
    matches!(result, Err(EventStoreError::DuplicateEvent { event_id }) if *event_id == id)
}

backend_tests! {
    #[tokio::test]
    async fn duplicate_event_id() {
        with_store(true, async |store| {
            let first = user_event("dup-a", 1);
            let taken = first.event_id;
            store
                .append("dup-a", VersionCheck::New, vec![first])
                .await
                .unwrap();

            // Another stream, after a new event; then the same stream; then one new id twice.
            let mut copy = user_event("dup-b", 2);
            copy.event_id = taken;
            let other = store
                .append("dup-b", VersionCheck::New, vec![user_event("dup-b", 1), copy])
                .await;
            let mut copy = user_event("dup-a", 2);
            copy.event_id = taken;
            let same = store
                .append("dup-a", VersionCheck::Expected(1), vec![copy])
                .await;
            for result in [other, same] {
                assert!(is_duplicate(&result, taken), "{result:?}");
            }
            let twice = user_event("dup-c", 1);
            let id = twice.event_id;
            let mut copy = user_event("dup-c", 2);
            copy.event_id = id;
            let repeated = store
                .append("dup-c", VersionCheck::New, vec![twice, copy])
                .await;
            assert!(is_duplicate(&repeated, id), "{repeated:?}");
            assert_eq!(store.stream_all(0).await.unwrap().len(), 1);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn resend_with_stale_version_reports_duplicate() {
        with_store(false, async |store| {
            let sent = vec![user_event("resend", 1), user_event("resend", 2)];
            let first = sent[0].event_id;
            store
                .append("resend", VersionCheck::New, sent.clone())
                .await
                .unwrap();
            // A taken sequence, an invalid sequence, and a version past the stream's head.
            for (check, events) in [
                (VersionCheck::New, sent.clone()),
                (VersionCheck::Auto, sent.clone()),
                (VersionCheck::Expected(5), {
                    let mut event = user_event("resend", 6);
                    event.event_id = first;
                    vec![event]
                }),
            ] {
                let result = store.append("resend", check, events).await;
                assert!(is_duplicate(&result, first), "{check:?}: {result:?}");
            }
            // New ids with the old version are still a conflict.
            let stale = store
                .append("resend", VersionCheck::New, vec![user_event("resend", 1)])
                .await;
            assert!(
                matches!(
                    stale,
                    Err(EventStoreError::ConcurrencyConflict {
                        expected: 0,
                        actual: 2,
                        ..
                    })
                ),
                "{stale:?}"
            );
            assert_eq!(store.stream_all(0).await.unwrap().len(), 2);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_invalid_sequence() {
        with_store(false, async |store| {
            let result = store
                .append(
                    "user-999",
                    VersionCheck::New,
                    vec![stamped_event(
                        "User",
                        "user-999",
                        5,
                        "UserCreated",
                        json!({}),
                    )],
                )
                .await;
            assert!(matches!(
                result,
                Err(EventStoreError::InvalidSequence {
                    expected: 1,
                    actual: 5,
                    ..
                })
            ));
            assert!(store.load("user-999").await.unwrap().is_empty());
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_load_from_sequence() {
        with_store(false, async |store| {
            let events = vec![
                stamped_event("Order", "order-1", 1, "OrderCreated", json!({})),
                stamped_event("Order", "order-1", 2, "ItemAdded", json!({})),
                stamped_event("Order", "order-1", 3, "ItemAdded", json!({})),
                stamped_event("Order", "order-1", 4, "OrderShipped", json!({})),
            ];
            store
                .append("order-1", VersionCheck::New, events)
                .await
                .unwrap();
            let loaded = store.load_from("order-1", 3).await.unwrap();
            assert_eq!(loaded.len(), 2);
            assert_eq!(loaded[0].sequence, 3);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_get_version() {
        with_store(false, async |store| {
            assert_eq!(store.get_version("nope").await.unwrap(), 0);
            let events = vec![
                stamped_event("User", "u1", 1, "UserCreated", json!({})),
                stamped_event("User", "u1", 2, "ProfileUpdated", json!({})),
                stamped_event("User", "u1", 3, "EmailChanged", json!({})),
            ];
            store.append("u1", VersionCheck::New, events).await.unwrap();
            assert_eq!(store.get_version("u1").await.unwrap(), 3);
            assert_eq!(store.get_stream_version("User", "u1").await.unwrap(), 3);
            assert_eq!(store.get_stream_version("Order", "u1").await.unwrap(), 0);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_stream_all() {
        with_store(false, async |store| {
            store
                .append(
                    "user-1",
                    VersionCheck::New,
                    vec![
                        stamped_event("User", "user-1", 1, "UserCreated", json!({})),
                        stamped_event("User", "user-1", 2, "ProfileUpdated", json!({})),
                    ],
                )
                .await
                .unwrap();
            store
                .append(
                    "order-1",
                    VersionCheck::New,
                    vec![
                        stamped_event("Order", "order-1", 1, "OrderCreated", json!({})),
                        stamped_event("Order", "order-1", 2, "OrderShipped", json!({})),
                    ],
                )
                .await
                .unwrap();
            assert_eq!(store.stream_all(0).await.unwrap().len(), 4);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_empty_aggregate() {
        with_store(false, async |store| {
            assert_eq!(store.load("nothing").await.unwrap().len(), 0);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_audit_roundtrip_preserves_all_fields() {
        with_store(false, async |store| {
            let mut audit = AuditMetadata::test_default();
            audit.actor_id = "user-uuid-42".to_string();
            audit.actor_session_id = Some("sess-XYZ".to_string());
            audit.source_ip = Some("10.0.0.42".to_string());
            audit.user_agent = Some("Mozilla/5.0 (test)".to_string());
            audit.causation_id = Some(Uuid::new_v4());
            let expected_corr = audit.correlation_id;
            let expected_caus = audit.causation_id;
            let event = Event::new(NewEvent {
                aggregate_type: "User",
                aggregate_id: "u-audit",
                sequence: 1,
                event_type: "UserCreated",
                payload: json!({}),
            })
            .with_audit(audit);
            store
                .append("u-audit", VersionCheck::New, vec![event])
                .await
                .unwrap();
            let loaded = store.load("u-audit").await.unwrap();
            assert_eq!(loaded[0].audit.actor_id, "user-uuid-42");
            assert_eq!(
                loaded[0].audit.actor_session_id.as_deref(),
                Some("sess-XYZ")
            );
            assert_eq!(loaded[0].audit.source_ip.as_deref(), Some("10.0.0.42"));
            assert_eq!(
                loaded[0].audit.user_agent.as_deref(),
                Some("Mozilla/5.0 (test)")
            );
            assert_eq!(loaded[0].audit.correlation_id, expected_corr);
            assert_eq!(loaded[0].audit.causation_id, expected_caus);
            assert!(loaded[0].audit.timestamp_utc_us > 0);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_append_rejects_pending_audit() {
        with_store(false, async |store| {
            let event = Event::new(NewEvent {
                aggregate_type: "User",
                aggregate_id: "u-bad",
                sequence: 1,
                event_type: "UserCreated",
                payload: json!({}),
            });
            let err = store
                .append("u-bad", VersionCheck::New, vec![event])
                .await
                .unwrap_err();
            assert!(matches!(err, EventStoreError::InvalidAudit { .. }));
            assert_eq!(store.load("u-bad").await.unwrap().len(), 0);
        })
        .await;
    }
}

/// SQLite only: reads SQLite's query plan.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn test_actor_id_index_used() {
    with_store(false, async |store| {
        let mut audit = AuditMetadata::test_default();
        audit.actor_id = "alice-uuid".to_string();
        let event = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "u1",
            sequence: 1,
            event_type: "UserCreated",
            payload: json!({}),
        })
        .with_audit(audit);
        store
            .append("u1", VersionCheck::New, vec![event])
            .await
            .unwrap();
        let plan: Vec<String> = laravel::db::default_connection()
            .unwrap()
            .query("EXPLAIN QUERY PLAN SELECT * FROM events WHERE actor_id = 'alice-uuid'")
            .select()
            .await
            .unwrap()
            .iter()
            .map(|row| row.try_get::<String>("detail").unwrap())
            .collect();
        assert!(
            plan.iter().any(|d| d.contains("idx_events_actor_id")),
            "actor_id query did not use index; plan: {plan:?}"
        );
    })
    .await;
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_concurrent_appends() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = (*app.resolve::<LaravelEventStore>().await).clone();
        app.scope(async || {
            store
                .append(
                    "uc",
                    VersionCheck::New,
                    vec![stamped_event("User", "uc", 1, "UserCreated", json!({}))],
                )
                .await
                .unwrap();
        })
        .await;
        let spawn = |event_type: &'static str| {
            let app = app.clone();
            let store = store.clone();
            tokio::spawn(async move {
                app.scope(async || {
                    store
                        .append(
                            "uc",
                            VersionCheck::Expected(1),
                            vec![stamped_event("User", "uc", 2, event_type, json!({}))],
                        )
                        .await
                })
                .await
            })
        };
        let (h1, h2) = (spawn("U1"), spawn("U2"));
        let (r1, r2) = (h1.await.unwrap(), h2.await.unwrap());
        assert!(r1.is_ok() != r2.is_ok());
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_sequence_above_i32_max_roundtrips_without_truncation() {
        with_store(false, async |store| {
            let huge_seq: i64 = (i32::MAX as i64) + 1234;
            let huge_ts: i64 = 9_999_999_999;
            let inserted = exec_count(&format!(
                "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, \
                 payload, \"timestamp\", actor_id, timestamp_utc_us, correlation_id) \
                 VALUES ('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', 'User', 'u-big', {huge_seq}, \
                 'Event', '{{}}', {huge_ts}, 'tester', {huge_seq}, '00000000-0000-0000-0000-000000000001')"
            ))
            .await;
            assert_eq!(inserted, 1);
            let loaded = store.load("u-big").await.unwrap();
            assert_eq!(loaded.len(), 1);
            assert_eq!(loaded[0].sequence, huge_seq);
            assert_eq!(loaded[0].timestamp, (huge_ts as u64) * 1000);
            assert_eq!(store.get_version("u-big").await.unwrap(), huge_seq);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_legacy_backfilled_row_roundtrips() {
        with_store(false, async |store| {
            let inserted = exec_count(
                "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, \
                 payload, \"timestamp\", actor_id, timestamp_utc_us, correlation_id) \
                 VALUES ('11111111-1111-1111-1111-111111111111', 'User', 'u-legacy', 1, \
                 'UserCreated', '{}', 1700000000, 'legacy-pre-hipaa', 1700000000000000, \
                 '00000000-0000-0000-0000-000000000000')",
            )
            .await;
            assert_eq!(inserted, 1);
            let loaded = store.load("u-legacy").await.unwrap();
            assert_eq!(loaded.len(), 1);
            assert_eq!(loaded[0].audit.actor_id, "legacy-pre-hipaa");
            assert_eq!(loaded[0].audit.timestamp_utc_us, 1_700_000_000_000_000);
            assert_eq!(loaded[0].audit.correlation_id, Uuid::nil());
            assert!(loaded[0].audit.causation_id.is_none());
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_load_rejects_malformed_correlation_uuid() {
        with_store(false, async |store| {
            exec(
                "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, \
                 payload, \"timestamp\", actor_id, timestamp_utc_us, correlation_id) \
                 VALUES ('22222222-2222-2222-2222-222222222222', 'User', 'u-bad', 1, 'X', '{}', \
                 1700000000, 'tester', 1700000000000000, 'not-a-uuid')",
            )
            .await;
            let err = store.load("u-bad").await.unwrap_err();
            assert!(
                matches!(err, EventStoreError::SerializationError { ref message } if message.contains("Invalid correlation UUID")),
                "{err:?}"
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_caused_by_chain_roundtrips_through_sqlite() {
        with_store(false, async |store| {
            let bus = CommandBus::<Account>::new(
                Box::new(store.clone()),
                Box::new(arc_core::event_bus::InProcessEventBus::new()),
            );
            let first_ctx = CommandContext::for_actor("alice");
            let trigger_corr = first_ctx.correlation_id;
            let triggers = bus
                .dispatch(AccountCommand::Open { id: "c1".into() }, first_ctx)
                .await
                .unwrap();
            let follow_ctx = CommandContext::caused_by("worker", &triggers[0]);
            let follow_corr = follow_ctx.correlation_id;
            bus.dispatch(AccountCommand::Open { id: "c2".into() }, follow_ctx)
                .await
                .unwrap();
            let loaded = store.load("c2").await.unwrap();
            assert_eq!(loaded.len(), 1);
            assert_eq!(loaded[0].audit.correlation_id, trigger_corr);
            assert_eq!(loaded[0].audit.correlation_id, follow_corr);
            assert_eq!(loaded[0].audit.causation_id, Some(triggers[0].event_id));
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_event_ordering_within_aggregate() {
        with_store(false, async |store| {
            store
                .append(
                    "uo",
                    VersionCheck::New,
                    vec![
                        stamped_event("User", "uo", 1, "UserCreated", json!({})),
                        stamped_event("User", "uo", 2, "EmailChanged", json!({})),
                    ],
                )
                .await
                .unwrap();
            store
                .append(
                    "uo",
                    VersionCheck::Expected(2),
                    vec![
                        stamped_event("User", "uo", 3, "ProfileUpdated", json!({})),
                        stamped_event("User", "uo", 4, "PasswordChanged", json!({})),
                    ],
                )
                .await
                .unwrap();
            let loaded = store.load("uo").await.unwrap();
            for (i, e) in loaded.iter().enumerate() {
                assert_eq!(e.sequence, (i + 1) as i64);
            }
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_save_then_load_snapshot() {
        with_store(false, async |store| {
            let snap = Snapshot::new("agg-1", "User", 5, json!({ "name": "Alice" }));
            store.save_snapshot(&snap).await.unwrap();
            assert_eq!(
                store.load_snapshot("agg-1").await.unwrap(),
                Some(snap.clone())
            );
            assert_eq!(
                store.load_snapshot_for("User", "agg-1").await.unwrap(),
                Some(snap)
            );
            assert_eq!(
                store.load_snapshot_for("Order", "agg-1").await.unwrap(),
                None
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_load_snapshot_unknown_returns_none() {
        with_store(false, async |store| {
            assert_eq!(store.load_snapshot("missing").await.unwrap(), None);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn test_save_snapshot_upserts_newer_version() {
        with_store(false, async |store| {
            store
                .save_snapshot(&Snapshot::new("agg-2", "User", 3, json!({ "v": 3 })))
                .await
                .unwrap();
            let newer = Snapshot::new("agg-2", "User", 9, json!({ "v": 9 }));
            store.save_snapshot(&newer).await.unwrap();
            let loaded = store.load_snapshot("agg-2").await.unwrap().unwrap();
            assert_eq!(loaded.version, 9);
            assert_eq!(loaded.state["v"], 9);
        })
        .await;
    }
}

/// Replaces `event_pool_configures_initial_and_replacement_connections`: Laravel owns the pool,
/// and every SQLite connection it opens keeps Laravel's default 5 s busy timeout, the bound the diesel
/// store sets on its own connections.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn laravel_connections_have_a_bounded_busy_timeout() {
    with_store(false, async |_| {
        let timeout = laravel::db::default_connection()
            .unwrap()
            .query("PRAGMA busy_timeout")
            .scalar::<i64>()
            .await
            .unwrap();
        assert_eq!(timeout, Some(5000));
    })
    .await;
}
