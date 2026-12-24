//! One SQLite file shared with `arc_es_sqlite::SqliteEventStore`: same schema, same rows,
//! same integrity chain, in both directions.
#[macro_use]
mod common;

#[cfg(feature = "sqlite")]
use arc_core::event::Event as ArcEvent;
#[cfg(feature = "sqlite")]
use arc_core::event_store::{EventStore, EventStoreError, VersionCheck};
#[cfg(feature = "sqlite")]
use arc_core::projection::{ProjectionEngine, ProjectionError, ProjectionResult, Projector};
#[cfg(feature = "sqlite")]
use arc_core::read_model_store::{CheckpointKey, ReadModelStore, Upsert};
#[cfg(feature = "sqlite")]
use arc_es_sqlite::{SqliteEventStore, SqliteReadModelStore};
#[cfg(feature = "sqlite")]
use arc_laravel::LaravelEventStore;
use common::*;
#[cfg(feature = "sqlite")]
use diesel::connection::SimpleConnection;
#[cfg(feature = "sqlite")]
use diesel::{Connection, SqliteConnection};
#[cfg(feature = "sqlite")]
use serde_json::json;
#[cfg(feature = "sqlite")]
use std::sync::Arc;

#[cfg(feature = "sqlite")]
/// Apply every `up.sql` under Arc's `migrations/`, in order, as `diesel migration run` does.
fn diesel_migrate(path: &str) {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../../migrations");
    let mut dirs: Vec<_> = std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.join("up.sql").exists())
        .collect();
    dirs.sort();
    let mut connection = SqliteConnection::establish(path).unwrap();
    for dir in dirs {
        let sql = std::fs::read_to_string(dir.join("up.sql")).unwrap();
        connection
            .transaction(|conn| conn.batch_execute(&sql))
            .unwrap_or_else(|error| panic!("{}: {error}", dir.display()));
    }
}

#[cfg(feature = "sqlite")]
/// Columns, indexes (with their columns) and foreign keys of Arc's tables.
async fn schema() -> Vec<String> {
    let connection = laravel::db::default_connection().unwrap();
    let mut lines = Vec::new();
    for table in [
        "events",
        "snapshots",
        "event_publications",
        "event_publication_cursors",
        "event_publication_acks",
    ] {
        for row in connection
            .query("SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(?)")
            .bind(table)
            .select()
            .await
            .unwrap()
        {
            lines.push(format!(
                "{table} column {} {} notnull={} default={:?} pk={}",
                row.try_get::<String>(0).unwrap(),
                row.try_get::<String>(1).unwrap(),
                row.try_get::<i64>(2).unwrap(),
                row.try_get::<Option<String>>(3).unwrap(),
                row.try_get::<i64>(4).unwrap(),
            ));
        }
        let mut indexes = connection
            .query("SELECT name, \"unique\", origin, partial FROM pragma_index_list(?)")
            .bind(table)
            .select()
            .await
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row.try_get::<String>(0).unwrap(),
                    row.try_get::<i64>(1).unwrap(),
                    row.try_get::<String>(2).unwrap(),
                    row.try_get::<i64>(3).unwrap(),
                )
            })
            .collect::<Vec<_>>();
        indexes.sort();
        for (name, unique, origin, partial) in indexes {
            let columns = connection
                .query("SELECT name FROM pragma_index_info(?) ORDER BY seqno")
                .bind(name.clone())
                .select()
                .await
                .unwrap()
                .iter()
                .map(|row| {
                    row.try_get::<Option<String>>(0)
                        .unwrap()
                        .unwrap_or_default()
                })
                .collect::<Vec<_>>()
                .join(",");
            lines.push(format!(
                "{table} index {name} unique={unique} origin={origin} partial={partial} ({columns})"
            ));
        }
        for row in connection
            .query("SELECT \"table\", \"from\", \"to\" FROM pragma_foreign_key_list(?)")
            .bind(table)
            .select()
            .await
            .unwrap()
        {
            lines.push(format!(
                "{table} fk {} -> {}({})",
                row.try_get::<String>(1).unwrap(),
                row.try_get::<String>(0).unwrap(),
                row.try_get::<String>(2).unwrap(),
            ));
        }
    }
    lines
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn schema_matches_arc_diesel_migrations() {
    let diesel_db = TestDb::new();
    diesel_migrate(&diesel_db.file());
    let laravel_db = TestDb::new();
    let laravel_app = laravel_db.migrated().await;

    let expected = diesel_db.app().scope(async || schema().await).await;
    let actual = laravel_app.scope(async || schema().await).await;
    assert!(
        expected
            .iter()
            .any(|line| line.contains("idx_events_aggregate"))
    );
    assert!(
        expected
            .iter()
            .any(|line| line.contains("fk event_id -> events(event_id)"))
    );
    assert!(
        expected
            .iter()
            .any(|line| line.contains("idx_events_type_id") && line.contains("(aggregate_type,id)"))
    );
    assert!(
        expected
            .iter()
            .any(|line| line.starts_with("event_publication_cursors column last_event_id"))
    );
    assert_eq!(actual, expected);

    // The migration also runs on a file Arc's Diesel migrations created, and changes nothing.
    let migrated = diesel_db.migrated().await;
    assert_eq!(migrated.scope(async || schema().await).await, expected);
}

/// The migration commits its DDL, then the migrator records it in a transaction of its own.
/// After a crash between the two (the tables exist, the `migrations` row doesn't), the next
/// `migrate` runs it again, succeeds, and leaves the schema as it was.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn migrate_succeeds_again_after_a_crash_before_the_migration_row_was_recorded() {
    let db = TestDb::new();
    let app = db.migrated().await;
    let before = app.scope(async || schema().await).await;
    let recorded = async || -> i64 {
        laravel::db::default_connection()
            .unwrap()
            .query(
                "SELECT COUNT(*) FROM migrations \
                 WHERE migration = '2026_12_05_000001_create_arc_event_store_tables'",
            )
            .scalar::<i64>()
            .await
            .unwrap()
            .unwrap_or(0)
    };
    app.scope(async || {
        assert_eq!(recorded().await, 1);
        laravel::db::default_connection()
            .unwrap()
            .query(
                "DELETE FROM migrations \
                 WHERE migration = '2026_12_05_000001_create_arc_event_store_tables'",
            )
            .statement()
            .await
            .unwrap();
    })
    .await;

    let again = db.app();
    migrate(&again).await;
    again
        .scope(async || {
            assert_eq!(recorded().await, 1);
            assert_eq!(schema().await, before);
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn laravel_writes_load_and_verify_through_the_diesel_store() {
    let db = TestDb::new();
    let app = db
        .configure()
        .with_env("ARC_EVENT_INTEGRITY_KEY", KEY)
        .with_env("ARC_EVENT_INTEGRITY_KEY_ID", "test-key")
        .create();
    migrate(&app).await;
    let store = app.resolve::<LaravelEventStore>().await;
    assert!(store.has_integrity());

    let mut first = stamped_event("Account", "x", 1, "AccountOpened", json!({ "name": "Ada" }));
    first.timestamp = 1_700_000_000_789;
    let second = stamped_event("Account", "x", 2, "Deposited", json!({ "amount": 3 }));
    app.scope(async || {
        store
            .append_to_with_publication(
                "Account",
                "x",
                VersionCheck::New,
                vec![first.clone(), second.clone()],
            )
            .await
            .unwrap();
    })
    .await;

    let diesel = SqliteEventStore::new_with_integrity_key(&db.file(), KEY, "test-key")
        .await
        .unwrap();
    let loaded = diesel.load_stream("Account", "x").await.unwrap();
    assert_eq!(
        loaded,
        vec![
            first.clone().with_stored_timestamp_precision(),
            second.clone().with_stored_timestamp_precision()
        ]
    );
    assert_eq!(diesel.stream_all(0).await.unwrap().len(), 2);
    // Laravel tracks publication with a cursor, not marker rows: the diesel store sees
    // nothing queued, and Laravel sees both events pending.
    assert!(
        diesel
            .pending_publications("Account", 10)
            .await
            .unwrap()
            .is_empty()
    );
    app.scope(async || {
        assert_eq!(count("event_publications", "").await, 0);
        assert_eq!(
            store.pending_publications("Account", 10).await.unwrap(),
            loaded
        );
    })
    .await;

    // The diesel store continues the same chain, and Laravel verifies it.
    let third = stamped_event("Account", "x", 3, "Deposited", json!({ "amount": 4 }));
    diesel
        .append_to("Account", "x", VersionCheck::Expected(2), vec![third])
        .await
        .unwrap();
    app.scope(async || {
        let all = store.load_stream("Account", "x").await.unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(store.load_from("x", 3).await.unwrap().len(), 1);
    })
    .await;
}

backend_tests! {
    #[tokio::test]
    async fn v2_streams_are_shared_with_arc_stores() {
        use arc_core::event_store::{EventStore, EventStoreError, VersionCheck};

        let db = TestDb::new();
        let app = db
            .configure()
            .with_env("EVENT_INTEGRITY_KEY", KEY)
            .with_env("EVENT_INTEGRITY_KEY_ID", "test-key")
            .with_env("EVENT_INTEGRITY_SIGN_ACTOR", "true")
            .create();
        migrate(&app).await;
        let store = app.resolve::<arc_laravel::LaravelEventStore>().await;
        let arc: Box<dyn EventStore> = if is_postgres() {
            use arc_es_postgres::PostgresEventStore as Arc;
            let arc = Arc::new_with_integrity_key(&db.url(), KEY, "test-key").await;
            Box::new(arc.unwrap().with_actor_signing(true).unwrap())
        } else {
            use arc_es_sqlite::SqliteEventStore as Arc;
            let arc = Arc::new_with_integrity_key(&db.file(), KEY, "test-key").await;
            Box::new(arc.unwrap().with_actor_signing(true).unwrap())
        };
        let event =
            |n| stamped_event("Account", "v2", n, "Deposited", serde_json::json!({ "n": n }));
        app.scope(async || {
            let laravel: &dyn EventStore = &*store;
            let arc = &*arc;
            // Each one continues the other's chain.
            for (writer, n) in [(laravel, 1), (arc, 2), (laravel, 3)] {
                let check = if n == 1 { VersionCheck::New } else { VersionCheck::Expected(n - 1) };
                writer.append_to("Account", "v2", check, vec![event(n)]).await.unwrap();
            }
            assert_eq!(count("events", "WHERE integrity_signature LIKE 'v2:%'").await, 3);
            for n in 1..=3 {
                for reader in [laravel, arc] {
                    assert_eq!(reader.load_stream("Account", "v2").await.unwrap().len(), 3);
                }
                let actor = arc.load_event("Account", "v2", n).await.unwrap().unwrap();
                let actor = actor.audit.actor_id;
                exec(&format!("UPDATE events SET actor_id = 'x' WHERE sequence = {n}")).await;
                for reader in [laravel, arc] {
                    assert!(matches!(
                        reader.load_stream("Account", "v2").await,
                        Err(EventStoreError::Integrity { .. })
                    ));
                }
                exec(&format!("UPDATE events SET actor_id = '{actor}' WHERE sequence = {n}")).await;
            }
        })
        .await;
    }
}

backend_tests! {
    /// An Arc process with `ARC_EVENTS_APPEND_ONLY` on shares the database.
    #[tokio::test]
    async fn appends_with_append_only_trigger() {
        use arc_core::event_store::{EventStore, EventStoreError, VersionCheck};

        let db = TestDb::new();
        let app = db.configure().create();
        migrate(&app).await;
        if is_postgres() {
            let arc = arc_es_postgres::PostgresEventStore::new(&db.url()).await.unwrap();
            arc.with_append_only(true).initialize_schema().await.unwrap();
        } else {
            let arc = arc_es_sqlite::SqliteEventStore::new(&db.file()).await.unwrap();
            arc.apply_append_only(true).await.unwrap();
        }
        // Laravel's migration of a database that has the trigger.
        migrate(&app).await;
        let store = app.resolve::<arc_laravel::LaravelEventStore>().await;
        app.scope(async || {
            let store: &dyn EventStore = &*store;
            let event = |n| stamped_event("Account", "a", n, "Deposited", serde_json::json!({ "n": n }));
            let first = event(1);
            store
                .append_to_with_publication("Account", "a", VersionCheck::New, vec![first.clone()])
                .await
                .unwrap();
            store
                .append_to_with_publication("Account", "a", VersionCheck::Expected(1), vec![event(2)])
                .await
                .unwrap();
            let error = store
                .append_to("Account", "a", VersionCheck::New, vec![first.clone()])
                .await
                .unwrap_err();
            assert!(matches!(error, EventStoreError::DuplicateEvent { .. }), "{error:?}");
            store.acknowledge_publication(first.event_id).await.unwrap();
            store.flush_publications().await.unwrap();
            for sql in ["UPDATE events SET actor_id = 'x'", "DELETE FROM events"] {
                let error = app_db().query(q(sql)).statement().await.unwrap_err();
                assert!(error.to_string().contains("ARC_EVENTS_APPEND_ONLY"), "{error}");
            }
            assert_eq!(store.load_stream("Account", "a").await.unwrap().len(), 2);
        })
        .await;
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn diesel_writes_load_and_verify_through_the_laravel_store() {
    let db = TestDb::new();
    let app = db.app_with_key();
    migrate(&app).await;
    let store = app.resolve::<LaravelEventStore>().await;

    let diesel = SqliteEventStore::new_with_integrity_key(&db.file(), KEY, "test-key")
        .await
        .unwrap();
    let events = vec![
        stamped_event("Account", "y", 1, "AccountOpened", json!({})),
        stamped_event("Account", "y", 2, "Deposited", json!({ "amount": 9 })),
    ];
    diesel
        .append_to_with_publication("Account", "y", VersionCheck::New, events.clone())
        .await
        .unwrap();
    // arc-es-sqlite publishes through the same cursor tables: its first durable append of
    // the type seeds the cursor just below it (in a background flush; run it now).
    diesel.flush_publication_cursor().await.unwrap();
    let expected = diesel.load_stream("Account", "y").await.unwrap();

    app.scope(async || {
        assert_eq!(store.load_stream("Account", "y").await.unwrap(), expected);
        assert_eq!(
            store.load_event("Account", "y", 2).await.unwrap(),
            Some(expected[1].clone())
        );
        assert_eq!(store.stream_all(0).await.unwrap(), expected);
        // The diesel store's undelivered events are pending in the shared cursor.
        let pending = store.pending_publications("Account", 10).await.unwrap();
        assert_eq!(
            pending.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            [1, 2]
        );
        // Laravel continues the diesel chain; the cursor, already below its event, stays.
        let third = stamped_event("Account", "y", 3, "Deposited", json!({ "amount": 1 }));
        store
            .append_to_with_publication("Account", "y", VersionCheck::Expected(2), vec![third])
            .await
            .unwrap();
        let pending = store.pending_publications("Account", 10).await.unwrap();
        assert_eq!(
            pending.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        // A stale version written by the other store is a conflict here too.
        let stale = stamped_event("Account", "y", 3, "Deposited", json!({}));
        assert!(matches!(
            store
                .append_to("Account", "y", VersionCheck::Expected(2), vec![stale])
                .await,
            Err(EventStoreError::ConcurrencyConflict {
                expected: 2,
                actual: 3,
                ..
            })
        ));
    })
    .await;
    assert_eq!(diesel.load_stream("Account", "y").await.unwrap().len(), 3);

    // Once the cursor exists, every later event of the type is pending, whoever wrote it.
    let fourth = stamped_event("Account", "y", 4, "Deposited", json!({ "amount": 2 }));
    diesel
        .append_to("Account", "y", VersionCheck::Expected(3), vec![fourth])
        .await
        .unwrap();
    app.scope(async || {
        let pending = store.pending_publications("Account", 10).await.unwrap();
        assert_eq!(
            pending.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            [1, 2, 3, 4]
        );
    })
    .await;
}

/// Projects `Account` events into `table`: one row per account, versioned by its last sequence.
#[cfg(feature = "sqlite")]
struct AccountsView {
    name: &'static str,
    table: &'static str,
}

#[cfg(feature = "sqlite")]
#[async_trait::async_trait]
impl Projector for AccountsView {
    fn name(&self) -> &str {
        self.name
    }
    fn handles(&self) -> Vec<String> {
        vec!["AccountOpened".into(), "Deposited".into()]
    }
    async fn apply(&self, event: &ArcEvent, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        store
            .upsert(Upsert::new(
                self.table,
                &event.aggregate_id,
                json!({ "id": event.aggregate_id, "version": event.sequence }),
            ))
            .await
            .map_err(|error| ProjectionError::other(error.to_string()))
    }
}

/// `(id, version)` of every row of `table`, sorted.
#[cfg(feature = "sqlite")]
async fn view_rows(store: &SqliteReadModelStore, table: &str) -> Vec<(String, i64)> {
    let mut rows: Vec<(String, i64)> = store
        .list(table)
        .await
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["id"].as_str().unwrap().to_owned(),
                row["version"].as_i64().unwrap(),
            )
        })
        .collect();
    rows.sort();
    rows
}

/// Arc's checkpointed projections (ADR 0006) over events `LaravelEventStore` appends to a shared
/// file. An Arc process (`SqliteEventStore`, `SqliteReadModelStore`) rebuilds once, then catches up
/// only the events past its checkpoints. An engine reading through `LaravelEventStore`, whose
/// `stream_for_projection` is the trait's unfiltered default, reaches the same rows and
/// checkpoints: the engine re-checks every event against its checkpoint.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn laravel_appends_reach_checkpointed_arc_projections() {
    let db = TestDb::sqlite();
    diesel_migrate(&db.file());
    SqliteConnection::establish(&db.file())
        .unwrap()
        .batch_execute(
            "CREATE TABLE accounts_view (id TEXT PRIMARY KEY, data TEXT NOT NULL, version BIGINT NOT NULL);
             CREATE TABLE accounts_laravel_view (id TEXT PRIMARY KEY, data TEXT NOT NULL, version BIGINT NOT NULL);",
        )
        .unwrap();
    let app = db.migrated().await;
    let store = app.resolve::<LaravelEventStore>().await;
    let append = async |id: &str, check: VersionCheck, events: Vec<ArcEvent>| {
        app.scope(async || store.append_to("Account", id, check, events).await.unwrap())
            .await;
    };
    let opened = |id: &str| stamped_event("Account", id, 1, "AccountOpened", json!({}));
    let deposit =
        |id: &str, sequence| stamped_event("Account", id, sequence, "Deposited", json!({}));
    append("x", VersionCheck::New, vec![opened("x"), deposit("x", 2)]).await;
    append("y", VersionCheck::New, vec![opened("y")]).await;

    let read_models = Arc::new(SqliteReadModelStore::new(&db.file()).await.unwrap());
    let checkpoint = async |projection: &str, id: &str| {
        read_models
            .checkpoint(&CheckpointKey::new(projection, "Account", id))
            .await
            .unwrap()
            .map(|checkpoint| checkpoint.last_sequence)
    };

    // The Arc process.
    let mut arc = ProjectionEngine::new(Box::new(SqliteEventStore::new(&db.file()).await.unwrap()));
    arc.register_projector(
        Box::new(AccountsView {
            name: "accounts",
            table: "accounts_view",
        }),
        read_models.clone(),
        "accounts_view",
    );
    let report = arc.sync_all().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(report.rebuilt, ["accounts"]);
    assert_eq!(checkpoint("accounts", "x").await, Some(2));

    append("x", VersionCheck::Expected(2), vec![deposit("x", 3)]).await;
    let report = arc.catch_up_all().await.unwrap();
    assert_eq!(report.caught_up_events, 1);
    assert!(report.rebuilt.is_empty());
    assert_eq!(checkpoint("accounts", "x").await, Some(3));
    assert_eq!(
        view_rows(&read_models, "accounts_view").await,
        [("x".to_owned(), 3), ("y".to_owned(), 1)]
    );

    // An engine on the Laravel store, under its own projection name (a name is a checkpoint
    // identity: two engines sharing one would share checkpoints).
    let mut laravel = ProjectionEngine::new(Box::new(LaravelEventStore::clone(&store)));
    laravel.register_projector(
        Box::new(AccountsView {
            name: "accounts_laravel",
            table: "accounts_laravel_view",
        }),
        read_models.clone(),
        "accounts_laravel_view",
    );
    let report = app.scope(async || laravel.sync_all().await.unwrap()).await;
    assert_eq!(report.rebuilt, ["accounts_laravel"]);
    append("y", VersionCheck::Expected(1), vec![deposit("y", 2)]).await;
    let report = app
        .scope(async || laravel.catch_up_all().await.unwrap())
        .await;
    assert_eq!(report.caught_up_events, 1);
    assert_eq!(checkpoint("accounts_laravel", "y").await, Some(2));
    assert_eq!(
        view_rows(&read_models, "accounts_laravel_view").await,
        [("x".to_owned(), 3), ("y".to_owned(), 2)]
    );
}

/// Like Arc's own stores, `LaravelEventStore` refuses at append an event whose aggregate type
/// or id is blank: the projection checkpoint marker uses the empty identity.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn laravel_store_refuses_a_blank_stream_identity() {
    let db = TestDb::sqlite();
    let app = db.migrated().await;
    let store = app.resolve::<LaravelEventStore>().await;
    app.scope(async || {
        for (aggregate_type, aggregate_id) in [(" ", "x"), ("Account", "")] {
            let event = stamped_event(aggregate_type, aggregate_id, 1, "AccountOpened", json!({}));
            let error = store
                .append_to(aggregate_type, aggregate_id, VersionCheck::New, vec![event])
                .await
                .unwrap_err();
            assert!(
                matches!(error, EventStoreError::InvalidStreamIdentity { .. }),
                "{error:?}"
            );
        }
        assert_eq!(count("events", "").await, 0);
    })
    .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn tampering_makes_every_load_fail_closed() {
    let db = TestDb::new();
    let app = db.app_with_key();
    migrate(&app).await;
    let store = app.resolve::<LaravelEventStore>().await;

    app.scope(async || {
        store
            .append_to_with_publication(
                "Account",
                "t",
                VersionCheck::New,
                vec![
                    stamped_event("Account", "t", 1, "AccountOpened", json!({ "ok": true })),
                    stamped_event("Account", "t", 2, "Deposited", json!({ "amount": 1 })),
                ],
            )
            .await
            .unwrap();
        laravel::db::default_connection()
            .unwrap()
            .query("UPDATE events SET payload = '{\"ok\": false}' WHERE aggregate_id = 't' AND sequence = 1")
            .statement()
            .await
            .unwrap();

        let integrity = |result: Result<_, EventStoreError>| {
            matches!(result, Err(EventStoreError::Integrity { .. }))
        };
        assert!(integrity(store.load_stream("Account", "t").await.map(drop)));
        assert!(integrity(store.load("t").await.map(drop)));
        assert!(integrity(store.load_event("Account", "t", 1).await.map(drop)));
        assert!(integrity(store.stream_all(0).await.map(drop)));
        assert!(integrity(store.pending_publications("Account", 10).await.map(drop)));
        // Sequence 2 is signed over sequence 1's stored signature, which is intact.
        assert!(store.load_event("Account", "t", 2).await.is_ok());
        // Appending onto the stream still works: signing reads only the previous signature.
    })
    .await;

    // The diesel store rejects the same row.
    let diesel = SqliteEventStore::new_with_integrity_key(&db.file(), KEY, "test-key")
        .await
        .unwrap();
    assert!(matches!(
        diesel.load_stream("Account", "t").await,
        Err(EventStoreError::Integrity { .. })
    ));
}

backend_tests! {
    #[tokio::test]
    async fn boot_rejects_a_short_integrity_key() {
        let db = TestDb::new();
        let error = db
            .configure()
            .with_env("ARC_EVENT_INTEGRITY_KEY", "too-short")
            .create()
            .boot()
            .await
            .expect_err("a short key must stop the boot");
        assert!(
            format!("{error:?}").contains("at least 32 bytes"),
            "{error:?}"
        );
    }
}

backend_tests! {
    #[tokio::test]
    async fn boot_allows_a_fresh_database_and_rejects_a_partial_one() {
        let db = TestDb::new();
        db.app()
            .boot()
            .await
            .expect("a fresh database boots so `migrate` can run");

        let migrated = db.migrated().await;
        migrated
            .scope(async || {
                laravel::db::default_connection()
                    .unwrap()
                    .query("DROP TABLE event_publications")
                    .statement()
                    .await
                    .unwrap();
            })
            .await;
        let error = db
            .app()
            .boot()
            .await
            .expect_err("a partial schema must stop the boot");
        assert!(
            format!("{error:?}").contains("event_publications"),
            "{error:?}"
        );
    }
}
