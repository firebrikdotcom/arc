//! PostgreSQL-only behaviour: savepoint recovery after a unique violation, races decided by
//! the unique index, out-of-order `BIGSERIAL` commits and the cursor, the flush's table lock,
//! retryable errors, boot checks, group commit, and schema and row parity with
//! `arc_es_postgres::PostgresEventStore`.
//!
//! Needs `ARC_LARAVEL_PG_URL` (see `scripts/test-arc-laravel-postgres.sh`); skipped without it.
#![cfg(feature = "postgres")]
#[macro_use]
mod common;

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arc_core::command_bus::{CommandBusError, CommandContext};
use arc_core::event_store::{EventStore, EventStoreError, VersionCheck};
use arc_core::publication::relay_pending_publications;
use arc_core::snapshot::Snapshot;
use arc_es_postgres::PostgresEventStore;
use arc_laravel::{
    ArcLaravelEventBus, LaravelCommandBus, LaravelEventStore, command_bus, is_busy, is_retryable,
};
use common::sqlx::{self, Connection, Executor, PgConnection};
use common::*;
use laravel::db;
use laravel::testing::prelude::*;
use serde_json::json;

/// Select PostgreSQL for this test; `false` skips it (no server configured).
fn postgres() -> bool {
    use_backend(Backend::Postgres)
}

async fn store(app: &Application) -> LaravelEventStore {
    (*app.resolve::<LaravelEventStore>().await).clone()
}

fn ctx() -> CommandContext {
    CommandContext::for_actor("tester")
}

fn open(id: &str) -> AccountCommand {
    AccountCommand::Open { id: id.into() }
}

/// Append `id`'s first event, with publication.
async fn publish(store: &LaravelEventStore, id: &str) -> arc_core::event::Event {
    let event = stamped_event("Account", id, 1, "AccountOpened", json!({}));
    store
        .append_to_with_publication("Account", id, VersionCheck::New, vec![event.clone()])
        .await
        .unwrap();
    event
}

async fn pending_ids(store: &LaravelEventStore) -> Vec<String> {
    store
        .pending_publications("Account", 100)
        .await
        .unwrap()
        .into_iter()
        .map(|event| event.aggregate_id)
        .collect()
}

fn is_conflict(error: &EventStoreError, expected: i64, actual: i64) -> bool {
    matches!(error, EventStoreError::ConcurrencyConflict { expected: e, actual: a, .. }
        if *e == expected && *a == actual)
}

/// The gate of the PostgreSQL design: after a lost race rolls back the append's savepoint, the
/// application's transaction goes on and commits.
#[tokio::test]
async fn a_conflict_inside_an_app_transaction_leaves_the_transaction_usable() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db.migrated().await;
    let store = store(&app).await;
    app.scope(async || {
        db::transaction(async |_| {
            create_widget("before").await?;
            let first = stamped_event("Account", "g", 1, "AccountOpened", json!({}));
            store
                .append_to("Account", "g", VersionCheck::New, vec![first])
                .await
                .unwrap();
            // The same version again: the insert finds the row, inside the append's savepoint.
            let again = stamped_event("Account", "g", 1, "AccountOpened", json!({}));
            let error = store
                .append_to("Account", "g", VersionCheck::New, vec![again])
                .await
                .unwrap_err();
            assert!(is_conflict(&error, 0, 1), "{error:?}");
            // The transaction still runs statements, model writes and appends.
            create_widget("after").await?;
            let next = stamped_event("Account", "g", 2, "Deposited", json!({ "amount": 1 }));
            store
                .append_to("Account", "g", VersionCheck::Expected(1), vec![next])
                .await
                .unwrap();
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(count("widgets", "").await, 2);
        assert_eq!(count("events", "WHERE aggregate_id = 'g'").await, 2);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_appends_at_one_version_yield_one_winner_and_one_conflict() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db.migrated().await;
    let store = store(&app).await;
    for round in 0..20 {
        let stream = format!("race-{round}");
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let tasks: Vec<_> = (0..2)
            .map(|n| {
                let (app, store, stream, barrier) = (
                    app.clone(),
                    store.clone(),
                    stream.clone(),
                    Arc::clone(&barrier),
                );
                tokio::spawn(async move {
                    app.scope(async || {
                        let event = stamped_event(
                            "Account",
                            &stream,
                            1,
                            "AccountOpened",
                            json!({ "n": n }),
                        );
                        barrier.wait().await;
                        store
                            .append_to("Account", &stream, VersionCheck::Expected(0), vec![event])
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
                Err(error) => assert!(is_conflict(&error, 0, 1), "round {round}: {error:?}"),
            }
        }
        assert_eq!(wins, 1, "round {round}");
    }
}

#[tokio::test]
async fn a_duplicate_event_inside_an_app_transaction_leaves_the_transaction_usable() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db.migrated().await;
    let store = store(&app).await;
    app.scope(async || {
        let event = stamped_event("Account", "one", 1, "AccountOpened", json!({}));
        let taken = event.event_id;
        store
            .append_to("Account", "one", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        db::transaction(async |_| {
            // The insert's unique violation, then the lookup after a version conflict.
            let mut copy = event.clone();
            copy.aggregate_id = "two".into();
            for (stream, event) in [("two", copy), ("one", event.clone())] {
                let error = store
                    .append_to("Account", stream, VersionCheck::New, vec![event])
                    .await
                    .unwrap_err();
                assert!(
                    matches!(error, EventStoreError::DuplicateEvent { event_id } if event_id == taken),
                    "{error:?}"
                );
            }
            let event = stamped_event("Account", "three", 1, "AccountOpened", json!({}));
            store
                .append_to("Account", "three", VersionCheck::New, vec![event])
                .await
                .unwrap();
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(count("events", "").await, 2);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_auto_appends_leave_no_gaps() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db.migrated().await;
    let store = store(&app).await;
    let writers = 12;
    let tasks: Vec<_> = (0..writers)
        .map(|n| {
            let (app, store) = (app.clone(), store.clone());
            tokio::spawn(async move {
                app.scope(async || {
                    loop {
                        let head = store.get_stream_version("Account", "auto").await.unwrap();
                        let event = stamped_event(
                            "Account",
                            "auto",
                            head + 1,
                            "Deposited",
                            json!({ "writer": n }),
                        );
                        match store
                            .append_to("Account", "auto", VersionCheck::Auto, vec![event])
                            .await
                        {
                            Ok(()) => break,
                            Err(
                                EventStoreError::ConcurrencyConflict { .. }
                                | EventStoreError::InvalidSequence { .. },
                            ) => tokio::task::yield_now().await,
                            Err(other) => panic!("only races may surface, got {other:?}"),
                        }
                    }
                })
                .await
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
    app.scope(async || {
        let stream = store.load_stream("Account", "auto").await.unwrap();
        let sequences: Vec<i64> = stream.iter().map(|event| event.sequence).collect();
        assert_eq!(sequences, (1..=writers).collect::<Vec<i64>>());
    })
    .await;
}

/// `BIGSERIAL` ids commit out of order: a later id committed, acknowledged and flushed must
/// not move the cursor past a lower id still in flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cursor_never_passes_an_append_still_in_flight() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db
        .configure()
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .create();
    migrate(&app).await;
    let store = store(&app).await;
    let warm = app
        .scope(async || {
            let warm = publish(&store, "warm").await;
            store.acknowledge_publication(warm.event_id).await.unwrap();
            store.flush_publication_cursor().await.unwrap();
            row_id(warm.event_id).await
        })
        .await;
    app.scope(async || assert_eq!(cursor("Account").await, Some(warm)))
        .await;

    let (appended_tx, appended_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let held = {
        let (app, store) = (app.clone(), store.clone());
        tokio::spawn(async move {
            app.scope(async || {
                db::transaction(async |_| {
                    publish(&store, "held").await;
                    appended_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                    Ok(())
                })
                .await
            })
            .await
        })
    };
    appended_rx.await.unwrap();

    app.scope(async || {
        let later = publish(&store, "later").await;
        assert!(row_id(later.event_id).await > warm + 1);
        store.acknowledge_publication(later.event_id).await.unwrap();
        // Enough flushes to escalate from NOWAIT to the bounded wait.
        for _ in 0..5 {
            let started = Instant::now();
            store.flush_publication_cursor().await.unwrap();
            assert!(started.elapsed() < Duration::from_secs(1));
        }
        assert_eq!(cursor("Account").await, Some(warm));
        // The acknowledgement is persisted, so `later` isn't pending; `held` isn't visible.
        assert!(pending_ids(&store).await.is_empty());
    })
    .await;

    release_tx.send(()).unwrap();
    held.await.unwrap().unwrap();
    app.scope(async || {
        assert_eq!(pending_ids(&store).await, ["held"]);
        assert_eq!(cursor("Account").await, Some(warm));
    })
    .await;
}

/// A process seeding a type whose cursor is already lower keeps the lower one (`LEAST`).
#[tokio::test]
async fn a_later_seed_never_raises_the_cursor() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let first = db
        .configure()
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .create();
    migrate(&first).await;
    let first_store = store(&first).await;
    let a = first.scope(async || publish(&first_store, "a").await).await;

    // A new process: its first published append of the type seeds again, higher.
    let second = db
        .configure()
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .create();
    let second_store = store(&second).await;
    second
        .scope(async || {
            publish(&second_store, "b").await;
            assert_eq!(cursor("Account").await, Some(row_id(a.event_id).await - 1));
            assert_eq!(pending_ids(&second_store).await, ["a", "b"]);
        })
        .await;
}

/// The cursor's table lock is never waited on for long: appends and flushes go on while an
/// application transaction holding an append stays open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flushes_do_not_block_appends_behind_a_long_transaction() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db
        .configure()
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .create();
    migrate(&app).await;
    let store = store(&app).await;
    app.scope(async || {
        publish(&store, "seed").await;
    })
    .await;

    let (appended_tx, appended_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let long = {
        let (app, store) = (app.clone(), store.clone());
        tokio::spawn(async move {
            app.scope(async || {
                db::transaction(async |_| {
                    publish(&store, "long").await;
                    appended_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                    Ok(())
                })
                .await
            })
            .await
        })
    };
    appended_rx.await.unwrap();

    app.scope(async || {
        for n in 0..10 {
            let event = publish(&store, &format!("short-{n}")).await;
            store.acknowledge_publication(event.event_id).await.unwrap();
            let started = Instant::now();
            store.flush_publication_cursor().await.unwrap();
            let flushed = started.elapsed();
            let started = Instant::now();
            publish(&store, &format!("after-{n}")).await;
            let appended = started.elapsed();
            assert!(flushed < Duration::from_secs(2), "flush took {flushed:?}");
            assert!(
                appended < Duration::from_secs(2),
                "append took {appended:?}"
            );
        }
        assert_eq!(count("event_publication_acks", "").await, 10);
    })
    .await;
    release_tx.send(()).unwrap();
    long.await.unwrap().unwrap();
}

/// Inside the application's transaction a flush only persists acknowledgements: no table lock
/// (it would hold every append until the application commits) and no `lock_timeout` change.
#[tokio::test]
async fn a_flush_inside_an_app_transaction_takes_no_table_lock() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db
        .configure()
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .create();
    migrate(&app).await;
    let store = store(&app).await;
    app.scope(async || {
        let event = publish(&store, "x").await;
        store.acknowledge_publication(event.event_id).await.unwrap();
        db::transaction(async |_| {
            create_widget("w").await?;
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(count("event_publication_acks", "").await, 1);
            let locks = count(
                "pg_locks l JOIN pg_class c ON c.oid = l.relation",
                "WHERE c.relname = 'events' AND l.pid = pg_backend_pid() \
                 AND l.mode = 'ShareRowExclusiveLock'",
            )
            .await;
            assert_eq!(locks, 0);
            let timeout: Option<String> = app_db().query("SHOW lock_timeout").scalar().await?;
            assert_eq!(timeout.as_deref(), Some("0"));
            Ok(())
        })
        .await
        .unwrap();
        // Outside it, the next flush moves the cursor.
        assert_eq!(
            cursor("Account").await,
            Some(row_id(event.event_id).await - 1)
        );
        store.flush_publication_cursor().await.unwrap();
        assert_eq!(cursor("Account").await, Some(row_id(event.event_id).await));
    })
    .await;
}

#[tokio::test]
async fn serialization_failures_and_lock_timeouts_are_retryable() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = configure(&db.url_with("options=-c%20lock_timeout%3D100"))
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .create();
    migrate(&app).await;
    let store = store(&app).await;
    let commands: LaravelCommandBus<Account> =
        command_bus(&store, &ArcLaravelEventBus::default()).unwrap();

    // 55P03: another session holds a lock past the connection's lock_timeout.
    let mut holder = PgConnection::connect(&db.url()).await.unwrap();
    holder.execute("BEGIN").await.unwrap();
    holder
        .execute("LOCK TABLE events IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    app.scope(async || {
        let event = stamped_event("Account", "locked", 1, "AccountOpened", json!({}));
        let error = store
            .append_to("Account", "locked", VersionCheck::New, vec![event])
            .await
            .unwrap_err();
        assert!(is_busy(&error), "{error:?}");
        assert!(
            format!("{error}").contains(arc_laravel::RETRYABLE_PREFIX),
            "{error}"
        );
    })
    .await;
    holder.execute("ROLLBACK").await.unwrap();
    holder.close().await.unwrap();

    // 40001, raised the way a serializable transaction would.
    app.scope(async || {
        exec(
            "CREATE FUNCTION fail_serialization() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE = '40001'; END $$",
        )
        .await;
        exec(
            "CREATE TRIGGER fail_serialization BEFORE INSERT ON events FOR EACH ROW \
             WHEN (NEW.aggregate_id = 'serial') EXECUTE FUNCTION fail_serialization()",
        )
        .await;
        let error = db::transaction(async |_| {
            commands.dispatch(open("serial"), ctx()).await?;
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(is_retryable(&error), "{error:?}");
        assert_eq!(
            handled("serial"),
            1,
            "never retried inside the app's transaction"
        );
    })
    .await;
}

#[tokio::test]
async fn lock_timeouts_outside_a_transaction_are_retried_by_the_command_bus() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = configure(&db.url_with("options=-c%20lock_timeout%3D50"))
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .create();
    migrate(&app).await;
    let store = store(&app).await;
    let commands: LaravelCommandBus<Account> =
        command_bus(&store, &ArcLaravelEventBus::default()).unwrap();

    // Another session blocks inserts (reads still run) for longer than the lock timeout.
    let mut holder = PgConnection::connect(&db.url()).await.unwrap();
    holder.execute("BEGIN").await.unwrap();
    holder
        .execute("LOCK TABLE events IN SHARE MODE")
        .await
        .unwrap();
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        holder.execute("ROLLBACK").await.unwrap();
        holder.close().await.unwrap();
    });
    app.scope(async || {
        let events = commands.dispatch(open("lock-retry"), ctx()).await.unwrap();
        assert_eq!(events.len(), 1);
        assert!(handled("lock-retry") >= 2, "{}", handled("lock-retry"));
        assert_eq!(
            store
                .get_stream_version("Account", "lock-retry")
                .await
                .unwrap(),
            1
        );
    })
    .await;
    release.await.unwrap();
}

#[tokio::test]
async fn boot_refuses_a_mysql_connection() {
    if !postgres() {
        return;
    }
    let error = configure("mysql://arc:arc@127.0.0.1:1/arc")
        .create()
        .boot()
        .await
        .expect_err("MySQL isn't supported");
    let message = format!("{error:?}");
    assert!(
        message.contains("MySQL") || message.contains("unsupported or disabled driver"),
        "{message}"
    );
}

#[tokio::test]
async fn boot_warns_on_a_fresh_database_and_passes_once_migrated() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    db.app().boot().await.expect("a fresh database boots");
    let migrated = db.migrated().await;
    migrated.boot().await.expect("a migrated database boots");
    migrated
        .scope(async || {
            let store = store(&migrated).await;
            let missing = LaravelEventStore::missing_tables(&store.connection().unwrap())
                .await
                .unwrap();
            assert!(missing.is_empty(), "{missing:?}");
        })
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grouped_command_that_conflicts_rolls_back_alone() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db
        .configure()
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .with_env("ARC_GROUP_COMMIT_MAX_COMMANDS", "3")
        .with_env("ARC_GROUP_COMMIT_MAX_WAIT_MS", "300")
        .create();
    migrate(&app).await;
    let store = store(&app).await;
    let bus = app.resolve::<ArcLaravelEventBus>().await;
    let commands = Arc::new(command_bus::<Account>(&store, &bus).unwrap());

    // Another transaction holds `z`'s first event, uncommitted, while the batch runs.
    let (appended_tx, appended_rx) = tokio::sync::oneshot::channel();
    let holder = {
        let (app, store) = (app.clone(), store.clone());
        tokio::spawn(async move {
            app.scope(async || {
                db::transaction(async |_| {
                    let event = stamped_event("Account", "z", 1, "AccountOpened", json!({}));
                    store
                        .append_to("Account", "z", VersionCheck::New, vec![event])
                        .await
                        .unwrap();
                    appended_tx.send(()).unwrap();
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    Ok(())
                })
                .await
            })
            .await
        })
    };
    appended_rx.await.unwrap();

    let tasks: Vec<_> = ["p", "z", "q"]
        .into_iter()
        .map(|id| {
            let (app, commands) = (app.clone(), Arc::clone(&commands));
            tokio::spawn(async move {
                app.scope(async || commands.dispatch(open(id), ctx()).await)
                    .await
            })
        })
        .collect();
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }
    holder.await.unwrap().unwrap();
    assert!(results[0].is_ok(), "{:?}", results[0]);
    assert!(results[2].is_ok(), "{:?}", results[2]);
    assert!(
        matches!(
            &results[1],
            Err(CommandBusError::AppendFailed { source, .. }) if is_conflict(source, 0, 1)
        ),
        "{:?}",
        results[1]
    );
    app.scope(async || assert_eq!(count("events", "").await, 3))
        .await;
}

// ── Parity with arc_es_postgres ─────────────────────────────────────────────────────────────

/// Columns, indexes and constraints of Arc's tables in the database at `url`.
async fn pg_schema(url: &str) -> Vec<String> {
    let mut connection = PgConnection::connect(url).await.unwrap();
    let tables = "('events', 'snapshots', 'event_publications', \
                  'event_publication_cursors', 'event_publication_acks')";
    let mut lines: Vec<String> = sqlx::query_as::<_, (String,)>(sqlx::AssertSqlSafe(format!(
        "SELECT 'column ' || table_name || '.' || column_name || ' ' || data_type || \
             ' null=' || is_nullable || ' default=' || COALESCE(column_default, '-') \
             FROM information_schema.columns \
             WHERE table_schema = current_schema() AND table_name IN {tables}"
    )))
    .fetch_all(&mut connection)
    .await
    .unwrap()
    .into_iter()
    .map(|(line,)| line)
    .collect();
    lines.extend(
        sqlx::query_as::<_, (String,)>(sqlx::AssertSqlSafe(format!(
            "SELECT 'index ' || indexdef FROM pg_indexes \
             WHERE schemaname = current_schema() AND tablename IN {tables}"
        )))
        .fetch_all(&mut connection)
        .await
        .unwrap()
        .into_iter()
        .map(|(line,)| line),
    );
    lines.extend(
        sqlx::query_as::<_, (String,)>(sqlx::AssertSqlSafe(format!(
            "SELECT 'constraint ' || c.conrelid::regclass::text || ' ' || c.conname || ' ' || \
             pg_get_constraintdef(c.oid) FROM pg_constraint c \
             WHERE c.conrelid::regclass::text IN {tables}"
        )))
        .fetch_all(&mut connection)
        .await
        .unwrap()
        .into_iter()
        .map(|(line,)| line),
    );
    connection.close().await.unwrap();
    lines.sort();
    lines
}

#[tokio::test]
async fn postgres_schema_matches_arc() {
    if !postgres() {
        return;
    }
    let arc_db = TestDb::new();
    PostgresEventStore::new(&arc_db.url())
        .await
        .unwrap()
        .initialize_schema()
        .await
        .unwrap();
    let laravel_db = TestDb::new();
    laravel_db.migrated().await;

    let arc = pg_schema(&arc_db.url()).await;
    let laravel = pg_schema(&laravel_db.url()).await;
    assert!(arc.iter().any(|line| line.contains("idx_events_type_id")));
    assert_eq!(laravel, arc);

    // The migration also runs on a database Arc's store initialized, and changes nothing.
    arc_db.migrated().await;
    assert_eq!(pg_schema(&arc_db.url()).await, arc);
}

/// An `initialize_schema` stream index rebuild cut off between its `DROP INDEX CONCURRENTLY
/// idx_events_aggregate` and its rename leaves only `idx_events_aggregate_build`. The migration
/// must leave the stream index to the next `initialize_schema`, which finishes the swap: one
/// stream index, no build index left behind.
#[tokio::test]
async fn the_migration_leaves_an_interrupted_stream_index_swap_to_arc_schema_setup() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let arc = PostgresEventStore::new(&db.url()).await.unwrap();
    arc.initialize_schema().await.unwrap();
    let mut connection = PgConnection::connect(&db.url()).await.unwrap();
    for statement in [
        "CREATE INDEX idx_events_aggregate_build ON events(aggregate_type, aggregate_id, sequence)",
        "DROP INDEX idx_events_aggregate",
    ] {
        connection.execute(statement).await.unwrap();
    }

    db.migrated().await;
    arc.initialize_schema().await.unwrap();

    let indexes: Vec<(String, String)> = sqlx::query_as(
        "SELECT ic.relname::text, pg_get_indexdef(ic.oid) FROM pg_index i \
         JOIN pg_class ic ON ic.oid = i.indexrelid \
         WHERE i.indrelid = 'events'::regclass \
           AND ic.relname IN ('idx_events_aggregate', 'idx_events_aggregate_build') \
         ORDER BY 1",
    )
    .fetch_all(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
    assert_eq!(indexes.len(), 1, "{indexes:?}");
    assert_eq!(indexes[0].0, "idx_events_aggregate", "{indexes:?}");
    assert!(
        indexes[0]
            .1
            .ends_with("USING btree (aggregate_type, aggregate_id, sequence)"),
        "{indexes:?}"
    );
}

#[tokio::test]
async fn rows_and_cursors_are_shared_with_the_arc_postgres_store() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db.app_with_key();
    migrate(&app).await;
    let store = store(&app).await;
    let arc = PostgresEventStore::new_with_integrity_key(&db.url(), KEY, "test-key")
        .await
        .unwrap()
        .with_publication_grace(Duration::ZERO);

    // Laravel writes; Arc's store loads, verifies, and sees the event pending.
    let laravel_event = app
        .scope(async || {
            let event = stamped_event("Account", "l", 1, "AccountOpened", json!({ "n": 1.5 }));
            let second = stamped_event("Account", "l", 2, "Deposited", json!({ "amount": 7 }));
            store
                .append_to_with_publication(
                    "Account",
                    "l",
                    VersionCheck::New,
                    vec![event.clone(), second],
                )
                .await
                .unwrap();
            event
        })
        .await;
    let loaded = arc.load_stream("Account", "l").await.unwrap();
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0].event_id, laravel_event.event_id);
    // The payload's JSON text is kept as written (`json`, not `jsonb`).
    assert_eq!(loaded[0].payload, laravel_event.payload);
    assert_eq!(arc.stream_all(0).await.unwrap().len(), 2);
    let pending = arc.pending_publications("Account", 10).await.unwrap();
    assert_eq!(pending.len(), 2);

    // Arc writes on top; Laravel loads, verifies the chain across both, and sees it pending.
    let third = stamped_event("Account", "l", 3, "Deposited", json!({ "amount": 3 }));
    arc.append_to_with_publication(
        "Account",
        "l",
        VersionCheck::Expected(2),
        vec![third.clone()],
    )
    .await
    .unwrap();
    app.scope(async || {
        let stream = store.load_stream("Account", "l").await.unwrap();
        assert_eq!(stream.len(), 3);
        assert_eq!(stream[2].event_id, third.event_id);
        assert_eq!(stream[2].payload, third.payload);
        assert_eq!(store.stream_all(0).await.unwrap().len(), 3);
        assert_eq!(pending_ids(&store).await, ["l", "l", "l"]);

        // Laravel delivers everything; Arc sees nothing pending and the same cursor.
        for event in store.pending_publications("Account", 10).await.unwrap() {
            store.acknowledge_publication(event.event_id).await.unwrap();
        }
        store.flush_publication_cursor().await.unwrap();
        assert_eq!(cursor("Account").await, Some(3));
    })
    .await;
    assert!(
        arc.pending_publications("Account", 10)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Under a `REPEATABLE READ` default isolation, an escalated cursor move that waited for its
/// table lock still sees an append that committed during the wait: its transaction takes no
/// snapshot before the lock (`SET LOCAL lock_timeout`, not `SELECT set_config(..)`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_escalated_cursor_move_sees_appends_committed_while_it_waited() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let url = db.url();
    let name = url
        .split('?')
        .next()
        .and_then(|server| server.rsplit('/').next())
        .unwrap()
        .to_owned();
    pg_admin(format!(
        "ALTER DATABASE {name} SET default_transaction_isolation = 'repeatable read'"
    ));
    let app = db
        .configure()
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .create();
    migrate(&app).await;
    let store = store(&app).await;
    app.scope(async || {
        let isolation: Option<String> = app_db()
            .query("SHOW transaction_isolation")
            .scalar()
            .await
            .unwrap();
        assert_eq!(isolation.as_deref(), Some("repeatable read"));
        let warm = publish(&store, "warm").await;
        store.acknowledge_publication(warm.event_id).await.unwrap();
        store.flush_publication_cursor().await.unwrap();
    })
    .await;

    // A round counts only when the escalated move took its lock: the move waits at most the
    // flush's 50 ms `lock_timeout`, so on a starved machine A's commit can land after it gave
    // up (misses stay above zero) and the next round retries. Measured under heavy load, one
    // retry always sufficed; ten leaves wide margin.
    let mut acquired = 0;
    for round in 0..10 {
        let floor = app.scope(async || cursor("Account").await.unwrap()).await;
        // A appends and holds its transaction open.
        let (appended_tx, appended_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let held = {
            let (app, store) = (app.clone(), store.clone());
            tokio::spawn(async move {
                app.scope(async || {
                    db::transaction(async |_| {
                        let event = publish(&store, &format!("held-{round}")).await;
                        appended_tx.send(()).unwrap();
                        release_rx.await.unwrap();
                        Ok(event)
                    })
                    .await
                })
                .await
            })
        };
        appended_rx.await.unwrap();

        // B commits a later id and acknowledges it; NOWAIT moves miss until they escalate.
        let later = app
            .scope(async || {
                let later = publish(&store, &format!("later-{round}")).await;
                store.acknowledge_publication(later.event_id).await.unwrap();
                while store.publication_lock_misses() < 3 {
                    store.flush_publication_cursor().await.unwrap();
                }
                later
            })
            .await;

        // The escalated move waits for A's lock; A commits during that wait.
        let flush = {
            let (app, store) = (app.clone(), store.clone());
            tokio::spawn(async move {
                app.scope(async || store.flush_publication_cursor().await)
                    .await
            })
        };
        app.scope(async || {
            let deadline = Instant::now() + Duration::from_secs(5);
            while count(
                "pg_locks l JOIN pg_class c ON c.oid = l.relation",
                "WHERE c.relname = 'events' AND NOT l.granted",
            )
            .await
                == 0
                && Instant::now() < deadline
                && !flush.is_finished()
            {
                tokio::task::yield_now().await;
            }
        })
        .await;
        release_tx.send(()).unwrap();
        let held = held.await.unwrap().unwrap();
        flush.await.unwrap().unwrap();
        if store.publication_lock_misses() == 0 {
            acquired += 1;
        }

        app.scope(async || {
            // The move saw `held` (committed, unacknowledged): the cursor stays below it.
            let held_id = row_id(held.event_id).await;
            assert!(held_id < row_id(later.event_id).await);
            assert_eq!(cursor("Account").await, Some(floor));
            assert_eq!(pending_ids(&store).await, [format!("held-{round}")]);
            // Deliver it, so the next round starts from a clean cursor.
            store.acknowledge_publication(held.event_id).await.unwrap();
            while cursor("Account").await != Some(row_id(later.event_id).await) {
                store.flush_publication_cursor().await.unwrap();
            }
        })
        .await;
        if acquired > 0 {
            break;
        }
    }
    assert!(
        acquired > 0,
        "no round took the lock after waiting for the append's commit"
    );
}

#[tokio::test]
async fn the_transaction_helper_retries_serialization_failures_and_lock_timeouts() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = configure(&db.url_with("options=-c%20lock_timeout%3D50"))
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .create();
    migrate(&app).await;
    let store = store(&app).await;
    let commands: LaravelCommandBus<Account> =
        command_bus(&store, &ArcLaravelEventBus::default()).unwrap();

    app.scope(async || {
        // 40001 on the first insert of the stream, whatever the transaction: the sequence is
        // not rolled back, so the second run goes through.
        exec("CREATE SEQUENCE fail_once").await;
        exec(
            "CREATE FUNCTION fail_first() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN IF nextval('fail_once') = 1 THEN \
             RAISE EXCEPTION 'injected' USING ERRCODE = '40001'; END IF; RETURN NEW; END $$",
        )
        .await;
        exec(
            "CREATE TRIGGER fail_first BEFORE INSERT ON events FOR EACH ROW \
             WHEN (NEW.aggregate_id = 'serial-retry') EXECUTE FUNCTION fail_first()",
        )
        .await;
        let runs = std::sync::atomic::AtomicUsize::new(0);
        arc_laravel::transaction(async |_| {
            let run = runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            assert_eq!(count("widgets", "").await, 0, "run {run} starts clean");
            create_widget("serial").await?;
            commands.dispatch(open("serial-retry"), ctx()).await?;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(handled("serial-retry"), 2);
        assert_eq!(count("widgets", "").await, 1);
        assert_eq!(
            count("events", "WHERE aggregate_id = 'serial-retry'").await,
            1
        );
    })
    .await;

    // 55P03: another session blocks inserts past the lock timeout; the closure's second run
    // starts after the first one failed, and tells the holder to let go.
    let mut holder = PgConnection::connect(&db.url()).await.unwrap();
    holder.execute("BEGIN").await.unwrap();
    holder
        .execute("LOCK TABLE events IN SHARE MODE")
        .await
        .unwrap();
    let (release, released) = tokio::sync::mpsc::unbounded_channel::<()>();
    let release_task = tokio::spawn(async move {
        let mut released = released;
        let _ = tokio::time::timeout(Duration::from_secs(60), released.recv()).await;
        holder.execute("ROLLBACK").await.unwrap();
        holder.close().await.unwrap();
    });
    app.scope(async || {
        let runs = std::sync::atomic::AtomicUsize::new(0);
        arc_laravel::transaction(async |_| {
            if runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
                release.send(()).unwrap();
            }
            create_widget("locked").await?;
            commands.dispatch(open("lock-helper"), ctx()).await?;
            Ok(())
        })
        .await
        .unwrap();
        assert!(runs.load(std::sync::atomic::Ordering::SeqCst) >= 2);
        assert_eq!(count("widgets", "WHERE name = 'locked'").await, 1);
        assert_eq!(
            count("events", "WHERE aggregate_id = 'lock-helper'").await,
            1
        );
    })
    .await;
    release_task.await.unwrap();

    // A domain rejection is never retried, and a disabled policy runs once.
    app.scope(async || {
        let runs = std::sync::atomic::AtomicUsize::new(0);
        let error = arc_laravel::transaction(async |_| {
            runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            commands.dispatch(open("lock-helper"), ctx()).await?;
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(!is_retryable(&error), "{error:?}");
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 1);

        exec(
            "CREATE FUNCTION fail_always() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE = '40001'; END $$",
        )
        .await;
        exec(
            "CREATE TRIGGER fail_always BEFORE INSERT ON events FOR EACH ROW \
             WHEN (NEW.aggregate_id = 'never') EXECUTE FUNCTION fail_always()",
        )
        .await;
        let runs = std::sync::atomic::AtomicUsize::new(0);
        let error = arc_laravel::transaction_with_policy(
            arc_core::retry::RetryPolicy::disabled(),
            async |_| {
                runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                commands.dispatch(open("never"), ctx()).await?;
                Ok(())
            },
        )
        .await
        .unwrap_err();
        assert!(is_retryable(&error), "{error:?}");
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 1);
    })
    .await;
}

// ── Schema setup racing arc_es_postgres ─────────────────────────────────────────────────────

/// One round of the race: Laravel's `migrate` (Arc's migration among it) and
/// `PostgresEventStore::initialize_schema` on the database at `db`, the migration started
/// once `started` resolves (polled after the store's setup began). Returns what failed, if
/// anything.
async fn race_schema_setup(db: &TestDb, started: impl Future<Output = ()>) -> Option<String> {
    let app = db.app();
    let url = db.url();
    let arc = tokio::spawn(async move {
        let store = PostgresEventStore::new(&url)
            .await
            .map_err(|e| e.to_string())?;
        store.initialize_schema().await.map_err(|e| e.to_string())
    });
    started.await;
    let migrated = tokio::time::timeout(Duration::from_secs(60), app.command("migrate")).await;
    let arc = tokio::time::timeout(Duration::from_secs(60), arc).await;
    let mut failures = Vec::new();
    match migrated {
        Err(_) => failures.push("migrate hung for 60 s".to_owned()),
        Ok(result) if result.exit_code() != 0 => failures.push(format!(
            "migrate failed: {} {}",
            result.output(),
            result.error_output()
        )),
        Ok(_) => {}
    }
    match arc {
        Err(_) => failures.push("initialize_schema hung for 60 s".to_owned()),
        Ok(joined) => {
            if let Err(error) = joined.expect("initialize_schema task") {
                failures.push(format!("initialize_schema failed: {error}"));
            }
        }
    }
    (!failures.is_empty()).then(|| failures.join("; "))
}

/// Resolves once a `CREATE INDEX CONCURRENTLY` runs on the database at `url` (or after 30 s).
async fn concurrent_build_started(url: String) {
    let mut connection = PgConnection::connect(&url).await.unwrap();
    let waiting = Instant::now();
    while waiting.elapsed() < Duration::from_secs(30) {
        let building: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_progress_create_index \
             WHERE datname = current_database() AND command = 'CREATE INDEX CONCURRENTLY'",
        )
        .fetch_one(&mut connection)
        .await
        .unwrap();
        if building > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    connection.close().await.unwrap();
}

async fn publication_index_valid(url: &str) -> Option<bool> {
    let mut connection = PgConnection::connect(url).await.unwrap();
    let valid = sqlx::query_scalar::<_, bool>(
        "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('idx_events_type_id')",
    )
    .fetch_optional(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
    valid
}

/// A Laravel app and an Arc process starting at once on a new database take turns: neither
/// deadlocks, fails a catalog race, or waits on the other forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_migration_and_arc_schema_setup_take_turns_on_a_new_database() {
    if !postgres() {
        return;
    }
    let mut failures = Vec::new();
    for round in 0..8u64 {
        let db = TestDb::new();
        if let Some(failure) =
            race_schema_setup(&db, tokio::time::sleep(Duration::from_millis(round * 3))).await
        {
            failures.push(format!("round {round}: {failure}"));
        }
        if failures.is_empty() {
            assert_eq!(publication_index_valid(&db.url()).await, Some(true));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The migration on a database whose `idx_events_type_id` an interrupted concurrent build left
/// INVALID, while an Arc process rebuilds it (`DROP INDEX CONCURRENTLY`, then `CREATE INDEX
/// CONCURRENTLY`): the migration waits for the rebuild instead of deadlocking with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_migration_waits_while_arc_rebuilds_an_invalid_publication_index() {
    if !postgres() {
        return;
    }
    let mut failures = Vec::new();
    for round in 0..4u64 {
        let db = TestDb::new();
        PostgresEventStore::new(&db.url())
            .await
            .unwrap()
            .initialize_schema()
            .await
            .unwrap();
        let mut connection = PgConnection::connect(&db.url()).await.unwrap();
        // Enough rows that the rebuild takes a while.
        connection
            .execute(
                "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, \
                 event_type, payload, \"timestamp\") \
                 SELECT 'e' || n, 'Account', 'a' || n, 1, 'AccountOpened', '{}', 0 \
                 FROM generate_series(1, 200000) AS n",
            )
            .await
            .unwrap();
        // What an interrupted CREATE INDEX CONCURRENTLY leaves behind.
        connection
            .execute(
                "UPDATE pg_index SET indisvalid = false \
                 WHERE indexrelid = to_regclass('idx_events_type_id')",
            )
            .await
            .unwrap();
        connection.close().await.unwrap();
        if let Some(failure) = race_schema_setup(&db, concurrent_build_started(db.url())).await {
            failures.push(format!("round {round}: {failure}"));
        }
        if failures.is_empty() {
            assert_eq!(publication_index_valid(&db.url()).await, Some(true));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// A session holding [`arc_laravel::SCHEMA_LOCK`] on `url`'s database, until it closes.
async fn hold_schema_lock(url: &str) -> PgConnection {
    let mut session = PgConnection::connect(url).await.unwrap();
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(arc_laravel::SCHEMA_LOCK)
        .fetch_one(&mut session)
        .await
        .unwrap();
    assert!(locked);
    session
}

/// The migration and `arc_es_postgres` use one lock key: each waits while a session holds
/// [`arc_laravel::SCHEMA_LOCK`], and runs once it is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_migration_and_arc_schema_setup_wait_for_the_same_lock() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let holder = hold_schema_lock(&db.url()).await;
    let url = db.url();
    let mut arc = tokio::spawn(async move {
        PostgresEventStore::new(&url)
            .await
            .unwrap()
            .initialize_schema()
            .await
    });
    let app = db.app();
    let migrate = std::future::IntoFuture::into_future(app.command("migrate"));
    tokio::pin!(migrate);
    tokio::select! {
        _ = &mut arc => panic!("initialize_schema ran while the lock was held"),
        _ = &mut migrate => panic!("the migration ran while the lock was held"),
        () = tokio::time::sleep(Duration::from_millis(1500)) => {}
    }
    holder.close().await.unwrap();
    let (arc, migrated) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(arc, migrate)
    })
    .await
    .expect("both finish once the lock is released");
    arc.unwrap().unwrap();
    migrated.assert_successful();
    assert_eq!(publication_index_valid(&db.url()).await, Some(true));
}

/// A write endpoint listing several hosts (a failover list): the schema lock must find the
/// app writer's own server whichever host Laravel would pick at random, so `migrate` never
/// fails because the lock's session landed on another host (and the source is elsewhere).
#[tokio::test]
async fn the_migration_finds_its_writer_among_several_write_hosts() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let url = db.url();
    let (scheme, rest) = url.split_once("://").expect("a URL scheme");
    let (auth, rest) = rest.rsplit_once('@').map_or(("", rest), |(a, r)| (a, r));
    let authority = rest.split(['/', '?']).next().expect("a host");
    let server = if authority.contains(':') {
        authority.to_owned()
    } else {
        format!("{authority}:5432")
    };
    let tail = &rest[authority.len()..];
    let credentials = if auth.is_empty() {
        String::new()
    } else {
        format!("{auth}@")
    };
    // The source is a server nobody listens on; only the write endpoint reaches the database.
    let source = format!("{scheme}://{credentials}127.0.0.1:1{tail}");
    // The failover list's other host is a database of its own on the same server: reachable, so
    // Laravel can pick it, but not the writer the application settled on.
    let other_url = pg_database();
    for round in 0..20 {
        let hosts = [
            laravel::config::database::Host::Url(other_url.clone()),
            laravel::config::database::Host::Address(server.clone()),
        ];
        let app = configure(&source)
            .with_config(move |config, _| {
                let connection = config
                    .database
                    .connections
                    .get_mut(APP_CONNECTION)
                    .expect("the app connection");
                // One pooled connection: the application's writer is a single server.
                connection.max_connections = 1;
                connection.write = Some(laravel::config::database::Endpoint {
                    hosts: hosts.to_vec(),
                });
            })
            .create();
        let result = app.command("migrate").await;
        assert_eq!(
            result.exit_code(),
            0,
            "round {round}: {} {}",
            result.output(),
            result.error_output()
        );
    }
}

/// Boot fails on a partially migrated database, but only warns while another process holds
/// the schema lock (it is creating the tables right now).
#[tokio::test]
async fn boot_on_a_partial_database_fails_unless_a_schema_setup_is_running() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let mut connection = PgConnection::connect(&db.url()).await.unwrap();
    connection
        .execute("CREATE TABLE events (id BIGSERIAL PRIMARY KEY)")
        .await
        .unwrap();
    connection.close().await.unwrap();
    let error = db
        .app()
        .boot()
        .await
        .expect_err("a partial database fails boot");
    assert!(error.to_string().contains("partially migrated"), "{error}");
    let holder = hold_schema_lock(&db.url()).await;
    db.app()
        .boot()
        .await
        .expect("boot passes while another process sets up the schema");
    holder.close().await.unwrap();
}

/// `ARC_SCHEMA_LOCK_TIMEOUT_SECS` means the same to this crate's migration as to
/// `arc_es_postgres`'s `initialize_schema`: the same variable, the same limits, the same
/// rejected values.
#[test]
fn the_schema_lock_limit_parses_as_arc_es_postgres_parses_it() {
    assert_eq!(
        arc_laravel::SCHEMA_LOCK_TIMEOUT_ENV,
        arc_es_postgres::SCHEMA_LOCK_TIMEOUT_ENV
    );
    let values = [
        None,
        Some(""),
        Some("  "),
        Some("0"),
        Some(" 0 "),
        Some("1"),
        Some(" 45 "),
        Some("-1"),
        Some("1.5"),
        Some("ten"),
        Some("30s"),
        Some("99999999999999999999"),
    ];
    for value in values {
        let ours = arc_laravel::parse_schema_lock_timeout(value);
        let theirs =
            arc_es_postgres::SchemaLockPolicy::from_env_value(value).map(|policy| policy.timeout());
        match (ours, theirs) {
            (Ok(ours), Ok(theirs)) => assert_eq!(ours, theirs, "{value:?}"),
            (Err(ours), Err(theirs)) => {
                assert!(
                    ours.contains(arc_laravel::SCHEMA_LOCK_TIMEOUT_ENV),
                    "{ours}"
                );
                assert!(theirs.to_string().contains(&ours), "{ours} / {theirs}");
            }
            (ours, theirs) => panic!("{value:?}: {ours:?} / {theirs:?}"),
        }
    }
}

/// Under `ARC_SCHEMA_LOCK_TIMEOUT_SECS`, a migration that waits past the limit fails naming
/// the session holding the lock, and the next one, with the lock free, runs.
#[tokio::test]
async fn the_migration_gives_up_past_the_schema_lock_limit_naming_the_holder() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let mut holder = hold_schema_lock(&db.url()).await;
    holder
        .execute("SET application_name = 'arc-test-schema-lock-holder'")
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut holder)
        .await
        .unwrap();
    let app = db
        .configure()
        .with_env("ARC_SCHEMA_LOCK_TIMEOUT_SECS", "1")
        .create();
    let started = Instant::now();
    let result = app.command("migrate").await;
    assert!(started.elapsed() < Duration::from_secs(30));
    result.assert_failed();
    let output = format!("{}{}", result.output(), result.error_output());
    assert!(output.contains(&format!("pid {pid}")), "{output}");
    assert!(output.contains("arc-test-schema-lock-holder"), "{output}");
    assert!(
        output.contains("ARC_SCHEMA_LOCK_TIMEOUT_SECS=1"),
        "{output}"
    );
    holder.close().await.unwrap();
    app.command("migrate").await.assert_successful();
}

/// An `ARC_SCHEMA_LOCK_TIMEOUT_SECS` that is not a whole number of seconds fails boot, naming
/// the variable.
#[tokio::test]
async fn boot_rejects_an_invalid_schema_lock_limit() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let error = db
        .configure()
        .with_env("ARC_SCHEMA_LOCK_TIMEOUT_SECS", "soon")
        .create()
        .boot()
        .await
        .expect_err("an invalid limit fails boot");
    let message = error.to_string();
    assert!(
        message.contains("ARC_SCHEMA_LOCK_TIMEOUT_SECS"),
        "{message}"
    );
    assert!(message.contains("soon"), "{message}");
}

// ── The schema lock under `refresh_database` ────────────────────────────────────────────────

/// The database `app`'s default connection writes to.
async fn app_database(app: &Application) -> String {
    app.scope(async || {
        db::default_connection()
            .unwrap()
            .query("SELECT current_database()")
            .use_write_connection()
            .scalar::<String>()
            .await
            .unwrap()
            .expect("a database name")
    })
    .await
}

/// Which of `databases` has a session holding [`arc_laravel::SCHEMA_LOCK`], and that session's
/// pid, as `pg_locks` shows them; `None` when no session holds it in any of them. Tests running
/// at the same time migrate databases of their own on the same server and take the lock there,
/// so the lookup is limited to the databases the test is about.
async fn schema_lock_holder(
    observer: &mut PgConnection,
    databases: &[&str],
) -> Option<(String, i32)> {
    sqlx::query_as(
        "SELECT d.datname::text, l.pid FROM pg_locks l \
         JOIN pg_database d ON d.oid = l.database \
         WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1 \
           AND l.classid::bigint = $1 AND l.objid::bigint = $2 \
           AND d.datname = ANY($3) \
         LIMIT 1",
    )
    .bind((arc_laravel::SCHEMA_LOCK >> 32) & 0xFFFF_FFFF)
    .bind(arc_laravel::SCHEMA_LOCK & 0xFFFF_FFFF)
    .bind(databases)
    .fetch_optional(observer)
    .await
    .unwrap()
}

/// Under `refresh_database`, Laravel runs a test on a copy of the configured database (a slot,
/// such as `app_1`), and the configured database need not exist. Arc's migration takes the
/// schema lock in the slot, the database it migrates: that is where `arc_es_postgres` would
/// take it, and parallel tests on other slots don't wait for each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refreshed_test_database_is_migrated_under_its_own_schema_lock() {
    if !postgres() {
        return;
    }
    // A configured database that doesn't exist: the app runs on a slot of it.
    let configured = pg_database_name();
    let app = configure(&pg_database_url(&configured))
        .refresh_database()
        .create();
    app.boot()
        .await
        .expect("boots on a slot of a database that doesn't exist");
    let slot = app_database(&app).await;
    let suffix = slot
        .strip_prefix(&format!("{configured}_"))
        .unwrap_or_else(|| panic!("{slot} is a slot of {configured}"))
        .to_owned();
    let missing = app
        .scope(async || {
            LaravelEventStore::missing_tables(&store(&app).await.connection().unwrap())
                .await
                .unwrap()
        })
        .await;
    assert!(missing.is_empty(), "the slot has Arc's tables: {missing:?}");
    drop(app);

    // Another configured database, whose slot (the same suffix: a new name starts at the
    // first) exists and has an uncommitted `events` table: Arc's migration, holding the lock,
    // waits for it, so `pg_locks` shows where the lock is.
    let configured = pg_database_name();
    let second_slot = format!("{configured}_{suffix}");
    pg_admin(format!("CREATE DATABASE {second_slot}"));
    let mut blocker = PgConnection::connect(&pg_database_url(&second_slot))
        .await
        .unwrap();
    blocker.execute("BEGIN").await.unwrap();
    blocker
        .execute("CREATE TABLE events (id BIGINT)")
        .await
        .unwrap();
    let app = configure(&pg_database_url(&configured))
        .refresh_database()
        .create();
    let watch = async {
        let mut observer = PgConnection::connect(&pg_url().unwrap()).await.unwrap();
        let started = Instant::now();
        let held = loop {
            if let Some(held) =
                schema_lock_holder(&mut observer, &[&configured, &second_slot]).await
            {
                break Some(held);
            }
            if started.elapsed() > Duration::from_secs(30) {
                break None;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        blocker.execute("ROLLBACK").await.unwrap();
        blocker.close().await.unwrap();
        observer.close().await.unwrap();
        held
    };
    let (booted, held) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(app.boot(), watch)
    })
    .await
    .expect("boot finishes once the blocker rolls back");
    booted.expect("boots once the blocker rolls back");
    let (database, _pid) = held.expect("Arc's migration held the schema lock");
    assert_eq!(database, second_slot, "the lock is in the slot's database");
    assert_eq!(app_database(&app).await, second_slot);
    drop(app);
    for database in [slot, second_slot] {
        pg_admin(format!("DROP DATABASE IF EXISTS {database} WITH (FORCE)"));
    }
}

/// A write endpoint no server answers on: nothing listens on port 1.
const UNREACHABLE_WRITER: &str = "postgres://arc:arc@127.0.0.1:1/arc";

/// `builder` with [`UNREACHABLE_WRITER`] as the app connection's write endpoint
/// (`DB_WRITE_URL`), its source left as it is.
fn with_unreachable_writer(
    builder: laravel::foundation::ApplicationBuilder,
) -> laravel::foundation::ApplicationBuilder {
    builder.with_config(|config, _| {
        let connection = config
            .database
            .connections
            .get_mut(APP_CONNECTION)
            .expect("the app connection");
        connection.write = Some(laravel::config::database::Endpoint::new(UNREACHABLE_WRITER));
    })
}

/// Under `refresh_database`, a test's slot replaces the source and the write endpoint both, so
/// the app writes to the slot on the source's server even when the configured write endpoint is
/// unreachable. The schema lock's first session, on the write endpoint, fails to connect; the
/// second, on the source with the slot's database, has the app writer's identity (database,
/// schema, server address and port, compared as PostgreSQL reports them on both sessions), so
/// the lock is taken there and the migration runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refreshed_test_database_locks_on_the_source_when_the_write_endpoint_is_unreachable() {
    if !postgres() {
        return;
    }
    let configured = pg_database_name();
    let app = with_unreachable_writer(configure(&pg_database_url(&configured)).refresh_database())
        .create();
    tokio::time::timeout(Duration::from_secs(60), app.boot())
        .await
        .expect("boot finishes")
        .expect("boots on a slot, locking on the source's server");
    let slot = app_database(&app).await;
    assert!(slot.starts_with(&format!("{configured}_")), "{slot}");
    let missing = app
        .scope(async || {
            LaravelEventStore::missing_tables(&store(&app).await.connection().unwrap())
                .await
                .unwrap()
        })
        .await;
    assert!(missing.is_empty(), "the slot has Arc's tables: {missing:?}");
    drop(app);
    pg_admin(format!("DROP DATABASE IF EXISTS {slot} WITH (FORCE)"));
}

/// Outside tests the app itself writes to the write endpoint, so when that is unreachable the
/// schema lock can't learn which server the app writes to: `migrate` fails with the
/// connection's error. It never falls back to the source, which may be another server (such as
/// a hot standby with the same database name) where the lock would exclude nothing.
#[tokio::test]
async fn migrate_fails_clearly_when_the_write_endpoint_is_unreachable() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = with_unreachable_writer(db.configure()).create();
    let output = tokio::time::timeout(Duration::from_secs(90), app.command("migrate"))
        .await
        .expect("migrate finishes");
    output.assert_failed();
    let text = format!("{}{}", output.output(), output.error_output());
    assert!(
        text.contains("couldn't connect") && text.contains("127.0.0.1:1"),
        "the error says the writer couldn't be reached: {text}"
    );
    assert!(
        !text.contains("arc:arc@"),
        "no credentials in the error: {text}"
    );
}

// ── Lost races without server ERRORs ────────────────────────────────────────────────────────

/// Heap line pointers in `events` on the database at `url`: one per row ever inserted there,
/// committed or not. An insert that fails on the unique index leaves one behind for its
/// dead tuple; `ON CONFLICT DO NOTHING` finds the conflict first and leaves none.
///
/// `None`, with a note, when this role may not create `pageinspect` (not a superuser).
async fn heap_items(url: &str) -> Option<i64> {
    let mut connection = PgConnection::connect(url).await.unwrap();
    let counted = async {
        connection
            .execute("CREATE EXTENSION IF NOT EXISTS pageinspect")
            .await?;
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM generate_series(0, \
             (pg_relation_size('events') / current_setting('block_size')::int)::int - 1) AS b, \
             heap_page_items(get_raw_page('events', b))",
        )
        .fetch_one(&mut connection)
        .await
    }
    .await;
    connection.close().await.unwrap();
    match counted {
        Ok(items) => Some(items),
        Err(error)
            if error
                .as_database_error()
                .and_then(|db| db.code())
                .is_some_and(|code| code == "42501") =>
        {
            eprintln!("pageinspect needs a superuser: skipping the dead-tuple check ({error})");
            None
        }
        Err(error) => panic!("{error}"),
    }
}

/// A raw connection that has inserted `sequence` of stream `id` and not committed yet.
async fn uncommitted_event(url: &str, id: &str, sequence: i64) -> PgConnection {
    let mut connection = PgConnection::connect(url).await.unwrap();
    connection.execute("BEGIN").await.unwrap();
    sqlx::query(
        "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, \
         payload, \"timestamp\") VALUES ($1, 'Account', $2, $3, 'Deposited', '{}', 0)",
    )
    .bind(uuid::Uuid::new_v4().to_string())
    .bind(id)
    .bind(sequence)
    .execute(&mut connection)
    .await
    .unwrap();
    connection
}

/// A lost race, inside an application transaction, returns the conflict without the unique
/// violation (whose ERROR lines, hundreds a second under contention, stall the server on its
/// log): the losing insert leaves no dead tuple. Of a batch whose later event lost, nothing
/// persists, and the application's transaction goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_race_raises_no_unique_violation_and_persists_nothing_of_the_batch() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db.migrated().await;
    let store = store(&app).await;
    app.scope(async || {
        let opened = stamped_event("Account", "r", 1, "AccountOpened", json!({}));
        store
            .append_to("Account", "r", VersionCheck::New, vec![opened])
            .await
            .unwrap();
    })
    .await;
    let before = heap_items(&db.url()).await;
    if let Some(before) = before {
        assert_eq!(before, 1);
    }

    // Another writer holds sequence 3 while this append writes 2 and 3: the insert of 3
    // waits for it, then finds it committed.
    let mut other = uncommitted_event(&db.url(), "r", 3).await;
    let appending = tokio::spawn({
        let (app, store) = (app.clone(), store.clone());
        async move {
            app.scope(async || {
                db::transaction(async |_| {
                    create_widget("before").await?;
                    let batch = vec![
                        stamped_event("Account", "r", 2, "Deposited", json!({ "amount": 1 })),
                        stamped_event("Account", "r", 3, "Deposited", json!({ "amount": 2 })),
                    ];
                    let error = store
                        .append_to("Account", "r", VersionCheck::Expected(1), batch)
                        .await
                        .unwrap_err();
                    create_widget("after").await?;
                    Ok(error)
                })
                .await
            })
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !appending.is_finished(),
        "the insert of 3 waits for the other writer"
    );
    other.execute("COMMIT").await.unwrap();
    other.close().await.unwrap();
    let error = appending.await.unwrap().unwrap();
    assert!(
        matches!(
            error,
            EventStoreError::ConcurrencyConflict { expected: 1, .. }
        ),
        "{error:?}"
    );

    app.scope(async || {
        assert_eq!(count("widgets", "").await, 2);
        assert_eq!(count("events", "WHERE aggregate_id = 'r'").await, 2);
        assert_eq!(
            count("events", "WHERE aggregate_id = 'r' AND sequence = 2").await,
            0
        );
    })
    .await;
    // The other writer's row, and this append's rolled-back 2; no dead tuple for its 3.
    if let Some(before) = before {
        assert_eq!(heap_items(&db.url()).await, Some(before + 2));
    }
}

// ── Lost races under a REPEATABLE READ default ──────────────────────────────────────────────

/// A migrated database whose sessions default to REPEATABLE READ, and an application opened
/// on it afterwards.
async fn repeatable_read_app(db: &TestDb) -> Application {
    db.migrated().await;
    let name = db
        .url()
        .rsplit('/')
        .next()
        .unwrap()
        .split('?')
        .next()
        .unwrap()
        .to_owned();
    pg_admin(format!(
        "ALTER DATABASE {name} SET default_transaction_isolation = 'repeatable read'"
    ));
    let app = db.app();
    let isolation: Option<String> = app
        .scope(async || {
            db::default_connection()
                .unwrap()
                .query("SHOW default_transaction_isolation")
                .scalar::<String>()
                .await
                .unwrap()
        })
        .await;
    assert_eq!(isolation.as_deref(), Some("repeatable read"));
    app
}

/// Attempts the last `Around::ArcTransaction` race made.
static ATTEMPTS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Where [`lose_a_race_after_the_head_read`] appends.
#[derive(Clone, Copy)]
enum Around {
    /// The store's own transaction.
    Nothing,
    /// Laravel's `db::transaction`, at the database's default isolation.
    LaravelTransaction,
    /// `arc_laravel::transaction`.
    ArcTransaction,
}

/// Append `Deposited` 2 to stream `id` at version 1 while another session holds sequence 2
/// uncommitted, then commit that session.
async fn lose_a_race_after_the_head_read(
    db: &TestDb,
    app: &Application,
    id: &'static str,
    around: Around,
) -> EventStoreError {
    let store = store(app).await;
    app.scope(async || {
        let opened = stamped_event("Account", id, 1, "AccountOpened", json!({}));
        store
            .append_to("Account", id, VersionCheck::New, vec![opened])
            .await
            .unwrap();
    })
    .await;
    let mut other = uncommitted_event(&db.url(), id, 2).await;
    let appending = tokio::spawn({
        let (app, store) = (app.clone(), store.clone());
        async move {
            app.scope(async || {
                let append = async || {
                    let event = stamped_event("Account", id, 2, "Deposited", json!({}));
                    store
                        .append_to("Account", id, VersionCheck::Expected(1), vec![event])
                        .await
                };
                match around {
                    Around::Nothing => append().await,
                    Around::LaravelTransaction => {
                        db::transaction(async |_| Ok(append().await)).await.unwrap()
                    }
                    Around::ArcTransaction => {
                        // The store's error goes up as the callback's, so the helper sees it
                        // and retries what it can.
                        let attempts = std::sync::atomic::AtomicU32::new(0);
                        let outcome = arc_laravel::transaction(async |_| {
                            attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            Ok(append().await?)
                        })
                        .await;
                        ATTEMPTS.store(
                            attempts.load(std::sync::atomic::Ordering::Relaxed),
                            std::sync::atomic::Ordering::Relaxed,
                        );
                        outcome.map_err(|error| match error.downcast_ref::<EventStoreError>() {
                            Some(EventStoreError::ConcurrencyConflict {
                                aggregate_id,
                                expected,
                                actual,
                            }) => EventStoreError::ConcurrencyConflict {
                                aggregate_id: aggregate_id.clone(),
                                expected: *expected,
                                actual: *actual,
                            },
                            _ => panic!("not a conflict: {error}"),
                        })
                    }
                }
            })
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !appending.is_finished(),
        "the insert of 2 waits for the other writer"
    );
    other.execute("COMMIT").await.unwrap();
    other.close().await.unwrap();
    appending.await.unwrap().unwrap_err()
}

/// The store's own transaction is READ COMMITTED whatever the database's default: a writer
/// committing after the append read the head is a concurrency conflict, not a 40001
/// serialization failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_race_under_a_repeatable_read_default_is_a_concurrency_conflict() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = repeatable_read_app(&db).await;
    let error = lose_a_race_after_the_head_read(&db, &app, "rr", Around::Nothing).await;
    assert!(is_conflict(&error, 1, 2), "{error:?}");
    assert!(!error.is_transient(), "{error:?}");
}

/// `arc_laravel::transaction` keeps the database's REPEATABLE READ: the lost race fails its
/// first attempt with `40001`, which it retries; the retry's snapshot sees the other writer's
/// event, so the outcome is a conflict, not a transient error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_race_in_arc_laravel_transaction_under_a_repeatable_read_default_is_a_conflict() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = repeatable_read_app(&db).await;
    let error = lose_a_race_after_the_head_read(&db, &app, "rr-arc", Around::ArcTransaction).await;
    assert!(is_conflict(&error, 1, 2), "{error:?}");
    assert!(!error.is_transient(), "{error:?}");
    assert_eq!(
        ATTEMPTS.load(std::sync::atomic::Ordering::Relaxed),
        2,
        "the 40001 was retried once"
    );
}

/// Inside the caller's own REPEATABLE READ transaction the isolation can't change: the lost
/// race is PostgreSQL's serialization failure, reported as retryable (`RETRYABLE_PREFIX`,
/// `is_busy`), not as a database error or a conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_race_inside_a_repeatable_read_transaction_is_retryable() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = repeatable_read_app(&db).await;
    let error =
        lose_a_race_after_the_head_read(&db, &app, "rr-inside", Around::LaravelTransaction).await;
    assert!(error.is_transient(), "{error:?}");
    assert!(arc_laravel::is_busy(&error), "{error:?}");
    assert!(
        error.to_string().contains(arc_laravel::RETRYABLE_PREFIX),
        "{error}"
    );
}

/// An `events` table from before Arc scoped streams by aggregate type keeps the old
/// (aggregate_id, sequence) key; the migration replaces it, so appends (whose `ON CONFLICT`
/// names the new key) work, and two types may share an aggregate id.
#[tokio::test]
async fn the_migration_upgrades_the_pre_stream_scoping_unique_key() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    db.migrated().await;
    // Back to the old key, and the migration not yet recorded, as on a database migrated by
    // an older Arc.
    let mut connection = PgConnection::connect(&db.url()).await.unwrap();
    for statement in [
        "ALTER TABLE events DROP CONSTRAINT events_aggregate_type_aggregate_id_sequence_key",
        "ALTER TABLE events ADD CONSTRAINT events_aggregate_id_sequence_key \
         UNIQUE (aggregate_id, sequence)",
        "DELETE FROM migrations \
         WHERE migration = '2026_12_05_000001_create_arc_event_store_tables'",
    ] {
        connection.execute(statement).await.unwrap();
    }
    connection.close().await.unwrap();

    let app = db.migrated().await;
    let constraints = app
        .scope(async || {
            db::default_connection()
                .unwrap()
                .query(
                    "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint \
                     WHERE conrelid = 'events'::regclass AND contype = 'u'",
                )
                .scalar::<String>()
                .await
                .unwrap()
        })
        .await;
    assert_eq!(
        constraints.as_deref(),
        Some("events_aggregate_type_aggregate_id_sequence_key,events_event_id_key")
    );

    let store = store(&app).await;
    app.scope(async || {
        for aggregate_type in ["Account", "Ledger"] {
            let event = stamped_event(aggregate_type, "shared", 1, "Opened", json!({}));
            store
                .append_to(aggregate_type, "shared", VersionCheck::New, vec![event])
                .await
                .unwrap();
        }
        let again = stamped_event("Account", "shared", 1, "Opened", json!({}));
        let error = store
            .append_to("Account", "shared", VersionCheck::New, vec![again])
            .await
            .unwrap_err();
        assert!(is_conflict(&error, 0, 1), "{error:?}");
    })
    .await;
}

/// The unique-key upgrade looks only at the `events` its search path resolves: with a current
/// `events` in one schema and an old-key one in another, migrating each (the current one
/// first) leaves both with the stream key alone.
#[tokio::test]
async fn the_unique_key_upgrade_scopes_events_by_search_path() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let mut admin = PgConnection::connect(&db.url()).await.unwrap();
    for schema in ["legacy", "current"] {
        admin
            .execute(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .await
            .unwrap();
    }
    let app = |schema: &str| {
        common::configure(&db.url_with(&format!("options=-c%20search_path%3D{schema}"))).create()
    };
    for schema in ["legacy", "current"] {
        migrate(&app(schema)).await;
    }
    for statement in [
        "ALTER TABLE legacy.events \
         DROP CONSTRAINT events_aggregate_type_aggregate_id_sequence_key",
        "ALTER TABLE legacy.events ADD CONSTRAINT events_aggregate_id_sequence_key \
         UNIQUE (aggregate_id, sequence)",
        "DELETE FROM legacy.migrations \
         WHERE migration = '2026_12_05_000001_create_arc_event_store_tables'",
        "DELETE FROM current.migrations \
         WHERE migration = '2026_12_05_000001_create_arc_event_store_tables'",
    ] {
        admin.execute(statement).await.unwrap();
    }

    // The current schema first: it must not try to drop the legacy schema's key.
    for schema in ["current", "legacy"] {
        migrate(&app(schema)).await;
    }
    for schema in ["legacy", "current"] {
        let keys: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint \
             WHERE conrelid = '{schema}.events'::regclass AND contype = 'u'"
        )))
        .fetch_one(&mut admin)
        .await
        .unwrap();
        assert_eq!(
            keys, "events_aggregate_type_aggregate_id_sequence_key,events_event_id_key",
            "{schema}"
        );
    }
    admin.close().await.unwrap();
}

/// ADR 0009: a `COMMIT` that the server refused rolled back, so the append is a `DatabaseError`;
/// a `COMMIT` without an answer (the session ended while committing) may have taken effect, so it
/// is `CommitUnknown`, as in `arc_es_postgres`. A deferred constraint trigger fails or ends the
/// session at the commit itself.
#[tokio::test]
async fn a_refused_commit_is_a_database_error_and_a_lost_one_is_commit_unknown() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db.migrated().await;
    let store = store(&app).await;
    app.scope(async || {
        exec(
            "CREATE FUNCTION arc_test_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF NEW.aggregate_id = 'refused' THEN RAISE EXCEPTION 'refused at commit'; END IF; \
               IF NEW.aggregate_id = 'lost' THEN PERFORM pg_terminate_backend(pg_backend_pid()); \
               END IF; \
               RETURN NULL; \
             END $$",
        )
        .await;
        exec(
            "CREATE CONSTRAINT TRIGGER arc_test_at_commit AFTER INSERT ON events \
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION arc_test_at_commit()",
        )
        .await;
        let append = async |id: &str| {
            let event = stamped_event("Account", id, 1, "AccountOpened", json!({}));
            store
                .append_to("Account", id, VersionCheck::New, vec![event])
                .await
        };

        let refused = append("refused").await.unwrap_err();
        assert!(
            matches!(refused, EventStoreError::DatabaseError { .. }),
            "{refused:?}"
        );
        assert!(
            refused.to_string().contains("refused at commit"),
            "{refused}"
        );

        let lost = append("lost").await.unwrap_err();
        assert!(
            matches!(lost, EventStoreError::CommitUnknown { .. }),
            "{lost:?}"
        );

        // The pool replaces the ended session; neither append took effect.
        append("kept").await.unwrap();
        assert_eq!(count("events", "").await, 1);
    })
    .await;
}

// ── Lost connections ────────────────────────────────────────────────────────────────────────

/// The pid of the other session on `observer`'s database whose `pg_stat_activity` row matches
/// `filter`, once there is one.
async fn backend_running(observer: &mut PgConnection, filter: &str) -> i32 {
    let started = Instant::now();
    loop {
        let pid: Option<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND {filter}"
        )))
        .fetch_optional(&mut *observer)
        .await
        .unwrap();
        if let Some(pid) = pid {
            return pid;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "no session with {filter}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The connection breaks while an append's INSERT runs. Laravel runs a lost query again only
/// outside a transaction, so the append fails, once, as neither transient nor a conflict:
/// nothing of it persists, and the next command appends on a new connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_whose_connection_is_lost_fails_once_and_persists_nothing() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let app = db.migrated().await;
    let store = store(&app).await;
    let commands: LaravelCommandBus<Account> =
        command_bus(&store, &ArcLaravelEventBus::default()).unwrap();
    app.scope(async || publish(&store, "cut").await).await;
    let deposit = || AccountCommand::Deposit {
        id: "cut".into(),
        amount: 1,
    };

    let mut rival = uncommitted_event(&db.url(), "cut", 2).await;
    let cut = async {
        let mut observer = PgConnection::connect(&db.url()).await.unwrap();
        let pid = backend_running(
            &mut observer,
            "wait_event_type = 'Lock' AND query LIKE 'INSERT INTO events %'",
        )
        .await;
        // Returns once the backend is gone, so the rollback can't let its insert through.
        pg_admin(format!("SELECT pg_terminate_backend({pid}, 30000)"));
        rival.execute("ROLLBACK").await.unwrap();
        rival.close().await.unwrap();
        observer.close().await.unwrap();
    };
    app.scope(async || {
        let (result, ()) = tokio::join!(commands.dispatch(deposit(), ctx()), cut);
        let error = result.unwrap_err();
        assert!(!error.is_transient(), "{error:?}");
        assert!(
            matches!(
                &error,
                CommandBusError::AppendFailed { source, .. }
                    if !matches!(source, EventStoreError::ConcurrencyConflict { .. })
            ),
            "{error:?}"
        );
        assert_eq!(handled("cut"), 1);
        assert_eq!(count("events", "WHERE sequence = 2").await, 0);

        let events = commands.dispatch(deposit(), ctx()).await.unwrap();
        assert_eq!(events[0].sequence, 2);
        assert_eq!(count("events", "").await, 2);
    })
    .await;
}

/// The host and port of a PostgreSQL URL.
fn authority(url: &str) -> &str {
    let rest = url.split_once("://").expect("a URL scheme").1;
    let authority = rest.split(['/', '?']).next().expect("a host");
    authority.rsplit('@').next().expect("a host")
}

/// A TCP proxy to the test server that can lose a reply: after [`Self::lose`], the next reply
/// with that command tag is dropped with both its sockets, so the statement ran on the server
/// but the client only sees its connection end.
struct LossyProxy {
    address: SocketAddr,
    lose: Arc<Mutex<Option<&'static [u8]>>>,
}

impl LossyProxy {
    fn start() -> Self {
        let mut server = authority(&pg_url().unwrap()).to_owned();
        if !server.contains(':') {
            server.push_str(":5432");
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let lose = Arc::new(Mutex::new(None));
        let armed = Arc::clone(&lose);
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let client = client.unwrap();
                let server = TcpStream::connect(&server).unwrap();
                let requests = (client.try_clone().unwrap(), server.try_clone().unwrap());
                std::thread::spawn(move || {
                    let (mut client, mut server) = requests;
                    let _ = std::io::copy(&mut client, &mut server);
                    let _ = server.shutdown(Shutdown::Both);
                });
                let armed = Arc::clone(&armed);
                std::thread::spawn(move || forward_replies(server, client, &armed));
            }
        });
        Self { address, lose }
    }

    /// `url` through this proxy.
    fn url(&self, url: &str) -> String {
        url.replacen(authority(url), &self.address.to_string(), 1)
    }

    /// Lose the next reply whose command tag is `tag` (with its terminating NUL).
    fn lose(&self, tag: &'static [u8]) {
        *self.lose.lock().unwrap() = Some(tag);
    }

    /// Whether the reply [`Self::lose`] asked for was dropped.
    fn lost(&self) -> bool {
        self.lose.lock().unwrap().is_none()
    }
}

fn forward_replies(
    mut server: TcpStream,
    mut client: TcpStream,
    lose: &Mutex<Option<&'static [u8]>>,
) {
    let mut buffer = [0; 16 * 1024];
    while let Ok(read @ 1..) = server.read(&mut buffer) {
        let reply = &buffer[..read];
        let lost = lose
            .lock()
            .unwrap()
            .take_if(|tag| reply.windows(tag.len()).any(|part| part == *tag))
            .is_some();
        if lost || client.write_all(reply).is_err() {
            break;
        }
    }
    let _ = client.shutdown(Shutdown::Both);
    let _ = server.shutdown(Shutdown::Both);
}

/// COMMIT applied but its reply never arrived: the outcome is unknown to the application, so
/// the helper must not run the closure again. The event was not delivered or acknowledged, so
/// the relay delivers it. The closure's own `after_commit` work is not run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_whose_reply_is_lost_is_not_retried_and_the_relay_delivers_its_event() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let proxy = LossyProxy::start();
    // No background flush, whose COMMIT could be the one that loses its reply.
    let app = configure(&proxy.url(&db.url()))
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .create();
    migrate(&app).await;
    let store = store(&app).await;
    let (bus, recorder) = recording_bus().await;
    let commands: LaravelCommandBus<Account> = command_bus(&store, &bus).unwrap();

    app.scope(async || {
        let runs = AtomicUsize::new(0);
        let after_commit = Arc::new(AtomicUsize::new(0));
        let error = arc_laravel::transaction(async |_| {
            runs.fetch_add(1, Ordering::SeqCst);
            let after_commit = Arc::clone(&after_commit);
            laravel::db::after_commit(async move || {
                after_commit.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .await?;
            create_widget("committed").await?;
            commands.dispatch(open("lost-reply"), ctx()).await?;
            proxy.lose(b"COMMIT\0");
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(proxy.lost(), "{error:?}");
        assert!(!is_retryable(&error), "{error:?}");
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(after_commit.load(Ordering::SeqCst), 0);
        assert_eq!(count("widgets", "").await, 1);
        assert_eq!(count("events", "").await, 1);
        assert_eq!(pending_ids(&store).await, ["lost-reply"]);
        assert!(recorder.seen.lock().unwrap().is_empty());

        for relayed in [1, 0] {
            assert_eq!(
                relay_pending_publications(&store, &bus, "Account", 100)
                    .await
                    .unwrap(),
                relayed
            );
            arc_laravel::wait_for_deliveries().await;
            assert_eq!(*recorder.seen.lock().unwrap(), ["arc AccountOpened 1"]);
        }
    })
    .await;
}

/// A standalone `save_snapshot` is Arc's one row write outside a transaction, which Laravel
/// does run again when its reply is lost: the upsert leaves the same single row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_write_replayed_after_a_lost_reply_leaves_one_correct_row() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let proxy = LossyProxy::start();
    let app = configure(&proxy.url(&db.url())).create();
    migrate(&app).await;
    let store = store(&app).await;
    let snapshot = |version: i64| {
        Snapshot::new(
            "replayed",
            "Account",
            version,
            json!({ "balance": version }),
        )
    };

    app.scope(async || {
        store.save_snapshot(&snapshot(1)).await.unwrap();
        proxy.lose(b"INSERT 0 1\0");
        // Only a second run can succeed: the first one's connection is gone.
        store.save_snapshot(&snapshot(2)).await.unwrap();
        assert!(proxy.lost());
        assert_eq!(count("snapshots", "").await, 1);
        let saved = store
            .load_snapshot_for("Account", "replayed")
            .await
            .unwrap()
            .unwrap();
        assert_eq!((saved.version, saved.state), (2, json!({ "balance": 2 })));

        // Another writer's newer snapshot lands between the two runs: the second leaves it alone.
        exec(
            "CREATE FUNCTION overtake() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN UPDATE snapshots SET version = 4, state = '{\"balance\": 4}'; \
             RETURN NULL; END $$",
        )
        .await;
        exec(
            "CREATE TRIGGER overtake AFTER UPDATE ON snapshots FOR EACH ROW \
             WHEN (OLD.version = 2 AND NEW.version = 3) EXECUTE FUNCTION overtake()",
        )
        .await;
        proxy.lose(b"INSERT 0 1\0");
        store.save_snapshot(&snapshot(3)).await.unwrap();
        assert!(proxy.lost());
        let saved = store
            .load_snapshot_for("Account", "replayed")
            .await
            .unwrap()
            .unwrap();
        assert_eq!((saved.version, saved.state), (4, json!({ "balance": 4 })));
    })
    .await;
}

/// A session waiting for the schema lock that reconnects to another server (a failover name
/// that moved) must not take the lock there, where it excludes nothing. Another schema stands
/// in for the other server: both are part of the identity the lock's session is checked by.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schema_lock_session_that_reconnects_elsewhere_fails_the_migration() {
    if !postgres() {
        return;
    }
    let db = TestDb::new();
    let mut holder = hold_schema_lock(&db.url()).await;
    let app = db.app();
    let move_session = async {
        let pid = backend_running(&mut holder, "query LIKE '%pg_try_advisory_lock%'").await;
        holder.execute("CREATE SCHEMA elsewhere").await.unwrap();
        let database = db.url().rsplit('/').next().unwrap().to_owned();
        let database = database.split('?').next().unwrap();
        pg_admin(format!(
            "ALTER DATABASE {database} SET search_path = elsewhere"
        ));
        pg_admin(format!("SELECT pg_terminate_backend({pid}, 30000)"));
        holder.close().await.unwrap();
    };
    let (output, ()) = tokio::join!(
        std::future::IntoFuture::into_future(app.command("migrate")),
        move_session
    );
    output.assert_failed();
    let text = format!("{}{}", output.output(), output.error_output());
    assert!(text.contains("reconnected to"), "{text}");
    assert!(text.contains("elsewhere"), "{text}");
}
