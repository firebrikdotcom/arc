//! Regression tests for the independent review: a store on another connection than the open
//! transaction, recognisable SQLite BUSY errors, reads after a failed savepoint, and the
//! `EVENT_INTEGRITY_KEY` fallback.
#[macro_use]
mod common;

#[cfg(feature = "sqlite")]
use std::sync::Arc;
#[cfg(feature = "sqlite")]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arc_core::command_bus::CommandContext;
#[cfg(feature = "sqlite")]
use arc_core::command_bus::SnapshotPolicy;
use arc_core::event_store::{EventStore, EventStoreError, VersionCheck};
use arc_es_sqlite::SqliteEventStore;
use arc_laravel::LaravelCommandBus;
use arc_laravel::{
    ArcConfig, ArcLaravelEventBus, LaravelEventStore, OTHER_CONNECTION, command_bus,
};
#[cfg(feature = "sqlite")]
use arc_laravel::{is_busy, is_retryable};
use common::*;
#[cfg(feature = "sqlite")]
use diesel::connection::SimpleConnection;
#[cfg(feature = "sqlite")]
use diesel::{Connection, SqliteConnection};
use laravel::config::database::ConnectionConfig;
use laravel::db;
#[cfg(feature = "sqlite")]
use laravel::db::DatabaseManager;
#[cfg(feature = "sqlite")]
use laravel::testing::prelude::*;
use serde_json::json;

fn other_connection(error: &EventStoreError) -> bool {
    matches!(error, EventStoreError::Other { message } if message == OTHER_CONNECTION)
}

backend_tests! {
    #[tokio::test]
    async fn a_store_on_another_connection_refuses_to_write_inside_the_app_transaction() {
        let db = TestDb::new();
        let url = db.url();
        let app = db
            .configure()
            .with_config(move |config, _| {
                config
                    .database
                    .connections
                    .insert("arc".into(), ConnectionConfig::new(url));
            })
            .create();
        migrate(&app).await;
        // Built by hand: the provider refuses ARC_DB_CONNECTION=arc at boot (see separate.rs).
        let store = LaravelEventStore::on_connection("arc");
        assert_eq!(store.connection_name(), Some("arc"));
        assert!(!store.is_separate());
        let commands: LaravelCommandBus<Account> =
            command_bus(&store, &ArcLaravelEventBus::default()).unwrap();

        app.scope(async || {
            let started = Instant::now();
            let result: laravel::Result<()> = db::transaction(async |_| {
                create_widget("app row").await?;
                let event = stamped_event("Account", "elsewhere", 1, "AccountOpened", json!({}));
                let append = store
                    .append_to_with_publication("Account", "elsewhere", VersionCheck::New, vec![event])
                    .await;
                assert!(other_connection(&append.unwrap_err()));
                // The command bus reads first. On SQLite that read refuses too (it would wait
                // for the open transaction's lock on the file); PostgreSQL reads what is
                // committed, and the append still refuses.
                let load = store.load_stream("Account", "elsewhere").await;
                if is_postgres() {
                    assert!(load.unwrap().is_empty());
                } else {
                    assert!(other_connection(&load.unwrap_err()));
                }
                assert!(
                    commands
                        .dispatch(
                            AccountCommand::Open {
                                id: "elsewhere".into()
                            },
                            CommandContext::for_actor("t"),
                        )
                        .await
                        .is_err()
                );
                Err(laravel::Error::msg("roll back"))
            })
            .await;
            assert!(result.is_err());
            // Refused before touching the file's lock, not after the 5 s busy timeout.
            assert!(started.elapsed() < Duration::from_secs(2));
            assert_eq!(count("widgets", "").await, 0);
            assert_eq!(count("events", "").await, 0);
            assert_eq!(count("event_publications", "").await, 0);

            // Outside a transaction the store on its own connection works.
            commands
                .dispatch(
                    AccountCommand::Open { id: "solo".into() },
                    CommandContext::for_actor("t"),
                )
                .await
                .unwrap();
            assert_eq!(count("events", "").await, 1);
        })
        .await;
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_busy_is_recognisable_and_retryable() {
    let db = TestDb::sqlite();
    let app = configure(&format!("{}&busy_timeout=50", db.url())).create();
    migrate(&app).await;
    let store = (*app.resolve::<LaravelEventStore>().await).clone();
    let commands: LaravelCommandBus<Account> = command_bus(&store, &ArcLaravelEventBus::default())
        .unwrap()
        .with_snapshot_policy(SnapshotPolicy::Disabled);

    // Another process holds the write lock.
    let mut holder = SqliteConnection::establish(&db.file()).unwrap();
    holder.batch_execute("BEGIN IMMEDIATE").unwrap();

    app.scope(async || {
        let event = stamped_event("Account", "busy", 1, "AccountOpened", json!({}));
        let error = store
            .append_to("Account", "busy", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap_err();
        assert!(is_busy(&error), "{error:?}");

        // The application's transaction takes the write lock as it begins, and is refused.
        let attempts = count_write_locks(&app).await;
        let error = db::transaction(async |_| {
            commands
                .dispatch(
                    AccountCommand::Open { id: "busy".into() },
                    CommandContext::for_actor("t"),
                )
                .await?;
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(is_retryable(&error), "{error:?}");
        assert!(!is_retryable(&laravel::Error::msg("other")));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "never retried inside the app's transaction"
        );
        assert_eq!(handled("busy"), 0, "the transaction never began");

        holder.batch_execute("ROLLBACK").unwrap();
        store
            .append_to("Account", "busy", VersionCheck::New, vec![event])
            .await
            .unwrap();
    })
    .await;
}

backend_tests! {
    #[tokio::test]
    async fn reads_after_a_failed_savepoint_still_work() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let store = (*app.resolve::<LaravelEventStore>().await).clone();
        app.scope(async || {
            db::transaction(async |_| {
                create_widget("outer").await?;
                let inner: laravel::Result<()> = db::transaction(async |_| {
                    let event = stamped_event("Account", "sp", 1, "AccountOpened", json!({}));
                    store
                        .append_to("Account", "sp", VersionCheck::New, vec![event])
                        .await
                        .unwrap();
                    Err(laravel::Error::msg("roll back the savepoint"))
                })
                .await;
                assert!(inner.is_err());
                assert!(store.load_stream("Account", "sp").await.unwrap().is_empty());
                assert_eq!(store.get_stream_version("Account", "sp").await.unwrap(), 0);
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(count("widgets", "").await, 1);
        })
        .await;
    }
}

#[test]
fn arc_variables_take_precedence_over_arc_stacks() {
    let config = ArcConfig {
        connection: None,
        integrity_key: None,
        integrity_key_id: None,
        event_integrity_key: Some("stack-key".into()),
        event_integrity_key_id: Some("stack-id".into()),
        integrity_sign_actor: None,
        event_integrity_sign_actor: Some("true".into()),
        publication_grace_ms: None,
        publication_ack_flush_ms: None,
        separate_database: false,
        schema_lock_timeout_secs: None,
        event_delivery: None,
        group_commit_max_commands: None,
        group_commit_max_wait_ms: None,
        busy_retry_attempts: None,
        busy_retry_max_ms: None,
        busy_retry_budget_ms: None,
    };
    assert_eq!(config.key(), Some("stack-key"));
    assert_eq!(config.key_id(), "stack-id");
    assert!(config.sign_actor().unwrap());
    let config = ArcConfig {
        integrity_key: Some("arc-key".into()),
        integrity_key_id: Some("arc-id".into()),
        integrity_sign_actor: Some("false".into()),
        ..config
    };
    assert_eq!(config.key(), Some("arc-key"));
    assert_eq!(config.key_id(), "arc-id");
    assert!(!config.sign_actor().unwrap());
    let config = ArcConfig {
        integrity_key: None,
        integrity_key_id: None,
        event_integrity_key: None,
        event_integrity_key_id: None,
        integrity_sign_actor: None,
        event_integrity_sign_actor: None,
        ..config
    };
    assert_eq!(config.key(), None);
    assert_eq!(config.key_id(), "default");
    assert!(!config.sign_actor().unwrap(), "off by default");
}

backend_tests! {
    #[tokio::test]
    async fn boot_rejects_wrong_actor_signing_settings() {
        for (settings, expected) in [
            (
                vec![("EVENT_INTEGRITY_SIGN_ACTOR", "true")],
                "EVENT_INTEGRITY_SIGN_ACTOR needs ARC_EVENT_INTEGRITY_KEY",
            ),
            (
                vec![("ARC_EVENT_INTEGRITY_KEY", KEY), ("ARC_EVENT_INTEGRITY_SIGN_ACTOR", "yes")],
                "invalid ARC_EVENT_INTEGRITY_SIGN_ACTOR `yes`",
            ),
        ] {
            let db = TestDb::new();
            let mut app = db.configure();
            for (name, value) in settings {
                app = app.with_env(name, value);
            }
            let error = app.create().boot().await.expect_err(expected);
            assert!(format!("{error:?}").contains(expected), "{error:?}");
        }
    }
}

backend_tests! {
    #[tokio::test]
    async fn arc_stacks_integrity_variables_are_a_fallback() {
        let db = TestDb::new();
        let app = db
            .configure()
            .with_env("EVENT_INTEGRITY_KEY", KEY)
            .with_env("EVENT_INTEGRITY_KEY_ID", "stack-key")
            .create();
        migrate(&app).await;
        let store = app.resolve::<LaravelEventStore>().await;
        assert!(store.has_integrity());
        app.scope(async || {
            let event = stamped_event("Account", "k", 1, "AccountOpened", json!({}));
            store
                .append_to("Account", "k", VersionCheck::New, vec![event])
                .await
                .unwrap();
            let key_id: Option<String> = app_db()
                .query("SELECT integrity_key_id FROM events")
                .select_one()
                .await
                .unwrap()
                .unwrap()
                .try_get(0)
                .unwrap();
            assert_eq!(key_id.as_deref(), Some("stack-key"));
        })
        .await;
        // An Arc process configured with the same EVENT_INTEGRITY_KEY verifies the chain.
        if is_postgres() {
            let arc = arc_es_postgres::PostgresEventStore::new_with_integrity_key(
                &db.url(),
                KEY,
                "stack-key",
            )
            .await
            .unwrap();
            assert_eq!(arc.load_stream("Account", "k").await.unwrap().len(), 1);
        } else {
            let diesel = SqliteEventStore::new_with_integrity_key(&db.file(), KEY, "stack-key")
                .await
                .unwrap();
            assert_eq!(diesel.load_stream("Account", "k").await.unwrap().len(), 1);
        }

        // ARC_EVENT_INTEGRITY_KEY wins: a short arc-stack key doesn't matter when it is set.
        TestDb::new()
            .configure()
            .with_env("ARC_EVENT_INTEGRITY_KEY", KEY)
            .with_env("EVENT_INTEGRITY_KEY", "short")
            .create()
            .boot()
            .await
            .expect("the ARC_ key takes precedence");
    }
}

#[test]
fn busy_retry_settings_are_validated() {
    use arc_core::retry::RetryPolicy;

    let config = ArcConfig {
        connection: None,
        integrity_key: None,
        integrity_key_id: None,
        event_integrity_key: None,
        event_integrity_key_id: None,
        integrity_sign_actor: None,
        event_integrity_sign_actor: None,
        publication_grace_ms: None,
        publication_ack_flush_ms: None,
        separate_database: false,
        schema_lock_timeout_secs: None,
        event_delivery: None,
        group_commit_max_commands: None,
        group_commit_max_wait_ms: None,
        busy_retry_attempts: None,
        busy_retry_max_ms: None,
        busy_retry_budget_ms: None,
    };
    assert_eq!(config.retry_policy().unwrap(), RetryPolicy::default());
    assert_eq!(
        config.event_store().unwrap().retry_policy(),
        RetryPolicy::default()
    );
    let off = ArcConfig {
        busy_retry_attempts: Some(0),
        ..config.clone()
    };
    assert!(!off.retry_policy().unwrap().is_enabled());
    let custom = ArcConfig {
        busy_retry_attempts: Some(7),
        busy_retry_max_ms: Some(40),
        busy_retry_budget_ms: Some(2_000),
        ..config.clone()
    };
    let policy = custom.event_store().unwrap().retry_policy();
    assert_eq!(policy.max_retries, 7);
    assert_eq!(policy.max_delay, Duration::from_millis(40));
    assert_eq!(policy.budget, Duration::from_millis(2_000));
    for invalid in [
        ArcConfig {
            busy_retry_attempts: Some(21),
            ..config.clone()
        },
        ArcConfig {
            busy_retry_max_ms: Some(0),
            ..config.clone()
        },
        ArcConfig {
            busy_retry_max_ms: Some(10_001),
            ..config.clone()
        },
        ArcConfig {
            busy_retry_budget_ms: Some(0),
            ..config.clone()
        },
    ] {
        let error = invalid.event_store().unwrap_err();
        assert!(error.to_string().contains("ARC_BUSY_RETRY_"), "{error}");
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn invalid_busy_retry_setting_fails_boot() {
    let db = TestDb::sqlite();
    let app = db
        .configure()
        .with_env("ARC_BUSY_RETRY_ATTEMPTS", "99")
        .create();
    let error = app.boot().await.unwrap_err();
    assert!(
        format!("{error:?}").contains("ARC_BUSY_RETRY_ATTEMPTS"),
        "{error:?}"
    );
}

/// Counts the root transactions that begin, each of which takes SQLite's write lock first
/// (Laravel's `BEGIN IMMEDIATE`, refused when the database stays busy): one per attempt of
/// the application's transaction (or of a group-commit batch).
#[cfg(feature = "sqlite")]
async fn count_write_locks(app: &Application) -> Arc<AtomicUsize> {
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    app.resolve::<DatabaseManager>()
        .await
        .before_starting_transaction(move |_, depth| {
            if depth == 0 {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        });
    attempts
}

/// Holds SQLite's write lock from another connection for `hold`, then releases it.
#[cfg(feature = "sqlite")]
fn hold_write_lock(db: &TestDb, hold: Duration) -> std::thread::JoinHandle<()> {
    let mut holder = SqliteConnection::establish(&db.file()).unwrap();
    holder.batch_execute("BEGIN IMMEDIATE").unwrap();
    std::thread::spawn(move || {
        std::thread::sleep(hold);
        holder.batch_execute("ROLLBACK").unwrap();
    })
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_busy_outside_a_transaction_is_retried_by_the_command_bus() {
    let db = TestDb::sqlite();
    let app = configure(&format!("{}&busy_timeout=50", db.url())).create();
    migrate(&app).await;
    let store = (*app.resolve::<LaravelEventStore>().await).clone();
    assert!(store.group_commit().is_none());
    let commands: LaravelCommandBus<Account> =
        command_bus(&store, &ArcLaravelEventBus::default()).unwrap();

    let release = hold_write_lock(&db, Duration::from_millis(300));
    app.scope(async || {
        commands
            .dispatch(
                AccountCommand::Open {
                    id: "retried".into(),
                },
                CommandContext::for_actor("t"),
            )
            .await
            .unwrap();
        assert!(handled("retried") >= 2, "{}", handled("retried"));
        assert_eq!(count("events", "").await, 1);
    })
    .await;
    release.join().unwrap();
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_busy_in_a_group_commit_batch_is_retried_in_a_new_batch() {
    let db = TestDb::sqlite();
    let app = configure(&format!("{}&busy_timeout=50", db.url()))
        .with_env("ARC_GROUP_COMMIT_MAX_COMMANDS", "4")
        .with_env("ARC_GROUP_COMMIT_MAX_WAIT_MS", "5")
        .create();
    migrate(&app).await;
    let store = (*app.resolve::<LaravelEventStore>().await).clone();
    assert!(store.group_commit().is_some());
    let commands: LaravelCommandBus<Account> = command_bus(&store, &ArcLaravelEventBus::default())
        .unwrap()
        .with_snapshot_policy(SnapshotPolicy::Disabled);

    let attempts = count_write_locks(&app).await;
    let release = hold_write_lock(&db, Duration::from_millis(300));
    app.scope(async || {
        commands
            .dispatch(
                AccountCommand::Open {
                    id: "grouped-retry".into(),
                },
                CommandContext::for_actor("t"),
            )
            .await
            .unwrap();
        // Each batch is a transaction that takes the write lock as it begins; a refused one
        // runs no command, and the command bus retries it in a new batch.
        let tried = attempts.swap(0, Ordering::SeqCst);
        assert!(tried >= 2, "{tried}");
        assert_eq!(
            handled("grouped-retry"),
            1,
            "only the last attempt got the lock"
        );
        assert_eq!(count("events", "").await, 1);
    })
    .await;
    release.join().unwrap();

    // With retries off the caller sees the transient batch error.
    let commands = commands.with_retry_policy(arc_core::retry::RetryPolicy::disabled());
    let release = hold_write_lock(&db, Duration::from_millis(300));
    app.scope(async || {
        let error = commands
            .dispatch(
                AccountCommand::Open {
                    id: "grouped-once".into(),
                },
                CommandContext::for_actor("t"),
            )
            .await
            .unwrap_err();
        assert!(error.is_transient(), "{error:?}");
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    })
    .await;
    release.join().unwrap();
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn a_plain_command_bus_on_the_store_never_retries_inside_the_app_transaction() {
    use arc_core::command_bus::CommandBus;

    let db = TestDb::sqlite();
    let app = configure(&format!("{}&busy_timeout=50", db.url())).create();
    migrate(&app).await;
    let store = (*app.resolve::<LaravelEventStore>().await).clone();
    let bus = CommandBus::<Account>::new(
        Box::new(store.clone()),
        Box::new(ArcLaravelEventBus::default()),
    )
    .with_durable_publication()
    .unwrap()
    .with_snapshot_policy(SnapshotPolicy::Disabled);
    assert!(bus.retry_policy().is_enabled());

    let mut holder = SqliteConnection::establish(&db.file()).unwrap();
    holder.batch_execute("BEGIN IMMEDIATE").unwrap();
    app.scope(async || {
        let attempts = count_write_locks(&app).await;
        let started = Instant::now();
        let error = db::transaction(async |_| {
            bus.dispatch(
                AccountCommand::Open {
                    id: "plain-bus".into(),
                },
                CommandContext::for_actor("t"),
            )
            .await?;
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(is_retryable(&error), "{error:?}");
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "one attempt");
        // One busy timeout (50 ms), not five retries with backoff.
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "{:?}",
            started.elapsed()
        );
    })
    .await;
    holder.batch_execute("ROLLBACK").unwrap();
}
