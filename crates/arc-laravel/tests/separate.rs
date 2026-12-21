//! `ARC_SEPARATE_DATABASE`: Arc's tables in a database of their own, on `ARC_DB_CONNECTION`.
#[macro_use]
mod common;

use arc_core::command_bus::CommandContext;
use arc_core::event_store::{EventStore, VersionCheck};
use arc_core::publication::relay_pending_publications;
use arc_laravel::LaravelCommandBus;
use arc_laravel::{LaravelEventStore, command_bus};
use common::*;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::testing::prelude::*;
use serde_json::json;

/// An application on `app_db` with an `arc` connection on `arc_url`.
fn configure(app_db: &TestDb, arc_url: String) -> laravel::foundation::ApplicationBuilder {
    app_db.configure().with_config(move |config, _| {
        config
            .database
            .connections
            .insert("arc".into(), ConnectionConfig::new(arc_url));
    })
}

/// A migrated application whose Arc tables live in `arc_db`.
async fn separate_app(app_db: &TestDb, arc_db: &TestDb) -> Application {
    let app = configure(app_db, arc_db.url())
        .with_env("ARC_DB_CONNECTION", "arc")
        .with_env("ARC_SEPARATE_DATABASE", "true")
        .create();
    app.command("migrate").await.assert_successful();
    app.command("migrate --database=arc")
        .await
        .assert_successful();
    app
}

async fn arc_count(table: &str) -> i64 {
    db::connection("arc")
        .unwrap()
        .query(laravel::db::sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {table}"
        )))
        .scalar::<i64>()
        .await
        .unwrap()
        .unwrap_or(0)
}

fn open(id: &str) -> AccountCommand {
    AccountCommand::Open { id: id.into() }
}

fn ctx() -> CommandContext {
    CommandContext::for_actor("tester")
}

backend_tests! {
    #[tokio::test]
    async fn boot_rejects_inconsistent_database_choices() {
        let app_db = TestDb::new();
        let arc_db = TestDb::new();

        // The flag without a connection.
        let error = app_db
            .configure()
            .with_env("ARC_SEPARATE_DATABASE", "true")
            .create()
            .boot()
            .await
            .expect_err("the flag needs ARC_DB_CONNECTION");
        assert!(
            format!("{error:?}").contains("ARC_DB_CONNECTION"),
            "{error:?}"
        );

        // The flag on a connection that opens the application's own file.
        let error = configure(&app_db, app_db.url())
            .with_env("ARC_DB_CONNECTION", "arc")
            .with_env("ARC_SEPARATE_DATABASE", "true")
            .create()
            .boot()
            .await
            .expect_err("the same file isn't a separate database");
        assert!(
            format!("{error:?}").contains("application's own database"),
            "{error:?}"
        );

        // ... or on the default connection itself.
        let error = app_db
            .configure()
            .with_env("ARC_DB_CONNECTION", APP_CONNECTION)
            .with_env("ARC_SEPARATE_DATABASE", "true")
            .create()
            .boot()
            .await
            .expect_err("the default connection isn't a separate database");
        assert!(
            format!("{error:?}").contains("application's own database"),
            "{error:?}"
        );

        // Another connection without the flag.
        let error = configure(&app_db, arc_db.url())
            .with_env("ARC_DB_CONNECTION", "arc")
            .create()
            .boot()
            .await
            .expect_err("another connection needs the flag");
        assert!(
            format!("{error:?}").contains("ARC_SEPARATE_DATABASE=true"),
            "{error:?}"
        );

        // Naming the default connection without the flag is fine, and so is the real thing.
        app_db
            .configure()
            .with_env("ARC_DB_CONNECTION", APP_CONNECTION)
            .create()
            .boot()
            .await
            .expect("the default connection by name");
        let app = configure(&app_db, arc_db.url())
            .with_env("ARC_DB_CONNECTION", "arc")
            .with_env("ARC_SEPARATE_DATABASE", "true")
            .create();
        app.boot().await.expect("a separate file");
        let store = app.resolve::<LaravelEventStore>().await;
        assert!(store.is_separate());
        assert_eq!(store.connection_name(), Some("arc"));
    }
}

backend_tests! {
    #[tokio::test]
    async fn appends_commit_on_their_own_and_deliver_after_the_app_commit() {
        let app_db = TestDb::new();
        let arc_db = TestDb::new();
        let app = separate_app(&app_db, &arc_db).await;
        let store = (*app.resolve::<LaravelEventStore>().await).clone();
        let (bus, recorder) = recording_bus().await;
        let commands: LaravelCommandBus<Account> = command_bus(&store, &bus).unwrap();
        let other = configure(&app_db, arc_db.url()).create();

        app.scope(async || {
            db::transaction(async |_| {
                create_widget("w").await?;
                commands.dispatch(open("sep"), ctx()).await?;
                // Committed in Arc's database already: another process sees it.
                let seen = other
                    .scope(async || {
                        db::connection("arc")
                            .unwrap()
                            .query("SELECT COUNT(*) FROM events")
                            .scalar::<i64>()
                            .await
                            .unwrap()
                    })
                    .await;
                assert_eq!(seen, Some(1));
                // Delivery still waits for the application's commit.
                assert!(recorder.seen.lock().unwrap().is_empty());
                Ok(())
            })
            .await
            .unwrap();
            arc_laravel::wait_for_deliveries().await;
            assert_eq!(*recorder.seen.lock().unwrap(), ["arc AccountOpened 1"]);
            assert_eq!(count("widgets", "").await, 1);
            // Arc's tables in the application's file stay empty.
            assert_eq!(count("events", "").await, 0);
            assert_eq!(arc_count("events").await, 1);
            // One event: below the default snapshot interval (every 5 events).
            assert_eq!(arc_count("snapshots").await, 0);

            store.flush_publication_cursor().await.unwrap();
            assert!(
                store
                    .pending_publications("Account", 10)
                    .await
                    .unwrap()
                    .is_empty()
            );
        })
        .await;
        assert_eq!(
            app.resolve::<Records>().await.all(),
            ["laravel AccountOpened 1 (widgets 1)"]
        );
    }
}

backend_tests! {
    #[tokio::test]
    async fn an_app_rollback_leaves_the_events_committed_for_the_relay() {
        let app_db = TestDb::new();
        let arc_db = TestDb::new();
        let app = separate_app(&app_db, &arc_db).await;
        let store = (*app.resolve::<LaravelEventStore>().await).clone();
        let (bus, recorder) = recording_bus().await;
        let commands: LaravelCommandBus<Account> = command_bus(&store, &bus).unwrap();

        app.scope(async || {
            let result: laravel::Result<()> = db::transaction(async |_| {
                create_widget("doomed").await?;
                commands.dispatch(open("orphan"), ctx()).await?;
                // Reads in the application's transaction see Arc's committed rows.
                assert_eq!(
                    store.load_stream("Account", "orphan").await.unwrap().len(),
                    1
                );
                Err(laravel::Error::msg("roll back"))
            })
            .await;
            assert!(result.is_err());
            assert_eq!(count("widgets", "").await, 0);
            assert_eq!(arc_count("events").await, 1);
            assert!(recorder.seen.lock().unwrap().is_empty());

            let pending = store.pending_publications("Account", 10).await.unwrap();
            assert_eq!(pending.len(), 1);
            let relayed = relay_pending_publications(&store, &bus, "Account", 10)
                .await
                .unwrap();
            assert_eq!(relayed, 1);
            arc_laravel::wait_for_deliveries().await;
            assert_eq!(*recorder.seen.lock().unwrap(), ["arc AccountOpened 1"]);
            assert!(
                store
                    .pending_publications("Account", 10)
                    .await
                    .unwrap()
                    .is_empty()
            );

            // Plain appends inside an application transaction commit on their own too.
            let result: laravel::Result<()> = db::transaction(async |_| {
                let event = stamped_event("Account", "plain", 1, "AccountOpened", json!({}));
                store
                    .append_to("Account", "plain", VersionCheck::New, vec![event])
                    .await
                    .unwrap();
                Err(laravel::Error::msg("roll back"))
            })
            .await;
            assert!(result.is_err());
            assert_eq!(
                store.load_stream("Account", "plain").await.unwrap().len(),
                1
            );
        })
        .await;
    }
}
