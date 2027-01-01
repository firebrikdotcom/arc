//! `DbIdentityPlugin` setup creates `users`, `roles`, `user_roles`,
//! `browser_sessions` and `role_changes` on each backend, seeds the `admin` and `user` roles,
//! bootstraps the first administrator from the environment, and can run
//! again without changing anything.
//!
//! Setup reads process environment, so every test here is `#[serial]`.
mod common;

use arc_auth_core::IdentityStore;
use arc_auth_db::{DbIdentityPlugin, DbIdentityStore};
use arc_web::ArcPlugin;
use common::{context, sqlite_roles, sqlite_tables, EnvGuard, SqliteFile, TABLES};
use serial_test::serial;

/// The bootstrapped administrator can sign in and hold a browser session.
async fn assert_bootstrapped(url: &str) {
    let store = DbIdentityStore::new(url);
    assert!(store.has_users().await.unwrap());
    let users = store.list().await.unwrap();
    assert_eq!(users.len(), 1, "setup must not create a second admin");
    let admin = store
        .authenticate("ADMIN@example.test", "bootstrap")
        .await
        .unwrap();
    assert_eq!(admin.email, "admin@example.test");
    assert_eq!(admin.roles, vec!["admin".to_string()]);
    let (_, session) = store
        .authenticate_browser("admin@example.test", "bootstrap", 60)
        .await
        .unwrap();
    assert_eq!(
        store
            .browser_identity(&session)
            .await
            .unwrap()
            .map(|i| i.id),
        Some(admin.id)
    );
    store.revoke_browser_session(&session).await.unwrap();
}

#[tokio::test]
#[serial]
async fn sqlite_setup_creates_all_tables_and_is_idempotent() {
    let env = EnvGuard::new();
    env.admin();
    // Unset, explicit, differently cased and empty all mean SQLite.
    for driver in [None, Some("sqlite"), Some(" SQLite "), Some("")] {
        env.driver(driver);
        let db = SqliteFile::new("setup");
        let plugin = DbIdentityPlugin::new(db.path());
        plugin.setup(&context(db.path())).await.unwrap();
        assert_eq!(sqlite_tables(db.path()), TABLES, "driver {driver:?}");
        assert_eq!(sqlite_roles(db.path()), ["admin", "user"]);
        assert_bootstrapped(db.path()).await;

        plugin.setup(&context(db.path())).await.unwrap();
        assert_eq!(sqlite_tables(db.path()), TABLES);
        assert_eq!(sqlite_roles(db.path()), ["admin", "user"]);
        assert_bootstrapped(db.path()).await;
    }
}

#[tokio::test]
#[serial]
async fn sqlite_setup_through_a_file_uri() {
    let env = EnvGuard::new();
    env.admin();
    let db = SqliteFile::new("setup-uri");
    let url = format!("file:{}?mode=rwc", db.path());
    DbIdentityPlugin::new(&url)
        .setup(&context(&url))
        .await
        .unwrap();
    assert_eq!(sqlite_tables(db.path()), TABLES);
    assert_bootstrapped(&url).await;
}

#[tokio::test]
#[serial]
async fn sqlite_setup_keeps_existing_users() {
    let env = EnvGuard::new();
    let db = SqliteFile::new("setup-existing");
    env.admin();
    DbIdentityPlugin::new(db.path())
        .setup(&context(db.path()))
        .await
        .unwrap();
    // With users present, a later setup needs no bootstrap variables at all.
    drop(env);
    let env = EnvGuard::new();
    env.driver(Some("sqlite"));
    DbIdentityPlugin::new(db.path())
        .setup(&context(db.path()))
        .await
        .unwrap();
    assert_eq!(
        DbIdentityStore::new(db.path()).list().await.unwrap().len(),
        1
    );
}

#[test]
fn plugin_is_named_auth_db_for_either_backend() {
    assert_eq!(DbIdentityPlugin::new("app.sqlite").name(), "auth-db");
    assert_eq!(
        DbIdentityPlugin::new("postgres://arc@127.0.0.1:1/arc").name(),
        "auth-db"
    );
}

#[cfg(feature = "postgres")]
mod postgres {
    use super::*;
    use common::pg::Schema;

    #[tokio::test]
    #[serial]
    async fn postgres_setup_reports_an_unreachable_server() {
        let env = EnvGuard::new();
        env.admin().driver(Some("postgres"));
        let url = "postgres://arc@127.0.0.1:1/arc_auth_db_unreachable";
        let error = DbIdentityPlugin::new(url)
            .setup(&context(url))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Other, "{error}");
        assert!(!error.to_string().contains("cargo feature"), "{error}");
    }

    #[tokio::test]
    #[serial]
    async fn postgres_setup_creates_all_tables_and_is_idempotent() {
        let env = EnvGuard::new();
        env.admin();
        for (scheme, driver) in [
            ("postgres", None),
            ("postgresql", Some("postgres")),
            ("postgres", Some("postgresql")),
            ("postgresql", Some(" PG ")),
        ] {
            let Some(schema) = Schema::create("postgres_setup_creates_all_tables") else {
                return;
            };
            env.driver(driver);
            let url = schema.url_with_scheme(scheme);
            let plugin = DbIdentityPlugin::new(&url);
            plugin.setup(&context(&url)).await.unwrap();
            assert_eq!(schema.tables(), TABLES, "{scheme} with {driver:?}");
            assert_eq!(schema.roles(), ["admin", "user"]);
            assert_bootstrapped(&url).await;

            plugin.setup(&context(&url)).await.unwrap();
            assert_eq!(schema.tables(), TABLES);
            assert_eq!(schema.roles(), ["admin", "user"]);
            assert_bootstrapped(&url).await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn postgres_setup_survives_concurrent_runs() {
        let env = EnvGuard::new();
        env.admin();
        let Some(schema) = Schema::create("postgres_setup_survives_concurrent_runs") else {
            return;
        };
        let url = schema.url.clone();
        // Real threads, each with its own runtime, so the setups overlap.
        let runs: Vec<_> = (0..4)
            .map(|_| {
                let url = url.clone();
                std::thread::spawn(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap()
                        .block_on(DbIdentityPlugin::new(&url).setup(&context(&url)))
                })
            })
            .collect();
        let results: Vec<_> = runs.into_iter().map(|run| run.join().unwrap()).collect();
        let ok = results.iter().filter(|result| result.is_ok()).count();
        let errors: Vec<_> = results
            .iter()
            .filter_map(|result| result.as_ref().err().map(ToString::to_string))
            .collect();
        // Overlapping first boots all succeed: a run that loses the race to
        // create the first administrator sees the winner's user and stops.
        assert_eq!(ok, 4, "concurrent setups failed: {errors:?}");
        assert_eq!(schema.tables(), TABLES);
        assert_eq!(schema.roles(), ["admin", "user"]);
        assert_eq!(DbIdentityStore::new(&url).list().await.unwrap().len(), 1);
    }

    const CHILD_URL: &str = "ARC_AUTH_DB_IT_CHILD_URL";

    /// Entry point for the child processes spawned below; a no-op otherwise.
    /// Each child has its own environment, so each can name a different
    /// first administrator.
    #[tokio::test]
    async fn child_process_setup() {
        let Ok(url) = std::env::var(CHILD_URL) else {
            return;
        };
        DbIdentityPlugin::new(&url)
            .setup(&context(&url))
            .await
            .unwrap();
    }

    #[test]
    #[serial]
    fn postgres_concurrent_setups_with_different_admins_create_exactly_one() {
        let Some(schema) = Schema::create("postgres_concurrent_setups_with_different_admins")
        else {
            return;
        };
        let exe = std::env::current_exe().unwrap();
        let children: Vec<_> = (0..4)
            .map(|i| {
                std::process::Command::new(&exe)
                    .args(["postgres::child_process_setup", "--exact", "--nocapture"])
                    .env(CHILD_URL, &schema.url)
                    .env_remove("DATABASE_DRIVER")
                    .env("ARC_SETUP_ADMIN_NAME", format!("Admin {i}"))
                    .env("ARC_SETUP_ADMIN_EMAIL", format!("admin{i}@example.test"))
                    .env("ARC_SETUP_ADMIN_PASSWORD", "bootstrap")
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                    .unwrap()
            })
            .collect();
        let failures: Vec<_> = children
            .into_iter()
            .map(|child| child.wait_with_output().unwrap())
            .filter(|out| !out.status.success())
            .map(|out| String::from_utf8_lossy(&out.stdout).into_owned())
            .collect();
        assert!(failures.is_empty(), "child setups failed: {failures:#?}");
        assert_eq!(schema.tables(), TABLES);
        let users = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(DbIdentityStore::new(&schema.url).list())
            .unwrap();
        assert_eq!(users.len(), 1, "exactly one first administrator: {users:?}");
        assert_eq!(users[0].roles, vec!["admin".to_string()]);
    }
}
