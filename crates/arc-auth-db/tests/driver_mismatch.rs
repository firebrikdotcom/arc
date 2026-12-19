//! A `DATABASE_DRIVER` that disagrees with the URL given to
//! `DbIdentityPlugin` is rejected before any connection is opened, in both
//! directions, with the shared resolver's message (ADR 0005). An empty
//! `DATABASE_DRIVER` means unset, and an unknown driver name is unsupported.
//!
//! Setup reads process environment, so every test here is `#[serial]`.
mod common;

use arc_auth_db::DbIdentityPlugin;
use arc_web::ArcPlugin;
use common::{context, EnvGuard, SqliteFile};
use serial_test::serial;
use std::io;

async fn setup_error(url: &str) -> io::Error {
    DbIdentityPlugin::new(url)
        .setup(&context(url))
        .await
        .expect_err("setup must reject the mismatch")
}

fn mismatch(driver: &str, backend: &str) -> String {
    format!(
        "DATABASE_DRIVER={driver} does not match DATABASE_URL, which names a {backend} database; set both to the same backend"
    )
}

#[tokio::test]
#[serial]
async fn postgres_driver_with_sqlite_url_is_rejected_before_opening_the_file() {
    let env = EnvGuard::new();
    env.admin();
    for driver in ["postgres", "postgresql", "pg", "Postgres"] {
        env.driver(Some(driver));
        let db = SqliteFile::new("mismatch");
        let error = setup_error(db.path()).await;
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
        assert_eq!(error.to_string(), mismatch(driver, "sqlite"));
        assert!(!db.0.exists(), "no SQLite file may be created on mismatch");
    }
}

#[tokio::test]
#[serial]
async fn sqlite_driver_with_postgres_url_is_rejected() {
    // The check precedes the connection, so it holds with or without the
    // `postgres` feature and with no server listening.
    let env = EnvGuard::new();
    env.admin();
    for url in [
        "postgres://arc@127.0.0.1:1/arc",
        "postgresql://arc@127.0.0.1:1/arc",
    ] {
        for driver in ["sqlite", "SQLITE"] {
            env.driver(Some(driver));
            let error = setup_error(url).await;
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
            assert_eq!(error.to_string(), mismatch(driver, "postgres"));
        }
    }
}

#[tokio::test]
#[serial]
async fn empty_driver_means_unset_for_either_backend() {
    let env = EnvGuard::new();
    env.admin();
    for driver in ["", "  "] {
        env.driver(Some(driver));
        // SQLite URL: setup succeeds.
        let db = SqliteFile::new("empty-driver");
        DbIdentityPlugin::new(db.path())
            .setup(&context(db.path()))
            .await
            .unwrap();
        // Postgres URL with nothing listening: the driver check passes and
        // setup gets as far as connecting (no mismatch error).
        let url = "postgres://arc@127.0.0.1:1/arc";
        let error = setup_error(url).await.to_string();
        assert!(!error.contains("does not match"), "{error}");
    }
}

#[tokio::test]
#[serial]
async fn unknown_driver_is_unsupported() {
    let env = EnvGuard::new();
    env.admin();
    for (driver, url) in [
        ("mysql", "app.sqlite"),
        ("mariadb", "postgres://arc@127.0.0.1:1/arc"),
    ] {
        env.driver(Some(driver));
        let error = setup_error(url).await;
        assert_eq!(error.kind(), io::ErrorKind::Unsupported, "{error}");
        assert_eq!(
            error.to_string(),
            format!("unsupported DATABASE_DRIVER `{driver}`; expected sqlite or postgres")
        );
    }
    assert!(!std::path::Path::new("app.sqlite").exists());
}

#[cfg(feature = "postgres")]
mod live_postgres {
    use super::*;
    use common::pg::Schema;

    #[tokio::test]
    #[serial]
    async fn sqlite_driver_with_live_postgres_url_leaves_the_schema_empty() {
        let Some(schema) = Schema::create("sqlite_driver_with_live_postgres_url") else {
            return;
        };
        let env = EnvGuard::new();
        env.admin().driver(Some("sqlite"));
        let error = setup_error(&schema.url).await;
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
        assert!(schema.tables().is_empty());
    }

    #[tokio::test]
    #[serial]
    async fn empty_driver_with_live_postgres_url_is_accepted() {
        let Some(schema) = Schema::create("empty_driver_with_live_postgres_url") else {
            return;
        };
        let env = EnvGuard::new();
        env.admin().driver(Some(""));
        DbIdentityPlugin::new(&schema.url)
            .setup(&context(&schema.url))
            .await
            .unwrap();
        assert_eq!(schema.tables(), common::TABLES);
    }
}
