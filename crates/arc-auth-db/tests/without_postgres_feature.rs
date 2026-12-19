//! Without the `postgres` cargo feature a PostgreSQL URL is still recognised
//! as PostgreSQL (never silently opened as a SQLite file) and fails with a
//! message naming the missing feature.
#![cfg(not(feature = "postgres"))]
mod common;

use arc_auth_core::{AuthError, IdentityStore};
use arc_auth_db::{DbIdentityPlugin, DbIdentityStore};
use arc_web::ArcPlugin;
use common::{context, EnvGuard};
use serial_test::serial;
use std::io;

const URLS: [&str; 3] = [
    "postgres://arc@127.0.0.1:1/arc",
    "postgresql://arc@127.0.0.1:1/arc",
    "POSTGRES://arc@127.0.0.1:1/arc",
];

#[tokio::test]
async fn store_reports_the_missing_feature() {
    for url in URLS {
        match DbIdentityStore::new(url).has_users().await {
            Err(AuthError::Store(message)) => {
                assert!(message.contains("`postgres` cargo feature"), "{message}")
            }
            other => panic!("{url}: expected a feature error, got {other:?}"),
        }
        assert!(!std::path::Path::new("postgres:").exists());
        assert!(!std::path::Path::new("postgresql:").exists());
    }
}

#[tokio::test]
#[serial]
async fn plugin_setup_reports_unsupported() {
    let env = EnvGuard::new();
    env.admin();
    for url in URLS {
        for driver in [None, Some("postgres")] {
            env.driver(driver);
            let error = DbIdentityPlugin::new(url)
                .setup(&context(url))
                .await
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::Unsupported, "{url}: {error}");
            assert!(
                error.to_string().contains("`postgres` cargo feature"),
                "{error}"
            );
        }
    }
}
