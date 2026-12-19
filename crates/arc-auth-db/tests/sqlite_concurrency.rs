//! Concurrent use of one SQLite identity database. These document a known
//! defect and are `#[ignore]`d until it is fixed; run them with
//! `cargo test -p arc-auth-db --test sqlite_concurrency -- --ignored`.
//!
//! Cause: `AnyConnection::establish` opens SQLite without a busy timeout, and
//! `authenticate_browser` holds a `BEGIN IMMEDIATE` write lock while it runs
//! the Argon2 password check, so any overlapping writer fails at once with
//! `database is locked` instead of waiting.
mod common;

use arc_auth_core::IdentityStore;
use arc_auth_db::{DbIdentityPlugin, DbIdentityStore};
use arc_web::ArcPlugin;
use common::{context, sqlite_tables, EnvGuard, SqliteFile, TABLES};
use serial_test::serial;

/// Run `n` copies of `f` on real threads, each with its own runtime, and
/// return the error messages.
fn overlapping<F, Fut, T, E>(n: usize, f: F) -> Vec<String>
where
    F: Fn() -> Fut + Send + Sync + Clone + 'static,
    Fut: std::future::Future<Output = Result<T, E>>,
    E: std::fmt::Display,
{
    let runs: Vec<_> = (0..n)
        .map(|_| {
            let f = f.clone();
            std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(f())
                    .err()
                    .map(|e| e.to_string())
            })
        })
        .collect();
    runs.into_iter()
        .filter_map(|run| run.join().unwrap())
        .collect()
}

#[tokio::test]
#[serial]
#[ignore = "known bug: SQLite connections have no busy_timeout (src/lib.rs AnyConnection::establish) and authenticate_browser holds BEGIN IMMEDIATE during the Argon2 check, so concurrent logins fail with `database is locked`"]
async fn sqlite_concurrent_browser_logins_all_succeed() {
    let env = EnvGuard::new();
    env.admin();
    let db = SqliteFile::new("login-concurrent");
    DbIdentityPlugin::new(db.path())
        .setup(&context(db.path()))
        .await
        .unwrap();
    let url = db.path().to_owned();
    let errors = overlapping(8, move || {
        let url = url.clone();
        async move {
            DbIdentityStore::new(url)
                .authenticate_browser("admin@example.test", "bootstrap", 60)
                .await
        }
    });
    assert!(errors.is_empty(), "concurrent logins failed: {errors:?}");
}

#[tokio::test]
#[serial]
#[ignore = "known bug: SQLite connections have no busy_timeout (src/lib.rs AnyConnection::establish), so overlapping setups fail with `database is locked`"]
async fn sqlite_setup_survives_concurrent_runs() {
    let env = EnvGuard::new();
    env.admin();
    let db = SqliteFile::new("setup-concurrent");
    let url = db.path().to_owned();
    let setup_url = url.clone();
    let errors = overlapping(4, move || {
        let url = setup_url.clone();
        async move { DbIdentityPlugin::new(&url).setup(&context(&url)).await }
    });
    assert!(errors.is_empty(), "concurrent setups failed: {errors:?}");
    assert_eq!(sqlite_tables(&url), TABLES);
    assert_eq!(DbIdentityStore::new(&url).list().await.unwrap().len(), 1);
}
