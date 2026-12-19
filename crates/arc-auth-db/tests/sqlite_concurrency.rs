//! Concurrent use of one SQLite identity database. Every connection sets a
//! busy timeout, `authenticate_browser` runs the Argon2 check outside its
//! write transaction, and the first-administrator bootstrap runs under
//! `BEGIN IMMEDIATE`, so overlapping logins and setups wait instead of
//! failing with `database is locked`.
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
