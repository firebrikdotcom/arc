//! Shared helpers for the arc-auth-db integration tests.
//!
//! SQLite tests use throwaway files under `std::env::temp_dir()` (set `TMPDIR`
//! to move them). PostgreSQL tests run only when
//! `ARC_POSTGRES_TEST_DATABASE_URL` names a database the tests may create
//! throwaway schemas in, matching the convention of `arc-es-postgres`; they
//! return early (and say so on stderr) when it is absent.
#![allow(dead_code)]

use arc_web::PluginSetupContext;
use diesel::{prelude::*, sql_query, sql_types::Text};
use std::path::{Path, PathBuf};
use uuid::Uuid;

/// The tables `DbIdentityPlugin` setup owns.
pub const TABLES: [&str; 5] = [
    "browser_sessions",
    "role_changes",
    "roles",
    "user_roles",
    "users",
];

/// Environment variables the plugin reads during setup.
pub const SETUP_ENV: [&str; 4] = [
    "DATABASE_DRIVER",
    "ARC_SETUP_ADMIN_NAME",
    "ARC_SETUP_ADMIN_EMAIL",
    "ARC_SETUP_ADMIN_PASSWORD",
];

/// Snapshot of the setup variables, restored on drop so one test's
/// environment never leaks into the next (tests that use it are `#[serial]`).
pub struct EnvGuard(Vec<(&'static str, Option<std::ffi::OsString>)>);
impl EnvGuard {
    pub fn new() -> Self {
        let saved = SETUP_ENV
            .iter()
            .map(|key| (*key, std::env::var_os(key)))
            .collect();
        for key in SETUP_ENV {
            std::env::remove_var(key);
        }
        Self(saved)
    }
    pub fn admin(&self) -> &Self {
        std::env::set_var("ARC_SETUP_ADMIN_NAME", "Admin");
        std::env::set_var("ARC_SETUP_ADMIN_EMAIL", "Admin@Example.Test");
        std::env::set_var("ARC_SETUP_ADMIN_PASSWORD", "bootstrap");
        self
    }
    pub fn driver(&self, value: Option<&str>) -> &Self {
        match value {
            Some(value) => std::env::set_var("DATABASE_DRIVER", value),
            None => std::env::remove_var("DATABASE_DRIVER"),
        }
        self
    }
}
impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (key, value) in &self.0 {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
    }
}

/// A unique SQLite file path, removed (with its WAL/SHM siblings) on drop.
pub struct SqliteFile(pub PathBuf);
impl SqliteFile {
    pub fn new(label: &str) -> Self {
        let dir = std::env::temp_dir();
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.join(format!("arc-auth-db-{label}-{}.sqlite", Uuid::new_v4())))
    }
    pub fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }
}
impl Drop for SqliteFile {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let mut name = self.0.clone().into_os_string();
            name.push(suffix);
            let _ = std::fs::remove_file(name);
        }
    }
}

pub fn context(database_url: &str) -> PluginSetupContext<'_> {
    PluginSetupContext {
        database_url,
        project_root: Path::new("."),
    }
}

#[derive(QueryableByName)]
struct Name {
    #[diesel(sql_type = Text)]
    name: String,
}

/// Run SQL statements on the database a store URL names.
pub fn execute(url: &str, sql: &str) {
    use diesel::connection::SimpleConnection;
    #[cfg(feature = "postgres")]
    if url.starts_with("postgres") {
        diesel::PgConnection::establish(url)
            .unwrap()
            .batch_execute(sql)
            .unwrap();
        return;
    }
    SqliteConnection::establish(url)
        .unwrap()
        .batch_execute(sql)
        .unwrap();
}

/// Each named `async fn(&str)` as a test on SQLite and, with the `postgres` feature, on
/// PostgreSQL. Each run gets the URL of its own empty database.
#[macro_export]
macro_rules! on_both_databases {
    ($($name:ident),* $(,)?) => {
        mod sqlite {
            $(#[tokio::test]
            async fn $name() {
                let db = $crate::common::SqliteFile::new(stringify!($name));
                super::$name(db.path()).await;
            })*
        }
        #[cfg(feature = "postgres")]
        mod postgres {
            $(#[tokio::test]
            async fn $name() {
                if let Some(schema) = $crate::common::pg::Schema::create(stringify!($name)) {
                    super::$name(&schema.url).await;
                }
            })*
        }
    };
}

/// Sorted table names in a SQLite database file, read from `sqlite_master`.
pub fn sqlite_tables(path: &str) -> Vec<String> {
    let mut c = SqliteConnection::establish(path).unwrap();
    sql_query(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )
    .load::<Name>(&mut c)
    .unwrap()
    .into_iter()
    .map(|r| r.name)
    .collect()
}

/// Sorted role names seeded in a SQLite database.
pub fn sqlite_roles(path: &str) -> Vec<String> {
    let mut c = SqliteConnection::establish(path).unwrap();
    sql_query("SELECT name FROM roles ORDER BY name")
        .load::<Name>(&mut c)
        .unwrap()
        .into_iter()
        .map(|r| r.name)
        .collect()
}

#[cfg(feature = "postgres")]
pub mod pg {
    use super::*;
    use diesel::connection::SimpleConnection;

    pub const URL_VAR: &str = "ARC_POSTGRES_TEST_DATABASE_URL";

    /// A uniquely named schema, dropped on exit; `url` pins `search_path` to it.
    pub struct Schema {
        pub base: String,
        pub name: String,
        pub url: String,
    }
    impl Schema {
        /// `None` (with a note on stderr) when no test database is configured.
        pub fn create(test: &str) -> Option<Self> {
            let Ok(base) = std::env::var(URL_VAR) else {
                eprintln!("skipping {test}: {URL_VAR} is not set");
                return None;
            };
            let name = format!("arc_auth_db_it_{}", Uuid::new_v4().simple());
            diesel::PgConnection::establish(&base)
                .unwrap_or_else(|e| panic!("connect to {URL_VAR}: {e}"))
                .batch_execute(&format!("CREATE SCHEMA {name}"))
                .unwrap();
            let separator = if base.contains('?') { '&' } else { '?' };
            let url = format!("{base}{separator}options=-csearch_path%3D{name}");
            Some(Self { base, name, url })
        }
        /// The same database URL with its scheme replaced (for example
        /// `postgresql://` or upper case), keeping the pinned schema.
        pub fn url_with_scheme(&self, scheme: &str) -> String {
            let (_, rest) = self.url.split_once("://").unwrap();
            format!("{scheme}://{rest}")
        }
        fn connection(&self) -> diesel::PgConnection {
            diesel::PgConnection::establish(&self.base).unwrap()
        }
        /// Sorted base-table names in this schema, from `information_schema`.
        pub fn tables(&self) -> Vec<String> {
            sql_query(
                "SELECT table_name::text AS name FROM information_schema.tables \
                 WHERE table_schema = $1 AND table_type = 'BASE TABLE' ORDER BY table_name",
            )
            .bind::<Text, _>(&self.name)
            .load::<Name>(&mut self.connection())
            .unwrap()
            .into_iter()
            .map(|r| r.name)
            .collect()
        }
        /// Sorted role names seeded in this schema.
        pub fn roles(&self) -> Vec<String> {
            sql_query(format!(
                "SELECT name FROM {}.roles ORDER BY name",
                self.name
            ))
            .load::<Name>(&mut self.connection())
            .unwrap()
            .into_iter()
            .map(|r| r.name)
            .collect()
        }
    }
    impl Drop for Schema {
        fn drop(&mut self) {
            if let Ok(mut c) = diesel::PgConnection::establish(&self.base) {
                let _ = c.batch_execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.name));
            }
        }
    }
}
