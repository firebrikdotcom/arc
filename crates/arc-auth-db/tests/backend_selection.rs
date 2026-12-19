//! `DbIdentityStore::new(url)` and `DbIdentityPlugin::new(url)` choose the
//! backend from the URL scheme alone: `postgres://` and `postgresql://` (any
//! case) select PostgreSQL; paths, `file:` URIs and `:memory:` select
//! SQLite; any other `scheme://` (including `sqlite://`) is rejected.
//!
//! The backend enum is private, so each test proves the choice from the
//! outside: by the database that answers, by its error text, or by the file
//! SQLite creates.
mod common;

use arc_auth_core::{AuthError, IdentityStore};
use arc_auth_db::DbIdentityStore;
use common::SqliteFile;

fn store_error(result: Result<bool, AuthError>) -> String {
    match result {
        Err(AuthError::Store(message)) => message,
        other => panic!("expected AuthError::Store, got {other:?}"),
    }
}

#[tokio::test]
async fn plain_file_path_selects_sqlite_and_creates_the_file() {
    let db = SqliteFile::new("select-path");
    assert!(!db.0.exists());
    let error = store_error(DbIdentityStore::new(db.path()).has_users().await);
    // SQLite opened (and created) the file; the schema is simply not installed yet.
    assert!(error.contains("no such table: users"), "{error}");
    assert!(db.0.is_file());
}

#[tokio::test]
async fn sqlite_scheme_url_is_rejected() {
    // ADR 0005: SQLite is named by a path, a `file:` URI or `:memory:`;
    // `sqlite://` is not a supported DATABASE_URL scheme.
    let db = SqliteFile::new("select-scheme");
    let url = format!("sqlite://{}", db.path());
    let error = store_error(DbIdentityStore::new(url).has_users().await);
    assert_eq!(
        error,
        "unsupported DATABASE_URL scheme `sqlite`; expected a SQLite path or a postgres:// URL"
    );
    assert!(!db.0.exists());
}

#[tokio::test]
async fn file_uri_selects_sqlite() {
    let db = SqliteFile::new("select-uri");
    let url = format!("file:{}?mode=rwc", db.path());
    let error = store_error(DbIdentityStore::new(url).has_users().await);
    assert!(error.contains("no such table: users"), "{error}");
    assert!(db.0.is_file());
}

#[tokio::test]
async fn memory_url_selects_sqlite_but_holds_no_schema_between_calls() {
    // `:memory:` is routed to SQLite, but the store opens a fresh connection
    // per call, so an in-memory database never keeps an installed schema.
    // Applications must use a file path.
    let store = DbIdentityStore::new(":memory:");
    let error = store_error(store.has_users().await);
    assert!(error.contains("no such table: users"), "{error}");
}

#[tokio::test]
async fn unknown_scheme_is_rejected_not_opened_as_a_file() {
    // Any `scheme://` other than postgres, postgresql, sqlite or file is an
    // error from the shared resolver (ADR 0005), never a SQLite file path.
    for scheme in ["mysql", "MariaDB", "redis", "sqlite"] {
        let url = format!("{scheme}://user@127.0.0.1/arc");
        let error = store_error(DbIdentityStore::new(&url).has_users().await);
        assert_eq!(
            error,
            format!(
                "unsupported DATABASE_URL scheme `{scheme}`; expected a SQLite path or a postgres:// URL"
            )
        );
        assert!(!std::path::Path::new(&format!("{scheme}:")).exists());
    }
}

#[cfg(feature = "postgres")]
mod with_postgres_feature {
    use super::*;
    use common::pg::Schema;

    /// Port 1 on loopback is never a Postgres server: the store must try a
    /// network connection (PostgreSQL) instead of creating a SQLite file.
    #[tokio::test]
    async fn postgres_schemes_attempt_a_network_connection() {
        for scheme in ["postgres", "postgresql", "POSTGRES", "PostgreSQL"] {
            let url = format!("{scheme}://arc@127.0.0.1:1/arc_auth_db_unreachable");
            let error = store_error(DbIdentityStore::new(&url).has_users().await);
            assert!(
                error.contains("127.0.0.1") || error.to_lowercase().contains("connect"),
                "{scheme}: {error}"
            );
            assert!(!error.contains("no such table"), "{scheme}: {error}");
            assert!(!std::path::Path::new(&format!("{scheme}:")).exists());
        }
    }

    #[tokio::test]
    async fn postgres_schemes_reach_the_live_server() {
        let Some(schema) = Schema::create("postgres_schemes_reach_the_live_server") else {
            return;
        };
        for scheme in ["postgres", "postgresql"] {
            let url = schema.url_with_scheme(scheme);
            let error = store_error(DbIdentityStore::new(url).has_users().await);
            // PostgreSQL's wording, from inside the pinned empty schema.
            assert!(
                error.contains("relation \"users\" does not exist"),
                "{scheme}: {error}"
            );
        }
    }

    /// Scheme matching is case-insensitive end to end: the store lower-cases
    /// a PostgreSQL scheme before handing the URL to libpq.
    #[tokio::test]
    async fn upper_case_scheme_connects_to_postgres() {
        let Some(schema) = Schema::create("upper_case_scheme_connects_to_postgres") else {
            return;
        };
        for scheme in ["POSTGRES", "PostgreSQL"] {
            let url = schema.url_with_scheme(scheme);
            let error = store_error(DbIdentityStore::new(&url).has_users().await);
            assert!(
                error.contains("relation \"users\" does not exist"),
                "{scheme}: {error}"
            );
            assert!(!std::path::Path::new(&format!("{scheme}:")).exists());
        }
    }
}
