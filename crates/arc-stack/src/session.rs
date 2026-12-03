//! Session-store selection for the configured database driver.
//!
//! A SQLite primary uses the SQLite JWT registry at `DATABASE_URL`. A
//! PostgreSQL primary uses the PostgreSQL JWT registry in that same database:
//! `DATABASE_DRIVER=postgres` never opens a SQLite file.

use crate::config::DatabaseDriver;
use arc_core::session::SessionStore;
use std::sync::Arc;

/// Build the durable JWT session registry for `driver`.
///
/// PostgreSQL creates its `jwt_sessions` table when absent, so startup needs no
/// separate migration step. SQLite uses the migration-owned table created by
/// the application's Diesel migrations.
pub async fn build_session_store(
    driver: DatabaseDriver,
    database_url: &str,
) -> Result<Arc<dyn SessionStore>, String> {
    match driver {
        DatabaseDriver::Sqlite => build_sqlite(database_url).await,
        DatabaseDriver::Postgres => build_postgres(database_url).await,
    }
}

#[cfg(feature = "sqlite")]
async fn build_sqlite(database_url: &str) -> Result<Arc<dyn SessionStore>, String> {
    let store = arc_es_sqlite::SqliteSessionStore::new(database_url)
        .await
        .map_err(|e| format!("failed to initialize SQLite session store: {e}"))?;
    Ok(Arc::new(store))
}

#[cfg(not(feature = "sqlite"))]
async fn build_sqlite(_database_url: &str) -> Result<Arc<dyn SessionStore>, String> {
    Err("DATABASE_DRIVER=sqlite requires building with the `sqlite` cargo feature".into())
}

#[cfg(feature = "postgres")]
async fn build_postgres(database_url: &str) -> Result<Arc<dyn SessionStore>, String> {
    let store = arc_es_postgres::PostgresSessionStore::new(database_url)
        .await
        .map_err(|e| format!("failed to initialize PostgreSQL session store: {e}"))?;
    store
        .initialize_schema()
        .await
        .map_err(|e| format!("failed to initialize PostgreSQL session schema: {e}"))?;
    Ok(Arc::new(store))
}

#[cfg(not(feature = "postgres"))]
async fn build_postgres(_database_url: &str) -> Result<Arc<dyn SessionStore>, String> {
    Err("DATABASE_DRIVER=postgres requires building with the `postgres` cargo feature".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn sqlite_builds_a_session_store() {
        let path = std::env::temp_dir().join(format!(
            "arc-stack-session-{}.sqlite",
            uuid::Uuid::new_v4().simple()
        ));
        let store = build_session_store(DatabaseDriver::Sqlite, &path.to_string_lossy())
            .await
            .unwrap();
        // The SQLite store uses the migration-owned schema; reaching the
        // underlying table proves the factory picked the SQLite backend.
        assert!(store.is_valid(uuid::Uuid::new_v4(), 1).await.is_err());
        let _ = std::fs::remove_file(path);
    }

    #[cfg(feature = "postgres")]
    mod postgres {
        use super::*;

        fn record() -> arc_core::session::SessionRecord {
            arc_core::session::SessionRecord {
                jti: uuid::Uuid::new_v4(),
                actor_id: format!("actor-{}", uuid::Uuid::new_v4().simple()),
                created_at_us: 1,
                expires_at_us: 10,
                revoked_at_us: None,
            }
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn postgres_uses_the_configured_database() {
            let Ok(url) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
                return;
            };
            let store = build_session_store(DatabaseDriver::Postgres, &url)
                .await
                .unwrap();
            let record = record();
            store.record_session(record.clone()).await.unwrap();
            assert!(store.is_valid(record.jti, 2).await.unwrap());
            store.revoke(record.jti, 3).await.unwrap();

            // Reopening through the same Postgres URL must see the revocation:
            // the registry lives in Postgres, not in a process-local store.
            let reopened = build_session_store(DatabaseDriver::Postgres, &url)
                .await
                .unwrap();
            assert!(!reopened.is_valid(record.jti, 4).await.unwrap());
        }

        #[tokio::test]
        #[serial_test::serial]
        async fn postgres_ignores_the_retired_sqlite_sidecar_setting() {
            let Ok(url) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
                return;
            };
            let dir = std::env::temp_dir().join(format!(
                "arc-session-sidecar-{}",
                uuid::Uuid::new_v4().simple()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let sqlite_path = dir.join("sessions.sqlite");
            // Retired configuration: it must have no effect now.
            std::env::set_var("SESSION_DATABASE_URL", &sqlite_path);
            let _store = build_session_store(DatabaseDriver::Postgres, &url)
                .await
                .unwrap();
            std::env::remove_var("SESSION_DATABASE_URL");
            assert!(
                !sqlite_path.exists(),
                "Postgres session setup created a SQLite file at {}",
                sqlite_path.display()
            );
            assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[cfg(not(feature = "postgres"))]
    #[tokio::test]
    async fn postgres_without_the_feature_reports_the_feature() {
        let error = match build_session_store(DatabaseDriver::Postgres, "unused").await {
            Ok(_) => panic!("disabled PostgreSQL unexpectedly succeeded"),
            Err(error) => error,
        };
        assert!(error.contains("postgres"), "{error}");
    }

    #[cfg(not(feature = "sqlite"))]
    #[tokio::test]
    async fn sqlite_without_the_feature_reports_the_feature() {
        let error = match build_session_store(DatabaseDriver::Sqlite, "unused").await {
            Ok(_) => panic!("disabled SQLite unexpectedly succeeded"),
            Err(error) => error,
        };
        assert!(error.contains("sqlite"), "{error}");
    }
}
