//! PostgreSQL-backed [`SessionStore`] (HIPAA-4): the JWT session-revocation
//! registry of a PostgreSQL application, kept in the application's one
//! database (ADR 0005). Same semantics as `arc-es-sqlite`'s
//! `SqliteSessionStore`.

use crate::schema_check::{columns, misfit, Table};
use crate::sqlx;
use arc_core::session::{SessionRecord, SessionStore, SessionStoreError};
use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::Row as _;
use uuid::Uuid;

/// DDL for the `jwt_sessions` table and its indexes. Idempotent; the column
/// layout matches the SQLite registry.
const JWT_SESSIONS_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS jwt_sessions (
    jti           TEXT   NOT NULL PRIMARY KEY,
    actor_id      TEXT   NOT NULL,
    created_at_us BIGINT NOT NULL,
    expires_at_us BIGINT NOT NULL,
    revoked_at_us BIGINT
);
CREATE INDEX IF NOT EXISTS idx_jwt_sessions_actor_id ON jwt_sessions(actor_id);
CREATE INDEX IF NOT EXISTS idx_jwt_sessions_expires_at ON jwt_sessions(expires_at_us);
"#;

/// Serializes concurrent schema creation across processes (arbitrary, stable).
const SCHEMA_LOCK: i64 = 0x6172_635f_6a77_7473; // "arc_jwts"

fn sink(error: impl std::fmt::Display) -> SessionStoreError {
    SessionStoreError::Sink(error.to_string())
}

/// Durable JWT session store backed by PostgreSQL.
#[derive(Clone)]
pub struct PostgresSessionStore {
    pool: PgPool,
}

impl PostgresSessionStore {
    /// Connect to `database_url` with a small pool. Call
    /// [`Self::initialize_schema`] before first use.
    pub async fn new(database_url: &str) -> Result<Self, SessionStoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(database_url)
            .await
            .map_err(|e| SessionStoreError::Sink(format!("failed to create pool: {e}")))?;
        Ok(Self { pool })
    }

    /// Build a store from an existing pool.
    pub fn with_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Borrow the underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Create the `jwt_sessions` table and its indexes if absent. Idempotent
    /// and safe to run from several processes at once.
    pub async fn initialize_schema(&self) -> Result<(), SessionStoreError> {
        let mut tx = self.pool.begin().await.map_err(sink)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(SCHEMA_LOCK)
            .execute(&mut *tx)
            .await
            .map_err(sink)?;
        sqlx::raw_sql(JWT_SESSIONS_SCHEMA)
            .execute(&mut *tx)
            .await
            .map_err(sink)?;
        tx.commit().await.map_err(sink)
    }

    /// Check that the tables this store uses are there, without changing anything or taking a lock:
    /// for a server in standby (`SchemaSetup::CheckOnly` in `arc-stack`).
    ///
    /// # Errors
    ///
    /// A table or column is missing, or has another type; the message names all of them. Also a database error.
    pub async fn check_schema(&self) -> Result<(), SessionStoreError> {
        let required: [Table; 1] = [(
            "jwt_sessions",
            columns![
                "jti",
                "actor_id",
                "created_at_us",
                "expires_at_us",
                "revoked_at_us",
            ],
        )];
        let misfit = misfit(&self.pool, &required).await.map_err(sink)?;
        misfit.map_or(Ok(()), |misfit| Err(sink(misfit)))
    }
}

#[async_trait]
impl SessionStore for PostgresSessionStore {
    async fn record_session(&self, record: SessionRecord) -> Result<(), SessionStoreError> {
        if record.actor_id.trim().is_empty() {
            return Err(SessionStoreError::Validation("actor_id empty".into()));
        }
        if record.expires_at_us <= record.created_at_us {
            return Err(SessionStoreError::Validation(
                "expires_at_us must be > created_at_us".into(),
            ));
        }
        sqlx::query(
            "INSERT INTO jwt_sessions (jti, actor_id, created_at_us, expires_at_us, revoked_at_us) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(record.jti.to_string())
        .bind(record.actor_id)
        .bind(record.created_at_us)
        .bind(record.expires_at_us)
        .bind(record.revoked_at_us)
        .execute(&self.pool)
        .await
        .map_err(sink)?;
        Ok(())
    }

    async fn is_valid(&self, jti: Uuid, now_us: i64) -> Result<bool, SessionStoreError> {
        let row = sqlx::query(
            "SELECT jti, actor_id, created_at_us, expires_at_us, revoked_at_us \
             FROM jwt_sessions WHERE jti = $1",
        )
        .bind(jti.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(sink)?;
        let Some(row) = row else {
            return Ok(false);
        };
        let stored: String = row.try_get("jti").map_err(sink)?;
        let record = SessionRecord {
            jti: Uuid::parse_str(&stored).map_err(|e| {
                SessionStoreError::Sink(format!("malformed jti UUID in DB row: {e}"))
            })?,
            actor_id: row.try_get("actor_id").map_err(sink)?,
            created_at_us: row.try_get("created_at_us").map_err(sink)?,
            expires_at_us: row.try_get("expires_at_us").map_err(sink)?,
            revoked_at_us: row.try_get("revoked_at_us").map_err(sink)?,
        };
        Ok(record.is_valid_at(now_us))
    }

    async fn revoke(&self, jti: Uuid, now_us: i64) -> Result<(), SessionStoreError> {
        let result = sqlx::query("UPDATE jwt_sessions SET revoked_at_us = $1 WHERE jti = $2")
            .bind(now_us)
            .bind(jti.to_string())
            .execute(&self.pool)
            .await
            .map_err(sink)?;
        if result.rows_affected() == 0 {
            Err(SessionStoreError::NotFound(jti))
        } else {
            Ok(())
        }
    }

    async fn revoke_all_for_actor(
        &self,
        actor_id: &str,
        now_us: i64,
    ) -> Result<usize, SessionStoreError> {
        let result = sqlx::query(
            "UPDATE jwt_sessions SET revoked_at_us = $1 \
             WHERE actor_id = $2 AND revoked_at_us IS NULL",
        )
        .bind(now_us)
        .bind(actor_id)
        .execute(&self.pool)
        .await
        .map_err(sink)?;
        Ok(result.rows_affected() as usize)
    }

    async fn prune_expired(&self, now_us: i64) -> Result<usize, SessionStoreError> {
        let result = sqlx::query("DELETE FROM jwt_sessions WHERE expires_at_us <= $1")
            .bind(now_us)
            .execute(&self.pool)
            .await
            .map_err(sink)?;
        Ok(result.rows_affected() as usize)
    }
}

/// The `SqliteSessionStore` suite, run against a live PostgreSQL database
/// when `ARC_POSTGRES_TEST_DATABASE_URL` is set (each test in its own schema);
/// otherwise each test returns early.
#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgConnectOptions;
    use std::str::FromStr;

    /// A store confined to a fresh schema, dropped when the test ends.
    struct Isolated {
        store: PostgresSessionStore,
        admin: PgPool,
        schema: String,
    }

    impl Isolated {
        async fn drop_schema(self) {
            self.store.pool.close().await;
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "DROP SCHEMA IF EXISTS {} CASCADE",
                self.schema
            )))
            .execute(&self.admin)
            .await
            .unwrap();
        }
    }

    async fn setup_store() -> Option<Isolated> {
        let url = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        let schema = format!("arc_session_test_{}", Uuid::new_v4().simple());
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let options = PgConnectOptions::from_str(&url)
            .unwrap()
            .options([("search_path", schema.as_str())]);
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await
            .unwrap();
        let store = PostgresSessionStore::with_pool(pool);
        store.initialize_schema().await.unwrap();
        // Idempotent.
        store.initialize_schema().await.unwrap();
        Some(Isolated {
            store,
            admin,
            schema,
        })
    }

    fn record(jti: Uuid, actor: &str) -> SessionRecord {
        let now = 1_700_000_000_000_000;
        SessionRecord {
            jti,
            actor_id: actor.into(),
            created_at_us: now,
            expires_at_us: now + 24 * 3600 * 1_000_000,
            revoked_at_us: None,
        }
    }

    #[tokio::test]
    async fn test_record_then_is_valid() {
        let Some(t) = setup_store().await else { return };
        let s = &t.store;
        let id = Uuid::new_v4();
        s.record_session(record(id, "alice")).await.unwrap();
        assert!(s.is_valid(id, 1_700_000_000_000_001).await.unwrap());
        assert!(!s
            .is_valid(Uuid::new_v4(), 1_700_000_000_000_001)
            .await
            .unwrap());
        t.drop_schema().await;
    }

    #[tokio::test]
    async fn test_record_validates_input() {
        let Some(t) = setup_store().await else { return };
        let mut blank = record(Uuid::new_v4(), " ");
        assert!(matches!(
            t.store.record_session(blank.clone()).await.unwrap_err(),
            SessionStoreError::Validation(_)
        ));
        blank.actor_id = "alice".into();
        blank.expires_at_us = blank.created_at_us;
        assert!(matches!(
            t.store.record_session(blank).await.unwrap_err(),
            SessionStoreError::Validation(_)
        ));
        t.drop_schema().await;
    }

    #[tokio::test]
    async fn test_revoke_then_invalid() {
        let Some(t) = setup_store().await else { return };
        let s = &t.store;
        let id = Uuid::new_v4();
        s.record_session(record(id, "alice")).await.unwrap();
        s.revoke(id, 1_700_000_000_000_500).await.unwrap();
        assert!(!s.is_valid(id, 1_700_000_000_000_600).await.unwrap());
        t.drop_schema().await;
    }

    #[tokio::test]
    async fn test_revoke_unknown_returns_not_found() {
        let Some(t) = setup_store().await else { return };
        let err = t.store.revoke(Uuid::new_v4(), 0).await.unwrap_err();
        assert!(matches!(err, SessionStoreError::NotFound(_)));
        t.drop_schema().await;
    }

    #[tokio::test]
    async fn test_revoke_all_for_actor() {
        let Some(t) = setup_store().await else { return };
        let s = &t.store;
        let a1 = Uuid::new_v4();
        let a2 = Uuid::new_v4();
        let b = Uuid::new_v4();
        s.record_session(record(a1, "alice")).await.unwrap();
        s.record_session(record(a2, "alice")).await.unwrap();
        s.record_session(record(b, "bob")).await.unwrap();

        let now = 1_700_000_000_000_500;
        let n = s.revoke_all_for_actor("alice", now).await.unwrap();
        assert_eq!(n, 2);
        assert!(!s.is_valid(a1, now + 1).await.unwrap());
        assert!(!s.is_valid(a2, now + 1).await.unwrap());
        assert!(s.is_valid(b, now + 1).await.unwrap());
        // Already revoked sessions are not counted again.
        assert_eq!(s.revoke_all_for_actor("alice", now).await.unwrap(), 0);
        t.drop_schema().await;
    }

    #[tokio::test]
    async fn test_prune_expired() {
        let Some(t) = setup_store().await else { return };
        let s = &t.store;
        let live = Uuid::new_v4();
        let dead = Uuid::new_v4();
        let now = 1_700_000_000_000_000;

        s.record_session(SessionRecord {
            jti: live,
            actor_id: "x".into(),
            created_at_us: now,
            expires_at_us: now + 1_000_000,
            revoked_at_us: None,
        })
        .await
        .unwrap();
        s.record_session(SessionRecord {
            jti: dead,
            actor_id: "x".into(),
            created_at_us: now - 2000,
            expires_at_us: now - 1000,
            revoked_at_us: None,
        })
        .await
        .unwrap();

        let n = s.prune_expired(now).await.unwrap();
        assert_eq!(n, 1);
        assert!(s.is_valid(live, now + 1).await.unwrap());
        assert!(!s.is_valid(dead, now + 1).await.unwrap());
        t.drop_schema().await;
    }

    #[tokio::test]
    async fn test_indices_exist_for_actor_and_expiry() {
        let Some(t) = setup_store().await else { return };
        let names: Vec<String> = sqlx::query_scalar(
            "SELECT indexname::text FROM pg_indexes \
             WHERE schemaname = current_schema() AND tablename = 'jwt_sessions'",
        )
        .fetch_all(t.store.pool())
        .await
        .unwrap();
        assert!(
            names.iter().any(|n| n == "idx_jwt_sessions_actor_id"),
            "{names:?}"
        );
        assert!(
            names.iter().any(|n| n == "idx_jwt_sessions_expires_at"),
            "{names:?}"
        );
        t.drop_schema().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn test_concurrent_initialization_is_safe() {
        use std::sync::Arc;
        use tokio::sync::Barrier;

        const ROUNDS: usize = 6;
        const INSTANCES: usize = 12;

        let Ok(url) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
            return;
        };
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        let mut failures = Vec::new();

        for _ in 0..ROUNDS {
            // Fresh schema each round, no table yet. Each instance has its
            // own pool, like a separate process.
            let schema = format!("arc_session_test_{}", Uuid::new_v4().simple());
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
                .execute(&admin)
                .await
                .unwrap();
            let options = PgConnectOptions::from_str(&url)
                .unwrap()
                .options([("search_path", schema.as_str())]);

            // Connect every pool first, then release all initializations at
            // once so they genuinely overlap.
            let barrier = Arc::new(Barrier::new(INSTANCES));
            let mut tasks = Vec::new();
            for _ in 0..INSTANCES {
                let options = options.clone();
                let barrier = barrier.clone();
                tasks.push(tokio::spawn(async move {
                    let pool = PgPoolOptions::new()
                        .max_connections(2)
                        .connect_with(options)
                        .await
                        .unwrap();
                    let store = PostgresSessionStore::with_pool(pool);
                    barrier.wait().await;
                    let result = store.initialize_schema().await;
                    (store, result)
                }));
            }
            let mut stores = Vec::new();
            let mut round_failed = false;
            for task in tasks {
                let (store, result) = task.await.unwrap();
                if let Err(e) = result {
                    round_failed = true;
                    failures.push(e.to_string());
                }
                stores.push(store);
            }

            let mut works = Ok(());
            if !round_failed {
                let id = Uuid::new_v4();
                let s = &stores[0];
                works = async {
                    s.record_session(record(id, "alice")).await?;
                    if !s.is_valid(id, 1_700_000_000_000_001).await? {
                        return Err(SessionStoreError::Sink(
                            "recorded session is not valid".into(),
                        ));
                    }
                    Ok::<(), SessionStoreError>(())
                }
                .await;
            }

            for store in &stores {
                store.pool.close().await;
            }
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE"
            )))
            .execute(&admin)
            .await
            .unwrap();
            if let Err(e) = works {
                failures.push(e.to_string());
            }
        }

        assert!(failures.is_empty(), "concurrent init failed: {failures:?}");
    }
}
