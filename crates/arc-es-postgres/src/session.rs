//! PostgreSQL-backed [`SessionStore`] for the JWT revocation registry.
//!
//! The table name and columns mirror the SQLite `jwt_sessions` migration so
//! both backends carry the same records. The schema is self-initializing,
//! like the Postgres event and read-model stores, and `with_pool` lets an
//! application share the pool it already uses for the event store.

use crate::sqlx;
use crate::sqlx::postgres::{PgPool, PgPoolOptions};
use crate::sqlx::Row as _;
use arc_core::session::{SessionRecord, SessionStore, SessionStoreError};
use async_trait::async_trait;
use uuid::Uuid;

/// Idempotent DDL for the JWT session registry.
pub const SESSIONS_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS jwt_sessions (
    jti TEXT NOT NULL PRIMARY KEY,
    actor_id TEXT NOT NULL,
    created_at_us BIGINT NOT NULL,
    expires_at_us BIGINT NOT NULL,
    revoked_at_us BIGINT
);
CREATE INDEX IF NOT EXISTS idx_jwt_sessions_actor_id ON jwt_sessions(actor_id);
CREATE INDEX IF NOT EXISTS idx_jwt_sessions_expires_at ON jwt_sessions(expires_at_us);
"#;

const INSERT_SESSION: &str = "INSERT INTO jwt_sessions (jti, actor_id, created_at_us, expires_at_us, revoked_at_us) VALUES ($1, $2, $3, $4, $5)";
const SELECT_VALIDITY: &str =
    "SELECT expires_at_us, revoked_at_us FROM jwt_sessions WHERE jti = $1";
const REVOKE_SESSION: &str = "UPDATE jwt_sessions SET revoked_at_us = $2 WHERE jti = $1";
const REVOKE_ALL_FOR_ACTOR: &str =
    "UPDATE jwt_sessions SET revoked_at_us = $2 WHERE actor_id = $1 AND revoked_at_us IS NULL";
const PRUNE_EXPIRED: &str = "DELETE FROM jwt_sessions WHERE expires_at_us <= $1";

/// Durable JWT session store backed by PostgreSQL.
#[derive(Clone)]
pub struct PostgresSessionStore {
    pool: PgPool,
}

impl PostgresSessionStore {
    /// Connect to `database_url` with a small pool.
    pub async fn new(database_url: &str) -> Result<Self, SessionStoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(database_url)
            .await
            .map_err(|e| SessionStoreError::Sink(format!("failed to create pool: {e}")))?;
        Ok(Self { pool })
    }

    /// Build from an existing pool so the session registry can share the
    /// application's Postgres connections (for example a sqlx 0.9
    /// `sqlx::PgPool`).
    pub fn with_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Borrow the underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Create `jwt_sessions` and its indexes if absent. Idempotent and safe
    /// to call concurrently from every application instance: a transaction-
    /// scoped advisory lock serializes the DDL. Without it, simultaneous
    /// `CREATE TABLE IF NOT EXISTS` calls can still race on Postgres'
    /// `pg_type_typname_nsp_index`.
    pub async fn initialize_schema(&self) -> Result<(), SessionStoreError> {
        crate::schema_lock::with_schema_lock(&self.pool, &[SESSIONS_SCHEMA])
            .await
            .map_err(SessionStoreError::Sink)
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

        sqlx::query(INSERT_SESSION)
            .bind(record.jti.to_string())
            .bind(record.actor_id)
            .bind(record.created_at_us)
            .bind(record.expires_at_us)
            .bind(record.revoked_at_us)
            .execute(&self.pool)
            .await
            .map_err(|e| SessionStoreError::Sink(e.to_string()))?;
        Ok(())
    }

    async fn is_valid(&self, jti: Uuid, now_us: i64) -> Result<bool, SessionStoreError> {
        let row = sqlx::query(SELECT_VALIDITY)
            .bind(jti.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| SessionStoreError::Sink(e.to_string()))?;
        match row {
            Some(row) => {
                let expires_at_us: i64 = row
                    .try_get("expires_at_us")
                    .map_err(|e| SessionStoreError::Sink(e.to_string()))?;
                let revoked_at_us: Option<i64> = row
                    .try_get("revoked_at_us")
                    .map_err(|e| SessionStoreError::Sink(e.to_string()))?;
                Ok(revoked_at_us.is_none() && expires_at_us > now_us)
            }
            None => Ok(false),
        }
    }

    async fn revoke(&self, jti: Uuid, now_us: i64) -> Result<(), SessionStoreError> {
        let result = sqlx::query(REVOKE_SESSION)
            .bind(jti.to_string())
            .bind(now_us)
            .execute(&self.pool)
            .await
            .map_err(|e| SessionStoreError::Sink(e.to_string()))?;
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
        let result = sqlx::query(REVOKE_ALL_FOR_ACTOR)
            .bind(actor_id)
            .bind(now_us)
            .execute(&self.pool)
            .await
            .map_err(|e| SessionStoreError::Sink(e.to_string()))?;
        Ok(result.rows_affected() as usize)
    }

    async fn prune_expired(&self, now_us: i64) -> Result<usize, SessionStoreError> {
        let result = sqlx::query(PRUNE_EXPIRED)
            .bind(now_us)
            .execute(&self.pool)
            .await
            .map_err(|e| SessionStoreError::Sink(e.to_string()))?;
        Ok(result.rows_affected() as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlx::Connection as _;
    use std::env;

    /// A uniquely named schema, dropped on exit; its URL pins `search_path` so
    /// the tests never touch another suite's `jwt_sessions` table.
    struct Schema {
        base: String,
        name: String,
        url: String,
    }

    impl Schema {
        async fn create() -> Option<Self> {
            let base = env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
            let name = format!("arc_session_test_{}", Uuid::new_v4().simple());
            let mut conn = crate::sqlx::PgConnection::connect(&base).await.unwrap();
            sqlx::query(crate::sqlx::AssertSqlSafe(format!("CREATE SCHEMA {name}")))
                .execute(&mut conn)
                .await
                .unwrap();
            let separator = if base.contains('?') { '&' } else { '?' };
            let url = format!("{base}{separator}options=-csearch_path%3D{name}");
            Some(Self { base, name, url })
        }
    }

    impl Drop for Schema {
        fn drop(&mut self) {
            let base = self.base.clone();
            let name = self.name.clone();
            // `#[tokio::test]` uses the multi-thread runtime, where
            // `block_in_place` lets a synchronous Drop finish async cleanup.
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async move {
                    if let Ok(mut conn) = crate::sqlx::PgConnection::connect(&base).await {
                        let _ = sqlx::query(crate::sqlx::AssertSqlSafe(format!(
                            "DROP SCHEMA IF EXISTS {name} CASCADE"
                        )))
                        .execute(&mut conn)
                        .await;
                    }
                });
            });
        }
    }

    async fn store(schema: &Schema) -> PostgresSessionStore {
        let store = PostgresSessionStore::new(&schema.url).await.unwrap();
        store.initialize_schema().await.unwrap();
        store
    }

    fn record(jti: Uuid, actor: &str, now_us: i64, ttl_us: i64) -> SessionRecord {
        SessionRecord {
            jti,
            actor_id: actor.into(),
            created_at_us: now_us,
            expires_at_us: now_us + ttl_us,
            revoked_at_us: None,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn record_validate_revoke_and_prune_round_trip() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        let store = store(&schema).await;
        let now = 1_700_000_000_000_000;
        let (alice, bob) = (Uuid::new_v4(), Uuid::new_v4());
        store
            .record_session(record(alice, "alice", now, 1_000_000))
            .await
            .unwrap();
        store
            .record_session(record(bob, "bob", now, 1_000_000))
            .await
            .unwrap();
        assert!(store.is_valid(alice, now + 1).await.unwrap());
        assert!(!store.is_valid(Uuid::new_v4(), now + 1).await.unwrap());

        store.revoke(alice, now + 10).await.unwrap();
        assert!(!store.is_valid(alice, now + 11).await.unwrap());
        assert!(matches!(
            store.revoke(Uuid::new_v4(), now).await,
            Err(SessionStoreError::NotFound(_))
        ));

        assert_eq!(
            store.revoke_all_for_actor("bob", now + 20).await.unwrap(),
            1
        );
        assert!(!store.is_valid(bob, now + 21).await.unwrap());
        assert_eq!(store.prune_expired(now + 2_000_000).await.unwrap(), 2);
        assert_eq!(store.prune_expired(now + 2_000_000).await.unwrap(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_initialization_is_safe() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        // Fresh schema: no table exists yet. Several instances initializing at
        // once must all succeed instead of racing the Postgres type catalog.
        let mut stores = Vec::new();
        for _ in 0..4 {
            let url = schema.url.clone();
            stores.push(tokio::spawn(async move {
                let store = PostgresSessionStore::new(&url).await.unwrap();
                store.initialize_schema().await.unwrap();
            }));
        }
        for store in stores {
            store.await.unwrap();
        }
        let store = PostgresSessionStore::new(&schema.url).await.unwrap();
        store
            .record_session(record(Uuid::new_v4(), "alice", 1, 10))
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn shared_pool_and_validation_match_the_sqlite_contract() {
        let Some(schema) = Schema::create().await else {
            return;
        };
        let store = store(&schema).await;
        let shared = PostgresSessionStore::with_pool(store.pool().clone());
        shared.initialize_schema().await.unwrap();
        let now = 1_700_000_000_000_000;
        let jti = Uuid::new_v4();
        let mut invalid = record(jti, "", now, 1_000);
        assert!(matches!(
            shared.record_session(invalid.clone()).await,
            Err(SessionStoreError::Validation(_))
        ));
        invalid.actor_id = "alice".into();
        invalid.expires_at_us = now;
        assert!(matches!(
            shared.record_session(invalid).await,
            Err(SessionStoreError::Validation(_))
        ));
        shared
            .record_session(record(jti, "alice", now, 1_000))
            .await
            .unwrap();
        assert!(store.is_valid(jti, now + 1).await.unwrap());
    }
}
