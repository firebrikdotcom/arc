//! # Postgres Read Model Store
//!
//! Implementation of [`ReadModelStore`] backed by an
//! [`sqlx::PgPool`](sqlx_postgres::PgPool). Mirrors the SQLite store's contract:
//! every projection table has the standard projection shape
//! `(id TEXT PK, version BIGINT, data JSONB)`, and writes are version-gated so
//! replay and at-least-once delivery converge.
//!
//! ## Idempotency
//!
//! [`upsert`](ReadModelStore::upsert) translates to
//!
//! ```sql
//! INSERT INTO {table} (id, version, data) VALUES ($1, $2, $3)
//! ON CONFLICT (id) DO UPDATE
//!    SET version = EXCLUDED.version, data = EXCLUDED.data
//!  WHERE {table}.version < EXCLUDED.version
//! ```
//!
//! Applying an older or equal version never regresses state.
//!
//! ## Queries
//!
//! [`find_by`](ReadModelStore::find_by) uses Postgres' `data ->> $field`
//! text-extraction operator. `IS NOT DISTINCT FROM` gives null-safe equality.
//!
//! ## Identifiers
//!
//! sqlx binds values, not identifiers. Table names are spliced into SQL, so
//! they are validated against `[A-Za-z0-9_]` first (`check_ident`). Field
//! names are bound as the `->>` operand and so are parameterized, but are still
//! validated for parity with the SQLite store.

use crate::schema_check::{columns, misfit, Table};
use crate::sqlx;
use arc_core::read_model_store::{
    reset_conflict, Checkpoint, CheckpointKey, CollectionOrder, CollectionPage, CollectionQuery,
    ProjectionCheckpoints, ReadModelBatch, ReadModelError, ReadModelResult, ReadModelStore, Row,
    RowOp, Upsert,
};
use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::AssertSqlSafe;
use sqlx::Row as _;

/// DDL for the `users_view` projection table. Idempotent.
const USERS_VIEW_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS users_view (
    id      TEXT   NOT NULL PRIMARY KEY,
    version BIGINT NOT NULL,
    data    JSONB  NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_users_view_email
    ON users_view ((data ->> 'email'));
"#;

/// DDL for the checkpoint table of checkpointed projections (ADR 0006).
/// Idempotent; the read-model store is its only owner.
const PROJECTION_CHECKPOINTS_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS projection_checkpoints (
    projection     TEXT   NOT NULL,
    version        BIGINT NOT NULL,
    aggregate_type TEXT   NOT NULL,
    aggregate_id   TEXT   NOT NULL,
    last_sequence  BIGINT NOT NULL,
    PRIMARY KEY (projection, aggregate_type, aggregate_id)
);
"#;

/// Serializes concurrent `initialize_schema` calls across processes.
const SCHEMA_LOCK: i64 = 0x6172_635f_7276_6965; // "arc_rvie"

/// Postgres implementation of [`ReadModelStore`].
#[derive(Clone)]
pub struct PostgresReadModelStore {
    pool: PgPool,
}

impl PostgresReadModelStore {
    /// Build a new store from a database URL, creating a small pool.
    pub async fn new(database_url: &str) -> ReadModelResult<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(database_url)
            .await
            .map_err(|e| {
                ReadModelError::other(format!("Failed to build read-model pool: {}", e))
            })?;
        Ok(PostgresReadModelStore { pool })
    }

    /// Build a store from an existing pool. Lets tests share one pool with the
    /// event store against the same database.
    pub fn with_pool(pool: PgPool) -> Self {
        PostgresReadModelStore { pool }
    }

    /// Borrow the underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Create the `users_view` projection table, its email index and the
    /// `projection_checkpoints` table if absent. Idempotent, and safe to run
    /// from several processes at once: the DDL runs in one transaction behind
    /// an advisory lock, so concurrent `CREATE ... IF NOT EXISTS` do not race.
    pub async fn initialize_schema(&self) -> ReadModelResult<()> {
        let schema = |e: sqlx::Error| ReadModelError::schema_failed(e.to_string());
        let mut tx = self.pool.begin().await.map_err(schema)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(SCHEMA_LOCK)
            .execute(&mut *tx)
            .await
            .map_err(schema)?;
        sqlx::raw_sql(USERS_VIEW_SCHEMA)
            .execute(&mut *tx)
            .await
            .map_err(schema)?;
        sqlx::raw_sql(PROJECTION_CHECKPOINTS_SCHEMA)
            .execute(&mut *tx)
            .await
            .map_err(schema)?;
        tx.commit().await.map_err(schema)
    }

    /// Check that the tables this store uses are there, without changing anything or taking a lock:
    /// for a server in standby (`SchemaSetup::CheckOnly` in `arc-stack`). The projection tables
    /// belong to the application, so they are not looked for.
    ///
    /// # Errors
    ///
    /// A table or column is missing, or has another type; the message names all of them. Also a database error.
    pub async fn check_schema(&self) -> ReadModelResult<()> {
        let required: [Table; 1] = [(
            "projection_checkpoints",
            columns![
                "projection",
                "version",
                "aggregate_type",
                "aggregate_id",
                "last_sequence",
            ],
        )];
        match misfit(&self.pool, &required).await {
            Ok(None) => Ok(()),
            Ok(Some(misfit)) => Err(ReadModelError::schema_failed(misfit)),
            Err(error) => Err(ReadModelError::schema_failed(error.to_string())),
        }
    }
}

/// Map a database error, naming the missing table when the checkpoint schema
/// was never created.
fn checkpoint_error(
    error: impl std::fmt::Display,
    otherwise: impl Fn(String) -> ReadModelError,
) -> ReadModelError {
    let message = error.to_string();
    if message.contains("relation \"projection_checkpoints\" does not exist") {
        ReadModelError::schema_failed(
            "projection_checkpoints table is missing; PostgresReadModelStore::initialize_schema creates it",
        )
    } else {
        otherwise(message)
    }
}

fn upsert_sql(table: &str) -> String {
    format!(
        "INSERT INTO {table} (id, version, data) VALUES ($1, $2, $3) \
         ON CONFLICT (id) DO UPDATE SET version = EXCLUDED.version, data = EXCLUDED.data \
         WHERE {table}.version < EXCLUDED.version"
    )
}

/// `(MIN(version), MAX(version))` over a projection's checkpoint rows.
async fn version_range(
    executor: impl sqlx::PgExecutor<'_>,
    projection: &str,
) -> ReadModelResult<Option<(i64, i64)>> {
    let row = sqlx::query(
        "SELECT MIN(version) AS min_version, MAX(version) AS max_version \
         FROM projection_checkpoints WHERE projection = $1 AND aggregate_type <> ''",
    )
    .bind(projection)
    .fetch_one(executor)
    .await
    .map_err(|e| checkpoint_error(e, ReadModelError::query_failed))?;
    let min: Option<i64> = row
        .try_get("min_version")
        .map_err(|e| ReadModelError::query_failed(e.to_string()))?;
    let max: Option<i64> = row
        .try_get("max_version")
        .map_err(|e| ReadModelError::query_failed(e.to_string()))?;
    Ok(min.zip(max))
}

/// The marker version of a projection, `None` when it was never reset.
async fn marker_version(
    executor: impl sqlx::PgExecutor<'_>,
    projection: &str,
) -> ReadModelResult<Option<i64>> {
    let marker = CheckpointKey::projection_marker(projection);
    let row = sqlx::query(
        "SELECT version FROM projection_checkpoints \
         WHERE projection = $1 AND aggregate_type = $2 AND aggregate_id = $3",
    )
    .bind(&marker.projection)
    .bind(&marker.aggregate_type)
    .bind(&marker.aggregate_id)
    .fetch_optional(executor)
    .await
    .map_err(|e| checkpoint_error(e, ReadModelError::query_failed))?;
    row.map(|row| {
        row.try_get("version")
            .map_err(|e| ReadModelError::query_failed(e.to_string()))
    })
    .transpose()
}

/// Validate a table or column name against an allow-list of characters before
/// splicing it into a SQL string. Guards against caller-supplied identifiers
/// carrying anything other than `[A-Za-z0-9_]`.
fn check_ident(label: &str, ident: &str) -> ReadModelResult<()> {
    if ident.is_empty() {
        return Err(ReadModelError::other(format!("{label} cannot be empty")));
    }
    if !ident.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(ReadModelError::other(format!(
            "invalid {label} '{ident}': only [A-Za-z0-9_] permitted"
        )));
    }
    Ok(())
}

fn extract_version(row: &Row) -> ReadModelResult<i64> {
    row.get("version").and_then(|v| v.as_i64()).ok_or_else(|| {
        ReadModelError::write_failed(
            "Upsert.row missing required i64 field 'version' for version-gated upsert",
        )
    })
}

/// Map a JSON primitive to the text Postgres' `->>` operator returns for that
/// value, so `find_by` can compare against an extracted field.
fn find_by_text(value: &serde_json::Value) -> ReadModelResult<Option<String>> {
    match value {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::String(s) => Ok(Some(s.clone())),
        serde_json::Value::Number(n) => Ok(Some(n.to_string())),
        serde_json::Value::Bool(b) => Ok(Some(if *b { "true".into() } else { "false".into() })),
        other => Err(ReadModelError::query_failed(format!(
            "find_by only accepts primitive values, got: {other}"
        ))),
    }
}

#[async_trait]
impl ReadModelStore for PostgresReadModelStore {
    async fn upsert(&self, op: Upsert) -> ReadModelResult<()> {
        check_ident("table name", &op.table)?;
        let version = extract_version(&op.row)?;

        sqlx::query(AssertSqlSafe(upsert_sql(&op.table)))
            .bind(&op.key)
            .bind(version)
            .bind(&op.row)
            .execute(&self.pool)
            .await
            .map_err(|e| ReadModelError::write_failed(e.to_string()))?;
        Ok(())
    }

    async fn delete(&self, table: &str, key: &str) -> ReadModelResult<()> {
        check_ident("table name", table)?;
        sqlx::query(AssertSqlSafe(format!("DELETE FROM {table} WHERE id = $1")))
            .bind(key)
            .execute(&self.pool)
            .await
            .map_err(|e| ReadModelError::write_failed(e.to_string()))?;
        Ok(())
    }

    async fn get(&self, table: &str, key: &str) -> ReadModelResult<Option<Row>> {
        check_ident("table name", table)?;
        let row = sqlx::query(AssertSqlSafe(format!("SELECT data FROM {table} WHERE data -> '_arc_deleted' IS DISTINCT FROM 'true'::jsonb AND id = $1 LIMIT 1")))
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| ReadModelError::query_failed(e.to_string()))?;

        match row {
            Some(r) => {
                Ok(Some(r.try_get("data").map_err(|e| {
                    ReadModelError::query_failed(e.to_string())
                })?))
            }
            None => Ok(None),
        }
    }

    async fn find_by(
        &self,
        table: &str,
        field: &str,
        value: &serde_json::Value,
    ) -> ReadModelResult<Vec<Row>> {
        check_ident("table name", table)?;
        check_ident("field name", field)?;
        let needle = find_by_text(value)?;

        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT data FROM {table} WHERE data -> '_arc_deleted' IS DISTINCT FROM 'true'::jsonb AND data ->> $1 IS NOT DISTINCT FROM $2"
        )))
        .bind(field)
        .bind(needle)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| ReadModelError::query_failed(e.to_string()))?;

        rows.iter()
            .map(|r| {
                r.try_get("data")
                    .map_err(|e| ReadModelError::query_failed(e.to_string()))
            })
            .collect()
    }

    async fn list(&self, table: &str) -> ReadModelResult<Vec<Row>> {
        check_ident("table name", table)?;
        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT data FROM {table} WHERE data -> '_arc_deleted' IS DISTINCT FROM 'true'::jsonb"
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| ReadModelError::query_failed(e.to_string()))?;

        rows.iter()
            .map(|r| {
                r.try_get("data")
                    .map_err(|e| ReadModelError::query_failed(e.to_string()))
            })
            .collect()
    }

    async fn collection(
        &self,
        table: &str,
        query: &CollectionQuery,
    ) -> ReadModelResult<CollectionPage> {
        query.validate()?;
        check_ident("table name", table)?;
        let order = match query.order {
            CollectionOrder::Id => "id COLLATE \"C\" ASC",
            CollectionOrder::NameAsc => {
                "COALESCE(data ->> 'name', '') COLLATE \"C\" ASC, id COLLATE \"C\" ASC"
            }
            CollectionOrder::NameDesc => {
                "COALESCE(data ->> 'name', '') COLLATE \"C\" DESC, id COLLATE \"C\" ASC"
            }
        };
        let rows = sqlx::query(AssertSqlSafe(format!("SELECT data FROM {table} WHERE data -> '_arc_deleted' IS DISTINCT FROM 'true'::jsonb AND strpos(translate(COALESCE(data ->> 'name', ''), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), $1) > 0 ORDER BY {order} LIMIT $2 OFFSET $3")))
            .bind(query.filter.to_ascii_lowercase()).bind(query.limit as i64 + 1).bind(query.offset as i64)
            .fetch_all(&self.pool).await.map_err(|e| ReadModelError::query_failed(e.to_string()))?;
        let rows = rows
            .iter()
            .map(|r| {
                r.try_get("data")
                    .map_err(|e| ReadModelError::query_failed(e.to_string()))
            })
            .collect::<ReadModelResult<Vec<_>>>()?;
        Ok(CollectionPage::from_rows(rows, query))
    }

    async fn truncate(&self, table: &str) -> ReadModelResult<()> {
        check_ident("table name", table)?;
        sqlx::query(AssertSqlSafe(format!("DELETE FROM {table}")))
            .execute(&self.pool)
            .await
            .map_err(|e| ReadModelError::schema_failed(e.to_string()))?;
        Ok(())
    }
    fn supports_checkpoints(&self) -> bool {
        true
    }

    async fn checkpoint(&self, key: &CheckpointKey) -> ReadModelResult<Option<Checkpoint>> {
        let row = sqlx::query(
            "SELECT version, last_sequence FROM projection_checkpoints \
             WHERE projection = $1 AND aggregate_type = $2 AND aggregate_id = $3",
        )
        .bind(&key.projection)
        .bind(&key.aggregate_type)
        .bind(&key.aggregate_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| checkpoint_error(e, ReadModelError::query_failed))?;
        row.map(|row| {
            Ok(Checkpoint {
                version: row
                    .try_get("version")
                    .map_err(|e| ReadModelError::query_failed(e.to_string()))?,
                last_sequence: row
                    .try_get("last_sequence")
                    .map_err(|e| ReadModelError::query_failed(e.to_string()))?,
            })
        })
        .transpose()
    }

    async fn checkpoint_versions(&self, projection: &str) -> ReadModelResult<Option<(i64, i64)>> {
        version_range(&self.pool, projection).await
    }

    /// One `pool.begin()` transaction. With a reset, its first statement is
    /// an advisory lock on the projection, so two resets of one projection
    /// run one after the other and the condition is evaluated after the lock.
    async fn commit_batch(&self, batch: ReadModelBatch) -> ReadModelResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        batch.validate()?;
        if let Some(reset) = &batch.reset {
            check_ident("table name", &reset.table)?;
        }
        for op in &batch.ops {
            match op {
                RowOp::Upsert(upsert) => {
                    check_ident("table name", &upsert.table)?;
                    extract_version(&upsert.row)?;
                }
                RowOp::Delete { table, .. } | RowOp::Truncate { table } => {
                    check_ident("table name", table)?;
                }
            }
        }

        let write = |e: sqlx::Error| checkpoint_error(e, ReadModelError::write_failed);
        let mut tx = self.pool.begin().await.map_err(write)?;
        if let Some(reset) = &batch.reset {
            sqlx::query(
                "SELECT pg_advisory_xact_lock(hashtextextended('arc.projection:' || $1, 0))",
            )
            .bind(&reset.projection)
            .execute(&mut *tx)
            .await
            .map_err(write)?;
            let state = ProjectionCheckpoints {
                built: marker_version(&mut *tx, &reset.projection).await?,
                versions: version_range(&mut *tx, &reset.projection).await?,
            };
            if !reset.condition.holds(reset.version, state) {
                return Err(reset_conflict(&reset.projection));
            }
            sqlx::query("DELETE FROM projection_checkpoints WHERE projection = $1")
                .bind(&reset.projection)
                .execute(&mut *tx)
                .await
                .map_err(write)?;
            let marker = CheckpointKey::projection_marker(&reset.projection);
            sqlx::query(
                "INSERT INTO projection_checkpoints \
                 (projection, version, aggregate_type, aggregate_id, last_sequence) \
                 VALUES ($1, $2, $3, $4, 0)",
            )
            .bind(&marker.projection)
            .bind(reset.version)
            .bind(&marker.aggregate_type)
            .bind(&marker.aggregate_id)
            .execute(&mut *tx)
            .await
            .map_err(write)?;
            sqlx::query(AssertSqlSafe(format!("DELETE FROM {}", reset.table)))
                .execute(&mut *tx)
                .await
                .map_err(write)?;
        }
        for checkpoint in batch.sorted_checkpoints() {
            let result = match checkpoint.expected {
                None => {
                    sqlx::query(
                        "INSERT INTO projection_checkpoints \
                     (projection, version, aggregate_type, aggregate_id, last_sequence) \
                     VALUES ($1, $2, $3, $4, $5) \
                     ON CONFLICT (projection, aggregate_type, aggregate_id) DO NOTHING",
                    )
                    .bind(&checkpoint.key.projection)
                    .bind(checkpoint.next.version)
                    .bind(&checkpoint.key.aggregate_type)
                    .bind(&checkpoint.key.aggregate_id)
                    .bind(checkpoint.next.last_sequence)
                    .execute(&mut *tx)
                    .await
                }
                Some(expected) => {
                    sqlx::query(
                        "UPDATE projection_checkpoints SET version = $1, last_sequence = $2 \
                     WHERE projection = $3 AND aggregate_type = $4 AND aggregate_id = $5 \
                     AND version = $6 AND last_sequence = $7",
                    )
                    .bind(checkpoint.next.version)
                    .bind(checkpoint.next.last_sequence)
                    .bind(&checkpoint.key.projection)
                    .bind(&checkpoint.key.aggregate_type)
                    .bind(&checkpoint.key.aggregate_id)
                    .bind(expected.version)
                    .bind(expected.last_sequence)
                    .execute(&mut *tx)
                    .await
                }
            }
            .map_err(write)?;
            if result.rows_affected() == 0 {
                return Err(ReadModelError::conflict(format!(
                    "checkpoint {}/{}/{} changed concurrently",
                    checkpoint.key.projection,
                    checkpoint.key.aggregate_type,
                    checkpoint.key.aggregate_id
                )));
            }
        }
        for op in &batch.ops {
            match op {
                RowOp::Upsert(upsert) => {
                    sqlx::query(AssertSqlSafe(upsert_sql(&upsert.table)))
                        .bind(&upsert.key)
                        .bind(extract_version(&upsert.row)?)
                        .bind(&upsert.row)
                        .execute(&mut *tx)
                        .await
                }
                RowOp::Delete { table, key } => {
                    sqlx::query(AssertSqlSafe(format!("DELETE FROM {table} WHERE id = $1")))
                        .bind(key)
                        .execute(&mut *tx)
                        .await
                }
                RowOp::Truncate { table } => {
                    sqlx::query(AssertSqlSafe(format!("DELETE FROM {table}")))
                        .execute(&mut *tx)
                        .await
                }
            }
            .map_err(|e| ReadModelError::write_failed(e.to_string()))?;
        }
        tx.commit().await.map_err(write)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_check_ident_accepts_plain_name() {
        check_ident("table name", "users_view").unwrap();
    }

    #[test]
    fn test_check_ident_rejects_injection() {
        let err = check_ident("table name", "users; DROP TABLE users").unwrap_err();
        assert!(
            matches!(err, ReadModelError::Other { ref message } if message.contains("table name")),
            "got {err:?}"
        );
    }

    #[test]
    fn test_check_ident_rejects_empty() {
        assert!(check_ident("field name", "").is_err());
    }

    #[test]
    fn test_extract_version_reads_field() {
        let row = json!({ "id": "u1", "version": 7 });
        assert_eq!(extract_version(&row).unwrap(), 7);
    }

    #[test]
    fn test_extract_version_missing_is_error() {
        let row = json!({ "id": "u1" });
        let err = extract_version(&row).unwrap_err();
        assert!(matches!(err, ReadModelError::WriteFailed { .. }));
    }

    #[test]
    fn test_find_by_text_maps_primitives() {
        assert_eq!(find_by_text(&json!("a@b.c")).unwrap(), Some("a@b.c".into()));
        assert_eq!(find_by_text(&json!(42)).unwrap(), Some("42".into()));
        assert_eq!(find_by_text(&json!(true)).unwrap(), Some("true".into()));
        assert_eq!(find_by_text(&json!(null)).unwrap(), None);
    }

    #[test]
    fn test_find_by_text_rejects_composite() {
        assert!(find_by_text(&json!({ "x": 1 })).is_err());
        assert!(find_by_text(&json!([1, 2])).is_err());
    }

    // ── Live-database tests ──────────────────────────────────────────────────
    // Gated behind ARC_POSTGRES_TEST_DATABASE_URL; see lib.rs for usage.

    async fn live_store() -> Option<PostgresReadModelStore> {
        let url = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
        let store = PostgresReadModelStore::new(&url).await.expect("connect");
        store.initialize_schema().await.expect("schema");
        sqlx::query("DELETE FROM users_view")
            .execute(store.pool())
            .await
            .expect("clear");
        Some(store)
    }

    fn user_row(id: &str, name: &str, email: &str, version: i64) -> Row {
        json!({ "id": id, "name": name, "email": email, "version": version })
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn tombstones_are_hidden_before_pagination_and_reject_stale_rows() {
        let Some(store) = live_store().await else {
            return;
        };
        store
            .upsert(Upsert::new(
                "users_view",
                "a",
                json!({"id":"a","version":2,"_arc_deleted":true}),
            ))
            .await
            .unwrap();
        store
            .upsert(Upsert::new(
                "users_view",
                "a",
                json!({"id":"a","version":1,"name":"Resurrected","email":"old@example.test"}),
            ))
            .await
            .unwrap();
        store
            .upsert(Upsert::new(
                "users_view",
                "b",
                json!({"id":"b","version":1,"name":"Visible","deleted":true}),
            ))
            .await
            .unwrap();
        assert!(store.get("users_view", "a").await.unwrap().is_none());
        assert!(store
            .find_by("users_view", "email", &json!("old@example.test"))
            .await
            .unwrap()
            .is_empty());
        assert_eq!(store.list("users_view").await.unwrap().len(), 1);
        let page = store
            .collection("users_view", &CollectionQuery::new(1, 0).unwrap())
            .await
            .unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0]["id"], "b");
        assert!(!page.has_next);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_upsert_and_get() {
        let Some(store) = live_store().await else {
            return;
        };
        store
            .upsert(Upsert::new(
                "users_view",
                "u1",
                user_row("u1", "Alice", "a@b.c", 1),
            ))
            .await
            .unwrap();
        let got = store.get("users_view", "u1").await.unwrap().unwrap();
        assert_eq!(got["name"], "Alice");
        assert_eq!(got["version"], 1);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_upsert_version_gate() {
        let Some(store) = live_store().await else {
            return;
        };
        store
            .upsert(Upsert::new(
                "users_view",
                "u1",
                user_row("u1", "Alice2", "a@b.c", 2),
            ))
            .await
            .unwrap();
        // Stale write must not regress.
        store
            .upsert(Upsert::new(
                "users_view",
                "u1",
                user_row("u1", "Stale", "a@b.c", 1),
            ))
            .await
            .unwrap();
        let got = store.get("users_view", "u1").await.unwrap().unwrap();
        assert_eq!(got["name"], "Alice2");
        assert_eq!(got["version"], 2);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_find_by_email() {
        let Some(store) = live_store().await else {
            return;
        };
        store
            .upsert(Upsert::new(
                "users_view",
                "u1",
                user_row("u1", "Alice", "a@b.c", 1),
            ))
            .await
            .unwrap();
        store
            .upsert(Upsert::new(
                "users_view",
                "u2",
                user_row("u2", "Bob", "b@b.c", 1),
            ))
            .await
            .unwrap();
        let hits = store
            .find_by("users_view", "email", &json!("b@b.c"))
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0]["id"], "u2");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_delete_and_truncate() {
        let Some(store) = live_store().await else {
            return;
        };
        store
            .upsert(Upsert::new(
                "users_view",
                "u1",
                user_row("u1", "Alice", "a@b.c", 1),
            ))
            .await
            .unwrap();
        store
            .upsert(Upsert::new(
                "users_view",
                "u2",
                user_row("u2", "Bob", "b@b.c", 1),
            ))
            .await
            .unwrap();
        store.delete("users_view", "u1").await.unwrap();
        assert!(store.get("users_view", "u1").await.unwrap().is_none());
        assert_eq!(store.list("users_view").await.unwrap().len(), 1);
        store.truncate("users_view").await.unwrap();
        assert!(store.list("users_view").await.unwrap().is_empty());
    }
    #[tokio::test]
    #[serial_test::serial]
    async fn bounded_collection_regression() {
        let Some(store) = live_store().await else {
            return;
        };
        for index in (0..105).rev() {
            let id = format!("{index:03}");
            store.upsert(Upsert::new("users_view", &id, json!({"id": id, "name": if index < 103 { "Same" } else { "Été 100%_" }, "email": format!("{index}@example.test"), "version": 1}))).await.unwrap();
        }
        let mut query = CollectionQuery::new(20, 0).unwrap();
        query.order = CollectionOrder::NameAsc;
        let first = store.collection("users_view", &query).await.unwrap();
        assert_eq!(first.rows.len(), 20);
        assert!(first.has_next);
        assert_eq!(first.rows[0]["id"], "000");
        query.offset = 20;
        let second = store.collection("users_view", &query).await.unwrap();
        assert_eq!(second.rows[0]["id"], "020");
        assert_eq!(second.rows[19]["id"], "039");
        query.offset = 100;
        let last = store.collection("users_view", &query).await.unwrap();
        assert_eq!(last.rows.len(), 5);
        assert!(!last.has_next);
        query.offset = CollectionQuery::MAX_OFFSET;
        assert!(store
            .collection("users_view", &query)
            .await
            .unwrap()
            .rows
            .is_empty());
        query.offset = 0;
        query.limit = 100;
        assert_eq!(
            store
                .collection("users_view", &query)
                .await
                .unwrap()
                .rows
                .len(),
            100
        );
        query.filter = "ÉTé 100%_".into();
        let filtered = store.collection("users_view", &query).await.unwrap();
        assert_eq!(filtered.rows.len(), 2);
        assert_eq!(filtered.rows[0]["id"], "103");
        query.filter = "same".into();
        query.order = CollectionOrder::NameDesc;
        assert_eq!(
            store.collection("users_view", &query).await.unwrap().rows[0]["id"],
            "000"
        );
        query.filter = "' OR 1=1 --".into();
        assert!(store
            .collection("users_view", &query)
            .await
            .unwrap()
            .rows
            .is_empty());
        for limit in [0, 101, u64::MAX] {
            query.limit = limit;
            assert!(store.collection("users_view", &query).await.is_err());
        }
        query.limit = 20;
        query.offset = u64::MAX;
        assert!(store.collection("users_view", &query).await.is_err());
        query.offset = 0;
        for filter in ["é".repeat(513), "x\0y".into()] {
            query.filter = filter;
            assert!(store.collection("users_view", &query).await.is_err());
        }
    }
}
