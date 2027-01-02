//! # SQLite Read Model Store
//!
//! Production-grade implementation of [`ReadModelStore`] backed by an
//! `r2d2`-pooled SQLite connection. Each projection table follows the
//! framework's standard projection shape: `(id TEXT PK, version BIGINT,
//! data TEXT)`. The `data` column holds the full row as JSON, so this store
//! can serve any projector without compile-time knowledge of the
//! domain-specific columns.
//!
//! ## Idempotency
//!
//! [`upsert`](ReadModelStore::upsert) translates to
//!
//! ```sql
//! INSERT INTO {table} (id, version, data) VALUES (?, ?, ?)
//! ON CONFLICT(id) DO UPDATE
//!    SET version = excluded.version, data = excluded.data
//!  WHERE {table}.version < excluded.version
//! ```
//!
//! That gate makes replay-from-zero deterministic and tolerates at-least-once
//! delivery: applying an older event twice, or out-of-order, never regresses
//! state.
//!
//! ## Queries
//!
//! [`find_by`](ReadModelStore::find_by) uses `json_extract(data, '$.{field}')`
//! to reach into the blob. Columns commonly queried (e.g. `email`) get
//! expression indexes in the migration that creates the table.
//!
//! ## Boundaries
//!
//! The store does **not** create tables — DDL lives in `migrations/`. That
//! keeps the production write path away from connection-time mutations and
//! lets `diesel migration run` control schema evolution.

use arc_core::read_model_store::{
    reset_conflict, Checkpoint, CheckpointKey, CollectionOrder, CollectionPage, CollectionQuery,
    ProjectionCheckpoints, ReadModelBatch, ReadModelError, ReadModelResult, ReadModelStore, Row,
    RowOp, Upsert,
};
use async_trait::async_trait;
use diesel::prelude::*;
use diesel::r2d2::{self, ConnectionManager};
use diesel::sql_types::{BigInt, Nullable, Text};
use diesel::sqlite::SqliteConnection;
use std::sync::Arc;

type Pool = r2d2::Pool<ConnectionManager<SqliteConnection>>;

/// SQLite implementation of [`ReadModelStore`].
#[derive(Clone)]
pub struct SqliteReadModelStore {
    pool: Arc<Pool>,
    gate: Arc<crate::file_gate::FileGate>,
}

impl SqliteReadModelStore {
    /// Build a new store from a database URL. Creates a small r2d2 pool.
    pub async fn new(database_url: &str) -> ReadModelResult<Self> {
        let manager = ConnectionManager::<SqliteConnection>::new(database_url);
        let pool = crate::connection::pool_builder()
            .max_size(10)
            .connection_customizer(Box::new(crate::connection::BusyTimeout))
            .build(manager)
            .map_err(|e| {
                ReadModelError::other(format!("Failed to build read-model pool: {}", e))
            })?;
        Ok(SqliteReadModelStore {
            pool: Arc::new(pool),
            gate: crate::file_gate::FileGate::new(),
        })
    }

    /// Build a store from an existing pool. Used in tests so we can share a
    /// single in-memory database with the event store. Callers must configure a
    /// bounded busy timeout on every new/replacement connection themselves.
    pub fn with_pool(pool: Pool) -> Self {
        Self {
            pool: Arc::new(pool),
            gate: crate::file_gate::FileGate::new(),
        }
    }

    /// Check that the tables this store uses are there, without changing anything or taking a lock:
    /// for a server in standby (`SchemaSetup::CheckOnly` in `arc-stack`). The projection tables
    /// belong to the application, so they are not looked for.
    ///
    /// # Errors
    ///
    /// A table or column is missing; the message names all of them. Also a database error.
    pub async fn check_schema(&self) -> ReadModelResult<()> {
        let (pool, gate) = (self.pool.clone(), self.gate.clone());
        let failed = |e: String| ReadModelError::schema_failed(e);
        let misfit = tokio::task::spawn_blocking(move || {
            let mut conn = pool.get().map_err(|e| failed(e.to_string()))?;
            let _reading = gate.read(&mut conn);
            crate::schema_check::misfit(
                &mut conn,
                &[(
                    "projection_checkpoints",
                    &[
                        "projection",
                        "version",
                        "aggregate_type",
                        "aggregate_id",
                        "last_sequence",
                    ],
                )],
            )
            .map_err(|e| failed(e.to_string()))
        })
        .await
        .map_err(|e| failed(e.to_string()))??;
        misfit.map_or(Ok(()), |misfit| Err(failed(misfit)))
    }
}

#[derive(QueryableByName, Debug)]
struct DataRow {
    #[diesel(sql_type = Text)]
    data: String,
}

/// Validate a table or column name against an allow-list of characters before
/// splicing it into a SQL string. Diesel's `sql_query` does not bind
/// identifiers, only values. This guards against caller-supplied identifiers
/// reaching SQL with anything other than `[A-Za-z0-9_]` — same posture as
/// every other SQL library that accepts dynamic table names.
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

/// Startup and commit error when the checkpoint migration was not applied.
pub const MISSING_CHECKPOINTS_TABLE: &str = "projection_checkpoints table is missing; apply the Arc migration create_projection_checkpoints (docs/upgrading.md)";

/// Map a database error, naming the migration when the checkpoint table is
/// missing.
fn checkpoint_error(
    error: impl std::fmt::Display,
    otherwise: impl Fn(String) -> ReadModelError,
) -> ReadModelError {
    let message = error.to_string();
    if message.contains("no such table: projection_checkpoints") {
        ReadModelError::schema_failed(MISSING_CHECKPOINTS_TABLE)
    } else {
        otherwise(message)
    }
}

#[derive(QueryableByName)]
struct CheckpointRow {
    #[diesel(sql_type = BigInt)]
    version: i64,
    #[diesel(sql_type = BigInt)]
    last_sequence: i64,
}

#[derive(QueryableByName)]
struct VersionRange {
    #[diesel(sql_type = BigInt)]
    rows: i64,
    #[diesel(sql_type = Nullable<BigInt>)]
    min_version: Option<i64>,
    #[diesel(sql_type = Nullable<BigInt>)]
    max_version: Option<i64>,
}

impl VersionRange {
    fn versions(&self) -> Option<(i64, i64)> {
        match (self.rows, self.min_version, self.max_version) {
            (rows, Some(min), Some(max)) if rows > 0 => Some((min, max)),
            _ => None,
        }
    }
}

fn load_version_range(
    conn: &mut SqliteConnection,
    projection: &str,
) -> ReadModelResult<VersionRange> {
    diesel::sql_query(
        "SELECT COUNT(*) AS rows, MIN(version) AS min_version, MAX(version) AS max_version \
         FROM projection_checkpoints WHERE projection = ? AND aggregate_type <> ''",
    )
    .bind::<Text, _>(projection)
    .get_result::<VersionRange>(conn)
    .map_err(|e| checkpoint_error(e, ReadModelError::query_failed))
}

/// The marker version and aggregate version range of a projection.
fn load_projection_checkpoints(
    conn: &mut SqliteConnection,
    projection: &str,
) -> ReadModelResult<ProjectionCheckpoints> {
    let versions = load_version_range(conn, projection)?.versions();
    let marker = CheckpointKey::projection_marker(projection);
    let built: Vec<CheckpointRow> = diesel::sql_query(
        "SELECT version, last_sequence FROM projection_checkpoints \
         WHERE projection = ? AND aggregate_type = ? AND aggregate_id = ?",
    )
    .bind::<Text, _>(&marker.projection)
    .bind::<Text, _>(&marker.aggregate_type)
    .bind::<Text, _>(&marker.aggregate_id)
    .load(conn)
    .map_err(|e| checkpoint_error(e, ReadModelError::query_failed))?;
    Ok(ProjectionCheckpoints {
        built: built.first().map(|row| row.version),
        versions,
    })
}

/// A row operation with its identifier checked and its row serialized, ready
/// to run on the blocking thread.
struct PreparedOp {
    sql: String,
    key: Option<String>,
    version: Option<i64>,
    data: Option<String>,
}

fn upsert_sql(table: &str) -> String {
    format!(
        "INSERT INTO {table} (id, version, data) VALUES (?, ?, ?) \
         ON CONFLICT(id) DO UPDATE SET version = excluded.version, data = excluded.data \
         WHERE {table}.version < excluded.version"
    )
}

fn prepare_ops(ops: Vec<RowOp>) -> ReadModelResult<Vec<PreparedOp>> {
    ops.into_iter()
        .map(|op| match op {
            RowOp::Upsert(upsert) => {
                check_ident("table name", &upsert.table)?;
                let version = extract_version(&upsert.row)?;
                let data = serde_json::to_string(&upsert.row).map_err(|e| {
                    ReadModelError::write_failed(format!("Failed to serialize row: {e}"))
                })?;
                Ok(PreparedOp {
                    sql: upsert_sql(&upsert.table),
                    key: Some(upsert.key),
                    version: Some(version),
                    data: Some(data),
                })
            }
            RowOp::Delete { table, key } => {
                check_ident("table name", &table)?;
                Ok(PreparedOp {
                    sql: format!("DELETE FROM {table} WHERE id = ?"),
                    key: Some(key),
                    version: None,
                    data: None,
                })
            }
            RowOp::Truncate { table } => {
                check_ident("table name", &table)?;
                Ok(PreparedOp {
                    sql: format!("DELETE FROM {table}"),
                    key: None,
                    version: None,
                    data: None,
                })
            }
        })
        .collect()
}

fn run_op(conn: &mut SqliteConnection, op: &PreparedOp) -> ReadModelResult<()> {
    let result = match (&op.key, op.version, &op.data) {
        (Some(key), Some(version), Some(data)) => diesel::sql_query(&op.sql)
            .bind::<Text, _>(key)
            .bind::<BigInt, _>(version)
            .bind::<Text, _>(data)
            .execute(conn),
        (Some(key), _, _) => diesel::sql_query(&op.sql)
            .bind::<Text, _>(key)
            .execute(conn),
        _ => diesel::sql_query(&op.sql).execute(conn),
    };
    result
        .map(drop)
        .map_err(|e| ReadModelError::write_failed(e.to_string()))
}

/// Steps 1 and 2 of [`ReadModelStore::commit_batch`] inside the open
/// transaction.
fn apply_checkpoints(conn: &mut SqliteConnection, batch: &ReadModelBatch) -> ReadModelResult<()> {
    if let Some(reset) = &batch.reset {
        let state = load_projection_checkpoints(conn, &reset.projection)?;
        if !reset.condition.holds(reset.version, state) {
            return Err(reset_conflict(&reset.projection));
        }
        diesel::sql_query("DELETE FROM projection_checkpoints WHERE projection = ?")
            .bind::<Text, _>(&reset.projection)
            .execute(conn)
            .map_err(|e| checkpoint_error(e, ReadModelError::write_failed))?;
        let marker = CheckpointKey::projection_marker(&reset.projection);
        diesel::sql_query(
            "INSERT INTO projection_checkpoints \
             (projection, version, aggregate_type, aggregate_id, last_sequence) \
             VALUES (?, ?, ?, ?, 0)",
        )
        .bind::<Text, _>(&marker.projection)
        .bind::<BigInt, _>(reset.version)
        .bind::<Text, _>(&marker.aggregate_type)
        .bind::<Text, _>(&marker.aggregate_id)
        .execute(conn)
        .map_err(|e| checkpoint_error(e, ReadModelError::write_failed))?;
        diesel::sql_query(format!("DELETE FROM {}", reset.table))
            .execute(conn)
            .map_err(|e| ReadModelError::write_failed(e.to_string()))?;
    }
    for write in batch.sorted_checkpoints() {
        let changed = match write.expected {
            None => diesel::sql_query(
                "INSERT INTO projection_checkpoints \
                 (projection, version, aggregate_type, aggregate_id, last_sequence) \
                 VALUES (?, ?, ?, ?, ?) \
                 ON CONFLICT (projection, aggregate_type, aggregate_id) DO NOTHING",
            )
            .bind::<Text, _>(&write.key.projection)
            .bind::<BigInt, _>(write.next.version)
            .bind::<Text, _>(&write.key.aggregate_type)
            .bind::<Text, _>(&write.key.aggregate_id)
            .bind::<BigInt, _>(write.next.last_sequence)
            .execute(conn),
            Some(expected) => diesel::sql_query(
                "UPDATE projection_checkpoints SET version = ?, last_sequence = ? \
                 WHERE projection = ? AND aggregate_type = ? AND aggregate_id = ? \
                 AND version = ? AND last_sequence = ?",
            )
            .bind::<BigInt, _>(write.next.version)
            .bind::<BigInt, _>(write.next.last_sequence)
            .bind::<Text, _>(&write.key.projection)
            .bind::<Text, _>(&write.key.aggregate_type)
            .bind::<Text, _>(&write.key.aggregate_id)
            .bind::<BigInt, _>(expected.version)
            .bind::<BigInt, _>(expected.last_sequence)
            .execute(conn),
        }
        .map_err(|e| checkpoint_error(e, ReadModelError::write_failed))?;
        if changed == 0 {
            return Err(ReadModelError::conflict(format!(
                "checkpoint {}/{}/{} changed concurrently",
                write.key.projection, write.key.aggregate_type, write.key.aggregate_id
            )));
        }
    }
    Ok(())
}

fn parse_data_row(raw: &str) -> ReadModelResult<Row> {
    serde_json::from_str(raw).map_err(|e| {
        ReadModelError::query_failed(format!("Failed to parse projection row JSON: {e}"))
    })
}

#[async_trait]
impl ReadModelStore for SqliteReadModelStore {
    async fn upsert(&self, op: Upsert) -> ReadModelResult<()> {
        check_ident("table name", &op.table)?;
        let version = extract_version(&op.row)?;
        let data = serde_json::to_string(&op.row)
            .map_err(|e| ReadModelError::write_failed(format!("Failed to serialize row: {e}")))?;
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let table = op.table.clone();
        let key = op.key.clone();

        tokio::task::spawn_blocking(move || -> ReadModelResult<()> {
            let permit = gate.write(&pool);
            let mut conn = pool.get().map_err(|e| {
                ReadModelError::write_failed(format!("Failed to get connection: {e}"))
            })?;

            let sql = upsert_sql(&table);

            let result = crate::connection::write_transaction(
                &mut conn,
                &permit,
                ReadModelError::write_failed,
                |conn| {
                    diesel::sql_query(sql)
                        .bind::<Text, _>(key)
                        .bind::<BigInt, _>(version)
                        .bind::<Text, _>(data)
                        .execute(conn)
                        .map(drop)
                        .map_err(|e| ReadModelError::write_failed(e.to_string()))
                },
            );
            permit.finish(&result);
            result
        })
        .await
        .map_err(|e| ReadModelError::other(format!("Task join error: {e}")))?
    }

    async fn delete(&self, table: &str, key: &str) -> ReadModelResult<()> {
        check_ident("table name", table)?;
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let table = table.to_string();
        let key = key.to_string();

        tokio::task::spawn_blocking(move || -> ReadModelResult<()> {
            let permit = gate.write(&pool);
            let mut conn = pool.get().map_err(|e| {
                ReadModelError::write_failed(format!("Failed to get connection: {e}"))
            })?;
            let result = crate::connection::write_transaction(
                &mut conn,
                &permit,
                ReadModelError::write_failed,
                |conn| {
                    diesel::sql_query(format!("DELETE FROM {table} WHERE id = ?"))
                        .bind::<Text, _>(key)
                        .execute(conn)
                        .map(drop)
                        .map_err(|e| ReadModelError::write_failed(e.to_string()))
                },
            );
            permit.finish(&result);
            result
        })
        .await
        .map_err(|e| ReadModelError::other(format!("Task join error: {e}")))?
    }

    async fn get(&self, table: &str, key: &str) -> ReadModelResult<Option<Row>> {
        check_ident("table name", table)?;
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let table = table.to_string();
        let key = key.to_string();

        let raw = tokio::task::spawn_blocking(move || -> ReadModelResult<Option<String>> {
            let mut conn = pool.get().map_err(|e| {
                ReadModelError::query_failed(format!("Failed to get connection: {e}"))
            })?;
            let _reading = gate.read(&mut conn);
            let rows: Vec<DataRow> =
                diesel::sql_query(format!("SELECT data FROM {table} WHERE COALESCE(json_type(data, '$._arc_deleted'), '') <> 'true' AND id = ? LIMIT 1"))
                    .bind::<Text, _>(key)
                    .load(&mut *conn)
                    .map_err(|e| ReadModelError::query_failed(e.to_string()))?;
            Ok(rows.into_iter().next().map(|r| r.data))
        })
        .await
        .map_err(|e| ReadModelError::other(format!("Task join error: {e}")))??;

        match raw {
            Some(s) => Ok(Some(parse_data_row(&s)?)),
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
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let table = table.to_string();
        let path = format!("$.{field}");

        // We only support primitive comparisons here. Anything else is a
        // caller bug, not a runtime exception worth tolerating.
        let bind_text: Option<String> = match value {
            serde_json::Value::Null => None,
            serde_json::Value::String(s) => Some(s.clone()),
            serde_json::Value::Number(n) => Some(n.to_string()),
            serde_json::Value::Bool(b) => Some(if *b { "1".into() } else { "0".into() }),
            other => {
                return Err(ReadModelError::query_failed(format!(
                    "find_by only accepts primitive values, got: {other}"
                )))
            }
        };

        let rows = tokio::task::spawn_blocking(move || -> ReadModelResult<Vec<String>> {
            let mut conn = pool.get().map_err(|e| {
                ReadModelError::query_failed(format!("Failed to get connection: {e}"))
            })?;
            let _reading = gate.read(&mut conn);
            let sql = format!("SELECT data FROM {table} WHERE COALESCE(json_type(data, '$._arc_deleted'), '') <> 'true' AND json_extract(data, ?) IS ?");
            let rows: Vec<DataRow> = diesel::sql_query(sql)
                .bind::<Text, _>(path)
                .bind::<Nullable<Text>, _>(bind_text)
                .load(&mut *conn)
                .map_err(|e| ReadModelError::query_failed(e.to_string()))?;
            Ok(rows.into_iter().map(|r| r.data).collect())
        })
        .await
        .map_err(|e| ReadModelError::other(format!("Task join error: {e}")))??;

        rows.iter().map(|r| parse_data_row(r)).collect()
    }

    async fn list(&self, table: &str) -> ReadModelResult<Vec<Row>> {
        check_ident("table name", table)?;
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let table = table.to_string();

        let rows = tokio::task::spawn_blocking(move || -> ReadModelResult<Vec<String>> {
            let mut conn = pool.get().map_err(|e| {
                ReadModelError::query_failed(format!("Failed to get connection: {e}"))
            })?;
            let _reading = gate.read(&mut conn);
            let rows: Vec<DataRow> = diesel::sql_query(format!("SELECT data FROM {table} WHERE COALESCE(json_type(data, '$._arc_deleted'), '') <> 'true'"))
                .load(&mut *conn)
                .map_err(|e| ReadModelError::query_failed(e.to_string()))?;
            Ok(rows.into_iter().map(|r| r.data).collect())
        })
        .await
        .map_err(|e| ReadModelError::other(format!("Task join error: {e}")))??;

        rows.iter().map(|r| parse_data_row(r)).collect()
    }

    async fn collection(
        &self,
        table: &str,
        query: &CollectionQuery,
    ) -> ReadModelResult<CollectionPage> {
        query.validate()?;
        check_ident("table name", table)?;
        let order = match query.order {
            CollectionOrder::Id => "id COLLATE BINARY ASC",
            CollectionOrder::NameAsc => "COALESCE(json_extract(data, '$.name'), '') COLLATE BINARY ASC, id COLLATE BINARY ASC",
            CollectionOrder::NameDesc => "COALESCE(json_extract(data, '$.name'), '') COLLATE BINARY DESC, id COLLATE BINARY ASC",
        };
        let sql = format!("SELECT data FROM {table} WHERE COALESCE(json_type(data, '$._arc_deleted'), '') <> 'true' AND (? = '' OR instr(lower(COALESCE(json_extract(data, '$.name'), '')), ?) > 0) ORDER BY {order} LIMIT ? OFFSET ?");
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let query = query.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = pool
                .get()
                .map_err(|e| ReadModelError::query_failed(e.to_string()))?;
            let _reading = gate.read(&mut conn);
            let rows: Vec<DataRow> = diesel::sql_query(sql)
                .bind::<Text, _>(query.filter.to_ascii_lowercase())
                .bind::<Text, _>(query.filter.to_ascii_lowercase())
                .bind::<BigInt, _>(query.limit as i64 + 1)
                .bind::<BigInt, _>(query.offset as i64)
                .load(&mut *conn)
                .map_err(|e| ReadModelError::query_failed(e.to_string()))?;
            let rows = rows
                .iter()
                .map(|r| parse_data_row(&r.data))
                .collect::<ReadModelResult<Vec<_>>>()?;
            Ok(CollectionPage::from_rows(rows, &query))
        })
        .await
        .map_err(|e| ReadModelError::other(e.to_string()))?
    }

    async fn truncate(&self, table: &str) -> ReadModelResult<()> {
        check_ident("table name", table)?;
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let table = table.to_string();

        tokio::task::spawn_blocking(move || -> ReadModelResult<()> {
            let permit = gate.write(&pool);
            let mut conn = pool.get().map_err(|e| {
                ReadModelError::schema_failed(format!("Failed to get connection: {e}"))
            })?;
            let result = crate::connection::write_transaction(
                &mut conn,
                &permit,
                ReadModelError::schema_failed,
                |conn| {
                    diesel::sql_query(format!("DELETE FROM {table}"))
                        .execute(conn)
                        .map(drop)
                        .map_err(|e| ReadModelError::schema_failed(e.to_string()))
                },
            );
            permit.finish(&result);
            result
        })
        .await
        .map_err(|e| ReadModelError::other(format!("Task join error: {e}")))?
    }
    fn supports_checkpoints(&self) -> bool {
        true
    }

    async fn checkpoint(&self, key: &CheckpointKey) -> ReadModelResult<Option<Checkpoint>> {
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let key = key.clone();
        tokio::task::spawn_blocking(move || -> ReadModelResult<Option<Checkpoint>> {
            let mut conn = pool.get().map_err(|e| {
                ReadModelError::query_failed(format!("Failed to get connection: {e}"))
            })?;
            let _reading = gate.read(&mut conn);
            let rows: Vec<CheckpointRow> = diesel::sql_query(
                "SELECT version, last_sequence FROM projection_checkpoints \
                 WHERE projection = ? AND aggregate_type = ? AND aggregate_id = ?",
            )
            .bind::<Text, _>(&key.projection)
            .bind::<Text, _>(&key.aggregate_type)
            .bind::<Text, _>(&key.aggregate_id)
            .load(&mut *conn)
            .map_err(|e| checkpoint_error(e, ReadModelError::query_failed))?;
            Ok(rows.into_iter().next().map(|row| Checkpoint {
                version: row.version,
                last_sequence: row.last_sequence,
            }))
        })
        .await
        .map_err(|e| ReadModelError::other(format!("Task join error: {e}")))?
    }

    async fn checkpoint_versions(&self, projection: &str) -> ReadModelResult<Option<(i64, i64)>> {
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let projection = projection.to_string();
        tokio::task::spawn_blocking(move || -> ReadModelResult<Option<(i64, i64)>> {
            let mut conn = pool.get().map_err(|e| {
                ReadModelError::query_failed(format!("Failed to get connection: {e}"))
            })?;
            let _reading = gate.read(&mut conn);
            Ok(load_version_range(&mut conn, &projection)?.versions())
        })
        .await
        .map_err(|e| ReadModelError::other(format!("Task join error: {e}")))?
    }

    async fn projection_checkpoints(
        &self,
        projection: &str,
    ) -> ReadModelResult<ProjectionCheckpoints> {
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let projection = projection.to_string();
        tokio::task::spawn_blocking(move || -> ReadModelResult<ProjectionCheckpoints> {
            let mut conn = pool.get().map_err(|e| {
                ReadModelError::query_failed(format!("Failed to get connection: {e}"))
            })?;
            let _reading = gate.read(&mut conn);
            load_projection_checkpoints(&mut conn, &projection)
        })
        .await
        .map_err(|e| ReadModelError::other(format!("Task join error: {e}")))?
    }

    /// One `spawn_blocking` closure: the write slot, then one `BEGIN
    /// IMMEDIATE` transaction for the reset, the checkpoints and the row
    /// operations; the permit is released on the same thread.
    async fn commit_batch(&self, mut batch: ReadModelBatch) -> ReadModelResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        batch.validate()?;
        if let Some(reset) = &batch.reset {
            check_ident("table name", &reset.table)?;
        }
        let ops = prepare_ops(std::mem::take(&mut batch.ops))?;
        let pool = self.pool.clone();
        let gate = self.gate.clone();

        tokio::task::spawn_blocking(move || -> ReadModelResult<()> {
            let permit = gate.write(&pool);
            let mut conn = pool.get().map_err(|e| {
                ReadModelError::write_failed(format!("Failed to get connection: {e}"))
            })?;
            let result = crate::connection::write_transaction(
                &mut conn,
                &permit,
                ReadModelError::write_failed,
                |conn| {
                    apply_checkpoints(conn, &batch)?;
                    ops.iter().try_for_each(|op| run_op(conn, op))
                },
            );
            permit.finish(&result);
            result
        })
        .await
        .map_err(|e| ReadModelError::other(format!("Task join error: {e}")))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    async fn setup() -> SqliteReadModelStore {
        let manager = ConnectionManager::<SqliteConnection>::new(":memory:");
        let pool = Pool::builder().max_size(1).build(manager).expect("pool");
        let mut conn = pool.get().expect("conn");
        crate::test_support::migrate(&mut conn);
        drop(conn);
        SqliteReadModelStore::with_pool(pool)
    }

    fn user_row(id: &str, name: &str, email: &str, version: i64) -> Row {
        json!({
            "id": id,
            "name": name,
            "email": email,
            "password_hash": "$argon2id$v=19$m=19456,t=2,p=1$x$y",
            "version": version,
        })
    }

    #[tokio::test]
    async fn tombstones_are_hidden_before_pagination_and_reject_stale_rows() {
        let store = setup().await;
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
    async fn commit_batch_is_all_or_nothing_and_names_a_missing_migration() {
        use arc_core::read_model_store::{CheckpointWrite, ProjectionReset, ResetCondition, RowOp};
        let store = setup().await;
        let key = CheckpointKey::new("P", "User", "u1");
        let write = |expected, last_sequence| CheckpointWrite {
            key: key.clone(),
            expected,
            next: Checkpoint {
                version: 1,
                last_sequence,
            },
        };
        store
            .commit_batch(ReadModelBatch {
                checkpoints: vec![write(None, 1)],
                ops: vec![RowOp::Upsert(Upsert::new(
                    "users_view",
                    "u1",
                    user_row("u1", "Alice", "a@b.c", 1),
                ))],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            store.checkpoint(&key).await.unwrap(),
            Some(Checkpoint {
                version: 1,
                last_sequence: 1
            })
        );
        assert_eq!(store.checkpoint_versions("P").await.unwrap(), Some((1, 1)));
        assert_eq!(store.checkpoint_versions("Q").await.unwrap(), None);

        // A stale compare-and-set rolls back the row written before it.
        let error = store
            .commit_batch(ReadModelBatch {
                checkpoints: vec![write(None, 2)],
                ops: vec![RowOp::Upsert(Upsert::new(
                    "users_view",
                    "u1",
                    user_row("u1", "Bob", "a@b.c", 2),
                ))],
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(error.is_conflict(), "{error:?}");
        assert_eq!(
            store.get("users_view", "u1").await.unwrap().unwrap()["name"],
            "Alice"
        );

        // Aggregate rows but no marker (a live write after a failed first
        // rebuild): a startup reset proceeds and writes the marker.
        let reset = ProjectionReset {
            projection: "P".into(),
            table: "users_view".into(),
            version: 1,
            condition: ResetCondition::UnlessBuilt,
        };
        store
            .commit_batch(ReadModelBatch {
                reset: Some(reset.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(store.list("users_view").await.unwrap().is_empty());
        assert_eq!(store.checkpoint(&key).await.unwrap(), None);
        let marker = CheckpointKey::projection_marker("P");
        assert_eq!(
            store.checkpoint(&marker).await.unwrap(),
            Some(Checkpoint {
                version: 1,
                last_sequence: 0
            })
        );
        assert_eq!(store.checkpoint_versions("P").await.unwrap(), None);

        // Built at its version: a second startup reset is refused.
        let error = store
            .commit_batch(ReadModelBatch {
                reset: Some(reset.clone()),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(error.is_conflict());
        store
            .commit_batch(ReadModelBatch {
                reset: Some(ProjectionReset {
                    version: 2,
                    condition: ResetCondition::Always,
                    ..reset
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            store.projection_checkpoints("P").await.unwrap().built,
            Some(2)
        );

        let mut conn = store.pool.get().unwrap();
        diesel::sql_query("DROP TABLE projection_checkpoints")
            .execute(&mut *conn)
            .unwrap();
        drop(conn);
        let error = store.checkpoint_versions("P").await.unwrap_err();
        assert!(
            matches!(&error, ReadModelError::SchemaFailed { message } if message == MISSING_CHECKPOINTS_TABLE),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn test_upsert_inserts_then_reads() {
        let store = setup().await;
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
    async fn test_upsert_advances_on_higher_version() {
        let store = setup().await;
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
                "u1",
                user_row("u1", "Alice2", "a@b.c", 2),
            ))
            .await
            .unwrap();

        let got = store.get("users_view", "u1").await.unwrap().unwrap();
        assert_eq!(got["name"], "Alice2");
        assert_eq!(got["version"], 2);
    }

    #[tokio::test]
    async fn test_upsert_idempotent_on_lower_or_equal_version() {
        // Replay must not regress newer state.
        let store = setup().await;
        store
            .upsert(Upsert::new(
                "users_view",
                "u1",
                user_row("u1", "Alice2", "a@b.c", 2),
            ))
            .await
            .unwrap();

        // Same version: SQLite ON CONFLICT WHERE clause filters this out.
        store
            .upsert(Upsert::new(
                "users_view",
                "u1",
                user_row("u1", "Should not stick", "a@b.c", 2),
            ))
            .await
            .unwrap();
        // Lower version: same.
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
    async fn test_find_by_email_uses_index() {
        let store = setup().await;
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
    async fn test_delete_and_truncate() {
        let store = setup().await;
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
    async fn test_email_unique_constraint_rejects_collision() {
        // Pinned: the migration's UNIQUE INDEX on json_extract(data,'$.email')
        // protects login-by-email from ambiguity. Two rows with the same email
        // must not coexist.
        let store = setup().await;
        store
            .upsert(Upsert::new(
                "users_view",
                "u1",
                user_row("u1", "Alice", "x@y.z", 1),
            ))
            .await
            .unwrap();
        let err = store
            .upsert(Upsert::new(
                "users_view",
                "u2",
                user_row("u2", "Bob", "x@y.z", 1),
            ))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ReadModelError::WriteFailed { ref message } if message.contains("UNIQUE")),
            "expected UNIQUE constraint violation, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_table_name_validation_rejects_injection() {
        let store = setup().await;
        let err = store
            .get("users_view; DROP TABLE users_view", "u1")
            .await
            .unwrap_err();
        assert!(
            matches!(err, ReadModelError::Other { ref message } if message.contains("table name")),
            "expected identifier rejection, got {err:?}"
        );
    }
    #[tokio::test]

    async fn bounded_collection_regression() {
        let store = setup().await;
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

    #[tokio::test]
    async fn collection_does_not_load_or_decode_rows_beyond_lookahead() {
        let store = setup().await;
        let mut conn = store.pool.get().unwrap();
        // Separate table allows malformed JSON as a sentinel beyond the window.
        diesel::sql_query("CREATE TABLE bounded_probe (id TEXT PRIMARY KEY, data TEXT)")
            .execute(&mut *conn)
            .unwrap();
        for (id, data) in [
            ("a", r#"{"name":"a"}"#),
            ("b", r#"{"name":"b"}"#),
            ("z", "invalid-json"),
        ] {
            diesel::sql_query("INSERT INTO bounded_probe VALUES (?, ?)")
                .bind::<Text, _>(id)
                .bind::<Text, _>(data)
                .execute(&mut *conn)
                .unwrap();
        }
        drop(conn);
        let page = store
            .collection("bounded_probe", &CollectionQuery::new(1, 0).unwrap())
            .await
            .unwrap();
        assert_eq!(page.rows.len(), 1);
        assert!(page.has_next);
    }
}

#[cfg(test)]
mod connection_tests {
    #[tokio::test]
    async fn read_model_pool_configures_initial_and_replacement_connections() {
        let path = std::env::temp_dir().join(format!("arc-pool-{}.db", uuid::Uuid::new_v4()));
        let store = super::SqliteReadModelStore::new(path.to_str().unwrap())
            .await
            .unwrap();
        crate::connection::assert_timeout_on_replacement(&store.pool);
        assert!(!store.pool.test_on_check_out());
        drop(store);
        std::fs::remove_file(path).unwrap();
    }
}
