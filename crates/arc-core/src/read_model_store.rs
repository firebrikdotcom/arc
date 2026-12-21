//! # Read Model Store
//!
//! Backend-agnostic persistence layer for projection read models.
//!
//! The [`ReadModelStore`] trait abstracts over storage backends (SQLite, Postgres,
//! dqlite, in-memory) using a *typed* operation surface. Earlier iterations
//! exposed `execute(sql, params)` and `query(sql, params)`, which leaked the
//! SQL dialect of whichever backend was wired in — projectors written against
//! the SQLite store would silently bind to SQLite syntax. The current trait
//! describes intent (upsert this row keyed by id, find rows where field=value)
//! and lets each backend translate to its own dialect.
//!
//! ## Operations
//!
//! - [`upsert`](ReadModelStore::upsert) — version-gated insert-or-replace by
//!   primary key. The gate (`existing.version < incoming.version`) makes
//!   projectors idempotent under duplicate or out-of-order delivery.
//! - [`delete`](ReadModelStore::delete) — remove a row by primary key.
//! - [`get`](ReadModelStore::get) — fetch one row by primary key.
//! - [`find_by`](ReadModelStore::find_by) — fetch rows where a single field
//!   equals a value (covers email lookups, secondary index reads).
//! - [`list`](ReadModelStore::list) — explicit internal all-rows read.
//! - [`collection`](ReadModelStore::collection) — validated, bounded collection page.
//! - [`truncate`](ReadModelStore::truncate) — wipe a table during projection
//!   rebuild.
//!
//! ## Implementations
//!
//! - [`InMemoryReadModelStore`] — built-in, for testing and ephemeral state.
//! - `SqliteReadModelStore` (in `arc-es-sqlite`) — production SQLite.
//! - Postgres / dqlite backends — planned.

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Mutex;
use thiserror::Error;

/// A row stored or returned by a read model query, represented as a JSON object.
pub type Row = serde_json::Value;

/// Errors from read model store operations.
#[derive(Debug, Error)]
pub enum ReadModelError {
    /// Write operation failed.
    #[error("Read model write failed: {message}")]
    WriteFailed { message: String },

    /// Query operation failed.
    #[error("Read model query failed: {message}")]
    QueryFailed { message: String },

    /// Schema or truncate operation failed.
    #[error("Read model schema operation failed: {message}")]
    SchemaFailed { message: String },

    /// Other error.
    #[error("Read model error: {message}")]
    Other { message: String },

    /// A checkpoint compare-and-set or a reset condition did not hold.
    /// Nothing was written.
    #[error("Read model conflict: {message}")]
    Conflict { message: String },

    /// The store does not implement the requested optional operation.
    #[error("Read model operation is not supported: {operation}")]
    Unsupported { operation: String },
}

impl ReadModelError {
    pub fn write_failed(message: impl Into<String>) -> Self {
        ReadModelError::WriteFailed {
            message: message.into(),
        }
    }

    pub fn query_failed(message: impl Into<String>) -> Self {
        ReadModelError::QueryFailed {
            message: message.into(),
        }
    }

    pub fn schema_failed(message: impl Into<String>) -> Self {
        ReadModelError::SchemaFailed {
            message: message.into(),
        }
    }

    pub fn other(message: impl Into<String>) -> Self {
        ReadModelError::Other {
            message: message.into(),
        }
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        ReadModelError::Conflict {
            message: message.into(),
        }
    }

    pub fn unsupported(operation: impl Into<String>) -> Self {
        ReadModelError::Unsupported {
            operation: operation.into(),
        }
    }

    /// True for [`ReadModelError::Conflict`].
    pub fn is_conflict(&self) -> bool {
        matches!(self, ReadModelError::Conflict { .. })
    }
}

/// Identity of one checkpoint row: a projection's progress through one
/// aggregate stream.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CheckpointKey {
    pub projection: String,
    pub aggregate_type: String,
    pub aggregate_id: String,
}

impl CheckpointKey {
    pub fn new(
        projection: impl Into<String>,
        aggregate_type: impl Into<String>,
        aggregate_id: impl Into<String>,
    ) -> Self {
        Self {
            projection: projection.into(),
            aggregate_type: aggregate_type.into(),
            aggregate_id: aggregate_id.into(),
        }
    }

    /// The reserved projection-level marker row of `projection`: an empty
    /// `aggregate_type` and an empty `aggregate_id`
    /// ([`PROJECTION_MARKER_AGGREGATE`]). Only a reset writes it, at the
    /// projector version it rebuilt with and `last_sequence = 0`; it records
    /// that the projection was built, even when no aggregate has a handled
    /// event yet. It is never a per-aggregate checkpoint.
    pub fn projection_marker(projection: impl Into<String>) -> Self {
        Self::new(
            projection,
            PROJECTION_MARKER_AGGREGATE,
            PROJECTION_MARKER_AGGREGATE,
        )
    }

    /// True for the reserved marker key. Any key with an empty
    /// `aggregate_type` is reserved: no aggregate checkpoint may use one.
    pub fn is_projection_marker(&self) -> bool {
        self.aggregate_type == PROJECTION_MARKER_AGGREGATE
    }
}

/// `aggregate_type` and `aggregate_id` of the projection-level marker row in
/// `projection_checkpoints`. Arc aggregates always have a non-empty type, and
/// [`ReadModelBatch::validate`] rejects aggregate checkpoints with an empty
/// one, so the marker never collides with a real aggregate. Backends exclude
/// rows with an empty `aggregate_type` from
/// [`ReadModelStore::checkpoint_versions`] and from the catch-up read.
pub const PROJECTION_MARKER_AGGREGATE: &str = "";

/// Every handled event of the aggregate with `sequence <= last_sequence` has
/// been applied, by a projector at `version`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Checkpoint {
    pub version: i64,
    pub last_sequence: i64,
}

/// Compare-and-set of one checkpoint row. `expected: None` means "no row".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointWrite {
    pub key: CheckpointKey,
    pub expected: Option<Checkpoint>,
    pub next: Checkpoint,
}

/// What a reset condition is evaluated against: the projection's marker
/// version and the `(MIN(version), MAX(version))` over its aggregate
/// checkpoint rows (the marker excluded).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ProjectionCheckpoints {
    /// Version of the reserved marker row; `None` when the projection was
    /// never reset (rebuilt).
    pub built: Option<i64>,
    /// Version range over the aggregate rows; `None` when there are none.
    pub versions: Option<(i64, i64)>,
}

impl ProjectionCheckpoints {
    /// The newest version any row of the projection carries, marker included.
    pub fn newest(&self) -> Option<i64> {
        match (self.built, self.versions.map(|(_, max)| max)) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }

    /// True when some row was written by a projector newer than `version`.
    pub fn is_ahead_of(&self, version: i64) -> bool {
        self.newest().is_some_and(|newest| newest > version)
    }
}

/// When a [`ProjectionReset`] may proceed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetCondition {
    /// Forced rebuild (`rebuild_all`, `rebuild_projection`).
    Always,
    /// Startup rebuild at the reset's version `V`. Decided from the marker:
    /// no marker or a marker older than `V` proceeds; a marker at `V`
    /// proceeds only when some aggregate row is older than `V` (rows an older
    /// projector wrote after the rebuild, during a rolling deploy). Any row
    /// or marker newer than `V` refuses it: a newer projector owns the
    /// projection, and an older one must not overwrite it.
    UnlessBuilt,
}

impl ResetCondition {
    /// Whether a reset at `version` may proceed over `state`.
    pub fn holds(&self, version: i64, state: ProjectionCheckpoints) -> bool {
        match self {
            ResetCondition::Always => true,
            ResetCondition::UnlessBuilt => {
                if state.is_ahead_of(version) {
                    return false;
                }
                match state.built {
                    Some(built) if built >= version => {
                        state.versions.is_some_and(|(min, _)| min < version)
                    }
                    _ => true,
                }
            }
        }
    }
}

/// Delete a projection's checkpoints and every row of its table, first in a
/// batch, and write its marker row at `version`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionReset {
    pub projection: String,
    pub table: String,
    /// The projector version the rebuild runs with; the marker records it.
    pub version: i64,
    pub condition: ResetCondition,
}

/// One staged read-model row operation.
#[derive(Debug, Clone)]
pub enum RowOp {
    Upsert(Upsert),
    Delete { table: String, key: String },
    Truncate { table: String },
}

/// Everything one transaction commits, all or nothing.
#[derive(Debug, Clone, Default)]
pub struct ReadModelBatch {
    pub reset: Option<ProjectionReset>,
    pub checkpoints: Vec<CheckpointWrite>,
    pub ops: Vec<RowOp>,
}

impl ReadModelBatch {
    /// True when committing the batch would change nothing.
    pub fn is_empty(&self) -> bool {
        self.reset.is_none() && self.checkpoints.is_empty() && self.ops.is_empty()
    }

    /// Checks every backend applies before it writes: each checkpoint write
    /// must move `last_sequence` forward (and start at 1 or above).
    /// Aggregate checkpoint keys must have a non-empty `aggregate_type`: the
    /// empty one is the projection marker, which only a reset writes.
    pub fn validate(&self) -> ReadModelResult<()> {
        for write in &self.checkpoints {
            if write.key.is_projection_marker() {
                return Err(ReadModelError::write_failed(format!(
                    "checkpoint for projection '{}' has an empty aggregate_type, which is reserved for the projection marker",
                    write.key.projection
                )));
            }
            let floor = write.expected.map_or(0, |cp| cp.last_sequence);
            if write.next.last_sequence <= floor {
                return Err(ReadModelError::write_failed(format!(
                    "checkpoint for {}/{}/{} must advance past {floor}, got {}",
                    write.key.projection,
                    write.key.aggregate_type,
                    write.key.aggregate_id,
                    write.next.last_sequence
                )));
            }
        }
        Ok(())
    }

    /// Checkpoint writes in key order, the order backends apply them in.
    pub fn sorted_checkpoints(&self) -> Vec<&CheckpointWrite> {
        let mut writes: Vec<&CheckpointWrite> = self.checkpoints.iter().collect();
        writes.sort_by(|a, b| a.key.cmp(&b.key));
        writes
    }
}

/// Result type for read model store operations.
pub type ReadModelResult<T> = Result<T, ReadModelError>;

/// Validated collection window. SQL backends apply filtering and ordering before
/// LIMIT/OFFSET; at most `limit + 1` rows are fetched to discover the next page.
#[derive(Debug, Clone)]
pub struct CollectionQuery {
    pub limit: u64,
    pub offset: u64,
    pub filter: String,
    pub order: CollectionOrder,
}

#[derive(Debug, Clone, Copy)]
pub enum CollectionOrder {
    Id,
    NameAsc,
    NameDesc,
}

impl CollectionQuery {
    pub const MAX_LIMIT: u64 = 100;
    pub const MAX_OFFSET: u64 = 1_000_000;
    pub fn new(limit: u64, offset: u64) -> ReadModelResult<Self> {
        let query = Self {
            limit,
            offset,
            filter: String::new(),
            order: CollectionOrder::Id,
        };
        query.validate()?;
        Ok(query)
    }
    pub fn for_page(page: u64, limit: u64) -> ReadModelResult<Self> {
        let offset = page
            .max(1)
            .checked_sub(1)
            .and_then(|p| p.checked_mul(limit))
            .ok_or_else(|| ReadModelError::query_failed("page overflow"))?;
        Self::new(limit, offset)
    }
    pub fn validate(&self) -> ReadModelResult<()> {
        if self.limit == 0
            || self.limit > Self::MAX_LIMIT
            || self.offset > Self::MAX_OFFSET
            || self.filter.len() > 1024
            || self.filter.contains('\0')
        {
            return Err(ReadModelError::query_failed(
                "invalid collection window or filter",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct CollectionPage<T = Row> {
    pub rows: Vec<T>,
    pub has_next: bool,
}
impl<T> CollectionPage<T> {
    pub fn from_rows(mut rows: Vec<T>, query: &CollectionQuery) -> Self {
        let has_next = rows.len() > query.limit as usize
            && query
                .offset
                .checked_add(query.limit)
                .is_some_and(|next| next <= CollectionQuery::MAX_OFFSET);
        rows.truncate(query.limit as usize);
        Self { rows, has_next }
    }
}

/// Version-gated upsert command.
///
/// `version` is compared against the existing row's `version` column (if any).
/// The store writes only when the row is absent or the existing version is
/// strictly less than this value. That makes projectors idempotent: replaying
/// the same event sequence twice — or receiving the same event twice through
/// at-least-once delivery — converges to the same final state.
#[derive(Debug, Clone)]
pub struct Upsert {
    /// Logical table / collection name (e.g. `"users_view"`).
    pub table: String,
    /// Primary key value (string-typed; backends serialize as needed).
    pub key: String,
    /// Full row payload as a JSON object. Must include the primary key field
    /// and a `version` field so the store can apply the version gate.
    pub row: Row,
}

impl Upsert {
    pub fn new(table: impl Into<String>, key: impl Into<String>, row: Row) -> Self {
        Self {
            table: table.into(),
            key: key.into(),
            row,
        }
    }
}

/// Backend-agnostic storage for projection read models.
///
/// Implementations must be `Send + Sync`. Multiple projectors may share a
/// store instance (different tables in the same database). Interior
/// mutability (connection pools, `Mutex`, etc.) is expected.
#[async_trait]
/// Framework deletion tombstones use the reserved boolean `_arc_deleted: true`.
/// Implementations retain them for upsert version checks and exclude them from
/// get/find/list/collection reads, applying exclusion before pagination.
pub trait ReadModelStore: Send + Sync {
    /// Insert or update a row, version-gated.
    ///
    /// Writes only if no row exists with the given key, or the existing row's
    /// `version` is strictly less than the incoming row's `version`. Returns
    /// `Ok(())` whether or not the gate let the write through — the caller
    /// (projector) does not need to distinguish "applied" from "skipped as
    /// stale", which matters for replay semantics.
    async fn upsert(&self, op: Upsert) -> ReadModelResult<()>;

    /// Delete a row by primary key. No-op if missing.
    async fn delete(&self, table: &str, key: &str) -> ReadModelResult<()>;

    /// Fetch a single row by primary key.
    async fn get(&self, table: &str, key: &str) -> ReadModelResult<Option<Row>>;

    /// Fetch all rows where `field` equals `value`. Used for secondary-index
    /// lookups such as login-by-email. Backends may or may not have an index
    /// on the field — the trait carries no guarantee.
    async fn find_by(
        &self,
        table: &str,
        field: &str,
        value: &serde_json::Value,
    ) -> ReadModelResult<Vec<Row>>;

    /// Fetch every row in a table. Use `collection` for public collection endpoints.
    async fn list(&self, table: &str) -> ReadModelResult<Vec<Row>>;

    /// Fetch a bounded, deterministic collection window. No load-all fallback.
    async fn collection(
        &self,
        table: &str,
        query: &CollectionQuery,
    ) -> ReadModelResult<CollectionPage>;

    /// Wipe a table. Used during projection rebuild before replay.
    async fn truncate(&self, table: &str) -> ReadModelResult<()>;

    /// True when the store implements [`checkpoint`](Self::checkpoint),
    /// [`checkpoint_versions`](Self::checkpoint_versions) and
    /// [`commit_batch`](Self::commit_batch). Projections over a store that
    /// returns `false` keep the clear-and-replay behaviour.
    fn supports_checkpoints(&self) -> bool {
        false
    }

    /// Read one checkpoint row.
    async fn checkpoint(&self, key: &CheckpointKey) -> ReadModelResult<Option<Checkpoint>> {
        let _ = key;
        Err(ReadModelError::unsupported("checkpoint"))
    }

    /// `(MIN(version), MAX(version))` over the projection's aggregate
    /// checkpoint rows, the projection marker excluded; `None` when it has no
    /// aggregate rows.
    async fn checkpoint_versions(&self, projection: &str) -> ReadModelResult<Option<(i64, i64)>> {
        let _ = projection;
        Err(ReadModelError::unsupported("checkpoint_versions"))
    }

    /// The projection's marker version and aggregate version range, the
    /// state a [`ResetCondition`] is evaluated against. Two reads; the
    /// backend re-evaluates the condition inside `commit_batch`.
    async fn projection_checkpoints(
        &self,
        projection: &str,
    ) -> ReadModelResult<ProjectionCheckpoints> {
        let built = self
            .checkpoint(&CheckpointKey::projection_marker(projection))
            .await?
            .map(|marker| marker.version);
        let versions = self.checkpoint_versions(projection).await?;
        Ok(ProjectionCheckpoints { built, versions })
    }

    /// Apply a batch in one database transaction, in this order:
    ///
    /// 1. `reset`: evaluate `condition` against the projection's marker and
    ///    aggregate rows ([`ReadModelError::Conflict`] if it does not hold),
    ///    then delete the projection's checkpoints (marker included) and every
    ///    row of its table, and insert the marker at `reset.version` with
    ///    `last_sequence = 0`;
    /// 2. `checkpoints`, sorted by key: `expected: None` inserts and does
    ///    nothing on an existing row; `expected: Some(e)` updates only a row
    ///    still equal to `e`. A write that changes no row is a `Conflict`;
    /// 3. `ops` in order, with the same SQL and version gate as the single-row
    ///    methods.
    ///
    /// Any error rolls everything back. An empty batch is a no-op. A checkpoint
    /// write that does not move `last_sequence` forward is rejected
    /// ([`ReadModelBatch::validate`]).
    async fn commit_batch(&self, batch: ReadModelBatch) -> ReadModelResult<()> {
        let _ = batch;
        Err(ReadModelError::unsupported("commit_batch"))
    }
}

/// In-memory read model store for testing.
///
/// Stores rows keyed by primary key in a per-table `HashMap`. Implements the
/// version gate exactly the way SQLite does, so tests written against this
/// store exercise the same idempotency semantics as production.
///
/// Checkpoints live beside the tables and are not durable: a new store
/// instance has none, so its projections are rebuilt on the first sync.
pub struct InMemoryReadModelStore {
    tables: Mutex<HashMap<String, HashMap<String, Row>>>,
    /// Always locked after `tables` when both are held.
    checkpoints: Mutex<HashMap<CheckpointKey, Checkpoint>>,
}

impl InMemoryReadModelStore {
    pub fn new() -> Self {
        Self {
            tables: Mutex::new(HashMap::new()),
            checkpoints: Mutex::new(HashMap::new()),
        }
    }

    /// Every aggregate checkpoint row of a projection, the marker excluded
    /// (test helper).
    pub fn checkpoints_of(&self, projection: &str) -> Vec<(CheckpointKey, Checkpoint)> {
        let mut rows: Vec<_> = self
            .checkpoints
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.projection == projection && !key.is_projection_marker())
            .map(|(key, cp)| (key.clone(), *cp))
            .collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    /// Write a checkpoint row directly (test helper).
    pub fn set_checkpoint(&self, key: CheckpointKey, checkpoint: Checkpoint) {
        self.checkpoints.lock().unwrap().insert(key, checkpoint);
    }

    /// Get all rows in a table (test helper).
    pub fn get_rows(&self, table: &str) -> Vec<Row> {
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Total row count across all tables (test helper).
    pub fn total_rows(&self) -> usize {
        self.tables.lock().unwrap().values().map(|m| m.len()).sum()
    }
}

impl Default for InMemoryReadModelStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Reserved framework tombstone: retained for version comparisons, hidden from reads.
fn is_tombstone(row: &Row) -> bool {
    row.get("_arc_deleted").and_then(serde_json::Value::as_bool) == Some(true)
}

fn row_version(row: &Row) -> i64 {
    row.get("version").and_then(|v| v.as_i64()).unwrap_or(0)
}

fn gated_upsert(tables: &mut HashMap<String, HashMap<String, Row>>, op: Upsert) {
    let table = tables.entry(op.table).or_default();
    let incoming_version = row_version(&op.row);
    let should_write = match table.get(&op.key) {
        Some(existing) => row_version(existing) < incoming_version,
        None => true,
    };
    if should_write {
        table.insert(op.key, op.row);
    }
}

fn checkpoint_versions_in(
    checkpoints: &HashMap<CheckpointKey, Checkpoint>,
    projection: &str,
) -> Option<(i64, i64)> {
    checkpoints
        .iter()
        .filter(|(key, _)| key.projection == projection && !key.is_projection_marker())
        .fold(None, |acc, (_, cp)| match acc {
            None => Some((cp.version, cp.version)),
            Some((min, max)) => Some((min.min(cp.version), max.max(cp.version))),
        })
}

fn projection_checkpoints_in(
    checkpoints: &HashMap<CheckpointKey, Checkpoint>,
    projection: &str,
) -> ProjectionCheckpoints {
    ProjectionCheckpoints {
        built: checkpoints
            .get(&CheckpointKey::projection_marker(projection))
            .map(|marker| marker.version),
        versions: checkpoint_versions_in(checkpoints, projection),
    }
}

/// The marker row a reset writes.
fn marker_checkpoint(version: i64) -> Checkpoint {
    Checkpoint {
        version,
        last_sequence: 0,
    }
}

/// The conflict a reset whose condition does not hold returns.
pub fn reset_conflict(projection: &str) -> ReadModelError {
    ReadModelError::conflict(format!(
        "projection '{projection}' is already built at its current version or a newer one"
    ))
}

#[async_trait]
impl ReadModelStore for InMemoryReadModelStore {
    async fn upsert(&self, op: Upsert) -> ReadModelResult<()> {
        gated_upsert(&mut self.tables.lock().unwrap(), op);
        Ok(())
    }

    async fn delete(&self, table: &str, key: &str) -> ReadModelResult<()> {
        if let Some(t) = self.tables.lock().unwrap().get_mut(table) {
            t.remove(key);
        }
        Ok(())
    }

    async fn get(&self, table: &str, key: &str) -> ReadModelResult<Option<Row>> {
        Ok(self
            .tables
            .lock()
            .unwrap()
            .get(table)
            .and_then(|t| t.get(key).filter(|row| !is_tombstone(row)).cloned()))
    }

    async fn find_by(
        &self,
        table: &str,
        field: &str,
        value: &serde_json::Value,
    ) -> ReadModelResult<Vec<Row>> {
        Ok(self
            .tables
            .lock()
            .unwrap()
            .get(table)
            .map(|t| {
                t.values()
                    .filter(|row| !is_tombstone(row) && row.get(field) == Some(value))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn list(&self, table: &str) -> ReadModelResult<Vec<Row>> {
        Ok(self
            .get_rows(table)
            .into_iter()
            .filter(|row| !is_tombstone(row))
            .collect())
    }

    async fn collection(
        &self,
        table: &str,
        query: &CollectionQuery,
    ) -> ReadModelResult<CollectionPage> {
        query.validate()?;
        let tables = self.tables.lock().unwrap();
        let needle = query.filter.to_ascii_lowercase();
        let mut rows: Vec<_> = tables
            .get(table)
            .into_iter()
            .flat_map(|t| t.iter())
            .filter(|(_, row)| !is_tombstone(row))
            .filter(|(_, row)| {
                needle.is_empty()
                    || row["name"]
                        .as_str()
                        .unwrap_or("")
                        .to_ascii_lowercase()
                        .contains(&needle)
            })
            .collect();
        rows.sort_by(|(aid, a), (bid, b)| {
            let names = a["name"]
                .as_str()
                .unwrap_or("")
                .cmp(b["name"].as_str().unwrap_or(""));
            match query.order {
                CollectionOrder::Id => aid.cmp(bid),
                CollectionOrder::NameAsc => names.then(aid.cmp(bid)),
                CollectionOrder::NameDesc => names.reverse().then(aid.cmp(bid)),
            }
        });
        Ok(CollectionPage::from_rows(
            rows.into_iter()
                .skip(query.offset as usize)
                .take(query.limit as usize + 1)
                .map(|(_, row)| row.clone())
                .collect(),
            query,
        ))
    }

    async fn truncate(&self, table: &str) -> ReadModelResult<()> {
        self.tables.lock().unwrap().remove(table);
        Ok(())
    }

    fn supports_checkpoints(&self) -> bool {
        true
    }

    async fn checkpoint(&self, key: &CheckpointKey) -> ReadModelResult<Option<Checkpoint>> {
        Ok(self.checkpoints.lock().unwrap().get(key).copied())
    }

    async fn checkpoint_versions(&self, projection: &str) -> ReadModelResult<Option<(i64, i64)>> {
        Ok(checkpoint_versions_in(
            &self.checkpoints.lock().unwrap(),
            projection,
        ))
    }

    async fn projection_checkpoints(
        &self,
        projection: &str,
    ) -> ReadModelResult<ProjectionCheckpoints> {
        Ok(projection_checkpoints_in(
            &self.checkpoints.lock().unwrap(),
            projection,
        ))
    }

    async fn commit_batch(&self, batch: ReadModelBatch) -> ReadModelResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        batch.validate()?;
        let mut tables = self.tables.lock().unwrap();
        let mut checkpoints = self.checkpoints.lock().unwrap();

        // Check the reset condition and every compare-and-set against the
        // state the batch would see, before anything is applied.
        if let Some(reset) = &batch.reset {
            if !reset.condition.holds(
                reset.version,
                projection_checkpoints_in(&checkpoints, &reset.projection),
            ) {
                return Err(reset_conflict(&reset.projection));
            }
        }
        let reset_projection = batch.reset.as_ref().map(|r| r.projection.as_str());
        let mut staged: HashMap<CheckpointKey, Checkpoint> = HashMap::new();
        for write in batch.sorted_checkpoints() {
            let current = match staged.get(&write.key) {
                Some(cp) => Some(*cp),
                None if reset_projection == Some(write.key.projection.as_str()) => None,
                None => checkpoints.get(&write.key).copied(),
            };
            let applies = match write.expected {
                None => current.is_none(),
                Some(expected) => current == Some(expected),
            };
            if !applies {
                return Err(ReadModelError::conflict(format!(
                    "checkpoint {}/{}/{} changed concurrently",
                    write.key.projection, write.key.aggregate_type, write.key.aggregate_id
                )));
            }
            staged.insert(write.key.clone(), write.next);
        }

        if let Some(reset) = &batch.reset {
            checkpoints.retain(|key, _| key.projection != reset.projection);
            checkpoints.insert(
                CheckpointKey::projection_marker(&reset.projection),
                marker_checkpoint(reset.version),
            );
            tables.remove(&reset.table);
        }
        checkpoints.extend(staged);
        for op in batch.ops {
            match op {
                RowOp::Upsert(upsert) => gated_upsert(&mut tables, upsert),
                RowOp::Delete { table, key } => {
                    if let Some(rows) = tables.get_mut(&table) {
                        rows.remove(&key);
                    }
                }
                RowOp::Truncate { table } => {
                    tables.remove(&table);
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// ReadModelTransaction — staged writes committed by one `commit_batch`
// ---------------------------------------------------------------------------

/// Rows staged for one table. `None` is a staged delete.
#[derive(Default)]
struct TableOverlay {
    truncated: bool,
    rows: HashMap<String, Option<Row>>,
}

#[derive(Default)]
struct Staged {
    reset: Option<ProjectionReset>,
    checkpoints: std::collections::BTreeMap<CheckpointKey, CheckpointWrite>,
    ops: Vec<RowOp>,
    tables: HashMap<String, TableOverlay>,
}

/// What a read of one key sees in the overlay.
enum Staging {
    /// Nothing staged for the key: read the base store.
    Base,
    /// The table was reset or truncated, or the key deleted.
    Absent,
    /// A staged row, possibly a tombstone.
    Row(Row),
}

impl Staged {
    fn lookup(&self, table: &str, key: &str) -> Staging {
        match self.tables.get(table) {
            Some(overlay) => match overlay.rows.get(key) {
                Some(Some(row)) => Staging::Row(row.clone()),
                Some(None) => Staging::Absent,
                None if overlay.truncated => Staging::Absent,
                None => Staging::Base,
            },
            None => Staging::Base,
        }
    }

    fn table_cleared(&self, table: &str) -> bool {
        self.tables
            .get(table)
            .is_some_and(|overlay| overlay.truncated)
    }
}

/// The key of a row returned by a base read, taken from its `id` field.
fn row_key(row: &Row) -> Option<String> {
    match row.get("id")? {
        serde_json::Value::String(id) => Some(id.clone()),
        other => Some(other.to_string()),
    }
}

fn field_matches(row: &Row, field: &str, value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Null => row.get(field).is_none_or(serde_json::Value::is_null),
        value => row.get(field) == Some(value),
    }
}

/// A read-model transaction staged in memory and committed with one
/// [`ReadModelStore::commit_batch`].
///
/// Writes (`upsert`, `delete`, `truncate`) are recorded and kept in an
/// overlay; nothing reaches the database until [`commit`](Self::commit).
/// Reads see the overlay on top of the base store: staged rows, staged
/// deletes and tombstones hidden, and base rows of a table reset or truncated
/// in this transaction ignored. Base rows are matched to staged ones by their
/// `id` field. `upsert` applies the version gate against the staged row, or
/// the base row when none is staged; the commit's database gate stays the
/// authority. `collection` is unsupported: it is a page reader for HTTP, not
/// for projectors. Dropping the transaction without committing writes nothing.
///
/// Staging, rather than a held database transaction, keeps an SQLite write
/// slot from being held across `await`s in projector code.
pub struct ReadModelTransaction<'a> {
    base: &'a dyn ReadModelStore,
    staged: Mutex<Staged>,
}

impl<'a> ReadModelTransaction<'a> {
    /// `Err(Unsupported)` unless `base.supports_checkpoints()`.
    pub fn begin(base: &'a dyn ReadModelStore) -> ReadModelResult<Self> {
        if !base.supports_checkpoints() {
            return Err(ReadModelError::unsupported("ReadModelTransaction::begin"));
        }
        Ok(Self {
            base,
            staged: Mutex::new(Staged::default()),
        })
    }

    /// Like [`begin`](Self::begin), with a reset the commit runs first. The
    /// overlay starts with `reset.table` empty and the projection's
    /// checkpoints absent.
    pub fn begin_with_reset(
        base: &'a dyn ReadModelStore,
        reset: ProjectionReset,
    ) -> ReadModelResult<Self> {
        let tx = Self::begin(base)?;
        {
            let mut staged = tx.staged();
            staged.tables.insert(
                reset.table.clone(),
                TableOverlay {
                    truncated: true,
                    rows: HashMap::new(),
                },
            );
            staged.reset = Some(reset);
        }
        Ok(tx)
    }

    fn staged(&self) -> std::sync::MutexGuard<'_, Staged> {
        self.staged
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The staged checkpoint if any; after a reset of its projection, the
    /// staged marker for the marker key and `None` for any other; else the
    /// base store's row.
    pub async fn checkpoint(&self, key: &CheckpointKey) -> ReadModelResult<Option<Checkpoint>> {
        {
            let staged = self.staged();
            if let Some(write) = staged.checkpoints.get(key) {
                return Ok(Some(write.next));
            }
            if let Some(reset) = staged
                .reset
                .as_ref()
                .filter(|reset| reset.projection == key.projection)
            {
                return Ok(key
                    .is_projection_marker()
                    .then(|| marker_checkpoint(reset.version)));
            }
        }
        self.base.checkpoint(key).await
    }

    /// Stage a checkpoint write. A second write to the same key keeps the
    /// first one's `expected`, so the commit compares against the row as it
    /// was read.
    pub fn advance_checkpoint(&self, write: CheckpointWrite) {
        let mut staged = self.staged();
        match staged.checkpoints.get_mut(&write.key) {
            Some(existing) => existing.next = write.next,
            None => {
                staged.checkpoints.insert(write.key.clone(), write);
            }
        }
    }

    /// Commit everything staged with one `base.commit_batch`.
    pub async fn commit(self) -> ReadModelResult<()> {
        let staged = self
            .staged
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let batch = ReadModelBatch {
            reset: staged.reset,
            checkpoints: staged.checkpoints.into_values().collect(),
            ops: staged.ops,
        };
        self.base.commit_batch(batch).await
    }

    /// Merge base rows with the overlay for `table`, keeping rows `keep`
    /// accepts.
    fn merge(&self, table: &str, base_rows: Vec<Row>, keep: impl Fn(&Row) -> bool) -> Vec<Row> {
        let staged = self.staged();
        let overlay = staged.tables.get(table);
        let mut rows: Vec<Row> = base_rows
            .into_iter()
            .filter(|row| match (overlay, row_key(row)) {
                (Some(overlay), Some(key)) => !overlay.rows.contains_key(&key),
                _ => true,
            })
            .collect();
        if let Some(overlay) = overlay {
            rows.extend(
                overlay
                    .rows
                    .values()
                    .flatten()
                    .filter(|row| !is_tombstone(row) && keep(row))
                    .cloned(),
            );
        }
        rows
    }
}

#[async_trait]
impl ReadModelStore for ReadModelTransaction<'_> {
    async fn upsert(&self, op: Upsert) -> ReadModelResult<()> {
        let staging = self.staged().lookup(&op.table, &op.key);
        let current = match staging {
            Staging::Row(row) => Some(row),
            Staging::Absent => None,
            Staging::Base => self.base.get(&op.table, &op.key).await?,
        };
        if current.is_some_and(|row| row_version(&row) >= row_version(&op.row)) {
            return Ok(());
        }
        let mut staged = self.staged();
        staged
            .tables
            .entry(op.table.clone())
            .or_default()
            .rows
            .insert(op.key.clone(), Some(op.row.clone()));
        staged.ops.push(RowOp::Upsert(op));
        Ok(())
    }

    async fn delete(&self, table: &str, key: &str) -> ReadModelResult<()> {
        let mut staged = self.staged();
        staged
            .tables
            .entry(table.to_string())
            .or_default()
            .rows
            .insert(key.to_string(), None);
        staged.ops.push(RowOp::Delete {
            table: table.to_string(),
            key: key.to_string(),
        });
        Ok(())
    }

    async fn get(&self, table: &str, key: &str) -> ReadModelResult<Option<Row>> {
        let staging = self.staged().lookup(table, key);
        match staging {
            Staging::Row(row) => Ok((!is_tombstone(&row)).then_some(row)),
            Staging::Absent => Ok(None),
            Staging::Base => self.base.get(table, key).await,
        }
    }

    async fn find_by(
        &self,
        table: &str,
        field: &str,
        value: &serde_json::Value,
    ) -> ReadModelResult<Vec<Row>> {
        let cleared = self.staged().table_cleared(table);
        let base_rows = if cleared {
            Vec::new()
        } else {
            self.base.find_by(table, field, value).await?
        };
        Ok(self.merge(table, base_rows, |row| field_matches(row, field, value)))
    }

    async fn list(&self, table: &str) -> ReadModelResult<Vec<Row>> {
        let cleared = self.staged().table_cleared(table);
        let base_rows = if cleared {
            Vec::new()
        } else {
            self.base.list(table).await?
        };
        Ok(self.merge(table, base_rows, |_| true))
    }

    async fn collection(
        &self,
        _table: &str,
        _query: &CollectionQuery,
    ) -> ReadModelResult<CollectionPage> {
        Err(ReadModelError::unsupported(
            "collection inside a ReadModelTransaction",
        ))
    }

    async fn truncate(&self, table: &str) -> ReadModelResult<()> {
        let mut staged = self.staged();
        staged.tables.insert(
            table.to_string(),
            TableOverlay {
                truncated: true,
                rows: HashMap::new(),
            },
        );
        staged.ops.push(RowOp::Truncate {
            table: table.to_string(),
        });
        Ok(())
    }

    async fn commit_batch(&self, _batch: ReadModelBatch) -> ReadModelResult<()> {
        Err(ReadModelError::unsupported(
            "nested commit_batch inside a ReadModelTransaction",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn row(id: &str, name: &str, version: i64) -> Row {
        json!({"id": id, "name": name, "version": version})
    }

    #[tokio::test]
    async fn tombstones_are_hidden_before_collection_pagination() {
        let store = InMemoryReadModelStore::new();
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
        assert_eq!(page.rows[0]["id"], "b");
        assert!(!page.has_next);
    }

    #[tokio::test]
    async fn test_upsert_inserts_when_absent() {
        let store = InMemoryReadModelStore::new();
        store
            .upsert(Upsert::new("users_view", "u1", row("u1", "Alice", 1)))
            .await
            .unwrap();

        let got = store.get("users_view", "u1").await.unwrap().unwrap();
        assert_eq!(got["name"], "Alice");
    }

    #[tokio::test]
    async fn test_upsert_replaces_when_version_advances() {
        let store = InMemoryReadModelStore::new();
        store
            .upsert(Upsert::new("users_view", "u1", row("u1", "Alice", 1)))
            .await
            .unwrap();
        store
            .upsert(Upsert::new("users_view", "u1", row("u1", "Alice2", 2)))
            .await
            .unwrap();

        let got = store.get("users_view", "u1").await.unwrap().unwrap();
        assert_eq!(got["name"], "Alice2");
        assert_eq!(got["version"], 2);
    }

    #[tokio::test]
    async fn test_upsert_skips_when_version_stale() {
        // Pinned: replay must not regress newer state.
        let store = InMemoryReadModelStore::new();
        store
            .upsert(Upsert::new("users_view", "u1", row("u1", "Alice2", 2)))
            .await
            .unwrap();
        store
            .upsert(Upsert::new("users_view", "u1", row("u1", "Alice1", 1)))
            .await
            .unwrap();

        let got = store.get("users_view", "u1").await.unwrap().unwrap();
        assert_eq!(got["name"], "Alice2");
        assert_eq!(got["version"], 2);
    }

    #[tokio::test]
    async fn test_find_by_returns_matching_rows() {
        let store = InMemoryReadModelStore::new();
        store
            .upsert(Upsert::new(
                "users_view",
                "u1",
                json!({"id": "u1", "email": "a@b.c", "version": 1}),
            ))
            .await
            .unwrap();
        store
            .upsert(Upsert::new(
                "users_view",
                "u2",
                json!({"id": "u2", "email": "x@y.z", "version": 1}),
            ))
            .await
            .unwrap();

        let hits = store
            .find_by("users_view", "email", &json!("a@b.c"))
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0]["id"], "u1");
    }

    #[tokio::test]
    async fn test_delete_and_truncate() {
        let store = InMemoryReadModelStore::new();
        store
            .upsert(Upsert::new("users_view", "u1", row("u1", "Alice", 1)))
            .await
            .unwrap();
        store
            .upsert(Upsert::new("users_view", "u2", row("u2", "Bob", 1)))
            .await
            .unwrap();

        store.delete("users_view", "u1").await.unwrap();
        assert!(store.get("users_view", "u1").await.unwrap().is_none());
        assert_eq!(store.list("users_view").await.unwrap().len(), 1);

        store.truncate("users_view").await.unwrap();
        assert_eq!(store.total_rows(), 0);
    }
    #[tokio::test]

    async fn bounded_collection_regression() {
        let store = InMemoryReadModelStore::new();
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

    fn key(id: &str) -> CheckpointKey {
        CheckpointKey::new("P", "User", id)
    }

    fn cp(version: i64, last_sequence: i64) -> Checkpoint {
        Checkpoint {
            version,
            last_sequence,
        }
    }

    #[tokio::test]
    async fn commit_batch_compare_and_set_conflicts_write_nothing() {
        let store = InMemoryReadModelStore::new();
        let insert = CheckpointWrite {
            key: key("u1"),
            expected: None,
            next: cp(1, 2),
        };
        store
            .commit_batch(ReadModelBatch {
                checkpoints: vec![insert.clone()],
                ops: vec![RowOp::Upsert(Upsert::new("t", "u1", row("u1", "A", 2)))],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(store.checkpoint(&key("u1")).await.unwrap(), Some(cp(1, 2)));

        // A second insert, or an update from a stale expectation, conflicts and
        // leaves the row and the checkpoint unchanged.
        for stale in [
            insert,
            CheckpointWrite {
                key: key("u1"),
                expected: Some(cp(1, 1)),
                next: cp(1, 3),
            },
        ] {
            let error = store
                .commit_batch(ReadModelBatch {
                    checkpoints: vec![stale],
                    ops: vec![RowOp::Upsert(Upsert::new("t", "u1", row("u1", "B", 3)))],
                    ..Default::default()
                })
                .await
                .unwrap_err();
            assert!(error.is_conflict(), "{error:?}");
        }
        assert_eq!(store.get("t", "u1").await.unwrap().unwrap()["name"], "A");
        assert_eq!(store.checkpoint(&key("u1")).await.unwrap(), Some(cp(1, 2)));
    }

    #[tokio::test]
    async fn commit_batch_rejects_checkpoints_that_do_not_advance() {
        let store = InMemoryReadModelStore::new();
        for write in [
            CheckpointWrite {
                key: key("u1"),
                expected: None,
                next: cp(1, 0),
            },
            CheckpointWrite {
                key: key("u1"),
                expected: Some(cp(1, 4)),
                next: cp(1, 4),
            },
        ] {
            let error = store
                .commit_batch(ReadModelBatch {
                    checkpoints: vec![write],
                    ..Default::default()
                })
                .await
                .unwrap_err();
            assert!(
                matches!(error, ReadModelError::WriteFailed { .. }),
                "{error:?}"
            );
        }
        store.commit_batch(ReadModelBatch::default()).await.unwrap();
        assert!(store.checkpoints_of("P").is_empty());
    }

    #[test]
    fn a_startup_reset_never_holds_over_a_newer_version() {
        let state = |built, versions| ProjectionCheckpoints { built, versions };
        let holds = |built, versions| ResetCondition::UnlessBuilt.holds(2, state(built, versions));
        assert!(holds(None, None), "never built");
        assert!(
            holds(None, Some((2, 2))),
            "rows from the live path, no marker"
        );
        assert!(holds(Some(1), None), "built by an older version");
        assert!(holds(Some(1), Some((1, 2))), "older marker, mixed rows");
        assert!(
            !holds(Some(2), None),
            "built at this version, no aggregates yet"
        );
        assert!(!holds(Some(2), Some((2, 2))), "already built");
        assert!(
            holds(Some(2), Some((1, 2))),
            "rows an older projector wrote after the rebuild"
        );
        assert!(!holds(Some(2), Some((2, 3))), "current and newer rows");
        assert!(!holds(Some(1), Some((1, 3))), "older and newer rows");
        assert!(!holds(Some(3), None), "newer marker");
        assert!(!holds(None, Some((3, 3))), "newer rows");
        assert!(
            ResetCondition::Always.holds(2, state(Some(3), Some((3, 3)))),
            "forced"
        );
    }

    #[test]
    fn only_a_reset_may_write_the_projection_marker() {
        let marker = CheckpointKey::projection_marker("P");
        assert!(marker.is_projection_marker());
        assert_eq!(
            (marker.aggregate_type.as_str(), marker.aggregate_id.as_str()),
            ("", "")
        );
        assert!(!key("u1").is_projection_marker());
        for key in [marker, CheckpointKey::new("P", "", "u1")] {
            let error = ReadModelBatch {
                checkpoints: vec![CheckpointWrite {
                    key,
                    expected: None,
                    next: cp(1, 1),
                }],
                ..Default::default()
            }
            .validate()
            .unwrap_err();
            assert!(error.to_string().contains("reserved"), "{error}");
        }
    }

    #[tokio::test]
    async fn a_reset_writes_the_marker_and_aggregate_reads_ignore_it() {
        let store = InMemoryReadModelStore::new();
        store
            .commit_batch(ReadModelBatch {
                reset: Some(ProjectionReset {
                    projection: "P".into(),
                    table: "t".into(),
                    version: 4,
                    condition: ResetCondition::UnlessBuilt,
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            store
                .checkpoint(&CheckpointKey::projection_marker("P"))
                .await
                .unwrap(),
            Some(cp(4, 0))
        );
        assert_eq!(store.checkpoint_versions("P").await.unwrap(), None);
        assert!(store.checkpoints_of("P").is_empty());
        assert_eq!(
            store.projection_checkpoints("P").await.unwrap(),
            ProjectionCheckpoints {
                built: Some(4),
                versions: None
            }
        );
    }

    #[tokio::test]
    async fn reset_condition_skips_a_projection_built_at_its_version() {
        let store = InMemoryReadModelStore::new();
        store.set_checkpoint(key("u1"), cp(2, 5));
        store
            .upsert(Upsert::new("t", "u1", row("u1", "Old", 5)))
            .await
            .unwrap();
        store.set_checkpoint(CheckpointKey::projection_marker("P"), cp(2, 0));
        let reset = |version| ProjectionReset {
            projection: "P".into(),
            table: "t".into(),
            version,
            condition: ResetCondition::UnlessBuilt,
        };
        let error = store
            .commit_batch(ReadModelBatch {
                reset: Some(reset(2)),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(error.is_conflict());
        assert_eq!(store.list("t").await.unwrap().len(), 1);

        store
            .commit_batch(ReadModelBatch {
                reset: Some(reset(3)),
                checkpoints: vec![CheckpointWrite {
                    key: key("u2"),
                    expected: None,
                    next: cp(3, 1),
                }],
                ops: vec![RowOp::Upsert(Upsert::new("t", "u2", row("u2", "New", 1)))],
            })
            .await
            .unwrap();
        assert_eq!(store.checkpoints_of("P"), vec![(key("u2"), cp(3, 1))]);
        assert_eq!(store.list("t").await.unwrap(), vec![row("u2", "New", 1)]);
        assert_eq!(store.checkpoint_versions("P").await.unwrap(), Some((3, 3)));
        assert_eq!(store.checkpoint_versions("Other").await.unwrap(), None);
    }

    #[tokio::test]
    async fn transaction_reads_its_own_staged_writes_and_commits_them_at_once() {
        let store = InMemoryReadModelStore::new();
        for (id, name) in [("a", "Base"), ("b", "Gone"), ("c", "Kept")] {
            store
                .upsert(Upsert::new(
                    "t",
                    id,
                    json!({"id": id, "name": name, "tag": "x", "version": 1}),
                ))
                .await
                .unwrap();
        }
        let tx = ReadModelTransaction::begin(&store).unwrap();
        tx.upsert(Upsert::new(
            "t",
            "a",
            json!({"id": "a", "name": "Staged", "tag": "x", "version": 2}),
        ))
        .await
        .unwrap();
        // A stale write against the staged row is ignored by the overlay gate.
        tx.upsert(Upsert::new(
            "t",
            "a",
            json!({"id": "a", "name": "Stale", "tag": "x", "version": 1}),
        ))
        .await
        .unwrap();
        tx.delete("t", "b").await.unwrap();
        tx.upsert(Upsert::new(
            "t",
            "d",
            json!({"id": "d", "version": 1, "_arc_deleted": true}),
        ))
        .await
        .unwrap();

        assert_eq!(tx.get("t", "a").await.unwrap().unwrap()["name"], "Staged");
        assert!(tx.get("t", "b").await.unwrap().is_none());
        assert!(
            tx.get("t", "d").await.unwrap().is_none(),
            "tombstones stay hidden"
        );
        let mut names: Vec<String> = tx
            .find_by("t", "tag", &json!("x"))
            .await
            .unwrap()
            .iter()
            .map(|r| r["name"].as_str().unwrap().to_string())
            .collect();
        names.sort();
        assert_eq!(names, ["Kept", "Staged"]);
        assert_eq!(tx.list("t").await.unwrap().len(), 2);
        assert!(matches!(
            tx.collection("t", &CollectionQuery::new(10, 0).unwrap())
                .await,
            Err(ReadModelError::Unsupported { .. })
        ));

        // Nothing reached the store before the commit.
        assert_eq!(store.get("t", "a").await.unwrap().unwrap()["name"], "Base");
        tx.advance_checkpoint(CheckpointWrite {
            key: key("a"),
            expected: None,
            next: cp(1, 1),
        });
        tx.advance_checkpoint(CheckpointWrite {
            key: key("a"),
            expected: Some(cp(9, 9)),
            next: cp(1, 2),
        });
        assert_eq!(tx.checkpoint(&key("a")).await.unwrap(), Some(cp(1, 2)));
        tx.commit().await.unwrap();
        assert_eq!(
            store.get("t", "a").await.unwrap().unwrap()["name"],
            "Staged"
        );
        assert!(store.get("t", "b").await.unwrap().is_none());
        assert_eq!(
            store.checkpoint(&key("a")).await.unwrap(),
            Some(cp(1, 2)),
            "a second advance keeps the first expectation"
        );
    }

    #[tokio::test]
    async fn transaction_truncate_and_reset_hide_base_rows_and_drop_writes_nothing() {
        let store = InMemoryReadModelStore::new();
        store
            .upsert(Upsert::new("t", "a", row("a", "Base", 1)))
            .await
            .unwrap();
        store.set_checkpoint(key("a"), cp(1, 1));

        let tx = ReadModelTransaction::begin(&store).unwrap();
        tx.truncate("t").await.unwrap();
        assert!(tx.get("t", "a").await.unwrap().is_none());
        assert!(tx.list("t").await.unwrap().is_empty());
        drop(tx);
        assert_eq!(store.list("t").await.unwrap().len(), 1);

        let tx = ReadModelTransaction::begin_with_reset(
            &store,
            ProjectionReset {
                projection: "P".into(),
                table: "t".into(),
                version: 1,
                condition: ResetCondition::Always,
            },
        )
        .unwrap();
        assert!(tx.get("t", "a").await.unwrap().is_none());
        assert_eq!(tx.checkpoint(&key("a")).await.unwrap(), None);
        tx.upsert(Upsert::new("t", "a", row("a", "Rebuilt", 1)))
            .await
            .unwrap();
        tx.advance_checkpoint(CheckpointWrite {
            key: key("a"),
            expected: None,
            next: cp(1, 1),
        });
        tx.commit().await.unwrap();
        assert_eq!(
            store.get("t", "a").await.unwrap().unwrap()["name"],
            "Rebuilt"
        );
    }

    #[tokio::test]
    async fn transactions_need_checkpoint_support_and_do_not_nest() {
        struct Plain;
        #[async_trait]
        impl ReadModelStore for Plain {
            async fn upsert(&self, _: Upsert) -> ReadModelResult<()> {
                Ok(())
            }
            async fn delete(&self, _: &str, _: &str) -> ReadModelResult<()> {
                Ok(())
            }
            async fn get(&self, _: &str, _: &str) -> ReadModelResult<Option<Row>> {
                Ok(None)
            }
            async fn find_by(&self, _: &str, _: &str, _: &Row) -> ReadModelResult<Vec<Row>> {
                Ok(Vec::new())
            }
            async fn list(&self, _: &str) -> ReadModelResult<Vec<Row>> {
                Ok(Vec::new())
            }
            async fn collection(
                &self,
                _: &str,
                _: &CollectionQuery,
            ) -> ReadModelResult<CollectionPage> {
                Ok(CollectionPage {
                    rows: Vec::new(),
                    has_next: false,
                })
            }
            async fn truncate(&self, _: &str) -> ReadModelResult<()> {
                Ok(())
            }
        }
        assert!(matches!(
            ReadModelTransaction::begin(&Plain),
            Err(ReadModelError::Unsupported { .. })
        ));
        assert!(matches!(
            Plain.commit_batch(ReadModelBatch::default()).await,
            Err(ReadModelError::Unsupported { .. })
        ));
        let store = InMemoryReadModelStore::new();
        let tx = ReadModelTransaction::begin(&store).unwrap();
        assert!(!tx.supports_checkpoints());
        assert!(ReadModelTransaction::begin(&tx).is_err());
        assert!(tx.commit_batch(ReadModelBatch::default()).await.is_err());
    }

    #[test]
    fn collection_windows_validate_before_arithmetic_or_sql() {
        assert_eq!(CollectionQuery::for_page(0, 20).unwrap().offset, 0);
        assert_eq!(CollectionQuery::for_page(2, 20).unwrap().offset, 20);
        for page in [u64::MAX, u64::MAX / 20 + 2, 50_002] {
            assert!(CollectionQuery::for_page(page, 20).is_err());
        }
        let mut query = CollectionQuery::new(100, 1_000_000).unwrap();
        query.filter = "é".repeat(512);
        assert!(query.validate().is_ok());
        query.filter.push('é');
        assert!(query.validate().is_err());
    }
    #[test]
    fn last_permitted_window_does_not_advertise_an_unreachable_page() {
        let query = CollectionQuery::new(1, CollectionQuery::MAX_OFFSET).unwrap();
        let page = CollectionPage::from_rows(vec![1, 2], &query);
        assert_eq!(page.rows, vec![1]);
        assert!(!page.has_next);
        let query = CollectionQuery::new(1, CollectionQuery::MAX_OFFSET - 1).unwrap();
        assert!(CollectionPage::from_rows(vec![1, 2], &query).has_next);
    }
}
