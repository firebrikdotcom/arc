//! # Arc ES SQLite
//!
//! SQLite implementation of the [`EventStore`] trait from `arc-core`.
//!
//! Persists [`AuditMetadata`] inline alongside each event (see HIPAA-1 in
//! the historical production-risk audit). `append` calls
//! [`validate_audit_batch`]
//! before any write — defense-in-depth against an upstream that forgot to
//! stamp.

use arc_core::audit::AuditMetadata;
use arc_core::event::Event;
#[cfg(test)]
use arc_core::event::NewEvent;
use arc_core::event_store::{
    first_repeated_id, validate_audit_batch, validate_batch, AppendRequest, BatchAppendError,
    EventStore, EventStoreError, EventStoreResult, ProjectionRead, TransactionScope, VersionCheck,
};
use arc_core::integrity::{
    open_sealed_snapshot, seal_snapshot, sign_next_event, signing_fingerprint, verify_event,
    EventSignature, HmacSha256Chain, IntegrityChain, IntegrityError,
};
use arc_core::personal::{
    not_enabled, validate_records, ErasureReport, PersonalLookup, PersonalRecord,
};
use arc_core::publication::{
    FlushOutcome, PublicationLedger, DEFAULT_ACK_FLUSH_INTERVAL, DEFAULT_PUBLICATION_GRACE,
};
use arc_core::snapshot::Snapshot;
use async_trait::async_trait;
use diesel::prelude::*;
use diesel::r2d2::{self, ConnectionManager};
use diesel::sqlite::SqliteConnection;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

// Re-export for convenience
pub use arc_core::{Deserialize, Serialize};

mod append_only;
mod connection;
mod file_gate;
mod personal;
mod schema_check;

pub mod access_log;
pub use access_log::{AccessLogPrivacy, SqliteAccessLogger};

pub mod session;
pub use session::SqliteSessionStore;

pub mod read_model_store;
pub use read_model_store::SqliteReadModelStore;

#[cfg(test)]
mod test_support;

#[derive(QueryableByName)]
struct PendingRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    aggregate_id: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    sequence: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    timestamp_utc_us: i64,
}

#[derive(QueryableByName)]
struct EventPosition {
    #[diesel(sql_type = diesel::sql_types::Text)]
    aggregate_type: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    id: i64,
}

#[derive(QueryableByName)]
struct OptionalId {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::BigInt>)]
    id: Option<i64>,
}

/// Database row used for inserting events.
#[derive(Debug, Insertable, Clone)]
#[diesel(table_name = events)]
struct NewEventRecord {
    pub event_id: String,
    pub aggregate_type: String,
    pub aggregate_id: String,
    pub sequence: i64,
    pub event_type: String,
    pub payload: String,
    pub timestamp: i64,
    pub actor_id: String,
    pub actor_session_id: Option<String>,
    pub source_ip: Option<String>,
    pub user_agent: Option<String>,
    pub timestamp_utc_us: i64,
    pub causation_id: Option<String>,
    pub correlation_id: String,
    pub integrity_signature: Option<String>,
    pub integrity_key_id: Option<String>,
}

#[derive(Debug, Queryable, Clone)]
struct EventRecord {
    #[allow(dead_code)]
    pub id: Option<i32>,
    pub event_id: String,
    pub aggregate_type: String,
    pub aggregate_id: String,
    pub sequence: i64,
    pub event_type: String,
    pub payload: String,
    pub timestamp: i64,
    pub actor_id: String,
    pub actor_session_id: Option<String>,
    pub source_ip: Option<String>,
    pub user_agent: Option<String>,
    pub timestamp_utc_us: i64,
    pub causation_id: Option<String>,
    pub correlation_id: String,
    pub integrity_signature: Option<String>,
    pub integrity_key_id: Option<String>,
}

impl NewEventRecord {
    fn from_event(
        event: &Event,
        integrity_signature: Option<String>,
        integrity_key_id: Option<String>,
    ) -> Result<Self, EventStoreError> {
        // sequence and timestamp are i64 end-to-end now — no truncation.
        let timestamp_seconds: i64 = (event.timestamp / 1000) as i64;
        Ok(NewEventRecord {
            event_id: event.event_id.to_string(),
            aggregate_type: event.aggregate_type.clone(),
            aggregate_id: event.aggregate_id.clone(),
            sequence: event.sequence,
            event_type: event.event_type.clone(),
            payload: serde_json::to_string(&event.payload)
                .map_err(|e| EventStoreError::serialization(e.to_string()))?,
            timestamp: timestamp_seconds,
            actor_id: event.audit.actor_id.clone(),
            actor_session_id: event.audit.actor_session_id.clone(),
            source_ip: event.audit.source_ip.clone(),
            user_agent: event.audit.user_agent.clone(),
            timestamp_utc_us: event.audit.timestamp_utc_us,
            causation_id: event.audit.causation_id.map(|u| u.to_string()),
            correlation_id: event.audit.correlation_id.to_string(),
            integrity_signature,
            integrity_key_id,
        })
    }
}

impl EventRecord {
    fn to_event(&self) -> Result<Event, EventStoreError> {
        let event_id = Uuid::parse_str(&self.event_id)
            .map_err(|e| EventStoreError::serialization(format!("Invalid UUID: {}", e)))?;

        let payload: serde_json::Value = serde_json::from_str(&self.payload)
            .map_err(|e| EventStoreError::serialization(e.to_string()))?;

        let causation_id = match self.causation_id.as_deref() {
            Some(s) => Some(Uuid::parse_str(s).map_err(|e| {
                EventStoreError::serialization(format!("Invalid causation UUID: {}", e))
            })?),
            None => None,
        };

        let correlation_id = Uuid::parse_str(&self.correlation_id).map_err(|e| {
            EventStoreError::serialization(format!("Invalid correlation UUID: {}", e))
        })?;

        let audit = AuditMetadata {
            actor_id: self.actor_id.clone(),
            actor_session_id: self.actor_session_id.clone(),
            source_ip: self.source_ip.clone(),
            user_agent: self.user_agent.clone(),
            timestamp_utc_us: self.timestamp_utc_us,
            causation_id,
            correlation_id,
        };

        Ok(Event {
            event_id,
            aggregate_type: self.aggregate_type.clone(),
            aggregate_id: self.aggregate_id.clone(),
            sequence: self.sequence,
            event_type: self.event_type.clone(),
            payload,
            audit,
            timestamp: (self.timestamp as u64) * 1000,
        })
    }
}

/// Database row used for upserting snapshots. `state` holds the aggregate's
/// serialized JSON; `created_at` is milliseconds since epoch (same unit as the
/// core `Snapshot`), stored as i64 to match the events table's `timestamp`.
#[derive(Debug, Insertable, Clone)]
#[diesel(table_name = snapshots)]
struct NewSnapshotRecord {
    pub aggregate_id: String,
    pub aggregate_type: String,
    pub version: i64,
    pub state: String,
    pub created_at: i64,
}

#[derive(Debug, Queryable, Clone)]
struct SnapshotRecord {
    pub aggregate_id: String,
    pub aggregate_type: String,
    pub version: i64,
    pub state: String,
    pub created_at: i64,
}

impl NewSnapshotRecord {
    fn from_snapshot(snapshot: &Snapshot) -> Result<Self, EventStoreError> {
        Ok(NewSnapshotRecord {
            aggregate_id: snapshot.aggregate_id.clone(),
            aggregate_type: snapshot.aggregate_type.clone(),
            version: snapshot.version,
            state: serde_json::to_string(&snapshot.state)
                .map_err(|e| EventStoreError::serialization(e.to_string()))?,
            created_at: snapshot.created_at as i64,
        })
    }
}

impl SnapshotRecord {
    fn to_snapshot(&self) -> Result<Snapshot, EventStoreError> {
        let state: serde_json::Value = serde_json::from_str(&self.state)
            .map_err(|e| EventStoreError::serialization(e.to_string()))?;
        Ok(Snapshot {
            aggregate_id: self.aggregate_id.clone(),
            aggregate_type: self.aggregate_type.clone(),
            version: self.version,
            state,
            created_at: self.created_at as u64,
        })
    }
}

mod schema {
    diesel::table! {
        events (id) {
            id -> Nullable<Integer>,
            event_id -> Text,
            aggregate_type -> Text,
            aggregate_id -> Text,
            sequence -> BigInt,
            event_type -> Text,
            payload -> Text,
            timestamp -> BigInt,
            actor_id -> Text,
            actor_session_id -> Nullable<Text>,
            source_ip -> Nullable<Text>,
            user_agent -> Nullable<Text>,
            timestamp_utc_us -> BigInt,
            causation_id -> Nullable<Text>,
            correlation_id -> Text,
            integrity_signature -> Nullable<Text>,
            integrity_key_id -> Nullable<Text>,
        }
    }

    diesel::table! {
        snapshots (aggregate_type, aggregate_id) {
            aggregate_id -> Text,
            aggregate_type -> Text,
            version -> BigInt,
            state -> Text,
            created_at -> BigInt,
        }
    }

    // Owned by `SqliteReadModelStore` (ADR 0006); the event store only reads
    // it to stream events past each aggregate's checkpoint.
    diesel::table! {
        projection_checkpoints (projection, aggregate_type, aggregate_id) {
            projection -> Text,
            version -> BigInt,
            aggregate_type -> Text,
            aggregate_id -> Text,
            last_sequence -> BigInt,
        }
    }

    diesel::allow_tables_to_appear_in_same_query!(events, projection_checkpoints);
}

use schema::{events, projection_checkpoints, snapshots};

type Pool = r2d2::Pool<ConnectionManager<SqliteConnection>>;

/// SQLite implementation of EventStore.
///
/// ## Durable publication
///
/// Cursor-based (see [`arc_core::publication`]): one row per aggregate type in
/// `event_publication_cursors`, delivered ids above it in `event_publication_acks`. The append
/// transaction writes no publication rows, except that a type's first durable append in a
/// process seeds its cursor (`INSERT OR IGNORE`); acknowledgements are buffered in memory and
/// persisted in batches by a background flush every
/// [ack flush interval](Self::with_ack_flush_interval), in a short write transaction of its
/// own. Clones share the buffer.
#[derive(Clone)]
pub struct SqliteEventStore {
    pool: Arc<Pool>,
    gate: Arc<file_gate::FileGate>,
    integrity: Option<Arc<IntegrityConfig>>,
    publication: Arc<PublicationLedger>,
    grace: Duration,
    ack_flush: Duration,
    paging: ProjectionPaging,
    /// Whether new events may have forgettable fields (see `personal.rs`).
    forgettable: bool,
}

#[derive(Clone)]
struct IntegrityConfig {
    chain: Arc<dyn IntegrityChain>,
    key_id: String,
    /// New signatures cover `actor_id` too. Reading does not depend on it: every stored
    /// signature names its own format.
    sign_actor: bool,
}

impl IntegrityConfig {
    fn sign(&self, previous: &EventSignature, event: &Event) -> EventStoreResult<EventSignature> {
        Ok(sign_next_event(
            self.chain.as_ref(),
            self.sign_actor,
            previous,
            event,
        )?)
    }

    fn verify(
        &self,
        previous: &EventSignature,
        event: &Event,
        claimed: &EventSignature,
    ) -> EventStoreResult<()> {
        Ok(verify_event(self.chain.as_ref(), previous, event, claimed)?)
    }
}

/// An [`AppendRequest`] that can move to a blocking thread.
struct OwnedAppend {
    aggregate_type: String,
    aggregate_id: String,
    version_check: VersionCheck,
    events: Vec<Event>,
    snapshot: Option<Snapshot>,
    queue_publication: bool,
    personal: Vec<PersonalRecord>,
}

impl From<AppendRequest<'_>> for OwnedAppend {
    fn from(request: AppendRequest<'_>) -> Self {
        Self {
            aggregate_type: request.aggregate_type.to_string(),
            aggregate_id: request.aggregate_id.to_string(),
            version_check: request.version_check,
            events: request.events,
            snapshot: request.snapshot,
            queue_publication: request.queue_publication,
            personal: request.personal,
        }
    }
}

impl SqliteEventStore {
    async fn append_internal(&self, request: AppendRequest<'_>) -> EventStoreResult<()> {
        if request.events.is_empty() {
            return Ok(());
        }

        // Defense-in-depth: reject any event with invalid audit before touching the DB.
        validate_audit_batch(request.aggregate_id, &request.events)?;
        if let Some(event_id) = first_repeated_id(&request.events) {
            return Err(EventStoreError::DuplicateEvent { event_id });
        }
        validate_records(&request.events, &request.personal)?;

        let aggregate_type = request.aggregate_type.to_string();
        let queue_publication = request.queue_publication;
        // Once per process and type: make sure the cursor exists, inside the append
        // transaction, so a crash right after the commit cannot leave the event unpublished.
        let seed = queue_publication && self.publication.needs_seed(&aggregate_type);
        let inserted = self
            .write_appends(vec![request.into()], seed)
            .await
            .map_err(|error| error.source)?;

        if queue_publication {
            for inserted in &inserted {
                self.publication.appended(&aggregate_type, inserted);
            }
            if seed {
                self.publication.seeded(&aggregate_type);
            }
        }
        Ok(())
    }

    /// Append `requests` in order in one write transaction. With `seed`, the types appended
    /// durably get a publication cursor in it. Returns each request's inserted events, as ids
    /// and `events.id` positions.
    async fn write_appends(
        &self,
        requests: Vec<OwnedAppend>,
        seed: bool,
    ) -> Result<Vec<Vec<(Uuid, i64)>>, BatchAppendError> {
        if !self.forgettable && requests.iter().any(|request| !request.personal.is_empty()) {
            return Err(not_enabled().into());
        }
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let integrity = self.integrity.clone();
        tokio::task::spawn_blocking(move || {
            // Queue fairly behind this process's other writers of the file;
            // SQLite's own busy retry is left to contention from outside.
            let permit = gate.write(&pool);

            let mut conn = pool
                .get()
                .map_err(|e| database_error(format!("Failed to get connection: {}", e)))?;

            // After the body only the commit is left to fail.
            let committing = std::cell::Cell::new(false);
            // The writer is reserved before the version is read.
            let result = connection::write_transaction(
                &mut conn,
                &permit,
                |message| {
                    BatchAppendError::from(if committing.get() {
                        commit_error(message)
                    } else {
                        database_error(message)
                    })
                },
                |conn| {
                    let mut inserted = Vec::with_capacity(requests.len());
                    for index in 0..requests.len() {
                        if requests[index].events.is_empty() {
                            inserted.push(Vec::new());
                            continue;
                        }
                        inserted.push(
                            append_in(conn, integrity.as_deref(), &requests[index..], seed)
                                // Every error here comes from `requests[index]` or a later one.
                                .map_err(|error| {
                                    let at = index + error.index.unwrap_or(0);
                                    BatchAppendError::at(at, error.source)
                                })?,
                        );
                    }
                    committing.set(true);
                    Ok(inserted)
                },
            );
            permit.finish(&result);
            result
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
    }

    fn from_parts(pool: Pool, integrity: Option<Arc<IntegrityConfig>>) -> Self {
        SqliteEventStore {
            pool: Arc::new(pool),
            gate: file_gate::FileGate::new(),
            integrity,
            publication: Arc::default(),
            grace: DEFAULT_PUBLICATION_GRACE,
            ack_flush: DEFAULT_ACK_FLUSH_INTERVAL,
            paging: ProjectionPaging::default(),
            forgettable: false,
        }
    }

    /// Whether the signatures of new events also cover their `actor_id` (off by default), so
    /// that changing it in the database is reported as a broken chain. Call it after the
    /// integrity key is set. Events stored before keep the signature they have and still
    /// verify; a store reads both formats whatever this says. An Arc version without this method
    /// rejects events signed this way: upgrade every process that reads the database first.
    ///
    /// # Errors
    ///
    /// When it is turned on without an integrity key.
    pub fn with_actor_signing(mut self, sign_actor: bool) -> EventStoreResult<Self> {
        let Some(integrity) = &self.integrity else {
            return if sign_actor {
                Err(EventStoreError::other(
                    "signing the actor needs an integrity key",
                ))
            } else {
                Ok(self)
            };
        };
        let integrity = IntegrityConfig {
            sign_actor,
            ..IntegrityConfig::clone(integrity)
        };
        self.integrity = Some(Arc::new(integrity));
        Ok(self)
    }

    /// How long a freshly appended event stays out of `pending_publications`
    /// ([`DEFAULT_PUBLICATION_GRACE`] by default), so a relay does not redeliver an event
    /// whose delivery is still running. Zero returns every pending event.
    pub fn with_publication_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// How long acknowledgements may stay only in memory before a background flush persists
    /// them in one transaction ([`DEFAULT_ACK_FLUSH_INTERVAL`] by default). Keep it below the
    /// publication grace, or other processes' relays redeliver acknowledged events.
    pub fn with_ack_flush_interval(mut self, interval: Duration) -> Self {
        self.ack_flush = interval;
        self
    }

    /// Persist buffered acknowledgements and advance their publication cursors now, in one
    /// short write transaction. Commands never call it; a background
    /// flush does. Call it before a process stops so nothing acknowledged is lost
    /// (acknowledgements lost in a crash are only redelivered, never skipped).
    pub async fn flush_publication_cursor(&self) -> EventStoreResult<()> {
        self.flush_cursors(None).await.map(drop)
    }

    /// Flush (`only` one type, or every type with work) and return `only`'s cursor.
    async fn flush_cursors(&self, only: Option<&str>) -> EventStoreResult<Option<i64>> {
        let turn = self.publication.flush_turn().await;
        let plans = self.publication.flush_types(only);
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let only = only.map(str::to_owned);
        if plans.is_empty() {
            // Nothing to write: read the cursor without taking the write lock.
            let Some(aggregate_type) = only else {
                return Ok(None);
            };
            let ledger = self.publication.clone();
            return tokio::task::spawn_blocking(move || {
                let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
                let _reading = gate.read(&mut conn);
                cursor_query(
                    &mut conn,
                    diesel::sql_query(
                        "SELECT last_event_id AS id FROM event_publication_cursors \
                         WHERE aggregate_type = ?",
                    )
                    .bind::<diesel::sql_types::Text, _>(aggregate_type.clone()),
                )
                .inspect(|cursor| {
                    if cursor.is_none() {
                        ledger.unseed(&aggregate_type);
                    }
                })
            })
            .await
            .map_err(|e| EventStoreError::other(e.to_string()))?;
        }
        let ledger = self.publication.clone();
        tokio::task::spawn_blocking(move || {
            // Here, so that a caller that is cancelled does not end the turn of a flush that runs.
            let _turn = turn;
            let permit = gate.write(&pool);
            let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
            let result =
                connection::write_transaction(&mut conn, &permit, database_error, |conn| {
                    flush_plans(conn, &ledger, plans, only.as_deref())
                });
            permit.finish(&result);
            let (outcome, cursor) = result?;
            ledger.flushed(&outcome);
            Ok(cursor)
        })
        .await
        .map_err(|e| EventStoreError::other(e.to_string()))?
    }

    pub async fn new(database_url: &str) -> EventStoreResult<Self> {
        let manager = ConnectionManager::<SqliteConnection>::new(database_url);
        let pool = connection::pool_builder()
            .max_size(10)
            .connection_customizer(Box::new(connection::BusyTimeout))
            .build(manager)
            .map_err(|e| database_error(format!("Failed to create pool: {}", e)))?;

        Ok(SqliteEventStore::from_parts(pool, None))
    }

    pub async fn new_with_integrity_key(
        database_url: &str,
        key: impl Into<Vec<u8>>,
        key_id: impl Into<String>,
    ) -> EventStoreResult<Self> {
        let mut store = Self::new(database_url).await?;
        store.integrity = Some(Arc::new(IntegrityConfig {
            chain: Arc::new(HmacSha256Chain::new(key).map_err(EventStoreError::from)?),
            key_id: key_id.into(),
            sign_actor: false,
        }));
        Ok(store)
    }

    /// Use a caller-configured pool. The caller must set a bounded busy timeout
    /// on every new/replacement connection; this constructor does not alter it.
    pub fn with_pool(pool: Pool) -> Self {
        SqliteEventStore::from_parts(pool, None)
    }

    /// Like `with_pool`, preserves caller connection configuration, including
    /// responsibility for a bounded busy timeout on replacement connections.
    pub fn with_pool_and_integrity_key(
        pool: Pool,
        key: impl Into<Vec<u8>>,
        key_id: impl Into<String>,
    ) -> EventStoreResult<Self> {
        Ok(SqliteEventStore::from_parts(
            pool,
            Some(Arc::new(IntegrityConfig {
                chain: Arc::new(HmacSha256Chain::new(key).map_err(EventStoreError::from)?),
                key_id: key_id.into(),
                sign_actor: false,
            })),
        ))
    }
}

/// SQLite's text for `SQLITE_LOCKED` (a table locked by another connection of the same
/// shared cache), as Diesel reports it.
const TABLE_LOCKED: &str = "database table is locked";

/// The store error for a database failure: [`EventStoreError::Transient`] when SQLite was busy
/// or locked (`SQLITE_BUSY`/`SQLITE_LOCKED`: another connection held the lock past the busy
/// timeout and nothing was written), so the command bus retries the command; otherwise
/// [`EventStoreError::DatabaseError`].
pub(crate) fn database_error(message: String) -> EventStoreError {
    if message.contains(file_gate::LOCKED) || message.contains(TABLE_LOCKED) {
        EventStoreError::transient(message)
    } else {
        EventStoreError::database(message)
    }
}

/// SQLite's text for `SQLITE_IOERR`, as Diesel reports it.
const IO_ERROR: &str = "disk I/O error";

/// The store error for a failed `COMMIT` of an append. SQLite is in this process, so no answer
/// can get lost, and a refused commit stored nothing, with one exception: when the disk fails
/// while SQLite syncs the finished commit, a later recovery of the file can still find it. That
/// is [`EventStoreError::CommitUnknown`].
fn commit_error(message: String) -> EventStoreError {
    if message.contains(IO_ERROR) {
        EventStoreError::commit_unknown(message)
    } else {
        database_error(message)
    }
}

/// The store error for a failed insert of `event`: [`EventStoreError::DuplicateEvent`] when it
/// hit the UNIQUE `event_id` column, which SQLite names in the message ("UNIQUE constraint
/// failed: events.event_id"); otherwise as [`database_error`].
fn insert_error(error: &diesel::result::Error, event: &Event) -> EventStoreError {
    use diesel::result::{DatabaseErrorKind, Error};
    match error {
        Error::DatabaseError(DatabaseErrorKind::UniqueViolation, info)
            if info.message().contains("events.event_id") =>
        {
            EventStoreError::DuplicateEvent {
                event_id: event.event_id,
            }
        }
        other => database_error(other.to_string()),
    }
}

/// Append the first of `requests` inside the caller's write transaction. When it is refused, a
/// stored id wins over a version conflict (see [`duplicate_or`]); the ones after it are given
/// for that lookup only.
fn append_in(
    conn: &mut SqliteConnection,
    integrity: Option<&IntegrityConfig>,
    requests: &[OwnedAppend],
    seed: bool,
) -> Result<Vec<(Uuid, i64)>, BatchAppendError> {
    let OwnedAppend {
        aggregate_type,
        aggregate_id,
        version_check,
        events: new_events,
        snapshot,
        queue_publication,
        personal,
    } = &requests[0];

    let current_version = events::table
        .filter(events::aggregate_type.eq(aggregate_type))
        .filter(events::aggregate_id.eq(aggregate_id))
        .select(diesel::dsl::max(events::sequence))
        .first::<Option<i64>>(&mut *conn)
        .map_err(|e| database_error(e.to_string()))?
        .unwrap_or(0);

    if let Some(expected) = version_check.version() {
        if current_version != expected {
            let conflict = EventStoreError::ConcurrencyConflict {
                aggregate_id: aggregate_id.clone(),
                expected,
                actual: current_version,
            };
            return Err(duplicate_or(conn, requests, conflict));
        }
    }

    for (expected_sequence, event) in (current_version + 1..).zip(new_events.iter()) {
        if event.sequence != expected_sequence {
            let invalid = EventStoreError::InvalidSequence {
                aggregate_id: aggregate_id.clone(),
                expected: expected_sequence,
                actual: event.sequence,
            };
            return Err(duplicate_or(conn, requests, invalid));
        }
    }

    let mut previous_signature = if integrity.is_some() {
        previous_signature_for_aggregate(
            conn,
            Some(aggregate_type),
            aggregate_id,
            current_version + 1,
        )?
    } else {
        EventSignature::genesis()
    };

    let mut inserted = Vec::new();
    for event in new_events {
        let mut record = NewEventRecord::from_event(event, None, None)?;

        if let Some(integrity) = integrity {
            let mut persisted_event = event.clone();
            persisted_event.timestamp = (record.timestamp as u64) * 1000;
            let signature = integrity.sign(&previous_signature, &persisted_event)?;
            previous_signature = signature.clone();
            record.integrity_signature = Some(signature.0);
            record.integrity_key_id = Some(integrity.key_id.clone());
        }

        diesel::insert_into(events::table)
            .values(&record)
            .execute(&mut *conn)
            .map_err(|e| insert_error(&e, event))?;
        if *queue_publication {
            // Read only: the event is pending because it sits after its
            // type's cursor; nothing is written for publication here.
            let id = diesel::select(diesel::dsl::sql::<diesel::sql_types::BigInt>(
                "last_insert_rowid()",
            ))
            .get_result::<i64>(&mut *conn)
            .map_err(|e| database_error(e.to_string()))?;
            inserted.push((event.event_id, id));
        }
    }

    // After the events: a resent request is then a `DuplicateEvent`, also when the person was
    // erased since the first one.
    personal::insert(conn, personal)?;

    if let (true, Some((_, first))) = (seed, inserted.first()) {
        // SQLite commits in id order under its single writer, so a cursor
        // that already exists is below this event.
        diesel::sql_query(
            "INSERT OR IGNORE INTO event_publication_cursors \
             (aggregate_type, last_event_id) VALUES (?, ?)",
        )
        .bind::<diesel::sql_types::Text, _>(aggregate_type)
        .bind::<diesel::sql_types::BigInt, _>(first - 1)
        .execute(&mut *conn)
        .map_err(|e| database_error(e.to_string()))?;
    }

    // The snapshot commits with the events or not at all.
    if let Some(snapshot) = snapshot {
        let last_sequence = new_events.last().map(|event| event.sequence);
        let signature = (integrity.is_some() && last_sequence == Some(snapshot.version))
            .then(|| previous_signature.clone());
        upsert_snapshot(conn, integrity, snapshot, signature)?;
    }

    Ok(inserted)
}

/// [`EventStoreError::DuplicateEvent`] for the first event of `requests` whose id is stored,
/// with its request's position, else `error` for the first request: a duplicate wins over a
/// version conflict, because a client that resends a request usually resends its old expected
/// version too. When the lookup itself fails, its error is returned: nobody can tell then
/// whether the events are stored.
fn duplicate_or(
    conn: &mut SqliteConnection,
    requests: &[OwnedAppend],
    error: EventStoreError,
) -> BatchAppendError {
    for (index, request) in requests.iter().enumerate() {
        // SQLite limits the bound values of one statement.
        for part in request.events.chunks(500) {
            let ids = part.iter().map(|event| event.event_id.to_string());
            let stored = events::table
                .filter(events::event_id.eq_any(ids))
                .select(events::event_id)
                .load::<String>(conn);
            let stored = match stored {
                Ok(stored) => stored,
                Err(lookup) => return database_error(lookup.to_string()).into(),
            };
            let first = part
                .iter()
                .map(|event| event.event_id)
                .find(|id| stored.contains(&id.to_string()));
            if let Some(event_id) = first {
                return BatchAppendError::at(index, EventStoreError::DuplicateEvent { event_id });
            }
        }
    }
    BatchAppendError::at(0, error)
}

fn cursor_query<T>(conn: &mut SqliteConnection, query: T) -> EventStoreResult<Option<i64>>
where
    T: diesel::query_dsl::LoadQuery<'static, SqliteConnection, OptionalId>,
{
    query
        .get_result::<OptionalId>(conn)
        .optional()
        .map(|row| row.and_then(|row| row.id))
        .map_err(|e| database_error(e.to_string()))
}

fn run<Q>(conn: &mut SqliteConnection, query: Q) -> EventStoreResult<()>
where
    Q: RunQueryDsl<SqliteConnection> + diesel::query_dsl::methods::ExecuteDsl<SqliteConnection>,
{
    query
        .execute(conn)
        .map(drop)
        .map_err(|e| database_error(e.to_string()))
}

fn to_json<T: serde::Serialize>(value: &T) -> EventStoreResult<String> {
    serde_json::to_string(value).map_err(|e| EventStoreError::serialization(e.to_string()))
}

/// The SQL half of a cursor flush (see [`PublicationLedger`]), inside a write transaction that
/// holds SQLite's write lock, so no other connection can commit an event below the ids it
/// reads. Returns the outcome to apply once committed, and `only`'s cursor.
fn flush_plans(
    conn: &mut SqliteConnection,
    ledger: &PublicationLedger,
    types: Vec<String>,
    only: Option<&str>,
) -> EventStoreResult<(FlushOutcome, Option<i64>)> {
    use diesel::sql_types::{BigInt, Text};
    let mut outcome = FlushOutcome::default();
    let mut only_cursor = None;
    for aggregate_type in types {
        let aggregate_type = aggregate_type.as_str();
        let Some(cursor) = cursor_query(
            conn,
            diesel::sql_query(
                "SELECT last_event_id AS id FROM event_publication_cursors WHERE aggregate_type = ?",
            )
            .bind::<Text, _>(aggregate_type.to_owned()),
        )?
        else {
            // No cursor: nothing of the type is pending, so nothing to acknowledge.
            ledger.discard(aggregate_type);
            continue;
        };
        let acked = ledger.take_above(aggregate_type, cursor);
        if !acked.is_empty() {
            // One batched statement per type.
            run(
                conn,
                diesel::sql_query(
                    "INSERT OR IGNORE INTO event_publication_acks (id) SELECT value FROM json_each(?)",
                )
                .bind::<Text, _>(to_json(&acked)?),
            )?;
            outcome
                .persisted
                .extend(acked.iter().map(|id| (aggregate_type.to_owned(), *id)));
        }
        // The cursor moves to the last event before the first one nobody acknowledged.
        let first_unacked = cursor_query(
            conn,
            diesel::sql_query(
                "SELECT MIN(e.id) AS id FROM events e WHERE e.aggregate_type = ? AND e.id > ? \
                 AND NOT EXISTS (SELECT 1 FROM event_publication_acks a WHERE a.id = e.id)",
            )
            .bind::<Text, _>(aggregate_type.to_owned())
            .bind::<BigInt, _>(cursor),
        )?;
        let advanced = cursor_query(
            conn,
            diesel::sql_query(
                "SELECT MAX(id) AS id FROM events WHERE aggregate_type = ? AND id > ? AND id < ?",
            )
            .bind::<Text, _>(aggregate_type.to_owned())
            .bind::<BigInt, _>(cursor)
            .bind::<BigInt, _>(first_unacked.unwrap_or(i64::MAX)),
        )?;
        let mut current = cursor;
        if let Some(advanced) = advanced {
            run(
                conn,
                diesel::sql_query(
                    "UPDATE event_publication_cursors SET last_event_id = ? WHERE aggregate_type = ?",
                )
                .bind::<BigInt, _>(advanced)
                .bind::<Text, _>(aggregate_type.to_owned()),
            )?;
            run(
                conn,
                diesel::sql_query(
                    "DELETE FROM event_publication_acks WHERE id IN (SELECT id FROM events \
                     WHERE aggregate_type = ? AND id > ? AND id <= ?)",
                )
                .bind::<Text, _>(aggregate_type.to_owned())
                .bind::<BigInt, _>(cursor)
                .bind::<BigInt, _>(advanced),
            )?;
            current = advanced;
        }
        if only == Some(aggregate_type) {
            only_cursor = Some(current);
        }
    }
    Ok((outcome, only_cursor))
}

#[cfg(test)]
impl SqliteEventStore {
    /// Read `AfterCheckpoints` in ranges of `ids`, calling `between_pages`
    /// after each range but the last.
    fn with_projection_paging(
        mut self,
        ids: i32,
        between_pages: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Self {
        self.paging = ProjectionPaging { ids, between_pages };
        self
    }
}

fn required_signature(
    record: &EventRecord,
    aggregate_id: &str,
    sequence: i64,
) -> EventStoreResult<EventSignature> {
    let _key_id = record.integrity_key_id.as_ref().ok_or_else(|| {
        EventStoreError::from(IntegrityError::BrokenAt {
            aggregate_id: aggregate_id.to_string(),
            sequence,
        })
    })?;

    record
        .integrity_signature
        .as_ref()
        .map(|s| EventSignature(s.clone()))
        .ok_or_else(|| {
            EventStoreError::from(IntegrityError::BrokenAt {
                aggregate_id: aggregate_id.to_string(),
                sequence,
            })
        })
}

fn verify_integrity_records(
    integrity: &IntegrityConfig,
    records: &[EventRecord],
    previous_signature: EventSignature,
) -> EventStoreResult<Vec<Event>> {
    let mut previous = previous_signature;
    let mut events = Vec::with_capacity(records.len());

    for record in records {
        let event = record.to_event()?;
        let claimed = required_signature(record, &event.aggregate_id, event.sequence)?;
        integrity.verify(&previous, &event, &claimed)?;

        previous = claimed;
        events.push(event);
    }

    Ok(events)
}

fn previous_signature_for_aggregate(
    conn: &mut SqliteConnection,
    aggregate_type: Option<&str>,
    aggregate_id: &str,
    before_sequence: i64,
) -> EventStoreResult<EventSignature> {
    if before_sequence <= 1 {
        return Ok(EventSignature::genesis());
    }

    let mut query = events::table
        .filter(events::aggregate_id.eq(aggregate_id))
        .filter(events::sequence.lt(before_sequence))
        .into_boxed();
    if let Some(aggregate_type) = aggregate_type {
        query = query.filter(events::aggregate_type.eq(aggregate_type));
    }
    let record = query
        .order(events::sequence.desc())
        .first::<EventRecord>(conn)
        .optional()
        .map_err(|e| database_error(e.to_string()))?;

    match record {
        Some(record) => required_signature(&record, aggregate_id, record.sequence),
        None => Ok(EventSignature::genesis()),
    }
}

/// Stored integrity signature of the event at exactly `sequence`, if present.
fn event_signature_at(
    conn: &mut SqliteConnection,
    aggregate_type: &str,
    aggregate_id: &str,
    sequence: i64,
) -> EventStoreResult<Option<EventSignature>> {
    let record = events::table
        .filter(events::aggregate_type.eq(aggregate_type))
        .filter(events::aggregate_id.eq(aggregate_id))
        .filter(events::sequence.eq(sequence))
        .first::<EventRecord>(conn)
        .optional()
        .map_err(|e| database_error(e.to_string()))?;
    record
        .map(|record| required_signature(&record, aggregate_id, sequence))
        .transpose()
}

/// Upsert one snapshot per stream. With an integrity key the state carries a
/// MAC bound to the event signature at `snapshot.version` (`signature` when the
/// caller already has it, else read from the events table).
fn upsert_snapshot(
    conn: &mut SqliteConnection,
    integrity: Option<&IntegrityConfig>,
    snapshot: &Snapshot,
    signature: Option<EventSignature>,
) -> EventStoreResult<()> {
    let sealed;
    let snapshot = match integrity {
        Some(integrity) => {
            let signature = match signature {
                Some(signature) => signature,
                None => event_signature_at(
                    conn,
                    &snapshot.aggregate_type,
                    &snapshot.aggregate_id,
                    snapshot.version,
                )?
                .ok_or_else(|| {
                    EventStoreError::from(IntegrityError::BrokenAt {
                        aggregate_id: snapshot.aggregate_id.clone(),
                        sequence: snapshot.version,
                    })
                })?,
            };
            sealed = seal_snapshot(
                integrity.chain.as_ref(),
                &integrity.key_id,
                snapshot,
                &signature,
            )?;
            &sealed
        }
        None => snapshot,
    };
    let record = NewSnapshotRecord::from_snapshot(snapshot)?;
    // One row per stream; never replace a newer snapshot with an older one.
    diesel::sql_query(
        "INSERT INTO snapshots (aggregate_id, aggregate_type, version, state, created_at)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT (aggregate_type, aggregate_id) DO UPDATE
           SET version = excluded.version,
               state = excluded.state,
               created_at = excluded.created_at
           WHERE snapshots.version <= excluded.version",
    )
    .bind::<diesel::sql_types::Text, _>(&record.aggregate_id)
    .bind::<diesel::sql_types::Text, _>(&record.aggregate_type)
    .bind::<diesel::sql_types::BigInt, _>(record.version)
    .bind::<diesel::sql_types::Text, _>(&record.state)
    .bind::<diesel::sql_types::BigInt, _>(record.created_at)
    .execute(conn)
    .map(drop)
    .map_err(|e| database_error(e.to_string()))
}

/// Decode a stored snapshot. With an integrity key, a snapshot whose MAC does
/// not verify against the event chain is treated as absent (→ replay).
fn read_snapshot(
    conn: &mut SqliteConnection,
    integrity: Option<&IntegrityConfig>,
    record: SnapshotRecord,
) -> EventStoreResult<Option<Snapshot>> {
    let snapshot = record.to_snapshot()?;
    let Some(integrity) = integrity else {
        return Ok(Some(snapshot));
    };
    let signature = match event_signature_at(
        conn,
        &snapshot.aggregate_type,
        &snapshot.aggregate_id,
        snapshot.version,
    ) {
        Ok(Some(signature)) => signature,
        Ok(None) | Err(EventStoreError::Integrity { .. }) => return Ok(None),
        Err(error) => return Err(error),
    };
    let opened = open_sealed_snapshot(integrity.chain.as_ref(), snapshot, &signature);
    if opened.is_none() {
        tracing::warn!("snapshot failed integrity verification; replaying events");
    }
    Ok(opened)
}

fn verify_stream_integrity_records(
    conn: &mut SqliteConnection,
    integrity: &IntegrityConfig,
    records: &[EventRecord],
) -> EventStoreResult<Vec<Event>> {
    use std::collections::HashMap;

    let mut previous_by_aggregate: HashMap<(String, String), EventSignature> = HashMap::new();
    let mut events = Vec::with_capacity(records.len());

    for record in records {
        let event = record.to_event()?;
        let stream = (event.aggregate_type.clone(), event.aggregate_id.clone());
        let previous = match previous_by_aggregate.get(&stream) {
            Some(sig) => sig.clone(),
            None => previous_signature_for_aggregate(
                conn,
                Some(&event.aggregate_type),
                &event.aggregate_id,
                event.sequence,
            )?,
        };

        let claimed = required_signature(record, &event.aggregate_id, event.sequence)?;
        integrity.verify(&previous, &event, &claimed)?;

        previous_by_aggregate.insert(stream, claimed);
        events.push(event);
    }

    Ok(events)
}

/// `last_sequence` of the projection's checkpoint for one aggregate, 0 when
/// it has none.
fn checkpoint_floor(
    conn: &mut SqliteConnection,
    projection: &str,
    (aggregate_type, aggregate_id): &(String, String),
) -> EventStoreResult<i64> {
    projection_checkpoints::table
        .filter(projection_checkpoints::projection.eq(projection))
        .filter(projection_checkpoints::aggregate_type.eq(aggregate_type))
        .filter(projection_checkpoints::aggregate_id.eq(aggregate_id))
        .select(projection_checkpoints::last_sequence)
        .first::<i64>(conn)
        .optional()
        .map(|floor| floor.unwrap_or(0))
        .map_err(|e| EventStoreError::database(e.to_string()))
}

/// Chain-verify the stored events of one aggregate with sequences `from..=to`
/// (events a type-filtered read skipped) and return the last one's signature,
/// the predecessor of the event at `to + 1`.
fn verify_skipped_records(
    conn: &mut SqliteConnection,
    integrity: &IntegrityConfig,
    (aggregate_type, aggregate_id): &(String, String),
    from: i64,
    to: i64,
) -> EventStoreResult<EventSignature> {
    let skipped: Vec<EventRecord> = events::table
        .filter(events::aggregate_type.eq(aggregate_type))
        .filter(events::aggregate_id.eq(aggregate_id))
        .filter(events::sequence.between(from, to))
        .order(events::sequence.asc())
        .load(conn)
        .map_err(|e| EventStoreError::database(e.to_string()))?;
    let mut previous =
        previous_signature_for_aggregate(conn, Some(aggregate_type), aggregate_id, from)?;
    for record in &skipped {
        let event = record.to_event()?;
        let claimed = required_signature(record, aggregate_id, event.sequence)?;
        integrity.verify(&previous, &event, &claimed)?;
        previous = claimed;
    }
    Ok(previous)
}

/// Verifies a stream read that may skip sequences within an aggregate (events
/// of other types filtered out), one page of records after another. Every
/// event is checked against its immediate predecessor, and so is every stored
/// event the read skipped between the aggregate's floor (its checkpoint for
/// `projection`, else 0) and the last event returned: a handled event retyped
/// to an unhandled type fails the read instead of being passed over. The last
/// event verified per aggregate is kept across pages, so a predecessor read in
/// an earlier page is still the one the next event is chained to.
struct FilteredStreamVerifier<'a> {
    integrity: &'a IntegrityConfig,
    projection: Option<&'a str>,
    last_by_aggregate: std::collections::HashMap<(String, String), (i64, EventSignature)>,
}

impl<'a> FilteredStreamVerifier<'a> {
    fn new(integrity: &'a IntegrityConfig, projection: Option<&'a str>) -> Self {
        Self {
            integrity,
            projection,
            last_by_aggregate: std::collections::HashMap::new(),
        }
    }

    fn verify(
        &mut self,
        conn: &mut SqliteConnection,
        records: &[EventRecord],
    ) -> EventStoreResult<Vec<Event>> {
        let integrity = self.integrity;
        let mut events = Vec::with_capacity(records.len());
        for record in records {
            let event = record.to_event()?;
            let stream = (event.aggregate_type.clone(), event.aggregate_id.clone());
            let (after, signature) = match self.last_by_aggregate.get(&stream) {
                Some((sequence, signature)) => (*sequence, Some(signature.clone())),
                None => match self.projection {
                    Some(projection) => (checkpoint_floor(conn, projection, &stream)?, None),
                    None => (0, None),
                },
            };
            let previous = match signature {
                Some(signature) if after + 1 == event.sequence => signature,
                _ if after + 1 < event.sequence => {
                    verify_skipped_records(conn, integrity, &stream, after + 1, event.sequence - 1)?
                }
                _ => previous_signature_for_aggregate(
                    conn,
                    Some(&event.aggregate_type),
                    &event.aggregate_id,
                    event.sequence,
                )?,
            };

            let claimed = required_signature(record, &event.aggregate_id, event.sequence)?;
            integrity.verify(&previous, &event, &claimed)?;

            self.last_by_aggregate
                .insert(stream, (event.sequence, claimed));
            events.push(event);
        }
        Ok(events)
    }
}

/// Width, in `events.id` values, of one statement of an `AfterCheckpoints`
/// read. In rollback-journal mode a running SELECT holds the file's shared
/// lock and every commit waits for it, so the periodic catch-up pass reads in
/// short statements instead of one scan of the log; writers commit between
/// them. A range, not a `LIMIT`: a keyset page that matches nothing still
/// scans to the end of the table, a range stops at its upper id.
pub(crate) const PROJECTION_READ_PAGE: i32 = 10_000;

/// How `stream_for_projection` splits an `AfterCheckpoints` read.
#[derive(Clone)]
struct ProjectionPaging {
    /// Ids per statement.
    ids: i32,
    /// Called after each page, with no statement running (tests only).
    #[cfg(test)]
    between_pages: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for ProjectionPaging {
    fn default() -> Self {
        Self {
            ids: PROJECTION_READ_PAGE,
            #[cfg(test)]
            between_pages: None,
        }
    }
}

fn map_projection_read_error(error: diesel::result::Error) -> EventStoreError {
    let message = error.to_string();
    if message.contains("no such table: projection_checkpoints") {
        EventStoreError::database(read_model_store::MISSING_CHECKPOINTS_TABLE.to_string())
    } else {
        EventStoreError::database(message)
    }
}

/// Handled events with `low < id <= high` past `projection`'s checkpoint for
/// their aggregate (every event of aggregates without one), in id order.
fn load_after_checkpoints_page(
    conn: &mut SqliteConnection,
    event_types: &[String],
    projection: &str,
    (low, high): (i32, i32),
) -> EventStoreResult<Vec<EventRecord>> {
    events::table
        .left_join(
            projection_checkpoints::table.on(projection_checkpoints::projection
                .eq(projection)
                .and(projection_checkpoints::aggregate_type.eq(events::aggregate_type))
                .and(projection_checkpoints::aggregate_id.eq(events::aggregate_id))
                .and(projection_checkpoints::aggregate_type.ne(""))),
        )
        .filter(events::event_type.eq_any(event_types))
        .filter(events::id.gt(low))
        .filter(events::id.le(high))
        .filter(
            projection_checkpoints::last_sequence
                .nullable()
                .is_null()
                .or(events::sequence
                    .nullable()
                    .gt(projection_checkpoints::last_sequence.nullable())),
        )
        .select(events::all_columns)
        .order(events::id.asc())
        .load(conn)
        .map_err(map_projection_read_error)
}

/// An `AfterCheckpoints` read in id ranges of `paging.ids`, from the lowest id
/// to the highest one stored when the read starts, each its own statement and
/// read permit, so the file is never held for the whole read. Events appended
/// meanwhile are left to the next pass. Ranges are read in order and their
/// results concatenated, so the result is ordered by id as a single read's.
///
/// Correctness does not depend on ids being commit order: an event committed
/// below a range already read is missed by this read only. The checkpoint
/// join is evaluated per range, so one aggregate's rows can be filtered
/// against different checkpoints and the result can have holes. Neither
/// matters: the engine uses this read only to pick aggregates with pending
/// events and loads each one's events again from its checkpoint before
/// applying them (an aggregate with no event in this read waits for the next
/// pass, its checkpoint unmoved).
fn read_after_checkpoints_paged(
    conn: &mut SqliteConnection,
    gate: &file_gate::FileGate,
    integrity: Option<&IntegrityConfig>,
    event_types: &[String],
    projection: &str,
    paging: &ProjectionPaging,
) -> EventStoreResult<Vec<Event>> {
    let (first, last) = {
        let _reading = gate.read(conn);
        events::table
            .select((diesel::dsl::min(events::id), diesel::dsl::max(events::id)))
            .first::<(Option<i32>, Option<i32>)>(conn)
            .map_err(|e| EventStoreError::database(e.to_string()))?
    };
    let mut verifier =
        integrity.map(|integrity| FilteredStreamVerifier::new(integrity, Some(projection)));
    let mut events = Vec::new();
    // An empty log still runs one (empty) statement, so a missing checkpoints
    // table is reported as for a non-empty one.
    let last = last.unwrap_or(0);
    let mut low = first.map_or(0, |first| first.saturating_sub(1));
    loop {
        let high = low.saturating_add(paging.ids.max(1)).min(last);
        {
            let _reading = gate.read(conn);
            let records = load_after_checkpoints_page(conn, event_types, projection, (low, high))?;
            match verifier.as_mut() {
                Some(verifier) => events.extend(verifier.verify(conn, &records)?),
                None => {
                    for record in &records {
                        events.push(record.to_event()?);
                    }
                }
            }
        }
        if high >= last {
            return Ok(events);
        }
        #[cfg(test)]
        if let Some(between_pages) = &paging.between_pages {
            between_pages();
        }
        low = high;
    }
}

#[async_trait]
impl EventStore for SqliteEventStore {
    async fn append(
        &self,
        aggregate_id: &str,
        version_check: VersionCheck,
        new_events: Vec<Event>,
    ) -> EventStoreResult<()> {
        let aggregate_type = new_events
            .first()
            .map(|event| event.aggregate_type.clone())
            .unwrap_or_default();
        self.append_to(&aggregate_type, aggregate_id, version_check, new_events)
            .await
    }

    fn supports_durable_publication(&self) -> bool {
        true
    }

    async fn append_to(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version_check: VersionCheck,
        new_events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.append_internal(
            AppendRequest::new(aggregate_type, aggregate_id, version_check, new_events)
                .with_queue_publication(false),
        )
        .await
    }

    async fn append_to_with_publication(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version_check: VersionCheck,
        new_events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.append_internal(
            AppendRequest::new(aggregate_type, aggregate_id, version_check, new_events)
                .with_queue_publication(true),
        )
        .await
    }

    /// Events, their personal fields, publication markers, and the snapshot commit in one
    /// transaction.
    async fn append_request(&self, request: AppendRequest<'_>) -> EventStoreResult<()> {
        self.append_internal(request).await
    }

    /// Every request in one `BEGIN IMMEDIATE` transaction, snapshots included. The transaction
    /// holds SQLite's write lock from its start, so two of them never wait for each other in a
    /// circle.
    async fn append_batch(&self, requests: Vec<AppendRequest<'_>>) -> Result<(), BatchAppendError> {
        validate_batch(&requests)?;
        if requests.iter().all(|request| request.events.is_empty()) {
            return Ok(());
        }
        // The ids are not remembered in this store's ledger: each type's own command bus
        // acknowledges them, through its own store, which finds them in `events`. For the same
        // reason the ledger cannot say that a type has its cursor (only the type's relay would
        // notice a missing one), so every transaction makes sure of it.
        let requests = requests.into_iter().map(OwnedAppend::from).collect();
        self.write_appends(requests, true).await.map(drop)
    }

    fn supports_personal_data(&self) -> bool {
        self.forgettable
    }

    async fn personal_data(&self, event_ids: &[Uuid]) -> EventStoreResult<Vec<PersonalLookup>> {
        self.look_up_personal(event_ids).await
    }

    async fn erase_subject(&self, subject_id: &str) -> EventStoreResult<ErasureReport> {
        self.erase_personal(subject_id).await
    }

    async fn transaction_scope(&self) -> EventStoreResult<Option<TransactionScope>> {
        let (gate, pool) = (self.gate.clone(), self.pool.clone());
        let file = tokio::task::spawn_blocking(move || gate.file_identity(&pool))
            .await
            .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
            .map_err(database_error)?;
        // A database in memory belongs to its pool.
        let database = match file {
            Some(file) => format!("file:{file:x}"),
            None => format!("memory:{:p}", Arc::as_ptr(&self.pool)),
        };
        let signing = match &self.integrity {
            Some(integrity) => signing_fingerprint(
                integrity.chain.as_ref(),
                &integrity.key_id,
                integrity.sign_actor,
            )?,
            None => String::new(),
        };
        Ok(Some(TransactionScope::new(format!(
            "sqlite|{database}|{signing}{}",
            if self.forgettable { "|personal" } else { "" }
        ))))
    }

    /// Buffers the acknowledgements in memory and schedules a batched background flush.
    /// Writes nothing on the caller's path.
    async fn acknowledge_publications(&self, event_ids: &[Uuid]) -> EventStoreResult<()> {
        let unknown: Vec<String> = event_ids
            .iter()
            .filter(|id| !self.publication.acknowledge_stashed(**id))
            .map(Uuid::to_string)
            .collect();
        if !unknown.is_empty() {
            // Appended by another process (or before a restart): look up type and id.
            let pool = self.pool.clone();
            let gate = self.gate.clone();
            let positions =
                tokio::task::spawn_blocking(move || -> EventStoreResult<Vec<EventPosition>> {
                    let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
                    let _reading = gate.read(&mut conn);
                    diesel::sql_query(
                        "SELECT aggregate_type, id FROM events \
                     WHERE event_id IN (SELECT value FROM json_each(?))",
                    )
                    .bind::<diesel::sql_types::Text, _>(
                        serde_json::to_string(&unknown)
                            .map_err(|e| EventStoreError::serialization(e.to_string()))?,
                    )
                    .load(&mut *conn)
                    .map_err(|e| database_error(e.to_string()))
                })
                .await
                .map_err(|e| EventStoreError::other(e.to_string()))??;
            for position in positions {
                self.publication
                    .acknowledge(position.aggregate_type, position.id);
            }
        }
        let store = self.clone();
        arc_core::publication::schedule_ack_flush(&self.publication, self.ack_flush, move || {
            let store = store.clone();
            async move { store.flush_publication_cursor().await }
        })
        .await;
        Ok(())
    }

    async fn flush_publications(&self) -> EventStoreResult<()> {
        self.flush_publication_cursor().await
    }

    /// Events of the type after its cursor without an acknowledgement, in append order,
    /// stopping at the first one inside the grace window. Flushes this process's buffered
    /// acknowledgements of the type first.
    async fn pending_publications(
        &self,
        aggregate_type: &str,
        limit: usize,
    ) -> EventStoreResult<Vec<Event>> {
        let Some(cursor) = self.flush_cursors(Some(aggregate_type)).await? else {
            return Ok(Vec::new());
        };
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let owned_type = aggregate_type.to_string();
        let rows = tokio::task::spawn_blocking(move || -> EventStoreResult<Vec<PendingRow>> {
            let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
            let _reading = gate.read(&mut conn);
            diesel::sql_query(
                "SELECT e.aggregate_id, e.sequence, e.timestamp_utc_us FROM events e \
                 WHERE e.aggregate_type = ? AND e.id > ? AND NOT EXISTS \
                 (SELECT 1 FROM event_publication_acks a WHERE a.id = e.id) \
                 ORDER BY e.id LIMIT ?",
            )
            .bind::<diesel::sql_types::Text, _>(&owned_type)
            .bind::<diesel::sql_types::BigInt, _>(cursor)
            .bind::<diesel::sql_types::BigInt, _>(limit.min(1000) as i64)
            .load(&mut *conn)
            .map_err(|e| database_error(e.to_string()))
        })
        .await
        .map_err(|e| EventStoreError::other(e.to_string()))??;
        let mut pending = Vec::with_capacity(rows.len());
        for row in rows {
            if arc_core::publication::in_grace_window(row.timestamp_utc_us, self.grace) {
                break;
            }
            let event = self
                .load_event(aggregate_type, &row.aggregate_id, row.sequence)
                .await?
                .ok_or_else(|| {
                    EventStoreError::other("queued event is missing from authoritative store")
                })?;
            pending.push(event);
        }
        Ok(pending)
    }

    async fn acknowledge_publication(&self, event_id: Uuid) -> EventStoreResult<()> {
        self.acknowledge_publications(&[event_id]).await
    }

    async fn load(&self, aggregate_id: &str) -> EventStoreResult<Vec<Event>> {
        self.load_from(aggregate_id, 1).await
    }

    async fn load_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<Vec<Event>> {
        self.load_stream_from(aggregate_type, aggregate_id, 1).await
    }

    async fn load_event(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        sequence: i64,
    ) -> EventStoreResult<Option<Event>> {
        let aggregate_type = aggregate_type.to_string();
        let aggregate_id = aggregate_id.to_string();
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let integrity = self.integrity.clone();

        tokio::task::spawn_blocking(move || {
            use diesel::connection::AnsiTransactionManager;
            use diesel::connection::TransactionManager;

            let mut conn = pool
                .get()
                .map_err(|e| database_error(format!("Failed to get connection: {}", e)))?;
            let _reading = gate.read(&mut conn);

            AnsiTransactionManager::begin_transaction(&mut *conn)
                .map_err(|e| database_error(e.to_string()))?;

            let result = (|| -> EventStoreResult<Option<Event>> {
                let record = events::table
                    .filter(events::aggregate_type.eq(&aggregate_type))
                    .filter(events::aggregate_id.eq(&aggregate_id))
                    .filter(events::sequence.eq(sequence))
                    .first::<EventRecord>(&mut *conn)
                    .optional()
                    .map_err(|e| database_error(e.to_string()))?;

                let Some(record) = record else {
                    return Ok(None);
                };

                match integrity.as_ref() {
                    Some(integrity) => {
                        let previous = previous_signature_for_aggregate(
                            &mut conn,
                            Some(&aggregate_type),
                            &aggregate_id,
                            sequence,
                        )?;
                        verify_integrity_records(integrity, &[record], previous)
                            .map(|mut events| events.pop())
                    }
                    None => record.to_event().map(Some),
                }
            })();

            match result {
                Ok(event) => {
                    AnsiTransactionManager::commit_transaction(&mut *conn)
                        .map_err(|e| database_error(e.to_string()))?;
                    Ok(event)
                }
                Err(error) => {
                    let _ = AnsiTransactionManager::rollback_transaction(&mut *conn);
                    Err(error)
                }
            }
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
    }

    async fn load_from(
        &self,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> EventStoreResult<Vec<Event>> {
        let aggregate_id = aggregate_id.to_string();
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let integrity = self.integrity.clone();

        tokio::task::spawn_blocking(move || {
            let mut conn = pool
                .get()
                .map_err(|e| database_error(format!("Failed to get connection: {}", e)))?;
            let _reading = gate.read(&mut conn);

            let records: Vec<EventRecord> = events::table
                .filter(events::aggregate_id.eq(&aggregate_id))
                .filter(events::sequence.ge(from_sequence))
                .order(events::sequence.asc())
                .load(&mut conn)
                .map_err(|e| database_error(e.to_string()))?;

            match integrity.as_ref() {
                Some(integrity) => {
                    let previous = previous_signature_for_aggregate(
                        &mut conn,
                        None,
                        &aggregate_id,
                        from_sequence,
                    )?;
                    verify_integrity_records(integrity, &records, previous)
                }
                None => records.iter().map(|r| r.to_event()).collect(),
            }
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
    }

    async fn load_stream_from(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> EventStoreResult<Vec<Event>> {
        let aggregate_type = aggregate_type.to_string();
        let aggregate_id = aggregate_id.to_string();
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let integrity = self.integrity.clone();

        tokio::task::spawn_blocking(move || {
            let mut conn = pool
                .get()
                .map_err(|e| database_error(format!("Failed to get connection: {}", e)))?;
            let _reading = gate.read(&mut conn);

            let records: Vec<EventRecord> = events::table
                .filter(events::aggregate_type.eq(&aggregate_type))
                .filter(events::aggregate_id.eq(&aggregate_id))
                .filter(events::sequence.ge(from_sequence))
                .order(events::sequence.asc())
                .load(&mut conn)
                .map_err(|e| database_error(e.to_string()))?;

            match integrity.as_ref() {
                Some(integrity) => {
                    let previous = previous_signature_for_aggregate(
                        &mut conn,
                        Some(&aggregate_type),
                        &aggregate_id,
                        from_sequence,
                    )?;
                    verify_integrity_records(integrity, &records, previous)
                }
                None => records.iter().map(|record| record.to_event()).collect(),
            }
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
    }

    async fn stream_all(&self, from_position: i64) -> EventStoreResult<Vec<Event>> {
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let integrity = self.integrity.clone();

        tokio::task::spawn_blocking(move || {
            let mut conn = pool
                .get()
                .map_err(|e| database_error(format!("Failed to get connection: {}", e)))?;
            let _reading = gate.read(&mut conn);

            let records: Vec<EventRecord> = events::table
                .filter(events::id.ge(from_position as i32))
                .order(events::id.asc())
                .load(&mut conn)
                .map_err(|e| database_error(e.to_string()))?;

            match integrity.as_ref() {
                Some(integrity) => verify_stream_integrity_records(&mut conn, integrity, &records),
                None => records.iter().map(|r| r.to_event()).collect(),
            }
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
    }

    async fn stream_for_projection(
        &self,
        event_types: &[String],
        read: ProjectionRead<'_>,
    ) -> EventStoreResult<Vec<Event>> {
        if event_types.is_empty() {
            return Ok(Vec::new());
        }
        let event_types = event_types.to_vec();
        let projection = match read {
            ProjectionRead::All => None,
            ProjectionRead::AfterCheckpoints { projection } => Some(projection.to_string()),
        };
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let integrity = self.integrity.clone();
        let paging = self.paging.clone();

        tokio::task::spawn_blocking(move || {
            let mut conn = pool.get().map_err(|e| {
                EventStoreError::database(format!("Failed to get connection: {}", e))
            })?;
            let Some(projection) = projection else {
                // `All` is a rebuild's read (startup or forced), not the
                // periodic pass: one statement, so it is one snapshot of the
                // log whatever order ids were committed in.
                let _reading = gate.read(&mut conn);
                let records: Vec<EventRecord> = events::table
                    .filter(events::event_type.eq_any(&event_types))
                    .order(events::id.asc())
                    .load(&mut conn)
                    .map_err(map_projection_read_error)?;
                return match integrity.as_deref() {
                    Some(integrity) => {
                        FilteredStreamVerifier::new(integrity, None).verify(&mut conn, &records)
                    }
                    None => records.iter().map(|r| r.to_event()).collect(),
                };
            };
            read_after_checkpoints_paged(
                &mut conn,
                &gate,
                integrity.as_deref(),
                &event_types,
                &projection,
                &paging,
            )
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
    }

    async fn get_version(&self, aggregate_id: &str) -> EventStoreResult<i64> {
        let aggregate_id = aggregate_id.to_string();
        let pool = self.pool.clone();
        let gate = self.gate.clone();

        tokio::task::spawn_blocking(move || {
            let mut conn = pool
                .get()
                .map_err(|e| database_error(format!("Failed to get connection: {}", e)))?;
            let _reading = gate.read(&mut conn);

            let version = events::table
                .filter(events::aggregate_id.eq(&aggregate_id))
                .select(diesel::dsl::max(events::sequence))
                .first::<Option<i64>>(&mut conn)
                .map_err(|e| database_error(e.to_string()))?
                .unwrap_or(0);

            Ok(version)
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
    }

    async fn get_stream_version(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<i64> {
        let aggregate_type = aggregate_type.to_string();
        let aggregate_id = aggregate_id.to_string();
        let pool = self.pool.clone();
        let gate = self.gate.clone();

        tokio::task::spawn_blocking(move || {
            let mut conn = pool
                .get()
                .map_err(|e| database_error(format!("Failed to get connection: {}", e)))?;
            let _reading = gate.read(&mut conn);
            events::table
                .filter(events::aggregate_type.eq(&aggregate_type))
                .filter(events::aggregate_id.eq(&aggregate_id))
                .select(diesel::dsl::max(events::sequence))
                .first::<Option<i64>>(&mut conn)
                .map(|version| version.unwrap_or(0))
                .map_err(|e| database_error(e.to_string()))
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
    }

    async fn save_snapshot(&self, snapshot: &Snapshot) -> EventStoreResult<()> {
        let snapshot = snapshot.clone();
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let integrity = self.integrity.clone();

        tokio::task::spawn_blocking(move || -> EventStoreResult<()> {
            let permit = gate.write(&pool);
            let mut conn = pool
                .get()
                .map_err(|e| database_error(format!("Failed to get connection: {}", e)))?;

            // One snapshot per aggregate: replace the stored row in place rather
            // than accumulating stale versions.
            let result =
                crate::connection::write_transaction(&mut conn, &permit, database_error, |conn| {
                    upsert_snapshot(conn, integrity.as_deref(), &snapshot, None)
                });
            permit.finish(&result);
            result
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
    }

    async fn load_snapshot(&self, aggregate_id: &str) -> EventStoreResult<Option<Snapshot>> {
        self.read_snapshot_row(None, aggregate_id).await
    }

    async fn load_snapshot_for(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<Option<Snapshot>> {
        self.read_snapshot_row(Some(aggregate_type), aggregate_id)
            .await
    }
}

impl SqliteEventStore {
    async fn read_snapshot_row(
        &self,
        aggregate_type: Option<&str>,
        aggregate_id: &str,
    ) -> EventStoreResult<Option<Snapshot>> {
        let aggregate_type = aggregate_type.map(str::to_string);
        let aggregate_id = aggregate_id.to_string();
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let integrity = self.integrity.clone();

        tokio::task::spawn_blocking(move || {
            let mut conn = pool
                .get()
                .map_err(|e| database_error(format!("Failed to get connection: {}", e)))?;
            let _reading = gate.read(&mut conn);

            let mut query = snapshots::table
                .filter(snapshots::aggregate_id.eq(&aggregate_id))
                .into_boxed();
            if let Some(aggregate_type) = aggregate_type.as_ref() {
                query = query.filter(snapshots::aggregate_type.eq(aggregate_type));
            }
            let record: Option<SnapshotRecord> = query
                .first::<SnapshotRecord>(&mut conn)
                .optional()
                .map_err(|e| database_error(e.to_string()))?;

            match record {
                Some(record) => read_snapshot(&mut conn, integrity.as_deref(), record),
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {}", e)))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arc_core::audit::AuditMetadata;
    use serde_json::json;

    async fn setup_test_store() -> SqliteEventStore {
        let manager = ConnectionManager::<SqliteConnection>::new(":memory:");
        let pool = Pool::builder()
            .max_size(1)
            .build(manager)
            .expect("Failed to create pool");

        let mut conn = pool.get().expect("Failed to get connection");
        crate::test_support::migrate(&mut conn);
        drop(conn);

        // Tests of other behaviour see pending events at once; the grace window has its own.
        SqliteEventStore::with_pool(pool).with_publication_grace(Duration::ZERO)
    }

    async fn setup_integrity_test_store() -> SqliteEventStore {
        let manager = ConnectionManager::<SqliteConnection>::new(":memory:");
        let pool = Pool::builder()
            .max_size(1)
            .build(manager)
            .expect("Failed to create pool");

        let mut conn = pool.get().expect("Failed to get connection");
        crate::test_support::migrate(&mut conn);
        drop(conn);

        SqliteEventStore::with_pool_and_integrity_key(pool, integrity_key(), "test-key")
            .expect("integrity store")
    }

    fn integrity_key() -> Vec<u8> {
        b"012345678901234567890123456789AB".to_vec()
    }

    /// Helper: build an event with stamped audit.
    fn stamped_event(
        agg_type: &str,
        agg_id: &str,
        sequence: i64,
        event_type: &str,
        payload: serde_json::Value,
    ) -> Event {
        Event::new(NewEvent {
            aggregate_type: agg_type,
            aggregate_id: agg_id,
            sequence,
            event_type,
            payload,
        })
        .with_audit(AuditMetadata::test_default())
    }

    #[derive(QueryableByName, Debug)]
    struct SignatureRow {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        integrity_signature: Option<String>,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        integrity_key_id: Option<String>,
    }

    #[derive(Default)]
    struct PublicationBus {
        fail_ack: std::sync::atomic::AtomicBool,
        delivered: std::sync::Mutex<Vec<Event>>,
    }

    #[async_trait]
    impl arc_core::event_bus::EventBus for PublicationBus {
        async fn publish(&self, events: Vec<Event>) -> arc_core::event_bus::EventBusResult<()> {
            self.delivered.lock().unwrap().extend(events);
            if self.fail_ack.load(std::sync::atomic::Ordering::SeqCst) {
                Err(arc_core::event_bus::EventBusError::other(
                    "injected lost broker ack",
                ))
            } else {
                Ok(())
            }
        }
        async fn subscribe(
            &mut self,
            _: Box<dyn arc_core::event_bus::EventHandler>,
        ) -> arc_core::event_bus::EventBusResult<()> {
            Ok(())
        }
    }

    #[derive(Clone)]
    struct PublicationCommand;
    impl arc_core::aggregate::Command for PublicationCommand {
        fn aggregate_id(&self) -> &str {
            "command-recovery"
        }
    }
    #[derive(Default, Serialize, Deserialize)]
    struct PublicationAggregate {
        version: i64,
    }
    #[async_trait]
    impl arc_core::aggregate::Aggregate for PublicationAggregate {
        type Command = PublicationCommand;
        type Event = ();
        type Error = std::io::Error;
        fn aggregate_type() -> &'static str {
            "PublicationTest"
        }
        fn version(&self) -> i64 {
            self.version
        }
        async fn handle(&self, _: PublicationCommand) -> Result<Vec<Event>, Self::Error> {
            Ok(vec![Event::new(NewEvent {
                aggregate_type: "PublicationTest",
                aggregate_id: "command-recovery",
                sequence: self.version + 1,
                event_type: "Changed",
                payload: json!({}),
            })])
        }
        fn apply(&mut self, event: &Event) {
            self.version = event.sequence;
        }
    }

    #[tokio::test]
    async fn durable_command_returns_committed_success_after_publish_ack_failure() {
        use arc_core::command_bus::{CommandBus, CommandContext};
        use arc_core::publication::relay_pending_publications;
        let store = setup_test_store().await;
        let offline_bus = PublicationBus::default();
        offline_bus
            .fail_ack
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let command_bus =
            CommandBus::<PublicationAggregate>::new(Box::new(store.clone()), Box::new(offline_bus))
                .with_durable_publication()
                .unwrap();
        let committed = command_bus
            .dispatch(PublicationCommand, CommandContext::for_actor("test"))
            .await
            .unwrap();
        assert_eq!(committed.len(), 1);
        assert_eq!(
            store
                .pending_publications("PublicationTest", 100)
                .await
                .unwrap(),
            committed
        );
        let recovered_bus = PublicationBus::default();
        assert_eq!(
            relay_pending_publications(&store, &recovered_bus, "PublicationTest", 100)
                .await
                .unwrap(),
            1
        );
        assert_eq!(*recovered_bus.delivered.lock().unwrap(), committed);
        assert!(store
            .pending_publications("PublicationTest", 100)
            .await
            .unwrap()
            .is_empty());
    }

    struct RemoveDatabase(std::path::PathBuf);
    impl Drop for RemoveDatabase {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[tokio::test]
    async fn durable_publication_survives_reopen_and_lost_ack_with_same_event_id() {
        use arc_core::publication::relay_pending_publications;
        use diesel::connection::SimpleConnection;
        let path = std::env::temp_dir().join(format!("arc-publication-{}.sqlite", Uuid::new_v4()));
        let _cleanup = RemoveDatabase(path.clone());
        let url = path.to_str().unwrap();
        let event = stamped_event("User", "recover", 1, "UserCreated", json!({"name": "Ada"}))
            .with_stored_timestamp_precision();
        {
            let store = SqliteEventStore::new(url)
                .await
                .unwrap()
                .with_publication_grace(Duration::ZERO);
            let mut conn = store.pool.get().unwrap();
            crate::test_support::migrate(&mut conn);
            conn.batch_execute("PRAGMA journal_mode=WAL;").unwrap();
            drop(conn);
            store
                .append_to_with_publication(
                    "User",
                    "recover",
                    VersionCheck::New,
                    vec![event.clone()],
                )
                .await
                .unwrap();
            let other = stamped_event("Product", "other", 1, "ProductCreated", json!({}));
            store
                .append_to_with_publication("Product", "other", VersionCheck::New, vec![other])
                .await
                .unwrap();
            // Crash window: dropping every store handle right after the commit, with no flush,
            // models a process stopping before it ever attempts publication. The append
            // transactions seeded the cursors, so another process still relays the events.
        }
        let store = SqliteEventStore::new(url)
            .await
            .unwrap()
            .with_publication_grace(Duration::ZERO);
        assert_eq!(
            store.pending_publications("User", 0).await.unwrap().len(),
            0
        );
        assert_eq!(
            store.pending_publications("User", 1).await.unwrap(),
            vec![event.clone()]
        );
        let bus = PublicationBus::default();
        bus.fail_ack
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(relay_pending_publications(&store, &bus, "User", 100)
            .await
            .is_err());
        assert_eq!(
            store.pending_publications("User", 100).await.unwrap(),
            vec![event.clone()]
        );
        bus.fail_ack
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            relay_pending_publications(&store, &bus, "User", 100)
                .await
                .unwrap(),
            1
        );
        assert!(store
            .pending_publications("User", 100)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            store
                .pending_publications("Product", 100)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(*bus.delivered.lock().unwrap(), vec![event.clone(), event]);
    }

    #[derive(QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }

    fn count(store: &SqliteEventStore, sql: &str) -> i64 {
        diesel::sql_query(sql)
            .get_result::<Count>(&mut *store.pool.get().unwrap())
            .unwrap()
            .n
    }

    /// Log every write to a publication table, from now on.
    fn log_publication_writes(store: &SqliteEventStore) {
        use diesel::connection::SimpleConnection;
        let mut sql = String::from("CREATE TABLE publication_writes (tbl TEXT, op TEXT);");
        for table in [
            "event_publications",
            "event_publication_cursors",
            "event_publication_acks",
        ] {
            for op in ["INSERT", "UPDATE", "DELETE"] {
                sql.push_str(&format!(
                    "CREATE TRIGGER log_{table}_{op} AFTER {op} ON {table} BEGIN \
                     INSERT INTO publication_writes VALUES ('{table}', '{op}'); END;"
                ));
            }
        }
        store.pool.get().unwrap().batch_execute(&sql).unwrap();
    }

    #[tokio::test]
    async fn durable_commands_write_no_publication_rows_and_acks_are_batched() {
        use arc_core::command_bus::{CommandBus, CommandContext};
        let store = setup_test_store()
            .await
            .with_ack_flush_interval(Duration::from_secs(3600));
        let bus = CommandBus::<PublicationAggregate>::new(
            Box::new(store.clone()),
            Box::new(PublicationBus::default()),
        )
        .with_durable_publication()
        .unwrap();
        // The type's first durable append in this process also seeds its cursor (once).
        bus.dispatch(PublicationCommand, CommandContext::for_actor("test"))
            .await
            .unwrap();
        store.flush_publication_cursor().await.unwrap();

        log_publication_writes(&store);
        for _ in 0..5 {
            // Delivered and acknowledged inline, before dispatch returns.
            bus.dispatch(PublicationCommand, CommandContext::for_actor("test"))
                .await
                .unwrap();
        }
        assert_eq!(
            count(&store, "SELECT COUNT(*) AS n FROM publication_writes"),
            0,
            "neither the append transaction nor the response path writes publication rows"
        );
        assert!(store.publication.has_unpersisted());

        // One flush persists all five acknowledgements and moves the cursor once.
        store.flush_publication_cursor().await.unwrap();
        assert_eq!(
            count(
                &store,
                "SELECT COUNT(*) AS n FROM publication_writes \
                 WHERE tbl = 'event_publication_cursors' AND op = 'UPDATE'"
            ),
            1
        );
        assert_eq!(
            count(
                &store,
                "SELECT COUNT(*) AS n FROM publication_writes \
                 WHERE tbl = 'event_publication_acks' AND op = 'INSERT'"
            ),
            5
        );
        assert_eq!(
            count(&store, "SELECT COUNT(*) AS n FROM event_publication_acks"),
            0
        );
        assert_eq!(
            count(
                &store,
                "SELECT last_event_id AS n FROM event_publication_cursors \
                 WHERE aggregate_type = 'PublicationTest'"
            ),
            count(&store, "SELECT MAX(id) AS n FROM events")
        );
        assert!(store
            .pending_publications("PublicationTest", 100)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn background_flush_persists_acknowledgements() {
        let store = setup_test_store()
            .await
            .with_ack_flush_interval(Duration::from_millis(20));
        let event = stamped_event("User", "flushed", 1, "UserCreated", json!({}));
        store
            .append_to_with_publication("User", "flushed", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        store
            .acknowledge_publications(&[event.event_id])
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while store.publication.has_unpersisted()
                || count(
                    &store,
                    "SELECT COUNT(*) AS n FROM event_publication_cursors WHERE last_event_id = 1",
                ) == 0
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a background flush persists the acknowledgement");
    }

    /// Shutdown flushes once more and then tells the application that Arc is done. A background
    /// flush whose future was dropped meanwhile still writes on its thread: the last flush waits.
    #[tokio::test]
    async fn a_flush_waits_for_one_whose_caller_was_cancelled() {
        /// What `future` returns, if it does not have to wait.
        async fn now<T>(future: impl std::future::Future<Output = T>) -> Option<T> {
            tokio::time::timeout(Duration::ZERO, future).await.ok()
        }
        let store = setup_test_store()
            .await
            .with_ack_flush_interval(Duration::from_secs(3600));
        let event = stamped_event("User", "turns", 1, "UserCreated", json!({}));
        store
            .append_to_with_publication("User", "turns", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        store
            .acknowledge_publications(&[event.event_id])
            .await
            .unwrap();

        // The pool's only connection: the flush cannot go on without it.
        let connection = store.pool.get().unwrap();
        let background = tokio::spawn({
            let store = store.clone();
            async move { store.flush_publications().await }
        });
        while now(store.publication.flush_turn()).await.is_some() {
            tokio::task::yield_now().await;
        }
        background.abort();
        assert!(background.await.unwrap_err().is_cancelled());

        let mut last = Box::pin(store.flush_publications());
        assert!(now(&mut last).await.is_none());
        assert!(
            now(store.publication.flush_turn()).await.is_none(),
            "the cancelled flush still has the turn"
        );
        drop(connection);
        last.await.unwrap();
        assert!(!store.publication.has_unpersisted());
        assert!(store.publication.flush_types(None).is_empty());
    }

    #[tokio::test]
    async fn grace_window_hides_fresh_events_from_the_relay() {
        let store = setup_test_store()
            .await
            .with_publication_grace(DEFAULT_PUBLICATION_GRACE);
        let event = stamped_event("User", "fresh", 1, "UserCreated", json!({}));
        store
            .append_to_with_publication("User", "fresh", VersionCheck::New, vec![event])
            .await
            .unwrap();
        assert!(store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .is_empty());
        let store = store.with_publication_grace(Duration::ZERO);
        assert_eq!(
            store.pending_publications("User", 10).await.unwrap().len(),
            1
        );
    }

    #[tokio::test]
    async fn processes_sharing_a_database_keep_one_cursor() {
        use arc_core::publication::relay_pending_publications;
        use diesel::connection::SimpleConnection;
        let path = std::env::temp_dir().join(format!("arc-cursor-{}.sqlite", Uuid::new_v4()));
        let _cleanup = RemoveDatabase(path.clone());
        let url = path.to_str().unwrap();
        let open = || async {
            SqliteEventStore::new(url)
                .await
                .unwrap()
                .with_publication_grace(Duration::ZERO)
        };
        let a = open().await;
        let mut conn = a.pool.get().unwrap();
        crate::test_support::migrate(&mut conn);
        conn.batch_execute("PRAGMA journal_mode=WAL;").unwrap();
        drop(conn);
        // Two processes: separate in-memory ledgers on one file.
        let b = open().await;

        let first = stamped_event("User", "a", 1, "UserCreated", json!({}))
            .with_stored_timestamp_precision();
        let second = stamped_event("User", "b", 1, "UserCreated", json!({}))
            .with_stored_timestamp_precision();
        let third = stamped_event("User", "a", 2, "UserChanged", json!({}))
            .with_stored_timestamp_precision();
        a.append_to_with_publication("User", "a", VersionCheck::New, vec![first.clone()])
            .await
            .unwrap();
        b.append_to_with_publication("User", "b", VersionCheck::New, vec![second.clone()])
            .await
            .unwrap();
        a.append_to_with_publication("User", "a", VersionCheck::Expected(1), vec![third.clone()])
            .await
            .unwrap();
        // Both seeded in their append transactions; neither skips the other's event.

        // A delivers its own events; B's (never delivered: B "crashed") stays pending.
        a.acknowledge_publications(&[first.event_id, third.event_id])
            .await
            .unwrap();
        a.flush_publication_cursor().await.unwrap();
        assert_eq!(
            a.pending_publications("User", 10).await.unwrap(),
            vec![second.clone()]
        );

        // A's relay redelivers B's event; afterwards the shared cursor passes all three.
        let bus = PublicationBus::default();
        assert_eq!(
            relay_pending_publications(&a, &bus, "User", 10)
                .await
                .unwrap(),
            1
        );
        assert_eq!(*bus.delivered.lock().unwrap(), vec![second]);
        // A's background flush (every 250 ms by default) persists the acknowledgement.
        a.flush_publication_cursor().await.unwrap();
        assert!(b.pending_publications("User", 10).await.unwrap().is_empty());
        assert_eq!(
            count(
                &a,
                "SELECT last_event_id AS n FROM event_publication_cursors"
            ),
            3
        );
        assert_eq!(
            count(&a, "SELECT COUNT(*) AS n FROM event_publication_acks"),
            0
        );
    }

    #[tokio::test]
    async fn events_appended_without_durable_publication_after_the_cursor_are_relayed() {
        use arc_core::publication::relay_pending_publications;
        let store = setup_test_store().await;
        let durable = stamped_event("User", "seeded", 1, "UserCreated", json!({}))
            .with_stored_timestamp_precision();
        let seeder = stamped_event("User", "seeded", 2, "UserChanged", json!({}))
            .with_stored_timestamp_precision();
        store
            .append_to_with_publication("User", "seeded", VersionCheck::New, vec![durable.clone()])
            .await
            .unwrap();
        // A seeder or `arc console` write without durable publication.
        store
            .append_to(
                "User",
                "seeded",
                VersionCheck::Expected(1),
                vec![seeder.clone()],
            )
            .await
            .unwrap();
        let bus = PublicationBus::default();
        assert_eq!(
            relay_pending_publications(&store, &bus, "User", 10)
                .await
                .unwrap(),
            2
        );
        assert_eq!(*bus.delivered.lock().unwrap(), vec![durable, seeder]);
        store.flush_publication_cursor().await.unwrap();
        // The cursor does not stall on the non-durable event.
        assert_eq!(
            count(
                &store,
                "SELECT last_event_id AS n FROM event_publication_cursors"
            ),
            2
        );
        assert!(store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_missing_cursor_row_is_reseeded_by_the_next_append() {
        use diesel::connection::SimpleConnection;
        let store = setup_test_store().await;
        let first = stamped_event("User", "reset", 1, "UserCreated", json!({}));
        store
            .append_to_with_publication("User", "reset", VersionCheck::New, vec![first])
            .await
            .unwrap();
        // A database reset under the running process.
        store
            .pool
            .get()
            .unwrap()
            .batch_execute("DELETE FROM event_publication_cursors")
            .unwrap();
        assert!(store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .is_empty());
        let next = stamped_event("User", "reset", 2, "UserChanged", json!({}))
            .with_stored_timestamp_precision();
        store
            .append_to_with_publication(
                "User",
                "reset",
                VersionCheck::Expected(1),
                vec![next.clone()],
            )
            .await
            .unwrap();
        assert_eq!(
            store.pending_publications("User", 10).await.unwrap(),
            vec![next]
        );
    }

    #[tokio::test]
    async fn the_first_durable_append_seeds_the_cursor_in_its_own_transaction() {
        let store = setup_test_store().await;
        let event = stamped_event("User", "seed", 1, "UserCreated", json!({}));
        store
            .append_to_with_publication("User", "seed", VersionCheck::New, vec![event])
            .await
            .unwrap();
        // No flush ran: the cursor is already there.
        assert_eq!(
            count(
                &store,
                "SELECT last_event_id AS n FROM event_publication_cursors"
            ),
            0
        );
        log_publication_writes(&store);
        let next = stamped_event("User", "seed", 2, "UserChanged", json!({}));
        store
            .append_to_with_publication("User", "seed", VersionCheck::Expected(1), vec![next])
            .await
            .unwrap();
        assert_eq!(
            count(&store, "SELECT COUNT(*) AS n FROM publication_writes"),
            0,
            "only the type's first durable append in a process writes the cursor"
        );
    }

    #[tokio::test]
    async fn after_response_failure_stays_pending_and_the_relay_redelivers() {
        use arc_core::command_bus::{CommandBus, CommandContext};
        use arc_core::delivery::Delivery;
        let store = setup_test_store().await;
        let offline = PublicationBus::default();
        offline
            .fail_ack
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let bus =
            CommandBus::<PublicationAggregate>::new(Box::new(store.clone()), Box::new(offline))
                .with_delivery(Delivery::AfterResponse)
                .with_durable_publication()
                .unwrap();
        let committed = bus
            .dispatch(PublicationCommand, CommandContext::for_actor("test"))
            .await
            .unwrap();
        bus.wait_for_deliveries().await;
        assert_eq!(
            store
                .pending_publications("PublicationTest", 10)
                .await
                .unwrap(),
            committed
        );
        let recovered = PublicationBus::default();
        assert_eq!(
            arc_core::publication::relay_pending_publications(
                &store,
                &recovered,
                "PublicationTest",
                10
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(*recovered.delivered.lock().unwrap(), committed);
        assert!(store
            .pending_publications("PublicationTest", 10)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn test_append_and_load_single_event() {
        let store = setup_test_store().await;
        let event = stamped_event(
            "User",
            "user-123",
            1,
            "UserCreated",
            json!({ "name": "Alice" }),
        );

        store
            .append("user-123", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        let loaded = store.load("user-123").await.unwrap();

        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].aggregate_id, "user-123");
        assert_eq!(loaded[0].event_type, "UserCreated");
        assert_eq!(loaded[0].sequence, 1);
        assert_eq!(loaded[0].audit.actor_id, "test");
    }

    #[tokio::test]
    async fn load_event_uses_complete_stream_identity_and_sequence() {
        let store = setup_test_store().await;
        let event = stamped_event("User", "shared-id", 1, "UserCreated", json!({"v": 1}));
        store
            .append_to("User", "shared-id", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        store
            .append_to(
                "Product",
                "shared-id",
                VersionCheck::New,
                vec![stamped_event(
                    "Product",
                    "shared-id",
                    1,
                    "ProductCreated",
                    json!({}),
                )],
            )
            .await
            .unwrap();

        let loaded = store.load_event("User", "shared-id", 1).await.unwrap();
        let other_type = store.load_event("Order", "shared-id", 1).await.unwrap();
        let other_sequence = store.load_event("User", "shared-id", 2).await.unwrap();

        assert_eq!(
            loaded.as_ref().map(|event| event.event_id),
            Some(event.event_id)
        );
        assert_eq!(other_type, None);
        assert_eq!(other_sequence, None);
    }

    #[tokio::test]
    async fn in_memory_and_sqlite_stores_return_the_same_timestamp() {
        use arc_core::event_store::InMemoryEventStore;

        let sqlite = setup_test_store().await;
        let memory = InMemoryEventStore::new();
        let mut event = stamped_event("User", "precision-user", 1, "UserCreated", json!({}));
        event.timestamp = 1_700_000_000_789;
        for store in [&sqlite as &dyn EventStore, &memory as &dyn EventStore] {
            store
                .append_to(
                    "User",
                    "precision-user",
                    VersionCheck::New,
                    vec![event.clone()],
                )
                .await
                .unwrap();
        }

        let from_sqlite = sqlite
            .load_event("User", "precision-user", 1)
            .await
            .unwrap();
        let from_memory = memory
            .load_event("User", "precision-user", 1)
            .await
            .unwrap();
        assert_eq!(
            from_sqlite.as_ref().map(|event| event.timestamp),
            Some(1_700_000_000_000)
        );
        assert_eq!(from_memory, from_sqlite);
    }

    #[tokio::test]
    async fn load_event_verifies_the_persisted_integrity_signature() {
        let store = setup_integrity_test_store().await;
        let mut first = stamped_event("User", "integrity-user", 1, "UserCreated", json!({"v": 1}));
        first.timestamp = 1_700_000_000_000;
        let mut second = stamped_event("User", "integrity-user", 2, "UserUpdated", json!({"v": 2}));
        second.timestamp = 1_700_000_001_000;
        store
            .append_to(
                "User",
                "integrity-user",
                VersionCheck::New,
                vec![first, second.clone()],
            )
            .await
            .unwrap();

        let loaded = store.load_event("User", "integrity-user", 2).await.unwrap();
        assert_eq!(loaded, Some(second));
    }

    #[tokio::test]
    async fn same_instance_id_is_isolated_by_aggregate_type() {
        let store = setup_test_store().await;
        store
            .append_to(
                "Product",
                "shared-id",
                VersionCheck::New,
                vec![stamped_event(
                    "Product",
                    "shared-id",
                    1,
                    "ProductCreated",
                    json!({}),
                )],
            )
            .await
            .unwrap();
        store
            .append_to(
                "Order",
                "shared-id",
                VersionCheck::New,
                vec![stamped_event(
                    "Order",
                    "shared-id",
                    1,
                    "OrderPlaced",
                    json!({}),
                )],
            )
            .await
            .unwrap();

        assert_eq!(
            store.load_stream("Product", "shared-id").await.unwrap()[0].event_type,
            "ProductCreated"
        );
        assert_eq!(
            store.load_stream("Order", "shared-id").await.unwrap()[0].event_type,
            "OrderPlaced"
        );
    }

    #[tokio::test]
    async fn test_append_multiple_events() {
        let store = setup_test_store().await;
        let events = vec![
            stamped_event("User", "user-456", 1, "UserCreated", json!({})),
            stamped_event("User", "user-456", 2, "ProfileUpdated", json!({})),
            stamped_event("User", "user-456", 3, "EmailChanged", json!({})),
        ];

        store
            .append("user-456", VersionCheck::New, events)
            .await
            .unwrap();
        let loaded = store.load("user-456").await.unwrap();

        assert_eq!(loaded.len(), 3);
        assert_eq!(loaded[0].sequence, 1);
        assert_eq!(loaded[2].sequence, 3);
    }

    #[tokio::test]
    async fn test_integrity_append_persists_signatures() {
        let store = setup_integrity_test_store().await;
        store
            .append(
                "signed-1",
                VersionCheck::New,
                vec![
                    stamped_event("User", "signed-1", 1, "UserCreated", json!({})),
                    stamped_event("User", "signed-1", 2, "ProfileUpdated", json!({})),
                ],
            )
            .await
            .unwrap();

        let pool = store.pool.clone();
        let rows = tokio::task::spawn_blocking(move || -> EventStoreResult<Vec<SignatureRow>> {
            let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
            diesel::sql_query(
                "SELECT integrity_signature, integrity_key_id
                 FROM events WHERE aggregate_id = 'signed-1' ORDER BY sequence",
            )
            .load(&mut *conn)
            .map_err(|e| database_error(e.to_string()))
        })
        .await
        .unwrap()
        .unwrap();

        assert_eq!(rows.len(), 2);
        for row in rows {
            assert_eq!(row.integrity_signature.as_deref().map(str::len), Some(64));
            assert_eq!(row.integrity_key_id.as_deref(), Some("test-key"));
        }
    }

    #[tokio::test]
    async fn stream_for_projection_filters_by_type_and_checkpoint_and_verifies_gaps() {
        let store = setup_integrity_test_store().await;
        let events = [
            (1, "Created"),
            (2, "Ignored"),
            (3, "Renamed"),
            (4, "Renamed"),
        ]
        .into_iter()
        .map(|(sequence, ty)| stamped_event("Item", "a", sequence, ty, json!({})))
        .collect();
        store.append("a", VersionCheck::New, events).await.unwrap();
        let handles = vec!["Created".to_string(), "Renamed".to_string()];
        let sequences = |events: Vec<Event>| events.iter().map(|e| e.sequence).collect::<Vec<_>>();

        // Sequence 3 follows an unhandled 2: it is verified against 2's signature.
        let all = store
            .stream_for_projection(&handles, ProjectionRead::All)
            .await
            .unwrap();
        assert_eq!(sequences(all), [1, 3, 4]);
        assert!(store
            .stream_for_projection(&[], ProjectionRead::All)
            .await
            .unwrap()
            .is_empty());

        let pool = store.pool.clone();
        let exec = move |sql: &'static str| {
            let pool = pool.clone();
            async move {
                tokio::task::spawn_blocking(move || {
                    diesel::sql_query(sql)
                        .execute(&mut *pool.get().unwrap())
                        .unwrap();
                })
                .await
                .unwrap();
            }
        };
        exec("INSERT INTO projection_checkpoints VALUES ('P', 1, 'Item', 'a', 3)").await;
        let after = ProjectionRead::AfterCheckpoints { projection: "P" };
        assert_eq!(
            sequences(store.stream_for_projection(&handles, after).await.unwrap()),
            [4]
        );
        let other = ProjectionRead::AfterCheckpoints {
            projection: "Other",
        };
        assert_eq!(
            sequences(store.stream_for_projection(&handles, other).await.unwrap()),
            [1, 3, 4]
        );

        exec("UPDATE events SET payload = '{\"x\": 1}' WHERE sequence = 4").await;
        assert!(matches!(
            store.stream_for_projection(&handles, after).await,
            Err(EventStoreError::Integrity { .. })
        ));

        exec("DROP TABLE projection_checkpoints").await;
        let error = store
            .stream_for_projection(&handles, after)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("create_projection_checkpoints"),
            "{error}"
        );
    }

    async fn exec_sql(store: &SqliteEventStore, sql: String) {
        let pool = store.pool.clone();
        tokio::task::spawn_blocking(move || {
            diesel::sql_query(sql)
                .execute(&mut *pool.get().unwrap())
                .unwrap();
        })
        .await
        .unwrap();
    }

    fn identities(events: &[Event]) -> Vec<(String, i64)> {
        events
            .iter()
            .map(|e| (e.aggregate_id.clone(), e.sequence))
            .collect()
    }

    /// Three aggregates interleaved by id, handled and unhandled types, ids
    /// with a gap of 1000 after the fifth event, and checkpoints for two of
    /// the aggregates.
    async fn seed_projection_log(store: &SqliteEventStore) {
        let plan = [
            ("a", 1, "Created"),
            ("b", 1, "Created"),
            ("a", 2, "Ignored"),
            ("c", 1, "Ignored"),
            ("a", 3, "Renamed"),
            ("b", 2, "Renamed"),
            ("c", 2, "Created"),
            ("a", 4, "Renamed"),
            ("b", 3, "Ignored"),
            ("c", 3, "Renamed"),
            ("b", 4, "Renamed"),
        ];
        for (id, sequence, ty) in plan {
            let check = if sequence == 1 {
                VersionCheck::New
            } else {
                VersionCheck::Expected(sequence - 1)
            };
            store
                .append_to(
                    "Item",
                    id,
                    check,
                    vec![stamped_event("Item", id, sequence, ty, json!({}))],
                )
                .await
                .unwrap();
        }
        exec_sql(
            store,
            "UPDATE events SET id = id + 1000 WHERE id > 5".into(),
        )
        .await;
        exec_sql(
            store,
            "INSERT INTO projection_checkpoints VALUES \
             ('P', 1, 'Item', 'a', 3), ('P', 1, 'Item', 'b', 1)"
                .into(),
        )
        .await;
    }

    #[tokio::test]
    async fn paged_after_checkpoints_read_returns_what_one_statement_returns() {
        let handles = vec!["Created".to_string(), "Renamed".to_string()];
        let after = ProjectionRead::AfterCheckpoints { projection: "P" };
        for integrity in [true, false] {
            let store = if integrity {
                setup_integrity_test_store().await
            } else {
                setup_test_store().await
            };
            seed_projection_log(&store).await;
            let pool = store.pool.clone();
            let paged = |ids: i32| {
                SqliteEventStore {
                    pool: pool.clone(),
                    gate: store.gate.clone(),
                    integrity: store.integrity.clone(),
                    publication: store.publication.clone(),
                    grace: store.grace,
                    ack_flush: store.ack_flush,
                    paging: ProjectionPaging::default(),
                    forgettable: store.forgettable,
                }
                .with_projection_paging(ids, None)
            };
            let single = paged(i32::MAX)
                .stream_for_projection(&handles, after)
                .await
                .unwrap();
            assert_eq!(
                identities(&single),
                [("b", 2), ("c", 2), ("a", 4), ("c", 3), ("b", 4)]
                    .map(|(id, sequence)| (id.to_string(), sequence)),
                "integrity {integrity}"
            );
            // 1 puts a page edge at every id; 5 ends a page right before the
            // gap; 3 and 7 land pages inside it (empty ranges).
            for ids in [1, 2, 3, 5, 7, 1000, PROJECTION_READ_PAGE] {
                let events = paged(ids)
                    .stream_for_projection(&handles, after)
                    .await
                    .unwrap();
                assert_eq!(events, single, "integrity {integrity}, page {ids}");
            }
        }
    }

    #[tokio::test]
    async fn paged_read_of_an_empty_log_is_empty_and_still_names_a_missing_table() {
        let store = setup_integrity_test_store()
            .await
            .with_projection_paging(2, None);
        let handles = vec!["Created".to_string()];
        let after = ProjectionRead::AfterCheckpoints { projection: "P" };
        assert!(store
            .stream_for_projection(&handles, after)
            .await
            .unwrap()
            .is_empty());
        exec_sql(&store, "DROP TABLE projection_checkpoints".into()).await;
        let error = store
            .stream_for_projection(&handles, after)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("create_projection_checkpoints"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn paged_read_verifies_integrity_across_page_boundaries() {
        let handles = vec!["Created".to_string(), "Renamed".to_string()];
        let after = ProjectionRead::AfterCheckpoints {
            projection: "Fresh",
        };
        let store = setup_integrity_test_store()
            .await
            .with_projection_paging(1, None);
        seed_projection_log(&store).await;
        // Every event is its own page: each one's predecessor was verified in
        // an earlier page (or skipped by the type filter) and still chains.
        assert_eq!(
            store
                .stream_for_projection(&handles, after)
                .await
                .unwrap()
                .len(),
            8
        );
        // `b` 2 (id 1006) is read in a later page than `b` 1 (id 2); retyped
        // to an unhandled type, it is skipped by the filter and must still be
        // verified before `b` 4 is accepted.
        exec_sql(
            &store,
            "UPDATE events SET event_type = 'Ignored' \
             WHERE aggregate_id = 'b' AND sequence = 2"
                .into(),
        )
        .await;
        assert!(matches!(
            store.stream_for_projection(&handles, after).await,
            Err(EventStoreError::Integrity { .. })
        ));
        exec_sql(
            &store,
            "UPDATE events SET event_type = 'Renamed' \
             WHERE aggregate_id = 'b' AND sequence = 2"
                .into(),
        )
        .await;
        // A handled event whose predecessor was returned in the previous page.
        exec_sql(
            &store,
            "UPDATE events SET payload = '{\"x\": 1}' \
             WHERE aggregate_id = 'c' AND sequence = 3"
                .into(),
        )
        .await;
        assert!(matches!(
            store.stream_for_projection(&handles, after).await,
            Err(EventStoreError::Integrity { .. })
        ));
    }

    /// The catch-up pass's read holds the file only one page at a time: a
    /// writer that will not wait at all commits between pages. An event
    /// committed meanwhile below the ranges already read is not in this read
    /// and is returned by the next one, as the next catch-up pass would read
    /// it.
    #[tokio::test]
    async fn writers_commit_between_pages_and_a_late_lower_id_is_read_next_pass() {
        use diesel::connection::SimpleConnection;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let path = std::env::temp_dir().join(format!("arc-paging-{}.sqlite", Uuid::new_v4()));
        let _cleanup = RemoveDatabase(path.clone());
        let url = path.to_str().unwrap().to_string();
        let seeded = SqliteEventStore::new(&url).await.unwrap();
        {
            let mut conn = seeded.pool.get().unwrap();
            crate::test_support::migrate(&mut conn);
            let mode: Vec<JournalMode> = diesel::sql_query("PRAGMA journal_mode")
                .load(&mut *conn)
                .unwrap();
            assert_eq!(mode[0].journal_mode, "delete");
        }
        seed_projection_log(&seeded).await;
        // Free ids below every event, for the late commit.
        exec_sql(&seeded, "UPDATE events SET id = id + 100".into()).await;
        let pages = Arc::new(AtomicUsize::new(0));
        let hook = {
            let (url, pages) = (url.clone(), pages.clone());
            Arc::new(move || {
                if pages.fetch_add(1, Ordering::SeqCst) != 0 {
                    return;
                }
                // No busy wait: this fails with `database is locked` if any
                // statement of the read still holds the shared lock.
                let mut other = SqliteConnection::establish(&url).unwrap();
                other
                    .batch_execute(
                        "PRAGMA busy_timeout = 0;
                         BEGIN IMMEDIATE;
                         INSERT INTO events (id, event_id, aggregate_type, aggregate_id,
                             sequence, event_type, payload, timestamp, actor_id,
                             timestamp_utc_us, correlation_id)
                         VALUES (50, '00000000-0000-4000-8000-000000000050', 'Item', 'd', 1, 'Created',
                             '{}', 0, 'test', 0, '00000000-0000-4000-8000-000000000051');
                         COMMIT;",
                    )
                    .expect("a writer commits between pages");
            }) as Arc<dyn Fn() + Send + Sync>
        };
        let store = SqliteEventStore::new(&url)
            .await
            .unwrap()
            .with_projection_paging(2, Some(hook));
        let handles = vec!["Created".to_string(), "Renamed".to_string()];
        let after = ProjectionRead::AfterCheckpoints { projection: "P" };
        let first = store.stream_for_projection(&handles, after).await.unwrap();
        assert!(pages.load(Ordering::SeqCst) >= 2, "the read was paged");
        assert_eq!(
            identities(&first),
            [("b", 2), ("c", 2), ("a", 4), ("c", 3), ("b", 4)]
                .map(|(id, sequence)| (id.to_string(), sequence))
        );
        let next = store.stream_for_projection(&handles, after).await.unwrap();
        assert_eq!(
            identities(&next),
            [("d", 1), ("b", 2), ("c", 2), ("a", 4), ("c", 3), ("b", 4)]
                .map(|(id, sequence)| (id.to_string(), sequence))
        );
    }

    /// Records each applied sequence and writes one row per aggregate.
    #[derive(Clone)]
    struct Recorder {
        table: String,
        applied: Arc<std::sync::Mutex<Vec<(String, i64)>>>,
    }

    #[async_trait::async_trait]
    impl arc_core::projection::Projector for Recorder {
        fn name(&self) -> &str {
            "Hole"
        }
        fn handles(&self) -> Vec<String> {
            vec!["Created".to_string()]
        }
        fn version(&self) -> i64 {
            1
        }
        async fn apply(
            &self,
            event: &Event,
            store: &dyn arc_core::read_model_store::ReadModelStore,
        ) -> arc_core::projection::ProjectionResult<()> {
            self.applied
                .lock()
                .unwrap()
                .push((event.aggregate_id.clone(), event.sequence));
            store
                .upsert(arc_core::read_model_store::Upsert::new(
                    &self.table,
                    &event.aggregate_id,
                    json!({"id": event.aggregate_id, "version": event.sequence}),
                ))
                .await
                .map_err(|e| arc_core::projection::ProjectionError::other(e.to_string()))
        }
    }

    /// Each range of the paged catch-up read is filtered against the
    /// checkpoint as it is then. Range 1 reads `a` 6 and 7 at checkpoint 5;
    /// the live path then applies 8 to 11 (checkpoint 11), so range 2 returns
    /// only 12; a reset that read the log before range 1 then lowers the
    /// checkpoint back to 5 before the catch-up commits. The catch-up must
    /// apply 6 to 12 and end at 12, not apply 6, 7 and 12 and skip 8 to 11.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_checkpoint_moved_between_pages_skips_no_event_of_the_aggregate() {
        use arc_core::projection::ProjectionEngine;
        use arc_core::read_model_store::{
            Checkpoint, CheckpointKey, CheckpointWrite, ProjectionReset, ReadModelBatch,
            ReadModelStore, ResetCondition, RowOp, Upsert,
        };
        use diesel::connection::SimpleConnection;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let path = std::env::temp_dir().join(format!("arc-hole-{}.sqlite", Uuid::new_v4()));
        let _cleanup = RemoveDatabase(path.clone());
        let url = path.to_str().unwrap().to_string();
        {
            let mut conn = SqliteConnection::establish(&url).unwrap();
            crate::test_support::migrate(&mut conn);
            conn.batch_execute(
                "CREATE TABLE hole_view (id TEXT NOT NULL PRIMARY KEY, \
                 version BIGINT NOT NULL, data TEXT NOT NULL)",
            )
            .unwrap();
        }
        let table = "hole_view".to_string();
        let events = SqliteEventStore::new(&url).await.unwrap();
        let rm: Arc<dyn ReadModelStore> = Arc::new(SqliteReadModelStore::new(&url).await.unwrap());
        let append = |id: &'static str, sequences: std::ops::RangeInclusive<i64>| {
            let events = events.clone();
            async move {
                for sequence in sequences {
                    let check = if sequence == 1 {
                        VersionCheck::New
                    } else {
                        VersionCheck::Expected(sequence - 1)
                    };
                    let event = stamped_event("Item", id, sequence, "Created", json!({}));
                    events
                        .append_to("Item", id, check, vec![event])
                        .await
                        .unwrap();
                }
            }
        };
        let engine_with = |store: SqliteEventStore, recorder: Recorder| {
            let mut engine = ProjectionEngine::new(Box::new(store));
            engine.register_projector(Box::new(recorder), rm.clone(), table.clone());
            engine
        };
        let recorder = |table: &str| Recorder {
            table: table.to_string(),
            applied: Arc::default(),
        };
        append("a", 1..=5).await;
        let startup = engine_with(events.clone(), recorder(&table));
        let report = startup.sync_all().await.unwrap();
        assert!(report.failures.is_empty(), "{report:?}");
        append("a", 6..=12).await;
        // `z` far past `a`'s ids, so the read has a third range after `a`'s.
        append("z", 1..=1).await;
        exec_sql(
            &events,
            "UPDATE events SET id = 20 WHERE aggregate_id = 'z'".into(),
        )
        .await;
        let key = CheckpointKey::new("Hole", "Item", "a");
        let checkpoint = |rm: Arc<dyn ReadModelStore>| {
            let key = key.clone();
            async move {
                rm.checkpoint(&key)
                    .await
                    .unwrap()
                    .map(|cp| cp.last_sequence)
            }
        };
        assert_eq!(checkpoint(rm.clone()).await, Some(5));

        let live = Arc::new(engine_with(events.clone(), recorder(&table)));
        let pages = Arc::new(AtomicUsize::new(0));
        let hook = {
            let (events, live, rm, pages, table, key) = (
                events.clone(),
                live.clone(),
                rm.clone(),
                pages.clone(),
                table.clone(),
                key.clone(),
            );
            Arc::new(move || {
                let runtime = tokio::runtime::Handle::current();
                match pages.fetch_add(1, Ordering::SeqCst) {
                    // After range 1: the live path applies 8 to 11.
                    0 => runtime.block_on(async {
                        for sequence in 8..=11 {
                            let event = events
                                .load_event("Item", "a", sequence)
                                .await
                                .unwrap()
                                .unwrap();
                            live.process(&event).await.unwrap();
                        }
                    }),
                    // After range 2: a reset that had read `a` up to 5.
                    1 => runtime.block_on(async {
                        rm.commit_batch(ReadModelBatch {
                            reset: Some(ProjectionReset {
                                projection: "Hole".to_string(),
                                table: table.clone(),
                                version: 1,
                                condition: ResetCondition::Always,
                            }),
                            checkpoints: vec![CheckpointWrite {
                                key: key.clone(),
                                expected: None,
                                next: Checkpoint {
                                    version: 1,
                                    last_sequence: 5,
                                },
                            }],
                            ops: vec![RowOp::Upsert(Upsert::new(
                                &table,
                                "a",
                                json!({"id": "a", "version": 5}),
                            ))],
                        })
                        .await
                        .unwrap();
                    }),
                    _ => {}
                }
            }) as Arc<dyn Fn() + Send + Sync>
        };
        let paged = SqliteEventStore::new(&url)
            .await
            .unwrap()
            .with_projection_paging(7, Some(hook));
        let catching_up = recorder(&table);
        let report = engine_with(paged, catching_up.clone())
            .catch_up_all()
            .await
            .unwrap();
        assert_eq!(pages.load(Ordering::SeqCst), 2, "the read had three ranges");
        assert_eq!(checkpoint(rm.clone()).await, Some(12));
        assert!(report.failures.is_empty(), "{report:?}");
        let expected: Vec<(String, i64)> = (6..=12)
            .map(|sequence| ("a".to_string(), sequence))
            .chain([("z".to_string(), 1)])
            .collect();
        assert_eq!(*catching_up.applied.lock().unwrap(), expected);
        assert_eq!(report.caught_up_events, 8, "a 6 to 12 and z 1");
        let row = rm.get(&table, "a").await.unwrap().unwrap();
        assert_eq!(row["version"], 12);
    }

    #[derive(QueryableByName)]
    struct JournalMode {
        #[diesel(sql_type = diesel::sql_types::Text)]
        journal_mode: String,
    }

    #[tokio::test]
    async fn test_integrity_load_rejects_tampered_payload() {
        let store = setup_integrity_test_store().await;
        store
            .append(
                "tamper-1",
                VersionCheck::New,
                vec![stamped_event(
                    "User",
                    "tamper-1",
                    1,
                    "UserCreated",
                    json!({"ok": true}),
                )],
            )
            .await
            .unwrap();

        let pool = store.pool.clone();
        tokio::task::spawn_blocking(move || -> EventStoreResult<()> {
            let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
            diesel::sql_query(
                "UPDATE events SET payload = '{\"ok\": false}' WHERE aggregate_id = 'tamper-1'",
            )
            .execute(&mut *conn)
            .map_err(|e| database_error(e.to_string()))?;
            Ok(())
        })
        .await
        .unwrap()
        .unwrap();

        let err = store.load("tamper-1").await.unwrap_err();
        assert!(
            matches!(err, EventStoreError::Integrity { .. }),
            "expected integrity error, got {err:?}"
        );
        assert!(matches!(
            store.load_event("User", "tamper-1", 1).await,
            Err(EventStoreError::Integrity { .. })
        ));
    }

    #[tokio::test]
    async fn test_integrity_load_rejects_missing_signature() {
        let store = setup_integrity_test_store().await;
        store
            .append(
                "missing-sig",
                VersionCheck::New,
                vec![stamped_event(
                    "User",
                    "missing-sig",
                    1,
                    "UserCreated",
                    json!({}),
                )],
            )
            .await
            .unwrap();

        let pool = store.pool.clone();
        tokio::task::spawn_blocking(move || -> EventStoreResult<()> {
            let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
            diesel::sql_query(
                "UPDATE events SET integrity_signature = NULL WHERE aggregate_id = 'missing-sig'",
            )
            .execute(&mut *conn)
            .map_err(|e| database_error(e.to_string()))?;
            Ok(())
        })
        .await
        .unwrap()
        .unwrap();

        let err = store.load("missing-sig").await.unwrap_err();
        assert!(
            matches!(err, EventStoreError::Integrity { .. }),
            "expected integrity error, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_integrity_load_from_uses_previous_signature() {
        let store = setup_integrity_test_store().await;
        store
            .append(
                "load-from-signed",
                VersionCheck::New,
                vec![
                    stamped_event("User", "load-from-signed", 1, "UserCreated", json!({})),
                    stamped_event("User", "load-from-signed", 2, "ProfileUpdated", json!({})),
                ],
            )
            .await
            .unwrap();

        let loaded = store.load_from("load-from-signed", 2).await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].sequence, 2);
    }

    #[tokio::test]
    async fn test_integrity_stream_all_verifies_per_aggregate() {
        let store = setup_integrity_test_store().await;
        store
            .append(
                "signed-a",
                VersionCheck::New,
                vec![stamped_event(
                    "User",
                    "signed-a",
                    1,
                    "UserCreated",
                    json!({}),
                )],
            )
            .await
            .unwrap();
        store
            .append(
                "signed-b",
                VersionCheck::New,
                vec![stamped_event(
                    "User",
                    "signed-b",
                    1,
                    "UserCreated",
                    json!({}),
                )],
            )
            .await
            .unwrap();
        store
            .append(
                "signed-a",
                VersionCheck::Expected(1),
                vec![stamped_event(
                    "User",
                    "signed-a",
                    2,
                    "ProfileUpdated",
                    json!({}),
                )],
            )
            .await
            .unwrap();

        let loaded = store.stream_all(0).await.unwrap();
        assert_eq!(loaded.len(), 3);
    }

    #[tokio::test]
    async fn test_optimistic_concurrency_control() {
        let store = setup_test_store().await;
        store
            .append(
                "user-789",
                VersionCheck::New,
                vec![stamped_event(
                    "User",
                    "user-789",
                    1,
                    "UserCreated",
                    json!({}),
                )],
            )
            .await
            .unwrap();
        store
            .append(
                "user-789",
                VersionCheck::Expected(1),
                vec![stamped_event(
                    "User",
                    "user-789",
                    2,
                    "ProfileUpdated",
                    json!({}),
                )],
            )
            .await
            .unwrap();
        let result = store
            .append(
                "user-789",
                VersionCheck::Expected(1),
                vec![stamped_event(
                    "User",
                    "user-789",
                    3,
                    "EmailChanged",
                    json!({}),
                )],
            )
            .await;
        assert!(matches!(
            result,
            Err(EventStoreError::ConcurrencyConflict {
                expected: 1,
                actual: 2,
                ..
            })
        ));
    }

    fn user_event(id: &str, sequence: i64) -> Event {
        stamped_event("User", id, sequence, "Changed", json!({}))
    }

    fn with_id(mut event: Event, event_id: Uuid) -> Event {
        event.event_id = event_id;
        event
    }

    fn is_duplicate(result: &EventStoreResult<()>, id: Uuid) -> bool {
        matches!(result, Err(EventStoreError::DuplicateEvent { event_id }) if *event_id == id)
    }

    // The `event_id` column is unique across streams.
    #[tokio::test]
    async fn duplicate_event_id_reports_duplicate_event() {
        let store = setup_test_store().await;
        let first = user_event("dup-a", 1);
        let taken = first.event_id;
        store
            .append("dup-a", VersionCheck::New, vec![first])
            .await
            .unwrap();

        let copy = with_id(user_event("dup-b", 1), taken);
        let other_stream = store.append("dup-b", VersionCheck::New, vec![copy]).await;
        let copy = with_id(user_event("dup-a", 2), taken);
        let same_stream = store
            .append("dup-a", VersionCheck::Expected(1), vec![copy])
            .await;
        for result in [other_stream, same_stream] {
            assert!(is_duplicate(&result, taken), "{result:?}");
        }
        assert_eq!(count(&store, "SELECT COUNT(*) AS n FROM events"), 1);
    }

    #[tokio::test]
    async fn duplicate_in_batch_stores_nothing() {
        let store = setup_test_store().await;
        let request = |sequence: i64, events: Vec<Event>| {
            let version = sequence + events.len() as i64;
            AppendRequest::new("User", "batch", VersionCheck::Expected(sequence), events)
                .with_snapshot(Some(Snapshot::new("batch", "User", version, json!({}))))
                .with_queue_publication(true)
        };
        let first = user_event("batch", 1);
        let taken = first.event_id;
        store.append_request(request(0, vec![first])).await.unwrap();
        let cursor = count(
            &store,
            "SELECT COALESCE(SUM(last_event_id), -1) AS n FROM event_publication_cursors",
        );

        // New event first, stored id second; and one new id twice.
        let copy = with_id(user_event("batch", 3), taken);
        let stored = store
            .append_request(request(1, vec![user_event("batch", 2), copy]))
            .await;
        assert!(is_duplicate(&stored, taken), "{stored:?}");
        let twice = user_event("batch", 2);
        let copy = with_id(user_event("batch", 3), twice.event_id);
        let id = twice.event_id;
        let repeated = store.append_request(request(1, vec![twice, copy])).await;
        assert!(is_duplicate(&repeated, id), "{repeated:?}");

        assert_eq!(count(&store, "SELECT COUNT(*) AS n FROM events"), 1);
        let cursor_after = count(
            &store,
            "SELECT COALESCE(SUM(last_event_id), -1) AS n FROM event_publication_cursors",
        );
        assert_eq!(cursor_after, cursor);
        assert_eq!(
            store.pending_publications("User", 10).await.unwrap().len(),
            1
        );
        let snapshot = store.load_snapshot_for("User", "batch").await.unwrap();
        assert_eq!(snapshot.unwrap().version, 1);

        // The stream goes on from where it was.
        store
            .append_request(request(1, vec![user_event("batch", 2)]))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn resend_with_stale_version_reports_duplicate() {
        let store = setup_test_store().await;
        let sent = vec![user_event("resend", 1), user_event("resend", 2)];
        let (first, second) = (sent[0].event_id, sent[1].event_id);
        store
            .append("resend", VersionCheck::New, sent.clone())
            .await
            .unwrap();

        // The same request again (a conflict), and with `Auto` (an invalid sequence).
        for check in [VersionCheck::New, VersionCheck::Auto] {
            let result = store.append("resend", check, sent.clone()).await;
            assert!(is_duplicate(&result, first), "{check:?}: {result:?}");
        }
        // The first stored id in batch order, not in stored order.
        let batch = vec![
            user_event("resend", 1),
            with_id(user_event("resend", 2), second),
            with_id(user_event("resend", 3), first),
        ];
        let result = store.append("resend", VersionCheck::New, batch).await;
        assert!(is_duplicate(&result, second), "{result:?}");
        assert_eq!(count(&store, "SELECT COUNT(*) AS n FROM events"), 2);
    }

    #[tokio::test]
    async fn stale_version_with_new_ids_stays_conflict() {
        let store = setup_test_store().await;
        store
            .append("stale", VersionCheck::New, vec![user_event("stale", 1)])
            .await
            .unwrap();
        let stale = store
            .append("stale", VersionCheck::New, vec![user_event("stale", 1)])
            .await;
        assert!(
            matches!(
                stale,
                Err(EventStoreError::ConcurrencyConflict {
                    expected: 0,
                    actual: 1,
                    ..
                })
            ),
            "{stale:?}"
        );
        let gap = store
            .append(
                "stale",
                VersionCheck::Expected(1),
                vec![user_event("stale", 3)],
            )
            .await;
        assert!(
            matches!(
                gap,
                Err(EventStoreError::InvalidSequence {
                    expected: 2,
                    actual: 3,
                    ..
                })
            ),
            "{gap:?}"
        );
    }

    // The same request sent twice at once: one is stored, the other hears that it is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn simultaneous_duplicate_requests_store_one() {
        let store = setup_test_store().await;
        for round in 0..20 {
            let id = format!("twice-{round}");
            let event = user_event(&id, 1);
            let send = || {
                let (store, id, event) = (store.clone(), id.clone(), event.clone());
                tokio::spawn(async move { store.append(&id, VersionCheck::New, vec![event]).await })
            };
            let (one, two) = (send(), send());
            let results = [one.await.unwrap(), two.await.unwrap()];
            assert_eq!(
                results.iter().filter(|r| r.is_ok()).count(),
                1,
                "{results:?}"
            );
            assert!(
                results.iter().any(|r| is_duplicate(r, event.event_id)),
                "{results:?}"
            );
        }
    }

    #[test]
    fn only_a_disk_error_leaves_a_commit_unknown() {
        assert!(commit_error("disk I/O error".into()).is_commit_unknown());
        assert!(commit_error("database is locked".into()).is_transient());
        assert!(matches!(
            commit_error("database or disk is full".into()),
            EventStoreError::DatabaseError { .. }
        ));
    }

    // Only the `event_id` constraint is a duplicate event.
    #[tokio::test]
    async fn other_unique_violations_are_not_duplicate_events() {
        let store = setup_test_store().await;
        diesel::sql_query("CREATE UNIQUE INDEX one_per_type ON events (event_type)")
            .execute(&mut *store.pool.get().unwrap())
            .unwrap();
        store
            .append("a", VersionCheck::New, vec![user_event("a", 1)])
            .await
            .unwrap();
        let result = store
            .append("b", VersionCheck::New, vec![user_event("b", 1)])
            .await;
        assert!(
            matches!(result, Err(EventStoreError::DatabaseError { .. })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn missing_table_stays_database_error() {
        let store = setup_test_store().await;
        diesel::sql_query("DROP TABLE events")
            .execute(&mut *store.pool.get().unwrap())
            .unwrap();
        let result = store
            .append("gone", VersionCheck::New, vec![user_event("gone", 1)])
            .await;
        assert!(
            matches!(result, Err(EventStoreError::DatabaseError { .. })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn test_invalid_sequence() {
        let store = setup_test_store().await;
        let result = store
            .append(
                "user-999",
                VersionCheck::New,
                vec![stamped_event(
                    "User",
                    "user-999",
                    5,
                    "UserCreated",
                    json!({}),
                )],
            )
            .await;
        assert!(matches!(
            result,
            Err(EventStoreError::InvalidSequence {
                expected: 1,
                actual: 5,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn test_load_from_sequence() {
        let store = setup_test_store().await;
        let events = vec![
            stamped_event("Order", "order-1", 1, "OrderCreated", json!({})),
            stamped_event("Order", "order-1", 2, "ItemAdded", json!({})),
            stamped_event("Order", "order-1", 3, "ItemAdded", json!({})),
            stamped_event("Order", "order-1", 4, "OrderShipped", json!({})),
        ];
        store
            .append("order-1", VersionCheck::New, events)
            .await
            .unwrap();
        let loaded = store.load_from("order-1", 3).await.unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0].sequence, 3);
    }

    #[tokio::test]
    async fn test_get_version() {
        let store = setup_test_store().await;
        assert_eq!(store.get_version("nope").await.unwrap(), 0);
        let events = vec![
            stamped_event("User", "u1", 1, "UserCreated", json!({})),
            stamped_event("User", "u1", 2, "ProfileUpdated", json!({})),
            stamped_event("User", "u1", 3, "EmailChanged", json!({})),
        ];
        store.append("u1", VersionCheck::New, events).await.unwrap();
        assert_eq!(store.get_version("u1").await.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_stream_all() {
        let store = setup_test_store().await;
        store
            .append(
                "user-1",
                VersionCheck::New,
                vec![
                    stamped_event("User", "user-1", 1, "UserCreated", json!({})),
                    stamped_event("User", "user-1", 2, "ProfileUpdated", json!({})),
                ],
            )
            .await
            .unwrap();
        store
            .append(
                "order-1",
                VersionCheck::New,
                vec![
                    stamped_event("Order", "order-1", 1, "OrderCreated", json!({})),
                    stamped_event("Order", "order-1", 2, "OrderShipped", json!({})),
                ],
            )
            .await
            .unwrap();
        assert_eq!(store.stream_all(0).await.unwrap().len(), 4);
    }

    #[tokio::test]
    async fn test_empty_aggregate() {
        let store = setup_test_store().await;
        assert_eq!(store.load("nothing").await.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn test_audit_roundtrip_preserves_all_fields() {
        let store = setup_test_store().await;
        let mut audit = AuditMetadata::test_default();
        audit.actor_id = "user-uuid-42".to_string();
        audit.actor_session_id = Some("sess-XYZ".to_string());
        audit.source_ip = Some("10.0.0.42".to_string());
        audit.user_agent = Some("Mozilla/5.0 (test)".to_string());
        audit.causation_id = Some(Uuid::new_v4());
        let expected_corr = audit.correlation_id;
        let expected_caus = audit.causation_id;

        let event = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "u-audit",
            sequence: 1,
            event_type: "UserCreated",
            payload: json!({}),
        })
        .with_audit(audit.clone());

        store
            .append("u-audit", VersionCheck::New, vec![event])
            .await
            .unwrap();
        let loaded = store.load("u-audit").await.unwrap();

        assert_eq!(loaded[0].audit.actor_id, "user-uuid-42");
        assert_eq!(
            loaded[0].audit.actor_session_id.as_deref(),
            Some("sess-XYZ")
        );
        assert_eq!(loaded[0].audit.source_ip.as_deref(), Some("10.0.0.42"));
        assert_eq!(
            loaded[0].audit.user_agent.as_deref(),
            Some("Mozilla/5.0 (test)")
        );
        assert_eq!(loaded[0].audit.correlation_id, expected_corr);
        assert_eq!(loaded[0].audit.causation_id, expected_caus);
        assert!(loaded[0].audit.timestamp_utc_us > 0);
    }

    #[tokio::test]
    async fn test_append_rejects_pending_audit() {
        let store = setup_test_store().await;
        // Built without with_audit — audit stays pending.
        let event = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "u-bad",
            sequence: 1,
            event_type: "UserCreated",
            payload: json!({}),
        });
        let err = store
            .append("u-bad", VersionCheck::New, vec![event])
            .await
            .unwrap_err();
        assert!(matches!(err, EventStoreError::InvalidAudit { .. }));

        // No row should have been written.
        assert_eq!(store.load("u-bad").await.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn test_actor_id_index_used() {
        let store = setup_test_store().await;
        let mut a = AuditMetadata::test_default();
        a.actor_id = "alice-uuid".to_string();
        let event = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "u1",
            sequence: 1,
            event_type: "UserCreated",
            payload: json!({}),
        })
        .with_audit(a);
        store
            .append("u1", VersionCheck::New, vec![event])
            .await
            .unwrap();

        // EXPLAIN QUERY PLAN must show an index search on actor_id
        let pool = store.pool.clone();
        let plan = tokio::task::spawn_blocking(move || -> EventStoreResult<Vec<String>> {
            let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
            let plan: Vec<(i32, i32, i32, String)> = diesel::sql_query(
                "EXPLAIN QUERY PLAN SELECT * FROM events WHERE actor_id = 'alice-uuid'",
            )
            .load::<ExplainRow>(&mut *conn)
            .map_err(|e| database_error(e.to_string()))?
            .into_iter()
            .map(|r| (r.id, r.parent, r.notused, r.detail))
            .collect();
            Ok(plan.into_iter().map(|(_, _, _, d)| d).collect())
        })
        .await
        .unwrap()
        .unwrap();

        assert!(
            plan.iter().any(|d| d.contains("idx_events_actor_id")),
            "actor_id query did not use index; plan: {:?}",
            plan
        );
    }

    #[derive(QueryableByName, Debug)]
    struct ExplainRow {
        #[diesel(sql_type = diesel::sql_types::Integer)]
        id: i32,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        parent: i32,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        notused: i32,
        #[diesel(sql_type = diesel::sql_types::Text)]
        detail: String,
    }

    #[tokio::test]
    async fn test_concurrent_appends() {
        let store = setup_test_store().await;
        store
            .append(
                "uc",
                VersionCheck::New,
                vec![stamped_event("User", "uc", 1, "UserCreated", json!({}))],
            )
            .await
            .unwrap();

        let s1 = store.clone();
        let s2 = store.clone();
        let h1 = tokio::spawn(async move {
            s1.append(
                "uc",
                VersionCheck::Expected(1),
                vec![stamped_event("User", "uc", 2, "U1", json!({}))],
            )
            .await
        });
        let h2 = tokio::spawn(async move {
            s2.append(
                "uc",
                VersionCheck::Expected(1),
                vec![stamped_event("User", "uc", 2, "U2", json!({}))],
            )
            .await
        });
        let r1 = h1.await.unwrap();
        let r2 = h2.await.unwrap();
        assert!(r1.is_ok() != r2.is_ok());
    }

    #[tokio::test]
    async fn test_sequence_above_i32_max_roundtrips_without_truncation() {
        // Pre-fix bug: sequence was cast to i32 on insert and read back as i32.
        // A value above i32::MAX (2_147_483_647) would silently overflow.
        // After widening, this round-trips intact.
        let store = setup_test_store().await;
        let pool = store.pool.clone();

        let huge_seq: i64 = (i32::MAX as i64) + 1234;
        let huge_ts: i64 = 9_999_999_999; // year 2286 — would never fit in i32

        let inserted = tokio::task::spawn_blocking(move || -> EventStoreResult<usize> {
            let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
            diesel::sql_query(format!(
                "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence,
                    event_type, payload, timestamp,
                    actor_id, timestamp_utc_us, correlation_id)
                 VALUES ('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', 'User', 'u-big', {seq},
                    'Event', '{{}}', {ts},
                    'tester', {seq}, '00000000-0000-0000-0000-000000000001')",
                seq = huge_seq,
                ts = huge_ts,
            ))
            .execute(&mut *conn)
            .map_err(|e| database_error(e.to_string()))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(inserted, 1);

        let loaded = store.load("u-big").await.expect("load");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].sequence, huge_seq, "sequence must not truncate");
        // timestamp stored as seconds; round-trip back to milliseconds in Event::timestamp
        assert_eq!(loaded[0].timestamp, (huge_ts as u64) * 1000);

        let v = store.get_version("u-big").await.expect("version");
        assert_eq!(v, huge_seq, "get_version must not truncate either");
    }

    #[tokio::test]
    async fn test_legacy_backfilled_row_roundtrips() {
        // Simulates a row written before HIPAA-1, then backfilled by the migration:
        // actor_id='legacy-pre-hipaa', timestamp_utc_us derived from seconds*1_000_000,
        // correlation_id = nil UUID. The row must load without panicking.
        let store = setup_test_store().await;
        let pool = store.pool.clone();

        let inserted_count = tokio::task::spawn_blocking(move || -> EventStoreResult<usize> {
            let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
            diesel::sql_query(
                "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence,
                    event_type, payload, timestamp,
                    actor_id, timestamp_utc_us, correlation_id)
                 VALUES ('11111111-1111-1111-1111-111111111111', 'User', 'u-legacy', 1,
                    'UserCreated', '{}', 1700000000,
                    'legacy-pre-hipaa', 1700000000000000,
                    '00000000-0000-0000-0000-000000000000')",
            )
            .execute(&mut *conn)
            .map_err(|e| database_error(e.to_string()))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(inserted_count, 1);

        let loaded = store.load("u-legacy").await.expect("legacy row must load");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].audit.actor_id, "legacy-pre-hipaa");
        assert_eq!(loaded[0].audit.timestamp_utc_us, 1_700_000_000_000_000);
        assert_eq!(loaded[0].audit.correlation_id, Uuid::nil());
        assert!(loaded[0].audit.causation_id.is_none());
    }

    #[tokio::test]
    async fn test_load_rejects_malformed_correlation_uuid() {
        let store = setup_test_store().await;
        let pool = store.pool.clone();

        tokio::task::spawn_blocking(move || -> EventStoreResult<()> {
            let mut conn = pool.get().map_err(|e| database_error(e.to_string()))?;
            diesel::sql_query(
                "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence,
                    event_type, payload, timestamp,
                    actor_id, timestamp_utc_us, correlation_id)
                 VALUES ('22222222-2222-2222-2222-222222222222', 'User', 'u-bad', 1,
                    'X', '{}', 1700000000,
                    'tester', 1700000000000000,
                    'not-a-uuid')",
            )
            .execute(&mut *conn)
            .map_err(|e| database_error(e.to_string()))?;
            Ok(())
        })
        .await
        .unwrap()
        .unwrap();

        let err = store.load("u-bad").await.unwrap_err();
        assert!(
            matches!(err, EventStoreError::SerializationError { ref message } if message.contains("Invalid correlation UUID")),
            "expected SerializationError on malformed correlation_id, got {:?}",
            err
        );
    }

    #[tokio::test]
    async fn test_caused_by_chain_roundtrips_through_sqlite() {
        use arc_core::aggregate::{Aggregate, Command};
        use arc_core::command_bus::{CommandBus, CommandContext};
        use arc_core::event::Event as CoreEvent;
        use arc_core::event_bus::InProcessEventBus;

        // Trivial aggregate so we can exercise CommandBus + SqliteEventStore together.
        #[derive(Default, Serialize, Deserialize)]
        struct Counter {
            v: i64,
        }
        #[derive(Clone)]
        struct Cmd {
            id: String,
        }
        impl Command for Cmd {
            fn aggregate_id(&self) -> &str {
                &self.id
            }
        }
        #[derive(Debug, thiserror::Error)]
        #[error("never")]
        struct Never;
        #[async_trait]
        impl Aggregate for Counter {
            type Command = Cmd;
            type Event = ();
            type Error = Never;
            fn aggregate_type() -> &'static str {
                "Counter"
            }
            fn version(&self) -> i64 {
                self.v
            }
            async fn handle(&self, c: Self::Command) -> Result<Vec<CoreEvent>, Self::Error> {
                Ok(vec![CoreEvent::new(NewEvent {
                    aggregate_type: "Counter",
                    aggregate_id: &c.id,
                    sequence: self.v + 1,
                    event_type: "Incremented",
                    payload: serde_json::json!({}),
                })])
            }
            fn apply(&mut self, e: &CoreEvent) {
                self.v = e.sequence;
            }
        }

        let store = setup_test_store().await;
        let bus =
            CommandBus::<Counter>::new(Box::new(store.clone()), Box::new(InProcessEventBus::new()));

        let first_ctx = CommandContext::for_actor("alice");
        let trigger_corr = first_ctx.correlation_id;
        let triggers = bus
            .dispatch(Cmd { id: "c1".into() }, first_ctx)
            .await
            .unwrap();

        let follow_ctx = CommandContext::caused_by("worker", &triggers[0]);
        let follow_corr = follow_ctx.correlation_id;
        let _ = bus
            .dispatch(Cmd { id: "c2".into() }, follow_ctx)
            .await
            .unwrap();

        // Reload from SQLite — chain must survive the trip
        let loaded_c2 = store.load("c2").await.unwrap();
        assert_eq!(loaded_c2.len(), 1);
        assert_eq!(loaded_c2[0].audit.correlation_id, trigger_corr);
        assert_eq!(loaded_c2[0].audit.correlation_id, follow_corr);
        assert_eq!(loaded_c2[0].audit.causation_id, Some(triggers[0].event_id));
    }

    #[tokio::test]
    async fn test_event_ordering_within_aggregate() {
        let store = setup_test_store().await;
        store
            .append(
                "uo",
                VersionCheck::New,
                vec![
                    stamped_event("User", "uo", 1, "UserCreated", json!({})),
                    stamped_event("User", "uo", 2, "EmailChanged", json!({})),
                ],
            )
            .await
            .unwrap();
        store
            .append(
                "uo",
                VersionCheck::Expected(2),
                vec![
                    stamped_event("User", "uo", 3, "ProfileUpdated", json!({})),
                    stamped_event("User", "uo", 4, "PasswordChanged", json!({})),
                ],
            )
            .await
            .unwrap();
        let loaded = store.load("uo").await.unwrap();
        for (i, e) in loaded.iter().enumerate() {
            assert_eq!(e.sequence, (i + 1) as i64);
        }
    }

    #[tokio::test]
    async fn test_save_then_load_snapshot() {
        let store = setup_test_store().await;
        let snap = Snapshot::new("agg-1", "User", 5, json!({ "name": "Alice" }));
        store.save_snapshot(&snap).await.unwrap();
        let loaded = store.load_snapshot("agg-1").await.unwrap();
        assert_eq!(loaded, Some(snap));
    }

    #[tokio::test]
    async fn test_load_snapshot_unknown_returns_none() {
        let store = setup_test_store().await;
        assert_eq!(store.load_snapshot("missing").await.unwrap(), None);
    }

    #[tokio::test]
    async fn test_save_snapshot_upserts_newer_version() {
        let store = setup_test_store().await;
        store
            .save_snapshot(&Snapshot::new("agg-2", "User", 3, json!({ "v": 3 })))
            .await
            .unwrap();
        let newer = Snapshot::new("agg-2", "User", 9, json!({ "v": 9 }));
        store.save_snapshot(&newer).await.unwrap();
        store
            .save_snapshot(&Snapshot::new("agg-2", "User", 4, json!({ "v": 4 })))
            .await
            .unwrap();
        let loaded = store.load_snapshot("agg-2").await.unwrap().unwrap();
        assert_eq!(loaded.version, 9);
        assert_eq!(loaded.state["v"], 9);
    }

    async fn append_with_snapshot(
        store: &SqliteEventStore,
        aggregate_id: &str,
        sequence: i64,
    ) -> EventStoreResult<()> {
        let version_check = if sequence == 1 {
            VersionCheck::New
        } else {
            VersionCheck::Expected(sequence - 1)
        };
        let events = vec![stamped_event(
            "User",
            aggregate_id,
            sequence,
            "UserChanged",
            json!({ "n": sequence }),
        )];
        let snapshot = Snapshot::new(
            aggregate_id,
            "User",
            sequence,
            json!({ "revision": 1, "state": { "n": sequence } }),
        );
        store
            .append_request(
                AppendRequest::new("User", aggregate_id, version_check, events)
                    .with_snapshot(Some(snapshot))
                    .with_queue_publication(true),
            )
            .await
    }

    #[tokio::test]
    async fn append_request_commits_events_and_snapshot_together() {
        let store = setup_test_store().await;
        append_with_snapshot(&store, "atomic", 1).await.unwrap();
        append_with_snapshot(&store, "atomic", 2).await.unwrap();
        assert_eq!(store.load_stream("User", "atomic").await.unwrap().len(), 2);
        assert_eq!(
            store.pending_publications("User", 10).await.unwrap().len(),
            2
        );
        let snap = store
            .load_snapshot_for("User", "atomic")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snap.version, 2);
        assert_eq!(snap.state, json!({ "revision": 1, "state": { "n": 2 } }));
    }

    #[tokio::test]
    async fn snapshot_write_failure_rolls_back_the_append() {
        use diesel::connection::SimpleConnection;
        let store = setup_test_store().await;
        append_with_snapshot(&store, "atomic", 1).await.unwrap();
        store.pool.get().unwrap().batch_execute(
            "CREATE TRIGGER reject_snapshot BEFORE UPDATE ON snapshots BEGIN SELECT RAISE(ABORT, 'injected snapshot failure'); END;"
        ).unwrap();
        let err = append_with_snapshot(&store, "atomic", 2).await.unwrap_err();
        assert!(
            err.to_string().contains("injected snapshot failure"),
            "{err}"
        );
        assert_eq!(store.load_stream("User", "atomic").await.unwrap().len(), 1);
        assert_eq!(
            store.pending_publications("User", 10).await.unwrap().len(),
            1
        );
        assert_eq!(
            store
                .load_snapshot_for("User", "atomic")
                .await
                .unwrap()
                .unwrap()
                .version,
            1
        );
    }

    #[tokio::test]
    async fn acknowledge_publications_removes_the_batch() {
        let store = setup_test_store().await;
        append_with_snapshot(&store, "acks", 1).await.unwrap();
        append_with_snapshot(&store, "acks", 2).await.unwrap();
        let ids: Vec<Uuid> = store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .iter()
            .map(|event| event.event_id)
            .collect();
        store.acknowledge_publications(&ids).await.unwrap();
        assert!(store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .is_empty());
    }

    #[derive(QueryableByName)]
    struct StateRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
    }

    fn stored_snapshot_state(store: &SqliteEventStore, aggregate_id: &str) -> serde_json::Value {
        let row: StateRow = diesel::sql_query("SELECT state FROM snapshots WHERE aggregate_id = ?")
            .bind::<diesel::sql_types::Text, _>(aggregate_id)
            .get_result(&mut store.pool.get().unwrap())
            .unwrap();
        serde_json::from_str(&row.state).unwrap()
    }

    fn set_stored_snapshot_state(
        store: &SqliteEventStore,
        aggregate_id: &str,
        state: &serde_json::Value,
    ) {
        diesel::sql_query("UPDATE snapshots SET state = ? WHERE aggregate_id = ?")
            .bind::<diesel::sql_types::Text, _>(state.to_string())
            .bind::<diesel::sql_types::Text, _>(aggregate_id)
            .execute(&mut store.pool.get().unwrap())
            .unwrap();
    }

    #[tokio::test]
    async fn integrity_store_seals_and_verifies_snapshots() {
        let store = setup_integrity_test_store().await;
        append_with_snapshot(&store, "sealed", 1).await.unwrap();
        let stored = stored_snapshot_state(&store, "sealed");
        assert_eq!(stored["key_id"], "test-key");
        assert_eq!(stored["mac"].as_str().map(str::len), Some(64));
        let loaded = store
            .load_snapshot_for("User", "sealed")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.state, json!({ "revision": 1, "state": { "n": 1 } }));
        assert!(store.load_snapshot("sealed").await.unwrap().is_some());

        // Standalone save_snapshot seals against the stored event signature too.
        store
            .save_snapshot(&Snapshot::new(
                "sealed",
                "User",
                1,
                json!({ "revision": 1, "state": { "n": 1 } }),
            ))
            .await
            .unwrap();
        assert!(store
            .load_snapshot_for("User", "sealed")
            .await
            .unwrap()
            .is_some());
        // ...and refuses a version with no signed event behind it.
        assert!(store
            .save_snapshot(&Snapshot::new(
                "sealed",
                "User",
                7,
                json!({ "revision": 1, "state": {} })
            ))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn tampered_or_unsealed_snapshot_is_ignored_by_integrity_store() {
        let store = setup_integrity_test_store().await;
        append_with_snapshot(&store, "tamper", 1).await.unwrap();
        let mut stored = stored_snapshot_state(&store, "tamper");

        stored["state"]["n"] = json!(999);
        set_stored_snapshot_state(&store, "tamper", &stored);
        assert_eq!(
            store.load_snapshot_for("User", "tamper").await.unwrap(),
            None
        );

        set_stored_snapshot_state(
            &store,
            "tamper",
            &json!({ "revision": 1, "state": { "n": 1 } }),
        );
        assert_eq!(
            store.load_snapshot_for("User", "tamper").await.unwrap(),
            None
        );
        assert_eq!(store.load_snapshot("tamper").await.unwrap(), None);
    }

    #[tokio::test]
    async fn command_bus_recovers_when_events_are_truncated_below_the_snapshot() {
        use arc_core::command_bus::{CommandBus, CommandContext, SnapshotPolicy};

        #[derive(Clone, Debug)]
        struct Bump;
        impl arc_core::aggregate::Command for Bump {
            fn aggregate_id(&self) -> &str {
                "trunc"
            }
        }
        #[derive(Default, Serialize, Deserialize)]
        struct Count {
            n: i64,
            version: i64,
        }
        #[async_trait]
        impl arc_core::aggregate::Aggregate for Count {
            type Command = Bump;
            type Event = ();
            type Error = std::io::Error;
            fn aggregate_type() -> &'static str {
                "Count"
            }
            fn version(&self) -> i64 {
                self.version
            }
            async fn handle(&self, _: Bump) -> Result<Vec<Event>, Self::Error> {
                Ok(vec![Event::new(NewEvent {
                    aggregate_type: "Count",
                    aggregate_id: "trunc",
                    sequence: self.version + 1,
                    event_type: "Bumped",
                    payload: json!({}),
                })])
            }
            fn apply(&mut self, event: &Event) {
                self.n += 1;
                self.version = event.sequence;
            }
        }

        let store = setup_test_store().await;
        let bus = CommandBus::<Count>::new(
            Box::new(store.clone()),
            Box::new(arc_core::event_bus::InProcessEventBus::new()),
        )
        // Snapshot on every command so each dispatch exercises the snapshot path.
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(1));
        for _ in 0..3 {
            bus.dispatch(Bump, CommandContext::system()).await.unwrap();
        }
        // Events-only restore: the stream loses versions 2 and 3, the snapshot
        // (version 3) survives.
        diesel::sql_query("DELETE FROM events WHERE aggregate_id = 'trunc' AND sequence > 1")
            .execute(&mut store.pool.get().unwrap())
            .unwrap();

        for expected in [2, 3, 4] {
            let events = bus.dispatch(Bump, CommandContext::system()).await.unwrap();
            assert_eq!(events[0].sequence, expected);
        }
        let snap = store
            .load_snapshot_for("Count", "trunc")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snap.version, 4);
        assert_eq!(snap.state["state"]["n"], json!(4));
    }

    #[tokio::test]
    async fn command_bus_replays_and_reseals_after_snapshot_tamper() {
        use arc_core::command_bus::{CommandBus, CommandContext, SnapshotPolicy};

        #[derive(Clone, Debug)]
        struct Add(i64);
        impl arc_core::aggregate::Command for Add {
            fn aggregate_id(&self) -> &str {
                "tally"
            }
        }
        #[derive(Default, Serialize, Deserialize)]
        struct Tally {
            total: i64,
            version: i64,
        }
        #[async_trait]
        impl arc_core::aggregate::Aggregate for Tally {
            type Command = Add;
            type Event = ();
            type Error = std::io::Error;
            fn aggregate_type() -> &'static str {
                "Tally"
            }
            fn version(&self) -> i64 {
                self.version
            }
            async fn handle(&self, command: Add) -> Result<Vec<Event>, Self::Error> {
                Ok(vec![Event::new(NewEvent {
                    aggregate_type: "Tally",
                    aggregate_id: "tally",
                    sequence: self.version + 1,
                    event_type: "Added",
                    payload: json!({ "n": command.0, "total": self.total + command.0 }),
                })])
            }
            fn apply(&mut self, event: &Event) {
                self.total += event.payload["n"].as_i64().unwrap_or(0);
                self.version = event.sequence;
            }
        }

        let store = setup_integrity_test_store().await;
        let bus = CommandBus::<Tally>::new(
            Box::new(store.clone()),
            Box::new(arc_core::event_bus::InProcessEventBus::new()),
        )
        // Snapshot on every command so each dispatch exercises the snapshot path.
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(1));
        bus.dispatch(Add(2), CommandContext::system())
            .await
            .unwrap();
        bus.dispatch(Add(3), CommandContext::system())
            .await
            .unwrap();

        // An attacker with DB write access inflates the snapshot.
        let mut stored = stored_snapshot_state(&store, "tally");
        assert_eq!(stored["state"]["total"], json!(5));
        stored["state"]["total"] = json!(1_000_000);
        set_stored_snapshot_state(&store, "tally", &stored);

        // The forged snapshot is rejected; the verified event chain is replayed.
        let events = bus
            .dispatch(Add(4), CommandContext::system())
            .await
            .unwrap();
        assert_eq!(events[0].payload["total"], json!(9));
        let resealed = store
            .load_snapshot_for("Tally", "tally")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resealed.version, 3);
        assert_eq!(resealed.state["state"]["total"], json!(9));
    }
}

#[cfg(test)]
mod connection_tests {
    #[tokio::test]
    async fn event_pool_configures_initial_and_replacement_connections() {
        let path = std::env::temp_dir().join(format!("arc-pool-{}.db", uuid::Uuid::new_v4()));
        let store = super::SqliteEventStore::new(path.to_str().unwrap())
            .await
            .unwrap();
        super::connection::assert_timeout_on_replacement(&store.pool);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    /// The store's own pool lends connections without r2d2's `SELECT 1`
    /// (see `connection::pool_builder`); a pool passed in keeps its policy.
    #[tokio::test]
    async fn only_the_store_owned_pool_lends_without_testing_the_connection() {
        let store = super::SqliteEventStore::new(":memory:").await.unwrap();
        assert!(!store.pool.test_on_check_out());
        let injected = diesel::r2d2::Pool::builder()
            .max_size(1)
            .build(super::ConnectionManager::new(":memory:"))
            .unwrap();
        let store = super::SqliteEventStore::with_pool(injected);
        assert!(store.pool.test_on_check_out());
    }
}
