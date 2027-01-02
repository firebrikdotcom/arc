//! # Event Store Module
//!
//! Defines the [`EventStore`] trait for persisting and retrieving events.
//!
//! ## Design Principles
//!
//! - **Append-only**: events can only be added, never modified or deleted
//! - **Optimistic concurrency**: version-based conflict detection
//! - **Stream-based**: events can be loaded by aggregate or streamed globally
//! - **Audited**: every event must carry valid [`AuditMetadata`](crate::audit::AuditMetadata)
//!   when appended (HIPAA §164.312(b))
//! - **Pluggable**: multiple implementations (SQLite, Postgres, in-memory)
//!
//! ## HIPAA defense-in-depth
//!
//! `EventStore::append` MUST call `event.audit.validate()?` for each event
//! before persisting. The `CommandBus` validates first, but the store is the
//! durable boundary — it must not trust upstream.
//!
//! ## Duplicate events
//!
//! An `event_id` is stored once. An append that repeats one MUST store nothing and return
//! [`EventStoreError::DuplicateEvent`] with the first repeated id in batch order, also when
//! the append would be a version conflict.
//!
//! ## Lost answers
//!
//! Callers take every other error of an append to mean that nothing was stored. When a store sent
//! the commit and cannot tell its outcome, it MUST return [`EventStoreError::CommitUnknown`].

use crate::audit::AuditError;
use crate::event::Event;
#[cfg(test)]
use crate::event::NewEvent;
use crate::integrity::IntegrityError;
use crate::personal::{
    not_enabled, validate_records, ErasureReport, PersonalLookup, PersonalRecord,
};
use crate::snapshot::Snapshot;
use async_trait::async_trait;
use std::collections::HashSet;
use thiserror::Error;
use uuid::Uuid;

/// Version check strategy for optimistic concurrency control.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VersionCheck {
    /// First event for this aggregate (expected version is 0)
    New,
    /// Require aggregate to be at this exact version
    Expected(i64),
    /// Automatically load and use current version (use sparingly)
    Auto,
}

impl VersionCheck {
    pub fn version(&self) -> Option<i64> {
        match self {
            VersionCheck::New => Some(0),
            VersionCheck::Expected(v) => Some(*v),
            VersionCheck::Auto => None,
        }
    }
}

/// Errors that can occur during event store operations.
///
/// Non-exhaustive: a `match` outside this crate needs a wildcard arm (`_ => ..`), so that a new
/// variant in a later release does not break it.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum EventStoreError {
    /// Optimistic concurrency conflict.
    #[error("Concurrency conflict: expected version {expected}, but aggregate is at version {actual} (aggregate_id: {aggregate_id})")]
    ConcurrencyConflict {
        aggregate_id: String,
        expected: i64,
        actual: i64,
    },

    /// The append carries an event whose `event_id` is already stored, in this stream or any
    /// other, or carries the same `event_id` twice. Nothing of the append was stored.
    ///
    /// It wins over [`ConcurrencyConflict`](Self::ConcurrencyConflict) and
    /// [`InvalidSequence`](Self::InvalidSequence), because a client that resends a request
    /// usually resends its old expected version too. It says only that the id is taken: compare
    /// the stored event with the request before you report success (see "Safe retries" in
    /// `docs/command-bus.md`).
    #[error("event id {event_id} is already used")]
    DuplicateEvent { event_id: Uuid },

    #[error("Aggregate not found: {aggregate_id}")]
    AggregateNotFound { aggregate_id: String },

    #[error(
        "Invalid event sequence: expected {expected}, got {actual} (aggregate_id: {aggregate_id})"
    )]
    InvalidSequence {
        aggregate_id: String,
        expected: i64,
        actual: i64,
    },

    /// One or more events in an `append` batch had invalid audit metadata.
    /// Defense-in-depth: the bus should have caught this first.
    #[error(
        "Audit metadata validation failed for event {event_index} (aggregate_id: {aggregate_id}): {source}"
    )]
    InvalidAudit {
        aggregate_id: String,
        event_index: usize,
        #[source]
        source: AuditError,
    },

    /// An event in an `append` batch has an empty (or whitespace-only)
    /// `aggregate_type` or `aggregate_id`. The empty pair is reserved for
    /// projection marker checkpoints (ADR 0006), and a stream needs both.
    #[error(
        "Event {event_index} (aggregate_id: {aggregate_id:?}) has an empty {field}; every event needs a non-empty aggregate_type and aggregate_id"
    )]
    InvalidStreamIdentity {
        aggregate_id: String,
        event_index: usize,
        field: &'static str,
    },

    /// Stored event signatures are missing or do not match the recomputed
    /// integrity chain.
    #[error("Integrity validation failed: {source}")]
    Integrity {
        #[from]
        source: IntegrityError,
    },

    /// The personal fields stored for an event do not match the hash in the event: somebody
    /// changed the row (see [`personal`](crate::personal)).
    #[error("the personal fields stored for event {event_id} were changed: they do not match the hash in the event")]
    PersonalDataMismatch { event_id: Uuid },

    #[error("Database error: {message}")]
    DatabaseError { message: String },

    /// A database error caused by a lost race with another writer, after which nothing was
    /// written: SQLite `BUSY`/`LOCKED`, or PostgreSQL's serialization failure (40001),
    /// deadlock (40P01) or lock timeout (55P03). Running the whole command again can succeed;
    /// the [`CommandBus`](crate::command_bus::CommandBus) does so under its
    /// [`RetryPolicy`](crate::retry::RetryPolicy). Displays like
    /// [`DatabaseError`](Self::DatabaseError).
    #[error("Database error: {message}")]
    Transient { message: String },

    /// The commit was sent, and no answer said whether it succeeded: the connection was lost,
    /// or the database stopped, meanwhile. Everything of the append is stored, or nothing is.
    ///
    /// It is never transient: running the command again could save it twice. Send the same
    /// events (the same `event_id`s) again: a [`DuplicateEvent`](Self::DuplicateEvent) then says
    /// that the first try was stored. Loading the stream does not settle it, because the database
    /// can still be finishing the commit. See "Safe retries" in `docs/command-bus.md`.
    #[error("the commit's outcome is unknown, the events may or may not be stored: {message}")]
    CommitUnknown { message: String },

    #[error("Serialization error: {message}")]
    SerializationError { message: String },

    #[error("I/O error: {0}")]
    IoError(#[from] std::io::Error),

    /// The store does not implement an optional capability such as snapshot
    /// persistence or exact-event lookup.
    #[error("operation is not supported by this store")]
    Unsupported,

    /// The server does not accept writes now, and nothing was stored: for a PostgreSQL write
    /// guard (`PostgresEventStore::with_write_guard`) that has lost its right to write, and for
    /// [`CommandBus::erase_subject`](crate::command_bus::CommandBus::erase_subject) while the bus
    /// refuses writes. HTTP answers 503. Never transient.
    #[error("writes are refused by this server at the moment; nothing was saved")]
    WritesRefused,

    #[error("Event store error: {message}")]
    Other { message: String },
}

impl EventStoreError {
    pub fn database(message: impl Into<String>) -> Self {
        EventStoreError::DatabaseError {
            message: message.into(),
        }
    }

    /// A [`Transient`](Self::Transient) error: a lost race after which nothing was written.
    pub fn transient(message: impl Into<String>) -> Self {
        EventStoreError::Transient {
            message: message.into(),
        }
    }

    /// A [`CommitUnknown`](Self::CommitUnknown) error: nobody knows whether the events are
    /// stored.
    pub fn commit_unknown(message: impl Into<String>) -> Self {
        EventStoreError::CommitUnknown {
            message: message.into(),
        }
    }

    /// Whether the events may be stored although the append failed: only
    /// [`CommitUnknown`](Self::CommitUnknown).
    #[must_use]
    pub fn is_commit_unknown(&self) -> bool {
        matches!(self, EventStoreError::CommitUnknown { .. })
    }

    /// Whether running the operation again can succeed: only [`Transient`](Self::Transient).
    /// A [`ConcurrencyConflict`](Self::ConcurrencyConflict) is never transient: the command
    /// was decided on a stale version and the caller must decide again. Neither is a
    /// [`DuplicateEvent`](Self::DuplicateEvent): the id stays taken.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        matches!(self, EventStoreError::Transient { .. })
    }

    /// The same error again (`std::io::Error` cannot be cloned).
    pub(crate) fn replica(&self) -> Self {
        match self {
            Self::ConcurrencyConflict {
                aggregate_id,
                expected,
                actual,
            } => Self::ConcurrencyConflict {
                aggregate_id: aggregate_id.clone(),
                expected: *expected,
                actual: *actual,
            },
            Self::DuplicateEvent { event_id } => Self::DuplicateEvent {
                event_id: *event_id,
            },
            Self::AggregateNotFound { aggregate_id } => Self::AggregateNotFound {
                aggregate_id: aggregate_id.clone(),
            },
            Self::InvalidSequence {
                aggregate_id,
                expected,
                actual,
            } => Self::InvalidSequence {
                aggregate_id: aggregate_id.clone(),
                expected: *expected,
                actual: *actual,
            },
            Self::InvalidAudit {
                aggregate_id,
                event_index,
                source,
            } => Self::invalid_audit(aggregate_id, *event_index, source.clone()),
            Self::InvalidStreamIdentity {
                aggregate_id,
                event_index,
                field,
            } => Self::InvalidStreamIdentity {
                aggregate_id: aggregate_id.clone(),
                event_index: *event_index,
                field,
            },
            Self::Integrity { source } => Self::Integrity {
                source: source.clone(),
            },
            Self::PersonalDataMismatch { event_id } => Self::PersonalDataMismatch {
                event_id: *event_id,
            },
            Self::DatabaseError { message } => Self::database(message),
            Self::Transient { message } => Self::transient(message),
            Self::CommitUnknown { message } => Self::commit_unknown(message),
            Self::SerializationError { message } => Self::serialization(message),
            Self::IoError(error) => {
                Self::IoError(std::io::Error::new(error.kind(), error.to_string()))
            }
            Self::Unsupported => Self::Unsupported,
            Self::WritesRefused => Self::WritesRefused,
            Self::Other { message } => Self::other(message),
        }
    }

    pub fn serialization(message: impl Into<String>) -> Self {
        EventStoreError::SerializationError {
            message: message.into(),
        }
    }

    pub fn other(message: impl Into<String>) -> Self {
        EventStoreError::Other {
            message: message.into(),
        }
    }

    pub fn invalid_audit(
        aggregate_id: impl Into<String>,
        event_index: usize,
        source: AuditError,
    ) -> Self {
        EventStoreError::InvalidAudit {
            aggregate_id: aggregate_id.into(),
            event_index,
            source,
        }
    }
}

/// Result type for event store operations.
pub type EventStoreResult<T> = Result<T, EventStoreError>;

/// Helper for store implementations: validate every event before persisting.
/// Returns `Err(EventStoreError::InvalidStreamIdentity)` when the stream's
/// `aggregate_id`, or an event's `aggregate_type` or `aggregate_id`, is empty
/// or whitespace-only, and `Err(EventStoreError::InvalidAudit)` when an
/// event's audit is invalid, on the first failure.
pub fn validate_audit_batch(aggregate_id: &str, events: &[Event]) -> EventStoreResult<()> {
    for (idx, ev) in events.iter().enumerate() {
        let blank = [
            ("aggregate_type", ev.aggregate_type.as_str()),
            ("aggregate_id", ev.aggregate_id.as_str()),
            ("aggregate_id", aggregate_id),
        ]
        .into_iter()
        .find(|(_, value)| value.trim().is_empty());
        if let Some((field, _)) = blank {
            return Err(EventStoreError::InvalidStreamIdentity {
                aggregate_id: aggregate_id.to_string(),
                event_index: idx,
                field,
            });
        }
        ev.audit
            .validate()
            .map_err(|e| EventStoreError::invalid_audit(aggregate_id, idx, e))?;
    }
    Ok(())
}

/// Helper for store implementations: the first `event_id` that an earlier event of the same
/// batch already has. Such a batch is an
/// [`EventStoreError::DuplicateEvent`] before the database is touched.
#[must_use]
pub fn first_repeated_id(events: &[Event]) -> Option<Uuid> {
    let mut seen = HashSet::with_capacity(events.len());
    events
        .iter()
        .map(|event| event.event_id)
        .find(|id| !seen.insert(*id))
}

/// Which events [`EventStore::stream_for_projection`] reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectionRead<'a> {
    /// Every event of the given types (full rebuild).
    All,
    /// Events past the projection's checkpoint for their aggregate, plus every
    /// event of aggregates with no checkpoint row for that projection.
    AfterCheckpoints { projection: &'a str },
}

/// One command's write: its events, whether they are published durably, and the
/// aggregate snapshot taken after folding those events.
///
/// Built by `CommandBus::dispatch` and handed to
/// [`EventStore::append_request`]. `snapshot.version` equals the last event's
/// sequence when present.
///
/// Non-exhaustive: outside this crate, build one with [`AppendRequest::new`] and the `with_*`
/// setters, and destructure it with `..`.
///
/// ```
/// # use arc_core::event_store::{AppendRequest, VersionCheck};
/// let request = AppendRequest::new("account", "a-1", VersionCheck::New, Vec::new())
///     .with_queue_publication(true);
/// assert!(request.snapshot.is_none() && request.personal.is_empty());
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct AppendRequest<'a> {
    pub aggregate_type: &'a str,
    pub aggregate_id: &'a str,
    pub version_check: VersionCheck,
    pub events: Vec<Event>,
    pub snapshot: Option<Snapshot>,
    /// Publish the events durably: they stay pending until acknowledged
    /// (see [`EventStore::append_to_with_publication`]).
    pub queue_publication: bool,
    /// The personal fields taken out of `events` (see [`personal`](crate::personal)), empty for
    /// most requests. A store saves them in the transaction of the events, or refuses the request.
    pub personal: Vec<PersonalRecord>,
}

impl<'a> AppendRequest<'a> {
    /// A request for `events`, with no snapshot, no durable publication and no personal fields.
    #[must_use]
    pub fn new(
        aggregate_type: &'a str,
        aggregate_id: &'a str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> Self {
        Self {
            aggregate_type,
            aggregate_id,
            version_check,
            events,
            snapshot: None,
            queue_publication: false,
            personal: Vec::new(),
        }
    }

    /// The aggregate snapshot taken after folding the events, if any.
    #[must_use]
    pub fn with_snapshot(mut self, snapshot: Option<Snapshot>) -> Self {
        self.snapshot = snapshot;
        self
    }

    /// Whether the events are published durably (see
    /// [`EventStore::append_to_with_publication`]).
    #[must_use]
    pub fn with_queue_publication(mut self, queue_publication: bool) -> Self {
        self.queue_publication = queue_publication;
        self
    }

    /// The personal fields taken out of the events (see [`personal`](crate::personal)).
    #[must_use]
    pub fn with_personal(mut self, personal: Vec<PersonalRecord>) -> Self {
        self.personal = personal;
        self
    }
}

/// Why several appends in one database transaction stored nothing.
///
/// Non-exhaustive: outside this crate, build one with [`BatchAppendError::at`] or
/// [`BatchAppendError::whole`] (or `From<EventStoreError>`).
#[derive(Debug, Error)]
#[error("{}", describe_batch_failure(.index, .source))]
#[non_exhaustive]
pub struct BatchAppendError {
    /// The position of the request that failed, or `None` when the transaction failed as a
    /// whole (it could not begin or commit, for example).
    pub index: Option<usize>,
    #[source]
    pub source: EventStoreError,
}

fn describe_batch_failure(index: &Option<usize>, source: &EventStoreError) -> String {
    match index {
        Some(index) => format!("append {index} of the transaction failed: {source}"),
        None => format!("the transaction failed: {source}"),
    }
}

impl BatchAppendError {
    /// Request `index` of the batch failed.
    #[must_use]
    pub fn at(index: usize, source: EventStoreError) -> Self {
        Self {
            index: Some(index),
            source,
        }
    }

    /// The transaction failed as a whole, not because of one request.
    #[must_use]
    pub fn whole(source: EventStoreError) -> Self {
        Self {
            index: None,
            source,
        }
    }
}

/// [`BatchAppendError::whole`].
impl From<EventStoreError> for BatchAppendError {
    fn from(source: EventStoreError) -> Self {
        Self::whole(source)
    }
}

/// Where a store writes and how: see [`EventStore::transaction_scope`].
#[derive(Clone, PartialEq, Eq)]
pub struct TransactionScope(String);

impl TransactionScope {
    /// A scope from everything that must be equal: the kind of store, the database and schema,
    /// how events are signed, and any guard on writes.
    pub fn new(identity: impl Into<String>) -> Self {
        Self(identity.into())
    }
}

/// Without the identity: it can hold a key's fingerprint.
impl std::fmt::Debug for TransactionScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TransactionScope(..)")
    }
}

/// Helper for implementations of [`EventStore::append_batch`]: [`validate_audit_batch`] for
/// every request, [`validate_records`] for its personal fields, and
/// [`EventStoreError::DuplicateEvent`] when an `event_id` is in the batch twice, in one request or
/// in two.
pub fn validate_batch(requests: &[AppendRequest<'_>]) -> Result<(), BatchAppendError> {
    let mut seen = HashSet::new();
    for (index, request) in requests.iter().enumerate() {
        let failed = |source| BatchAppendError::at(index, source);
        validate_audit_batch(request.aggregate_id, &request.events).map_err(failed)?;
        validate_records(&request.events, &request.personal).map_err(failed)?;
        for event in &request.events {
            if !seen.insert(event.event_id) {
                return Err(failed(EventStoreError::DuplicateEvent {
                    event_id: event.event_id,
                }));
            }
        }
    }
    Ok(())
}

/// Trait for event store implementations.
///
/// `append` MUST invoke `validate_audit_batch` before persisting (HIPAA defense
/// in depth). The `CommandBus` also validates upstream — both layers run.
#[async_trait]
pub trait EventStore: Send + Sync {
    /// Whether appends can atomically queue durable event publication.
    fn supports_durable_publication(&self) -> bool {
        false
    }

    /// Whether the [`CommandBus`](crate::command_bus::CommandBus) may run a command again
    /// after a transient error, asked before each retry. `true` by default. A store whose
    /// appends can join a transaction its caller owns returns `false` while one is open:
    /// running the command again alone would leave the rest of that transaction behind.
    fn retry_allowed(&self) -> bool {
        true
    }

    /// Append events that stay pending for publication until acknowledged. The events
    /// must become pending atomically with their append (Arc's SQL stores find them
    /// after a per-type cursor and write nothing extra in the append transaction).
    /// Optional: opting in against an unsupported custom store fails closed.
    async fn append_to_with_publication(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        let _ = (aggregate_type, aggregate_id, version_check, events);
        Err(EventStoreError::Unsupported)
    }

    /// Load at most `limit` queued events for one aggregate type, in append order.
    /// Values must come from the authoritative event log, including integrity checks.
    async fn pending_publications(
        &self,
        aggregate_type: &str,
        limit: usize,
    ) -> EventStoreResult<Vec<Event>> {
        let _ = (aggregate_type, limit);
        Err(EventStoreError::Unsupported)
    }

    /// Persist acknowledgements the store buffers in memory (cursor-based stores flush them
    /// in batches in the background). Call it before a process stops. The default does
    /// nothing.
    async fn flush_publications(&self) -> EventStoreResult<()> {
        Ok(())
    }

    /// Record that the carrier delivered an event. Call it only after delivery succeeded.
    /// Stores may buffer it and persist it in a later batch; one lost in a crash only means
    /// the event is delivered again.
    async fn acknowledge_publication(&self, event_id: uuid::Uuid) -> EventStoreResult<()> {
        let _ = event_id;
        Err(EventStoreError::Unsupported)
    }

    /// Acknowledge several deliveries. The default calls
    /// [`acknowledge_publication`](Self::acknowledge_publication) for every id
    /// and returns the first error after attempting all of them; stores
    /// override it to record the batch at once.
    async fn acknowledge_publications(&self, event_ids: &[uuid::Uuid]) -> EventStoreResult<()> {
        let mut first_error = None;
        for event_id in event_ids {
            if let Err(error) = self.acknowledge_publication(*event_id).await {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Append one command's events and, when present, its snapshot.
    ///
    /// The default appends through [`append_to`](Self::append_to) or
    /// [`append_to_with_publication`](Self::append_to_with_publication), then
    /// saves the snapshot best-effort: a snapshot failure is logged and never
    /// fails the append, because the event log stays authoritative. Stores that
    /// can, override this to commit events and snapshot in one transaction.
    ///
    /// The default refuses a request with `personal` fields: it has no place for them.
    async fn append_request(&self, request: AppendRequest<'_>) -> EventStoreResult<()> {
        let AppendRequest {
            aggregate_type,
            aggregate_id,
            version_check,
            events,
            snapshot,
            queue_publication,
            personal,
        } = request;
        if !personal.is_empty() {
            return Err(not_enabled());
        }
        if queue_publication {
            self.append_to_with_publication(aggregate_type, aggregate_id, version_check, events)
                .await?;
        } else {
            self.append_to(aggregate_type, aggregate_id, version_check, events)
                .await?;
        }
        if let Some(snapshot) = snapshot {
            match self.save_snapshot(&snapshot).await {
                Ok(()) => {}
                Err(EventStoreError::Unsupported) => {
                    tracing::debug!(%aggregate_type, %aggregate_id, "store does not persist snapshots");
                }
                Err(error) => {
                    tracing::warn!(%error, %aggregate_type, %aggregate_id, "snapshot write failed; next load replays");
                }
            }
        }
        Ok(())
    }

    /// Append several commands' events in one database transaction: all of `requests`, or
    /// nothing. Used by [`CommandBus::transaction`](crate::command_bus::CommandBus::transaction).
    ///
    /// Requests are written in order, and events keep that order in the store. Two requests
    /// can name the same stream; the second one's version check then counts the first one's
    /// events. A request without events is skipped. Implementations must check with
    /// [`validate_batch`] first, and report a stored `event_id` as
    /// [`DuplicateEvent`](EventStoreError::DuplicateEvent) even when an earlier request is a
    /// version conflict.
    ///
    /// Events with `queue_publication` become pending as in
    /// [`append_to_with_publication`](Self::append_to_with_publication), but they may be
    /// acknowledged through another store of the same [scope](Self::transaction_scope).
    ///
    /// Optional, together with [`transaction_scope`](Self::transaction_scope): the default
    /// stores nothing and returns [`EventStoreError::Unsupported`].
    async fn append_batch(&self, requests: Vec<AppendRequest<'_>>) -> Result<(), BatchAppendError> {
        let _ = requests;
        Err(EventStoreError::Unsupported.into())
    }

    /// Identifies where and how this store writes, or `None` when it does not support
    /// [`append_batch`](Self::append_batch) (the default).
    ///
    /// Two stores may return equal scopes only when either of them would write the other's
    /// events exactly as the other does: same database and tables, same signatures, same
    /// guards. Scopes are compared while both stores are alive, so an address in memory can be
    /// part of one.
    async fn transaction_scope(&self) -> EventStoreResult<Option<TransactionScope>> {
        Ok(None)
    }

    /// Whether new events may have forgettable fields (see [`personal`](crate::personal)): the
    /// store saves [`AppendRequest::personal`] with the events. `false` by default; the command bus
    /// then refuses an event with such fields.
    fn supports_personal_data(&self) -> bool {
        false
    }

    /// The personal fields of each of `event_ids`, in the same order. One answer must come from one
    /// state of the database, so that an erasure at the same moment never looks like
    /// [`PersonalLookup::Missing`]. Works whether or not
    /// [new events may have such fields](Self::supports_personal_data).
    async fn personal_data(&self, event_ids: &[Uuid]) -> EventStoreResult<Vec<PersonalLookup>> {
        let _ = event_ids;
        Err(EventStoreError::Unsupported)
    }

    /// Delete the personal fields of every event of one person, of all aggregate types in this
    /// database, and record for each event that it was erased, in one transaction. The events do
    /// not change. Safe to repeat; the report then says 0. A first answer of 0 means that nothing is
    /// stored for this id: check it. Implementations refuse a blank id
    /// ([`validate_subject`](crate::personal::validate_subject)).
    ///
    /// It cannot stop a command that is running from saving more: stop those first, and see the
    /// steps in `docs/forgettable-payloads.md` for the copies that only the application knows.
    async fn erase_subject(&self, subject_id: &str) -> EventStoreResult<ErasureReport> {
        let _ = subject_id;
        Err(EventStoreError::Unsupported)
    }

    /// Append events to the store for a specific aggregate.
    ///
    /// Implementations must call `validate_audit_batch(aggregate_id, &events)?`
    /// before any persistence work.
    async fn append(
        &self,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()>;

    /// Append to the stream identified by aggregate type and instance ID.
    ///
    /// The default preserves compatibility with stores that historically keyed
    /// streams only by instance ID. Multi-aggregate stores override this to
    /// enforce `(aggregate_type, aggregate_id, sequence)` identity.
    async fn append_to(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        let _ = aggregate_type;
        self.append(aggregate_id, version_check, events).await
    }

    async fn load(&self, aggregate_id: &str) -> EventStoreResult<Vec<Event>>;

    async fn load_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<Vec<Event>> {
        let _ = aggregate_type;
        self.load(aggregate_id).await
    }

    /// Load one persisted event by its complete stream identity.
    ///
    /// The default returns [`EventStoreError::Unsupported`] so implementations
    /// that do not provide bounded exact-event lookup fail closed instead of
    /// falling back to an unbounded stream read.
    async fn load_event(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        sequence: i64,
    ) -> EventStoreResult<Option<Event>> {
        let _ = (aggregate_type, aggregate_id, sequence);
        Err(EventStoreError::Unsupported)
    }

    async fn load_from(
        &self,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> EventStoreResult<Vec<Event>>;

    async fn load_stream_from(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> EventStoreResult<Vec<Event>> {
        let _ = aggregate_type;
        self.load_from(aggregate_id, from_sequence).await
    }

    async fn stream_all(&self, from_position: i64) -> EventStoreResult<Vec<Event>>;

    /// Events of `event_types` for a projection, ordered by append position
    /// (`events.id`), with integrity verified as in [`stream_all`](Self::stream_all).
    /// Empty `event_types` returns no events.
    ///
    /// The default reads everything with `stream_all(0)` and ignores `read`:
    /// correctness never depends on the filter, because the projection engine
    /// re-checks every event against its checkpoint. SQL stores override it
    /// to read only events past each aggregate's checkpoint.
    async fn stream_for_projection(
        &self,
        event_types: &[String],
        read: ProjectionRead<'_>,
    ) -> EventStoreResult<Vec<Event>> {
        let _ = read;
        if event_types.is_empty() {
            return Ok(Vec::new());
        }
        let mut events = self.stream_all(0).await?;
        events.retain(|event| event_types.contains(&event.event_type));
        Ok(events)
    }

    async fn get_version(&self, aggregate_id: &str) -> EventStoreResult<i64>;

    async fn get_stream_version(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<i64> {
        let _ = aggregate_type;
        self.get_version(aggregate_id).await
    }

    /// Persist an aggregate snapshot (upsert by `aggregate_type` + `aggregate_id`).
    /// Implementations must not replace a stored snapshot with a lower version.
    ///
    /// Default returns `EventStoreError::Unsupported` so stores that have not
    /// implemented snapshotting compile unchanged and fail loudly if a caller
    /// tries to save one.
    async fn save_snapshot(&self, snapshot: &Snapshot) -> EventStoreResult<()> {
        let _ = snapshot;
        Err(EventStoreError::Unsupported)
    }

    /// Load the latest snapshot for an aggregate, if one exists.
    ///
    /// Default returns `Ok(None)` — safe because the caller then replays the
    /// stream from sequence 0, which is always correct, just slower.
    async fn load_snapshot(&self, aggregate_id: &str) -> EventStoreResult<Option<Snapshot>> {
        let _ = aggregate_id;
        Ok(None)
    }

    async fn load_snapshot_for(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<Option<Snapshot>> {
        let _ = aggregate_type;
        self.load_snapshot(aggregate_id).await
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// In-memory implementation, public for downstream test code.
// ─────────────────────────────────────────────────────────────────────────────

#[cfg(any(test, feature = "test-utils"))]
mod in_memory {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::Mutex as TokioMutex;

    /// In-memory event store. Available to downstream crates via the
    /// `test-utils` feature flag.
    ///
    /// Validates audit metadata on every append (same contract as production
    /// stores) so behavior matches what real implementations enforce.
    #[derive(Clone, Default)]
    pub struct InMemoryEventStore {
        events: Arc<TokioMutex<Vec<Event>>>,
        snapshots: Arc<TokioMutex<HashMap<(String, String), Snapshot>>>,
        personal: Arc<TokioMutex<PersonalRows>>,
        keep_personal: bool,
    }

    #[derive(Default)]
    struct PersonalRows {
        records: HashMap<Uuid, PersonalRecord>,
        erased: HashSet<Uuid>,
    }

    impl InMemoryEventStore {
        pub fn new() -> Self {
            Self::default()
        }

        /// Whether new events may have forgettable fields (see [`personal`](crate::personal)).
        pub fn with_forgettable_payloads(mut self, on: bool) -> Self {
            self.keep_personal = on;
            self
        }
    }

    /// Refuse a batch with an `event_id` that is stored or repeated, as the SQL stores do.
    fn reject_duplicates(stored: &[Event], events: &[Event]) -> EventStoreResult<()> {
        let stored: HashSet<Uuid> = stored.iter().map(|event| event.event_id).collect();
        let duplicate = first_repeated_id(events).or_else(|| {
            events
                .iter()
                .map(|event| event.event_id)
                .find(|id| stored.contains(id))
        });
        match duplicate {
            Some(event_id) => Err(EventStoreError::DuplicateEvent { event_id }),
            None => Ok(()),
        }
    }

    /// Append to `store`, of the stream's `aggregate_type` or, with `None`, of the id alone.
    fn append_in(
        store: &mut Vec<Event>,
        aggregate_type: Option<&str>,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        reject_duplicates(store, &events)?;
        let current_version = store
            .iter()
            .filter(|event| {
                aggregate_type.is_none_or(|kind| event.aggregate_type == kind)
                    && event.aggregate_id == aggregate_id
            })
            .map(|event| event.sequence)
            .max()
            .unwrap_or(0);

        if let Some(expected) = version_check.version() {
            if current_version != expected {
                return Err(EventStoreError::ConcurrencyConflict {
                    aggregate_id: aggregate_id.to_string(),
                    expected,
                    actual: current_version,
                });
            }
        }

        // Match the SQL stores, which persist whole seconds.
        store.extend(
            events
                .into_iter()
                .map(Event::with_stored_timestamp_precision),
        );
        Ok(())
    }

    #[async_trait]
    impl EventStore for InMemoryEventStore {
        async fn append(
            &self,
            aggregate_id: &str,
            version_check: VersionCheck,
            events: Vec<Event>,
        ) -> EventStoreResult<()> {
            validate_audit_batch(aggregate_id, &events)?;
            let mut store = self.events.lock().await;
            append_in(&mut store, None, aggregate_id, version_check, events)
        }

        async fn append_to(
            &self,
            aggregate_type: &str,
            aggregate_id: &str,
            version_check: VersionCheck,
            events: Vec<Event>,
        ) -> EventStoreResult<()> {
            validate_audit_batch(aggregate_id, &events)?;
            let mut store = self.events.lock().await;
            append_in(
                &mut store,
                Some(aggregate_type),
                aggregate_id,
                version_check,
                events,
            )
        }

        async fn append_request(&self, request: AppendRequest<'_>) -> EventStoreResult<()> {
            self.append_batch(vec![request])
                .await
                .map_err(|error| error.source)
        }

        fn supports_personal_data(&self) -> bool {
            self.keep_personal
        }

        async fn personal_data(&self, event_ids: &[Uuid]) -> EventStoreResult<Vec<PersonalLookup>> {
            let personal = self.personal.lock().await;
            Ok(event_ids
                .iter()
                .map(|id| match personal.records.get(id) {
                    _ if personal.erased.contains(id) => PersonalLookup::Erased,
                    Some(record) => PersonalLookup::Stored(record.clone()),
                    None => PersonalLookup::Missing,
                })
                .collect())
        }

        async fn erase_subject(&self, subject_id: &str) -> EventStoreResult<ErasureReport> {
            crate::personal::validate_subject(subject_id)?;
            let mut personal = self.personal.lock().await;
            let ids: Vec<Uuid> = personal
                .records
                .values()
                .filter(|record| record.subject_id == subject_id)
                .map(|record| record.event_id)
                .collect();
            for id in &ids {
                personal.records.remove(id);
                personal.erased.insert(*id);
            }
            Ok(ErasureReport::new(ids.len() as u64))
        }

        async fn append_batch(
            &self,
            requests: Vec<AppendRequest<'_>>,
        ) -> Result<(), BatchAppendError> {
            validate_batch(&requests)?;
            if requests.iter().any(|request| request.queue_publication) {
                return Err(EventStoreError::Unsupported.into());
            }
            if !self.keep_personal && requests.iter().any(|request| !request.personal.is_empty()) {
                return Err(not_enabled().into());
            }
            let mut snapshots = Vec::new();
            {
                let mut store = self.events.lock().await;
                let mut personal = self.personal.lock().await;
                let mut records = Vec::new();
                // A stored id anywhere in the batch wins over a version conflict.
                for (index, request) in requests.iter().enumerate() {
                    reject_duplicates(&store, &request.events)
                        .map_err(|source| BatchAppendError::at(index, source))?;
                }
                let before = store.len();
                for (index, request) in requests.into_iter().enumerate() {
                    if request.events.is_empty() {
                        continue;
                    }
                    let appended = append_in(
                        &mut store,
                        Some(request.aggregate_type),
                        request.aggregate_id,
                        request.version_check,
                        request.events,
                    );
                    if let Err(source) = appended {
                        store.truncate(before);
                        return Err(BatchAppendError::at(index, source));
                    }
                    snapshots.extend(request.snapshot);
                    records.extend(request.personal);
                }
                personal
                    .records
                    .extend(records.into_iter().map(|record| (record.event_id, record)));
            }
            for snapshot in &snapshots {
                self.save_snapshot(snapshot).await?;
            }
            Ok(())
        }

        async fn transaction_scope(&self) -> EventStoreResult<Option<TransactionScope>> {
            let personal = if self.keep_personal { "|personal" } else { "" };
            Ok(Some(TransactionScope::new(format!(
                "memory:{:p}{personal}",
                Arc::as_ptr(&self.events)
            ))))
        }

        async fn load(&self, aggregate_id: &str) -> EventStoreResult<Vec<Event>> {
            let store = self.events.lock().await;
            Ok(store
                .iter()
                .filter(|e| e.aggregate_id == aggregate_id)
                .cloned()
                .collect())
        }

        async fn load_stream(
            &self,
            aggregate_type: &str,
            aggregate_id: &str,
        ) -> EventStoreResult<Vec<Event>> {
            let store = self.events.lock().await;
            Ok(store
                .iter()
                .filter(|event| {
                    event.aggregate_type == aggregate_type && event.aggregate_id == aggregate_id
                })
                .cloned()
                .collect())
        }

        async fn load_event(
            &self,
            aggregate_type: &str,
            aggregate_id: &str,
            sequence: i64,
        ) -> EventStoreResult<Option<Event>> {
            let store = self.events.lock().await;
            Ok(store
                .iter()
                .find(|event| {
                    event.aggregate_type == aggregate_type
                        && event.aggregate_id == aggregate_id
                        && event.sequence == sequence
                })
                .cloned())
        }

        async fn load_from(
            &self,
            aggregate_id: &str,
            from_sequence: i64,
        ) -> EventStoreResult<Vec<Event>> {
            let store = self.events.lock().await;
            Ok(store
                .iter()
                .filter(|e| e.aggregate_id == aggregate_id && e.sequence >= from_sequence)
                .cloned()
                .collect())
        }

        async fn load_stream_from(
            &self,
            aggregate_type: &str,
            aggregate_id: &str,
            from_sequence: i64,
        ) -> EventStoreResult<Vec<Event>> {
            let store = self.events.lock().await;
            Ok(store
                .iter()
                .filter(|event| {
                    event.aggregate_type == aggregate_type
                        && event.aggregate_id == aggregate_id
                        && event.sequence >= from_sequence
                })
                .cloned()
                .collect())
        }

        async fn stream_all(&self, from_position: i64) -> EventStoreResult<Vec<Event>> {
            let store = self.events.lock().await;
            Ok(store.iter().skip(from_position as usize).cloned().collect())
        }

        async fn get_version(&self, aggregate_id: &str) -> EventStoreResult<i64> {
            let store = self.events.lock().await;
            Ok(store
                .iter()
                .filter(|e| e.aggregate_id == aggregate_id)
                .map(|e| e.sequence)
                .max()
                .unwrap_or(0))
        }

        async fn get_stream_version(
            &self,
            aggregate_type: &str,
            aggregate_id: &str,
        ) -> EventStoreResult<i64> {
            let store = self.events.lock().await;
            Ok(store
                .iter()
                .filter(|event| {
                    event.aggregate_type == aggregate_type && event.aggregate_id == aggregate_id
                })
                .map(|event| event.sequence)
                .max()
                .unwrap_or(0))
        }

        async fn save_snapshot(&self, snapshot: &Snapshot) -> EventStoreResult<()> {
            let mut snapshots = self.snapshots.lock().await;
            let key = (
                snapshot.aggregate_type.clone(),
                snapshot.aggregate_id.clone(),
            );
            // Like the SQL stores: never replace a newer snapshot with an older one.
            if snapshots
                .get(&key)
                .is_none_or(|stored| stored.version <= snapshot.version)
            {
                snapshots.insert(key, snapshot.clone());
            }
            Ok(())
        }

        async fn load_snapshot(&self, aggregate_id: &str) -> EventStoreResult<Option<Snapshot>> {
            let snapshots = self.snapshots.lock().await;
            Ok(snapshots
                .iter()
                .find(|((_, id), _)| id == aggregate_id)
                .map(|(_, snapshot)| snapshot.clone()))
        }

        async fn load_snapshot_for(
            &self,
            aggregate_type: &str,
            aggregate_id: &str,
        ) -> EventStoreResult<Option<Snapshot>> {
            let snapshots = self.snapshots.lock().await;
            Ok(snapshots
                .get(&(aggregate_type.to_string(), aggregate_id.to_string()))
                .cloned())
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub use in_memory::InMemoryEventStore;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::AuditMetadata;
    use crate::event::Event;
    use serde_json::json;

    #[test]
    fn test_version_check_new() {
        assert_eq!(VersionCheck::New.version(), Some(0));
    }

    #[test]
    fn test_version_check_expected() {
        assert_eq!(VersionCheck::Expected(5).version(), Some(5));
    }

    #[test]
    fn test_version_check_auto() {
        assert_eq!(VersionCheck::Auto.version(), None);
    }

    #[test]
    fn test_error_messages() {
        let error = EventStoreError::ConcurrencyConflict {
            aggregate_id: "user-123".to_string(),
            expected: 5,
            actual: 6,
        };
        let msg = error.to_string();
        assert!(msg.contains("expected version 5"));
        assert!(msg.contains("aggregate is at version 6"));
        assert!(msg.contains("user-123"));

        assert!(EventStoreError::database("X").to_string().contains("X"));
        assert!(EventStoreError::serialization("Y")
            .to_string()
            .contains("Y"));
    }

    #[test]
    fn test_validate_audit_batch_rejects_pending() {
        let mut e = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "u1",
            sequence: 1,
            event_type: "X",
            payload: json!({}),
        });
        e.audit = AuditMetadata::pending();
        let err = validate_audit_batch("u1", &[e]).unwrap_err();
        assert!(matches!(
            err,
            EventStoreError::InvalidAudit { event_index: 0, .. }
        ));
    }

    #[test]
    fn test_validate_audit_batch_rejects_a_blank_stream_identity() {
        for (aggregate_type, aggregate_id, stream_id, field) in [
            ("", "u1", "u1", "aggregate_type"),
            (" \t", "u1", "u1", "aggregate_type"),
            ("User", "", "u1", "aggregate_id"),
            ("User", "u1", " ", "aggregate_id"),
        ] {
            let e = Event::new(NewEvent {
                aggregate_type,
                aggregate_id,
                sequence: 1,
                event_type: "X",
                payload: json!({}),
            })
            .with_audit(AuditMetadata::test_default());
            let err = validate_audit_batch(stream_id, &[e]).unwrap_err();
            assert!(
                matches!(
                    err,
                    EventStoreError::InvalidStreamIdentity { event_index: 0, field: f, .. } if f == field
                ),
                "{aggregate_type:?}/{aggregate_id:?}/{stream_id:?}: {err}"
            );
        }
    }

    #[test]
    fn test_validate_audit_batch_passes_stamped() {
        let e = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "u1",
            sequence: 1,
            event_type: "X",
            payload: json!({}),
        })
        .with_audit(AuditMetadata::test_default());
        validate_audit_batch("u1", &[e]).expect("stamped audit must pass");
    }

    #[tokio::test]
    async fn test_in_memory_store_rejects_pending_audit() {
        let store = InMemoryEventStore::new();
        let e = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "u1",
            sequence: 1,
            event_type: "X",
            payload: json!({}),
        }); // pending
        let err = store
            .append("u1", VersionCheck::New, vec![e])
            .await
            .unwrap_err();
        assert!(matches!(err, EventStoreError::InvalidAudit { .. }));
    }

    #[tokio::test]
    async fn test_in_memory_store_persists_stamped_event() {
        let store = InMemoryEventStore::new();
        let e = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "u1",
            sequence: 1,
            event_type: "X",
            payload: json!({}),
        })
        .with_audit(AuditMetadata::test_default());
        store
            .append("u1", VersionCheck::New, vec![e.clone()])
            .await
            .unwrap();
        let loaded = store.load("u1").await.unwrap();
        assert_eq!(loaded.len(), 1);
        // Like the SQL stores, the in-memory store keeps whole seconds.
        assert_eq!(
            store.load_event("User", "u1", 1).await.unwrap(),
            Some(e.with_stored_timestamp_precision())
        );
        assert_eq!(store.load_event("Order", "u1", 1).await.unwrap(), None);
        assert_eq!(store.load_event("User", "u1", 2).await.unwrap(), None);
    }

    fn stamped(aggregate_id: &str, sequence: i64) -> Event {
        Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id,
            sequence,
            event_type: "X",
            payload: serde_json::json!({}),
        })
        .with_audit(AuditMetadata::test_default())
    }

    fn is_duplicate(result: &EventStoreResult<()>, id: Uuid) -> bool {
        matches!(result, Err(EventStoreError::DuplicateEvent { event_id }) if *event_id == id)
    }

    #[test]
    fn duplicate_event_names_the_id_and_is_not_transient() {
        let event_id = Uuid::new_v4();
        let error = EventStoreError::DuplicateEvent { event_id };
        assert_eq!(
            error.to_string(),
            format!("event id {event_id} is already used")
        );
        assert!(!error.is_transient());
    }

    #[tokio::test]
    async fn repeated_id_in_one_batch_is_duplicate() {
        let first = stamped("u1", 1);
        let mut second = stamped("u1", 2);
        assert_eq!(first_repeated_id(&[first.clone(), second.clone()]), None);
        second.event_id = first.event_id;
        let events = vec![first.clone(), second];
        assert_eq!(first_repeated_id(&events), Some(first.event_id));

        let store = InMemoryEventStore::new();
        let result = store.append("u1", VersionCheck::New, events).await;
        assert!(is_duplicate(&result, first.event_id), "{result:?}");
        assert!(store.load("u1").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn duplicate_event_id_reports_duplicate_event() {
        let store = InMemoryEventStore::new();
        let first = stamped("u1", 1);
        store
            .append("u1", VersionCheck::New, vec![first.clone()])
            .await
            .unwrap();

        // Another stream, after a new event; and the same request with its old version.
        let mut copy = stamped("u2", 2);
        copy.event_id = first.event_id;
        let other = store
            .append_to(
                "User",
                "u2",
                VersionCheck::New,
                vec![stamped("u2", 1), copy],
            )
            .await;
        let resent = store
            .append("u1", VersionCheck::New, vec![first.clone()])
            .await;
        for result in [other, resent] {
            assert!(is_duplicate(&result, first.event_id), "{result:?}");
        }
        assert_eq!(store.stream_all(0).await.unwrap().len(), 1);

        // New ids with the old version are still a conflict.
        let stale = store
            .append("u1", VersionCheck::New, vec![stamped("u1", 1)])
            .await;
        assert!(
            matches!(stale, Err(EventStoreError::ConcurrencyConflict { .. })),
            "{stale:?}"
        );
    }

    #[tokio::test]
    async fn test_in_memory_snapshot_save_then_load() {
        let store = InMemoryEventStore::new();
        let snap = Snapshot::new("u1", "User", 3, json!({ "name": "Alice" }));
        store.save_snapshot(&snap).await.unwrap();
        let loaded = store.load_snapshot("u1").await.unwrap();
        assert_eq!(loaded, Some(snap));
    }

    #[tokio::test]
    async fn test_in_memory_load_snapshot_unknown_returns_none() {
        let store = InMemoryEventStore::new();
        assert_eq!(store.load_snapshot("missing").await.unwrap(), None);
    }

    #[tokio::test]
    async fn test_in_memory_snapshot_overwrites_on_resave() {
        let store = InMemoryEventStore::new();
        store
            .save_snapshot(&Snapshot::new("u1", "User", 3, json!({ "v": 3 })))
            .await
            .unwrap();
        let newer = Snapshot::new("u1", "User", 9, json!({ "v": 9 }));
        store.save_snapshot(&newer).await.unwrap();
        store
            .save_snapshot(&Snapshot::new("u1", "User", 4, json!({ "v": 4 })))
            .await
            .unwrap();
        let loaded = store.load_snapshot("u1").await.unwrap().unwrap();
        assert_eq!(loaded.version, 9, "older snapshot never replaces newer");
        assert_eq!(loaded.state["v"], 9);
    }
}
