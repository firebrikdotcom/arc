//! [`LaravelEventStore`]: Arc's [`EventStore`] on a Laravel for Rust SQLite or PostgreSQL
//! connection.
//!
//! Every statement goes through Laravel's query API on the configured connection, so it joins
//! the transaction the calling task has open on that connection (`db::transaction`). The SQL
//! and row encoding mirror `arc_es_sqlite::SqliteEventStore` on SQLite and
//! `arc_es_postgres::PostgresEventStore` on PostgreSQL, so one database can be read and
//! written by both stores.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arc_core::audit::AuditMetadata;
use arc_core::event::Event;
use arc_core::event_store::{
    AppendRequest, EventStore, EventStoreError, EventStoreResult, VersionCheck, first_repeated_id,
    validate_audit_batch,
};
use arc_core::integrity::{
    EventSignature, HmacSha256Chain, IntegrityChain, IntegrityError, open_sealed_snapshot,
    seal_snapshot, sign_next_event, signing_fingerprint, verify_event,
};
use arc_core::retry::RetryPolicy;
use arc_core::snapshot::Snapshot;
use async_trait::async_trait;
use laravel::db::{
    self, Connection, DatabaseError, DatabaseManager, ErrorKind, Query, Row, ServerError,
    Transaction,
};
use uuid::Uuid;

use crate::group::{GroupCommit, Writer};
use crate::sql::{self, Dialect, Sql};

/// Attempts for a standalone append: one. On SQLite, Laravel begins transactions with
/// `BEGIN IMMEDIATE`, which takes the write lock and waits up to the connection's busy timeout
/// for it. When SQLite still answers `BUSY`/`LOCKED` (or PostgreSQL
/// reports a serialization failure, deadlock or lock timeout), the append returns
/// [`EventStoreError::Transient`] and the [`LaravelCommandBus`](crate::LaravelCommandBus) runs
/// the whole command again under its retry policy; retrying here too would multiply the two.
/// Inside an application transaction the append is a savepoint and runs once.
const APPEND_ATTEMPTS: u32 = 1;

/// Attempts for the transaction of an acknowledgement flush, which no command retries: Laravel's
/// `transaction_with_attempts` runs it again on SQLite `BUSY`/`LOCKED`, or a PostgreSQL deadlock
/// or serialization failure.
const FLUSH_TRANSACTION_ATTEMPTS: u32 = 3;

/// The tables the store needs, created by the crate's migration.
pub(crate) const TABLES: [&str; 5] = [
    "events",
    "snapshots",
    "event_publications",
    "event_publication_cursors",
    "event_publication_acks",
];

/// How long a freshly appended event stays out of [`EventStore::pending_publications`], so a
/// relay doesn't redeliver events whose after-commit delivery is still running.
pub const DEFAULT_PUBLICATION_GRACE: Duration = Duration::from_secs(5);

/// How long an acknowledgement may stay only in memory before a background flush persists it
/// to `event_publication_acks`, in a short transaction of its own that batches every
/// acknowledgement gathered meanwhile. Commands never write acknowledgements.
pub const DEFAULT_ACK_FLUSH_INTERVAL: Duration = Duration::from_millis(250);

/// Consecutive failed attempts after which a background flush stops retrying and leaves its
/// acknowledgements to the next acknowledgement's flush or relay pass. Bounded, so graceful
/// shutdown (which waits for background tasks) is never held up for long.
const FLUSH_ATTEMPTS: u32 = 5;

/// The shortest wait between two attempts of a failed background flush.
const MIN_FLUSH_RETRY_WAIT: Duration = Duration::from_millis(10);

/// The in-memory half of cursor-based publication, shared by every clone of a store.
///
/// `stash` maps each event this process appended with publication to its `events.id`, until
/// the event is acknowledged. `acked` holds, per aggregate type, the acknowledged ids not yet
/// persisted to `event_publication_acks`. A flush persists them and moves the cursor over the
/// contiguous acknowledged run after it (whichever process acknowledged it); ids leave
/// `acked` only once a committed flush wrote them, so a flush that rolls back is redone.
/// `seeded` holds the types whose cursor this process's committed appends made sure exists
/// (see [`LaravelEventStore::queue_publication`]).
#[derive(Default)]
struct PublicationState {
    stash: HashMap<Uuid, (String, i64)>,
    acked: HashMap<String, BTreeSet<i64>>,
    seeded: HashSet<String>,
    /// When the oldest unpersisted acknowledgement arrived.
    oldest_ack: Option<Instant>,
    /// When the earliest background flush waiting to run is due.
    flush_due: Option<Instant>,
    /// Whether a background flush task exists (waiting, running or about to end). There is
    /// never more than one: acknowledgements that arrive meanwhile set `flush_again`.
    flush_running: bool,
    /// An acknowledgement arrived while the flush task existed: it flushes once more.
    flush_again: bool,
    /// PostgreSQL: types whose persisted acknowledgements the cursor hasn't passed yet (the
    /// move was skipped, or ran inside the application's transaction), for the next root flush.
    unmoved: BTreeSet<String>,
}

impl PublicationState {
    fn has_unpersisted(&self) -> bool {
        self.acked.values().any(|ids| !ids.is_empty())
    }

    /// Forget acknowledgements a committed flush persisted.
    fn flushed(&mut self, outcome: &FlushOutcome) {
        for (aggregate_type, id) in &outcome.persisted {
            if let Some(ids) = self.acked.get_mut(aggregate_type) {
                ids.remove(id);
            }
            if !outcome.moved {
                self.unmoved.insert(aggregate_type.clone());
            }
        }
        self.acked.retain(|_, ids| !ids.is_empty());
        if !self.has_unpersisted() {
            self.oldest_ack = None;
        }
    }
}

/// What a flush wrote, to apply to [`PublicationState`] once its transaction committed.
#[derive(Default)]
struct FlushOutcome {
    persisted: Vec<(String, i64)>,
    /// Whether the flush also moved the cursors (SQLite).
    moved: bool,
}

type SharedPublication = Arc<Mutex<PublicationState>>;

fn lock(state: &SharedPublication) -> std::sync::MutexGuard<'_, PublicationState> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Owned by the background flush task: if the task ends any other way than normally (a panic,
/// or the runtime dropping it), clears the flags that keep other flush tasks from starting, so
/// acknowledgements are still flushed later.
struct FlushGuard {
    publication: SharedPublication,
    armed: bool,
}

impl FlushGuard {
    fn new(publication: SharedPublication) -> Self {
        Self {
            publication,
            armed: true,
        }
    }

    /// The task ended normally and has already cleared its flags (a new task may own them now).
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for FlushGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut state = lock(&self.publication);
            state.flush_running = false;
            state.flush_due = None;
            state.flush_again = false;
        }
    }
}

/// Arc's [`EventStore`] on a Laravel for Rust SQLite or PostgreSQL connection.
///
/// The store holds only a connection name and the optional integrity key; it resolves the
/// connection on every call, so it must be used inside a Laravel context (a request, a
/// command, a listener, or `Application::scope`). Laravel's `db` helpers panic outside one.
/// The connection's driver picks the SQL: SQLite or PostgreSQL, each behind its cargo feature.
///
/// Appends run in `transaction_with_attempts` on the store's connection: a transaction of
/// their own when none is open, or a savepoint inside the caller's `db::transaction`, so the
/// events commit or roll back with the caller's model writes. Use the same connection for the
/// store and the application transaction; a store on another connection commits on its own
/// (on SQLite it would also wait for the application transaction's lock on the file).
#[derive(Clone)]
pub struct LaravelEventStore {
    connection: Option<Arc<str>>,
    integrity: Option<Arc<IntegrityConfig>>,
    publication: SharedPublication,
    /// Serializes this process's root flushes, so two never persist the same acknowledgements.
    flushing: Arc<tokio::sync::Mutex<()>>,
    /// PostgreSQL: consecutive root flushes that couldn't take the cursor's table lock.
    lock_misses: Arc<AtomicU32>,
    /// PostgreSQL: when the last `pg_locks` probe found `events` busy, so flushes right after
    /// it skip the move without probing again (see [`PROBE_REUSE`]).
    probe_busy_at: Arc<Mutex<Option<Instant>>>,
    /// Background flush tasks started (tests).
    flush_tasks: Arc<AtomicU32>,
    grace: Duration,
    ack_flush: Duration,
    separate: bool,
    group: Option<GroupCommit>,
    retry: RetryPolicy,
    writer: Arc<Writer>,
}

/// The name this store had while it only ran on SQLite.
pub type LaravelSqliteEventStore = LaravelEventStore;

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

impl Default for LaravelEventStore {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for LaravelEventStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaravelEventStore")
            .field("connection", &self.connection)
            .field(
                "integrity_key_id",
                &self.integrity.as_ref().map(|i| &i.key_id),
            )
            .field("publication_grace", &self.grace)
            .field("ack_flush_interval", &self.ack_flush)
            .field("separate", &self.separate)
            .field("group_commit", &self.group)
            .field("retry_policy", &self.retry)
            .finish()
    }
}

impl LaravelEventStore {
    /// A store on the application's default database connection, without integrity signing.
    #[must_use]
    pub fn new() -> Self {
        Self {
            connection: None,
            integrity: None,
            publication: SharedPublication::default(),
            flushing: Arc::default(),
            lock_misses: Arc::default(),
            probe_busy_at: Arc::default(),
            flush_tasks: Arc::default(),
            group: None,
            retry: RetryPolicy::default(),
            writer: Arc::default(),
            grace: DEFAULT_PUBLICATION_GRACE,
            ack_flush: DEFAULT_ACK_FLUSH_INTERVAL,
            separate: false,
        }
    }

    /// A store on the connection registered under `name`.
    #[must_use]
    pub fn on_connection(name: impl Into<String>) -> Self {
        Self {
            connection: Some(Arc::from(name.into())),
            ..Self::new()
        }
    }

    /// A store whose tables live in a database of their own, on the connection registered
    /// under `name` (`ARC_SEPARATE_DATABASE`).
    ///
    /// Appends commit on that connection right away, even inside the application's
    /// `db::transaction`: they are not atomic with the application's writes, and they become
    /// visible before the application commits. Delivery still waits for the application's
    /// commit; when it rolls back, the events stay committed and pending until
    /// `relay_pending_publications` delivers them. Reads don't take the write lock.
    #[must_use]
    pub fn separate(name: impl Into<String>) -> Self {
        Self {
            separate: true,
            ..Self::on_connection(name)
        }
    }

    /// Whether the store keeps its tables in a database of their own (see [`Self::separate`]).
    #[must_use]
    pub fn is_separate(&self) -> bool {
        self.separate
    }

    /// How old an event must be (by its audit `timestamp_utc_us`) before
    /// [`pending_publications`](EventStore::pending_publications) returns it. The window keeps
    /// a relay from redelivering events whose after-commit delivery is still in flight;
    /// [`DEFAULT_PUBLICATION_GRACE`] by default. Zero returns every pending event.
    #[must_use]
    pub fn with_publication_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// How long acknowledgements may stay only in memory before a transaction of their own
    /// persists them ([`DEFAULT_ACK_FLUSH_INTERVAL`] by default). Zero persists each one right
    /// away. Keep it below the [publication grace](Self::with_publication_grace), or another
    /// process's relay may redeliver events this one already delivered.
    #[must_use]
    pub fn with_ack_flush_interval(mut self, interval: Duration) -> Self {
        self.ack_flush = interval;
        self
    }

    /// Commit standalone commands of [`LaravelCommandBus`](crate::LaravelCommandBus)es on this
    /// store in groups: up to `group.max_commands()` per transaction, the first one waiting at
    /// most `group.max_wait()` for the others. Each command still runs (load, handle, append,
    /// snapshot) in a savepoint of its own and gets its own result. Commands inside an open
    /// transaction aren't grouped. `max_commands` 1 turns it off (the default).
    #[must_use]
    pub fn with_group_commit(mut self, group: GroupCommit) -> Self {
        self.group = group.is_on().then_some(group);
        self
    }

    /// The group-commit settings in effect, or `None` when off.
    #[must_use]
    pub fn group_commit(&self) -> Option<GroupCommit> {
        self.group
    }

    /// How [`LaravelCommandBus`](crate::LaravelCommandBus)es built on this store (by
    /// [`crate::command_bus`]) retry a command that failed with a transient database error.
    /// [`RetryPolicy::default`] unless changed; [`ArcConfig`](crate::ArcConfig) sets it from
    /// `ARC_BUSY_RETRY_*`.
    #[must_use]
    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry = policy;
        self
    }

    /// The retry policy command buses built on this store start with.
    #[must_use]
    pub fn retry_policy(&self) -> RetryPolicy {
        self.retry
    }

    pub(crate) fn writer(&self) -> &Arc<Writer> {
        &self.writer
    }

    /// The acknowledgement flush interval in effect.
    #[must_use]
    pub fn ack_flush_interval(&self) -> Duration {
        self.ack_flush
    }

    /// The publication grace window in effect.
    #[must_use]
    pub fn publication_grace(&self) -> Duration {
        self.grace
    }

    /// Sign appended events with an HMAC-SHA256 chain and verify it on every load, like
    /// `SqliteEventStore::new_with_integrity_key`. The key must be at least 32 bytes.
    ///
    /// # Errors
    ///
    /// Returns [`EventStoreError::Integrity`] when the key is shorter than 32 bytes.
    pub fn with_integrity_key(
        self,
        key: impl Into<Vec<u8>>,
        key_id: impl Into<String>,
    ) -> EventStoreResult<Self> {
        let chain = HmacSha256Chain::new(key).map_err(EventStoreError::from)?;
        Ok(self.with_integrity_chain(Arc::new(chain), key_id))
    }

    /// Sign and verify with a custom [`IntegrityChain`]. Replaces an earlier key or chain and its
    /// [actor signing](Self::with_actor_signing).
    #[must_use]
    pub fn with_integrity_chain(
        mut self,
        chain: Arc<dyn IntegrityChain>,
        key_id: impl Into<String>,
    ) -> Self {
        self.integrity = Some(Arc::new(IntegrityConfig {
            chain,
            key_id: key_id.into(),
            sign_actor: false,
        }));
        self
    }

    /// Whether the signatures of new events also cover their `actor_id` (off by default), so
    /// that changing it in the database is reported as a broken chain. Call it after the
    /// integrity key is set. Events stored before keep the signature they have and still
    /// verify; a store reads both formats whatever this says. An Arc version without this method
    /// rejects events signed this way: upgrade every process that reads the database first.
    ///
    /// # Errors
    ///
    /// When it is turned on without an integrity key, or for a custom chain that does not support it.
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
        signing_fingerprint(
            integrity.chain.as_ref(),
            &integrity.key_id,
            integrity.sign_actor,
        )?;
        self.integrity = Some(Arc::new(integrity));
        Ok(self)
    }

    /// The configured connection name, or `None` for the default connection.
    #[must_use]
    pub fn connection_name(&self) -> Option<&str> {
        self.connection.as_deref()
    }

    /// Whether appends are signed and loads verified.
    #[must_use]
    pub fn has_integrity(&self) -> bool {
        self.integrity.is_some()
    }

    /// Resolve the store's connection, on whichever backend it is configured with.
    ///
    /// # Errors
    ///
    /// Fails when the connection isn't registered or its driver is disabled.
    ///
    /// # Panics
    ///
    /// Panics outside a Laravel application context.
    pub fn connection(&self) -> laravel::Result<Connection> {
        match &self.connection {
            Some(name) => db::connection(name),
            None => db::default_connection(),
        }
    }

    /// Resolve the store's connection through `manager`, which works outside a Laravel
    /// context (in a provider's `boot`, for example).
    ///
    /// # Errors
    ///
    /// Fails when the connection isn't registered or its driver is disabled.
    pub fn connection_in(&self, manager: &DatabaseManager) -> laravel::Result<Connection> {
        match &self.connection {
            Some(name) => manager.connection(name),
            None => manager.default_connection(),
        }
    }

    /// The same as [`connection`](Self::connection), under its name from before Laravel for
    /// Rust 0.3 had one connection type.
    ///
    /// # Errors
    ///
    /// As [`connection`](Self::connection).
    ///
    /// # Panics
    ///
    /// Panics outside a Laravel application context.
    #[deprecated(note = "use `connection`, which now works on every backend")]
    pub fn any_connection(&self) -> laravel::Result<Connection> {
        self.connection()
    }

    /// The same as [`connection_in`](Self::connection_in), under its name from before Laravel
    /// for Rust 0.3 had one connection type.
    ///
    /// # Errors
    ///
    /// As [`connection_in`](Self::connection_in).
    #[deprecated(note = "use `connection_in`, which now works on every backend")]
    pub fn any_connection_in(&self, manager: &DatabaseManager) -> laravel::Result<Connection> {
        self.connection_in(manager)
    }

    /// The same as [`missing_tables`](Self::missing_tables), under its name from before Laravel
    /// for Rust 0.3 had one connection type.
    ///
    /// # Errors
    ///
    /// As [`missing_tables`](Self::missing_tables).
    #[deprecated(note = "use `missing_tables`, which now works on every backend")]
    pub async fn missing_tables_in(connection: &Connection) -> laravel::Result<Vec<&'static str>> {
        Self::missing_tables(connection).await
    }

    /// The Arc tables missing from `connection`'s database (on SQLite or PostgreSQL), in
    /// migration order. PostgreSQL looks them up on the connection's `search_path`.
    ///
    /// # Errors
    ///
    /// Fails when the database can't be queried or its driver isn't supported.
    pub async fn missing_tables(connection: &Connection) -> laravel::Result<Vec<&'static str>> {
        let dialect = Dialect::of(connection.driver())?;
        let mut missing = Vec::new();
        for table in TABLES {
            let found: Option<i64> = connection
                .query(sql::TABLE_EXISTS.on(dialect))
                .bind(table)
                .use_write_connection()
                .scalar()
                .await?;
            if found.unwrap_or(0) == 0 {
                missing.push(table);
            }
        }
        Ok(missing)
    }

    /// The store's connection and its dialect.
    fn db_connection(&self) -> EventStoreResult<(Connection, Dialect)> {
        let connection = self.connection().map_err(database_error)?;
        let dialect = Dialect::of(connection.driver()).map_err(database_error)?;
        Ok((connection, dialect))
    }

    /// The connection for a read, and its dialect. Every read the store runs goes to the
    /// writer (see [`read`]), so a read replica never serves a stale stream head.
    ///
    /// On SQLite, a read inside a transaction already runs under the database's write lock:
    /// Laravel begins a transaction on a writable SQLite connection with `BEGIN IMMEDIATE`,
    /// which waits for the lock (up to the busy timeout) before the transaction's first
    /// statement. `CommandBus` reads the stream before it appends, so that read never holds a
    /// read lock SQLite would refuse to upgrade once another connection writes (`SQLITE_BUSY`,
    /// or `SQLITE_BUSY_SNAPSHOT` in WAL mode). Outside a transaction a read takes no lock.
    ///
    /// When the open transaction is on another connection, the store's read would wait for
    /// that connection's lock on the same file, so the read fails at once instead (see
    /// [`on_other_connection`]).
    ///
    /// A [separate](Self::separate) store never joins the application's transaction, so it
    /// reads on its own. PostgreSQL locks rows, not the database, and reads what is committed.
    async fn read_connection(&self) -> EventStoreResult<(Connection, Dialect)> {
        let (connection, dialect) = self.db_connection()?;
        if dialect == Dialect::Sqlite && !self.separate && on_other_connection(&connection) {
            return Err(other_connection());
        }
        Ok((connection, dialect))
    }

    async fn append_internal(&self, request: AppendRequest<'_>) -> EventStoreResult<()> {
        let AppendRequest {
            aggregate_type,
            aggregate_id,
            version_check,
            events: new_events,
            snapshot,
            queue_publication,
            personal,
            ..
        } = request;
        if !personal.is_empty() {
            return Err(EventStoreError::other(
                "arc-laravel cannot store forgettable payload fields (see docs/forgettable-payloads.md); nothing was saved",
            ));
        }
        if new_events.is_empty() {
            return Ok(());
        }

        // Defense-in-depth: reject any event with invalid audit before touching the DB.
        validate_audit_batch(aggregate_id, &new_events)?;
        if let Some(event_id) = first_repeated_id(&new_events) {
            return Err(EventStoreError::DuplicateEvent { event_id });
        }

        let (connection, dialect) = self.db_connection()?;
        let integrity = self.integrity.as_deref();
        let new_events = &new_events;
        let snapshot = snapshot.as_ref();
        // A transaction already open in this task, on another connection: these events would
        // commit even if it rolls back. Refuse before writing anything, unless the separate
        // database was chosen on purpose.
        if !self.separate && on_other_connection(&connection) {
            return Err(other_connection());
        }

        // Domain failures found before anything is written come back as `Ok(Err(..))`, so the
        // caller gets the exact `EventStoreError`. A version conflict found by the insert is an
        // `Err` carrying the `EventStoreError`, which rolls the transaction (or savepoint) back.
        // SQL failures are `Err(..)` too. A version conflict found by the insert leaves the
        // stream head unread, and is read once the (sub)transaction rolled back: the events
        // inserted before it must not stay, and after a unique violation (SQLite, or the
        // PostgreSQL fallback) PostgreSQL rejects every further statement.
        // Set when an attempt of a transaction of its own (not a savepoint) wrote everything and
        // returned: an error after that is the `COMMIT`'s, or of the work after it.
        let committing = AtomicBool::new(false);
        let committing = &committing;
        let outcome = connection
            .transaction_with_attempts(
                APPEND_ATTEMPTS,
                async |tx| -> laravel::Result<EventStoreResult<()>> {
                    committing.store(false, Ordering::Relaxed);
                    // SQLite: the transaction holds the write lock before anything is read
                    // (Laravel's `BEGIN IMMEDIATE`, or the open transaction this savepoint is
                    // in), so a read never has to upgrade its lock later, which SQLite refuses
                    // with SQLITE_BUSY without waiting whenever another connection writes.
                    // PostgreSQL takes no lock: the unique index decides between two appends
                    // at one version.
                    read_committed_root(tx).await?;

                    // `New` and `Expected` don't read the stream head: the events are inserted
                    // at `expected + 1..` and the UNIQUE (aggregate_type, aggregate_id,
                    // sequence) index reports a stream that moved on. Only `Auto` reads it.
                    let expected = match version_check.version() {
                        Some(expected) => expected,
                        None => stream_version(tx, dialect, aggregate_type, aggregate_id).await?,
                    };

                    if let Some(error) = sequence_error(aggregate_id, expected, new_events) {
                        // A stale expectation reports the conflict, as when the head is read.
                        let actual =
                            stream_version(tx, dialect, aggregate_type, aggregate_id).await?;
                        let error = if actual == expected {
                            error
                        } else {
                            conflict(aggregate_id, expected, actual)
                        };
                        let stored = stored_ids(tx.query(sql::STORED_IDS.on(dialect)), new_events);
                        return Ok(Err(duplicate_or(&stored.await?, new_events, error)));
                    }

                    // The event at `expected` must exist (the stream may be shorter than the
                    // caller thinks); with integrity on, its signature starts the chain.
                    let mut previous_signature = EventSignature::genesis();
                    if expected > 0 {
                        let row = tx
                            .query(sql::CHAIN_ROW_AT.on(dialect))
                            .bind(aggregate_type.to_owned())
                            .bind(aggregate_id.to_owned())
                            .bind(expected)
                            .select_one()
                            .await?;
                        let Some(row) = row else {
                            let actual =
                                stream_version(tx, dialect, aggregate_type, aggregate_id).await?;
                            let error = conflict(aggregate_id, expected, actual);
                            let stored =
                                stored_ids(tx.query(sql::STORED_IDS.on(dialect)), new_events);
                            return Ok(Err(duplicate_or(&stored.await?, new_events, error)));
                        };
                        if integrity.is_some() {
                            match previous_from_row(Some(&row), aggregate_id) {
                                Ok(signature) => previous_signature = signature,
                                Err(error) => return Ok(Err(error)),
                            }
                        }
                    }

                    let mut records = Vec::with_capacity(new_events.len());
                    for event in new_events {
                        let mut record = match NewEventRecord::from_event(event) {
                            Ok(record) => record,
                            Err(error) => return Ok(Err(error)),
                        };
                        if let Some(integrity) = integrity {
                            let mut persisted_event = event.clone();
                            persisted_event.timestamp = (record.timestamp as u64) * 1000;
                            let signature =
                                match integrity.sign(&previous_signature, &persisted_event) {
                                    Ok(signature) => signature,
                                    Err(error) => return Ok(Err(error)),
                                };
                            previous_signature = signature.clone();
                            record.integrity_signature = Some(signature.0);
                            record.integrity_key_id = Some(integrity.key_id.clone());
                        }
                        records.push(record);
                    }

                    let mut inserted = Vec::with_capacity(records.len());
                    for (record, event) in records.into_iter().zip(new_events) {
                        match record.insert(tx, dialect).await {
                            Ok(Some(id)) => inserted.push((event.event_id, id)),
                            // Another writer has this sequence: PostgreSQL's `ON CONFLICT DO
                            // NOTHING` inserted nothing, or (SQLite, and a fallback) the
                            // insert hit the unique index. Roll back whatever this attempt
                            // inserted, earlier events of the batch included; the head is
                            // read after the rollback.
                            Ok(None) => return Err(RolledBack::conflict(expected)),
                            Err(error) if is_sequence_conflict(&error, dialect) => {
                                return Err(RolledBack::conflict(expected));
                            }
                            Err(error) if is_duplicate_event_id(&error, dialect) => {
                                return Err(RolledBack::error(EventStoreError::DuplicateEvent {
                                    event_id: event.event_id,
                                }));
                            }
                            Err(error) => return Err(error),
                        }
                    }

                    if queue_publication {
                        self.queue_publication(tx, dialect, aggregate_type, &inserted)
                            .await?;
                    }

                    // This transaction owns the commit. SQLite: it holds the write lock, so
                    // take the dispatch's delivery ticket now, and tickets follow commit order.
                    // PostgreSQL commits concurrently: take it in the first after-commit
                    // callback, as soon as the commit is done, so tickets follow the order
                    // commits completed (which keeps each stream in order). Inside an open
                    // transaction the bus reserves it itself (see `ArcLaravelEventBus`).
                    if tx.level() == 1 {
                        match dialect {
                            Dialect::Sqlite => crate::delivery::reserve_in_append(),
                            Dialect::Postgres => {
                                // The callbacks run in a task of their own: carry the slot.
                                if let Some(slot) = crate::delivery::current_reservation() {
                                    tx.after_commit(move || async move {
                                        slot.reserve();
                                        Ok(())
                                    })
                                    .await?;
                                }
                            }
                        }
                    }

                    if let Some(snapshot) = snapshot {
                        let last_sequence = new_events.last().map_or(expected, |e| e.sequence);
                        let snapshot = match integrity {
                            Some(integrity) => {
                                let signature = if snapshot.version == last_sequence {
                                    previous_signature.clone()
                                } else {
                                    match event_signature_at(
                                        tx,
                                        dialect,
                                        aggregate_type,
                                        aggregate_id,
                                        snapshot.version,
                                    )
                                    .await?
                                    {
                                        Some(signature) => signature,
                                        None => {
                                            return Ok(Err(broken(aggregate_id, snapshot.version)));
                                        }
                                    }
                                };
                                match seal_snapshot(
                                    integrity.chain.as_ref(),
                                    &integrity.key_id,
                                    snapshot,
                                    &signature,
                                ) {
                                    Ok(sealed) => sealed,
                                    Err(error) => {
                                        return Err(RolledBack::error(error.into()));
                                    }
                                }
                            }
                            None => snapshot.clone(),
                        };
                        upsert_snapshot(tx, dialect, &snapshot).await?;
                    }

                    committing.store(tx.level() == 1, Ordering::Relaxed);
                    Ok(Ok(()))
                },
            )
            .await;

        match outcome {
            Ok(result) => result,
            Err(error) => match RolledBack::take(&error) {
                Some(Rollback::Error(error)) => Err(error),
                Some(Rollback::Conflict { expected }) => {
                    // The attempt (or savepoint) rolled back; inside an application
                    // transaction this read joins it again.
                    let actual: Option<i64> = read(&connection, sql::STREAM_VERSION, dialect)
                        .bind(aggregate_type.to_owned())
                        .bind(aggregate_id.to_owned())
                        .scalar::<Option<i64>>()
                        .await
                        .map_err(database_error)?
                        .flatten();
                    let error = conflict(aggregate_id, expected, actual.unwrap_or(0));
                    // The winner may be the same request, sent twice. Asked after the rollback:
                    // before it, this append's own earlier rows would look stored.
                    let stored =
                        stored_ids(read(&connection, sql::STORED_IDS, dialect), new_events)
                            .await
                            .map_err(database_error)?;
                    Err(duplicate_or(&stored, new_events, error))
                }
                None if committing.load(Ordering::Relaxed) => Err(commit_error(error, dialect)),
                None => Err(database_error(error)),
            },
        }
    }

    /// Remember the appended ids until they're acknowledged. The first durable append of each
    /// type in this process also makes sure the type's cursor exists, just below its first
    /// event, inside the append transaction: a crash right after the commit can't leave the
    /// event without a cursor (and so never published). SQLite commits in id order under its
    /// single writer, so a cursor that already exists is below this event; `INSERT OR IGNORE`
    /// keeps it. PostgreSQL commits ids out of order, so the lower cursor wins (`LEAST`), which
    /// keeps it below another process's uncommitted lower id. One statement per type per
    /// process; every other append writes nothing.
    async fn queue_publication(
        &self,
        tx: &mut Transaction<'_>,
        dialect: Dialect,
        aggregate_type: &str,
        inserted: &[(Uuid, i64)],
    ) -> laravel::Result<()> {
        let seeded = lock(&self.publication).seeded.contains(aggregate_type);
        let seeds = match (seeded, inserted.first()) {
            (false, Some((_, first))) => {
                tx.query(sql::SEED_CURSOR.on(dialect))
                    .bind(aggregate_type.to_owned())
                    .bind(first - 1)
                    .insert()
                    .await?;
                true
            }
            _ => false,
        };
        // Stash the ids only once they committed, so a rolled-back attempt leaves nothing
        // behind. Registered before the bus's delivery and the acknowledgement, which run
        // after it.
        let publication = Arc::clone(&self.publication);
        let aggregate_type = aggregate_type.to_owned();
        let inserted = inserted.to_vec();
        db::after_commit(move || async move {
            let mut state = lock(&publication);
            for (event_id, id) in inserted {
                state.stash.insert(event_id, (aggregate_type.clone(), id));
            }
            if seeds {
                state.seeded.insert(aggregate_type);
            }
            Ok(())
        })
        .await?;
        Ok(())
    }

    /// The types a flush of `only` (or of every type with unpersisted acknowledgements) covers.
    fn flush_types(&self, only: Option<&str>) -> BTreeSet<String> {
        let state = lock(&self.publication);
        match only {
            Some(aggregate_type) => BTreeSet::from([aggregate_type.to_owned()]),
            None => state
                .acked
                .iter()
                .filter(|(_, ids)| !ids.is_empty())
                .map(|(aggregate_type, _)| aggregate_type.clone())
                .collect(),
        }
    }

    /// Persist this process's pending acknowledgements of `types` to `event_publication_acks`,
    /// in one batched statement per type. With `advance` (SQLite, whose transaction holds the
    /// write lock, so no other connection can commit an event below the ids it reads), then
    /// move each cursor over the contiguous run of acknowledged events after it, whichever
    /// process acknowledged them, and delete the acknowledgements it passed. PostgreSQL moves
    /// cursors in a transaction of its own (see [`Self::advance_postgres`]).
    ///
    /// Cursors are seeded by the append transactions themselves (see
    /// [`queue_publication`](Self::queue_publication)); a type without one has nothing pending.
    ///
    /// In a root transaction the cursor it reads is committed, so acknowledgements (and stale
    /// stash entries) at or below it are pruned. The returned outcome is applied once the
    /// transaction commits.
    async fn flush_cursors(
        &self,
        tx: &mut Transaction<'_>,
        dialect: Dialect,
        types: &BTreeSet<String>,
        advance: bool,
    ) -> laravel::Result<FlushOutcome> {
        let committed = tx.level() == 1;
        let mut outcome = FlushOutcome {
            moved: advance,
            ..FlushOutcome::default()
        };
        for aggregate_type in types {
            // The append transaction of the type's first durable event seeded the cursor.
            let cursor = match read_cursor(tx, dialect, aggregate_type).await? {
                Some(cursor) => cursor,
                None => {
                    // The row is gone (a database reset under a running process): recreate
                    // it below this process's first undelivered event, and let the next
                    // durable append check it again.
                    let first = {
                        let mut state = lock(&self.publication);
                        state.seeded.remove(aggregate_type);
                        state
                            .stash
                            .values()
                            .filter(|(t, _)| t == aggregate_type)
                            .map(|(_, id)| *id)
                            .min()
                    };
                    let Some(first) = first else {
                        if committed {
                            // Nothing of the type is pending, so nothing to acknowledge.
                            lock(&self.publication).acked.remove(aggregate_type);
                        }
                        continue;
                    };
                    tx.query(sql::RECREATE_CURSOR.on(dialect))
                        .bind(aggregate_type.clone())
                        .bind(first - 1)
                        .insert()
                        .await?;
                    first - 1
                }
            };
            let acked: Vec<i64> = {
                let mut state = lock(&self.publication);
                if committed {
                    state
                        .stash
                        .retain(|_, (t, id)| t != aggregate_type || *id > cursor);
                    if let Some(ids) = state.acked.get_mut(aggregate_type) {
                        *ids = ids.split_off(&(cursor + 1));
                    }
                }
                state
                    .acked
                    .get(aggregate_type)
                    .map(|ids| ids.range(cursor + 1..).copied().collect())
                    .unwrap_or_default()
            };
            if !acked.is_empty() {
                tx.query(sql::INSERT_ACKS.on(dialect))
                    .bind_visible(serde_json::to_string(&acked)?)
                    .insert()
                    .await?;
                outcome
                    .persisted
                    .extend(acked.iter().map(|id| (aggregate_type.clone(), *id)));
            }
            if advance {
                advance_cursor(tx, dialect, aggregate_type, cursor).await?;
            }
        }
        Ok(outcome)
    }

    /// Persist this process's acknowledgements and advance every publication cursor (recreating
    /// a cursor row a database reset removed), in a short transaction (a savepoint inside an
    /// open one). Commands never write
    /// them: a background flush does within the
    /// [ack flush interval](Self::with_ack_flush_interval) of an acknowledgement. Call this
    /// before a process stops so nothing acknowledged is lost. Acknowledgements lost in a
    /// crash are only redelivered (at least once, never skipped).
    ///
    /// On PostgreSQL a cursor only moves when no append is in flight (see
    /// [`advance_postgres`](Self::advance_postgres)); acknowledgements are persisted either way,
    /// so delivered events are never pending again.
    ///
    /// # Errors
    ///
    /// Fails when the database can't be written.
    pub async fn flush_publication_cursor(&self) -> EventStoreResult<()> {
        self.flush_in_transaction(None).await.map(drop)
    }

    /// Flush `aggregate_type`'s cursor and return it, or `None` when nothing of that type was
    /// ever appended with publication.
    async fn flushed_cursor(&self, aggregate_type: &str) -> EventStoreResult<Option<i64>> {
        self.flush_in_transaction(Some(aggregate_type)).await
    }

    async fn flush_in_transaction(&self, only: Option<&str>) -> EventStoreResult<Option<i64>> {
        let (connection, dialect) = self.db_connection()?;
        let ambient = in_transaction() && !self.separate;
        if ambient && !connection.in_transaction() {
            return Err(other_connection());
        }
        // Root flushes of this process run one at a time, so none writes an acknowledgement
        // another is writing. A savepoint flush doesn't wait: the open transaction may hold
        // the write lock a root flush is waiting for.
        let _flushing = match ambient {
            true => None,
            false => Some(self.flushing.lock().await),
        };
        let types = self.flush_types(only);
        let types = &types;
        // SQLite moves cursors in the same transaction, under its write lock.
        let advance = dialect == Dialect::Sqlite;
        let outcome: Mutex<FlushOutcome> = Mutex::default();
        let outcome = &outcome;
        let cursor = connection
            .transaction_with_attempts(
                FLUSH_TRANSACTION_ATTEMPTS,
                async |tx| -> laravel::Result<EventStoreResult<Option<i64>>> {
                    // SQLite: under the write lock from the start (`BEGIN IMMEDIATE`).
                    read_committed_root(tx).await?;
                    *outcome.lock().unwrap_or_else(PoisonError::into_inner) =
                        self.flush_cursors(tx, dialect, types, advance).await?;
                    Ok(Ok(match only {
                        Some(aggregate_type) => read_cursor(tx, dialect, aggregate_type).await?,
                        None => None,
                    }))
                },
            )
            .await
            .map_err(database_error)??;
        let outcome = std::mem::take(&mut *outcome.lock().unwrap_or_else(PoisonError::into_inner));
        if ambient {
            // A savepoint: apply the outcome once the open transaction commits.
            let publication = Arc::clone(&self.publication);
            db::after_commit(move || async move {
                lock(&publication).flushed(&outcome);
                Ok(())
            })
            .await
            .map_err(database_error)?;
        } else {
            lock(&self.publication).flushed(&outcome);
        }
        // PostgreSQL moves cursors only in a root flush: inside the application's transaction
        // its table lock would hold every append until that transaction commits.
        if dialect == Dialect::Postgres && !ambient {
            // Also the types whose earlier moves were skipped or deferred.
            let mut types = types.clone();
            let unmoved = std::mem::take(&mut lock(&self.publication).unmoved);
            types.extend(unmoved.iter().cloned());
            let moved = self.advance_postgres(&connection, &types, only).await;
            if !matches!(moved, Ok(Some(_))) {
                lock(&self.publication).unmoved.extend(unmoved);
            }
            if let Some(moved) = moved? {
                return Ok(moved);
            }
        }
        Ok(cursor)
    }

    /// Background flush tasks started so far: at most one exists at a time, however many
    /// acknowledgements arrive while a flush is slow.
    #[doc(hidden)]
    pub fn publication_flush_tasks(&self) -> u32 {
        self.flush_tasks.load(Ordering::Relaxed)
    }

    /// PostgreSQL: cursor moves skipped in a row because appends held the lock (tests).
    #[doc(hidden)]
    pub fn publication_lock_misses(&self) -> u32 {
        self.lock_misses.load(Ordering::Relaxed)
    }

    /// PostgreSQL: move the cursors of `types` in a short transaction that holds
    /// `SHARE ROW EXCLUSIVE` on `events`, which waits for every in-flight append and keeps new
    /// ones out, so no event with a lower id (`BIGSERIAL` ids commit out of order) commits
    /// after the cursor passed it. Appends often sit in long application transactions, so the
    /// lock is tried with `NOWAIT`, after a `pg_locks` probe that skips the move without an
    /// ERROR when an append visibly holds `events`; after [`LOCK_ESCALATE_AFTER`] misses in a
    /// row it waits up
    /// to 50 ms (`lock_timeout`, local to the transaction), and appends queue behind it for
    /// that long at most. A miss skips the move: the acknowledgements are already persisted
    /// and `pending_publications` leaves acknowledged events out, so the cursor only compacts.
    /// Returns `only`'s cursor after the move, or `None` when the lock wasn't taken.
    async fn advance_postgres(
        &self,
        connection: &Connection,
        types: &BTreeSet<String>,
        only: Option<&str>,
    ) -> EventStoreResult<Option<Option<i64>>> {
        if types.is_empty() {
            return Ok(None);
        }
        let wait = self.lock_misses.load(Ordering::Relaxed) >= LOCK_ESCALATE_AFTER;
        let dialect = Dialect::Postgres;
        if !wait {
            // A probe that found `events` busy less than PROBE_REUSE ago still stands: a
            // relay polling `pending_publications` flushes far more often than appends end.
            let recent = self
                .probe_busy_at
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some_and(|at| at.elapsed() < PROBE_REUSE);
            let busy = recent || {
                let locked: Option<bool> = connection
                    .query(sql::PG_EVENTS_LOCKED)
                    .use_write_connection()
                    .scalar()
                    .await
                    .map_err(database_error)?;
                let busy = locked == Some(true);
                *self
                    .probe_busy_at
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = busy.then(Instant::now);
                busy
            };
            if busy {
                self.lock_missed();
                return Ok(None);
            }
        }
        let moved = connection
            .transaction(async |tx| -> laravel::Result<Option<i64>> {
                tx.query(sql::PG_READ_COMMITTED).statement().await?;
                if wait {
                    tx.query(sql::PG_FLUSH_LOCK_TIMEOUT).statement().await?;
                    tx.query(sql::PG_LOCK_EVENTS).statement().await?;
                } else {
                    tx.query(sql::PG_LOCK_EVENTS_NOWAIT).statement().await?;
                }
                for aggregate_type in types {
                    if let Some(cursor) = read_cursor(tx, dialect, aggregate_type).await? {
                        advance_cursor(tx, dialect, aggregate_type, cursor).await?;
                    }
                }
                match only {
                    Some(aggregate_type) => read_cursor(tx, dialect, aggregate_type).await,
                    None => Ok(None),
                }
            })
            .await;
        match moved {
            Ok(cursor) => {
                self.lock_misses.store(0, Ordering::Relaxed);
                Ok(Some(cursor))
            }
            Err(error) if is_lock_unavailable(&error) => {
                self.lock_missed();
                Ok(None)
            }
            Err(error) => Err(database_error(error)),
        }
    }

    /// Count a cursor move skipped because appends held `events`, warning every
    /// [`LOCK_MISS_WARNING`] in a row.
    fn lock_missed(&self) {
        let misses = self.lock_misses.fetch_add(1, Ordering::Relaxed) + 1;
        if misses.is_multiple_of(LOCK_MISS_WARNING) {
            tracing::warn!(
                misses,
                "the publication cursor could not take its lock on `events` for {misses} \
                 flushes in a row (appends always in flight); acknowledgements are \
                 persisted, but `event_publication_acks` grows until it can"
            );
        } else {
            tracing::debug!(misses, "publication cursor move skipped: appends in flight");
        }
    }

    /// After an acknowledgement: make sure a background flush persists it once the oldest
    /// unpersisted acknowledgement is [`ack_flush_interval`](Self::ack_flush_interval) old.
    async fn after_ack(&self) {
        let wait = {
            let mut state = lock(&self.publication);
            if !state.has_unpersisted() {
                return;
            }
            let oldest = *state.oldest_ack.get_or_insert_with(Instant::now);
            self.ack_flush.saturating_sub(oldest.elapsed())
        };
        self.schedule_flush(wait).await;
    }

    /// Run [`flush_publication_cursor`](Self::flush_publication_cursor) in a background task
    /// after `wait`, unless one already scheduled is due by then. Inline when no background
    /// task can start (the application is shutting down).
    async fn schedule_flush(&self, wait: Duration) {
        let due = Instant::now() + wait;
        {
            let mut state = lock(&self.publication);
            if state.flush_running {
                // One flush task at a time: a task per acknowledgement, all queued behind a
                // slow flush, would pile up. The task flushes once more when it ends.
                state.flush_again = true;
                return;
            }
            if state.flush_due.is_some_and(|scheduled| scheduled <= due) {
                return;
            }
            state.flush_due = Some(due);
            state.flush_running = true;
        }
        self.flush_tasks.fetch_add(1, Ordering::Relaxed);
        // Shares the Laravel context (the store resolves its connection through it), and
        // graceful shutdown waits for it.
        let store = self.clone();
        let started = laravel::task::background(async move {
            let mut guard = FlushGuard::new(store.publication.clone());
            let mut wait = wait;
            loop {
                if !wait.is_zero() {
                    laravel::task::sleep(wait).await;
                }
                let mut failures = 0;
                loop {
                    {
                        // From here on the next acknowledgement asks for a flush again.
                        let mut state = lock(&store.publication);
                        state.flush_due = None;
                        state.flush_again = false;
                    }
                    let Err(error) = store.flush_publication_cursor().await else {
                        break;
                    };
                    failures += 1;
                    if failures >= FLUSH_ATTEMPTS {
                        tracing::warn!(%error, attempts = failures, "background publication flush failed; retried with the next acknowledgement or relay pass");
                        break;
                    }
                    // Retry as Arc's core does, unless nothing is left to persist.
                    let retry = store.ack_flush.max(MIN_FLUSH_RETRY_WAIT);
                    if !lock(&store.publication).has_unpersisted() {
                        break;
                    }
                    tracing::debug!(%error, attempt = failures, "background publication flush failed; retrying");
                    laravel::task::sleep(retry).await;
                }
                // Acknowledgements that arrived during the flush: one more flush, after the
                // usual interval so they batch. Otherwise the task ends.
                let mut state = lock(&store.publication);
                if state.flush_again && state.has_unpersisted() {
                    state.flush_again = false;
                    wait = store.ack_flush;
                    continue;
                }
                state.flush_running = false;
                guard.disarm();
                break;
            }
            Ok(())
        });
        if let Err(error) = started {
            {
                let mut state = lock(&self.publication);
                state.flush_due = None;
                state.flush_running = false;
            }
            tracing::debug!(%error, "background publication flush not started; flushing inline");
            if let Err(error) = self.flush_publication_cursor().await {
                tracing::warn!(%error, "publication flush failed; acknowledgements may be redelivered");
            }
        }
    }

    async fn select_records(&self, query: Query<'static>) -> EventStoreResult<Vec<EventRecord>> {
        let rows = query.select().await.map_err(database_error)?;
        rows.iter().map(EventRecord::from_row).collect()
    }

    async fn previous_signature_for_aggregate(
        &self,
        connection: &Connection,
        dialect: Dialect,
        aggregate_type: Option<&str>,
        aggregate_id: &str,
        before_sequence: i64,
    ) -> EventStoreResult<EventSignature> {
        if before_sequence <= 1 {
            return Ok(EventSignature::genesis());
        }
        let query = match aggregate_type {
            Some(aggregate_type) => read(connection, sql::PREVIOUS_IN_STREAM, dialect)
                .bind(aggregate_id.to_owned())
                .bind(before_sequence)
                .bind(aggregate_type.to_owned()),
            None => read(connection, sql::PREVIOUS_IN_ANY, dialect)
                .bind(aggregate_id.to_owned())
                .bind(before_sequence),
        };
        let row = query.select_one().await.map_err(database_error)?;
        previous_from_row(row.as_ref(), aggregate_id)
    }

    async fn verify_records(
        &self,
        connection: &Connection,
        dialect: Dialect,
        aggregate_type: Option<&str>,
        aggregate_id: &str,
        from_sequence: i64,
        records: Vec<EventRecord>,
    ) -> EventStoreResult<Vec<Event>> {
        match self.integrity.as_deref() {
            Some(integrity) => {
                let previous = self
                    .previous_signature_for_aggregate(
                        connection,
                        dialect,
                        aggregate_type,
                        aggregate_id,
                        from_sequence,
                    )
                    .await?;
                verify_integrity_records(integrity, &records, previous)
            }
            None => records.iter().map(EventRecord::to_event).collect(),
        }
    }
}

impl LaravelEventStore {
    /// Hand each acknowledgement to its event's background delivery, or record it now.
    async fn acknowledge_now(&self, event_ids: Vec<Uuid>) -> laravel::Result<()> {
        let store = self;
        for event_id in event_ids {
            let deferred = store.clone();
            let ack: crate::delivery::Ack = Box::new(move || {
                Box::pin(async move {
                    deferred.mark_delivered(event_id).await?;
                    deferred.after_ack().await;
                    Ok(())
                })
            });
            // Background delivery still running: the acknowledgement waits for it.
            if crate::delivery::defer_ack(event_id, ack).is_some() {
                store.mark_delivered(event_id).await?;
            }
        }
        store.after_ack().await;
        Ok(())
    }

    /// Move a delivered event's id from the stash (or, for an event appended elsewhere, from
    /// the `events` table) into the in-memory acknowledgements. Writes nothing.
    async fn mark_delivered(&self, event_id: Uuid) -> laravel::Result<()> {
        let stashed = lock(&self.publication).stash.remove(&event_id);
        let (aggregate_type, id) = match stashed {
            Some(found) => found,
            None => {
                let connection = self.connection()?;
                let dialect = Dialect::of(connection.driver())?;
                let row = read(&connection, sql::EVENT_BY_ID, dialect)
                    .bind(event_id.to_string())
                    .select_one()
                    .await?;
                let Some(row) = row else {
                    return Ok(());
                };
                (row.try_get(0)?, row.try_get(1)?)
            }
        };
        let mut state = lock(&self.publication);
        state.acked.entry(aggregate_type).or_default().insert(id);
        state.oldest_ack.get_or_insert_with(Instant::now);
        Ok(())
    }

    /// The stored signature of the event at `sequence`, or `None` when the row or its
    /// signature is missing.
    async fn event_signature(
        &self,
        connection: &Connection,
        dialect: Dialect,
        aggregate_type: &str,
        aggregate_id: &str,
        sequence: i64,
    ) -> EventStoreResult<Option<EventSignature>> {
        let signature = read(connection, sql::SIGNATURE_AT, dialect)
            .bind(aggregate_type.to_owned())
            .bind(aggregate_id.to_owned())
            .bind(sequence)
            .scalar::<Option<String>>()
            .await
            .map_err(database_error)?
            .flatten();
        Ok(signature.map(EventSignature))
    }

    /// Decode a snapshot row. With an integrity key, a snapshot whose MAC is missing or
    /// doesn't match the signature of the event at its version is ignored (`None`), so the
    /// command bus replays the verified events instead.
    async fn verified_snapshot(
        &self,
        connection: &Connection,
        dialect: Dialect,
        row: Option<&Row>,
    ) -> EventStoreResult<Option<Snapshot>> {
        let Some(snapshot) = row.map(snapshot_from_row).transpose()? else {
            return Ok(None);
        };
        let Some(integrity) = self.integrity.as_deref() else {
            return Ok(Some(snapshot));
        };
        let signature = self
            .event_signature(
                connection,
                dialect,
                &snapshot.aggregate_type,
                &snapshot.aggregate_id,
                snapshot.version,
            )
            .await?;
        let verified = signature.and_then(|signature| {
            open_sealed_snapshot(integrity.chain.as_ref(), snapshot, &signature)
        });
        if verified.is_none() {
            tracing::warn!("ignoring a snapshot whose integrity MAC doesn't verify");
        }
        Ok(verified)
    }
}

/// PostgreSQL: cursor moves that missed the table lock in a row before the next one waits for it.
const LOCK_ESCALATE_AFTER: u32 = 3;

/// PostgreSQL: how long a `pg_locks` probe that found `events` busy is trusted, so flushes
/// in quick succession run it at most this often.
const PROBE_REUSE: Duration = Duration::from_millis(100);

/// PostgreSQL: log a warning every this many cursor moves in a row that missed the lock.
const LOCK_MISS_WARNING: u32 = 20;

/// A read on the writer (never a replica, which could serve a stale stream head).
fn read(connection: &Connection, sql: Sql, dialect: Dialect) -> Query<'static> {
    connection.query(sql.on(dialect)).use_write_connection()
}

async fn read_cursor(
    tx: &mut Transaction<'_>,
    dialect: Dialect,
    aggregate_type: &str,
) -> laravel::Result<Option<i64>> {
    tx.query(sql::READ_CURSOR.on(dialect))
        .bind(aggregate_type.to_owned())
        .scalar::<i64>()
        .await
}

/// Move `aggregate_type`'s cursor from `cursor` to the last event before the first one nobody
/// acknowledged, and delete the acknowledgements it passed. The caller makes sure no event
/// below the ids it reads can still commit (SQLite's write lock, PostgreSQL's table lock).
async fn advance_cursor(
    tx: &mut Transaction<'_>,
    dialect: Dialect,
    aggregate_type: &str,
    cursor: i64,
) -> laravel::Result<()> {
    let first_unacked: Option<i64> = tx
        .query(sql::FIRST_UNACKED.on(dialect))
        .bind(aggregate_type.to_owned())
        .bind(cursor)
        .scalar::<i64>()
        .await?;
    let advanced: Option<i64> = tx
        .query(sql::LAST_BEFORE.on(dialect))
        .bind(aggregate_type.to_owned())
        .bind(cursor)
        .bind(first_unacked.unwrap_or(i64::MAX))
        .scalar::<Option<i64>>()
        .await?
        .flatten();
    if let Some(advanced) = advanced {
        tx.query(sql::MOVE_CURSOR.on(dialect))
            .bind(advanced)
            .bind(aggregate_type.to_owned())
            .update()
            .await?;
        tx.query(sql::DELETE_PASSED_ACKS.on(dialect))
            .bind(aggregate_type.to_owned())
            .bind(cursor)
            .bind(advanced)
            .delete()
            .await?;
    }
    Ok(())
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_micros()).unwrap_or(i64::MAX)
        })
}

/// Why an append rolled back after it wrote rows.
#[derive(Debug)]
enum Rollback {
    /// An [`EventStoreError`], handed to the caller unchanged.
    Error(EventStoreError),
    /// Another writer appended at a version this append wrote: a concurrency conflict, whose
    /// current stream head is read once the rollback is done.
    Conflict { expected: i64 },
}

/// A [`Rollback`], returned as the transaction's error so the attempt rolls back.
#[derive(Debug)]
struct RolledBack(Mutex<Option<Rollback>>);

impl RolledBack {
    fn error(error: EventStoreError) -> laravel::Error {
        laravel::Error::from(Self(Mutex::new(Some(Rollback::Error(error)))))
    }

    fn conflict(expected: i64) -> laravel::Error {
        laravel::Error::from(Self(Mutex::new(Some(Rollback::Conflict { expected }))))
    }

    fn take(error: &laravel::Error) -> Option<Rollback> {
        error
            .downcast_ref::<Self>()?
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

impl std::fmt::Display for RolledBack {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &*self.0.lock().unwrap_or_else(PoisonError::into_inner) {
            Some(Rollback::Error(error)) => write!(f, "{error}"),
            Some(Rollback::Conflict { expected }) => {
                write!(
                    f,
                    "concurrency conflict: the stream moved past version {expected}"
                )
            }
            None => f.write_str("event store append rolled back"),
        }
    }
}

impl std::error::Error for RolledBack {}

fn conflict(aggregate_id: &str, expected: i64, actual: i64) -> EventStoreError {
    EventStoreError::ConcurrencyConflict {
        aggregate_id: aggregate_id.to_owned(),
        expected,
        actual,
    }
}

/// The first event whose sequence doesn't follow `expected`, as an `InvalidSequence` error.
fn sequence_error(aggregate_id: &str, expected: i64, events: &[Event]) -> Option<EventStoreError> {
    (expected + 1..)
        .zip(events)
        .find(|(sequence, event)| event.sequence != *sequence)
        .map(|(sequence, event)| EventStoreError::InvalidSequence {
            aggregate_id: aggregate_id.to_owned(),
            expected: sequence,
            actual: event.sequence,
        })
}

/// The default name PostgreSQL gives the UNIQUE (aggregate_type, aggregate_id, sequence)
/// constraint, as `arc_es_postgres` and this crate's migration create it.
const STREAM_SEQUENCE_KEY: &str = "events_aggregate_type_aggregate_id_sequence_key";

/// Whether an insert into `events` hit the UNIQUE (aggregate_type, aggregate_id, sequence)
/// index: another writer appended at that version first. Any other unique violation (a
/// [duplicate `event_id`](is_duplicate_event_id)) is not a conflict.
fn is_sequence_conflict(error: &laravel::Error, dialect: Dialect) -> bool {
    server_error_of(error).is_some_and(|error| {
        error.kind == ErrorKind::UniqueViolation
            && match dialect {
                Dialect::Sqlite => error.message.contains("events.sequence"),
                Dialect::Postgres => error.constraint.as_deref() == Some(STREAM_SEQUENCE_KEY),
            }
    })
}

/// The name PostgreSQL gives the `event_id` column's inline UNIQUE constraint.
const EVENT_ID_KEY: &str = "events_event_id_key";

/// Whether an insert into `events` hit the UNIQUE `event_id` column: the event is already
/// stored, in this stream or another.
fn is_duplicate_event_id(error: &laravel::Error, dialect: Dialect) -> bool {
    server_error_of(error).is_some_and(|error| {
        error.kind == ErrorKind::UniqueViolation
            && match dialect {
                Dialect::Sqlite => error.message.contains("events.event_id"),
                Dialect::Postgres => error.constraint.as_deref() == Some(EVENT_ID_KEY),
            }
    })
}

/// The ids of `events` that are stored. `query` runs [`sql::STORED_IDS`], in the append's
/// transaction or after it rolled back.
async fn stored_ids(query: Query<'_>, events: &[Event]) -> laravel::Result<Vec<String>> {
    let ids: Vec<Uuid> = events.iter().map(|event| event.event_id).collect();
    let rows = query
        .bind(serde_json::json!(ids).to_string())
        .select()
        .await?;
    rows.iter().map(|row| row.try_get("event_id")).collect()
}

/// [`EventStoreError::DuplicateEvent`] for the first of `events` whose id is in `stored`, else
/// `error`: a duplicate wins over a version conflict, because a client that resends a request
/// usually resends its old expected version too.
fn duplicate_or(stored: &[String], events: &[Event], error: EventStoreError) -> EventStoreError {
    events
        .iter()
        .map(|event| event.event_id)
        .find(|id| stored.contains(&id.to_string()))
        .map_or(error, |event_id| EventStoreError::DuplicateEvent {
            event_id,
        })
}

/// The database server's (or SQLite engine's) own error inside `error`, if it is one.
fn server_error_of(error: &laravel::Error) -> Option<&ServerError> {
    error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
}

/// PostgreSQL's `lock_not_available` (55P03): `NOWAIT` or `lock_timeout` gave up on a lock.
fn is_lock_unavailable(error: &laravel::Error) -> bool {
    server_error_of(error).is_some_and(|error| error.code.as_deref() == Some("55P03"))
}

async fn stream_version(
    tx: &mut Transaction<'_>,
    dialect: Dialect,
    aggregate_type: &str,
    aggregate_id: &str,
) -> laravel::Result<i64> {
    Ok(tx
        .query(sql::STREAM_VERSION.on(dialect))
        .bind(aggregate_type.to_owned())
        .bind(aggregate_id.to_owned())
        .scalar::<Option<i64>>()
        .await?
        .flatten()
        .unwrap_or(0))
}

/// The stored signature of the event at `sequence`, or `None` when the row or its signature
/// is missing.
async fn event_signature_at(
    tx: &mut Transaction<'_>,
    dialect: Dialect,
    aggregate_type: &str,
    aggregate_id: &str,
    sequence: i64,
) -> laravel::Result<Option<EventSignature>> {
    let signature = tx
        .query(sql::SIGNATURE_AT.on(dialect))
        .bind(aggregate_type.to_owned())
        .bind(aggregate_id.to_owned())
        .bind(sequence)
        .scalar::<Option<String>>()
        .await?
        .flatten();
    Ok(signature.map(EventSignature))
}

/// Replace the stream's stored snapshot (one per stream), unless the stored one is newer.
async fn upsert_snapshot(
    tx: &mut Transaction<'_>,
    dialect: Dialect,
    snapshot: &Snapshot,
) -> laravel::Result<()> {
    let state = serde_json::to_string(&snapshot.state)?;
    tx.query(sql::UPSERT_SNAPSHOT.on(dialect))
        .bind(snapshot.aggregate_id.clone())
        .bind(snapshot.aggregate_type.clone())
        .bind(snapshot.version)
        .bind(state)
        .bind(snapshot.created_at as i64)
        .insert()
        .await?;
    Ok(())
}

/// Whether the current task runs inside a Laravel transaction, on any connection.
pub(crate) fn in_transaction() -> bool {
    laravel_core::db::callbacks::current().is_some()
}

/// Whether the current task's open transaction is on another connection than `connection`:
/// a transaction `connection` began would be a root transaction of its own, committing apart
/// from the open one (and, on SQLite, waiting at `BEGIN IMMEDIATE` for the open one's lock on
/// the same file). Checked before anything begins.
pub(crate) fn on_other_connection(connection: &Connection) -> bool {
    in_transaction() && !connection.in_transaction()
}

/// The message prefix of an [`EventStoreError::Transient`] for SQLite's `BUSY` or `LOCKED`
/// (codes 5 and 6): the database was locked by another connection. The operation can be
/// retried; see [`is_busy`](crate::is_busy).
pub const BUSY_PREFIX: &str = "database busy (SQLITE_BUSY/SQLITE_LOCKED, retryable): ";

/// The message of the error an append returns when the caller's transaction is open on another
/// connection than the store's.
pub const OTHER_CONNECTION: &str = "the event store's connection is not the one holding the \
     open transaction: its writes would commit on their own; use the same connection for the \
     store (ARC_DB_CONNECTION) and db::transaction";

/// The message prefix of an [`EventStoreError::Transient`] for PostgreSQL's
/// `serialization_failure` (40001), `deadlock_detected` (40P01) and `lock_not_available`
/// (55P03): the transaction lost a race with another one and wrote nothing. The operation can
/// be retried; see [`is_busy`](crate::is_busy).
pub const RETRYABLE_PREFIX: &str = "database conflict (PostgreSQL 40001/40P01/55P03, retryable): ";

/// SQLite's `BUSY` or `LOCKED`, any extended code: Laravel classifies the engine's extended
/// code (`code & 0xff` of 5 or 6) as [`ErrorKind::Busy`] or [`ErrorKind::Locked`], kinds only
/// the SQLite driver reports.
fn is_sqlite_busy(error: &laravel::Error) -> bool {
    server_error_of(error)
        .is_some_and(|error| matches!(error.kind, ErrorKind::Busy | ErrorKind::Locked))
}

/// PostgreSQL's `serialization_failure`, `deadlock_detected` or `lock_not_available`, by
/// SQLSTATE. SQLite reports numeric codes, which never match.
fn is_postgres_retryable(error: &laravel::Error) -> bool {
    server_error_of(error)
        .is_some_and(|error| matches!(error.code.as_deref(), Some("40001" | "40P01" | "55P03")))
}

/// Whether `error` is the database's own lost race, raw as the driver raised it: SQLite
/// `BUSY`/`LOCKED` (any extended code, `SQLITE_BUSY_SNAPSHOT` included) or PostgreSQL 40001,
/// 40P01 or 55P03. Nothing the failed statement or transaction did persisted.
pub(crate) fn is_database_transient(error: &laravel::Error) -> bool {
    is_sqlite_busy(error) || is_postgres_retryable(error)
}

/// PostgreSQL: make a transaction this crate opened (level 1) READ COMMITTED, whatever
/// `default_transaction_isolation` says; its first statement. Under REPEATABLE READ or
/// SERIALIZABLE, an insert whose `ON CONFLICT` finds a row committed after the transaction's
/// snapshot fails with `40001` (and logs an ERROR) instead of reporting the lost race, and an
/// acknowledgement or cursor upsert can fail the same way. Inside a caller's transaction (a
/// savepoint) the caller's isolation applies and nothing is changed.
pub(crate) async fn read_committed_root(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    if tx.level() == 1 && tx.driver() == laravel::db::Driver::Postgres {
        tx.query(sql::PG_READ_COMMITTED).statement().await?;
    }
    Ok(())
}

pub(crate) fn database_error(error: laravel::Error) -> EventStoreError {
    if is_sqlite_busy(&error) {
        EventStoreError::transient(format!("{BUSY_PREFIX}{error}"))
    } else if is_postgres_retryable(&error) {
        EventStoreError::transient(format!("{RETRYABLE_PREFIX}{error}"))
    } else {
        EventStoreError::database(error.to_string())
    }
}

/// SQLite's `SQLITE_IOERR` primary code: an I/O error, which it can report after the commit took
/// effect.
const SQLITE_IOERR: i32 = 10;

/// The store error for an append whose `COMMIT` (or the work after it) failed, as
/// `arc-es-postgres` maps it. An error answer of the database that ends the transaction means that
/// nothing was stored: [`database_error`]. Without an answer, or with one about the connection
/// (PostgreSQL class 08, 57P01 to 57P05, or another lost connection), 40003 ("completion unknown"),
/// or SQLite's I/O error, the database may have committed: [`EventStoreError::CommitUnknown`].
/// Laravel for Rust decides the same way whether a failed `COMMIT` rolled back.
pub(crate) fn commit_error(error: laravel::Error, dialect: Dialect) -> EventStoreError {
    let rolled_back = server_error_of(&error).is_some_and(|server| {
        let io_error = dialect == Dialect::Sqlite
            && server
                .code
                .as_deref()
                .and_then(|code| code.parse::<i32>().ok())
                .is_some_and(|code| code & 0xff == SQLITE_IOERR);
        !server.is_lost_connection() && server.code.as_deref() != Some("40003") && !io_error
    });
    if rolled_back {
        database_error(error)
    } else {
        EventStoreError::commit_unknown(error.to_string())
    }
}

fn other_connection() -> EventStoreError {
    EventStoreError::other(OTHER_CONNECTION)
}

/// A column that couldn't be read or decoded.
fn column_error(error: laravel::Error) -> EventStoreError {
    EventStoreError::database(error.to_string())
}

fn broken(aggregate_id: &str, sequence: i64) -> EventStoreError {
    EventStoreError::from(IntegrityError::BrokenAt {
        aggregate_id: aggregate_id.to_owned(),
        sequence,
    })
}

/// The signature of the row a previous-signature query returned, or genesis when there is
/// none. A row without a signature or key id breaks the chain, as in `SqliteEventStore`.
fn previous_from_row(row: Option<&Row>, aggregate_id: &str) -> EventStoreResult<EventSignature> {
    let Some(row) = row else {
        return Ok(EventSignature::genesis());
    };
    let sequence: i64 = row.try_get("sequence").map_err(column_error)?;
    let signature: Option<String> = row.try_get("integrity_signature").map_err(column_error)?;
    let key_id: Option<String> = row.try_get("integrity_key_id").map_err(column_error)?;
    required_signature(signature, key_id, aggregate_id, sequence)
}

fn required_signature(
    signature: Option<String>,
    key_id: Option<String>,
    aggregate_id: &str,
    sequence: i64,
) -> EventStoreResult<EventSignature> {
    if key_id.is_none() {
        return Err(broken(aggregate_id, sequence));
    }
    signature
        .map(EventSignature)
        .ok_or_else(|| broken(aggregate_id, sequence))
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
        let claimed = record.claimed_signature(&event)?;
        integrity.verify(&previous, &event, &claimed)?;
        previous = claimed;
        events.push(event);
    }
    Ok(events)
}

/// A row about to be inserted into `events`, encoded exactly as `SqliteEventStore` does.
struct NewEventRecord {
    event_id: String,
    aggregate_type: String,
    aggregate_id: String,
    sequence: i64,
    event_type: String,
    payload: String,
    timestamp: i64,
    actor_id: String,
    actor_session_id: Option<String>,
    source_ip: Option<String>,
    user_agent: Option<String>,
    timestamp_utc_us: i64,
    causation_id: Option<String>,
    correlation_id: String,
    integrity_signature: Option<String>,
    integrity_key_id: Option<String>,
}

impl NewEventRecord {
    fn from_event(event: &Event) -> EventStoreResult<Self> {
        Ok(Self {
            event_id: event.event_id.to_string(),
            aggregate_type: event.aggregate_type.clone(),
            aggregate_id: event.aggregate_id.clone(),
            sequence: event.sequence,
            event_type: event.event_type.clone(),
            payload: serde_json::to_string(&event.payload)
                .map_err(|e| EventStoreError::serialization(e.to_string()))?,
            // Whole seconds, like the Diesel store.
            timestamp: (event.timestamp / 1000) as i64,
            actor_id: event.audit.actor_id.clone(),
            actor_session_id: event.audit.actor_session_id.clone(),
            source_ip: event.audit.source_ip.clone(),
            user_agent: event.audit.user_agent.clone(),
            timestamp_utc_us: event.audit.timestamp_utc_us,
            causation_id: event.audit.causation_id.map(|u| u.to_string()),
            correlation_id: event.audit.correlation_id.to_string(),
            integrity_signature: None,
            integrity_key_id: None,
        })
    }

    /// Insert the row and return its `events.id`, or `None` when its stream already has its
    /// sequence (PostgreSQL's `ON CONFLICT DO NOTHING`).
    async fn insert(
        self,
        tx: &mut Transaction<'_>,
        dialect: Dialect,
    ) -> laravel::Result<Option<i64>> {
        let id = tx
            .query(sql::INSERT_EVENT.on(dialect))
            .bind(self.event_id)
            .bind(self.aggregate_type)
            .bind(self.aggregate_id)
            .bind(self.sequence)
            .bind(self.event_type)
            .bind(self.payload)
            .bind(self.timestamp)
            .bind(self.actor_id)
            .bind(self.actor_session_id)
            .bind(self.source_ip)
            .bind(self.user_agent)
            .bind(self.timestamp_utc_us)
            .bind(self.causation_id)
            .bind(self.correlation_id)
            .bind(self.integrity_signature)
            .bind(self.integrity_key_id)
            .insert_returning_id()
            .await?;
        match (id, dialect) {
            (None, Dialect::Sqlite) => Err(laravel::Error::msg("the events insert returned no id")),
            (id, _) => Ok(id),
        }
    }
}

/// A row read from `events`.
struct EventRecord {
    event_id: String,
    aggregate_type: String,
    aggregate_id: String,
    sequence: i64,
    event_type: String,
    payload: String,
    timestamp: i64,
    actor_id: String,
    actor_session_id: Option<String>,
    source_ip: Option<String>,
    user_agent: Option<String>,
    timestamp_utc_us: i64,
    causation_id: Option<String>,
    correlation_id: String,
    integrity_signature: Option<String>,
    integrity_key_id: Option<String>,
}

impl EventRecord {
    fn from_row(row: &Row) -> EventStoreResult<Self> {
        Ok(Self {
            event_id: row.try_get("event_id").map_err(column_error)?,
            aggregate_type: row.try_get("aggregate_type").map_err(column_error)?,
            aggregate_id: row.try_get("aggregate_id").map_err(column_error)?,
            sequence: row.try_get("sequence").map_err(column_error)?,
            event_type: row.try_get("event_type").map_err(column_error)?,
            payload: row.try_get("payload").map_err(column_error)?,
            timestamp: row.try_get("timestamp").map_err(column_error)?,
            actor_id: row.try_get("actor_id").map_err(column_error)?,
            actor_session_id: row.try_get("actor_session_id").map_err(column_error)?,
            source_ip: row.try_get("source_ip").map_err(column_error)?,
            user_agent: row.try_get("user_agent").map_err(column_error)?,
            timestamp_utc_us: row.try_get("timestamp_utc_us").map_err(column_error)?,
            causation_id: row.try_get("causation_id").map_err(column_error)?,
            correlation_id: row.try_get("correlation_id").map_err(column_error)?,
            integrity_signature: row.try_get("integrity_signature").map_err(column_error)?,
            integrity_key_id: row.try_get("integrity_key_id").map_err(column_error)?,
        })
    }

    fn claimed_signature(&self, event: &Event) -> EventStoreResult<EventSignature> {
        required_signature(
            self.integrity_signature.clone(),
            self.integrity_key_id.clone(),
            &event.aggregate_id,
            event.sequence,
        )
    }

    fn to_event(&self) -> EventStoreResult<Event> {
        let event_id = Uuid::parse_str(&self.event_id)
            .map_err(|e| EventStoreError::serialization(format!("Invalid UUID: {e}")))?;
        let payload: serde_json::Value = serde_json::from_str(&self.payload)
            .map_err(|e| EventStoreError::serialization(e.to_string()))?;
        let causation_id = match self.causation_id.as_deref() {
            Some(s) => Some(Uuid::parse_str(s).map_err(|e| {
                EventStoreError::serialization(format!("Invalid causation UUID: {e}"))
            })?),
            None => None,
        };
        let correlation_id = Uuid::parse_str(&self.correlation_id).map_err(|e| {
            EventStoreError::serialization(format!("Invalid correlation UUID: {e}"))
        })?;
        Ok(Event {
            event_id,
            aggregate_type: self.aggregate_type.clone(),
            aggregate_id: self.aggregate_id.clone(),
            sequence: self.sequence,
            event_type: self.event_type.clone(),
            payload,
            audit: AuditMetadata {
                actor_id: self.actor_id.clone(),
                actor_session_id: self.actor_session_id.clone(),
                source_ip: self.source_ip.clone(),
                user_agent: self.user_agent.clone(),
                timestamp_utc_us: self.timestamp_utc_us,
                causation_id,
                correlation_id,
            },
            timestamp: (self.timestamp as u64) * 1000,
        })
    }
}

fn snapshot_from_row(row: &Row) -> EventStoreResult<Snapshot> {
    let state: String = row.try_get("state").map_err(column_error)?;
    let created_at: i64 = row.try_get("created_at").map_err(column_error)?;
    Ok(Snapshot {
        aggregate_id: row.try_get("aggregate_id").map_err(column_error)?,
        aggregate_type: row.try_get("aggregate_type").map_err(column_error)?,
        version: row.try_get("version").map_err(column_error)?,
        state: serde_json::from_str(&state)
            .map_err(|e| EventStoreError::serialization(e.to_string()))?,
        created_at: created_at as u64,
    })
}

#[async_trait]
impl EventStore for LaravelEventStore {
    fn supports_durable_publication(&self) -> bool {
        true
    }

    /// No retry inside an open Laravel transaction (any connection, separate stores included):
    /// a plain `CommandBus` on this store then behaves like
    /// [`LaravelCommandBus`](crate::LaravelCommandBus) and leaves the retry to the caller
    /// ([`crate::is_retryable`]).
    fn retry_allowed(&self) -> bool {
        !in_transaction()
    }

    async fn append_to_with_publication(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.append_internal(
            AppendRequest::new(aggregate_type, aggregate_id, version_check, events)
                .with_queue_publication(true),
        )
        .await
    }

    /// The events of `aggregate_type` after its publication cursor, in append order, up to
    /// the first one younger than the [publication grace](Self::with_publication_grace).
    ///
    /// Once a type has a cursor (its first append with publication in a process seeds it, in
    /// the append's own transaction), every later event of that type is pending until acknowledged, including events written by
    /// `append_to` or by `arc_es_sqlite` on the same file. Acknowledgements persisted by any
    /// process (see [`flush_publication_cursor`](Self::flush_publication_cursor)) count;
    /// ones lost before they were persisted are delivered again: at least once, never skipped.
    /// An event stamped in the future (clock skew) is not held back by the window.
    async fn pending_publications(
        &self,
        aggregate_type: &str,
        limit: usize,
    ) -> EventStoreResult<Vec<Event>> {
        let Some(cursor) = self.flushed_cursor(aggregate_type).await? else {
            return Ok(Vec::new());
        };
        let (connection, dialect) = self.read_connection().await?;
        let rows = read(&connection, sql::PENDING, dialect)
            .bind(aggregate_type.to_owned())
            .bind(cursor)
            .bind(limit.min(1000) as i64)
            .select()
            .await
            .map_err(database_error)?;
        let grace = i64::try_from(self.grace.as_micros()).unwrap_or(i64::MAX);
        let now = now_us();
        let newest = now.saturating_sub(grace);
        let mut pending = Vec::with_capacity(rows.len());
        for row in rows {
            let aggregate_id: String = row.try_get("aggregate_id").map_err(column_error)?;
            let sequence: i64 = row.try_get("sequence").map_err(column_error)?;
            let stamped: i64 = row.try_get("timestamp_utc_us").map_err(column_error)?;
            // Only a stamp between the window's start and now is in flight; a future stamp
            // can't be, and must not hold back the events after it.
            if stamped > newest && stamped <= now {
                break;
            }
            let event = self
                .load_event(aggregate_type, &aggregate_id, sequence)
                .await?
                .ok_or_else(|| {
                    EventStoreError::other("queued event is missing from authoritative store")
                })?;
            pending.push(event);
        }
        Ok(pending)
    }

    /// Records the delivery once the current transaction commits (right away when none is
    /// open), through `db::after_commit`. The id joins the in-memory acknowledgements, which a
    /// background flush persists, batched, in a short transaction of its own within the
    /// [ack flush interval](Self::with_ack_flush_interval). `CommandBus` acknowledges after
    /// `publish`, so with [`ArcLaravelEventBus`](crate::ArcLaravelEventBus) the acknowledgement
    /// is queued behind the delivery: if the before-response part fails, it doesn't run, and
    /// while the after-response part is queued or running in this process it waits for it,
    /// and is dropped if it fails. Either way the event stays pending for
    /// `relay_pending_publications`. A rollback discards both.
    async fn acknowledge_publication(&self, event_id: Uuid) -> EventStoreResult<()> {
        self.acknowledge_publications(&[event_id]).await
    }

    /// [`flush_publication_cursor`](LaravelEventStore::flush_publication_cursor), for
    /// `CommandBus::flush_publications`.
    async fn flush_publications(&self) -> EventStoreResult<()> {
        self.flush_publication_cursor().await
    }

    /// Like [`acknowledge_publication`](Self::acknowledge_publication), for a batch, in one
    /// after-commit callback.
    async fn acknowledge_publications(&self, event_ids: &[Uuid]) -> EventStoreResult<()> {
        if event_ids.is_empty() {
            return Ok(());
        }
        let store = self.clone();
        let event_ids = event_ids.to_vec();
        let grouped = crate::group::in_group();
        db::after_commit(move || async move {
            let result = store.acknowledge_now(event_ids).await;
            match result {
                // A grouped command's failure mustn't stop the batch's other after-commit work.
                Err(error) if grouped => {
                    tracing::warn!(%error, "acknowledgement failed; the events stay pending");
                    Ok(())
                }
                result => result,
            }
        })
        .await
        .map_err(database_error)
    }
    async fn append(
        &self,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        let aggregate_type = events
            .first()
            .map(|event| event.aggregate_type.clone())
            .unwrap_or_default();
        self.append_to(&aggregate_type, aggregate_id, version_check, events)
            .await
    }

    async fn append_to(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.append_internal(AppendRequest::new(
            aggregate_type,
            aggregate_id,
            version_check,
            events,
        ))
        .await
    }

    /// Appends the events and upserts the snapshot in one transaction (a savepoint inside the
    /// caller's), so a snapshot never exists without its events and a failed snapshot write
    /// fails the append. With an integrity key the snapshot is sealed with a MAC over the
    /// signature of the event at its version; loads ignore snapshots that don't verify.
    async fn append_request(&self, request: AppendRequest<'_>) -> EventStoreResult<()> {
        self.append_internal(request).await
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
        let (connection, dialect) = self.read_connection().await?;
        let row = read(&connection, sql::EVENT_AT, dialect)
            .bind(aggregate_type.to_owned())
            .bind(aggregate_id.to_owned())
            .bind(sequence)
            .select_one()
            .await
            .map_err(database_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let record = EventRecord::from_row(&row)?;
        let mut events = self
            .verify_records(
                &connection,
                dialect,
                Some(aggregate_type),
                aggregate_id,
                sequence,
                vec![record],
            )
            .await?;
        Ok(events.pop())
    }

    async fn load_from(
        &self,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> EventStoreResult<Vec<Event>> {
        let (connection, dialect) = self.read_connection().await?;
        let records = self
            .select_records(
                read(&connection, sql::EVENTS_FROM, dialect)
                    .bind(aggregate_id.to_owned())
                    .bind(from_sequence),
            )
            .await?;
        self.verify_records(
            &connection,
            dialect,
            None,
            aggregate_id,
            from_sequence,
            records,
        )
        .await
    }

    async fn load_stream_from(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> EventStoreResult<Vec<Event>> {
        let (connection, dialect) = self.read_connection().await?;
        let records = self
            .select_records(
                read(&connection, sql::STREAM_FROM, dialect)
                    .bind(aggregate_type.to_owned())
                    .bind(aggregate_id.to_owned())
                    .bind(from_sequence),
            )
            .await?;
        self.verify_records(
            &connection,
            dialect,
            Some(aggregate_type),
            aggregate_id,
            from_sequence,
            records,
        )
        .await
    }

    async fn stream_all(&self, from_position: i64) -> EventStoreResult<Vec<Event>> {
        let (connection, dialect) = self.read_connection().await?;
        let records = self
            .select_records(read(&connection, sql::ALL_FROM, dialect).bind(from_position))
            .await?;
        let Some(integrity) = self.integrity.as_deref() else {
            return records.iter().map(EventRecord::to_event).collect();
        };

        let mut previous_by_stream: HashMap<(String, String), EventSignature> = HashMap::new();
        let mut events = Vec::with_capacity(records.len());
        for record in &records {
            let event = record.to_event()?;
            let stream = (event.aggregate_type.clone(), event.aggregate_id.clone());
            let previous = match previous_by_stream.get(&stream) {
                Some(signature) => signature.clone(),
                None => {
                    self.previous_signature_for_aggregate(
                        &connection,
                        dialect,
                        Some(&event.aggregate_type),
                        &event.aggregate_id,
                        event.sequence,
                    )
                    .await?
                }
            };
            let claimed = record.claimed_signature(&event)?;
            integrity.verify(&previous, &event, &claimed)?;
            previous_by_stream.insert(stream, claimed);
            events.push(event);
        }
        Ok(events)
    }

    async fn get_version(&self, aggregate_id: &str) -> EventStoreResult<i64> {
        let (connection, dialect) = self.read_connection().await?;
        let version = read(&connection, sql::VERSION, dialect)
            .bind(aggregate_id.to_owned())
            .scalar::<Option<i64>>()
            .await
            .map_err(database_error)?;
        Ok(version.flatten().unwrap_or(0))
    }

    async fn get_stream_version(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<i64> {
        let (connection, dialect) = self.read_connection().await?;
        let version = read(&connection, sql::STREAM_VERSION, dialect)
            .bind(aggregate_type.to_owned())
            .bind(aggregate_id.to_owned())
            .scalar::<Option<i64>>()
            .await
            .map_err(database_error)?;
        Ok(version.flatten().unwrap_or(0))
    }

    /// Upserts the stream's snapshot. With an integrity key it is sealed with a MAC over the
    /// stored signature of the event at `snapshot.version`, which must exist.
    async fn save_snapshot(&self, snapshot: &Snapshot) -> EventStoreResult<()> {
        let (connection, dialect) = self.db_connection()?;
        let snapshot = match self.integrity.as_deref() {
            Some(integrity) => {
                let signature = self
                    .event_signature(
                        &connection,
                        dialect,
                        &snapshot.aggregate_type,
                        &snapshot.aggregate_id,
                        snapshot.version,
                    )
                    .await?
                    .ok_or_else(|| broken(&snapshot.aggregate_id, snapshot.version))?;
                seal_snapshot(
                    integrity.chain.as_ref(),
                    &integrity.key_id,
                    snapshot,
                    &signature,
                )?
            }
            None => snapshot.clone(),
        };
        let state = serde_json::to_string(&snapshot.state)
            .map_err(|e| EventStoreError::serialization(e.to_string()))?;
        connection
            .query(sql::UPSERT_SNAPSHOT.on(dialect))
            .bind(snapshot.aggregate_id.clone())
            .bind(snapshot.aggregate_type.clone())
            .bind(snapshot.version)
            .bind(state)
            .bind(snapshot.created_at as i64)
            .insert()
            .await
            .map_err(database_error)?;
        Ok(())
    }

    async fn load_snapshot(&self, aggregate_id: &str) -> EventStoreResult<Option<Snapshot>> {
        let (connection, dialect) = self.read_connection().await?;
        let row = read(&connection, sql::SNAPSHOT_OF, dialect)
            .bind(aggregate_id.to_owned())
            .select_one()
            .await
            .map_err(database_error)?;
        self.verified_snapshot(&connection, dialect, row.as_ref())
            .await
    }

    async fn load_snapshot_for(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<Option<Snapshot>> {
        let (connection, dialect) = self.read_connection().await?;
        let row = read(&connection, sql::SNAPSHOT_FOR, dialect)
            .bind(aggregate_type.to_owned())
            .bind(aggregate_id.to_owned())
            .select_one()
            .await
            .map_err(database_error)?;
        self.verified_snapshot(&connection, dialect, row.as_ref())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn running() -> SharedPublication {
        let shared = SharedPublication::default();
        {
            let mut state = lock(&shared);
            state.flush_running = true;
            state.flush_again = true;
            state.flush_due = Some(Instant::now());
        }
        shared
    }

    #[test]
    fn a_flush_task_that_ends_abnormally_lets_the_next_acknowledgement_start_another() {
        let shared = running();
        drop(FlushGuard::new(shared.clone()));
        let state = lock(&shared);
        assert!(!state.flush_running && !state.flush_again && state.flush_due.is_none());
    }

    #[test]
    fn a_flush_task_that_ended_normally_leaves_a_newer_tasks_flags_alone() {
        let shared = running();
        let mut guard = FlushGuard::new(shared.clone());
        guard.disarm();
        drop(guard);
        assert!(lock(&shared).flush_running);
    }
}
