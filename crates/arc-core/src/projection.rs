//! # Projection Module
//!
//! Three-trait architecture for building read models from event streams:
//!
//! - **[`Projector`]** — stateless event handler (the "machine"). Contains the pure
//!   logic for transforming events into read model writes.
//! - **[`Projection`]** — composed read model unit (the "output"). Ties a projector
//!   to its storage backend.
//! - **[`ReadModelStore`]** — persistence
//!   layer for projections. Backend-agnostic storage (defined in `read_model_store` module).
//!
//! ## Design Principles
//!
//! - **Separation of concerns**: Handler logic (projector) is separate from storage
//!   (read model store) and orchestration (projection engine)
//! - **Stateless projectors**: Projectors take `&self`, not `&mut self`. All mutable
//!   state lives in the `ReadModelStore` via interior mutability.
//! - **Rebuildable**: Projections can be rebuilt from scratch by replaying events
//! - **Idempotent**: Handling the same event multiple times should be safe
//! - **Composable**: One projector per read model concern; swap backends freely
//!
//! ## Example
//!
//! ```rust,ignore
//! use arc_core::projection::{Projector, Projection, ProjectionUnit, ProjectionEngine};
//! use arc_core::read_model_store::{ReadModelStore, InMemoryReadModelStore};
//! use arc_core::event::Event;
//! use std::sync::Arc;
//!
//! struct UserListProjector;
//!
//! #[async_trait]
//! impl Projector for UserListProjector {
//!     fn name(&self) -> &str { "UserList" }
//!
//!     fn handles(&self) -> Vec<String> {
//!         vec!["UserCreated".to_string(), "ProfileUpdated".to_string()]
//!     }
//!
//!     async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
//!         match event.event_type.as_str() {
//!             "UserCreated" => {
//!                 store.upsert(Upsert::new("users_view", &event.aggregate_id, event.payload.clone())).await
//!                     .map_err(|e| ProjectionError::handle_failed("UserList", &event.event_type, &event.event_id.to_string(), e.to_string()))?;
//!             }
//!             _ => {}
//!         }
//!         Ok(())
//!     }
//! }
//!
//! // Compose: projector + store = projection
//! let store = Arc::new(InMemoryReadModelStore::new());
//! let projection = ProjectionUnit::new(Box::new(UserListProjector), store, "users_view");
//!
//! // Register with engine
//! let mut engine = ProjectionEngine::new(event_store);
//! engine.register(Box::new(projection));
//! engine.process(&event).await?;
//! ```

use crate::event::Event;
#[cfg(test)]
use crate::event::NewEvent;
use crate::event_bus::EventHandler;
use crate::event_store::{EventStore, ProjectionRead};
use crate::personal::{self, Filled, FilledStore};
use crate::read_model_store::{
    Checkpoint, CheckpointKey, CheckpointWrite, ProjectionCheckpoints, ProjectionReset,
    ReadModelStore, ReadModelTransaction, ResetCondition,
};
use async_trait::async_trait;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use thiserror::Error;

/// Attempts at one checkpointed commit before a conflict is reported.
const CHECKPOINT_ATTEMPTS: usize = 3;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors that can occur during projection operations.
#[derive(Debug, Error)]
pub enum ProjectionError {
    /// Error handling an event
    #[error(
        "Projection '{name}' failed to handle event {event_type} (event_id: {event_id}): {message}"
    )]
    HandleFailed {
        name: String,
        event_type: String,
        event_id: String,
        message: String,
    },

    /// Error clearing projection state
    #[error("Projection '{name}' failed to clear: {message}")]
    ClearFailed { name: String, message: String },

    /// Error rebuilding projection
    #[error("Projection '{name}' failed to rebuild: {message}")]
    RebuildFailed { name: String, message: String },

    /// Event store error during rebuild
    #[error("Failed to load events for rebuild: {0}")]
    EventStoreError(String),

    /// Read model store error
    #[error("Read model store error in projection '{name}': {message}")]
    ReadModelError { name: String, message: String },

    /// A checkpoint was written by a newer projector version than this one.
    /// Nothing was written; an up-to-date instance must take the event.
    #[error(
        "Projection '{name}' has checkpoints at version {stored}, newer than its projector version {current}"
    )]
    VersionAhead {
        name: String,
        stored: i64,
        current: i64,
    },

    /// [`Projector::init`] (or [`Projection::init`]) failed. The engine
    /// tries it again on the projection's next call.
    #[error("Projection '{name}' failed to initialize: {message}")]
    InitFailed { name: String, message: String },

    /// Other errors
    #[error("Projection error: {message}")]
    Other { message: String },
}

impl ProjectionError {
    /// Create a handle failed error.
    pub fn handle_failed(
        name: impl Into<String>,
        event_type: impl Into<String>,
        event_id: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        ProjectionError::HandleFailed {
            name: name.into(),
            event_type: event_type.into(),
            event_id: event_id.into(),
            message: message.into(),
        }
    }

    /// Create a clear failed error.
    pub fn clear_failed(name: impl Into<String>, message: impl Into<String>) -> Self {
        ProjectionError::ClearFailed {
            name: name.into(),
            message: message.into(),
        }
    }

    /// Create a rebuild failed error.
    pub fn rebuild_failed(name: impl Into<String>, message: impl Into<String>) -> Self {
        ProjectionError::RebuildFailed {
            name: name.into(),
            message: message.into(),
        }
    }

    /// Create a read model error.
    pub fn read_model_error(name: impl Into<String>, message: impl Into<String>) -> Self {
        ProjectionError::ReadModelError {
            name: name.into(),
            message: message.into(),
        }
    }

    /// Create a generic error.
    pub fn other(message: impl Into<String>) -> Self {
        ProjectionError::Other {
            message: message.into(),
        }
    }
}

/// Result type for projection operations.
pub type ProjectionResult<T> = Result<T, ProjectionError>;

/// Failure reasons for events received through an external projection
/// delivery boundary.
#[derive(Debug, Error)]
pub enum ExternalProjectionError {
    /// The event identity does not exist in the authoritative event store.
    #[error("event is not present in the authoritative event store")]
    MissingEvent,

    /// The submitted event differs from the event persisted under its identity.
    #[error("submitted event differs from the authoritative persisted event")]
    EventMismatch,

    /// The store could not verify or retrieve the authoritative event.
    #[error("authoritative event lookup failed: {0}")]
    EventStore(String),

    /// A registered projection failed after the stored event was verified.
    #[error("projection failed: {0}")]
    Projection(String),
}

// ---------------------------------------------------------------------------
// Projector trait — the stateless event handler
// ---------------------------------------------------------------------------

/// A projector contains the pure event-handling logic for building a read model.
///
/// Projectors are stateless — they receive events and translate them into write
/// operations against a [`ReadModelStore`]. They do not own the store or the
/// read model state.
///
/// # Design
///
/// - **Stateless**: all state lives in the `ReadModelStore`
/// - **Deterministic**: same events + empty store = same read model
/// - **Composable**: one projector per read model concern
/// - **`&self`**: safe to share across threads
///
/// # Idempotency
///
/// `apply()` should be idempotent — handling the same event twice must produce
/// the same result. Use UPSERT, check event_id, or make operations naturally
/// idempotent (SET vs INCREMENT).
///
/// # Example
///
/// ```rust,ignore
/// struct UserListProjector;
///
/// #[async_trait]
/// impl Projector for UserListProjector {
///     fn name(&self) -> &str { "UserList" }
///
///     fn handles(&self) -> Vec<String> {
///         vec!["UserCreated".to_string()]
///     }
///
///     async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
///         store.upsert(Upsert::new("users_view", &event.aggregate_id, event.payload.clone())).await
///             .map_err(|e| ProjectionError::handle_failed(
///                 "UserList", &event.event_type, &event.event_id.to_string(), e.to_string()
///             ))?;
///         Ok(())
///     }
/// }
/// ```
#[async_trait]
pub trait Projector: Send + Sync {
    /// Unique name identifying this projector.
    ///
    /// Used for logging, monitoring, position tracking, and rebuild targeting.
    fn name(&self) -> &str;

    /// Event types this projector handles.
    ///
    /// Only events whose `event_type` is in this list will be passed to `apply()`.
    fn handles(&self) -> Vec<String>;

    /// Version of the projector's logic. Bump it when `apply` changes so that
    /// existing rows must be rebuilt: the next
    /// [`ProjectionEngine::sync_all`] rebuilds the projection once.
    fn version(&self) -> i64 {
        1
    }

    /// Apply a single event to the read model via the store.
    ///
    /// This method should be idempotent: applying the same event twice
    /// must produce the same result.
    async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()>;

    /// Apply with access to authoritative history. Projectors with partial event
    /// payloads can reconcile full current state before one version-gated write,
    /// avoiding lost fields under concurrent or reordered delivery.
    async fn apply_authoritative(
        &self,
        event: &Event,
        store: &dyn ReadModelStore,
        _event_store: &dyn EventStore,
    ) -> ProjectionResult<()> {
        self.apply(event, store).await
    }

    /// Initialize the read model schema (CREATE TABLE IF NOT EXISTS, etc.).
    ///
    /// The [`ProjectionEngine`] calls it once per engine, on the store the
    /// projector was registered with (not inside a read-model transaction),
    /// before the projection's first sync, catch-up, rebuild or processed
    /// event. It must be idempotent: every engine, in every process and at
    /// every start, calls it again on the same database. When it returns
    /// `Err`, that engine call fails with [`ProjectionError::InitFailed`] and
    /// the next call tries `init` again.
    ///
    /// Default implementation does nothing (for stores that don't need schema setup).
    async fn init(&self, _store: &dyn ReadModelStore) -> ProjectionResult<()> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Projection trait — the composed read model unit
// ---------------------------------------------------------------------------

/// A projection is the composed unit of a projector + its read model store.
///
/// It represents a complete, self-contained read model: the logic that transforms
/// events into state, paired with the storage where that state lives.
///
/// Most users don't implement this trait directly. Instead, implement [`Projector`]
/// and compose it with a [`ReadModelStore`] via [`ProjectionUnit`].
///
/// # `&self` not `&mut self`
///
/// All methods take `&self`. Mutable state lives in the `ReadModelStore`, which
/// handles interior mutability via connection pools, `Mutex`, etc.
#[async_trait]
pub trait Projection: Send + Sync {
    /// Projection name (delegates to the projector).
    fn name(&self) -> &str;

    /// Event types this projection handles (delegates to the projector).
    fn handles(&self) -> Vec<String>;

    /// Handle a single event by applying it through the projector to the store.
    async fn handle(&self, event: &Event) -> ProjectionResult<()>;

    /// One-time setup before the projection's first use (see
    /// [`Projector::init`]); the engine calls it once per engine. Must be
    /// idempotent. Default: nothing.
    async fn init(&self) -> ProjectionResult<()> {
        Ok(())
    }

    async fn handle_authoritative(
        &self,
        event: &Event,
        _event_store: &dyn EventStore,
    ) -> ProjectionResult<()> {
        self.handle(event).await
    }

    /// Clear all read model state for this projection.
    async fn clear(&self) -> ProjectionResult<()>;

    /// Projector version (see [`Projector::version`]).
    fn version(&self) -> i64 {
        1
    }

    /// `Some(..)` makes the projection *checkpointed*: the engine keeps a
    /// checkpoint per aggregate, catches up from it, and commits each
    /// read-model change together with its checkpoint. `None` (the default)
    /// keeps the clear-and-replay behaviour on every path.
    fn checkpoint_target(&self) -> Option<CheckpointTarget<'_>> {
        None
    }

    /// Apply one event against `store` (a [`ReadModelTransaction`]). Required
    /// for checkpointed projections.
    async fn apply_in(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        let _ = (event, store);
        Err(ProjectionError::other(format!(
            "projection '{}' does not implement apply_in",
            self.name()
        )))
    }

    /// Apply one delivered live event against `store`, with access to
    /// authoritative history. Defaults to [`apply_in`](Self::apply_in).
    async fn apply_authoritative_in(
        &self,
        event: &Event,
        store: &dyn ReadModelStore,
        event_store: &dyn EventStore,
    ) -> ProjectionResult<()> {
        let _ = event_store;
        self.apply_in(event, store).await
    }

    /// Rebuild from a set of events: clear, then replay matching events.
    async fn rebuild(&self, events: Vec<Event>) -> ProjectionResult<()> {
        self.clear().await?;
        for event in events {
            if self.handles().contains(&event.event_type) {
                self.handle(&event).await?;
            }
        }
        Ok(())
    }
}

/// Where a checkpointed projection's rows and checkpoints live. Each table
/// belongs to one projection: a rebuild deletes the whole `table`.
#[derive(Clone, Copy)]
pub struct CheckpointTarget<'a> {
    pub store: &'a dyn ReadModelStore,
    pub table: &'a str,
}

// ---------------------------------------------------------------------------
// ProjectionUnit — standard composition glue
// ---------------------------------------------------------------------------

/// Standard composition of a [`Projector`] and a [`ReadModelStore`].
///
/// This is the typical way to create a [`Projection`]: provide the event-handling
/// logic (projector) and the storage backend (store), and `ProjectionUnit` wires
/// them together.
///
/// # Example
///
/// ```rust,ignore
/// let projector = Box::new(UserListProjector);
/// let store: Arc<dyn ReadModelStore> = Arc::new(SqliteReadModelStore::new(pool));
/// let projection = ProjectionUnit::new(projector, store, "users_view");
/// engine.register(Box::new(projection));
/// ```
pub struct ProjectionUnit {
    projector: Box<dyn Projector>,
    store: Arc<dyn ReadModelStore>,
    /// Table/collection name used for `clear()` (truncate target).
    table: String,
}

impl ProjectionUnit {
    /// Create a new projection unit.
    ///
    /// # Arguments
    ///
    /// - `projector`: The stateless event handler
    /// - `store`: The read model storage backend
    /// - `table`: Table/collection name to truncate on `clear()`
    pub fn new(
        projector: Box<dyn Projector>,
        store: Arc<dyn ReadModelStore>,
        table: impl Into<String>,
    ) -> Self {
        Self {
            projector,
            store,
            table: table.into(),
        }
    }
}

#[async_trait]
impl Projection for ProjectionUnit {
    fn name(&self) -> &str {
        self.projector.name()
    }

    fn handles(&self) -> Vec<String> {
        self.projector.handles()
    }

    async fn handle(&self, event: &Event) -> ProjectionResult<()> {
        self.projector.apply(event, self.store.as_ref()).await
    }

    async fn init(&self) -> ProjectionResult<()> {
        self.projector.init(self.store.as_ref()).await
    }

    async fn handle_authoritative(
        &self,
        event: &Event,
        event_store: &dyn EventStore,
    ) -> ProjectionResult<()> {
        self.projector
            .apply_authoritative(event, self.store.as_ref(), event_store)
            .await
    }

    async fn clear(&self) -> ProjectionResult<()> {
        self.store
            .truncate(&self.table)
            .await
            .map_err(|e| ProjectionError::clear_failed(self.projector.name(), e.to_string()))
    }

    fn version(&self) -> i64 {
        self.projector.version()
    }

    fn checkpoint_target(&self) -> Option<CheckpointTarget<'_>> {
        self.store.supports_checkpoints().then(|| CheckpointTarget {
            store: self.store.as_ref(),
            table: &self.table,
        })
    }

    async fn apply_in(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        self.projector.apply(event, store).await
    }

    async fn apply_authoritative_in(
        &self,
        event: &Event,
        store: &dyn ReadModelStore,
        event_store: &dyn EventStore,
    ) -> ProjectionResult<()> {
        self.projector
            .apply_authoritative(event, store, event_store)
            .await
    }
}

// ---------------------------------------------------------------------------
// ProjectionEngine — orchestrates multiple projections
// ---------------------------------------------------------------------------

/// Engine for managing multiple projections.
///
/// The `ProjectionEngine`:
/// - Registers fully composed [`Projection`] instances
/// - Routes events to interested projections
/// - Rebuilds projections from the event store
/// - Provides convenience registration via [`register_projector`](Self::register_projector)
///
/// # Example
///
/// ```rust,ignore
/// let event_store = Box::new(sqlite_event_store);
/// let mut engine = ProjectionEngine::new(event_store);
///
/// // Option 1: register a pre-composed projection
/// engine.register(Box::new(projection_unit));
///
/// // Option 2: convenience — register projector + store directly
/// engine.register_projector(Box::new(UserListProjector), store.clone(), "users_view");
///
/// // Process events
/// engine.process(&event).await?;
///
/// // Rebuild all projections from event store
/// engine.rebuild_all().await?;
/// ```
pub struct ProjectionEngine {
    projections: Vec<Box<dyn Projection>>,
    /// One cell per projection, in `projections` order: set once its
    /// [`Projection::init`] has succeeded on this engine.
    initialized: Vec<tokio::sync::OnceCell<()>>,
    event_store: Box<dyn EventStore>,
    /// See [`Self::with_delivery_refusal`].
    refuse_deliveries: Option<Box<dyn Fn() -> bool + Send + Sync>>,
}

const DELIVERY_REFUSED: &str =
    "this server changes no read models at the moment; another one is the writer";

impl ProjectionEngine {
    /// Create a new projection engine.
    pub fn new(event_store: Box<dyn EventStore>) -> Self {
        Self {
            projections: Vec::new(),
            initialized: Vec::new(),
            event_store,
            refuse_deliveries: None,
        }
    }

    /// Change no read model while `refuse` returns `true`: every method that processes, syncs,
    /// catches up or rebuilds fails, and reads and writes nothing. For a server in standby, next to
    /// the one that writes. The one exception is [`Self::sync_while_refusing`], with which the
    /// server becomes the writer.
    ///
    /// A refused [`Self::process_external_delivery`] is an [`ExternalProjectionError::EventStore`],
    /// so an endpoint that answers it with 503 makes the sender try again.
    #[must_use]
    pub fn with_delivery_refusal(
        mut self,
        refuse: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        self.refuse_deliveries = Some(Box::new(refuse));
        self
    }

    fn refuses_deliveries(&self) -> bool {
        self.refuse_deliveries
            .as_ref()
            .is_some_and(|refuse| refuse())
    }

    /// Before anything else, also before [`Projection::init`], which can create a table.
    fn ensure_not_refused(&self) -> ProjectionResult<()> {
        if self.refuses_deliveries() {
            return Err(ProjectionError::other(DELIVERY_REFUSED));
        }
        Ok(())
    }

    /// Register a fully composed projection.
    pub fn register(&mut self, projection: Box<dyn Projection>) {
        tracing::info!("Registering projection: {}", projection.name());
        self.projections.push(projection);
        self.initialized.push(tokio::sync::OnceCell::new());
    }

    /// Convenience: register a projector + store as a [`ProjectionUnit`].
    pub fn register_projector(
        &mut self,
        projector: Box<dyn Projector>,
        store: Arc<dyn ReadModelStore>,
        table: impl Into<String>,
    ) {
        let unit = ProjectionUnit::new(projector, store, table);
        self.register(Box::new(unit));
    }

    /// Process a single event through all interested projections.
    ///
    /// Routes the event to projections whose `handles()` includes the event
    /// type. A non-checkpointed projection handles it as before. For a
    /// checkpointed projection, within one staged transaction (up to three
    /// attempts on a checkpoint conflict):
    ///
    /// - a checkpoint written by a newer projector version returns
    ///   [`ProjectionError::VersionAhead`] and writes nothing;
    /// - a **duplicate** (`sequence <= last_sequence`) returns `Ok` without
    ///   applying;
    /// - a **gap** (`sequence > last_sequence + 1`) first applies the
    ///   aggregate's missing handled events from the event store;
    /// - the event is applied with `apply_authoritative_in`, and the
    ///   checkpoint advances to its sequence in the same commit.
    ///
    /// An aggregate with no checkpoint yet is checked against the
    /// projection's marker instead: a marker from a newer projector version
    /// also returns [`ProjectionError::VersionAhead`].
    ///
    /// This is the strict form, for delivery paths that retry (the Benthos
    /// endpoint goes through [`Self::process_external_delivery`]). The
    /// in-process bus uses [`Self::process_live`].
    pub async fn process(&self, event: &Event) -> ProjectionResult<()> {
        self.process_with(event, OnVersionAhead::Fail).await
    }

    /// [`Self::process`] for the in-process live path
    /// ([`ProjectionEngineHandler`]): a projection whose checkpoint or marker
    /// comes from a newer projector version is logged at `warn` and skipped,
    /// with nothing written, and the other projections still get the event.
    /// The command that produced the event has already appended it, so
    /// failing here would only fail the command; the event is not lost, but it is
    /// applied only by the aggregate's next event or the next start of an
    /// up-to-date instance (or, after a rollback, the forced rebuild selected with `ARC_PROJECTIONS_REBUILD`).
    /// Every other error is returned as by [`Self::process`].
    pub async fn process_live(&self, event: &Event) -> ProjectionResult<()> {
        self.process_with(event, OnVersionAhead::Skip).await
    }

    async fn process_with(&self, event: &Event, on_ahead: OnVersionAhead) -> ProjectionResult<()> {
        self.ensure_not_refused()?;
        for (index, projection) in self.projections.iter().enumerate() {
            if !projection.handles().contains(&event.event_type) {
                continue;
            }
            self.ensure_initialized(index).await?;
            tracing::debug!(
                "Processing event {} ({}) in projection {}",
                event.event_type,
                event.event_id,
                projection.name()
            );
            match projection.checkpoint_target() {
                Some(target) => match self
                    .process_checkpointed(projection.as_ref(), target, event)
                    .await
                {
                    Err(ProjectionError::VersionAhead {
                        name,
                        stored,
                        current,
                    }) if on_ahead == OnVersionAhead::Skip => {
                        tracing::warn!(
                            projection = %name,
                            aggregate_type = %event.aggregate_type,
                            aggregate_id = %event.aggregate_id,
                            sequence = event.sequence,
                            stored_version = stored,
                            projector_version = current,
                            "skipping an event for a projection a newer projector version owns; \
                             nothing was written; it is applied by the aggregate's next event or the \
                             next start of an up-to-date instance (after a rollback, set \
                             ARC_PROJECTIONS_REBUILD)"
                        );
                    }
                    result => result?,
                },
                None => {
                    let events = FilledStore::new(self.event_store.as_ref());
                    let mut readable = [event.clone()];
                    events
                        .fill(&mut readable)
                        .await
                        .map_err(|e| handle_failed(projection.as_ref(), event, e))?;
                    projection
                        .handle_authoritative(&readable[0], &events)
                        .await
                        .map_err(|e| {
                            let message = events.explain(e.to_string());
                            handle_failed(projection.as_ref(), event, message)
                        })?
                }
            }
        }
        Ok(())
    }

    async fn process_checkpointed(
        &self,
        projection: &dyn Projection,
        target: CheckpointTarget<'_>,
        event: &Event,
    ) -> ProjectionResult<()> {
        let version = projection.version();
        let handles: HashSet<String> = projection.handles().into_iter().collect();
        let key = CheckpointKey::new(
            projection.name(),
            &event.aggregate_type,
            &event.aggregate_id,
        );
        let mut attempt = 0;
        loop {
            attempt += 1;
            let tx = ReadModelTransaction::begin(target.store)
                .map_err(|e| handle_failed(projection, event, e))?;
            let checkpoint = tx
                .checkpoint(&key)
                .await
                .map_err(|e| handle_failed(projection, event, e))?;
            if let Some(stored) = stored_version(&tx, projection.name(), checkpoint)
                .await
                .map_err(|e| handle_failed(projection, event, e))?
                .filter(|stored| *stored > version)
            {
                return Err(ProjectionError::VersionAhead {
                    name: projection.name().to_string(),
                    stored,
                    current: version,
                });
            }
            let last = checkpoint.map_or(0, |cp| cp.last_sequence);
            if event.sequence <= last {
                tracing::debug!(
                    projection = projection.name(),
                    aggregate_id = %event.aggregate_id,
                    sequence = event.sequence,
                    last_sequence = last,
                    "skipping an event the projection already applied"
                );
                return Ok(());
            }
            // For every attempt: the person can have been erased since the last one.
            let events = FilledStore::new(self.event_store.as_ref());
            if event.sequence > last + 1 {
                let mut missing = self
                    .event_store
                    .load_stream_from(&event.aggregate_type, &event.aggregate_id, last + 1)
                    .await
                    .map_err(|e| handle_failed(projection, event, e))?;
                missing.retain(|stored| {
                    stored.sequence > last
                        && stored.sequence < event.sequence
                        && handles.contains(&stored.event_type)
                });
                missing.sort_by_key(|stored| stored.sequence);
                events
                    .fill(&mut missing)
                    .await
                    .map_err(|e| handle_failed(projection, event, e))?;
                for stored in &missing {
                    projection.apply_in(stored, &tx).await.map_err(|e| {
                        handle_failed(projection, stored, events.explain(e.to_string()))
                    })?;
                }
            }
            let mut readable = [event.clone()];
            events
                .fill(&mut readable)
                .await
                .map_err(|e| handle_failed(projection, event, e))?;
            projection
                .apply_authoritative_in(&readable[0], &tx, &events)
                .await
                .map_err(|e| handle_failed(projection, event, events.explain(e.to_string())))?;
            tx.advance_checkpoint(CheckpointWrite {
                key: key.clone(),
                expected: checkpoint,
                next: Checkpoint {
                    version: checkpoint.map_or(version, |cp| cp.version),
                    last_sequence: event.sequence,
                },
            });
            match tx.commit().await {
                Ok(()) => return Ok(()),
                Err(error) if error.is_conflict() && attempt < CHECKPOINT_ATTEMPTS => {
                    tracing::debug!(
                        projection = projection.name(),
                        aggregate_id = %event.aggregate_id,
                        attempt,
                        "checkpoint conflict; retrying"
                    );
                }
                Err(error) => {
                    // The database can repeat a value of a row that it refuses.
                    let message = events.redact(error.to_string());
                    return Err(handle_failed(projection, event, message));
                }
            }
        }
    }

    /// Validate an externally delivered event against the exact persisted
    /// stream event, then project the authoritative stored value.
    ///
    /// Unlike [`Self::process`], this method is intended for untrusted delivery
    /// boundaries. Stores without bounded `load_event` support fail closed.
    pub async fn process_external_delivery(
        &self,
        submitted: &Event,
    ) -> Result<(), ExternalProjectionError> {
        if self.refuses_deliveries() {
            return Err(ExternalProjectionError::EventStore(DELIVERY_REFUSED.into()));
        }
        let stored = self
            .event_store
            .load_event(
                &submitted.aggregate_type,
                &submitted.aggregate_id,
                submitted.sequence,
            )
            .await
            .map_err(|error| ExternalProjectionError::EventStore(error.to_string()))?
            .ok_or(ExternalProjectionError::MissingEvent)?;

        if stored != *submitted {
            return Err(ExternalProjectionError::EventMismatch);
        }

        self.process(&stored)
            .await
            .map_err(|error| ExternalProjectionError::Projection(error.to_string()))
    }

    /// Process multiple events in sequence.
    pub async fn process_batch(&self, events: Vec<Event>) -> ProjectionResult<()> {
        for event in events {
            self.process(&event).await?;
        }
        Ok(())
    }

    /// Bring every projection up to date at startup. This is the entry point
    /// `arc serve` calls; it replaces calling [`Self::rebuild_all`] on every
    /// start.
    ///
    /// - Duplicate projection names return `Err` before any read or write.
    /// - A non-checkpointed projection is cleared and replayed, as before; a
    ///   failure is recorded in [`SyncReport::failures`].
    /// - Whether a checkpointed projection is built comes from its marker row
    ///   ([`CheckpointKey::projection_marker`]), which only a rebuild writes:
    ///   a missing marker or one older than the projector's version (or an
    ///   aggregate row older than the marker) rebuilds it in one transaction;
    ///   readers keep seeing the previous rows until it commits. Aggregate
    ///   rows alone never count as built. Then each aggregate catches up from
    ///   its checkpoint and commits on its own, so one failing aggregate does
    ///   not hold back the others.
    /// - A checkpointed projection whose marker or any checkpoint is at a
    ///   newer version than its projector (an older binary during a rolling
    ///   deploy) is left untouched: no reset, no catch-up, and a
    ///   projection-level [`ProjectionError::VersionAhead`] failure in the
    ///   report.
    /// - Reading checkpoints or events failing (including a missing
    ///   `projection_checkpoints` table) returns `Err`. Projector errors and
    ///   repeated conflicts are recorded as failures; nothing partial is ever
    ///   committed.
    pub async fn sync_all(&self) -> ProjectionResult<SyncReport> {
        self.sync_all_with(&ForcedRebuild::None).await
    }

    /// [`Self::sync_all`], first rebuilding the projections `forced` selects
    /// whatever their checkpoints say. A selected checkpointed projection
    /// gets an atomic rebuild with [`ResetCondition::Always`]: its rows and
    /// checkpoints are replaced, also ones written by a newer projector
    /// version, and the marker is written at the running version; then it
    /// catches up as usual. This is the recovery after rolling a projector
    /// back to an older version (`arc serve` reads the selection from
    /// `ARC_PROJECTIONS_REBUILD`). A forced rebuild that fails returns `Err`:
    /// the operator asked for it, so the start must not look healthy without
    /// it. Names that match no registered projection are ignored here; the
    /// caller checks them across all its engines (see
    /// [`ForcedRebuild::unknown`]). A non-checkpointed projection is cleared
    /// and replayed at every sync anyway.
    pub async fn sync_all_with(&self, forced: &ForcedRebuild) -> ProjectionResult<SyncReport> {
        self.ensure_not_refused()?;
        self.sync_while_refusing(forced).await
    }

    /// [`Self::sync_all_with`], also while [`Self::with_delivery_refusal`] refuses everything else:
    /// for a server that is becoming the writer and accepts writes only when its read models are up
    /// to date. Call it only once no other server writes.
    pub async fn sync_while_refusing(
        &self,
        forced: &ForcedRebuild,
    ) -> ProjectionResult<SyncReport> {
        self.ensure_unique_names()?;
        self.initialize_all().await?;
        let mut report = SyncReport::default();

        let mut all_events: Option<Vec<Event>> = None;
        for projection in self
            .projections
            .iter()
            .filter(|projection| projection.checkpoint_target().is_none())
        {
            let events = match &all_events {
                Some(events) => events,
                None => match self.event_store.stream_all(0).await {
                    Ok(events) => &*all_events.insert(events),
                    Err(error) => {
                        report.failures.push(SyncFailure {
                            projection: projection.name().to_string(),
                            aggregate: None,
                            error: ProjectionError::EventStoreError(error.to_string()).to_string(),
                        });
                        continue;
                    }
                },
            };
            if let Err(error) = self.replay(projection.as_ref(), events).await {
                report.failures.push(SyncFailure {
                    projection: projection.name().to_string(),
                    aggregate: None,
                    error: error.to_string(),
                });
            }
        }

        for projection in &self.projections {
            let Some(target) = projection.checkpoint_target() else {
                continue;
            };
            self.sync_checkpointed(projection.as_ref(), target, forced, &mut report)
                .await?;
        }
        Ok(report)
    }

    /// A catch-up-only pass, for running periodically while serving (`arc
    /// serve` runs it every `ARC_PROJECTIONS_CATCH_UP_SECS`). It applies
    /// events that are past their aggregate's checkpoint but were never
    /// applied: an event an older instance skipped during a rolling deploy
    /// ([`Self::process_live`]), or a Benthos delivery that was dead-lettered.
    ///
    /// For each checkpointed projection it runs only the catch-up step of
    /// [`Self::sync_all`], with the same rules: each aggregate commits its
    /// rows and checkpoint together, on its own, with a compare-and-set, so a
    /// pass is safe beside live writes, Benthos deliveries and other
    /// instances. It never resets or rebuilds anything, whatever the marker
    /// says; a version bump is still applied by the next start. A projection
    /// whose marker or any checkpoint is newer than its projector is left
    /// untouched and reported as a [`ProjectionError::VersionAhead`] failure.
    /// Non-checkpointed projections are skipped (their only catch-up is a
    /// clear and replay).
    ///
    /// Duplicate projection names and failing checkpoint or event reads
    /// return `Err`; projector errors and repeated conflicts are recorded in
    /// [`SyncReport::failures`] and retried by the next pass.
    pub async fn catch_up_all(&self) -> ProjectionResult<SyncReport> {
        self.ensure_not_refused()?;
        self.ensure_unique_names()?;
        self.initialize_all().await?;
        let mut report = SyncReport::default();
        for projection in &self.projections {
            let Some(target) = projection.checkpoint_target() else {
                continue;
            };
            let name = projection.name();
            let version = projection.version();
            let state = target
                .store
                .projection_checkpoints(name)
                .await
                .map_err(|e| ProjectionError::read_model_error(name, e.to_string()))?;
            if let Some(stored) = state.newest().filter(|newest| *newest > version) {
                tracing::debug!(
                    projection = name,
                    stored,
                    current = version,
                    "checkpoints were written by a newer projector; the catch-up pass leaves the \
                     projection unchanged"
                );
                report.failures.push(SyncFailure {
                    projection: name.to_string(),
                    aggregate: None,
                    error: ProjectionError::VersionAhead {
                        name: name.to_string(),
                        stored,
                        current: version,
                    }
                    .to_string(),
                });
                continue;
            }
            self.catch_up_checkpointed(projection.as_ref(), target, &mut report)
                .await?;
        }
        Ok(report)
    }

    async fn sync_checkpointed(
        &self,
        projection: &dyn Projection,
        target: CheckpointTarget<'_>,
        forced: &ForcedRebuild,
        report: &mut SyncReport,
    ) -> ProjectionResult<()> {
        let name = projection.name();
        let version = projection.version();
        if forced.includes(name) {
            tracing::warn!(
                projection = name,
                version,
                "forced rebuild selected; replacing every row and checkpoint at the running version"
            );
            self.rebuild_checkpointed(projection, target, ResetCondition::Always)
                .await
                .map_err(|error| match error {
                    RebuildError::Read(error) | RebuildError::Apply(error) => error,
                })?;
            report.rebuilt.push(name.to_string());
            return self.catch_up_checkpointed(projection, target, report).await;
        }
        let state = target
            .store
            .projection_checkpoints(name)
            .await
            .map_err(|e| ProjectionError::read_model_error(name, e.to_string()))?;
        if Self::report_version_ahead(name, version, state, report) {
            return Ok(());
        }
        if ResetCondition::UnlessBuilt.holds(version, state) {
            match self
                .rebuild_checkpointed(projection, target, ResetCondition::UnlessBuilt)
                .await
            {
                Ok(RebuildOutcome::Rebuilt) => report.rebuilt.push(name.to_string()),
                Ok(RebuildOutcome::AlreadyBuilt) => {
                    // The reset condition stopped holding between the read
                    // above and the commit: another engine rebuilt it at this
                    // version, or a newer projector wrote checkpoints.
                    let state = target
                        .store
                        .projection_checkpoints(name)
                        .await
                        .map_err(|e| ProjectionError::read_model_error(name, e.to_string()))?;
                    if Self::report_version_ahead(name, version, state, report) {
                        return Ok(());
                    }
                    tracing::info!(
                        projection = name,
                        "another engine rebuilt the projection first; catching up"
                    );
                }
                Err(RebuildError::Read(error)) => return Err(error),
                Err(RebuildError::Apply(error)) => {
                    report.failures.push(SyncFailure {
                        projection: name.to_string(),
                        aggregate: None,
                        error: error.to_string(),
                    });
                    return Ok(());
                }
            }
        }
        self.catch_up_checkpointed(projection, target, report).await
    }

    /// Sync step 4: catch every aggregate up from its checkpoint, each in its
    /// own commit.
    async fn catch_up_checkpointed(
        &self,
        projection: &dyn Projection,
        target: CheckpointTarget<'_>,
        report: &mut SyncReport,
    ) -> ProjectionResult<()> {
        let name = projection.name();
        let handles = projection.handles();
        let events = self
            .event_store
            .stream_for_projection(
                &handles,
                ProjectionRead::AfterCheckpoints { projection: name },
            )
            .await
            .map_err(|e| ProjectionError::EventStoreError(e.to_string()))?;
        for ((aggregate_type, aggregate_id), stream) in group_by_aggregate(events) {
            let key = CheckpointKey::new(name, &aggregate_type, &aggregate_id);
            match self
                .catch_up_aggregate(projection, target, &key, &handles, &stream)
                .await
            {
                Ok(applied) => report.caught_up_events += applied,
                Err(error) => report.failures.push(SyncFailure {
                    projection: name.to_string(),
                    aggregate: Some((aggregate_type, aggregate_id)),
                    error: error.to_string(),
                }),
            }
        }
        Ok(())
    }

    /// When the projection's marker or any of its checkpoint rows is newer
    /// than `version`, log it and record a projection-level
    /// [`ProjectionError::VersionAhead`] failure; the caller then leaves the
    /// projection untouched (no reset, no catch-up). An up-to-date instance
    /// owns it.
    fn report_version_ahead(
        name: &str,
        version: i64,
        state: ProjectionCheckpoints,
        report: &mut SyncReport,
    ) -> bool {
        let Some(stored) = state.newest().filter(|newest| *newest > version) else {
            return false;
        };
        let error = ProjectionError::VersionAhead {
            name: name.to_string(),
            stored,
            current: version,
        };
        tracing::warn!(
            projection = name,
            stored,
            current = version,
            "checkpoints were written by a newer projector; leaving the projection unchanged"
        );
        report.failures.push(SyncFailure {
            projection: name.to_string(),
            aggregate: None,
            error: error.to_string(),
        });
        true
    }

    /// Apply one aggregate's events past its checkpoint and advance the
    /// checkpoint, in one commit. Returns how many events were applied.
    ///
    /// `stream` is this aggregate's part of the catch-up read; it only decides
    /// whether there is anything to apply. The events applied are loaded from
    /// the store from the checkpoint read in the same attempt.
    async fn catch_up_aggregate(
        &self,
        projection: &dyn Projection,
        target: CheckpointTarget<'_>,
        key: &CheckpointKey,
        handles: &[String],
        stream: &[Event],
    ) -> ProjectionResult<usize> {
        let version = projection.version();
        let mut attempt = 0;
        loop {
            attempt += 1;
            let tx = ReadModelTransaction::begin(target.store)
                .map_err(|e| ProjectionError::read_model_error(projection.name(), e.to_string()))?;
            let checkpoint = tx
                .checkpoint(key)
                .await
                .map_err(|e| ProjectionError::read_model_error(projection.name(), e.to_string()))?;
            if let Some(stored) = stored_version(&tx, projection.name(), checkpoint)
                .await
                .map_err(|e| ProjectionError::read_model_error(projection.name(), e.to_string()))?
                .filter(|stored| *stored > version)
            {
                return Err(ProjectionError::VersionAhead {
                    name: projection.name().to_string(),
                    stored,
                    current: version,
                });
            }
            let last = checkpoint.map_or(0, |cp| cp.last_sequence);
            if !stream
                .iter()
                .any(|event| event.sequence > last && handles.contains(&event.event_type))
            {
                return Ok(0);
            }
            // The read only says that this aggregate has events to apply. Its
            // rows were filtered against the checkpoint as it was when they
            // were read (a paged read, per range), and the checkpoint may have
            // moved since: live writes advance it, a concurrent reset lowers
            // it. So the events applied are loaded again, with the store's
            // integrity checks, from the checkpoint this commit is
            // conditional on: none between it and the last applied one can be
            // skipped.
            let mut pending = self
                .event_store
                .load_stream_from(&key.aggregate_type, &key.aggregate_id, last + 1)
                .await
                .map_err(|e| ProjectionError::EventStoreError(e.to_string()))?;
            pending.retain(|event| event.sequence > last && handles.contains(&event.event_type));
            pending.sort_by_key(|event| event.sequence);
            let Some(last_applied) = pending.last().map(|event| event.sequence) else {
                return Ok(0);
            };
            let filled = self
                .fill(pending.iter_mut())
                .await
                .map_err(|e| ProjectionError::EventStoreError(e.to_string()))?;
            for event in &pending {
                projection.apply_in(event, &tx).await.map_err(|e| {
                    let message = filled.explain(&pending, e.to_string());
                    handle_failed(projection, event, message)
                })?;
            }
            tx.advance_checkpoint(CheckpointWrite {
                key: key.clone(),
                expected: checkpoint,
                next: Checkpoint {
                    version: checkpoint.map_or(version, |cp| cp.version),
                    last_sequence: last_applied,
                },
            });
            match tx.commit().await {
                Ok(()) => return Ok(pending.len()),
                Err(error) if error.is_conflict() && attempt < CHECKPOINT_ATTEMPTS => {}
                Err(error) => {
                    return Err(ProjectionError::read_model_error(
                        projection.name(),
                        filled.redact(&pending, error.to_string()),
                    ))
                }
            }
        }
    }

    /// [`rebuild_checkpointed_once`](Self::rebuild_checkpointed_once), again when a person was
    /// erased while it ran: it read their fields before that, and committed them after.
    async fn rebuild_checkpointed(
        &self,
        projection: &dyn Projection,
        target: CheckpointTarget<'_>,
        mut condition: ResetCondition,
    ) -> Result<RebuildOutcome, RebuildError> {
        let name = projection.name();
        for _ in 0..REBUILD_ATTEMPTS {
            let (outcome, filled) = self
                .rebuild_checkpointed_once(projection, target, condition)
                .await?;
            let outdated = matches!(outcome, RebuildOutcome::Rebuilt)
                && filled
                    .is_outdated(self.event_store.as_ref())
                    .await
                    .map_err(|e| {
                        RebuildError::Read(ProjectionError::EventStoreError(e.to_string()))
                    })?;
            if !outdated {
                return Ok(outcome);
            }
            // This rebuild wrote the marker, so `UnlessBuilt` would do nothing now. A newer
            // projector that took over since then builds its own rows.
            let state = target
                .store
                .projection_checkpoints(name)
                .await
                .map_err(|e| {
                    RebuildError::Read(ProjectionError::read_model_error(name, e.to_string()))
                })?;
            if state.is_ahead_of(projection.version()) {
                return Ok(RebuildOutcome::AlreadyBuilt);
            }
            log_erased_meanwhile(name);
            condition = ResetCondition::Always;
        }
        Err(RebuildError::Apply(erased_meanwhile(name)))
    }

    /// Replay every handled event into a staged transaction that first resets
    /// the projection, write one checkpoint per aggregate, and commit it all
    /// at once. Also returns which events personal fields were read for.
    async fn rebuild_checkpointed_once(
        &self,
        projection: &dyn Projection,
        target: CheckpointTarget<'_>,
        condition: ResetCondition,
    ) -> Result<(RebuildOutcome, Filled), RebuildError> {
        let name = projection.name();
        let version = projection.version();
        let handles = projection.handles();
        tracing::info!(projection = name, version, "Rebuilding projection");
        let mut events = self
            .event_store
            .stream_for_projection(&handles, ProjectionRead::All)
            .await
            .map_err(|e| RebuildError::Read(ProjectionError::EventStoreError(e.to_string())))?;
        events.retain(|event| handles.contains(&event.event_type));
        let filled = self.fill(events.iter_mut()).await.map_err(|e| {
            RebuildError::Apply(ProjectionError::rebuild_failed(name, e.to_string()))
        })?;
        let tx = ReadModelTransaction::begin_with_reset(
            target.store,
            ProjectionReset {
                projection: name.to_string(),
                table: target.table.to_string(),
                version,
                condition,
            },
        )
        .map_err(|e| RebuildError::Apply(ProjectionError::rebuild_failed(name, e.to_string())))?;
        let mut highest: BTreeMap<(String, String), i64> = BTreeMap::new();
        for event in &events {
            projection.apply_in(event, &tx).await.map_err(|e| {
                // Its row holds what the earlier events of the same aggregate wrote.
                let same_stream = events.iter().filter(|other| {
                    other.aggregate_id == event.aggregate_id
                        && other.aggregate_type == event.aggregate_type
                });
                let message = filled.explain(same_stream, e.to_string());
                RebuildError::Apply(ProjectionError::rebuild_failed(name, message))
            })?;
            let entry = highest
                .entry((event.aggregate_type.clone(), event.aggregate_id.clone()))
                .or_insert(event.sequence);
            *entry = (*entry).max(event.sequence);
        }
        for ((aggregate_type, aggregate_id), last_sequence) in highest {
            tx.advance_checkpoint(CheckpointWrite {
                key: CheckpointKey::new(name, aggregate_type, aggregate_id),
                expected: None,
                next: Checkpoint {
                    version,
                    last_sequence,
                },
            });
        }
        match tx.commit().await {
            Ok(()) => {
                tracing::info!(projection = name, "Rebuilt projection");
                Ok((RebuildOutcome::Rebuilt, filled))
            }
            Err(error) if error.is_conflict() && condition != ResetCondition::Always => {
                Ok((RebuildOutcome::AlreadyBuilt, filled))
            }
            Err(error) => Err(RebuildError::Apply(ProjectionError::rebuild_failed(
                name,
                filled.redact(&events, error.to_string()),
            ))),
        }
    }

    /// Clear a projection without checkpoints and replay `events` into it, again when a person was
    /// erased meanwhile (see [`rebuild_checkpointed`](Self::rebuild_checkpointed)).
    async fn replay(&self, projection: &dyn Projection, events: &[Event]) -> ProjectionResult<()> {
        let handles = projection.handles();
        for _ in 0..REBUILD_ATTEMPTS {
            let mut events = events.to_vec();
            let filled = self
                .fill(
                    events
                        .iter_mut()
                        .filter(|event| handles.contains(&event.event_type)),
                )
                .await
                .map_err(|e| ProjectionError::EventStoreError(e.to_string()))?;
            if filled.is_empty() {
                return projection.rebuild(events).await;
            }
            projection.rebuild(events.clone()).await.map_err(|error| {
                let message = filled.explain(&events, error.to_string());
                ProjectionError::rebuild_failed(projection.name(), message)
            })?;
            let outdated = filled.is_outdated(self.event_store.as_ref()).await;
            if !outdated.map_err(|e| ProjectionError::EventStoreError(e.to_string()))? {
                return Ok(());
            }
            log_erased_meanwhile(projection.name());
        }
        Err(erased_meanwhile(projection.name()))
    }

    /// Put the values of forgettable fields into `events`, just before a projector reads them.
    async fn fill(
        &self,
        events: impl Iterator<Item = &mut Event> + Send,
    ) -> crate::event_store::EventStoreResult<Filled> {
        personal::fill(self.event_store.as_ref(), events).await
    }

    /// Force a rebuild of one projection: a checkpointed one atomically, with
    /// fresh checkpoints at the current version; any other by clear-and-replay.
    async fn force_rebuild(
        &self,
        projection: &dyn Projection,
        all_events: &mut Option<Vec<Event>>,
    ) -> ProjectionResult<()> {
        let name = projection.name();
        match projection.checkpoint_target() {
            Some(target) => self
                .rebuild_checkpointed(projection, target, ResetCondition::Always)
                .await
                .map(drop)
                .map_err(|error| match error {
                    RebuildError::Read(error) | RebuildError::Apply(error) => error,
                }),
            None => {
                let events = match all_events {
                    Some(events) => events,
                    None => {
                        let events = self
                            .event_store
                            .stream_all(0)
                            .await
                            .map_err(|e| ProjectionError::EventStoreError(e.to_string()))?;
                        tracing::info!("Loaded {} events for rebuild", events.len());
                        &*all_events.insert(events)
                    }
                };
                tracing::info!("Rebuilding projection: {}", name);
                self.replay(projection, events)
                    .await
                    .map_err(|e| ProjectionError::rebuild_failed(name, e.to_string()))?;
                tracing::info!("Rebuilt projection: {}", name);
                Ok(())
            }
        }
    }

    /// Rebuild all registered projections from the event store, always.
    /// Checkpointed projections are rebuilt atomically and get checkpoints
    /// at their current version. Use [`Self::sync_all`] at startup.
    pub async fn rebuild_all(&self) -> ProjectionResult<()> {
        self.ensure_not_refused()?;
        tracing::info!("Rebuilding all projections");
        self.initialize_all().await?;
        let mut all_events = None;
        for projection in &self.projections {
            self.force_rebuild(projection.as_ref(), &mut all_events)
                .await?;
        }
        Ok(())
    }

    /// Rebuild a specific projection by name, always (see [`Self::rebuild_all`]).
    pub async fn rebuild_projection(&self, name: &str) -> ProjectionResult<()> {
        self.ensure_not_refused()?;
        let index = self
            .projections
            .iter()
            .position(|p| p.name() == name)
            .ok_or_else(|| ProjectionError::other(format!("Projection not found: {}", name)))?;
        self.ensure_initialized(index).await?;
        self.force_rebuild(self.projections[index].as_ref(), &mut None)
            .await
    }

    /// Run the projection's [`Projection::init`] unless it already succeeded
    /// on this engine. Concurrent first calls run it once; a failure is
    /// returned and the next call tries again.
    async fn ensure_initialized(&self, index: usize) -> ProjectionResult<()> {
        let projection = self.projections[index].as_ref();
        self.initialized[index]
            .get_or_try_init(|| async {
                projection
                    .init()
                    .await
                    .map_err(|error| ProjectionError::InitFailed {
                        name: projection.name().to_string(),
                        message: error.to_string(),
                    })
            })
            .await
            .map(drop)
    }

    async fn initialize_all(&self) -> ProjectionResult<()> {
        for index in 0..self.projections.len() {
            self.ensure_initialized(index).await?;
        }
        Ok(())
    }

    fn ensure_unique_names(&self) -> ProjectionResult<()> {
        let mut seen = HashSet::new();
        for projection in &self.projections {
            if !seen.insert(projection.name()) {
                return Err(ProjectionError::other(format!(
                    "two registered projections share the name '{}'; a projection's name is its checkpoint identity",
                    projection.name()
                )));
            }
        }
        Ok(())
    }

    /// Get number of registered projections.
    pub fn projection_count(&self) -> usize {
        self.projections.len()
    }

    /// Get names of all registered projections.
    pub fn projection_names(&self) -> Vec<String> {
        self.projections
            .iter()
            .map(|p| p.name().to_string())
            .collect()
    }

    /// Union of every event type any registered projection handles. Used by
    /// [`ProjectionEngineHandler`] to declare its `handles()` set when
    /// subscribing to an [`EventBus`](crate::event_bus::EventBus).
    pub fn all_handled_event_types(&self) -> Vec<String> {
        let mut all: Vec<String> = self.projections.iter().flat_map(|p| p.handles()).collect();
        all.sort();
        all.dedup();
        all
    }
}

/// Projections [`ProjectionEngine::sync_all_with`] rebuilds whatever their
/// checkpoints say. `arc serve` reads it from `ARC_PROJECTIONS_REBUILD`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ForcedRebuild {
    /// No forced rebuild: [`ProjectionEngine::sync_all`].
    #[default]
    None,
    /// Every registered projection.
    All,
    /// The projections with these names.
    Named(BTreeSet<String>),
}

impl ForcedRebuild {
    /// Parse a comma-separated list of projection names, or `all`. Names are
    /// trimmed and empty items ignored; an empty or blank value selects
    /// nothing. `all` anywhere in the list selects every projection.
    ///
    /// ```
    /// use arc_core::projection::ForcedRebuild;
    ///
    /// assert_eq!(ForcedRebuild::parse(""), ForcedRebuild::None);
    /// assert_eq!(ForcedRebuild::parse(" all "), ForcedRebuild::All);
    /// let named = ForcedRebuild::parse("UserProjector, OrderList,");
    /// assert!(named.includes("UserProjector") && named.includes("OrderList"));
    /// assert!(!named.includes("Other"));
    /// ```
    pub fn parse(value: &str) -> Self {
        let names: BTreeSet<String> = value
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .collect();
        if names.is_empty() {
            ForcedRebuild::None
        } else if names.contains("all") {
            ForcedRebuild::All
        } else {
            ForcedRebuild::Named(names)
        }
    }

    /// Whether the projection called `name` is selected.
    pub fn includes(&self, name: &str) -> bool {
        match self {
            ForcedRebuild::None => false,
            ForcedRebuild::All => true,
            ForcedRebuild::Named(names) => names.contains(name),
        }
    }

    /// The selected names that are not in `registered`, sorted. Always empty
    /// for `None` and `All`.
    pub fn unknown<'a>(&self, registered: impl IntoIterator<Item = &'a str>) -> Vec<String> {
        let ForcedRebuild::Named(names) = self else {
            return Vec::new();
        };
        let registered: HashSet<&str> = registered.into_iter().collect();
        names
            .iter()
            .filter(|name| !registered.contains(name.as_str()))
            .cloned()
            .collect()
    }
}

/// Outcome of [`ProjectionEngine::sync_all`].
#[derive(Clone, Debug, Default)]
pub struct SyncReport {
    /// Projections fully rebuilt.
    pub rebuilt: Vec<String>,
    /// Events applied by catch-up.
    pub caught_up_events: usize,
    /// Projections or aggregates that could not be brought up to date. Their
    /// read model keeps its last committed state.
    pub failures: Vec<SyncFailure>,
}

/// One projection, or one aggregate of a projection, that failed to sync.
#[derive(Clone, Debug)]
pub struct SyncFailure {
    pub projection: String,
    /// `(aggregate_type, aggregate_id)`; `None` for the whole projection.
    pub aggregate: Option<(String, String)>,
    pub error: String,
}

enum RebuildOutcome {
    Rebuilt,
    /// The reset condition no longer held: another engine rebuilt it first.
    AlreadyBuilt,
}

enum RebuildError {
    /// Reading the events failed: the database is unusable.
    Read(ProjectionError),
    /// A projector or the commit failed; nothing was written.
    Apply(ProjectionError),
}

fn handle_failed(
    projection: &dyn Projection,
    event: &Event,
    error: impl std::fmt::Display,
) -> ProjectionError {
    ProjectionError::handle_failed(
        projection.name(),
        &event.event_type,
        event.event_id.to_string(),
        error.to_string(),
    )
}

/// How often a rebuild starts again because a person was erased while it ran.
const REBUILD_ATTEMPTS: usize = 3;

fn log_erased_meanwhile(projection: &str) {
    tracing::warn!(
        projection,
        "a person was erased while the projection was rebuilt; rebuilding it again without them"
    );
}

fn erased_meanwhile(projection: &str) -> ProjectionError {
    ProjectionError::rebuild_failed(
        projection,
        "people were erased while it ran, so its rows can still hold their personal fields; \
         rebuild it again",
    )
}

/// The projector version a write for an aggregate is checked against: its
/// checkpoint's, or, for an aggregate with no checkpoint yet, the
/// projection marker's (`None` when neither exists). A new row must not be
/// written at an older version than the projection was last rebuilt at.
async fn stored_version(
    tx: &ReadModelTransaction<'_>,
    projection: &str,
    checkpoint: Option<Checkpoint>,
) -> crate::read_model_store::ReadModelResult<Option<i64>> {
    if let Some(cp) = checkpoint {
        return Ok(Some(cp.version));
    }
    Ok(tx
        .checkpoint(&CheckpointKey::projection_marker(projection))
        .await?
        .map(|marker| marker.version))
}

/// What [`ProjectionEngine::process_with`] does with a `VersionAhead`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnVersionAhead {
    /// Return it (retrying delivery paths).
    Fail,
    /// Log it and go on with the other projections (in-process live path).
    Skip,
}

/// A projection name run by more than one engine over one database, or
/// registered twice by one aggregate. A projection's name is its checkpoint
/// identity: engines sharing one would share one marker and one set of
/// checkpoints, so one engine's rebuild would count as the other's and its
/// events would never be replayed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedProjectionName {
    /// The projection name.
    pub name: String,
    /// The aggregates that register it, in registration order (the same one
    /// twice for a name registered twice by one aggregate).
    pub aggregates: Vec<String>,
}

impl std::fmt::Display for SharedProjectionName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let registered_by = if self.aggregates.windows(2).all(|pair| pair[0] == pair[1]) {
            format!("twice by aggregate {}", self.aggregates[0])
        } else {
            format!("by aggregates {}", self.aggregates.join(" and "))
        };
        write!(
            f,
            "projection {} is registered {registered_by}; a projection's name is its \
             checkpoint identity, so each registration needs projectors with their own names",
            self.name
        )
    }
}

impl std::error::Error for SharedProjectionName {}

/// The first projection name in `registrations` (pairs of aggregate and
/// projection name, one per projection an aggregate's engine runs) that more
/// than one registration uses, if any. Every engine over one database must
/// run projections with their own names; `arc serve` and the FFI core
/// registry refuse a shared one.
pub fn find_shared_projection_name<'a>(
    registrations: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Option<SharedProjectionName> {
    let mut owners: Vec<(&str, Vec<&str>)> = Vec::new();
    for (aggregate, name) in registrations {
        match owners.iter_mut().find(|(owned, _)| *owned == name) {
            Some((_, aggregates)) => aggregates.push(aggregate),
            None => owners.push((name, vec![aggregate])),
        }
    }
    owners
        .into_iter()
        .find(|(_, aggregates)| aggregates.len() > 1)
        .map(|(name, aggregates)| SharedProjectionName {
            name: name.to_string(),
            aggregates: aggregates.into_iter().map(str::to_string).collect(),
        })
}

/// Group events by aggregate, keeping the order of first appearance.
fn group_by_aggregate(events: Vec<Event>) -> Vec<((String, String), Vec<Event>)> {
    let mut groups: Vec<((String, String), Vec<Event>)> = Vec::new();
    let mut index: HashMap<(String, String), usize> = HashMap::new();
    for event in events {
        let stream = (event.aggregate_type.clone(), event.aggregate_id.clone());
        match index.get(&stream) {
            Some(&at) => groups[at].1.push(event),
            None => {
                index.insert(stream.clone(), groups.len());
                groups.push((stream, vec![event]));
            }
        }
    }
    groups
}

// ---------------------------------------------------------------------------
// EventBus adapter — drive the engine from an in-process bus
// ---------------------------------------------------------------------------

/// Adapter that lets a [`ProjectionEngine`] subscribe to an
/// [`EventBus`](crate::event_bus::EventBus). Wraps the engine in an
/// [`EventHandler`] that routes every relevant event through
/// [`ProjectionEngine::process_live`], so a projection owned by a newer
/// projector version never fails a command whose events are already stored.
/// The engine stays accessible from outside
/// (e.g. for `rebuild_all`) via the same [`Arc`].
///
/// Lives in `arc-core` because the adapter needs nothing app-specific —
/// any aggregate's projector can be driven through it.
pub struct ProjectionEngineHandler {
    engine: Arc<ProjectionEngine>,
    handles: Vec<String>,
}

impl ProjectionEngineHandler {
    pub fn new(engine: Arc<ProjectionEngine>) -> Self {
        let handles = engine.all_handled_event_types();
        Self { engine, handles }
    }
}

#[async_trait]
impl EventHandler for ProjectionEngineHandler {
    fn handles(&self) -> Vec<String> {
        self.handles.clone()
    }

    async fn handle(&self, event: &Event) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.engine
            .process_live(event)
            .await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })
    }
}

// ===========================================================================
// Tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_store::{EventStore, EventStoreResult, VersionCheck};
    use crate::read_model_store::InMemoryReadModelStore;
    use std::sync::{Arc, Mutex};

    // -----------------------------------------------------------------------
    // Mock event store (unchanged — needed for ProjectionEngine)
    // -----------------------------------------------------------------------

    struct MockEventStore {
        events: Arc<Mutex<Vec<Event>>>,
    }

    impl MockEventStore {
        fn new() -> Self {
            Self {
                events: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn add_event(&self, event: Event) {
            self.events.lock().unwrap().push(event);
        }
    }

    #[async_trait]
    impl EventStore for MockEventStore {
        async fn append(
            &self,
            _aggregate_id: &str,
            _version_check: VersionCheck,
            events: Vec<Event>,
        ) -> EventStoreResult<()> {
            self.events.lock().unwrap().extend(events);
            Ok(())
        }

        async fn load(&self, aggregate_id: &str) -> EventStoreResult<Vec<Event>> {
            Ok(self
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.aggregate_id == aggregate_id)
                .cloned()
                .collect())
        }

        async fn load_from(
            &self,
            aggregate_id: &str,
            from_sequence: i64,
        ) -> EventStoreResult<Vec<Event>> {
            Ok(self
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.aggregate_id == aggregate_id && e.sequence >= from_sequence)
                .cloned()
                .collect())
        }

        async fn stream_all(&self, _from_position: i64) -> EventStoreResult<Vec<Event>> {
            Ok(self.events.lock().unwrap().clone())
        }

        async fn get_version(&self, aggregate_id: &str) -> EventStoreResult<i64> {
            Ok(self
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.aggregate_id == aggregate_id)
                .map(|e| e.sequence)
                .max()
                .unwrap_or(0))
        }
    }

    // -----------------------------------------------------------------------
    // Mock projector — stateless, writes to ReadModelStore
    // -----------------------------------------------------------------------

    struct MockProjector {
        name: String,
        handles_types: Vec<String>,
    }

    impl MockProjector {
        fn new(name: &str, handles: Vec<String>) -> Self {
            Self {
                name: name.to_string(),
                handles_types: handles,
            }
        }
    }

    #[async_trait]
    impl Projector for MockProjector {
        fn name(&self) -> &str {
            &self.name
        }

        fn handles(&self) -> Vec<String> {
            self.handles_types.clone()
        }

        async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
            use crate::read_model_store::Upsert;
            store
                .upsert(Upsert::new(
                    "test_table",
                    event.event_id.to_string(),
                    serde_json::json!({
                        "id": event.event_id.to_string(),
                        "event_type": event.event_type,
                        "version": event.sequence,
                    }),
                ))
                .await
                .map_err(|e| {
                    ProjectionError::handle_failed(
                        &self.name,
                        &event.event_type,
                        event.event_id.to_string(),
                        e.to_string(),
                    )
                })?;
            Ok(())
        }
    }

    // -----------------------------------------------------------------------
    // Helper to build a projection from mock projector + in-memory store
    // -----------------------------------------------------------------------

    fn make_projection(
        name: &str,
        handles: Vec<String>,
        store: Arc<InMemoryReadModelStore>,
    ) -> Box<ProjectionUnit> {
        Box::new(ProjectionUnit::new(
            Box::new(MockProjector::new(name, handles)),
            store,
            "test_table",
        ))
    }

    // -----------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_projection_engine_new() {
        let store = Box::new(MockEventStore::new());
        let engine = ProjectionEngine::new(store);
        assert_eq!(engine.projection_count(), 0);
    }

    #[tokio::test]
    async fn test_register_projection() {
        let store = Box::new(MockEventStore::new());
        let mut engine = ProjectionEngine::new(store);

        let rm_store = Arc::new(InMemoryReadModelStore::new());
        let projection = make_projection("Test", vec!["TestEvent".to_string()], rm_store);
        engine.register(projection);

        assert_eq!(engine.projection_count(), 1);
        assert_eq!(engine.projection_names(), vec!["Test"]);
    }

    #[tokio::test]
    async fn test_process_event() {
        let store = Box::new(MockEventStore::new());
        let mut engine = ProjectionEngine::new(store);

        let rm_store = Arc::new(InMemoryReadModelStore::new());
        let projection = make_projection("Test", vec!["UserCreated".to_string()], rm_store.clone());
        engine.register(projection);

        let event = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "user-1",
            sequence: 1,
            event_type: "UserCreated",
            payload: serde_json::json!({"name": "Alice"}),
        });

        engine.process(&event).await.unwrap();

        assert_eq!(rm_store.get_rows("test_table").len(), 1);
    }

    #[tokio::test]
    async fn test_projection_filtering() {
        let store = Box::new(MockEventStore::new());
        let mut engine = ProjectionEngine::new(store);

        let rm_store = Arc::new(InMemoryReadModelStore::new());
        let projection = make_projection("Test", vec!["UserCreated".to_string()], rm_store.clone());
        engine.register(projection);

        // Event that should be handled
        let event1 = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "user-1",
            sequence: 1,
            event_type: "UserCreated",
            payload: serde_json::json!({}),
        });
        engine.process(&event1).await.unwrap();

        // Event that should be filtered out
        let event2 = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "user-1",
            sequence: 2,
            event_type: "UserDeleted",
            payload: serde_json::json!({}),
        });
        engine.process(&event2).await.unwrap();

        assert_eq!(rm_store.get_rows("test_table").len(), 1);
    }

    #[tokio::test]
    async fn test_rebuild_all() {
        let event_store = MockEventStore::new();

        event_store.add_event(Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "user-1",
            sequence: 1,
            event_type: "UserCreated",
            payload: serde_json::json!({}),
        }));
        event_store.add_event(Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "user-2",
            sequence: 1,
            event_type: "UserCreated",
            payload: serde_json::json!({}),
        }));

        let mut engine = ProjectionEngine::new(Box::new(event_store));

        let rm_store = Arc::new(InMemoryReadModelStore::new());
        let projection = make_projection("Test", vec!["UserCreated".to_string()], rm_store.clone());
        engine.register(projection);

        engine.rebuild_all().await.unwrap();

        assert_eq!(rm_store.get_rows("test_table").len(), 2);
    }

    #[tokio::test]
    async fn test_multiple_projections() {
        let store = Box::new(MockEventStore::new());
        let mut engine = ProjectionEngine::new(store);

        let rm_store1 = Arc::new(InMemoryReadModelStore::new());
        let rm_store2 = Arc::new(InMemoryReadModelStore::new());

        let proj1 = make_projection(
            "Projection1",
            vec!["UserCreated".to_string()],
            rm_store1.clone(),
        );
        let proj2 = make_projection(
            "Projection2",
            vec!["UserCreated".to_string(), "UserDeleted".to_string()],
            rm_store2.clone(),
        );

        engine.register(proj1);
        engine.register(proj2);

        let event = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "user-1",
            sequence: 1,
            event_type: "UserCreated",
            payload: serde_json::json!({}),
        });
        engine.process(&event).await.unwrap();

        assert_eq!(rm_store1.get_rows("test_table").len(), 1);
        assert_eq!(rm_store2.get_rows("test_table").len(), 1);
    }

    #[tokio::test]
    async fn test_process_batch() {
        let store = Box::new(MockEventStore::new());
        let mut engine = ProjectionEngine::new(store);

        let rm_store = Arc::new(InMemoryReadModelStore::new());
        let projection = make_projection("Test", vec!["UserCreated".to_string()], rm_store.clone());
        engine.register(projection);

        let events = vec![
            Event::new(NewEvent {
                aggregate_type: "User",
                aggregate_id: "user-1",
                sequence: 1,
                event_type: "UserCreated",
                payload: serde_json::json!({}),
            }),
            Event::new(NewEvent {
                aggregate_type: "User",
                aggregate_id: "user-2",
                sequence: 1,
                event_type: "UserCreated",
                payload: serde_json::json!({}),
            }),
            Event::new(NewEvent {
                aggregate_type: "User",
                aggregate_id: "user-3",
                sequence: 1,
                event_type: "UserCreated",
                payload: serde_json::json!({}),
            }),
        ];

        engine.process_batch(events).await.unwrap();

        assert_eq!(rm_store.get_rows("test_table").len(), 3);
    }

    #[tokio::test]
    async fn test_projector_init_default() {
        let projector = MockProjector::new("Test", vec![]);
        let store = InMemoryReadModelStore::new();
        // Default init() should succeed (no-op)
        projector.init(&store).await.unwrap();
    }

    #[tokio::test]
    async fn test_register_projector_convenience() {
        let event_store = Box::new(MockEventStore::new());
        let mut engine = ProjectionEngine::new(event_store);

        let rm_store: Arc<dyn ReadModelStore> = Arc::new(InMemoryReadModelStore::new());
        engine.register_projector(
            Box::new(MockProjector::new("Convenient", vec!["X".to_string()])),
            rm_store,
            "my_table",
        );

        assert_eq!(engine.projection_count(), 1);
        assert_eq!(engine.projection_names(), vec!["Convenient"]);
    }

    // -----------------------------------------------------------------------
    // Checkpoints (ADR 0006)
    // -----------------------------------------------------------------------

    use crate::read_model_store::{Checkpoint, CheckpointKey, Upsert};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counting {
        version: i64,
        applied: Arc<AtomicUsize>,
        fail_on: Option<&'static str>,
    }

    #[async_trait]
    impl Projector for Counting {
        fn name(&self) -> &str {
            "Counting"
        }
        fn handles(&self) -> Vec<String> {
            vec!["Created".into(), "Renamed".into()]
        }
        fn version(&self) -> i64 {
            self.version
        }
        async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
            if self.fail_on == Some(event.aggregate_id.as_str()) {
                return Err(ProjectionError::other("projector failed"));
            }
            self.applied.fetch_add(1, Ordering::SeqCst);
            store
                .upsert(Upsert::new(
                    "counted",
                    &event.aggregate_id,
                    serde_json::json!({"id": event.aggregate_id, "version": event.sequence, "type": event.event_type}),
                ))
                .await
                .map_err(|e| ProjectionError::other(e.to_string()))
        }
    }

    fn event(id: &str, sequence: i64, event_type: &str) -> Event {
        Event::new(NewEvent {
            aggregate_type: "Item",
            aggregate_id: id,
            sequence,
            event_type,
            payload: serde_json::json!({}),
        })
    }

    fn checkpoint_key(id: &str) -> CheckpointKey {
        CheckpointKey::new("Counting", "Item", id)
    }

    struct Fixture {
        events: Arc<Mutex<Vec<Event>>>,
        store: Arc<InMemoryReadModelStore>,
        applied: Arc<AtomicUsize>,
    }

    impl Fixture {
        fn new(events: Vec<Event>) -> Self {
            Self {
                events: Arc::new(Mutex::new(events)),
                store: Arc::new(InMemoryReadModelStore::new()),
                applied: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn engine(&self, version: i64, fail_on: Option<&'static str>) -> ProjectionEngine {
            let mut engine = ProjectionEngine::new(Box::new(MockEventStore {
                events: self.events.clone(),
            }));
            engine.register_projector(
                Box::new(Counting {
                    version,
                    applied: self.applied.clone(),
                    fail_on,
                }),
                self.store.clone(),
                "counted",
            );
            engine
        }

        fn applied(&self) -> usize {
            self.applied.load(Ordering::SeqCst)
        }
    }

    #[tokio::test]
    async fn refusing_engine_changes_no_read_model_until_it_syncs_as_the_writer() {
        let fixture = Fixture::new(vec![event("a", 1, "Created")]);
        let refuse = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let check = refuse.clone();
        let engine = fixture
            .engine(1, None)
            .with_delivery_refusal(move || check.load(Ordering::SeqCst));
        let first = event("a", 1, "Created");
        for (method, outcome) in [
            ("process", engine.process(&first).await),
            ("process_live", engine.process_live(&first).await),
            (
                "process_batch",
                engine.process_batch(vec![first.clone()]).await,
            ),
            ("sync_all", engine.sync_all().await.map(drop)),
            ("catch_up_all", engine.catch_up_all().await.map(drop)),
            ("rebuild_all", engine.rebuild_all().await),
            (
                "rebuild_projection",
                engine.rebuild_projection("Counting").await,
            ),
        ] {
            let error = outcome.expect_err(method).to_string();
            assert!(error.contains(DELIVERY_REFUSED), "{method}: {error}");
        }
        assert!(matches!(
            engine.process_external_delivery(&first).await,
            Err(ExternalProjectionError::EventStore(_))
        ));
        assert_eq!(fixture.applied(), 0);
        assert!(fixture.store.checkpoints_of("Counting").is_empty());

        let report = engine
            .sync_while_refusing(&ForcedRebuild::None)
            .await
            .unwrap();
        assert_eq!(report.rebuilt, ["Counting"]);
        assert_eq!(fixture.applied(), 1);
        assert!(engine.rebuild_all().await.is_err());
        refuse.store(false, Ordering::SeqCst);
        engine.rebuild_all().await.unwrap();
    }

    #[tokio::test]
    async fn sync_rebuilds_once_then_catches_up_only_new_events() {
        let fixture = Fixture::new(vec![
            event("a", 1, "Created"),
            event("a", 2, "Ignored"),
            event("b", 1, "Created"),
            event("a", 3, "Renamed"),
        ]);
        let engine = fixture.engine(1, None);
        let report = engine.sync_all().await.unwrap();
        assert_eq!(report.rebuilt, ["Counting"]);
        assert!(report.failures.is_empty());
        assert_eq!(fixture.applied(), 3);
        assert_eq!(
            fixture.store.checkpoints_of("Counting"),
            vec![
                (
                    checkpoint_key("a"),
                    Checkpoint {
                        version: 1,
                        last_sequence: 3
                    }
                ),
                (
                    checkpoint_key("b"),
                    Checkpoint {
                        version: 1,
                        last_sequence: 1
                    }
                ),
            ]
        );

        let report = engine.sync_all().await.unwrap();
        assert!(report.rebuilt.is_empty());
        assert_eq!((report.caught_up_events, fixture.applied()), (0, 3));

        fixture
            .events
            .lock()
            .unwrap()
            .push(event("b", 2, "Renamed"));
        let report = engine.sync_all().await.unwrap();
        assert_eq!((report.caught_up_events, fixture.applied()), (1, 4));
        assert_eq!(
            fixture
                .store
                .checkpoint(&checkpoint_key("b"))
                .await
                .unwrap(),
            Some(Checkpoint {
                version: 1,
                last_sequence: 2
            })
        );
    }

    #[tokio::test]
    async fn a_projector_version_bump_rebuilds_exactly_once() {
        let fixture = Fixture::new(vec![event("a", 1, "Created")]);
        fixture.engine(1, None).sync_all().await.unwrap();
        let bumped = fixture.engine(2, None);
        assert_eq!(bumped.sync_all().await.unwrap().rebuilt, ["Counting"]);
        assert!(bumped.sync_all().await.unwrap().rebuilt.is_empty());
        assert_eq!(fixture.applied(), 2);
        assert_eq!(
            fixture.store.checkpoint_versions("Counting").await.unwrap(),
            Some((2, 2))
        );
    }

    #[tokio::test]
    async fn process_skips_duplicates_and_fills_gaps_from_the_event_store() {
        let fixture = Fixture::new(vec![
            event("a", 1, "Created"),
            event("a", 2, "Renamed"),
            event("a", 3, "Ignored"),
            event("a", 4, "Renamed"),
            event("a", 5, "Renamed"),
        ]);
        let engine = fixture.engine(1, None);
        engine.process(&event("a", 1, "Created")).await.unwrap();
        engine.process(&event("a", 1, "Created")).await.unwrap();
        assert_eq!(fixture.applied(), 1, "a redelivery is not applied");

        // Checkpoint at 1; sequence 5 first applies 2 and 4, skipping 3.
        engine.process(&event("a", 5, "Renamed")).await.unwrap();
        assert_eq!(fixture.applied(), 4);
        assert_eq!(
            fixture
                .store
                .checkpoint(&checkpoint_key("a"))
                .await
                .unwrap(),
            Some(Checkpoint {
                version: 1,
                last_sequence: 5
            })
        );
        engine.process(&event("a", 4, "Renamed")).await.unwrap();
        assert_eq!(fixture.applied(), 4);
    }

    #[tokio::test]
    async fn unhandled_events_never_create_or_move_checkpoints() {
        let fixture = Fixture::new(vec![event("a", 1, "Ignored")]);
        let engine = fixture.engine(1, None);
        engine.process(&event("a", 1, "Ignored")).await.unwrap();
        engine.sync_all().await.unwrap();
        assert!(fixture.store.checkpoints_of("Counting").is_empty());
    }

    #[tokio::test]
    async fn a_newer_checkpoint_version_is_refused_and_writes_nothing() {
        let fixture = Fixture::new(vec![event("a", 1, "Created"), event("a", 2, "Renamed")]);
        fixture.store.set_checkpoint(
            checkpoint_key("a"),
            Checkpoint {
                version: 2,
                last_sequence: 1,
            },
        );
        let engine = fixture.engine(1, None);
        let error = engine.process(&event("a", 2, "Renamed")).await.unwrap_err();
        assert!(matches!(
            error,
            ProjectionError::VersionAhead {
                stored: 2,
                current: 1,
                ..
            }
        ));
        assert_eq!(fixture.applied(), 0);
        assert!(fixture.store.list("counted").await.unwrap().is_empty());
    }

    /// Collects formatted log lines for one test (current-thread runtime).
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Logs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Logs {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    #[tokio::test]
    async fn the_in_process_handler_skips_a_newer_projection_with_a_warning() {
        let fixture = Fixture::new(vec![event("a", 1, "Created"), event("a", 2, "Renamed")]);
        fixture.store.set_checkpoint(
            checkpoint_key("a"),
            Checkpoint {
                version: 2,
                last_sequence: 1,
            },
        );
        let mut engine = fixture.engine(1, None);
        let second = Arc::new(InMemoryReadModelStore::new());
        engine.register(make_projection(
            "Second",
            vec!["Renamed".into()],
            second.clone(),
        ));
        let handler = ProjectionEngineHandler::new(Arc::new(engine));

        let logs = Logs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish();
        // With only one subscriber alive, tracing can remember from a parallel test that has none
        // that nobody wants this warning. A second one turns that shortcut off.
        let _second = tracing::Dispatch::new(tracing_subscriber::registry());
        let result = {
            let _guard = tracing::subscriber::set_default(subscriber);
            handler.handle(&event("a", 2, "Renamed")).await
        };

        result.expect("the in-process path must not fail the command");
        assert_eq!(fixture.applied(), 0, "the newer projection is skipped");
        assert!(fixture.store.list("counted").await.unwrap().is_empty());
        assert_eq!(
            fixture.store.checkpoints_of("Counting"),
            vec![(
                checkpoint_key("a"),
                Checkpoint {
                    version: 2,
                    last_sequence: 1,
                }
            )],
            "its checkpoint is unchanged"
        );
        assert_eq!(
            second.list("test_table").await.unwrap().len(),
            1,
            "the other projections still get the event"
        );
        let text = logs.text();
        assert!(text.contains("WARN"), "{text}");
        for needle in [
            "projection=Counting",
            "aggregate_type=Item",
            "aggregate_id=a",
            "sequence=2",
            "stored_version=2",
            "projector_version=1",
        ] {
            assert!(text.contains(needle), "missing {needle}: {text}");
        }
    }

    #[tokio::test]
    async fn a_failing_aggregate_is_reported_and_the_others_catch_up() {
        let fixture = Fixture::new(vec![event("a", 1, "Created"), event("b", 1, "Created")]);
        fixture.engine(1, None).sync_all().await.unwrap();
        fixture
            .events
            .lock()
            .unwrap()
            .extend([event("a", 2, "Renamed"), event("b", 2, "Renamed")]);
        let report = fixture.engine(1, Some("a")).sync_all().await.unwrap();
        assert_eq!(report.caught_up_events, 1);
        assert_eq!(report.failures.len(), 1);
        assert_eq!(
            report.failures[0].aggregate,
            Some(("Item".to_string(), "a".to_string()))
        );
        assert_eq!(
            fixture
                .store
                .checkpoint(&checkpoint_key("a"))
                .await
                .unwrap(),
            Some(Checkpoint {
                version: 1,
                last_sequence: 1
            })
        );
    }

    #[tokio::test]
    async fn a_failed_rebuild_keeps_the_previous_rows_and_checkpoints() {
        let fixture = Fixture::new(vec![event("a", 1, "Created"), event("b", 1, "Created")]);
        fixture.engine(1, None).sync_all().await.unwrap();
        let report = fixture.engine(2, Some("b")).sync_all().await.unwrap();
        assert!(report.rebuilt.is_empty());
        assert_eq!(report.failures.len(), 1);
        assert_eq!(fixture.store.list("counted").await.unwrap().len(), 2);
        assert_eq!(
            fixture.store.checkpoint_versions("Counting").await.unwrap(),
            Some((1, 1))
        );
        assert!(fixture.engine(1, None).rebuild_all().await.is_ok());
    }

    #[tokio::test]
    async fn duplicate_projection_names_fail_before_any_write() {
        let fixture = Fixture::new(vec![event("a", 1, "Created")]);
        let mut engine = fixture.engine(1, None);
        engine.register_projector(
            Box::new(Counting {
                version: 1,
                applied: fixture.applied.clone(),
                fail_on: None,
            }),
            fixture.store.clone(),
            "counted",
        );
        assert!(engine.sync_all().await.is_err());
        assert_eq!(fixture.applied(), 0);
        assert!(fixture.store.checkpoints_of("Counting").is_empty());
    }

    #[tokio::test]
    async fn custom_projections_keep_clear_and_replay() {
        struct Custom(Arc<AtomicUsize>, Arc<AtomicUsize>);
        #[async_trait]
        impl Projection for Custom {
            fn name(&self) -> &str {
                "Custom"
            }
            fn handles(&self) -> Vec<String> {
                vec!["Created".into()]
            }
            async fn handle(&self, _: &Event) -> ProjectionResult<()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn clear(&self) -> ProjectionResult<()> {
                self.1.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
        let (handled, cleared) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let mut engine = ProjectionEngine::new(Box::new(MockEventStore::new()));
        engine.register(Box::new(Custom(handled.clone(), cleared.clone())));
        engine.process(&event("a", 1, "Created")).await.unwrap();
        engine.process(&event("a", 1, "Created")).await.unwrap();
        assert_eq!(handled.load(Ordering::SeqCst), 2);
        engine.sync_all().await.unwrap();
        assert_eq!(cleared.load(Ordering::SeqCst), 1);
    }

    /// An older (version 1) instance skips a live event because a newer
    /// projector (version 2) owns the projection. The catch-up pass of the
    /// up-to-date engine applies it without a restart; the older engine's
    /// own pass leaves the projection alone.
    #[tokio::test]
    async fn the_catch_up_pass_applies_an_event_an_older_engine_skipped() {
        let fixture = Fixture::new(vec![event("a", 1, "Created")]);
        let newer = fixture.engine(2, None);
        newer.sync_all().await.unwrap();
        assert_eq!(fixture.applied(), 1);

        fixture
            .events
            .lock()
            .unwrap()
            .push(event("a", 2, "Renamed"));
        let older = fixture.engine(1, None);
        older
            .process_live(&event("a", 2, "Renamed"))
            .await
            .expect("the live path skips a newer projection");
        assert_eq!(fixture.applied(), 1, "the older engine wrote nothing");

        let report = older.catch_up_all().await.unwrap();
        assert_eq!(report.caught_up_events, 0);
        assert_eq!(report.failures.len(), 1);
        assert!(
            report.failures[0].error.contains("version 2"),
            "{:?}",
            report.failures
        );
        assert_eq!(fixture.applied(), 1);

        let report = newer.catch_up_all().await.unwrap();
        assert_eq!(report.caught_up_events, 1);
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        assert!(report.rebuilt.is_empty());
        assert_eq!(fixture.applied(), 2);
        assert_eq!(
            fixture
                .store
                .checkpoint(&checkpoint_key("a"))
                .await
                .unwrap(),
            Some(Checkpoint {
                version: 2,
                last_sequence: 2
            })
        );

        let report = newer.catch_up_all().await.unwrap();
        assert_eq!(report.caught_up_events, 0, "nothing is applied twice");
        assert_eq!(fixture.applied(), 2);
    }

    /// The pass only catches up: a version bump is not rebuilt there (that
    /// is the next start's job), and a failing aggregate is retried by the
    /// next pass.
    #[tokio::test]
    async fn the_catch_up_pass_never_rebuilds_and_retries_failures() {
        let fixture = Fixture::new(vec![event("a", 1, "Created"), event("b", 1, "Created")]);
        fixture.engine(1, None).sync_all().await.unwrap();
        fixture
            .events
            .lock()
            .unwrap()
            .extend([event("a", 2, "Renamed"), event("b", 2, "Renamed")]);

        let report = fixture.engine(2, None).catch_up_all().await.unwrap();
        assert!(report.rebuilt.is_empty());
        assert_eq!(report.caught_up_events, 2);
        assert_eq!(
            fixture
                .store
                .projection_checkpoints("Counting")
                .await
                .unwrap()
                .built,
            Some(1),
            "the marker stays at the version it was built at"
        );

        fixture
            .events
            .lock()
            .unwrap()
            .extend([event("a", 3, "Renamed"), event("b", 3, "Renamed")]);
        let failing = fixture.engine(1, Some("a"));
        let report = failing.catch_up_all().await.unwrap();
        assert_eq!(report.caught_up_events, 1);
        assert_eq!(report.failures.len(), 1);
        let report = fixture.engine(1, None).catch_up_all().await.unwrap();
        assert_eq!(report.caught_up_events, 1, "the next pass applies it");
        assert!(report.failures.is_empty(), "{:?}", report.failures);
    }

    struct Initializing {
        inits: Arc<AtomicUsize>,
        fail_inits: Arc<AtomicUsize>,
        applied_before_init: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Projector for Initializing {
        fn name(&self) -> &str {
            "Initializing"
        }
        fn handles(&self) -> Vec<String> {
            vec!["Created".into()]
        }
        async fn init(&self, _store: &dyn ReadModelStore) -> ProjectionResult<()> {
            if self.fail_inits.load(Ordering::SeqCst) > 0 {
                self.fail_inits.fetch_sub(1, Ordering::SeqCst);
                return Err(ProjectionError::other("schema unavailable"));
            }
            self.inits.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
            if self.inits.load(Ordering::SeqCst) == 0 {
                self.applied_before_init.fetch_add(1, Ordering::SeqCst);
            }
            store
                .upsert(Upsert::new(
                    "initialized",
                    &event.aggregate_id,
                    serde_json::json!({ "id": event.aggregate_id.clone() }),
                ))
                .await
                .map_err(|e| ProjectionError::other(e.to_string()))
        }
    }

    struct InitFixture {
        events: Arc<Mutex<Vec<Event>>>,
        store: Arc<InMemoryReadModelStore>,
        inits: Arc<AtomicUsize>,
        fail_inits: Arc<AtomicUsize>,
        applied_before_init: Arc<AtomicUsize>,
    }

    impl InitFixture {
        fn new() -> Self {
            Self {
                events: Arc::new(Mutex::new(vec![event("a", 1, "Created")])),
                store: Arc::new(InMemoryReadModelStore::new()),
                inits: Arc::default(),
                fail_inits: Arc::default(),
                applied_before_init: Arc::default(),
            }
        }

        fn engine(&self) -> ProjectionEngine {
            let mut engine = ProjectionEngine::new(Box::new(MockEventStore {
                events: self.events.clone(),
            }));
            engine.register_projector(
                Box::new(Initializing {
                    inits: self.inits.clone(),
                    fail_inits: self.fail_inits.clone(),
                    applied_before_init: self.applied_before_init.clone(),
                }),
                self.store.clone(),
                "initialized",
            );
            engine
        }
    }

    /// `Projector::init` runs once per engine, before the projection's first
    /// use, whichever entry point comes first.
    #[tokio::test]
    async fn init_runs_once_per_engine_before_the_first_use() {
        let fixture = InitFixture::new();
        let engine = fixture.engine();
        assert_eq!(
            fixture.inits.load(Ordering::SeqCst),
            0,
            "not at registration"
        );
        engine.process(&event("b", 1, "Created")).await.unwrap();
        assert_eq!(fixture.inits.load(Ordering::SeqCst), 1);
        engine.sync_all().await.unwrap();
        engine.catch_up_all().await.unwrap();
        engine.rebuild_all().await.unwrap();
        engine.rebuild_projection("Initializing").await.unwrap();
        engine
            .process_live(&event("c", 1, "Created"))
            .await
            .unwrap();
        assert_eq!(fixture.inits.load(Ordering::SeqCst), 1, "once per engine");

        for first_use in ["sync", "catch_up", "rebuild_all", "rebuild_projection"] {
            let before = fixture.inits.load(Ordering::SeqCst);
            let engine = fixture.engine();
            match first_use {
                "sync" => drop(engine.sync_all().await.unwrap()),
                "catch_up" => drop(engine.catch_up_all().await.unwrap()),
                "rebuild_all" => engine.rebuild_all().await.unwrap(),
                _ => engine.rebuild_projection("Initializing").await.unwrap(),
            }
            assert_eq!(
                fixture.inits.load(Ordering::SeqCst),
                before + 1,
                "{first_use} initializes a new engine"
            );
        }
        assert_eq!(fixture.applied_before_init.load(Ordering::SeqCst), 0);
    }

    /// A failing `init` fails the call before anything is applied, and the
    /// next call tries it again.
    #[tokio::test]
    async fn a_failed_init_fails_the_call_and_is_retried() {
        let fixture = InitFixture::new();
        fixture.fail_inits.store(1, Ordering::SeqCst);
        let engine = fixture.engine();
        let error = engine.sync_all().await.unwrap_err();
        assert!(
            matches!(&error, ProjectionError::InitFailed { name, .. } if name == "Initializing"),
            "{error}"
        );
        assert!(fixture.store.list("initialized").await.unwrap().is_empty());
        assert!(fixture.store.checkpoints_of("Initializing").is_empty());

        engine.sync_all().await.unwrap();
        assert_eq!(fixture.inits.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.store.list("initialized").await.unwrap().len(), 1);
        assert_eq!(fixture.applied_before_init.load(Ordering::SeqCst), 0);
    }
}
