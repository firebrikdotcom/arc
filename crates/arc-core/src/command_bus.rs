//! # Command Bus Module
//!
//! Coordinates command handling through aggregates with event persistence and publishing.
//!
//! ## Flow
//!
//! 1. Load events from `EventStore` for the target aggregate
//! 2. Reconstruct aggregate state via `Aggregate::from_events()`
//! 3. Handle command through `Aggregate::handle()` to produce new events
//!    (events leave `handle()` with `audit = AuditMetadata::pending()`)
//!    and take their forgettable fields out (see [`personal`](crate::personal))
//! 4. **Stamp** each event with a fully-validated [`AuditMetadata`] derived from
//!    the request-scoped [`CommandContext`] and canonicalize the millisecond
//!    event timestamp to the whole-second precision persisted by event stores
//! 5. Fold the new events onto the aggregate and serialize a snapshot
//!    (`{"revision": R, "state": ..}`, see [`SnapshotEnvelope`])
//! 6. Append events and snapshot in one [`AppendRequest`] with an optimistic
//!    concurrency check; the store re-validates audit (defense-in-depth) and,
//!    where supported (SQLite), commits the snapshot in the same transaction
//! 7. Publish events to `EventBus` for projections and side effects
//!
//! Loading prefers the latest snapshot plus the event tail after it. A missing,
//! unreadable, revision-mismatched, or undecodable snapshot falls back to a full
//! replay, and that command's append rewrites the snapshot.
//!
//! ## Audit invariant
//!
//! Every persisted event carries [`AuditMetadata`] (HIPAA §164.312(b)).
//! `dispatch` requires a [`CommandContext`] argument; production code cannot
//! omit it. Internal jobs use [`CommandContext::system`].

use crate::aggregate::{Aggregate, Command};
use crate::audit::{AuditError, AuditMetadata, SYSTEM_ACTOR};
use crate::delivery::{Delivery, Job, Lane, Ticket};
use crate::event::Event;
#[cfg(test)]
use crate::event::NewEvent;
use crate::event_bus::{EventBus, EventBusError};
use crate::event_store::{AppendRequest, EventStore, EventStoreError, VersionCheck};
use crate::personal::{split_for, ErasureReport, PersonalRecord};
use crate::publication::PublicationError;
use crate::retry::RetryPolicy;
use crate::snapshot::{Snapshot, SnapshotEnvelope};
use async_trait::async_trait;
use std::marker::PhantomData;
use std::sync::Arc;
use thiserror::Error;
use uuid::Uuid;

/// Request-scoped context for command dispatch.
///
/// Constructed once per HTTP request (or by [`CommandContext::system`] for
/// internal jobs). Carries the data needed to build [`AuditMetadata`] for every
/// event the command produces.
#[derive(Debug, Clone)]
pub struct CommandContext {
    /// Required. Aggregate UUID, `"system"`, `"anonymous"`, or
    /// `"legacy-pre-hipaa"`. Must be non-empty.
    pub actor_id: String,

    /// Optional session id (paired with HIPAA-4 server-side session store).
    pub session_id: Option<String>,

    /// Source IP. `None` for system jobs.
    pub source_ip: Option<String>,

    /// `User-Agent` header.
    pub user_agent: Option<String>,

    /// Required. Groups every event from one logical request together.
    pub correlation_id: Uuid,

    /// Optional event id that triggered this command (saga / projection follow-up).
    pub causation_id: Option<Uuid>,
}

impl CommandContext {
    /// Convenience for an authenticated HTTP request. Synthesizes
    /// `correlation_id` if not supplied by the caller.
    pub fn for_actor(actor_id: impl Into<String>) -> Self {
        Self {
            actor_id: actor_id.into(),
            session_id: None,
            source_ip: None,
            user_agent: None,
            correlation_id: Uuid::new_v4(),
            causation_id: None,
        }
    }

    /// System-internal context (cron, seeders, migrations).
    pub fn system() -> Self {
        Self::for_actor(SYSTEM_ACTOR)
    }

    /// Build a context whose causation chains from a triggering event. Inherit
    /// the upstream `correlation_id` so the saga is traceable end-to-end.
    pub fn caused_by(actor_id: impl Into<String>, triggering: &Event) -> Self {
        Self {
            actor_id: actor_id.into(),
            session_id: None,
            source_ip: None,
            user_agent: None,
            correlation_id: triggering.audit.correlation_id,
            causation_id: Some(triggering.event_id),
        }
    }

    /// Convert into the [`AuditMetadata`] that will stamp produced events.
    /// Sets `timestamp_utc_us = now`. Validates before returning.
    pub fn to_audit(&self) -> Result<AuditMetadata, AuditError> {
        let m = AuditMetadata {
            actor_id: self.actor_id.clone(),
            actor_session_id: self.session_id.clone(),
            source_ip: self.source_ip.clone(),
            user_agent: self.user_agent.clone(),
            timestamp_utc_us: crate::audit::now_us(),
            causation_id: self.causation_id,
            correlation_id: self.correlation_id,
        };
        m.validate()?;
        Ok(m)
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl Default for CommandContext {
    fn default() -> Self {
        Self::for_actor("test")
    }
}

/// Errors that can occur during command bus operations.
///
/// Non-exhaustive: a `match` outside this crate needs a wildcard arm (`_ => ..`), so that a new
/// variant in a later release does not break it.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CommandBusError {
    #[error("Failed to load aggregate '{aggregate_id}': {source}")]
    LoadFailed {
        aggregate_id: String,
        #[source]
        source: EventStoreError,
    },

    #[error("Command handling failed for aggregate '{aggregate_id}': {message}")]
    HandleFailed {
        aggregate_id: String,
        message: String,
    },

    #[error("Failed to append events for aggregate '{aggregate_id}': {source}")]
    AppendFailed {
        aggregate_id: String,
        #[source]
        source: EventStoreError,
    },

    #[error("Failed to publish events for aggregate '{aggregate_id}': {source}")]
    PublishFailed {
        aggregate_id: String,
        #[source]
        source: EventBusError,
    },

    /// Only from [`CommandBus::transaction`]: the transaction **is saved**, every command of
    /// it, and delivering the events of `aggregate_id` failed (the first such failure; later
    /// deliveries still ran). Unlike a [`PublishFailed`](Self::PublishFailed) that the
    /// transaction's closure passed on, it says that the transaction committed.
    #[error("the transaction is saved, but delivering the events of aggregate '{aggregate_id}' failed: {source}")]
    CommittedDeliveryFailed {
        aggregate_id: String,
        #[source]
        source: EventBusError,
    },

    #[error("Audit metadata validation failed for aggregate '{aggregate_id}': {source}")]
    InvalidAudit {
        aggregate_id: String,
        #[source]
        source: AuditError,
    },

    /// The bus refuses writes now ([`CommandBus::with_write_refusal`]). The command was not
    /// handled and nothing was saved.
    #[error("writes are refused by this server at the moment; nothing was saved")]
    WritesRefused,

    #[error("Command bus error: {message}")]
    Other { message: String },
}

impl CommandBusError {
    pub fn handle_failed(aggregate_id: impl Into<String>, message: impl Into<String>) -> Self {
        CommandBusError::HandleFailed {
            aggregate_id: aggregate_id.into(),
            message: message.into(),
        }
    }

    pub fn other(message: impl Into<String>) -> Self {
        CommandBusError::Other {
            message: message.into(),
        }
    }

    /// The same error again, for a transaction that both returns it to its closure and keeps
    /// it (`std::io::Error` cannot be cloned).
    pub(crate) fn replica(&self) -> Self {
        match self {
            Self::LoadFailed {
                aggregate_id,
                source,
            } => Self::LoadFailed {
                aggregate_id: aggregate_id.clone(),
                source: source.replica(),
            },
            Self::HandleFailed {
                aggregate_id,
                message,
            } => Self::handle_failed(aggregate_id, message),
            Self::AppendFailed {
                aggregate_id,
                source,
            } => Self::AppendFailed {
                aggregate_id: aggregate_id.clone(),
                source: source.replica(),
            },
            Self::PublishFailed {
                aggregate_id,
                source,
            } => Self::PublishFailed {
                aggregate_id: aggregate_id.clone(),
                source: source.clone(),
            },
            Self::CommittedDeliveryFailed {
                aggregate_id,
                source,
            } => Self::CommittedDeliveryFailed {
                aggregate_id: aggregate_id.clone(),
                source: source.clone(),
            },
            Self::InvalidAudit {
                aggregate_id,
                source,
            } => Self::InvalidAudit {
                aggregate_id: aggregate_id.clone(),
                source: source.clone(),
            },
            Self::WritesRefused => Self::WritesRefused,
            Self::Other { message } => Self::other(message),
        }
    }

    /// Whether this server refuses writes at the moment, so that nothing was saved: the command
    /// bus said so ([`WritesRefused`](Self::WritesRefused)), or the event store
    /// ([`EventStoreError::WritesRefused`], from a write guard). It is not transient: the command
    /// is not retried. Another server, or this one later, can accept it.
    #[must_use]
    pub fn is_writes_refused(&self) -> bool {
        matches!(
            self,
            CommandBusError::WritesRefused
                | CommandBusError::AppendFailed {
                    source: EventStoreError::WritesRefused,
                    ..
                }
        )
    }

    /// Whether the command failed only because the database lost a race (a transient store
    /// error while loading or appending), so dispatching it again can succeed. A
    /// [`EventStoreError::ConcurrencyConflict`] is never transient.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            CommandBusError::LoadFailed { source, .. }
            | CommandBusError::AppendFailed { source, .. } => source.is_transient(),
            _ => false,
        }
    }

    /// Whether the events may be saved although the command failed: the commit was sent and its
    /// answer was lost ([`EventStoreError::CommitUnknown`]). The command is not retried. Before
    /// you send it again, make sure that its events have fixed ids (see "Safe retries" in
    /// `docs/command-bus.md`).
    #[must_use]
    pub fn is_commit_unknown(&self) -> bool {
        matches!(self, CommandBusError::AppendFailed { source, .. } if source.is_commit_unknown())
    }
}

pub type CommandBusResult<T> = Result<T, CommandBusError>;

/// Controls how [`CommandBus`] maintains snapshots on the command/write path.
///
/// The default, `EveryNEvents(5)`, writes a snapshot once at least five events
/// have accumulated since the last snapshot. The event log stays the immutable source of truth in every
/// mode — a snapshot only short-circuits the rehydrate read, so the policy never
/// changes command results, only the cost of loading a long-lived aggregate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotPolicy {
    /// No snapshot reads or writes; full replay on every dispatch.
    Disabled,
    /// Snapshot once at least this many events accumulated since the snapshot
    /// the command loaded from (values below 1 behave as 1), and rehydrate
    /// from snapshot + event tail.
    EveryNEvents(i64),
}

impl Default for SnapshotPolicy {
    fn default() -> Self {
        SnapshotPolicy::EveryNEvents(5)
    }
}

/// Command bus for dispatching commands to aggregates.
///
/// After the append commits, events reach up to two event buses:
///
/// 1. the optional [before-response bus](Self::with_before_response), always inline before
///    `dispatch` returns (projections whose read models the response renders);
/// 2. the main bus, inline too by default ([`Delivery::BeforeResponse`]), or in a background
///    task once `dispatch` returned ([`Delivery::AfterResponse`], see [`Self::with_delivery`]).
///
/// ```ignore
/// let mut projections = InProcessEventBus::new();
/// projections.subscribe(Box::new(ProjectionEngineHandler::new(engine))).await?;
/// let mut side_effects = InProcessEventBus::new();
/// side_effects.subscribe(Box::new(WelcomeEmailHandler)).await?;
///
/// let bus = CommandBus::<UserAggregate>::new(store, Box::new(side_effects))
///     .with_before_response(Box::new(projections))
///     .with_delivery(Delivery::AfterResponse);
/// bus.dispatch(command, context).await?; // users_view is current, the email is queued
/// bus.wait_for_deliveries().await;        // tests / shutdown: the email handler ran
/// ```
pub struct CommandBus<A: Aggregate> {
    pub(crate) outlet: Outlet,
    snapshot_policy: SnapshotPolicy,
    retry_policy: RetryPolicy,
    /// Asked before each retry; `false` skips it (see [`Self::with_retry_guard`]).
    retry_guard: Option<fn() -> bool>,
    _phantom: PhantomData<A>,
}

impl<A: Aggregate> CommandBus<A> {
    pub fn new(event_store: Box<dyn EventStore>, event_bus: Box<dyn EventBus>) -> Self {
        Self {
            outlet: Outlet {
                event_store: Arc::from(event_store),
                event_bus: Arc::from(event_bus),
                before_response: None,
                delivery: Delivery::default(),
                delivery_runtime: None,
                lane: Arc::default(),
                durable_publication: false,
                refuse_writes: None,
            },
            snapshot_policy: SnapshotPolicy::default(),
            retry_policy: RetryPolicy::default(),
            retry_guard: None,
            _phantom: PhantomData,
        }
    }

    /// Change how a command that failed with a transient database error (SQLite busy,
    /// PostgreSQL serialization failure, deadlock or lock timeout) is dispatched again. The
    /// default, [`RetryPolicy::default`], retries up to 5 times with jittered exponential
    /// backoff within 15 seconds; [`RetryPolicy::disabled`] runs every command once.
    /// `CommandBus::new` never reads the environment: wiring calls [`RetryPolicy::from_env`].
    /// Pausing between attempts needs a Tokio runtime with the time driver enabled (for example
    /// `enable_all()`); otherwise the first pause panics. Use [`RetryPolicy::disabled`] on a
    /// runtime without timers.
    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    /// Refuse every command while `refuse` returns `true`, for a server that must not write at the
    /// moment: another one is the writer, or maintenance is going on. A later call replaces the
    /// check.
    ///
    /// A refused command fails with [`CommandBusError::WritesRefused`] before its aggregate is
    /// loaded: `handle` does not run, nothing is saved and nothing is retried. The check runs at
    /// the start of every attempt, for every command of a [`transaction`](Self::transaction) and
    /// again before its commit, and for [`erase_subject`](Self::erase_subject), so let it read a
    /// flag. Loading, relaying and flushing go on.
    ///
    /// It is no lock: a command that passed the check can still be saved after `refuse` starts to
    /// return `true`. Where that must not happen, use a write guard in the database too
    /// (`PostgresEventStore::with_write_guard`).
    #[must_use]
    pub fn with_write_refusal(mut self, refuse: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.outlet.refuse_writes = Some(Arc::new(refuse));
        self
    }

    /// Whether [`Self::with_write_refusal`] was called.
    pub fn has_write_refusal(&self) -> bool {
        self.outlet.refuse_writes.is_some()
    }

    /// Ask `guard` before each retry; when it returns `false` the transient error is returned
    /// without retrying. The event store is asked too ([`EventStore::retry_allowed`]); a
    /// wrapper can use the guard to keep retries out of a transaction it owns, where running
    /// the command again alone would be wrong.
    pub fn with_retry_guard(mut self, guard: fn() -> bool) -> Self {
        self.retry_guard = Some(guard);
        self
    }

    /// Whether the event store and the retry guard let a command run again now.
    pub(crate) fn retry_allowed(&self) -> bool {
        self.outlet.event_store.retry_allowed() && self.retry_guard.is_none_or(|allowed| allowed())
    }

    /// The retry policy for transient database errors.
    pub fn retry_policy(&self) -> RetryPolicy {
        self.retry_policy
    }

    /// Change the snapshot policy (default: a snapshot every 5 events).
    /// Snapshots are a rehydrate-path cache only; this never alters results.
    pub fn with_snapshot_policy(mut self, policy: SnapshotPolicy) -> Self {
        self.snapshot_policy = policy;
        self
    }

    /// Choose when the main event bus runs ([`Delivery::BeforeResponse`] by default).
    ///
    /// With [`Delivery::AfterResponse`], `dispatch` returns once the append commits and the
    /// before-response bus (if any) ran; a background tokio task then publishes to the main
    /// bus and acknowledges, batches of this bus one at a time (one aggregate's events in commit
    /// order; different aggregates' batches can run in another order). Read models fed
    /// by the main bus are not current on return, and a failure there is only logged: with
    /// durable publication the event stays pending for the relay (delivered again, at least
    /// once); without it, the delivery is lost. Outside a tokio runtime it runs inline.
    pub fn with_delivery(mut self, delivery: Delivery) -> Self {
        self.outlet.delivery = delivery;
        self
    }

    /// Run after-response deliveries on `runtime` instead of the runtime that calls
    /// `dispatch`. Use the application's main runtime when requests run on worker runtimes
    /// that stop before graceful shutdown waits for deliveries (Actix workers do).
    pub fn with_delivery_runtime(mut self, runtime: tokio::runtime::Handle) -> Self {
        self.outlet.delivery_runtime = Some(runtime);
        self
    }

    /// Add an event bus whose handlers always run inline after the commit and before
    /// `dispatch` returns, ahead of the main bus, whatever [`Delivery`] is chosen. Register
    /// the projectors whose read models the response depends on here. Subscribe its handlers
    /// first.
    ///
    /// A failure skips the main bus: without durable publication `dispatch` returns
    /// [`CommandBusError::PublishFailed`] (the events stay committed); with it, the events
    /// stay pending and the relay delivers both buses again.
    pub fn with_before_response(mut self, bus: Box<dyn EventBus>) -> Self {
        self.outlet.before_response = Some(Arc::from(bus));
        self
    }

    /// When the main bus runs.
    pub fn delivery(&self) -> Delivery {
        self.outlet.delivery
    }

    /// Queue publication atomically with append. Once committed, a carrier
    /// failure leaves recoverable work and does not report the command as failed.
    /// The runtime must schedule [`Self::relay_pending_publications`] (or
    /// `publication::relay_pending_publications`).
    pub fn with_durable_publication(mut self) -> Result<Self, EventStoreError> {
        if !self.outlet.event_store.supports_durable_publication() {
            return Err(EventStoreError::Unsupported);
        }
        self.outlet.durable_publication = true;
        Ok(self)
    }

    /// Wait until every delivery this bus started so far has finished, acknowledgements
    /// included. Returns at once with [`Delivery::BeforeResponse`]. See also
    /// [`crate::delivery::wait_for_deliveries`] for every bus of the process.
    ///
    /// Acknowledgements may still be buffered by the store; [`Self::flush_publications`]
    /// persists them. Don't call it from one of this bus's handlers.
    pub async fn wait_for_deliveries(&self) {
        self.outlet.lane.wait_idle().await;
    }

    /// Persist the store's buffered publication acknowledgements now (see
    /// [`EventStore::flush_publications`]). Call it on graceful shutdown after
    /// [`Self::wait_for_deliveries`].
    pub async fn flush_publications(&self) -> Result<(), EventStoreError> {
        self.outlet.event_store.flush_publications().await
    }

    /// Relay one bounded batch of this aggregate type's pending publications through the
    /// before-response bus and then the main bus, acknowledging the delivered ones. Events
    /// whose delivery is still running in this process are left for a later pass.
    pub async fn relay_pending_publications(
        &self,
        limit: usize,
    ) -> Result<usize, PublicationError> {
        let chain = DeliveryChain {
            before_response: self.outlet.before_response.clone(),
            main: Arc::clone(&self.outlet.event_bus),
        };
        crate::publication::relay_pending_publications(
            self.outlet.event_store.as_ref(),
            &chain,
            A::aggregate_type(),
            limit,
        )
        .await
    }

    /// Reconstruct an aggregate by replaying its entire stream from sequence 1.
    /// Always correct; this is the only path when snapshots are disabled and the
    /// fallback whenever a snapshot is missing, undecodable, or unreadable.
    async fn full_replay(&self, aggregate_id: &str) -> CommandBusResult<(A, i64)> {
        let events = self
            .outlet
            .event_store
            .load_stream(A::aggregate_type(), aggregate_id)
            .await
            .map_err(|source| CommandBusError::LoadFailed {
                aggregate_id: aggregate_id.to_string(),
                source,
            })?;
        let current_version = events.last().map(|e| e.sequence).unwrap_or(0);
        Ok((A::from_events(events), current_version))
    }

    /// Dispatch a command with its request-scoped [`CommandContext`].
    ///
    /// Steps: load → reconstruct → handle → **stamp audit** → append → publish.
    /// The aggregate's `handle()` returns events with placeholder audit; this
    /// method overwrites it with a single validated [`AuditMetadata`] per
    /// dispatch (all events from one command share the same audit stamp).
    ///
    /// When loading or appending fails with a transient database error
    /// ([`CommandBusError::is_transient`]), the whole command runs again (reload, `handle`,
    /// append) under the bus's [`RetryPolicy`], so `handle` may run more than once and should
    /// be free of side effects; put side effects in event handlers. Events are delivered once:
    /// a transient error only comes before the append commits. Concurrency conflicts, delivery
    /// failures and a commit whose outcome is unknown ([`CommandBusError::is_commit_unknown`])
    /// are never retried. Retrying needs a Tokio runtime with the time driver
    /// enabled (for example `enable_all()`), or [`RetryPolicy::disabled`].
    pub async fn dispatch(
        &self,
        command: A::Command,
        context: CommandContext,
    ) -> CommandBusResult<Vec<Event>>
    where
        A::Command: Clone,
    {
        if !self.retry_policy.is_enabled() {
            return self.dispatch_once(command, context).await;
        }
        let aggregate_id = command.aggregate_id().to_string();
        self.retry_policy
            .run(
                A::aggregate_type(),
                &aggregate_id,
                || self.retry_allowed(),
                || self.dispatch_once(command.clone(), context.clone()),
            )
            .await
    }

    /// One attempt of [`Self::dispatch`], without retrying.
    pub async fn dispatch_once(
        &self,
        command: A::Command,
        context: CommandContext,
    ) -> CommandBusResult<Vec<Event>> {
        self.outlet.check_writes()?;
        let aggregate_id = command.aggregate_id().to_string();

        // Steps 1-4.
        let mut loaded = self.load(&aggregate_id).await?;
        let (new_events, personal) = loaded
            .decide(self.event_store(), &aggregate_id, command, context)
            .await?;
        if new_events.is_empty() {
            return Ok(new_events);
        }
        let version_check = loaded.version_check();

        // Step 5: Fold the new events onto the loaded state and snapshot it.
        let snapshot = if self.snapshot_due(&loaded, &new_events) {
            loaded.fold(&new_events);
            loaded.snapshot(&aggregate_id)
        } else {
            None
        };

        let place = self
            .outlet
            .reserve(new_events.iter().map(|e| e.event_id).collect());

        // Step 6: Append events (+ snapshot) once; the store re-validates audit.
        self.outlet
            .event_store
            .append_request(
                AppendRequest::new(
                    A::aggregate_type(),
                    &aggregate_id,
                    version_check,
                    new_events.clone(),
                )
                .with_snapshot(snapshot)
                .with_queue_publication(self.outlet.durable_publication)
                .with_personal(personal),
            )
            .await
            .map_err(|source| CommandBusError::AppendFailed {
                aggregate_id: aggregate_id.clone(),
                source,
            })?;

        // Step 7: Deliver.
        self.outlet
            .deliver(&aggregate_id, new_events.clone(), place)
            .await?;

        Ok(new_events)
    }

    /// Steps 1-2 of a dispatch: load and reconstruct the aggregate.
    pub(crate) async fn load(&self, aggregate_id: &str) -> CommandBusResult<Loaded<A>> {
        if let SnapshotPolicy::EveryNEvents(_) = self.snapshot_policy {
            if let Some((aggregate, version, snapshot_version)) =
                self.resume_from_snapshot(aggregate_id).await?
            {
                return Ok(Loaded {
                    aggregate,
                    version,
                    snapshot_version,
                });
            }
        }
        let (aggregate, version) = self.full_replay(aggregate_id).await?;
        Ok(Loaded {
            aggregate,
            version,
            snapshot_version: 0,
        })
    }

    /// Whether appending `events` after `loaded` calls for a snapshot.
    pub(crate) fn snapshot_due(&self, loaded: &Loaded<A>, events: &[Event]) -> bool {
        let new_version = events.last().map_or(loaded.version, |e| e.sequence);
        match self.snapshot_policy {
            SnapshotPolicy::EveryNEvents(n) => new_version - loaded.snapshot_version >= n.max(1),
            SnapshotPolicy::Disabled => false,
        }
    }

    /// Resume from the latest snapshot plus the event tail after it. Returns
    /// `None` (→ full replay) when no snapshot is usable: none stored, a store
    /// read error, a revision other than `A::SNAPSHOT_REVISION`, or state that
    /// no longer decodes.
    async fn resume_from_snapshot(
        &self,
        aggregate_id: &str,
    ) -> CommandBusResult<Option<(A, i64, i64)>> {
        let snapshot = match self
            .outlet
            .event_store
            .load_snapshot_for(A::aggregate_type(), aggregate_id)
            .await
        {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => return Ok(None),
            Err(error) => {
                tracing::debug!(%error, %aggregate_id, "snapshot read failed; replaying");
                return Ok(None);
            }
        };
        let Some(mut aggregate) =
            SnapshotEnvelope::state_for_revision(snapshot.state, A::SNAPSHOT_REVISION)
                .and_then(A::from_snapshot)
        else {
            return Ok(None);
        };
        // Read from the snapshot's own version: that event must exist, so a
        // snapshot ahead of the stream (events-only restore, truncation, a
        // non-atomic store) is detected without an extra query and replayed
        // instead of producing a permanent version conflict.
        let mut tail = self
            .outlet
            .event_store
            .load_stream_from(A::aggregate_type(), aggregate_id, snapshot.version)
            .await
            .map_err(|source| CommandBusError::LoadFailed {
                aggregate_id: aggregate_id.to_string(),
                source,
            })?;
        if tail.first().map(|event| event.sequence) != Some(snapshot.version) {
            tracing::debug!(%aggregate_id, snapshot_version = snapshot.version, "snapshot is ahead of the event stream; replaying");
            return Ok(None);
        }
        tail.remove(0);
        let current_version = tail.last().map(|e| e.sequence).unwrap_or(snapshot.version);
        for event in &tail {
            aggregate.apply(event);
        }
        Ok(Some((aggregate, current_version, snapshot.version)))
    }

    /// Erase the forgettable fields of one person, in the events of **every** aggregate type of this
    /// bus's database, whatever the bus's own aggregate is ([`EventStore::erase_subject`]). Safe to
    /// repeat. Read models, and other copies outside the event store, need steps of their own: see
    /// "Erase a person" in `docs/forgettable-payloads.md`.
    ///
    /// # Errors
    ///
    /// When `subject_id` is blank, [`EventStoreError::WritesRefused`] while this bus refuses writes
    /// ([`Self::with_write_refusal`]), and as the event store.
    pub async fn erase_subject(&self, subject_id: &str) -> Result<ErasureReport, EventStoreError> {
        crate::personal::validate_subject(subject_id)?;
        if self.outlet.check_writes().is_err() {
            return Err(EventStoreError::WritesRefused);
        }
        self.event_store().erase_subject(subject_id).await
    }

    pub fn event_store(&self) -> &dyn EventStore {
        self.outlet.event_store.as_ref()
    }

    /// The main event bus.
    pub fn event_bus(&self) -> &dyn EventBus {
        self.outlet.event_bus.as_ref()
    }

    /// The before-response bus, if one was added.
    pub fn before_response_bus(&self) -> Option<&dyn EventBus> {
        self.outlet.before_response.as_deref()
    }
}

/// An aggregate as a command found it.
pub(crate) struct Loaded<A> {
    aggregate: A,
    version: i64,
    /// The version of the snapshot it was resumed from (0 after a full replay). The snapshot
    /// threshold measures growth against it.
    snapshot_version: i64,
}

impl<A: Aggregate> Loaded<A> {
    /// Steps 3-4 of a dispatch: handle the command and stamp its events with the audit data
    /// and the persisted whole-second timestamp precision, so that the append, the delivery,
    /// the snapshot and the caller all see the same events.
    ///
    /// Forgettable fields are taken out here, before anything else sees the events: nothing after
    /// this step has a personal value, except the returned records.
    pub(crate) async fn decide(
        &self,
        store: &dyn EventStore,
        aggregate_id: &str,
        command: A::Command,
        context: CommandContext,
    ) -> CommandBusResult<(Vec<Event>, Vec<PersonalRecord>)> {
        let events = self
            .aggregate
            .handle(command)
            .await
            .map_err(|e| CommandBusError::handle_failed(aggregate_id, e.to_string()))?;
        if events.is_empty() {
            return Ok((events, Vec::new()));
        }
        let (events, personal) =
            split_for::<A>(store, events).map_err(|source| CommandBusError::AppendFailed {
                aggregate_id: aggregate_id.to_string(),
                source,
            })?;
        let audit = context
            .to_audit()
            .map_err(|source| CommandBusError::InvalidAudit {
                aggregate_id: aggregate_id.to_string(),
                source,
            })?;
        let events = events
            .into_iter()
            .map(|event| {
                event
                    .with_stored_timestamp_precision()
                    .with_audit(audit.clone())
            })
            .collect();
        Ok((events, personal))
    }

    /// The check for appending right after this state.
    pub(crate) fn version_check(&self) -> VersionCheck {
        match self.version {
            0 => VersionCheck::New,
            version => VersionCheck::Expected(version),
        }
    }

    /// Apply the command's own new events.
    pub(crate) fn fold(&mut self, events: &[Event]) {
        for event in events {
            self.aggregate.apply(event);
            self.version = event.sequence;
        }
    }

    /// Serialize the current state; the next snapshot is due counting from here.
    pub(crate) fn snapshot(&mut self, aggregate_id: &str) -> Option<Snapshot> {
        let state = self.aggregate.to_snapshot()?;
        self.snapshot_version = self.version;
        Some(Snapshot::new(
            aggregate_id,
            A::aggregate_type(),
            self.version,
            SnapshotEnvelope::new(A::SNAPSHOT_REVISION, state).into_value(),
        ))
    }
}

/// The delivery half of a [`CommandBus`], without its aggregate type: where its events are
/// stored, and how they are delivered once committed.
#[derive(Clone)]
pub(crate) struct Outlet {
    pub(crate) event_store: Arc<dyn EventStore>,
    event_bus: Arc<dyn EventBus>,
    before_response: Option<Arc<dyn EventBus>>,
    delivery: Delivery,
    delivery_runtime: Option<tokio::runtime::Handle>,
    lane: Arc<Lane>,
    pub(crate) durable_publication: bool,
    refuse_writes: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

/// A batch's place in its bus's deliveries, taken before the append. Dropping it gives the
/// place up.
pub(crate) struct Place {
    job: Option<Job>,
    ticket: Option<Ticket>,
}

impl Outlet {
    /// See [`CommandBus::with_write_refusal`].
    pub(crate) fn check_writes(&self) -> CommandBusResult<()> {
        match &self.refuse_writes {
            Some(refuse) if refuse() => Err(CommandBusError::WritesRefused),
            _ => Ok(()),
        }
    }

    /// Registered before the append, so a relay never takes these events for abandoned
    /// while this process delivers them; the ticket fixes their place in the lane before
    /// a later command of the same aggregate can commit.
    /// Only tracked when something can observe it: a relay (durable publication) or a
    /// background delivery. The default path takes no lock.
    pub(crate) fn reserve(&self, event_ids: Vec<Uuid>) -> Place {
        let after_response = self.delivery == Delivery::AfterResponse;
        Place {
            job: (self.durable_publication || after_response)
                .then(|| Job::begin(event_ids, &self.lane)),
            ticket: after_response.then(|| self.lane.reserve()),
        }
    }

    /// Run the before-response bus, then the main bus inline (no ticket) or in the
    /// background (with the batch's ticket).
    pub(crate) async fn deliver(
        &self,
        aggregate_id: &str,
        events: Vec<Event>,
        Place { job, ticket }: Place,
    ) -> CommandBusResult<()> {
        if let Some(bus) = &self.before_response {
            if let Err(source) = bus.publish(events.clone()).await {
                return self.delivery_failed(aggregate_id, source);
            }
        }
        let background = Background {
            aggregate_id: aggregate_id.to_string(),
            bus: Arc::clone(&self.event_bus),
            store: Arc::clone(&self.event_store),
            durable: self.durable_publication,
            events,
            _job: job,
        };
        let Some(ticket) = ticket else {
            return match background.bus.publish(background.events.clone()).await {
                Ok(()) => {
                    background.acknowledge().await;
                    Ok(())
                }
                Err(source) => self.delivery_failed(aggregate_id, source),
            };
        };
        match self
            .delivery_runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        {
            Some(runtime) => {
                runtime.spawn(background.run(ticket));
            }
            None => background.run(ticket).await,
        }
        Ok(())
    }

    /// A delivery failed after the commit: durable events stay pending for the relay;
    /// otherwise the caller learns of it (the events stay committed).
    fn delivery_failed(&self, aggregate_id: &str, source: EventBusError) -> CommandBusResult<()> {
        if self.durable_publication {
            tracing::warn!(error = %source, %aggregate_id, "committed events queued for publication retry");
            Ok(())
        } else {
            Err(CommandBusError::PublishFailed {
                aggregate_id: aggregate_id.to_string(),
                source,
            })
        }
    }
}

/// A batch's main-bus delivery and acknowledgement.
struct Background {
    aggregate_id: String,
    bus: Arc<dyn EventBus>,
    store: Arc<dyn EventStore>,
    durable: bool,
    events: Vec<Event>,
    /// Held until the delivery and its acknowledgement end.
    _job: Option<Job>,
}

impl Background {
    /// Acknowledge only after a successful delivery; the job ends when this drops.
    async fn acknowledge(self) {
        if !self.durable {
            return;
        }
        let event_ids: Vec<Uuid> = self.events.iter().map(|e| e.event_id).collect();
        if let Err(error) = self.store.acknowledge_publications(&event_ids).await {
            tracing::warn!(%error, aggregate_id = %self.aggregate_id, "publication ack retained for retry");
        }
    }

    /// After-response: wait for the batch's turn, publish, release the turn, acknowledge.
    async fn run(self, ticket: Ticket) {
        ticket.wait().await;
        let result = self.bus.publish(self.events.clone()).await;
        drop(ticket);
        match result {
            Ok(()) => self.acknowledge().await,
            Err(error) if self.durable => {
                tracing::warn!(%error, aggregate_id = %self.aggregate_id, "after-response delivery failed; events stay pending for the relay");
            }
            Err(error) => {
                tracing::error!(%error, aggregate_id = %self.aggregate_id, "after-response delivery failed; without durable publication it is not retried");
            }
        }
    }
}

/// The relay's target: the before-response bus, then the main bus.
struct DeliveryChain {
    before_response: Option<Arc<dyn EventBus>>,
    main: Arc<dyn EventBus>,
}

#[async_trait]
impl EventBus for DeliveryChain {
    async fn publish(&self, events: Vec<Event>) -> crate::event_bus::EventBusResult<()> {
        if let Some(bus) = &self.before_response {
            bus.publish(events.clone()).await?;
        }
        self.main.publish(events).await
    }

    async fn subscribe(
        &mut self,
        _handler: Box<dyn crate::event_bus::EventHandler>,
    ) -> crate::event_bus::EventBusResult<()> {
        Err(EventBusError::subscription_failed(
            "subscribe handlers on the command bus's event buses",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregate::Aggregate;
    use crate::event::Event;
    use crate::event_bus::{EventHandler, InProcessEventBus};
    use crate::event_store::{
        EventStore, EventStoreError, EventStoreResult, InMemoryEventStore, VersionCheck,
    };
    use async_trait::async_trait;
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use std::sync::Arc;
    use tokio::sync::Mutex as TokioMutex;

    #[derive(Debug, Clone, PartialEq)]
    struct CounterCommand {
        id: String,
        increment: i64,
    }

    impl Command for CounterCommand {
        fn aggregate_id(&self) -> &str {
            &self.id
        }
    }

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    struct CounterAggregate {
        id: Option<String>,
        value: i64,
        version: i64,
    }

    #[derive(Debug, thiserror::Error)]
    enum CounterError {
        #[error("Negative increment not allowed")]
        NegativeIncrement,
    }

    #[async_trait]
    impl Aggregate for CounterAggregate {
        type Command = CounterCommand;
        type Event = ();
        type Error = CounterError;

        fn aggregate_type() -> &'static str {
            "Counter"
        }

        fn version(&self) -> i64 {
            self.version
        }

        async fn handle(&self, command: Self::Command) -> Result<Vec<Event>, Self::Error> {
            if command.increment < 0 {
                return Err(CounterError::NegativeIncrement);
            }
            let mut event = Event::new(NewEvent {
                aggregate_type: "Counter",
                aggregate_id: &command.id,
                sequence: self.version + 1,
                event_type: "CounterIncremented",
                payload: json!({ "increment": command.increment }),
            });
            event.timestamp = 1_700_000_000_123;
            Ok(vec![event])
        }

        fn apply(&mut self, event: &Event) {
            if event.event_type == "CounterIncremented" {
                self.id = Some(event.aggregate_id.clone());
                self.value += event.payload["increment"].as_i64().unwrap_or(0);
                self.version = event.sequence;
            }
        }
    }

    fn ctx() -> CommandContext {
        CommandContext::for_actor("test-actor")
    }

    #[test]
    fn durable_publication_rejects_unsupported_custom_store() {
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );
        assert!(matches!(
            bus.with_durable_publication(),
            Err(EventStoreError::Unsupported)
        ));
    }

    #[tokio::test]
    async fn publish_failure_preserves_event_for_explicit_recovery() {
        use crate::event_bus::{EventBus, EventBusError, EventBusResult};
        struct OfflineBus;
        #[async_trait]
        impl EventBus for OfflineBus {
            async fn publish(&self, _: Vec<Event>) -> EventBusResult<()> {
                Err(EventBusError::other("injected broker outage"))
            }
            async fn subscribe(&mut self, _: Box<dyn EventHandler>) -> EventBusResult<()> {
                Ok(())
            }
        }
        let store = InMemoryEventStore::new();
        let bus =
            CommandBus::<CounterAggregate>::new(Box::new(store.clone()), Box::new(OfflineBus));
        let result = bus
            .dispatch(
                CounterCommand {
                    id: "recover".into(),
                    increment: 7,
                },
                ctx(),
            )
            .await;
        assert!(matches!(result, Err(CommandBusError::PublishFailed { .. })));
        let events = store.load("recover").await.unwrap();
        assert_eq!(events.len(), 1, "append survives publish failure");
        let restored = CounterAggregate::from_events(events.clone());
        assert_eq!(restored.value, 7);
        assert_eq!(restored.version, 1);
        // Recovery publishes persisted events, never redispatches the original command.
        let recovered = Arc::new(TokioMutex::new(Vec::new()));
        struct Recorder(Arc<TokioMutex<Vec<Event>>>);
        #[async_trait]
        impl EventHandler for Recorder {
            fn handles(&self) -> Vec<String> {
                vec!["CounterIncremented".into()]
            }
            async fn handle(
                &self,
                event: &Event,
            ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                self.0.lock().await.push(event.clone());
                Ok(())
            }
        }
        let mut healthy = InProcessEventBus::new();
        healthy
            .subscribe(Box::new(Recorder(recovered.clone())))
            .await
            .unwrap();
        healthy.publish(events.clone()).await.unwrap();
        assert_eq!(recovered.lock().await[0], events[0]);
        assert_eq!(events[0].timestamp % 1_000, 0);
        assert_eq!(store.load("recover").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_command_bus_new() {
        let _bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );
    }

    #[tokio::test]
    async fn test_dispatch_first_command() {
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );
        let cmd = CounterCommand {
            id: "counter-1".into(),
            increment: 5,
        };
        let events = bus.dispatch(cmd, ctx()).await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "CounterIncremented");
        assert_eq!(events[0].sequence, 1);
        assert!(!events[0].audit.is_pending());
        assert_eq!(events[0].audit.actor_id, "test-actor");
    }

    #[tokio::test]
    async fn test_dispatch_multiple_commands() {
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );
        bus.dispatch(
            CounterCommand {
                id: "counter-1".into(),
                increment: 5,
            },
            ctx(),
        )
        .await
        .unwrap();
        let events = bus
            .dispatch(
                CounterCommand {
                    id: "counter-1".into(),
                    increment: 3,
                },
                ctx(),
            )
            .await
            .unwrap();
        assert_eq!(events[0].sequence, 2);
    }

    #[tokio::test]
    async fn test_dispatch_validates_command() {
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );
        let result = bus
            .dispatch(
                CounterCommand {
                    id: "c1".into(),
                    increment: -5,
                },
                ctx(),
            )
            .await;
        match result.unwrap_err() {
            CommandBusError::HandleFailed { message, .. } => {
                assert!(message.contains("Negative increment"));
            }
            other => panic!("expected HandleFailed, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_dispatch_publishes_events() {
        let mut event_bus = InProcessEventBus::new();
        let published = Arc::new(TokioMutex::new(Vec::new()));
        let captured = published.clone();

        struct H {
            captured: Arc<TokioMutex<Vec<Event>>>,
        }
        #[async_trait]
        impl EventHandler for H {
            fn handles(&self) -> Vec<String> {
                vec!["CounterIncremented".to_string()]
            }
            async fn handle(
                &self,
                event: &Event,
            ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                self.captured.lock().await.push(event.clone());
                Ok(())
            }
        }
        event_bus.subscribe(Box::new(H { captured })).await.unwrap();

        let store = InMemoryEventStore::new();
        let bus = CommandBus::<CounterAggregate>::new(Box::new(store.clone()), Box::new(event_bus));
        let returned = bus
            .dispatch(
                CounterCommand {
                    id: "c1".into(),
                    increment: 5,
                },
                ctx(),
            )
            .await
            .unwrap();
        let delivered = published.lock().await.clone();
        let persisted = store.load_event("Counter", "c1", 1).await.unwrap();
        assert_eq!(delivered, returned);
        assert_eq!(persisted, returned.first().cloned());
        assert_eq!(returned[0].timestamp, 1_700_000_000_000);
    }

    #[tokio::test]
    async fn test_dispatch_empty_events() {
        #[derive(Default, Serialize, Deserialize)]
        struct NoOpAggregate {
            version: i64,
        }
        #[derive(Clone)]
        struct NoOpCommand {
            id: String,
        }
        impl Command for NoOpCommand {
            fn aggregate_id(&self) -> &str {
                &self.id
            }
        }
        #[derive(Debug, thiserror::Error)]
        #[error("noop")]
        struct NoOpErr;
        #[async_trait]
        impl Aggregate for NoOpAggregate {
            type Command = NoOpCommand;
            type Event = ();
            type Error = NoOpErr;
            fn aggregate_type() -> &'static str {
                "NoOp"
            }
            fn version(&self) -> i64 {
                self.version
            }
            async fn handle(&self, _: Self::Command) -> Result<Vec<Event>, Self::Error> {
                Ok(vec![])
            }
            fn apply(&mut self, _: &Event) {}
        }
        let bus = CommandBus::<NoOpAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );
        let events = bus
            .dispatch(NoOpCommand { id: "n1".into() }, ctx())
            .await
            .unwrap();
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn test_aggregate_state_reconstruction() {
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );
        bus.dispatch(
            CounterCommand {
                id: "c1".into(),
                increment: 5,
            },
            ctx(),
        )
        .await
        .unwrap();
        bus.dispatch(
            CounterCommand {
                id: "c1".into(),
                increment: 3,
            },
            ctx(),
        )
        .await
        .unwrap();
        let events = bus.event_store().load("c1").await.unwrap();
        let agg = CounterAggregate::from_events(events);
        assert_eq!(agg.value, 8);
        assert_eq!(agg.version, 2);
    }

    #[tokio::test]
    async fn test_optimistic_concurrency() {
        struct ConflictingStore;
        #[async_trait]
        impl EventStore for ConflictingStore {
            async fn append(
                &self,
                aggregate_id: &str,
                version_check: VersionCheck,
                _events: Vec<Event>,
            ) -> EventStoreResult<()> {
                if let Some(expected) = version_check.version() {
                    Err(EventStoreError::ConcurrencyConflict {
                        aggregate_id: aggregate_id.to_string(),
                        expected,
                        actual: expected + 1,
                    })
                } else {
                    Ok(())
                }
            }
            async fn load(&self, _: &str) -> EventStoreResult<Vec<Event>> {
                Ok(vec![])
            }
            async fn load_from(&self, _: &str, _: i64) -> EventStoreResult<Vec<Event>> {
                Ok(vec![])
            }
            async fn stream_all(&self, _: i64) -> EventStoreResult<Vec<Event>> {
                Ok(vec![])
            }
            async fn get_version(&self, _: &str) -> EventStoreResult<i64> {
                Ok(0)
            }
        }
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(ConflictingStore),
            Box::new(InProcessEventBus::new()),
        );
        let err = bus
            .dispatch(
                CounterCommand {
                    id: "c1".into(),
                    increment: 5,
                },
                ctx(),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            CommandBusError::AppendFailed {
                source: EventStoreError::ConcurrencyConflict { .. },
                ..
            }
        ));
    }

    #[tokio::test]
    async fn test_dispatch_stamps_audit_on_every_event() {
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );
        let ctx = CommandContext {
            actor_id: "alice-uuid".into(),
            session_id: Some("sess-1".into()),
            source_ip: Some("10.0.0.1".into()),
            user_agent: Some("test-agent".into()),
            correlation_id: Uuid::new_v4(),
            causation_id: None,
        };
        let corr = ctx.correlation_id;
        let events = bus
            .dispatch(
                CounterCommand {
                    id: "c1".into(),
                    increment: 5,
                },
                ctx,
            )
            .await
            .unwrap();
        assert_eq!(events[0].audit.actor_id, "alice-uuid");
        assert_eq!(events[0].audit.actor_session_id.as_deref(), Some("sess-1"));
        assert_eq!(events[0].audit.source_ip.as_deref(), Some("10.0.0.1"));
        assert_eq!(events[0].audit.user_agent.as_deref(), Some("test-agent"));
        assert_eq!(events[0].audit.correlation_id, corr);
        assert!(events[0].audit.timestamp_utc_us > 0);
    }

    #[tokio::test]
    async fn test_dispatch_rejects_invalid_actor() {
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );
        let bad_ctx = CommandContext {
            actor_id: "".into(), // empty
            session_id: None,
            source_ip: None,
            user_agent: None,
            correlation_id: Uuid::new_v4(),
            causation_id: None,
        };
        let err = bus
            .dispatch(
                CounterCommand {
                    id: "c1".into(),
                    increment: 5,
                },
                bad_ctx,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CommandBusError::InvalidAudit { .. }));
    }

    #[tokio::test]
    async fn test_concurrent_dispatches_keep_distinct_correlation_ids() {
        let bus = Arc::new(CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        ));

        let ctx_a = CommandContext::for_actor("alice");
        let ctx_b = CommandContext::for_actor("bob");
        let corr_a = ctx_a.correlation_id;
        let corr_b = ctx_b.correlation_id;
        assert_ne!(corr_a, corr_b);

        let bus_a = bus.clone();
        let bus_b = bus.clone();
        let h_a = tokio::spawn(async move {
            bus_a
                .dispatch(
                    CounterCommand {
                        id: "agg-a".into(),
                        increment: 1,
                    },
                    ctx_a,
                )
                .await
        });
        let h_b = tokio::spawn(async move {
            bus_b
                .dispatch(
                    CounterCommand {
                        id: "agg-b".into(),
                        increment: 1,
                    },
                    ctx_b,
                )
                .await
        });
        let res_a = h_a.await.unwrap().unwrap();
        let res_b = h_b.await.unwrap().unwrap();

        assert_eq!(res_a[0].audit.correlation_id, corr_a);
        assert_eq!(res_a[0].audit.actor_id, "alice");
        assert_eq!(res_b[0].audit.correlation_id, corr_b);
        assert_eq!(res_b[0].audit.actor_id, "bob");
    }

    #[tokio::test]
    async fn test_caused_by_inherits_correlation() {
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );
        let first_ctx = CommandContext::for_actor("alice");
        let trigger_corr = first_ctx.correlation_id;
        let triggers = bus
            .dispatch(
                CounterCommand {
                    id: "c1".into(),
                    increment: 5,
                },
                first_ctx,
            )
            .await
            .unwrap();

        let follow_ctx = CommandContext::caused_by("projection-worker", &triggers[0]);
        let follow = bus
            .dispatch(
                CounterCommand {
                    id: "c2".into(),
                    increment: 1,
                },
                follow_ctx,
            )
            .await
            .unwrap();

        assert_eq!(follow[0].audit.correlation_id, trigger_corr);
        assert_eq!(follow[0].audit.causation_id, Some(triggers[0].event_id));
    }

    #[test]
    fn test_error_messages() {
        let e = CommandBusError::handle_failed("user-123", "Invalid email");
        assert!(e.to_string().contains("user-123"));
        assert!(e.to_string().contains("Invalid email"));
        assert!(CommandBusError::other("X").to_string().contains("X"));
    }

    fn counter(id: &str, increment: i64) -> CounterCommand {
        CounterCommand {
            id: id.into(),
            increment,
        }
    }

    // Snapshots on every command, so the snapshot-mechanics tests below see a
    // fresh snapshot after each dispatch.
    fn every_command_bus(store: &InMemoryEventStore) -> CommandBus<CounterAggregate> {
        CommandBus::<CounterAggregate>::new(
            Box::new(store.clone()),
            Box::new(InProcessEventBus::new()),
        )
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(1))
    }

    // The default policy writes a snapshot once five events have accumulated,
    // and not before.
    #[tokio::test]
    async fn test_default_policy_snapshots_every_five_events() {
        assert_eq!(SnapshotPolicy::default(), SnapshotPolicy::EveryNEvents(5));
        let store = InMemoryEventStore::new();
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(store.clone()),
            Box::new(InProcessEventBus::new()),
        );
        for inc in 1..=4 {
            bus.dispatch(counter("c1", inc), ctx()).await.unwrap();
            assert!(
                store
                    .load_snapshot_for("Counter", "c1")
                    .await
                    .unwrap()
                    .is_none(),
                "no snapshot before five events"
            );
        }
        bus.dispatch(counter("c1", 5), ctx()).await.unwrap();
        let snap = store
            .load_snapshot_for("Counter", "c1")
            .await
            .unwrap()
            .expect("snapshot after five events");
        assert_eq!(snap.version, 5);
        assert_eq!(snap.state["revision"], json!(1));
        assert_eq!(snap.state["state"]["version"], json!(5));
        assert_eq!(snap.state["state"]["value"], json!(15));
    }

    async fn plant(store: &InMemoryEventStore, version: i64, state: serde_json::Value) {
        store
            .save_snapshot(&Snapshot::new("c1", "Counter", version, state))
            .await
            .unwrap();
    }

    // A snapshot from another revision is ignored; the full replay result is
    // used and the command's append rewrites the snapshot at the new revision.
    #[tokio::test]
    async fn test_revision_mismatch_replays_and_rewrites() {
        let store = InMemoryEventStore::new();
        let bus = every_command_bus(&store);
        bus.dispatch(counter("c1", 5), ctx()).await.unwrap();
        plant(
            &store,
            1,
            json!({"revision": 99, "state": {"id": "c1", "value": 1000, "version": 1}}),
        )
        .await;
        let events = bus.dispatch(counter("c1", 1), ctx()).await.unwrap();
        assert_eq!(events[0].sequence, 2);
        let snap = store
            .load_snapshot_for("Counter", "c1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snap.version, 2);
        assert_eq!(snap.state["revision"], json!(1));
        assert_eq!(snap.state["state"]["value"], json!(6));
    }

    // Undecodable state (or a pre-envelope raw state) also replays and rewrites.
    #[tokio::test]
    async fn test_undecodable_snapshot_replays_and_rewrites() {
        for bad in [
            json!({"revision": 1, "state": {"value": "not a number"}}),
            json!({"id": "c1", "value": 1000, "version": 1}),
            json!("garbage"),
        ] {
            let store = InMemoryEventStore::new();
            let bus = every_command_bus(&store);
            bus.dispatch(counter("c1", 5), ctx()).await.unwrap();
            plant(&store, 1, bad).await;
            bus.dispatch(counter("c1", 2), ctx()).await.unwrap();
            let snap = store
                .load_snapshot_for("Counter", "c1")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(snap.version, 2);
            assert_eq!(snap.state["state"]["value"], json!(7));
        }
    }

    // A stale snapshot is resumed and the event tail after it is applied, so the
    // next command sees the correct state and version.
    #[tokio::test]
    async fn test_stale_snapshot_plus_tail_yields_current_state() {
        let store = InMemoryEventStore::new();
        let bus = every_command_bus(&store);
        for inc in [1, 2] {
            bus.dispatch(counter("c1", inc), ctx()).await.unwrap();
        }
        let stale = store
            .load_snapshot_for("Counter", "c1")
            .await
            .unwrap()
            .unwrap();
        // Events 3 and 4 are appended by a bus that does not snapshot.
        let plain = every_command_bus(&store).with_snapshot_policy(SnapshotPolicy::Disabled);
        for inc in [10, 20] {
            plain.dispatch(counter("c1", inc), ctx()).await.unwrap();
        }
        assert_eq!(
            store.load_snapshot_for("Counter", "c1").await.unwrap(),
            Some(stale.clone())
        );
        assert_eq!(stale.version, 2);
        let events = bus.dispatch(counter("c1", 100), ctx()).await.unwrap();
        assert_eq!(events[0].sequence, 5);
        let snap = store
            .load_snapshot_for("Counter", "c1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snap.version, 5);
        assert_eq!(snap.state["state"]["value"], json!(133));
    }

    // A snapshot ahead of the stream (e.g. events-only restore) must not wedge
    // the aggregate in a version conflict: it is discarded and replayed.
    #[tokio::test]
    async fn test_snapshot_ahead_of_stream_replays() {
        let store = InMemoryEventStore::new();
        let bus = every_command_bus(&store);
        bus.dispatch(counter("c1", 1), ctx()).await.unwrap();
        bus.dispatch(counter("c1", 2), ctx()).await.unwrap();
        plant(
            &store,
            5,
            json!({"revision": 1, "state": {"id": "c1", "value": 1000, "version": 5}}),
        )
        .await;
        for expected in [3, 4, 5, 6] {
            let events = bus.dispatch(counter("c1", 10), ctx()).await.unwrap();
            assert_eq!(events[0].sequence, expected);
        }
        let state = CounterAggregate::from_events(store.load("c1").await.unwrap());
        assert_eq!(state.value, 43);
        let snap = store
            .load_snapshot_for("Counter", "c1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snap.version, 6);
        assert_eq!(snap.state["state"]["value"], json!(43));
    }

    // `Disabled` never reads or writes snapshots.
    #[tokio::test]
    async fn test_snapshot_disabled_writes_and_reads_nothing() {
        let store = InMemoryEventStore::new();
        let bus = every_command_bus(&store).with_snapshot_policy(SnapshotPolicy::Disabled);
        for _ in 0..3 {
            bus.dispatch(counter("c1", 1), ctx()).await.unwrap();
        }
        assert!(store.load_snapshot("c1").await.unwrap().is_none());
        // A planted (wrong) snapshot is ignored by a disabled bus.
        plant(
            &store,
            3,
            json!({"revision": 1, "state": {"id": "c1", "value": 1000, "version": 3}}),
        )
        .await;
        bus.dispatch(counter("c1", 1), ctx()).await.unwrap();
        let state = CounterAggregate::from_events(store.load("c1").await.unwrap());
        assert_eq!(state.value, 4);
        assert_eq!(
            store.load_snapshot("c1").await.unwrap().unwrap().version,
            3,
            "disabled bus leaves the snapshot untouched"
        );
    }

    // The default `append_request` keeps the append when the snapshot write fails.
    #[tokio::test]
    async fn test_default_append_request_ignores_snapshot_failure() {
        struct NoSnapshots(InMemoryEventStore);
        #[async_trait]
        impl EventStore for NoSnapshots {
            async fn append(
                &self,
                id: &str,
                check: VersionCheck,
                events: Vec<Event>,
            ) -> EventStoreResult<()> {
                self.0.append(id, check, events).await
            }
            async fn load(&self, id: &str) -> EventStoreResult<Vec<Event>> {
                self.0.load(id).await
            }
            async fn load_from(&self, id: &str, from: i64) -> EventStoreResult<Vec<Event>> {
                self.0.load_from(id, from).await
            }
            async fn stream_all(&self, from: i64) -> EventStoreResult<Vec<Event>> {
                self.0.stream_all(from).await
            }
            async fn get_version(&self, id: &str) -> EventStoreResult<i64> {
                self.0.get_version(id).await
            }
            async fn save_snapshot(&self, _: &Snapshot) -> EventStoreResult<()> {
                Err(EventStoreError::database("injected snapshot failure"))
            }
        }
        let inner = InMemoryEventStore::new();
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(NoSnapshots(inner.clone())),
            Box::new(InProcessEventBus::new()),
        )
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(1));
        bus.dispatch(counter("c1", 1), ctx()).await.unwrap();
        bus.dispatch(counter("c1", 1), ctx()).await.unwrap();
        assert_eq!(inner.load("c1").await.unwrap().len(), 2);
    }

    // Crossing the per-aggregate event threshold creates a snapshot stamped at the
    // last appended sequence.
    #[tokio::test]
    async fn test_snapshot_created_when_threshold_crossed() {
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        )
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(3));

        // Versions 1 and 2 sit below the threshold of 3 — no snapshot yet.
        for _ in 0..2 {
            bus.dispatch(
                CounterCommand {
                    id: "c1".into(),
                    increment: 1,
                },
                ctx(),
            )
            .await
            .unwrap();
        }
        assert!(bus
            .event_store()
            .load_snapshot("c1")
            .await
            .unwrap()
            .is_none());

        // Version 3: 3 - 0 >= 3, so a snapshot is written at version 3.
        bus.dispatch(
            CounterCommand {
                id: "c1".into(),
                increment: 1,
            },
            ctx(),
        )
        .await
        .unwrap();
        let snap = bus
            .event_store()
            .load_snapshot("c1")
            .await
            .unwrap()
            .expect("snapshot at threshold");
        assert_eq!(snap.version, 3);
        assert_eq!(snap.aggregate_type, "Counter");
    }

    // With a snapshot present, the snapshot+tail rehydrate path must produce the
    // exact same stream and final state as a Disabled bus over identical commands.
    #[tokio::test]
    async fn test_snapshot_load_path_matches_full_replay() {
        let enabled = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        )
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(2));
        let disabled = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        );

        for inc in [3, 4, 5, 6, 7] {
            enabled
                .dispatch(
                    CounterCommand {
                        id: "c1".into(),
                        increment: inc,
                    },
                    ctx(),
                )
                .await
                .unwrap();
            disabled
                .dispatch(
                    CounterCommand {
                        id: "c1".into(),
                        increment: inc,
                    },
                    ctx(),
                )
                .await
                .unwrap();
        }

        // A snapshot exists, so later dispatches rehydrated through it.
        assert!(enabled
            .event_store()
            .load_snapshot("c1")
            .await
            .unwrap()
            .is_some());

        let enabled_state =
            CounterAggregate::from_events(enabled.event_store().load("c1").await.unwrap());
        let disabled_state =
            CounterAggregate::from_events(disabled.event_store().load("c1").await.unwrap());
        assert_eq!(enabled_state.value, disabled_state.value);
        assert_eq!(enabled_state.version, disabled_state.version);
        assert_eq!(enabled_state.value, 25);
        assert_eq!(enabled_state.version, 5);
    }

    // An enabled bus with no snapshot present must still dispatch correctly via the
    // from-zero fallback (and across multiple commands).
    #[tokio::test]
    async fn test_enabled_falls_back_to_replay_without_snapshot() {
        // Threshold high enough that a snapshot is never written, so every
        // rehydrate exercises the fallback replay path.
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(InProcessEventBus::new()),
        )
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(100));

        let e1 = bus
            .dispatch(
                CounterCommand {
                    id: "c1".into(),
                    increment: 5,
                },
                ctx(),
            )
            .await
            .unwrap();
        assert_eq!(e1[0].sequence, 1);

        let e2 = bus
            .dispatch(
                CounterCommand {
                    id: "c1".into(),
                    increment: 3,
                },
                ctx(),
            )
            .await
            .unwrap();
        assert_eq!(e2[0].sequence, 2);

        assert!(bus
            .event_store()
            .load_snapshot("c1")
            .await
            .unwrap()
            .is_none());
        let state = CounterAggregate::from_events(bus.event_store().load("c1").await.unwrap());
        assert_eq!(state.value, 8);
        assert_eq!(state.version, 2);
    }

    // ---- Delivery timing -------------------------------------------------------------

    use crate::event_bus::{EventBus, EventBusError, EventBusResult};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Semaphore;

    /// Records every event; optionally blocks on a gate first, or fails its first calls.
    #[derive(Clone, Default)]
    struct Probe {
        seen: Arc<std::sync::Mutex<Vec<Event>>>,
        gate: Option<Arc<Semaphore>>,
        failures_left: Arc<AtomicUsize>,
        slow_first: bool,
    }

    impl Probe {
        fn gated() -> (Self, Arc<Semaphore>) {
            let gate = Arc::new(Semaphore::new(0));
            (
                Self {
                    gate: Some(gate.clone()),
                    ..Self::default()
                },
                gate,
            )
        }

        fn failing(times: usize) -> Self {
            Self {
                failures_left: Arc::new(AtomicUsize::new(times)),
                ..Self::default()
            }
        }

        fn ids(&self) -> Vec<String> {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .map(|e| e.aggregate_id.clone())
                .collect()
        }
    }

    #[async_trait]
    impl EventBus for Probe {
        async fn publish(&self, events: Vec<Event>) -> EventBusResult<()> {
            if let Some(gate) = &self.gate {
                gate.acquire().await.unwrap().forget();
            }
            let mut left = self.failures_left.load(Ordering::SeqCst);
            let fail = loop {
                if left == 0 {
                    break false;
                }
                match self.failures_left.compare_exchange(
                    left,
                    left - 1,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => break true,
                    Err(actual) => left = actual,
                }
            };
            if fail {
                return Err(EventBusError::other("injected delivery failure"));
            }
            if self.slow_first && self.seen.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            self.seen.lock().unwrap().extend(events);
            Ok(())
        }
        async fn subscribe(&mut self, _: Box<dyn EventHandler>) -> EventBusResult<()> {
            Ok(())
        }
    }

    /// An in-memory store with durable publication: pending until acknowledged.
    #[derive(Clone, Default)]
    struct DurableStore {
        inner: InMemoryEventStore,
        pending: Arc<std::sync::Mutex<Vec<Event>>>,
        ack_calls: Arc<std::sync::Mutex<Vec<Vec<Uuid>>>>,
    }

    #[async_trait]
    impl EventStore for DurableStore {
        fn supports_durable_publication(&self) -> bool {
            true
        }
        async fn append_to_with_publication(
            &self,
            aggregate_type: &str,
            aggregate_id: &str,
            version_check: VersionCheck,
            events: Vec<Event>,
        ) -> EventStoreResult<()> {
            self.inner
                .append_to(aggregate_type, aggregate_id, version_check, events.clone())
                .await?;
            self.pending.lock().unwrap().extend(events);
            Ok(())
        }
        async fn pending_publications(
            &self,
            _: &str,
            limit: usize,
        ) -> EventStoreResult<Vec<Event>> {
            Ok(self
                .pending
                .lock()
                .unwrap()
                .iter()
                .take(limit)
                .cloned()
                .collect())
        }
        async fn acknowledge_publications(&self, ids: &[Uuid]) -> EventStoreResult<()> {
            self.ack_calls.lock().unwrap().push(ids.to_vec());
            self.pending
                .lock()
                .unwrap()
                .retain(|event| !ids.contains(&event.event_id));
            Ok(())
        }
        async fn append(&self, id: &str, v: VersionCheck, e: Vec<Event>) -> EventStoreResult<()> {
            self.inner.append(id, v, e).await
        }
        async fn load(&self, id: &str) -> EventStoreResult<Vec<Event>> {
            self.inner.load(id).await
        }
        async fn load_from(&self, id: &str, from: i64) -> EventStoreResult<Vec<Event>> {
            self.inner.load_from(id, from).await
        }
        async fn stream_all(&self, from: i64) -> EventStoreResult<Vec<Event>> {
            self.inner.stream_all(from).await
        }
        async fn get_version(&self, id: &str) -> EventStoreResult<i64> {
            self.inner.get_version(id).await
        }
    }

    fn increment(id: &str) -> CounterCommand {
        counter(id, 1)
    }

    #[tokio::test]
    async fn default_delivery_runs_the_bus_before_dispatch_returns() {
        let probe = Probe::default();
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(probe.clone()),
        );
        assert_eq!(bus.delivery(), Delivery::BeforeResponse);
        bus.dispatch(increment("a"), ctx()).await.unwrap();
        assert_eq!(probe.ids(), vec!["a"]);
    }

    #[tokio::test]
    async fn after_response_handlers_run_after_dispatch_returns() {
        let (probe, gate) = Probe::gated();
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(probe.clone()),
        )
        .with_delivery(Delivery::AfterResponse);

        // Returns although the handler cannot run yet.
        tokio::time::timeout(Duration::from_secs(1), bus.dispatch(increment("a"), ctx()))
            .await
            .expect("dispatch must not wait for after-response handlers")
            .unwrap();
        assert!(probe.ids().is_empty());

        gate.add_permits(1);
        bus.wait_for_deliveries().await;
        assert_eq!(probe.ids(), vec!["a"]);
    }

    #[tokio::test]
    async fn before_response_bus_has_run_when_dispatch_returns() {
        let (after, gate) = Probe::gated();
        let before = Probe::default();
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(after.clone()),
        )
        .with_before_response(Box::new(before.clone()))
        .with_delivery(Delivery::AfterResponse);

        bus.dispatch(increment("a"), ctx()).await.unwrap();
        assert_eq!(
            before.ids(),
            vec!["a"],
            "projections ran before the response"
        );
        assert!(after.ids().is_empty());
        gate.add_permits(1);
        crate::delivery::wait_for_deliveries().await;
        assert_eq!(after.ids(), vec!["a"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn after_response_delivery_preserves_commit_order() {
        let probe = Probe {
            slow_first: true,
            ..Probe::default()
        };
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(probe.clone()),
        )
        .with_delivery(Delivery::AfterResponse);
        let ids: Vec<String> = (0..8).map(|i| format!("c{i}")).collect();
        for id in &ids {
            bus.dispatch(increment(id), ctx()).await.unwrap();
        }
        bus.dispatch(increment("c0"), ctx()).await.unwrap();
        bus.wait_for_deliveries().await;
        let mut expected = ids.clone();
        expected.push("c0".into());
        assert_eq!(probe.ids(), expected);
    }

    #[tokio::test]
    async fn after_response_acknowledges_only_after_successful_delivery() {
        let store = DurableStore::default();
        let (probe, gate) = Probe::gated();
        let bus =
            CommandBus::<CounterAggregate>::new(Box::new(store.clone()), Box::new(probe.clone()))
                .with_delivery(Delivery::AfterResponse)
                .with_durable_publication()
                .unwrap();

        bus.dispatch(increment("a"), ctx()).await.unwrap();
        assert!(store.ack_calls.lock().unwrap().is_empty());
        assert_eq!(store.pending.lock().unwrap().len(), 1);

        // A relay leaves the in-flight event to its delivery.
        let relay = Probe::default();
        let relayed = crate::publication::relay_pending_publications(&store, &relay, "Counter", 10)
            .await
            .unwrap();
        assert_eq!(relayed, 0);
        assert!(relay.ids().is_empty());

        gate.add_permits(1);
        bus.wait_for_deliveries().await;
        assert_eq!(store.ack_calls.lock().unwrap().len(), 1);
        assert!(store.pending.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn failed_after_response_delivery_stays_pending_for_the_relay() {
        let store = DurableStore::default();
        let probe = Probe::failing(1);
        let before = Probe::default();
        let bus =
            CommandBus::<CounterAggregate>::new(Box::new(store.clone()), Box::new(probe.clone()))
                .with_before_response(Box::new(before.clone()))
                .with_delivery(Delivery::AfterResponse)
                .with_durable_publication()
                .unwrap();

        let events = bus.dispatch(increment("a"), ctx()).await.unwrap();
        bus.wait_for_deliveries().await;
        assert!(probe.ids().is_empty());
        assert!(store.ack_calls.lock().unwrap().is_empty());
        assert_eq!(store.pending.lock().unwrap()[0], events[0]);

        // The relay delivers both buses again, then acknowledges.
        assert_eq!(bus.relay_pending_publications(10).await.unwrap(), 1);
        assert_eq!(probe.ids(), vec!["a"]);
        assert_eq!(before.ids(), vec!["a", "a"]);
        assert!(store.pending.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn before_response_failure_skips_the_main_bus() {
        let after = Probe::default();
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(after.clone()),
        )
        .with_before_response(Box::new(Probe::failing(1)))
        .with_delivery(Delivery::AfterResponse);
        let result = bus.dispatch(increment("a"), ctx()).await;
        assert!(matches!(result, Err(CommandBusError::PublishFailed { .. })));
        bus.wait_for_deliveries().await;
        assert!(after.ids().is_empty());
        assert_eq!(bus.event_store().load("a").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn durable_before_response_acknowledges_inline() {
        let store = DurableStore::default();
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(store.clone()),
            Box::new(Probe::default()),
        )
        .with_durable_publication()
        .unwrap();
        bus.dispatch(increment("a"), ctx()).await.unwrap();
        assert_eq!(store.ack_calls.lock().unwrap().len(), 1);
        assert!(store.pending.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn default_delivery_registers_no_delivery_job() {
        #[derive(Clone, Default)]
        struct InFlightProbe(Arc<std::sync::Mutex<Vec<bool>>>);
        #[async_trait]
        impl EventBus for InFlightProbe {
            async fn publish(&self, events: Vec<Event>) -> EventBusResult<()> {
                let mut seen = self.0.lock().unwrap();
                seen.extend(
                    events
                        .iter()
                        .map(|e| crate::delivery::is_in_flight(e.event_id)),
                );
                Ok(())
            }
            async fn subscribe(&mut self, _: Box<dyn EventHandler>) -> EventBusResult<()> {
                Ok(())
            }
        }
        let probe = InFlightProbe::default();
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(probe.clone()),
        );
        bus.dispatch(increment("a"), ctx()).await.unwrap();
        assert_eq!(*probe.0.lock().unwrap(), vec![false]);

        let tracked = InFlightProbe::default();
        let bus = CommandBus::<CounterAggregate>::new(
            Box::new(InMemoryEventStore::new()),
            Box::new(tracked.clone()),
        )
        .with_delivery(Delivery::AfterResponse);
        bus.dispatch(increment("a"), ctx()).await.unwrap();
        bus.wait_for_deliveries().await;
        assert_eq!(*tracked.0.lock().unwrap(), vec![true]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn after_response_delivery_outlives_the_dispatching_runtime() {
        let (probe, gate) = Probe::gated();
        let bus = Arc::new(
            CommandBus::<CounterAggregate>::new(
                Box::new(InMemoryEventStore::new()),
                Box::new(probe.clone()),
            )
            .with_delivery(Delivery::AfterResponse)
            .with_delivery_runtime(tokio::runtime::Handle::current()),
        );
        // A worker runtime (like an Actix worker) dispatches, then stops.
        let worker_bus = bus.clone();
        std::thread::spawn(move || {
            let worker = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            worker.block_on(async { worker_bus.dispatch(increment("a"), ctx()).await.unwrap() });
            drop(worker);
        })
        .join()
        .unwrap();
        gate.add_permits(1);
        tokio::time::timeout(Duration::from_secs(5), bus.wait_for_deliveries())
            .await
            .unwrap();
        assert_eq!(probe.ids(), vec!["a"]);
    }

    mod retry {
        use super::*;
        use crate::event_bus::EventBusResult;
        use crate::retry::RetryPolicy;
        use std::collections::HashMap;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{LazyLock, Mutex};
        use std::time::Duration;

        /// How often `TallyAggregate::handle` ran, per aggregate id.
        static HANDLED: LazyLock<Mutex<HashMap<String, usize>>> = LazyLock::new(Mutex::default);

        fn handled(id: &str) -> usize {
            HANDLED.lock().unwrap().get(id).copied().unwrap_or(0)
        }

        /// `CounterAggregate` that counts its `handle` runs.
        #[derive(Debug, Clone, Default, Serialize, Deserialize)]
        struct TallyAggregate(CounterAggregate);

        #[async_trait]
        impl Aggregate for TallyAggregate {
            type Command = CounterCommand;
            type Event = ();
            type Error = CounterError;

            fn aggregate_type() -> &'static str {
                "Counter"
            }

            fn version(&self) -> i64 {
                self.0.version
            }

            async fn handle(&self, command: CounterCommand) -> Result<Vec<Event>, CounterError> {
                *HANDLED
                    .lock()
                    .unwrap()
                    .entry(command.id.clone())
                    .or_default() += 1;
                self.0.handle(command).await
            }

            fn apply(&mut self, event: &Event) {
                self.0.apply(event);
            }
        }

        /// An in-memory store whose first loads or appends fail.
        #[derive(Clone)]
        struct FlakyStore {
            inner: InMemoryEventStore,
            failing_loads: Arc<AtomicUsize>,
            failing_appends: Arc<AtomicUsize>,
            loads: Arc<AtomicUsize>,
            appends: Arc<AtomicUsize>,
            error: fn(&str) -> EventStoreError,
            retry_allowed: bool,
        }

        fn transient(_: &str) -> EventStoreError {
            EventStoreError::transient("database is locked")
        }

        fn conflict(aggregate_id: &str) -> EventStoreError {
            EventStoreError::ConcurrencyConflict {
                aggregate_id: aggregate_id.to_owned(),
                expected: 0,
                actual: 1,
            }
        }

        impl FlakyStore {
            fn new(failing_loads: usize, failing_appends: usize) -> Self {
                Self {
                    inner: InMemoryEventStore::new(),
                    failing_loads: Arc::new(AtomicUsize::new(failing_loads)),
                    failing_appends: Arc::new(AtomicUsize::new(failing_appends)),
                    loads: Arc::default(),
                    appends: Arc::default(),
                    error: transient,
                    retry_allowed: true,
                }
            }

            fn take(counter: &AtomicUsize) -> bool {
                let mut left = counter.load(Ordering::SeqCst);
                while left > 0 {
                    match counter.compare_exchange(
                        left,
                        left - 1,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => return true,
                        Err(actual) => left = actual,
                    }
                }
                false
            }

            fn appends(&self) -> usize {
                self.appends.load(Ordering::SeqCst)
            }

            fn loads(&self) -> usize {
                self.loads.load(Ordering::SeqCst)
            }
        }

        #[async_trait]
        impl EventStore for FlakyStore {
            fn retry_allowed(&self) -> bool {
                self.retry_allowed
            }
            async fn append_request(&self, request: AppendRequest<'_>) -> EventStoreResult<()> {
                self.appends.fetch_add(1, Ordering::SeqCst);
                if Self::take(&self.failing_appends) {
                    return Err((self.error)(request.aggregate_id));
                }
                self.inner.append_request(request).await
            }
            async fn append(
                &self,
                aggregate_id: &str,
                version_check: VersionCheck,
                events: Vec<Event>,
            ) -> EventStoreResult<()> {
                self.inner.append(aggregate_id, version_check, events).await
            }
            async fn load_stream(
                &self,
                aggregate_type: &str,
                aggregate_id: &str,
            ) -> EventStoreResult<Vec<Event>> {
                self.loads.fetch_add(1, Ordering::SeqCst);
                if Self::take(&self.failing_loads) {
                    return Err(transient(aggregate_id));
                }
                self.inner.load_stream(aggregate_type, aggregate_id).await
            }
            async fn load_stream_from(
                &self,
                aggregate_type: &str,
                aggregate_id: &str,
                from: i64,
            ) -> EventStoreResult<Vec<Event>> {
                self.inner
                    .load_stream_from(aggregate_type, aggregate_id, from)
                    .await
            }
            async fn load_snapshot_for(
                &self,
                aggregate_type: &str,
                aggregate_id: &str,
            ) -> EventStoreResult<Option<Snapshot>> {
                self.inner
                    .load_snapshot_for(aggregate_type, aggregate_id)
                    .await
            }
            async fn load(&self, aggregate_id: &str) -> EventStoreResult<Vec<Event>> {
                self.inner.load(aggregate_id).await
            }
            async fn load_from(
                &self,
                aggregate_id: &str,
                from: i64,
            ) -> EventStoreResult<Vec<Event>> {
                self.inner.load_from(aggregate_id, from).await
            }
            async fn stream_all(&self, from: i64) -> EventStoreResult<Vec<Event>> {
                self.inner.stream_all(from).await
            }
            async fn get_version(&self, aggregate_id: &str) -> EventStoreResult<i64> {
                self.inner.get_version(aggregate_id).await
            }
        }

        /// Counts deliveries; fails every one when `fail` is set.
        #[derive(Clone, Default)]
        struct Deliveries {
            count: Arc<AtomicUsize>,
            fail: bool,
        }

        #[async_trait]
        impl EventBus for Deliveries {
            async fn publish(&self, _: Vec<Event>) -> EventBusResult<()> {
                if self.fail {
                    return Err(EventBusError::other("injected delivery failure"));
                }
                self.count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn subscribe(&mut self, _: Box<dyn EventHandler>) -> EventBusResult<()> {
                Ok(())
            }
        }

        fn bus(store: &FlakyStore, deliveries: &Deliveries) -> CommandBus<TallyAggregate> {
            CommandBus::new(Box::new(store.clone()), Box::new(deliveries.clone()))
        }

        fn command(id: &str) -> CounterCommand {
            CounterCommand {
                id: id.into(),
                increment: 1,
            }
        }

        #[tokio::test(start_paused = true)]
        async fn refused_writes_are_not_handled_or_retried() {
            let store = FlakyStore::new(0, 0);
            let deliveries = Deliveries::default();
            let refusing = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let refuse = refusing.clone();
            let plain = bus(&store, &deliveries);
            assert!(!plain.has_write_refusal());
            let bus = plain.with_write_refusal(move || refuse.load(Ordering::SeqCst));
            assert!(bus.has_write_refusal());
            let error = bus.dispatch(command("refused"), ctx()).await.unwrap_err();
            assert!(matches!(error, CommandBusError::WritesRefused), "{error}");
            assert!(error.is_writes_refused() && error.replica().is_writes_refused());
            assert!(!error.is_transient());
            assert_eq!(
                (handled("refused"), store.loads(), store.appends()),
                (0, 0, 0)
            );
            refusing.store(false, Ordering::SeqCst);
            bus.dispatch(command("refused"), ctx()).await.unwrap();
            assert_eq!((handled("refused"), store.appends()), (1, 1));
        }

        /// The store's own refusal, from a write guard.
        #[tokio::test(start_paused = true)]
        async fn a_refusing_store_is_not_tried_again() {
            let mut store = FlakyStore::new(0, 1);
            store.error = |_| EventStoreError::WritesRefused;
            let error = bus(&store, &Deliveries::default())
                .dispatch(command("refused-by-store"), ctx())
                .await
                .unwrap_err();
            assert!(error.is_writes_refused(), "{error}");
            assert_eq!(store.appends(), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn a_retry_asks_the_check_again() {
            let store = FlakyStore::new(0, 1);
            let appends = store.appends.clone();
            // Allowed until the first append has failed.
            let error = bus(&store, &Deliveries::default())
                .with_write_refusal(move || appends.load(Ordering::SeqCst) > 0)
                .dispatch(command("refused-later"), ctx())
                .await
                .unwrap_err();
            assert!(matches!(error, CommandBusError::WritesRefused), "{error}");
            assert_eq!((handled("refused-later"), store.appends()), (1, 1));
        }

        #[tokio::test]
        async fn erasure_is_refused() {
            let store = FlakyStore::new(0, 0);
            let bus = bus(&store, &Deliveries::default()).with_write_refusal(|| true);
            let error = bus.erase_subject("somebody").await.unwrap_err();
            assert!(matches!(error, EventStoreError::WritesRefused), "{error}");
        }

        #[tokio::test(start_paused = true)]
        async fn transient_append_failures_retry_the_whole_command() {
            let store = FlakyStore::new(0, 2);
            let deliveries = Deliveries::default();
            let events = bus(&store, &deliveries)
                .dispatch(command("retry-append"), ctx())
                .await
                .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(store.appends(), 3);
            assert_eq!(store.loads(), 3, "each attempt reloads");
            assert_eq!(handled("retry-append"), 3, "each attempt handles again");
            assert_eq!(deliveries.count.load(Ordering::SeqCst), 1, "delivered once");
            assert_eq!(store.inner.load("retry-append").await.unwrap().len(), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn transient_load_failures_are_retried() {
            let store = FlakyStore::new(2, 0);
            let deliveries = Deliveries::default();
            bus(&store, &deliveries)
                .dispatch(command("retry-load"), ctx())
                .await
                .unwrap();
            assert_eq!(store.loads(), 3);
            assert_eq!(store.appends(), 1);
            assert_eq!(handled("retry-load"), 1);
            assert_eq!(deliveries.count.load(Ordering::SeqCst), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn retries_stop_after_the_limit() {
            let store = FlakyStore::new(0, 100);
            let error = bus(&store, &Deliveries::default())
                .dispatch(command("exhausted"), ctx())
                .await
                .unwrap_err();
            assert!(
                matches!(error, CommandBusError::AppendFailed { ref source, .. } if source.is_transient()),
                "{error:?}"
            );
            assert!(error.is_transient());
            assert_eq!(
                store.appends(),
                RetryPolicy::default().max_retries as usize + 1
            );
        }

        #[tokio::test(start_paused = true)]
        async fn budget_stops_retrying_early() {
            let store = FlakyStore::new(0, 100);
            let policy = RetryPolicy {
                max_retries: 20,
                max_delay: Duration::from_millis(100),
                budget: Duration::from_millis(150),
                ..RetryPolicy::default()
            };
            let started = tokio::time::Instant::now();
            let error = bus(&store, &Deliveries::default())
                .with_retry_policy(policy)
                .dispatch(command("budget"), ctx())
                .await
                .unwrap_err();
            assert!(error.is_transient());
            assert!(store.appends() < 21, "{}", store.appends());
            assert!(started.elapsed() <= Duration::from_millis(150));
        }

        #[tokio::test(start_paused = true)]
        async fn concurrency_conflicts_are_never_retried() {
            let mut store = FlakyStore::new(0, 1);
            store.error = conflict;
            let error = bus(&store, &Deliveries::default())
                .dispatch(command("conflict"), ctx())
                .await
                .unwrap_err();
            assert!(!error.is_transient());
            assert!(matches!(
                error,
                CommandBusError::AppendFailed {
                    source: EventStoreError::ConcurrencyConflict { .. },
                    ..
                }
            ));
            assert_eq!(store.appends(), 1);
        }

        /// The id the injected duplicate reports.
        const TAKEN: uuid::Uuid = uuid::Uuid::from_u128(7);

        fn duplicate(_: &str) -> EventStoreError {
            EventStoreError::DuplicateEvent { event_id: TAKEN }
        }

        #[tokio::test(start_paused = true)]
        async fn duplicate_event_is_not_retried() {
            let mut store = FlakyStore::new(0, 1);
            store.error = duplicate;
            let deliveries = Deliveries::default();
            let error = bus(&store, &deliveries)
                .dispatch(command("duplicate"), ctx())
                .await
                .unwrap_err();
            assert!(!error.is_transient());
            assert!(matches!(
                error,
                CommandBusError::AppendFailed {
                    source: EventStoreError::DuplicateEvent { event_id: TAKEN },
                    ..
                }
            ));
            assert_eq!(store.appends(), 1);
            assert_eq!(handled("duplicate"), 1);
            assert_eq!(deliveries.count.load(Ordering::SeqCst), 0);
        }

        #[tokio::test(start_paused = true)]
        async fn publish_failures_are_never_retried() {
            let store = FlakyStore::new(0, 0);
            let deliveries = Deliveries {
                fail: true,
                ..Deliveries::default()
            };
            let error = bus(&store, &deliveries)
                .dispatch(command("publish"), ctx())
                .await
                .unwrap_err();
            assert!(matches!(error, CommandBusError::PublishFailed { .. }));
            assert!(!error.is_transient());
            assert_eq!(store.appends(), 1);
            assert_eq!(handled("publish"), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn disabled_policy_and_guard_dispatch_once() {
            let store = FlakyStore::new(0, 1);
            let error = bus(&store, &Deliveries::default())
                .with_retry_policy(RetryPolicy::disabled())
                .dispatch(command("disabled"), ctx())
                .await
                .unwrap_err();
            assert!(error.is_transient());
            assert_eq!(store.appends(), 1);

            let mut store = FlakyStore::new(0, 1);
            store.retry_allowed = false;
            let error = bus(&store, &Deliveries::default())
                .dispatch(command("store-refuses"), ctx())
                .await
                .unwrap_err();
            assert!(error.is_transient());
            assert_eq!(store.appends(), 1);

            let store = FlakyStore::new(0, 1);
            let error = bus(&store, &Deliveries::default())
                .with_retry_guard(|| false)
                .dispatch(command("guarded"), ctx())
                .await
                .unwrap_err();
            assert!(error.is_transient());
            assert_eq!(store.appends(), 1);
        }

        #[test]
        fn transient_classification() {
            assert!(EventStoreError::transient("busy").is_transient());
            assert!(!EventStoreError::database("busy").is_transient());
            assert!(!conflict("a").is_transient());
            assert_eq!(
                EventStoreError::transient("busy").to_string(),
                EventStoreError::database("busy").to_string(),
                "displays like a database error"
            );
            let load = CommandBusError::LoadFailed {
                aggregate_id: "a".into(),
                source: EventStoreError::transient("busy"),
            };
            assert!(load.is_transient());
            assert!(!CommandBusError::other("x").is_transient());
        }
    }
}
