//! [`ArcLaravelEventBus`]: delivers Arc events only after the Laravel transaction commits,
//! before or after the response.

use std::str::FromStr;
use std::sync::{Arc, Mutex, PoisonError};

use arc_core::event::Event as ArcEvent;
use arc_core::event_bus::{
    EventBus, EventBusError, EventBusResult, EventHandler, InProcessEventBus,
};
use async_trait::async_trait;
use laravel::db;

use crate::delivery::{self, Job, Lane, Ticket};

/// The Laravel event that carries each committed Arc event to `#[listener]`s **after the
/// response**: the command returns right after the commit, and a background task delivers it.
///
/// This is the default timing. Listen to [`ArcEventCommitted`] instead when the listener must
/// finish before the command returns.
///
/// ```ignore
/// use arc_laravel::ArcEventDispatched;
/// use laravel::event::{Event, listener};
///
/// #[listener]
/// pub async fn on_arc_event(event: Event<ArcEventDispatched>) -> laravel::Result<()> {
///     if event.event.event_type == "AccountOpened" {
///         // send the welcome email, update a search index...
///     }
///     Ok(())
/// }
/// ```
#[derive(Debug, Clone, laravel::event::Event)]
pub struct ArcEventDispatched {
    /// The persisted Arc event, with its stored audit metadata and whole-second timestamp.
    pub event: ArcEvent,
}

/// The Laravel event that carries each committed Arc event to `#[listener]`s **before the
/// response**: it is dispatched right after the commit, and the command (or the
/// `db::transaction` around it) returns only once its listeners finished.
///
/// Listen to it when the response depends on the listener (a read model the next page shows,
/// for example). A listener that fails stops the delivery: the transaction returns an
/// `AfterCommitError` with the data committed, nothing after-response runs, and the event stays
/// pending for the relay.
///
/// ```ignore
/// #[listener]
/// pub async fn project_balance(event: Event<ArcEventCommitted>) -> laravel::Result<()> {
///     // runs before the command returns
///     Ok(())
/// }
/// ```
#[derive(Debug, Clone, laravel::event::Event)]
pub struct ArcEventCommitted {
    /// The persisted Arc event, with its stored audit metadata and whole-second timestamp.
    pub event: ArcEvent,
}

/// When [`ArcLaravelEventBus`] runs its after-response work: the inner Arc bus's handlers and
/// the [`ArcEventDispatched`] listeners (`ARC_EVENT_DELIVERY`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Delivery {
    /// In a background task once the commit's after-commit work is done, in commit order. The
    /// command doesn't wait for it. `after_response`.
    #[default]
    AfterResponse,
    /// Inline after the commit, before the command returns, as [`ArcEventCommitted`]
    /// listeners do. Concurrent commands then deliver inline and concurrently, with no order
    /// between commands. `before_response`.
    BeforeResponse,
}

impl FromStr for Delivery {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim() {
            "" | "after_response" => Ok(Self::AfterResponse),
            "before_response" => Ok(Self::BeforeResponse),
            other => Err(format!(
                "ARC_EVENT_DELIVERY must be `after_response` or `before_response`, not `{other}`"
            )),
        }
    }
}

/// An [`EventBus`] that never delivers inside an open transaction.
///
/// `publish` registers the delivery with `laravel::db::after_commit`: it runs once the
/// outermost transaction commits, right away when no transaction is open, and never after a
/// rollback. Each batch is delivered in two parts:
///
/// 1. **Before the response**, inline after the commit: the
///    [before-response bus](Self::with_before_response)'s Arc handlers, then one
///    [`ArcEventCommitted`] per event. A failure surfaces as the `AfterCommitError` that
///    `db::transaction` returns, with the data committed, and skips the second part.
/// 2. **After the response**, in a background task (`laravel::task::background`, which
///    graceful shutdown waits for): the inner bus's Arc handlers, then one
///    [`ArcEventDispatched`] per event. Batches run one at a time, in commit order, so each
///    aggregate's events arrive in sequence (a standalone command takes its place inside its
///    append transaction; see [`crate::LaravelCommandBus::with_event_bus`]). A failure is
///    reported to Laravel's error handler.
///    [`Delivery::BeforeResponse`] runs this part inline too.
///
/// Use it with `CommandBus::with_durable_publication()` (see [`crate::command_bus`]): the
/// store's acknowledgement of a batch waits for both parts, so an event whose delivery failed
/// (or never ran, because the process stopped) stays pending for
/// `arc_core::publication::relay_pending_publications`. A relay republishing an event whose
/// background delivery is still queued in this process skips it.
///
/// Both parts run in the committing task's Laravel context. An inner bus that spawns its own
/// tasks (the async lane of `TwoLaneEventBus`) runs them without that context, so those
/// handlers must not call Laravel helpers.
///
/// ```ignore
/// let mut search = InProcessEventBus::new();      // after the response
/// search.subscribe(Box::new(SearchIndexer)).await?;
/// let mut balances = InProcessEventBus::new();    // before the response
/// balances.subscribe(Box::new(BalanceProjector)).await?;
/// let bus = ArcLaravelEventBus::new(Arc::new(search)).with_before_response(Arc::new(balances));
/// ```
#[derive(Clone)]
pub struct ArcLaravelEventBus {
    inner: Arc<dyn EventBus>,
    before_response: Option<Arc<dyn EventBus>>,
    delivery: Delivery,
    lane: Arc<Lane>,
}

impl Default for ArcLaravelEventBus {
    /// A bus whose inner Arc bus has no handlers: events reach Laravel listeners only.
    fn default() -> Self {
        Self::new(Arc::new(InProcessEventBus::new()))
    }
}

impl std::fmt::Debug for ArcLaravelEventBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArcLaravelEventBus")
            .field("delivery", &self.delivery)
            .field("before_response", &self.before_response.is_some())
            .finish_non_exhaustive()
    }
}

impl ArcLaravelEventBus {
    /// Wrap an Arc bus whose handlers run after the response. Subscribe its handlers before
    /// wrapping it.
    #[must_use]
    pub fn new(inner: Arc<dyn EventBus>) -> Self {
        Self {
            inner,
            before_response: None,
            delivery: Delivery::default(),
            lane: Arc::default(),
        }
    }

    /// Add an Arc bus whose handlers run before the response, inline after the commit and
    /// before any [`ArcEventCommitted`] listener. Subscribe its handlers first.
    #[must_use]
    pub fn with_before_response(mut self, bus: Arc<dyn EventBus>) -> Self {
        self.before_response = Some(bus);
        self
    }

    /// Choose when the inner bus and the [`ArcEventDispatched`] listeners run
    /// ([`Delivery::AfterResponse`] by default). `ArcConfig` reads it from
    /// `ARC_EVENT_DELIVERY`.
    #[must_use]
    pub fn with_delivery(mut self, delivery: Delivery) -> Self {
        self.delivery = delivery;
        self
    }

    /// When the inner bus and the [`ArcEventDispatched`] listeners run.
    #[must_use]
    pub fn delivery(&self) -> Delivery {
        self.delivery
    }

    /// The wrapped Arc bus, whose handlers run after the response (unless
    /// [`Delivery::BeforeResponse`]).
    #[must_use]
    pub fn inner(&self) -> &Arc<dyn EventBus> {
        &self.inner
    }

    /// The Arc bus whose handlers run before the response, if one was added.
    #[must_use]
    pub fn before_response_bus(&self) -> Option<&Arc<dyn EventBus>> {
        self.before_response.as_ref()
    }

    /// The lane that orders this bus's after-response batches.
    pub(crate) fn lane(&self) -> &Arc<Lane> {
        &self.lane
    }

    /// Part 1: before-response Arc handlers, then `ArcEventCommitted` listeners.
    async fn before_response(&self, events: &[ArcEvent]) -> laravel::Result<()> {
        if let Some(bus) = &self.before_response {
            bus.publish(events.to_vec()).await?;
        }
        for event in events {
            laravel::event::dispatch(ArcEventCommitted {
                event: event.clone(),
            })
            .await?;
        }
        Ok(())
    }

    /// Part 2: the inner bus's Arc handlers, then `ArcEventDispatched` listeners.
    async fn after_response(&self, events: &[ArcEvent]) -> laravel::Result<()> {
        self.inner.publish(events.to_vec()).await?;
        for event in events {
            laravel::event::dispatch(ArcEventDispatched {
                event: event.clone(),
            })
            .await?;
        }
        Ok(())
    }

    /// After the commit, with before-response delivery: both parts, inline. Tracked in the
    /// delivery registry, so the acknowledgement after it is dropped if it failed.
    async fn deliver_inline(&self, events: Vec<ArcEvent>) -> laravel::Result<()> {
        let (fresh, job) = delivery::begin(events.iter().map(|e| e.event_id).collect());
        let Some(mut job) = job else {
            return Ok(());
        };
        let events: Vec<ArcEvent> = events
            .into_iter()
            .filter(|event| fresh.contains(&event.event_id))
            .collect();
        let result = match self.before_response(&events).await {
            Ok(()) => self.after_response(&events).await,
            Err(error) => Err(error),
        };
        // The acknowledgement registers after this work, so none waits here yet.
        for ack in job.finish(result.is_ok()) {
            ack().await?;
        }
        result
    }

    /// After the commit, with after-response delivery: run part 1, then queue part 2.
    async fn deliver(&self, events: Vec<ArcEvent>, ticket: Ticket) -> laravel::Result<()> {
        let (fresh, job) = delivery::begin(events.iter().map(|e| e.event_id).collect());
        let Some(job) = job else {
            // Every event is already queued for delivery in this process.
            return Ok(());
        };
        let events: Vec<ArcEvent> = events
            .into_iter()
            .filter(|event| fresh.contains(&event.event_id))
            .collect();
        // A failure drops `job`, which records it, and `ticket`, which lets the lane go on.
        self.before_response(&events).await?;

        let queued = Arc::new(Mutex::new(Some(Queued {
            bus: self.clone(),
            events,
            ticket,
            job,
        })));
        let background = Arc::clone(&queued);
        // Boxed, like the after-commit callbacks in `publish`: outside a transaction (a relay
        // in a scheduled task, say) they run inline, nested inside Laravel's own task
        // wrappers, and each wrapper of an unboxed future holds (and, in a debug build, copies
        // on the stack) the whole delivery. Laravel's own wrappers box large futures since 0.5;
        // this keeps the delivery off a 2 MiB worker stack whatever wraps it.
        let started = laravel::task::background(Box::pin(async move {
            match take(&background) {
                Some(queued) => queued.run().await,
                None => Ok(()),
            }
        }));
        if let Err(error) = started {
            // Shutting down: deliver inline rather than leave the events for the relay.
            tracing::debug!(%error, "after-response delivery runs inline");
            if let Some(queued) = take(&queued) {
                queued.run().await?;
            }
        }
        Ok(())
    }
}

/// Runs a command's after-commit delivery. A grouped command's failure or panic is logged and
/// swallowed, so the rest of its batch's after-commit chain still runs; the events stay
/// pending for the relay. Otherwise the outcome is returned as is.
async fn report(
    grouped: bool,
    delivery: impl Future<Output = laravel::Result<()>>,
) -> laravel::Result<()> {
    if !grouped {
        return delivery.await;
    }
    if let Err(error) = laravel_core::errors::panic::catch(delivery).await {
        tracing::warn!(%error, "delivery of a grouped command failed or panicked; the events stay pending for the relay");
    }
    Ok(())
}

fn take(queued: &Mutex<Option<Queued>>) -> Option<Queued> {
    queued.lock().unwrap_or_else(PoisonError::into_inner).take()
}

/// A batch's after-response delivery, waiting for its turn in the lane.
struct Queued {
    bus: ArcLaravelEventBus,
    events: Vec<ArcEvent>,
    ticket: Ticket,
    job: Job,
}

impl Queued {
    async fn run(self) -> laravel::Result<()> {
        let Self {
            bus,
            events,
            ticket,
            mut job,
        } = self;
        ticket.wait().await;
        let result = bus.after_response(&events).await;
        drop(ticket);
        match result {
            Ok(()) => {
                for ack in job.finish(true) {
                    if let Err(error) = ack().await {
                        tracing::warn!(%error, "publication acknowledgement failed; the event stays pending");
                    }
                }
                Ok(())
            }
            Err(error) => {
                job.finish(false);
                tracing::warn!(%error, "after-response delivery failed; the events stay pending for the relay");
                Err(error)
            }
        }
    }
}

#[async_trait]
impl EventBus for ArcLaravelEventBus {
    async fn publish(&self, events: Vec<ArcEvent>) -> EventBusResult<()> {
        if events.is_empty() {
            return Ok(());
        }
        let bus = self.clone();
        // In a group-commit batch the after-commit work of every command shares one chain: a
        // failure or a panic of this command's delivery is reported instead, so the other
        // commands' work still runs. A panic unwinds through the delivery, dropping its job
        // (recorded as failed) and its ticket (the lane goes on). The delivery registry keeps
        // this command's acknowledgement from running after it.
        let grouped = crate::group::in_group();
        let registered = match self.delivery {
            Delivery::BeforeResponse => {
                // Boxed, as below: see `deliver`.
                db::after_commit(move || {
                    Box::pin(report(
                        grouped,
                        async move { bus.deliver_inline(events).await },
                    ))
                })
                .await
            }
            Delivery::AfterResponse => {
                // SQLite: a standalone command's store reserved the ticket inside its append
                // transaction, under SQLite's write lock (see `LaravelCommandBus`). Otherwise
                // (an application transaction or a group-commit batch, still open here, or a
                // publish outside a command) it is reserved now, still under the lock. Either
                // way tickets follow commit order, and a rollback drops the ticket with the
                // callback.
                //
                // PostgreSQL commits transactions concurrently, so no place reserved before
                // the commit follows commit order, and one reserved in a long application
                // transaction would hold every later delivery back. A standalone command's
                // store reserved the ticket right after its commit; otherwise it is reserved
                // once the commit is done, in this after-commit callback. Deliveries follow
                // the order commits completed, which keeps each stream (aggregate) in order,
                // because an append at a stream's next version can only commit after the
                // previous one did.
                let ticket = match delivery::take_reserved(&self.lane) {
                    Some(ticket) => Some(ticket),
                    None if delivery::reserve_after_commit() => None,
                    None => Some(self.lane.reserve()),
                };
                let lane = Arc::clone(&self.lane);
                db::after_commit(move || {
                    let ticket = ticket.unwrap_or_else(|| lane.reserve());
                    Box::pin(report(
                        grouped,
                        async move { bus.deliver(events, ticket).await },
                    ))
                })
                .await
            }
        };
        registered.map_err(|error| EventBusError::other(error.to_string()))
    }

    /// Handlers can't be added through the wrapper, because the inner bus is shared.
    /// Subscribe them on the inner bus before calling [`ArcLaravelEventBus::new`].
    async fn subscribe(&mut self, _handler: Box<dyn EventHandler>) -> EventBusResult<()> {
        Err(EventBusError::SubscriptionFailed {
            message: "subscribe handlers on the inner bus before wrapping it in \
                      ArcLaravelEventBus"
                .to_owned(),
        })
    }
}
