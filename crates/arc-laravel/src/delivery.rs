//! Bookkeeping for after-response delivery: the per-bus [`Lane`] that keeps background
//! batches in commit order, and the process-wide registry that holds each event's
//! acknowledgement until its background delivery succeeded.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::watch;
use uuid::Uuid;

/// Work that records an event as delivered: the store's acknowledgement, run once the event's
/// background delivery succeeded.
pub(crate) type Ack =
    Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = laravel::Result<()>> + Send>> + Send>;

/// How long a finished delivery is remembered for an acknowledgement that arrives after it.
/// The acknowledgement normally follows within the same commit's callbacks.
const FINISHED_TTL: Duration = Duration::from_secs(60);

enum Entry {
    /// Background delivery queued or running; acknowledgements wait here.
    InFlight(Vec<Ack>),
    Delivered(Instant),
    Failed(Instant),
}

#[derive(Default)]
struct Entries {
    map: HashMap<Uuid, Entry>,
    finished: VecDeque<(Instant, Uuid)>,
}

struct Registry {
    entries: Mutex<Entries>,
    /// Background deliveries not finished yet, acknowledgements included.
    in_flight: watch::Sender<usize>,
}

static REGISTRY: LazyLock<Registry> = LazyLock::new(|| Registry {
    entries: Mutex::default(),
    in_flight: watch::Sender::new(0),
});

fn entries() -> MutexGuard<'static, Entries> {
    REGISTRY
        .entries
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// A batch of events whose background delivery was queued. Dropping it without
/// [`finish`](Self::finish) (a panic, or the shutdown deadline) counts as a failed delivery.
///
/// It also registers the batch in `arc_core::delivery`, so a core relay stops at these
/// events and `arc_core::delivery::wait_for_deliveries` waits for them, until it drops.
pub(crate) struct Job {
    ids: Vec<Uuid>,
    finished: bool,
    /// Always `Some` until `drop`, which releases it after the outcome is settled.
    core: Option<arc_core::delivery::InFlight>,
}

/// Start tracking the background delivery of `ids`. Returns the ids not already in flight (a
/// relay republishing an event whose delivery is still queued skips it) and their [`Job`],
/// or `None` when every id is in flight.
pub(crate) fn begin(ids: Vec<Uuid>) -> (Vec<Uuid>, Option<Job>) {
    let mut entries = entries();
    let fresh: Vec<Uuid> = ids
        .into_iter()
        .filter(|id| !matches!(entries.map.get(id), Some(Entry::InFlight(_))))
        .collect();
    if fresh.is_empty() {
        return (fresh, None);
    }
    for id in &fresh {
        entries.map.insert(*id, Entry::InFlight(Vec::new()));
    }
    drop(entries);
    REGISTRY.in_flight.send_modify(|n| *n += 1);
    let core = arc_core::delivery::track(fresh.clone());
    (
        fresh.clone(),
        Some(Job {
            ids: fresh,
            finished: false,
            core: Some(core),
        }),
    )
}

impl Job {
    /// Record the outcome. Returns the acknowledgements to run when `delivered`; after a
    /// failure they are dropped, so the events stay pending for the relay.
    pub(crate) fn finish(&mut self, delivered: bool) -> Vec<Ack> {
        self.finished = true;
        settle(&self.ids, delivered)
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        if !self.finished {
            settle(&self.ids, false);
        }
        // Released once the delivery and its acknowledgements are done, and before this
        // registry's waiters wake, so a relay after `wait_for_deliveries` sees nothing in
        // flight.
        drop(self.core.take());
        REGISTRY.in_flight.send_modify(|n| *n = n.saturating_sub(1));
    }
}

fn settle(ids: &[Uuid], delivered: bool) -> Vec<Ack> {
    let now = Instant::now();
    let mut entries = entries();
    prune(&mut entries, now);
    let mut acks = Vec::new();
    for id in ids {
        let finished = if delivered {
            Entry::Delivered(now)
        } else {
            Entry::Failed(now)
        };
        if let Some(Entry::InFlight(waiting)) = entries.map.insert(*id, finished)
            && delivered
        {
            acks.extend(waiting);
        }
        entries.finished.push_back((now, *id));
    }
    acks
}

fn prune(entries: &mut Entries, now: Instant) {
    while let Some(&(at, id)) = entries.finished.front() {
        if now.duration_since(at) < FINISHED_TTL {
            break;
        }
        entries.finished.pop_front();
        if matches!(entries.map.get(&id), Some(Entry::Delivered(t) | Entry::Failed(t)) if *t == at)
        {
            entries.map.remove(&id);
        }
    }
}

/// Hand `ack` to the event's background delivery. Returns it back when it must run now: the
/// event isn't delivered in the background, or its delivery already succeeded. Keeps it until
/// the delivery finishes while one is in flight, and drops it when the delivery failed.
pub(crate) fn defer_ack(id: Uuid, ack: Ack) -> Option<Ack> {
    let mut entries = entries();
    match entries.map.get_mut(&id) {
        None => Some(ack),
        Some(Entry::InFlight(waiting)) => {
            waiting.push(ack);
            None
        }
        Some(Entry::Delivered(_)) => {
            entries.map.remove(&id);
            Some(ack)
        }
        Some(Entry::Failed(_)) => {
            entries.map.remove(&id);
            None
        }
    }
}

/// Wait until every after-response delivery queued so far in this process has finished,
/// including the acknowledgements of the ones that succeeded. These deliveries are also
/// registered in `arc_core::delivery`, so `arc_core::delivery::wait_for_deliveries` and
/// [`LaravelCommandBus::wait_for_deliveries`](crate::LaravelCommandBus::wait_for_deliveries)
/// wait for them too.
///
/// Acknowledgements are then in memory; the store persists them within
/// `ARC_PUBLICATION_ACK_FLUSH_MS`, or right away with `flush_publication_cursor()`. Use it in
/// tests, after the command (and its `db::transaction`) returned:
///
/// ```ignore
/// commands.dispatch(command, context).await?;
/// arc_laravel::wait_for_deliveries().await;
/// // every `ArcEventDispatched` listener and after-response Arc handler has run
/// ```
///
/// Don't call it inside a transaction that dispatched commands, or from a listener or handler
/// that a background delivery runs: it would wait for itself.
pub async fn wait_for_deliveries() {
    let mut in_flight = REGISTRY.in_flight.subscribe();
    // The sender is static, so this never fails.
    let _ = in_flight.wait_for(|n| *n == 0).await;
}

/// The background deliveries of one bus (and its clones), run one batch at a time in the
/// order their tickets were reserved.
pub(crate) struct Lane {
    state: Mutex<LaneState>,
    /// The ticket whose turn it is: every ticket below it has been released.
    turn: watch::Sender<u64>,
}

#[derive(Default)]
struct LaneState {
    next: u64,
    released: BTreeSet<u64>,
}

impl Default for Lane {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            turn: watch::Sender::new(0),
        }
    }
}

impl Lane {
    /// Take the next place in the lane.
    pub(crate) fn reserve(self: &Arc<Self>) -> Ticket {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let number = state.next;
        state.next += 1;
        Ticket {
            lane: Arc::clone(self),
            number,
        }
    }

    fn release(&self, number: u64) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.released.insert(number);
        let mut turn = *self.turn.borrow();
        while state.released.remove(&turn) {
            turn += 1;
        }
        self.turn.send_replace(turn);
    }
}

/// A place in a [`Lane`]. Dropping it (after its delivery, or with a rolled-back
/// transaction's after-commit work) lets the next ticket run.
pub(crate) struct Ticket {
    lane: Arc<Lane>,
    number: u64,
}

impl Ticket {
    /// Wait until every earlier ticket has been released.
    pub(crate) async fn wait(&self) {
        let mut turn = self.lane.turn.subscribe();
        let number = self.number;
        // The lane outlives the ticket, so the sender can't be dropped.
        let _ = turn.wait_for(|turn| *turn >= number).await;
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.lane.release(self.number);
    }
}

/// A dispatch's slot for the lane ticket its store reserves inside the append transaction.
/// It lives in the dispatch future (a task-local), so a cancelled request, a failed append or
/// a failed before-response bus drops the ticket with the future and lets the lane go on.
pub(crate) struct Reservation {
    lane: Arc<Lane>,
    ticket: Mutex<Option<Ticket>>,
}

tokio::task_local! {
    static RESERVATION: Arc<Reservation>;
}

/// Run `f` (a command's dispatch) with a reservation slot for `lane`.
pub(crate) async fn with_reservation<F: Future>(lane: Arc<Lane>, f: F) -> F::Output {
    let slot = Reservation {
        lane,
        ticket: Mutex::new(None),
    };
    RESERVATION.scope(Arc::new(slot), f).await
}

/// Called by the store inside a root SQLite append transaction, while it holds the write lock
/// (on PostgreSQL, right after the root append commits): reserve the dispatch's lane ticket
/// now, so tickets follow commit order. Replaces a ticket
/// a rolled-back attempt reserved. Does nothing outside [`with_reservation`].
pub(crate) fn reserve_in_append() {
    let _ = RESERVATION.try_with(|slot| slot.reserve());
}

/// The running dispatch's reservation slot, for after-commit work: Laravel runs a root
/// commit's callbacks in a task of their own, where the task-local isn't visible.
pub(crate) fn current_reservation() -> Option<Arc<Reservation>> {
    RESERVATION.try_with(Arc::clone).ok()
}

impl Reservation {
    /// Take the slot's lane ticket now, releasing a retried attempt's ticket first.
    pub(crate) fn reserve(&self) {
        let mut ticket = self.ticket.lock().unwrap_or_else(PoisonError::into_inner);
        drop(ticket.take());
        *ticket = Some(self.lane.reserve());
    }
}

/// Whether after-response tickets are reserved once the commit is done rather than when the
/// events are published: on PostgreSQL (the application's default connection, the one
/// `db::transaction` uses), whose transactions commit concurrently.
pub(crate) fn reserve_after_commit() -> bool {
    laravel::db::default_connection()
        .is_ok_and(|connection| connection.driver() == laravel::db::Driver::Postgres)
}

/// The ticket the store reserved for this dispatch on `lane`, if any.
pub(crate) fn take_reserved(lane: &Arc<Lane>) -> Option<Ticket> {
    RESERVATION
        .try_with(|slot| {
            if !Arc::ptr_eq(&slot.lane, lane) {
                return None;
            }
            slot.ticket
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
        })
        .ok()
        .flatten()
}
