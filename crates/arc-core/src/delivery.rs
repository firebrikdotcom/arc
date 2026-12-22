//! # Delivery timing
//!
//! When [`CommandBus`](crate::command_bus::CommandBus) hands committed events to its
//! [`EventBus`](crate::event_bus::EventBus).
//!
//! - [`Delivery::BeforeResponse`] (the default): the bus runs inline after the append commits,
//!   and `dispatch` returns once every handler (and, with durable publication, the
//!   acknowledgement) finished. Read models are current when the command returns.
//! - [`Delivery::AfterResponse`] (opt-in, `ARC_EVENT_DELIVERY=after_response`): `dispatch`
//!   returns as soon as the append commits. A background tokio task publishes to the bus and
//!   acknowledges, one batch at a time per command bus: the events of one aggregate in commit
//!   order; batches of different aggregates can run in a different order than they
//!   committed. Read models the bus
//!   feeds are not up to date on return; register those projectors on a
//!   [before-response bus](crate::command_bus::CommandBus::with_before_response) instead.
//!
//! [`wait_for_deliveries`] waits for every background delivery of the process (tests, graceful
//! shutdown). A relay skips events whose delivery is still running in this process
//! ([`is_in_flight`]).

use std::collections::{BTreeSet, HashMap};
use std::str::FromStr;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use tokio::sync::watch;
use uuid::Uuid;

/// The environment variable read by [`Delivery::from_env`].
pub const DELIVERY_ENV: &str = "ARC_EVENT_DELIVERY";

/// When a command bus delivers committed events to its event bus.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Delivery {
    /// Inline after the commit, before `dispatch` returns (`before_response`). The default.
    #[default]
    BeforeResponse,
    /// In a background task after the commit, one batch at a time: the events of one aggregate
    /// in commit order, while batches of different aggregates can run in a different order
    /// than they committed. `dispatch` returns right after the commit (`after_response`).
    AfterResponse,
}

impl FromStr for Delivery {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "" | "before_response" => Ok(Self::BeforeResponse),
            "after_response" => Ok(Self::AfterResponse),
            other => Err(format!(
                "{DELIVERY_ENV} must be `before_response` or `after_response`, not `{other}`"
            )),
        }
    }
}

impl Delivery {
    /// Read [`DELIVERY_ENV`] (`ARC_EVENT_DELIVERY`). Unset or empty means
    /// [`Delivery::BeforeResponse`]; an unknown value is an error.
    pub fn from_env() -> Result<Self, String> {
        match std::env::var(DELIVERY_ENV) {
            Ok(value) => value.parse(),
            Err(std::env::VarError::NotPresent) => Ok(Self::default()),
            Err(error) => Err(format!("{DELIVERY_ENV}: {error}")),
        }
    }

    /// The configuration spelling: `before_response` or `after_response`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BeforeResponse => "before_response",
            Self::AfterResponse => "after_response",
        }
    }
}

struct Registry {
    /// Event ids whose delivery runs in this process, with a reference count.
    in_flight: Mutex<HashMap<Uuid, usize>>,
    /// Deliveries (jobs) not finished yet.
    jobs: watch::Sender<usize>,
}

fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(|| Registry {
        in_flight: Mutex::default(),
        jobs: watch::Sender::new(0),
    })
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether a delivery of `event_id` is running (or queued) in this process. A relay stops at
/// such an event instead of delivering it a second time.
pub fn is_in_flight(event_id: Uuid) -> bool {
    lock(&registry().in_flight).contains_key(&event_id)
}

/// Wait until every delivery started so far in this process has finished, acknowledgements
/// included. Use it in tests after `dispatch` with [`Delivery::AfterResponse`], and before a
/// process stops.
///
/// Don't call it from an event handler: a background delivery would wait for itself.
pub async fn wait_for_deliveries() {
    let mut jobs = registry().jobs.subscribe();
    // The sender is static, so this never fails.
    let _ = jobs.wait_for(|n| *n == 0).await;
}

/// A delivery registered in this process's registry: [`is_in_flight`] reports its events and
/// [`wait_for_deliveries`] waits for it until the guard drops. Created by [`track`].
#[must_use = "the delivery counts as finished as soon as the guard drops"]
pub struct InFlight {
    ids: Vec<Uuid>,
}

/// Register a delivery of `ids` that this process runs, until the returned guard drops.
///
/// For event buses that finish delivery after `EventBus::publish` returns (a background task
/// of their own): hold the guard until the delivery and its acknowledgements are done, so a
/// relay skips these events meanwhile and [`wait_for_deliveries`] waits for them.
pub fn track(ids: Vec<Uuid>) -> InFlight {
    {
        let mut in_flight = lock(&registry().in_flight);
        for id in &ids {
            *in_flight.entry(*id).or_default() += 1;
        }
    }
    registry().jobs.send_modify(|n| *n += 1);
    InFlight { ids }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        {
            let mut in_flight = lock(&registry().in_flight);
            for id in &self.ids {
                if let Some(count) = in_flight.get_mut(id) {
                    *count -= 1;
                    if *count == 0 {
                        in_flight.remove(id);
                    }
                }
            }
        }
        registry().jobs.send_modify(|n| *n = n.saturating_sub(1));
    }
}

/// One delivery's registration. Dropping it (after the delivery, a failure, or a panic) ends
/// it.
pub(crate) struct Job {
    /// Always `Some` until `drop`, which ends the lane's count first.
    registered: Option<InFlight>,
    lane: Arc<Lane>,
}

impl Job {
    pub(crate) fn begin(ids: Vec<Uuid>, lane: &Arc<Lane>) -> Self {
        let registered = track(ids);
        lane.jobs.send_modify(|n| *n += 1);
        Self {
            registered: Some(registered),
            lane: Arc::clone(lane),
        }
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        // The events leave the registry before the lane counts the job as finished, so a
        // relay after `CommandBus::wait_for_deliveries` sees them as no longer in flight.
        drop(self.registered.take());
        self.lane.jobs.send_modify(|n| *n = n.saturating_sub(1));
    }
}

/// The deliveries of one command bus: background batches run one at a time, in the order
/// their tickets were reserved.
pub(crate) struct Lane {
    state: Mutex<LaneState>,
    /// The ticket whose turn it is: every ticket below it has been released.
    turn: watch::Sender<u64>,
    /// Deliveries of this bus not finished yet.
    jobs: watch::Sender<usize>,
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
            jobs: watch::Sender::new(0),
        }
    }
}

impl Lane {
    /// Take the next place in the lane.
    pub(crate) fn reserve(self: &Arc<Self>) -> Ticket {
        let mut state = lock(&self.state);
        let number = state.next;
        state.next += 1;
        Ticket {
            lane: Arc::clone(self),
            number,
        }
    }

    fn release(&self, number: u64) {
        let mut state = lock(&self.state);
        state.released.insert(number);
        let mut turn = *self.turn.borrow();
        while state.released.remove(&turn) {
            turn += 1;
        }
        self.turn.send_replace(turn);
    }

    /// Wait until every delivery of this lane started so far has finished.
    pub(crate) async fn wait_idle(&self) {
        let mut jobs = self.jobs.subscribe();
        let _ = jobs.wait_for(|n| *n == 0).await;
    }
}

/// A place in a [`Lane`]. Dropping it lets the next ticket run.
pub(crate) struct Ticket {
    lane: Arc<Lane>,
    number: u64,
}

impl Ticket {
    /// Wait until every earlier ticket has been released.
    pub(crate) async fn wait(&self) {
        let mut turn = self.lane.turn.subscribe();
        let number = self.number;
        let _ = turn.wait_for(|turn| *turn >= number).await;
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.lane.release(self.number);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_configuration_values() {
        assert_eq!("".parse::<Delivery>().unwrap(), Delivery::BeforeResponse);
        assert_eq!(
            "before_response".parse::<Delivery>().unwrap(),
            Delivery::BeforeResponse
        );
        assert_eq!(
            " After_Response ".parse::<Delivery>().unwrap(),
            Delivery::AfterResponse
        );
        assert!("later".parse::<Delivery>().is_err());
        assert_eq!(Delivery::default(), Delivery::BeforeResponse);
    }

    #[tokio::test]
    async fn tickets_run_in_reservation_order_even_when_released_out_of_order() {
        let lane = Arc::new(Lane::default());
        let first = lane.reserve();
        let second = lane.reserve();
        let waiter = tokio::spawn(async move {
            second.wait().await;
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        drop(first);
        waiter.await.unwrap();
    }

    #[tokio::test]
    async fn a_job_is_in_flight_until_dropped() {
        let lane = Arc::new(Lane::default());
        let id = Uuid::new_v4();
        let job = Job::begin(vec![id], &lane);
        assert!(is_in_flight(id));
        drop(job);
        assert!(!is_in_flight(id));
        lane.wait_idle().await;
    }

    #[tokio::test]
    async fn a_tracked_delivery_is_in_flight_and_awaited_until_dropped() {
        let id = Uuid::new_v4();
        let guard = track(vec![id]);
        assert!(is_in_flight(id));
        let waiter = tokio::spawn(wait_for_deliveries());
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        drop(guard);
        assert!(!is_in_flight(id));
        tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
            .await
            .expect("the wait ends once the guard dropped")
            .unwrap();
    }
}
