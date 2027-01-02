//! Durable publication: the relay, and the in-memory half of cursor-based stores.
//!
//! ## Model
//!
//! A store that supports durable publication keeps, per aggregate type, a **cursor** (the
//! `events.id` below which every event was delivered) and a set of **acknowledgements** (ids
//! above the cursor already delivered). Every event of the type after the cursor without an
//! acknowledgement is pending, however it was appended: a new event is pending simply because
//! it sits after the cursor. The append transaction writes nothing for publication, except
//! that a type's first durable append in each process makes sure the cursor exists (see
//! [`PublicationLedger`]).
//!
//! Acknowledgements are buffered in memory ([`PublicationLedger`]) and persisted in batches by
//! a background flush (every [`DEFAULT_ACK_FLUSH_INTERVAL`] by default), which also moves the
//! cursor over the contiguous delivered run after it and deletes the acknowledgements it
//! passed. A crash loses only buffered acknowledgements, so those events are delivered again
//! (at least once, never skipped), always with their original event id.
//!
//! [`EventStore::pending_publications`] skips events younger than a grace window
//! ([`DEFAULT_PUBLICATION_GRACE`]), so a relay does not redeliver events whose delivery is
//! still running in another process; [`relay_pending_publications`] also stops at events
//! whose delivery runs in this process ([`crate::delivery::is_in_flight`]).
//!
//! Concurrent relays are safe under the same at-least-once contract and need no destructive
//! claim. Runtime adapters own relay scheduling and shutdown.

use crate::event_bus::{EventBus, EventBusError};
use crate::event_store::{EventStore, EventStoreError, EventStoreResult};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use thiserror::Error;
use uuid::Uuid;

/// How long a freshly appended event stays out of
/// [`EventStore::pending_publications`], so a relay does not redeliver events whose
/// delivery is still running.
pub const DEFAULT_PUBLICATION_GRACE: Duration = Duration::from_secs(5);

/// How long an acknowledgement may stay only in memory before a background flush persists
/// it, batched with every acknowledgement gathered meanwhile. Keep it well below the grace
/// window.
pub const DEFAULT_ACK_FLUSH_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Error)]
pub enum PublicationError {
    #[error("publication store failed: {0}")]
    Store(#[from] EventStoreError),
    #[error("event publication failed: {0}")]
    Publish(#[from] EventBusError),
}

/// Relay one bounded batch for one registered aggregate type.
///
/// Stops at the first event whose delivery is still running in this process, and on the
/// first publish failure, retaining every unacknowledged event for retry. Events delivered
/// before that are acknowledged in one [`EventStore::acknowledge_publications`] call.
pub async fn relay_pending_publications(
    store: &dyn EventStore,
    bus: &dyn EventBus,
    aggregate_type: &str,
    limit: usize,
) -> Result<usize, PublicationError> {
    let mut delivered = Vec::new();
    let mut failure = None;
    for event in store.pending_publications(aggregate_type, limit).await? {
        let event_id = event.event_id;
        if crate::delivery::is_in_flight(event_id) {
            break;
        }
        if let Err(error) = bus.publish(vec![event]).await {
            failure = Some(error);
            break;
        }
        delivered.push(event_id);
    }
    if !delivered.is_empty() {
        store.acknowledge_publications(&delivered).await?;
    }
    match failure {
        Some(error) => Err(error.into()),
        None => Ok(delivered.len()),
    }
}

/// The in-memory half of a cursor-based store, shared by every clone of the store.
///
/// - `stash` maps each event this process appended durably to its type and `events.id`,
///   until it is acknowledged.
/// - `acked` holds, per type, acknowledged ids not yet persisted.
/// - `seeded` holds the types whose cursor this process has made sure exists.
///
/// ## Seeding
///
/// A type's cursor is created inside the append transaction of its first durable event in
/// each process ([`Self::needs_seed`], [`Self::seeded`]), just below that event, and only ever
/// moved down by a later seed (SQLite: `INSERT OR IGNORE`, since its single writer commits in
/// id order; Postgres: `ON CONFLICT DO UPDATE SET last_event_id = LEAST(..)`). A crash right
/// after the commit therefore never leaves a committed durable event without a cursor.
///
/// ## Flushing
///
/// A store's flush, in one write transaction that excludes concurrent appends, visits each
/// type of [`Self::flush_types`]: it reads the cursor, persists [`Self::take_above`] as
/// acknowledgements in one statement, moves the cursor to the last event before the first
/// unacknowledged one, deletes the acknowledgements it passed, and after the commit reports
/// what it persisted with [`Self::flushed`]. Flushes of one process take turns
/// ([`Self::flush_turn`]), so the last flush of a server ends after every one before it. A store
/// whose database can stay silent for ever bounds the time that a flush holds its turn.
#[derive(Default)]
pub struct PublicationLedger {
    state: Mutex<LedgerState>,
    flushing: Arc<tokio::sync::Mutex<()>>,
}

/// A flush's turn, from [`PublicationLedger::flush_turn`]; dropping it lets the next one run.
#[must_use = "the next flush starts as soon as the turn drops"]
pub struct FlushTurn {
    _turn: tokio::sync::OwnedMutexGuard<()>,
}

#[derive(Default)]
struct LedgerState {
    stash: HashMap<Uuid, (String, i64)>,
    acked: HashMap<String, BTreeSet<i64>>,
    seeded: HashSet<String>,
    oldest_ack: Option<Instant>,
    flush_due: Option<Instant>,
}

impl LedgerState {
    fn has_unpersisted(&self) -> bool {
        self.acked.values().any(|ids| !ids.is_empty())
    }
}

/// What a committed flush wrote.
#[derive(Debug, Default)]
pub struct FlushOutcome {
    /// Acknowledgements persisted, as (aggregate type, `events.id`).
    pub persisted: Vec<(String, i64)>,
}

impl PublicationLedger {
    fn lock(&self) -> MutexGuard<'_, LedgerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wait for the flush that is running, if any, and keep others out until the returned turn
    /// drops. A store takes it before [`Self::flush_types`] and holds it until its transaction has
    /// ended and [`Self::flushed`] was called, also when the caller is cancelled: a flush that
    /// writes on a blocking thread moves the turn there.
    pub async fn flush_turn(&self) -> FlushTurn {
        FlushTurn {
            _turn: Arc::clone(&self.flushing).lock_owned().await,
        }
    }

    /// Whether this process still has to seed the type's cursor in its next durable append
    /// transaction.
    pub fn needs_seed(&self, aggregate_type: &str) -> bool {
        !self.lock().seeded.contains(aggregate_type)
    }

    /// The append that seeded the type's cursor committed.
    pub fn seeded(&self, aggregate_type: &str) {
        self.lock().seeded.insert(aggregate_type.to_owned());
    }

    /// Remember events appended durably, once their transaction committed.
    pub fn appended(&self, aggregate_type: &str, inserted: &[(Uuid, i64)]) {
        let mut state = self.lock();
        for (event_id, id) in inserted {
            state
                .stash
                .insert(*event_id, (aggregate_type.to_owned(), *id));
        }
    }

    /// Move a stashed event to the acknowledgements. Returns `false` when this process did
    /// not append it (the store must look up its type and id and call [`Self::acknowledge`]).
    pub fn acknowledge_stashed(&self, event_id: Uuid) -> bool {
        let mut state = self.lock();
        let Some((aggregate_type, id)) = state.stash.remove(&event_id) else {
            return false;
        };
        state.acked.entry(aggregate_type).or_default().insert(id);
        state.oldest_ack.get_or_insert_with(Instant::now);
        true
    }

    /// Record an acknowledgement of an event appended elsewhere.
    pub fn acknowledge(&self, aggregate_type: String, id: i64) {
        let mut state = self.lock();
        state.acked.entry(aggregate_type).or_default().insert(id);
        state.oldest_ack.get_or_insert_with(Instant::now);
    }

    /// The types with acknowledgements waiting to be persisted (only `only`, when given).
    pub fn flush_types(&self, only: Option<&str>) -> Vec<String> {
        self.lock()
            .acked
            .iter()
            .filter(|(t, ids)| !ids.is_empty() && only.is_none_or(|only| only == t.as_str()))
            .map(|(t, _)| t.clone())
            .collect()
    }

    /// Forget stashed and acknowledged ids at or below the committed `cursor`, and return the
    /// acknowledged ids above it, to persist.
    pub fn take_above(&self, aggregate_type: &str, cursor: i64) -> Vec<i64> {
        let mut state = self.lock();
        state
            .stash
            .retain(|_, (t, id)| t != aggregate_type || *id > cursor);
        match state.acked.get_mut(aggregate_type) {
            Some(ids) => {
                *ids = ids.split_off(&(cursor.saturating_add(1)));
                ids.iter().copied().collect()
            }
            None => Vec::new(),
        }
    }

    /// The type's cursor row is missing (a database reset under a running process): drop its
    /// acknowledgements (nothing of it is pending) and let the next durable append reseed it.
    pub fn discard(&self, aggregate_type: &str) {
        let mut state = self.lock();
        state.acked.remove(aggregate_type);
        state.seeded.remove(aggregate_type);
    }

    /// The type's cursor row is missing: let the next durable append reseed it.
    pub fn unseed(&self, aggregate_type: &str) {
        self.lock().seeded.remove(aggregate_type);
    }

    /// Apply a committed flush: forget persisted acknowledgements.
    pub fn flushed(&self, outcome: &FlushOutcome) {
        let mut state = self.lock();
        for (aggregate_type, id) in &outcome.persisted {
            if let Some(ids) = state.acked.get_mut(aggregate_type) {
                ids.remove(id);
            }
        }
        state.acked.retain(|_, ids| !ids.is_empty());
        if !state.has_unpersisted() {
            state.oldest_ack = None;
        }
    }

    /// Whether acknowledgements wait only in memory.
    pub fn has_unpersisted(&self) -> bool {
        self.lock().has_unpersisted()
    }

    /// After an acknowledgement: how long until the oldest unpersisted one is `interval`
    /// old, or `None` when nothing waits.
    fn flush_wait(&self, interval: Duration) -> Option<Duration> {
        let mut state = self.lock();
        if !state.has_unpersisted() {
            return None;
        }
        let oldest = *state.oldest_ack.get_or_insert_with(Instant::now);
        Some(interval.saturating_sub(oldest.elapsed()))
    }

    /// Claim a flush due at `due`; `false` when one already scheduled runs by then.
    fn claim(&self, due: Instant) -> bool {
        let mut state = self.lock();
        if state.flush_due.is_some_and(|scheduled| scheduled <= due) {
            return false;
        }
        state.flush_due = Some(due);
        true
    }

    fn release_due(&self) {
        let mut state = self.lock();
        if state
            .flush_due
            .is_some_and(|scheduled| scheduled <= Instant::now())
        {
            state.flush_due = None;
        }
    }
}

/// Run `flush` in a background tokio task once the oldest unpersisted acknowledgement is
/// `interval` old, unless a flush already scheduled runs by then. A failed flush (a lock
/// timeout, the database being down) keeps the acknowledgements buffered and is retried every
/// `interval` while any remain. Runs inline outside a tokio runtime.
pub async fn schedule_ack_flush<F, Fut>(
    ledger: &Arc<PublicationLedger>,
    interval: Duration,
    flush: F,
) where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = EventStoreResult<()>> + Send + 'static,
{
    let Some(wait) = ledger.flush_wait(interval) else {
        return;
    };
    if !ledger.claim(Instant::now() + wait) {
        return;
    }
    let ledger = Arc::clone(ledger);
    let task = async move {
        let mut wait = wait;
        loop {
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
            // From here on a new acknowledgement schedules a flush of its own.
            ledger.release_due();
            match flush().await {
                Ok(()) => break,
                Err(error) => {
                    tracing::warn!(%error, "background publication flush failed; acknowledgements stay buffered and are retried");
                }
            }
            wait = interval.max(Duration::from_millis(10));
            if !ledger.has_unpersisted() || !ledger.claim(Instant::now() + wait) {
                break;
            }
        }
    };
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => {
            runtime.spawn(task);
        }
        Err(_) => task.await,
    }
}

/// Whether an event stamped at `stamped_us` is still inside the grace window ending at
/// `now_us`. A future stamp is not, so it never holds back the events after it.
pub fn within_grace(stamped_us: i64, now_us: i64, grace: Duration) -> bool {
    let grace = i64::try_from(grace.as_micros()).unwrap_or(i64::MAX);
    stamped_us > now_us.saturating_sub(grace) && stamped_us <= now_us
}

/// [`within_grace`] against the current time.
pub fn in_grace_window(stamped_us: i64, grace: Duration) -> bool {
    within_grace(stamped_us, crate::audit::now_us(), grace)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ledger_tracks_stash_acks_and_seeding() {
        let ledger = PublicationLedger::default();
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        assert!(ledger.needs_seed("User"));
        ledger.appended("User", &[(a, 10), (b, 11)]);
        ledger.seeded("User");
        assert!(!ledger.needs_seed("User"));
        assert!(ledger.flush_types(None).is_empty());

        assert!(ledger.acknowledge_stashed(a));
        assert!(!ledger.acknowledge_stashed(Uuid::new_v4()));
        assert!(ledger.has_unpersisted());
        assert_eq!(ledger.flush_types(Some("User")), vec!["User".to_string()]);
        assert!(ledger.flush_types(Some("Order")).is_empty());
        assert_eq!(ledger.take_above("User", 9), vec![10]);
        ledger.flushed(&FlushOutcome {
            persisted: vec![("User".into(), 10)],
        });
        assert!(!ledger.has_unpersisted());
        // The cursor passing 11 forgets it.
        assert!(ledger.take_above("User", 11).is_empty());
        assert!(!ledger.acknowledge_stashed(b));
    }

    #[test]
    fn grace_window_ignores_future_stamps() {
        let grace = Duration::from_secs(5);
        assert!(within_grace(9_000_000, 10_000_000, grace));
        assert!(!within_grace(1_000_000, 10_000_000, grace));
        assert!(!within_grace(11_000_000, 10_000_000, grace));
    }
}
