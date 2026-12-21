//! # Arc on Laravel for Rust
//!
//! Arc's event store and event bus on a Laravel for Rust SQLite or PostgreSQL connection, so
//! Arc event appends and Laravel model writes commit or roll back in one `db::transaction`.
//! The connection's driver picks the backend at run time; each needs its cargo feature
//! (`sqlite`, on by default, and `postgres`).
//!
//! - [`LaravelEventStore`] ([`LaravelSqliteEventStore`] is the same type): Arc's `EventStore`
//!   on Laravel's query API.
//! - [`ArcLaravelEventBus`]: delivers committed events to Arc handlers and to Laravel
//!   `#[listener]`s: after the response as [`ArcEventDispatched`] (the default), or before it
//!   as [`ArcEventCommitted`]. [`wait_for_deliveries`] waits for the after-response work.
//! - [`ArcServiceProvider`] and [`ArcConfig`]: configuration, migrations and services.
//! - [`command_bus`]: a `CommandBus` wired for durable, after-commit publication.
//! - Busy databases (SQLite `BUSY`/`LOCKED`, PostgreSQL 40001, 40P01, 55P03): a
//!   [`LaravelCommandBus`] runs the whole command again outside any transaction
//!   (`ARC_BUSY_RETRY_*`); inside the caller's transaction it cannot, so use [`transaction`]
//!   (or [`LaravelEventStore::transaction`]) for "model row + command in one transaction":
//!   it runs the whole transaction again under the same policy. [`is_retryable`] is the test
//!   for a loop of your own.
//!
//! See `docs/laravel.md` in the Arc repository for the full guide.

mod bus;
mod commands;
mod delivery;
mod group;
mod provider;
mod schema_lock;
mod sql;
mod store;
mod transaction;

#[cfg(not(any(feature = "sqlite", feature = "postgres")))]
compile_error!("arc-laravel needs a database backend: enable the `sqlite` or `postgres` feature");

pub use bus::{ArcEventCommitted, ArcEventDispatched, ArcLaravelEventBus, Delivery};
pub use commands::LaravelCommandBus;
pub use delivery::wait_for_deliveries;
pub use group::{DEFAULT_GROUP_WAIT, GroupCommit, MAX_GROUP_COMMANDS, MAX_GROUP_WAIT};
pub use provider::{ArcConfig, ArcServiceProvider, migrations};
#[cfg(feature = "postgres")]
#[doc(hidden)]
pub use schema_lock::SCHEMA_LOCK;
pub use schema_lock::SCHEMA_LOCK_TIMEOUT_ENV;
#[doc(hidden)]
pub use schema_lock::parse_schema_lock_timeout;
pub use store::{
    BUSY_PREFIX, DEFAULT_ACK_FLUSH_INTERVAL, DEFAULT_PUBLICATION_GRACE, LaravelEventStore,
    LaravelSqliteEventStore, OTHER_CONNECTION, RETRYABLE_PREFIX,
};
pub use transaction::{transaction, transaction_with_policy};

use arc_core::aggregate::Aggregate;
use arc_core::command_bus::CommandBus;
use arc_core::command_bus::CommandBusError;
use arc_core::event_store::{EventStoreError, EventStoreResult};

/// Whether `error` is a store error the database raised for a lost race, after which nothing
/// was written and the operation can be retried: SQLite `BUSY`/`LOCKED` (another connection
/// held the database's lock past the busy timeout; [`BUSY_PREFIX`]), or PostgreSQL's
/// serialization failure, deadlock or lock timeout ([`RETRYABLE_PREFIX`]). The same as
/// `error.is_transient()` ([`EventStoreError::Transient`]), kept for compatibility.
/// [`LaravelCommandBus`] retries such errors itself outside a transaction. Inside the caller's
/// `db::transaction` it doesn't, and Laravel's `db::transaction_with_attempts` can't see this
/// error (it reaches Laravel inside Arc's error type), so retry the whole transaction with
/// [`transaction`] (or a loop on [`is_retryable`]).
#[must_use]
pub fn is_busy(error: &EventStoreError) -> bool {
    error.is_transient()
}

/// Whether a `laravel::Error` returned by a transaction failed only because the database lost
/// a race, so running the whole transaction again, in a new one, is safe: an Arc error that
/// is transient ([`is_busy`]: SQLite `BUSY`/`LOCKED`, PostgreSQL 40001, 40P01 or 55P03), or the
/// database's own error of that kind, raw, as a plain model write that met a lock raises it
/// (SQLite `BUSY`/`LOCKED` with any extended code, PostgreSQL 40001, 40P01 or 55P03).
/// A `ConcurrencyConflict`, any other error, and an [`AfterCommitError`](laravel::db::AfterCommitError)
/// (the transaction committed) are not retryable.
///
/// [`transaction`] and [`LaravelEventStore::transaction`] already retry on this test; use it
/// for a loop of your own:
///
/// ```ignore
/// let mut attempts = 0;
/// loop {
///     match db::transaction(async |_| { /* models + commands.dispatch(..) */ Ok(()) }).await {
///         Err(error) if arc_laravel::is_retryable(&error) && attempts < 3 => attempts += 1,
///         result => break result,
///     }
/// }
/// ```
#[must_use]
pub fn is_retryable(error: &laravel::Error) -> bool {
    if error
        .downcast_ref::<laravel::db::AfterCommitError>()
        .is_some()
    {
        return false;
    }
    if let Some(error) = error.downcast_ref::<EventStoreError>() {
        return is_busy(error);
    }
    if let Some(error) = error.downcast_ref::<CommandBusError>() {
        return error.is_transient();
    }
    store::is_database_transient(error)
}

/// A `CommandBus` on `store` and `bus` with durable publication on, wrapped in a
/// [`LaravelCommandBus`] (which derefs to it) for the store's optional group commit.
///
/// Each dispatch appends the events and the aggregate's snapshot (every 5 events, Arc's default
/// `SnapshotPolicy`) in one transaction (a savepoint inside the caller's `db::transaction`),
/// registers delivery after the commit, and queues the acknowledgement (which lets the
/// publication cursor pass the events) behind that delivery, after-response part included. The
/// command's transaction writes no acknowledgement (a background flush does, in a short
/// transaction of its own), and a cursor row only once per type per process: the type's first
/// published append seeds it. A standalone command reserves its place in the bus's
/// after-response order inside its append transaction
/// ([`LaravelCommandBus::with_event_bus`]), so deliveries follow commit order on SQLite. On
/// PostgreSQL, which commits concurrently, the place is taken once the commit is done, and
/// deliveries follow commit order per stream (aggregate). Schedule
/// `arc_core::publication::relay_pending_publications(&store, &bus, A::aggregate_type(), n)`
/// to redeliver events whose delivery failed.
///
/// Transient database errors are retried by the returned bus, outside any transaction, under
/// the store's [`retry_policy`](LaravelEventStore::retry_policy) (the inner `CommandBus` never
/// retries); see [`LaravelCommandBus::with_retry_policy`].
///
/// # Errors
///
/// Never in practice: the store supports durable publication.
pub fn command_bus<A: Aggregate + 'static>(
    store: &LaravelEventStore,
    bus: &ArcLaravelEventBus,
) -> EventStoreResult<LaravelCommandBus<A>>
where
    A::Command: 'static,
{
    let inner = CommandBus::new(Box::new(store.clone()), Box::new(bus.clone()))
        .with_durable_publication()?;
    Ok(LaravelCommandBus::new(inner, store.clone()).with_event_bus(bus))
}
