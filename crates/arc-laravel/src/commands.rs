//! [`LaravelCommandBus`]: Arc's `CommandBus` with opt-in group commit for standalone commands.

use std::ops::Deref;
use std::sync::{Arc, Mutex, PoisonError};

use arc_core::aggregate::{Aggregate, Command};
use arc_core::command_bus::{
    CommandBus, CommandBusError, CommandBusResult, CommandContext, SnapshotPolicy,
};
use arc_core::event::Event;
use arc_core::retry::RetryPolicy;
use tokio::sync::oneshot;

use crate::LaravelEventStore;
use crate::bus::{ArcLaravelEventBus, Delivery};
use crate::delivery::{self, Lane};
use crate::group::{self, CommitError, Finish, Job, Pending};
use crate::store::{database_error, in_transaction};

/// Arc's [`CommandBus`] for a Laravel app, built by [`crate::command_bus`]. It derefs to the
/// `CommandBus`, and [`dispatch`](Self::dispatch) behaves the same, except that with the store's
/// [group commit](LaravelEventStore::with_group_commit) on, a command dispatched outside
/// any transaction is queued and committed together with other standalone commands, and that
/// transient database errors are retried here (never inside the caller's `db::transaction`)
/// rather than by the inner bus.
pub struct LaravelCommandBus<A: Aggregate> {
    inner: Arc<CommandBus<A>>,
    retry: RetryPolicy,
    store: LaravelEventStore,
    /// The after-response lane of the inner bus's `ArcLaravelEventBus`, whose ticket the store
    /// reserves inside a standalone command's append transaction.
    lane: Option<Arc<Lane>>,
}

impl<A: Aggregate> std::fmt::Debug for LaravelCommandBus<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaravelCommandBus")
            .field("aggregate_type", &A::aggregate_type())
            .field("group_commit", &self.store.group_commit())
            .field("retry_policy", &self.retry)
            .finish_non_exhaustive()
    }
}

impl<A: Aggregate> Deref for LaravelCommandBus<A> {
    type Target = CommandBus<A>;

    fn deref(&self) -> &CommandBus<A> {
        &self.inner
    }
}

impl<A: Aggregate + 'static> LaravelCommandBus<A>
where
    A::Command: 'static,
{
    /// Wrap `inner`, whose event store is `store` (group commit and the retry policy are read
    /// from `store`). The inner bus's own retries are turned off: this bus retries instead,
    /// outside any transaction.
    #[must_use]
    pub fn new(inner: CommandBus<A>, store: LaravelEventStore) -> Self {
        Self {
            inner: Arc::new(inner.with_retry_policy(RetryPolicy::disabled())),
            retry: store.retry_policy(),
            store,
            lane: None,
        }
    }

    /// Change how a command that failed with a transient database error (SQLite `BUSY`/`LOCKED`,
    /// PostgreSQL 40001, 40P01 or 55P03) is dispatched again; the default is the store's
    /// [`retry_policy`](LaravelEventStore::retry_policy). Inside an open transaction a command
    /// is never retried: the error reaches the caller, who can retry the whole transaction
    /// ([`crate::is_retryable`]).
    #[must_use]
    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry = policy;
        self
    }

    /// The retry policy for transient database errors. Shadows `CommandBus::retry_policy`,
    /// which is always disabled here.
    #[must_use]
    pub fn retry_policy(&self) -> RetryPolicy {
        self.retry
    }

    /// Run `callback` in a transaction on the store's connection, again from the start when the
    /// database was busy, under this bus's [retry policy](Self::retry_policy): the way to
    /// commit a model row and commands of this bus together. See
    /// [`LaravelEventStore::transaction_with_policy`] for the rules (what is retried, the
    /// SQLite write lock taken first, nesting, and that `callback` may run more than once).
    ///
    /// # Errors
    ///
    /// As [`LaravelEventStore::transaction_with_policy`].
    ///
    /// # Panics
    ///
    /// Panics outside a Laravel application context.
    pub async fn transaction<T, F>(&self, callback: F) -> laravel::Result<T>
    where
        F: AsyncFnOnce(&mut laravel::db::AnyTransaction<'_>) -> laravel::Result<T> + Clone,
    {
        self.store
            .transaction_with_policy(self.retry, callback)
            .await
    }

    /// Tell the bus which [`ArcLaravelEventBus`] the inner `CommandBus` publishes to: the bus
    /// given to it, or a clone of it. With [`Delivery::AfterResponse`] the store then reserves
    /// each standalone command's place in that bus's after-response lane inside the append
    /// transaction, so `ArcEventDispatched` listeners see commands in commit order.
    /// [`crate::command_bus`] calls it. Without it, a standalone command's place is reserved
    /// after its commit, and two concurrent commands can be delivered out of commit order.
    #[must_use]
    pub fn with_event_bus(mut self, bus: &ArcLaravelEventBus) -> Self {
        self.lane = (bus.delivery() == Delivery::AfterResponse).then(|| Arc::clone(bus.lane()));
        self
    }

    /// `CommandBus::with_snapshot_policy`, before the bus is shared.
    ///
    /// # Panics
    ///
    /// Panics when called after a dispatch is still holding the bus.
    #[must_use]
    pub fn with_snapshot_policy(self, policy: SnapshotPolicy) -> Self {
        let inner = Arc::into_inner(self.inner)
            .expect("with_snapshot_policy is called before the bus is used");
        Self {
            inner: Arc::new(inner.with_snapshot_policy(policy)),
            retry: self.retry,
            store: self.store,
            lane: self.lane,
        }
    }

    /// Wait until every after-response delivery started so far in this process has finished,
    /// acknowledgements included: [`crate::wait_for_deliveries`]. It waits for the whole
    /// process, not only this bus. Shadows `CommandBus::wait_for_deliveries`, which tracks
    /// only the core bus's own background lane and would return at once here.
    ///
    /// Don't call it inside a transaction that dispatched commands, or from a listener or
    /// handler that a background delivery runs: it would wait for itself.
    pub async fn wait_for_deliveries(&self) {
        crate::wait_for_deliveries().await;
    }

    /// `CommandBus::dispatch`. With group commit on and no transaction open, the command waits
    /// (at most the max wait) to join a batch: one transaction, this command in a savepoint of
    /// its own, one commit. It returns once the batch committed and its own after-commit work
    /// (before-response delivery) ran. Its own errors are its own; a failed commit fails every
    /// command of the batch with that error (`arc_laravel::is_retryable` when the database was
    /// busy).
    ///
    /// Outside a transaction, a command that failed with a transient database error (its own,
    /// or its batch's commit) runs again, whole, under the [retry policy](Self::retry_policy):
    /// `handle` may run more than once. A retried grouped command joins a new batch. Inside a
    /// transaction it runs once.
    ///
    /// # Errors
    ///
    /// As `CommandBus::dispatch`, plus `AppendFailed` when the batch's commit failed.
    pub async fn dispatch(
        &self,
        command: A::Command,
        context: CommandContext,
    ) -> CommandBusResult<Vec<Event>>
    where
        A::Command: Clone,
    {
        if !self.retry.is_enabled() {
            return self.dispatch_once(command, context).await;
        }
        if in_transaction() {
            let result = self.dispatch_once(command, context).await;
            if let Err(error) = &result
                && error.is_transient()
            {
                tracing::debug!(
                    retry_skipped = "app_transaction",
                    aggregate_type = A::aggregate_type(),
                    %error,
                    "transient error inside the caller's transaction is not retried"
                );
            }
            return result;
        }
        let aggregate_id = command.aggregate_id().to_owned();
        self.retry
            .run(
                A::aggregate_type(),
                &aggregate_id,
                || !in_transaction(),
                || self.dispatch_once(command.clone(), context.clone()),
            )
            .await
    }

    /// One attempt of [`dispatch`](Self::dispatch), without retrying.
    ///
    /// # Errors
    ///
    /// As [`dispatch`](Self::dispatch).
    pub async fn dispatch_once(
        &self,
        command: A::Command,
        context: CommandContext,
    ) -> CommandBusResult<Vec<Event>> {
        let Some(group) = self.store.group_commit() else {
            return dispatch_inner(&self.inner, self.lane.as_ref(), command, context).await;
        };
        if in_transaction() {
            return dispatch_inner(&self.inner, self.lane.as_ref(), command, context).await;
        }
        let aggregate_id = command.aggregate_id().to_owned();
        let (reply, outcome) = oneshot::channel();
        let job = Job::new(Box::new(Grouped {
            inner: Arc::clone(&self.inner),
            store: self.store.clone(),
            lane: self.lane.clone(),
            command,
            context,
            reply,
        }));
        if let Err(job) = self.store.writer().submit(&self.store, group, job) {
            // No background task can start (shutting down): a batch of one, here.
            group::run_batch(&self.store, vec![job]).await;
        }
        match outcome.await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => Err(CommandBusError::AppendFailed {
                aggregate_id,
                source: error.into_store_error(),
            }),
            Err(_) => Err(CommandBusError::other(
                "the group-commit writer stopped before the command finished",
            )),
        }
    }
}

/// `inner.dispatch_once` (the inner bus never retries), with a slot for the lane ticket its
/// store reserves when `lane` is set.
async fn dispatch_inner<A: Aggregate>(
    inner: &CommandBus<A>,
    lane: Option<&Arc<Lane>>,
    command: A::Command,
    context: CommandContext,
) -> CommandBusResult<Vec<Event>> {
    match lane {
        Some(lane) => {
            delivery::with_reservation(Arc::clone(lane), inner.dispatch_once(command, context))
                .await
        }
        None => inner.dispatch_once(command, context).await,
    }
}

type Reply = oneshot::Sender<Result<CommandBusResult<Vec<Event>>, CommitError>>;

struct Grouped<A: Aggregate> {
    inner: Arc<CommandBus<A>>,
    store: LaravelEventStore,
    lane: Option<Arc<Lane>>,
    command: A::Command,
    context: CommandContext,
    reply: Reply,
}

impl<A: Aggregate + 'static> Pending for Grouped<A>
where
    A::Command: 'static,
{
    fn run(self: Box<Self>) -> std::pin::Pin<Box<dyn Future<Output = Box<dyn Finish>> + Send>> {
        Box::pin(async move {
            let Grouped {
                inner,
                store,
                lane,
                command,
                context,
                reply,
            } = *self;
            let aggregate_id = command.aggregate_id().to_owned();
            let slot: Mutex<Option<CommandBusResult<Vec<Event>>>> = Mutex::default();
            let slot_ref = &slot;
            // A savepoint of the batch's transaction: a failing command rolls back alone.
            let saved = match store.any_connection() {
                Ok(connection) => {
                    connection
                        .transaction(async move |_| -> laravel::Result<()> {
                            let result =
                                dispatch_inner(&inner, lane.as_ref(), command, context).await;
                            let failed = result.is_err();
                            *slot_ref.lock().unwrap_or_else(PoisonError::into_inner) = Some(result);
                            if failed {
                                return Err(laravel::Error::msg("command failed"));
                            }
                            Ok(())
                        })
                        .await
                }
                Err(error) => Err(error),
            };
            let result = match (
                slot.into_inner().unwrap_or_else(PoisonError::into_inner),
                saved,
            ) {
                (Some(Err(error)), _) => Err(error),
                (Some(Ok(events)), Ok(())) => Ok(events),
                (_, Err(error)) => Err(CommandBusError::AppendFailed {
                    aggregate_id,
                    source: database_error(error),
                }),
                (None, Ok(())) => Err(CommandBusError::other("grouped command didn't run")),
            };
            Box::new(Outcome { result, reply }) as Box<dyn Finish>
        })
    }

    fn fail(self: Box<Self>, error: &CommitError) {
        let _ = self.reply.send(Err(error.clone()));
    }
}

struct Outcome {
    result: CommandBusResult<Vec<Event>>,
    reply: Reply,
}

impl Finish for Outcome {
    fn finish(self: Box<Self>, commit_error: Option<&CommitError>) {
        let reply = match commit_error {
            // A command that failed on its own reports its own error.
            Some(error) if self.result.is_ok() => Err(error.clone()),
            _ => Ok(self.result),
        };
        // The caller may have stopped waiting.
        let _ = self.reply.send(reply);
    }
}
