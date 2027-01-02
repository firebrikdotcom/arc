//! Several commands, one commit.
//!
//! [`CommandBus::transaction`] runs a closure whose commands, possibly on different aggregates
//! and different command buses, are saved together or not at all.
//!
//! The closure does not run inside an open database transaction. Each
//! [`CommandTransaction::dispatch`] loads its aggregate, handles the command and keeps the new
//! events in memory; once the closure returned `Ok`, one database transaction checks every
//! version and writes everything ([`EventStore::append_batch`]). No lock is held while the
//! closure runs, and safety comes from the version checks, as in [`CommandBus::dispatch`].
//! See ADR 0007.

use crate::aggregate::{Aggregate, Command};
use crate::command_bus::{
    CommandBus, CommandBusError, CommandBusResult, CommandContext, Loaded, Outlet,
};
use crate::event::Event;
use crate::event_store::{
    AppendRequest, EventStore, EventStoreError, TransactionScope, VersionCheck,
};
use crate::personal::PersonalRecord;
use crate::snapshot::Snapshot;
use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<A: Aggregate> CommandBus<A> {
    /// Save the commands that `work` dispatches through its [`CommandTransaction`] in one
    /// database transaction: all of their events, or none.
    ///
    /// ```ignore
    /// let (accounts, ledger) = (&self.accounts, &self.ledger);
    /// accounts
    ///     .transaction(|tx| async move {
    ///         tx.dispatch(accounts, Withdraw { id: from, amount }, context.clone()).await?;
    ///         tx.dispatch(ledger, Record { amount }, context.clone()).await?;
    ///         Ok::<_, CommandBusError>(())
    ///     })
    ///     .await?;
    /// ```
    ///
    /// - **Nothing is saved** when `work` returns an error, when any of its commands failed
    ///   (even if `work` ignored that error: the first one is returned), when `work` returned
    ///   before every command finished and every clone of the transaction was dropped, or when a
    ///   version conflict, a duplicate event id or a database error stops the commit.
    /// - **One error leaves it open:** [`EventStoreError::CommitUnknown`] means that the
    ///   connection was lost while the database was committing. Everything is saved, or nothing
    ///   is, and nobody knows which ([`CommandBusError::is_commit_unknown`]). It is never
    ///   retried. Give the events fixed ids, so that sending the commands again is safe: see
    ///   "Safe retries" in `docs/command-bus.md`.
    /// - **Delivery starts after the commit**: each command's events go through its own bus, in
    ///   dispatch order, exactly as after [`dispatch`](Self::dispatch). A failing delivery does
    ///   not stop the later ones; the first failure is returned as
    ///   [`CommandBusError::CommittedDeliveryFailed`], which means that everything **is saved**.
    ///   `transaction` never returns that error otherwise, and it never returns its own
    ///   [`CommandBusError::PublishFailed`]. A caller
    ///   that is cancelled between the commit and the last delivery leaves the rest undelivered;
    ///   with [durable publication](Self::with_durable_publication), which is recommended for
    ///   transactions, the relay delivers it.
    /// - **`work` may run more than once.** When loading or committing failed with a transient
    ///   database error, everything runs again under this bus's
    ///   [`RetryPolicy`](crate::retry::RetryPolicy), as [`dispatch`](Self::dispatch) does for one
    ///   command. Keep side effects out of it. A version conflict is never retried.
    /// - Every command bus used must save to the same database, schema, signing key and write
    ///   guard as this one; another is refused before anything is written. The store must
    ///   support it (Arc's SQLite, PostgreSQL and in-memory stores do), or the first command
    ///   fails with [`EventStoreError::Unsupported`].
    /// - A command that returns no events writes nothing, so its aggregate's version is **not**
    ///   checked at the commit.
    /// - `bus.dispatch` inside `work` is not part of the transaction: it saves on its own. When
    ///   `work` passes its [`CommandBusError::PublishFailed`] on with `?`, `transaction` returns
    ///   that `PublishFailed`, and nothing of the transaction is saved (only that one dispatch
    ///   is). Use [`CommandTransaction::dispatch`] for commands that belong to the transaction.
    /// - Keep `work` short. The [publication grace](EventStore::pending_publications) of an event
    ///   counts from the moment its command was handled, not from the commit.
    ///
    /// # Errors
    ///
    /// The error `work` returned, or the [`CommandBusError`] that stopped the transaction.
    pub async fn transaction<T, E, F, Fut>(&self, work: F) -> Result<T, E>
    where
        F: Fn(CommandTransaction) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: From<CommandBusError>,
    {
        let outcome = self
            .retry_policy()
            .run(
                A::aggregate_type(),
                "(transaction)",
                || self.retry_allowed(),
                || attempt(&self.outlet, &work),
            )
            .await;
        match outcome {
            Ok(result) => result,
            Err(error) => Err(error.into()),
        }
    }
}

/// Run `work` once and commit. The outer error is the transaction's own; the inner result is
/// what `work` returned.
async fn attempt<T, E, F, Fut>(outlet: &Outlet, work: &F) -> CommandBusResult<Result<T, E>>
where
    F: Fn(CommandTransaction) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    outlet.check_writes()?;
    let store = &outlet.event_store;
    let tx = CommandTransaction::new(Arc::clone(store));
    let result = work(tx.clone()).await;
    // `work`'s future, and with it every handle that it did not give away, is gone by now.
    match (result, tx.close()) {
        // `E` is opaque, so whether to run again is decided on what the transaction recorded.
        (_, Err(failure)) if failure.is_transient() => Err(failure),
        (Err(error), _) => Ok(Err(error)),
        (Ok(_), Err(failure)) => Err(failure),
        (Ok(value), Ok(saves)) => {
            commit(store.as_ref(), saves).await?;
            Ok(Ok(value))
        }
    }
}

/// Write everything in one database transaction, then deliver.
async fn commit(store: &dyn EventStore, saves: Vec<Save>) -> CommandBusResult<()> {
    if saves.is_empty() {
        return Ok(());
    }
    for save in &saves {
        save.outlet.check_writes()?;
    }
    // Taken before the commit, as for a single command. All of them under one lock, so two
    // transactions are in the same order in every bus's lane and never wait for each other.
    let places: Vec<_> = {
        static ORDER: Mutex<()> = Mutex::new(());
        let _order = lock(&ORDER);
        saves
            .iter()
            .map(|save| {
                save.outlet
                    .reserve(save.events.iter().map(|e| e.event_id).collect())
            })
            .collect()
    };
    let requests = saves
        .iter()
        .map(|save| {
            AppendRequest::new(
                save.aggregate_type,
                &save.aggregate_id,
                save.version_check,
                save.events.clone(),
            )
            .with_snapshot(save.snapshot.clone())
            .with_queue_publication(save.outlet.durable_publication)
            .with_personal(save.personal.clone())
        })
        .collect();
    store
        .append_batch(requests)
        .await
        .map_err(|error| CommandBusError::AppendFailed {
            aggregate_id: error
                .index
                .and_then(|index| saves.get(index))
                .map(|save| save.aggregate_id.clone())
                .unwrap_or_default(),
            source: error.source,
        })?;

    // Committed: attempt every delivery, whatever happens to the ones before it.
    let mut first_failure = Ok(());
    for (save, place) in saves.into_iter().zip(places) {
        let delivered = save
            .outlet
            .deliver(&save.aggregate_id, save.events, place)
            .await;
        if let Err(error) = delivered {
            if first_failure.is_ok() {
                first_failure = Err(committed(error));
            } else {
                tracing::warn!(%error, "another delivery of a committed transaction failed");
            }
        }
    }
    first_failure
}

/// A delivery error of a committed transaction, told apart from a [`CommandBusError::PublishFailed`]
/// that `work` returned (from a `bus.dispatch` outside the transaction, which commits nothing).
fn committed(error: CommandBusError) -> CommandBusError {
    match error {
        CommandBusError::PublishFailed {
            aggregate_id,
            source,
        } => CommandBusError::CommittedDeliveryFailed {
            aggregate_id,
            source,
        },
        other => other,
    }
}

/// The commands of one [`CommandBus::transaction`] attempt. Clones are the same transaction; all
/// of them must be dropped when the closure returns, or nothing is saved.
#[derive(Clone)]
pub struct CommandTransaction {
    inner: Arc<Inner>,
}

struct Inner {
    store: Arc<dyn EventStore>,
    state: Mutex<State>,
}

struct State {
    closed: bool,
    /// Lent to the command that is running, so there is one at a time.
    buffer: Option<Buffer>,
    /// The first failure. Once set, nothing of this transaction can be saved.
    failure: Option<CommandBusError>,
}

#[derive(Default)]
struct Buffer {
    /// The transaction's own scope, read when its first command runs.
    scope: Option<TransactionScope>,
    /// Stores already found to be in that scope.
    admitted: Vec<Arc<dyn EventStore>>,
    /// The `Loaded<B>` of every stream used so far, with this transaction's events applied.
    streams: HashMap<(&'static str, String), Box<dyn Any + Send>>,
    saves: Vec<Save>,
}

/// One command's events, waiting for the commit.
struct Save {
    aggregate_type: &'static str,
    aggregate_id: String,
    version_check: VersionCheck,
    events: Vec<Event>,
    snapshot: Option<Snapshot>,
    personal: Vec<PersonalRecord>,
    outlet: Outlet,
}

impl CommandTransaction {
    fn new(store: Arc<dyn EventStore>) -> Self {
        Self {
            inner: Arc::new(Inner {
                store,
                state: Mutex::new(State {
                    closed: false,
                    buffer: Some(Buffer::default()),
                    failure: None,
                }),
            }),
        }
    }

    /// Handle `command` as part of the transaction. `bus` is the command bus of the command's
    /// aggregate: it loads the aggregate and later delivers the events.
    ///
    /// The returned events are **not saved yet**; they are when
    /// [`CommandBus::transaction`] returns. A later command on the same aggregate sees them.
    ///
    /// Commands run one at a time: await each one before you call `dispatch` for the next. The
    /// command counts from this call on, not from the first poll of the returned future.
    ///
    /// # Errors
    ///
    /// As [`CommandBus::dispatch`]; also when another command of the transaction is unfinished.
    /// After the first failure the transaction saves nothing, and every later call returns that
    /// failure. A call whose future is dropped before it finished (a timeout, say, or one that
    /// was never awaited) counts as a failure too.
    pub fn dispatch<'a, B: Aggregate + 'static>(
        &'a self,
        bus: &'a CommandBus<B>,
        command: B::Command,
        context: CommandContext,
    ) -> impl Future<Output = CommandBusResult<Vec<Event>>> + 'a {
        // Outside the future: the transaction has to know of a command that is never polled.
        let running = Running::begin(&self.inner);
        async move {
            let mut running = running?;
            let result = running
                .buffer
                .handle(&self.inner.store, bus, command, context)
                .await;
            running.finish(result.as_ref().err());
            result
        }
    }

    /// End the transaction and take what it wants to save. Only the last handle can: with
    /// another one alive, a command could still come, or be waiting in a task that was not
    /// awaited, and saving the others would be a partial save.
    fn close(self) -> CommandBusResult<Vec<Save>> {
        let state = match Arc::try_unwrap(self.inner) {
            Ok(inner) => inner.state.into_inner(),
            Err(shared) => {
                let mut state = lock(&shared.state);
                state.closed = true;
                return Err(state.failure.take().unwrap_or_else(|| {
                    CommandBusError::other(
                        "the command transaction was still in use when its closure returned: await every command and drop every clone before returning; nothing was saved",
                    )
                }));
            }
        }
        .unwrap_or_else(PoisonError::into_inner);
        match (state.failure, state.buffer) {
            (Some(failure), _) => Err(failure),
            (None, Some(buffer)) => Ok(buffer.saves),
            // Its future was leaked (`mem::forget`).
            (None, None) => Err(unfinished()),
        }
    }
}

fn unfinished() -> CommandBusError {
    CommandBusError::other(
        "a command of the transaction was never awaited, or was cancelled before it finished; nothing was saved",
    )
}

/// A dispatch in progress, holding the buffer. Dropped without [`finish`](Self::finish) (the
/// caller cancelled it or never awaited it, or it panicked), it stops the transaction: saving
/// the others would save only a part.
struct Running<'a> {
    inner: &'a Inner,
    buffer: Buffer,
    finished: bool,
}

impl<'a> Running<'a> {
    fn begin(inner: &'a Inner) -> CommandBusResult<Self> {
        let mut state = lock(&inner.state);
        if state.closed {
            return Err(CommandBusError::other(
                "the command transaction has already ended",
            ));
        }
        if let Some(failure) = &state.failure {
            return Err(failure.replica());
        }
        // Waiting for the other command could last for ever: when both are futures of one task,
        // nothing may poll that one again.
        let Some(buffer) = state.buffer.take() else {
            let error = CommandBusError::other(
                "a command was dispatched before another one of the transaction had finished: they run one at a time, so await each before the next; nothing was saved",
            );
            state.failure = Some(error.replica());
            return Err(error);
        };
        Ok(Self {
            inner,
            buffer,
            finished: false,
        })
    }

    fn finish(mut self, failure: Option<&CommandBusError>) {
        self.finished = true;
        let mut state = lock(&self.inner.state);
        state.buffer = Some(std::mem::take(&mut self.buffer));
        if let Some(failure) = failure {
            state.failure.get_or_insert_with(|| failure.replica());
        }
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        if !self.finished {
            lock(&self.inner.state)
                .failure
                .get_or_insert_with(unfinished);
        }
    }
}

impl Buffer {
    async fn handle<B: Aggregate + 'static>(
        &mut self,
        store: &Arc<dyn EventStore>,
        bus: &CommandBus<B>,
        command: B::Command,
        context: CommandContext,
    ) -> CommandBusResult<Vec<Event>> {
        let aggregate_type = B::aggregate_type();
        let aggregate_id = command.aggregate_id().to_string();
        bus.outlet.check_writes()?;
        self.admit(store, bus, &aggregate_id).await?;

        let stream = (aggregate_type, aggregate_id.clone());
        let mut loaded: Loaded<B> = match self.streams.remove(&stream) {
            Some(loaded) => *loaded.downcast().map_err(|_| {
                CommandBusError::other(format!(
                    "two aggregates in one transaction share the type name '{aggregate_type}'"
                ))
            })?,
            None => bus.load(&aggregate_id).await?,
        };
        let (events, personal) = loaded
            .decide(store.as_ref(), &aggregate_id, command, context)
            .await?;
        if !events.is_empty() {
            let version_check = loaded.version_check();
            let snapshot_due = bus.snapshot_due(&loaded, &events);
            loaded.fold(&events);
            let snapshot = if snapshot_due {
                loaded.snapshot(&aggregate_id)
            } else {
                None
            };
            self.saves.push(Save {
                aggregate_type,
                aggregate_id,
                version_check,
                events: events.clone(),
                snapshot,
                personal,
                outlet: bus.outlet.clone(),
            });
        }
        self.streams.insert(stream, Box::new(loaded));
        Ok(events)
    }

    /// Refuse a bus whose events `store`, which commits the transaction, could not write
    /// exactly as the bus's own store would.
    async fn admit<B: Aggregate>(
        &mut self,
        store: &Arc<dyn EventStore>,
        bus: &CommandBus<B>,
        aggregate_id: &str,
    ) -> CommandBusResult<()> {
        let candidate = &bus.outlet.event_store;
        if self.admitted.iter().any(|known| same(known, candidate)) {
            return Ok(());
        }
        let own = match &self.scope {
            Some(own) => own,
            None => self.scope.insert(scope_of(store, aggregate_id).await?),
        };
        if !same(store, candidate) && *own != scope_of(candidate, aggregate_id).await? {
            return Err(CommandBusError::other(format!(
                "the command bus of '{}' does not save to the same database, schema, signing key and write guard as the bus that runs the transaction; nothing was saved",
                B::aggregate_type()
            )));
        }
        self.admitted.push(Arc::clone(candidate));
        Ok(())
    }
}

fn same(a: &Arc<dyn EventStore>, b: &Arc<dyn EventStore>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
}

async fn scope_of(
    store: &Arc<dyn EventStore>,
    aggregate_id: &str,
) -> CommandBusResult<TransactionScope> {
    store
        .transaction_scope()
        .await
        .and_then(|scope| scope.ok_or(EventStoreError::Unsupported))
        .map_err(|source| match source {
            EventStoreError::Unsupported => CommandBusError::AppendFailed {
                aggregate_id: aggregate_id.to_string(),
                source,
            },
            source => CommandBusError::LoadFailed {
                aggregate_id: aggregate_id.to_string(),
                source,
            },
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delivery::Delivery;
    use crate::event::NewEvent;
    use crate::event_bus::{EventBus, EventBusResult, EventHandler};
    use crate::event_store::{EventStoreResult, InMemoryEventStore};
    use async_trait::async_trait;
    use serde::{Deserialize, Serialize};
    use std::time::Duration;

    #[derive(Clone)]
    struct Add(&'static str);
    impl Command for Add {
        fn aggregate_id(&self) -> &str {
            self.0
        }
    }

    /// Handling a command for the id `slow` never ends.
    #[derive(Default, Serialize, Deserialize)]
    struct Tally(i64);
    #[async_trait]
    impl Aggregate for Tally {
        type Command = Add;
        type Event = ();
        type Error = std::fmt::Error;
        fn aggregate_type() -> &'static str {
            "Tally"
        }
        fn version(&self) -> i64 {
            self.0
        }
        async fn handle(&self, command: Add) -> Result<Vec<Event>, std::fmt::Error> {
            if command.0 == "slow" {
                std::future::pending::<()>().await;
            }
            Ok(vec![Event::new(NewEvent {
                aggregate_type: "Tally",
                aggregate_id: command.0,
                sequence: self.0 + 1,
                event_type: "Added",
                payload: serde_json::json!({}),
            })])
        }
        fn apply(&mut self, event: &Event) {
            self.0 = event.sequence;
        }
    }

    #[derive(Clone, Default)]
    struct Recorder(Arc<Mutex<Vec<String>>>);
    #[async_trait]
    impl EventBus for Recorder {
        async fn publish(&self, events: Vec<Event>) -> EventBusResult<()> {
            lock(&self.0).extend(events.into_iter().map(|e| e.aggregate_id));
            Ok(())
        }
        async fn subscribe(&mut self, _: Box<dyn EventHandler>) -> EventBusResult<()> {
            Ok(())
        }
    }

    fn bus(store: impl EventStore + 'static, recorder: &Recorder) -> CommandBus<Tally> {
        CommandBus::new(Box::new(store), Box::new(recorder.clone()))
    }

    fn ctx() -> CommandContext {
        CommandContext::for_actor("tester")
    }

    async fn stored(store: &InMemoryEventStore) -> usize {
        store.stream_all(0).await.unwrap().len()
    }

    /// The check is asked at the start, for each command, and at the commit. Each round refuses one
    /// question later than the round before.
    #[tokio::test]
    async fn a_transaction_is_refused_at_its_start_at_a_command_and_at_the_commit() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for (allowed, commands) in [(0, 0), (1, 0), (2, 1), (3, 2), (4, 2)] {
            let store = InMemoryEventStore::new();
            let recorder = Recorder::default();
            let asked = AtomicUsize::new(0);
            let bus = &bus(store.clone(), &recorder)
                .with_write_refusal(move || asked.fetch_add(1, Ordering::SeqCst) >= allowed);
            let handled = &AtomicUsize::new(0);
            let error = bus
                .transaction(|tx| async move {
                    for id in ["a", "b"] {
                        // The closure ignores the refusal: the transaction does not.
                        if tx.dispatch(bus, Add(id), ctx()).await.is_ok() {
                            handled.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    Ok::<_, CommandBusError>(())
                })
                .await
                .unwrap_err();
            assert!(matches!(error, CommandBusError::WritesRefused), "{error}");
            assert_eq!(handled.load(Ordering::SeqCst), commands, "{allowed}");
            assert_eq!(stored(&store).await, 0);
            assert!(lock(&recorder.0).is_empty());
        }
    }

    #[tokio::test]
    async fn a_command_cancelled_by_the_closure_saves_nothing() {
        let store = InMemoryEventStore::new();
        let bus = &bus(store.clone(), &Recorder::default());
        let error = bus
            .transaction(|tx| async move {
                tx.dispatch(bus, Add("a"), ctx()).await?;
                let slow = tx.dispatch(bus, Add("slow"), ctx());
                let cancelled = tokio::time::timeout(Duration::from_millis(5), slow).await;
                assert!(cancelled.is_err());
                Ok::<_, CommandBusError>(())
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("cancelled"), "{error}");
        assert_eq!(stored(&store).await, 0);
    }

    /// A closure that spawns a command and returns `Ok` without awaiting it. On this
    /// single-threaded runtime the spawned task has not even started when it returns.
    #[tokio::test]
    async fn a_spawned_command_that_is_not_awaited_saves_nothing() {
        let store = InMemoryEventStore::new();
        let recorder = Recorder::default();
        let bus = &Arc::new(bus(store.clone(), &recorder));
        let spawned = Mutex::new(None);
        let slot = &spawned;
        let error = bus
            .transaction(|tx| async move {
                tx.dispatch(bus, Add("a"), ctx()).await?;
                let owned = Arc::clone(bus);
                *lock(slot) = Some(tokio::spawn(async move {
                    tx.dispatch(&owned, Add("b"), ctx()).await
                }));
                Ok::<_, CommandBusError>(())
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("still in use"), "{error}");
        let task = lock(&spawned).take().unwrap();
        let late = task.await.unwrap().unwrap_err();
        assert!(late.to_string().contains("already ended"), "{late}");
        assert_eq!(stored(&store).await, 0);
        assert!(lock(&recorder.0).is_empty());
    }

    /// The same when the command had started, and waits for something else.
    #[tokio::test]
    async fn a_command_still_running_when_the_closure_returns_saves_nothing() {
        let store = InMemoryEventStore::new();
        let bus = &Arc::new(bus(store.clone(), &Recorder::default()));
        let running = Mutex::new(None);
        let slot = &running;
        let error = bus
            .transaction(|tx| async move {
                tx.dispatch(bus, Add("a"), ctx()).await?;
                let owned = Arc::clone(bus);
                let mut slow =
                    Box::pin(async move { tx.dispatch(&owned, Add("slow"), ctx()).await });
                tokio::select! {
                    biased;
                    _ = &mut slow => unreachable!("it never ends"),
                    () = std::future::ready(()) => {}
                }
                *lock(slot) = Some(slow);
                Ok::<_, CommandBusError>(())
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("still in use"), "{error}");
        assert_eq!(stored(&store).await, 0);
    }

    #[tokio::test]
    async fn a_command_that_is_never_awaited_saves_nothing() {
        let store = InMemoryEventStore::new();
        let bus = &bus(store.clone(), &Recorder::default());
        let error = bus
            .transaction(|tx| async move {
                tx.dispatch(bus, Add("a"), ctx()).await?;
                let _forgotten = tx.dispatch(bus, Add("b"), ctx());
                Ok::<_, CommandBusError>(())
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("never awaited"), "{error}");
        assert_eq!(stored(&store).await, 0);
    }

    /// The first command is started by reference and left there; nothing polls it again, so
    /// waiting for it would never end.
    #[tokio::test]
    async fn a_command_beside_an_unfinished_one_is_refused_at_once() {
        let store = InMemoryEventStore::new();
        let bus = &bus(store.clone(), &Recorder::default());
        let error = bus
            .transaction(|tx| async move {
                let slow = tx.dispatch(bus, Add("slow"), ctx());
                tokio::pin!(slow);
                tokio::select! {
                    biased;
                    _ = &mut slow => unreachable!("it never ends"),
                    () = std::future::ready(()) => {}
                }
                let second = tx.dispatch(bus, Add("a"), ctx());
                let second = tokio::time::timeout(Duration::from_secs(5), second).await;
                second.expect("it does not wait for the first").map(drop)
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("one at a time"), "{error}");
        assert_eq!(stored(&store).await, 0);
    }

    #[tokio::test]
    async fn commands_dispatched_together_are_refused() {
        let store = InMemoryEventStore::new();
        let bus = &bus(store.clone(), &Recorder::default());
        let error = bus
            .transaction(|tx| async move {
                let (first, second) = tokio::join!(
                    tx.dispatch(bus, Add("a"), ctx()),
                    tx.dispatch(bus, Add("a"), ctx())
                );
                // The first one was handled; the transaction still saves nothing.
                first?;
                assert!(second.is_err());
                Ok::<_, CommandBusError>(())
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("one at a time"), "{error}");
        assert_eq!(stored(&store).await, 0);
    }

    /// Clones may dispatch from other tasks, as long as the closure waits for them.
    #[tokio::test]
    async fn an_awaited_task_is_part_of_the_transaction() {
        let store = InMemoryEventStore::new();
        let bus = &Arc::new(bus(store.clone(), &Recorder::default()));
        bus.transaction(|tx| async move {
            let (owned, clone) = (Arc::clone(bus), tx.clone());
            let task = tokio::spawn(async move { clone.dispatch(&owned, Add("a"), ctx()).await });
            task.await.unwrap()?;
            tx.dispatch(bus, Add("b"), ctx()).await
        })
        .await
        .unwrap();
        assert_eq!(stored(&store).await, 2);
    }

    /// Rolled back transactions give their places in the background deliveries up; committed
    /// ones deliver in the background, like a single command.
    #[tokio::test]
    async fn after_response_delivery_follows_the_commit_only() {
        let store = InMemoryEventStore::new();
        let recorder = Recorder::default();
        let bus = &bus(store.clone(), &recorder).with_delivery(Delivery::AfterResponse);
        let other = &bus_without_delivery(&store);
        let run = |conflict: bool| {
            bus.transaction(move |tx| async move {
                tx.dispatch(bus, Add("a"), ctx()).await?;
                tx.dispatch(bus, Add("b"), ctx()).await?;
                if conflict {
                    other.dispatch(Add("b"), ctx()).await?;
                }
                Ok::<_, CommandBusError>(())
            })
        };
        run(true).await.unwrap_err();
        run(false).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), bus.wait_for_deliveries())
            .await
            .expect("no place is left behind");
        assert_eq!(*lock(&recorder.0), ["a", "b"]);
    }

    fn bus_without_delivery(store: &InMemoryEventStore) -> CommandBus<Tally> {
        bus(store.clone(), &Recorder::default())
    }

    /// A store written before transactions existed.
    struct OldStore(InMemoryEventStore);
    #[async_trait]
    impl EventStore for OldStore {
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
    }

    #[tokio::test]
    async fn a_store_without_support_refuses_the_first_command() {
        let store = InMemoryEventStore::new();
        let bus = &bus(OldStore(store.clone()), &Recorder::default());
        let error = bus
            .transaction(|tx| async move { tx.dispatch(bus, Add("a"), ctx()).await })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            CommandBusError::AppendFailed {
                source: EventStoreError::Unsupported,
                ..
            }
        ));
        bus.dispatch(Add("a"), ctx()).await.unwrap();
        assert_eq!(stored(&store).await, 1);
    }

    #[test]
    fn a_scope_does_not_print_its_identity() {
        let scope = TransactionScope::new("secret");
        assert_eq!(format!("{scope:?}"), "TransactionScope(..)");
    }
}
