//! Opt-in group commit: standalone commands queued for a short while and committed together.
//!
//! One writer task per store takes up to `max_commands` queued commands (waiting at most
//! `max_wait` after the first), opens one transaction on the store's connection, runs each
//! command (load, handle, append, snapshot) in a savepoint of its own, in its caller's Laravel
//! context, and commits once. After-commit work (delivery, acknowledgements) then runs per
//! command in commit order, before any caller gets its result.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arc_core::event_store::{EventStoreError, EventStoreResult};
use laravel::context::Context;
use laravel_core::db::callbacks;
use tokio::sync::Notify;

use crate::LaravelEventStore;

/// Largest accepted `max_commands`.
pub const MAX_GROUP_COMMANDS: usize = 1000;
/// Longest accepted `max_wait`.
pub const MAX_GROUP_WAIT: Duration = Duration::from_secs(1);
/// `ARC_GROUP_COMMIT_MAX_WAIT_MS` when group commit is on and the variable is unset.
pub const DEFAULT_GROUP_WAIT: Duration = Duration::from_millis(2);

/// Group-commit settings: at most `max_commands` standalone commands per transaction, and at
/// most `max_wait` between the first queued command and the batch's start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupCommit {
    max_commands: usize,
    max_wait: Duration,
}

impl GroupCommit {
    /// Validated settings. `max_commands` 1 means off.
    ///
    /// # Errors
    ///
    /// Fails when `max_commands` is 0 or above [`MAX_GROUP_COMMANDS`], or `max_wait` is above
    /// [`MAX_GROUP_WAIT`].
    pub fn new(max_commands: usize, max_wait: Duration) -> EventStoreResult<Self> {
        if max_commands == 0 || max_commands > MAX_GROUP_COMMANDS {
            return Err(EventStoreError::other(format!(
                "ARC_GROUP_COMMIT_MAX_COMMANDS must be between 1 (off) and \
                 {MAX_GROUP_COMMANDS}, not {max_commands}"
            )));
        }
        if max_wait > MAX_GROUP_WAIT {
            return Err(EventStoreError::other(format!(
                "ARC_GROUP_COMMIT_MAX_WAIT_MS must be at most {} ms, not {} ms",
                MAX_GROUP_WAIT.as_millis(),
                max_wait.as_millis()
            )));
        }
        Ok(Self {
            max_commands,
            max_wait,
        })
    }

    /// Commands per transaction at most.
    #[must_use]
    pub fn max_commands(&self) -> usize {
        self.max_commands
    }

    /// How long the first queued command waits for others at most.
    #[must_use]
    pub fn max_wait(&self) -> Duration {
        self.max_wait
    }

    /// Whether batches can hold more than one command.
    #[must_use]
    pub fn is_on(&self) -> bool {
        self.max_commands > 1
    }
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// A queued command.
pub(crate) trait Pending: Send {
    /// Run the command in a savepoint of the batch's transaction.
    fn run(self: Box<Self>) -> BoxFuture<Box<dyn Finish>>;

    /// Report `error` without running the command.
    fn fail(self: Box<Self>, error: &CommitError);
}

/// A command's outcome, held until the batch's commit is known.
pub(crate) trait Finish: Send {
    /// Hand the outcome to the caller, or the commit's error when the batch didn't commit.
    fn finish(self: Box<Self>, commit_error: Option<&CommitError>);
}

/// Why a batch (or a queued command) failed as a whole, shared by every caller of the batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommitError {
    /// The store error's message, with its busy or retryable prefix.
    pub(crate) message: String,
    /// Whether the store error was [`EventStoreError::Transient`]: the caller's bus may retry.
    pub(crate) transient: bool,
}

impl CommitError {
    /// A failure that is not the database's: the writer stopped, and so on.
    pub(crate) fn other(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            transient: false,
        }
    }

    /// The store error for the caller.
    pub(crate) fn into_store_error(self) -> EventStoreError {
        if self.transient {
            EventStoreError::transient(self.message)
        } else {
            EventStoreError::database(self.message)
        }
    }
}

impl From<laravel::Error> for CommitError {
    fn from(error: laravel::Error) -> Self {
        let error = crate::store::database_error(error);
        let transient = error.is_transient();
        let message = match error {
            EventStoreError::DatabaseError { message } | EventStoreError::Transient { message } => {
                message
            }
            other => other.to_string(),
        };
        Self { message, transient }
    }
}

/// A queued command with its caller's Laravel context.
pub(crate) struct Job {
    context: Option<Context>,
    pending: Box<dyn Pending>,
}

impl Job {
    pub(crate) fn new(pending: Box<dyn Pending>) -> Self {
        Self {
            context: Context::current(),
            pending,
        }
    }
}

#[derive(Default)]
struct Queue {
    jobs: VecDeque<Job>,
    running: bool,
}

/// The store's writer: its queue, shared by every clone of the store.
#[derive(Default)]
pub(crate) struct Writer {
    queue: Mutex<Queue>,
    arrived: Notify,
}

tokio::task_local! {
    /// Set while a grouped command runs, so after-commit work registered by it reports its
    /// failures instead of failing the whole batch's commit.
    static GROUPED: ();
}

/// Whether the current task runs a command of a group-commit batch.
pub(crate) fn in_group() -> bool {
    GROUPED.try_with(|()| ()).is_ok()
}

impl Writer {
    /// Queue `job`, starting the writer task when none runs. Returns the job back when no
    /// task can start (shutting down), for the caller to run on its own.
    pub(crate) fn submit(
        self: &Arc<Self>,
        store: &LaravelEventStore,
        group: GroupCommit,
        job: Job,
    ) -> Result<(), Job> {
        self.submit_with(job, || self.spawn(store, group))
    }

    /// Start a writer task (`laravel::task::background`: admit and spawn, nothing runs yet).
    fn spawn(
        self: &Arc<Self>,
        store: &LaravelEventStore,
        group: GroupCommit,
    ) -> laravel::Result<()> {
        let writer = Arc::clone(self);
        let store = store.clone();
        laravel::task::background(async move {
            writer.run(&store, group).await;
            Ok(())
        })
    }

    /// [`submit`](Self::submit) with the writer task started by `spawn`.
    ///
    /// Invariant: `running == false` implies `jobs` is empty. [`run`](Self::run) clears
    /// `running` only under the lock when the queue is empty (or fails every queued job when
    /// it stops early), and a failed `spawn` below pops the only job while the same lock is
    /// still held, so the job it hands back is always this caller's own.
    fn submit_with(
        &self,
        job: Job,
        spawn: impl FnOnce() -> laravel::Result<()>,
    ) -> Result<(), Job> {
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        queue.jobs.push_back(job);
        self.arrived.notify_one();
        if queue.running {
            return Ok(());
        }
        queue.running = true;
        // The lock stays held across the spawn (it only admits and spawns the task, without
        // running it), so no other caller can queue a job behind ours before we know whether
        // a writer started. A writer that starts at once on another worker waits for the lock.
        if spawn().is_err() {
            queue.running = false;
            return Err(queue.jobs.pop_back().expect("the job just queued"));
        }
        Ok(())
    }

    async fn run(self: &Arc<Self>, store: &LaravelEventStore, group: GroupCommit) {
        // Handles the queue if this task ends early: a panic in a command (caught by the
        // background task) or the shutdown cut-off.
        let mut stopped = Stopped {
            writer: self,
            store,
            group,
            done: false,
        };
        loop {
            // Wait for a full batch, or for the first command's max wait.
            let deadline = tokio::time::Instant::now() + group.max_wait;
            loop {
                let notified = self.arrived.notified();
                {
                    let queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
                    if queue.jobs.len() >= group.max_commands {
                        break;
                    }
                }
                if tokio::time::timeout_at(deadline, notified).await.is_err() {
                    break;
                }
            }
            let batch: Vec<Job> = {
                let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
                if queue.jobs.is_empty() {
                    // Checked and cleared under one lock hold, for `submit_with`'s invariant.
                    queue.running = false;
                    stopped.done = true;
                    return;
                }
                let n = queue.jobs.len().min(group.max_commands);
                queue.jobs.drain(..n).collect()
            };
            run_batch(store, batch).await;
        }
    }
}

/// Guard of a running writer task; see [`Writer::run`].
struct Stopped<'a> {
    writer: &'a Arc<Writer>,
    store: &'a LaravelEventStore,
    group: GroupCommit,
    /// Set on the normal exit, which already cleared `running` with the queue empty.
    done: bool,
}

impl Drop for Stopped<'_> {
    /// The task ended early. The commands of its batch already failed (their reply senders
    /// dropped). Commands queued meanwhile, possibly by a caller that got that failure and
    /// dispatched again, go to a new writer task; only when none can start (shutting down)
    /// do they fail. Under one lock hold, as in `submit_with`, so `running == false` still
    /// implies an empty queue.
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let jobs: Vec<Job> = {
            let mut queue = self
                .writer
                .queue
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if !queue.jobs.is_empty() && self.writer.spawn(self.store, self.group).is_ok() {
                // `running` stays true: the new task owns the queue.
                return;
            }
            queue.running = false;
            queue.jobs.drain(..).collect()
        };
        for job in jobs {
            job.pending.fail(&CommitError::other(
                "the group-commit writer stopped before the command ran",
            ));
        }
    }
}

/// One transaction (READ COMMITTED on PostgreSQL); each job in a savepoint; one commit; then
/// every caller's outcome. A job whose append hits a concurrency conflict (on PostgreSQL, its
/// insert finds the sequence taken and the append rolls back its savepoint) rolls back only
/// its savepoint; the other jobs still commit.
pub(crate) async fn run_batch(store: &LaravelEventStore, batch: Vec<Job>) {
    let connection = match store.connection() {
        Ok(connection) => connection,
        Err(error) => {
            let error = CommitError::from(error);
            for job in batch {
                job.pending.fail(&error);
            }
            return;
        }
    };
    let outcomes: Mutex<Vec<Box<dyn Finish>>> = Mutex::default();
    let outcomes_ref = &outcomes;
    let mut batch = Some(batch);
    let batch_ref = &mut batch;
    let committed = connection
        .transaction(async |tx| -> laravel::Result<()> {
            crate::store::read_committed_root(tx).await?;
            let scope = callbacks::captured();
            for job in batch_ref.take().unwrap_or_default() {
                let run = job.pending.run();
                let grouped = GROUPED.scope((), callbacks::restore(scope.clone(), run));
                let finish = match job.context {
                    Some(context) => context.scope(grouped).await,
                    None => grouped.await,
                };
                outcomes_ref
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(finish);
            }
            Ok(())
        })
        .await;
    // Jobs the transaction never ran: it couldn't begin (on SQLite, `BEGIN IMMEDIATE` found
    // the database busy).
    let unrun = batch.take();
    let outcomes = std::mem::take(&mut *outcomes.lock().unwrap_or_else(PoisonError::into_inner));
    let error = match committed {
        Ok(()) => None,
        // The data committed; only after-commit work failed, and grouped commands report theirs.
        Err(error) if error.is::<laravel::db::AfterCommitError>() => {
            tracing::warn!(%error, "after-commit work of a group-commit batch failed");
            None
        }
        Err(error) => Some(CommitError::from(error)),
    };
    for finish in outcomes {
        finish.finish(error.as_ref());
    }
    if let Some(jobs) = unrun {
        let error = error.unwrap_or_else(|| {
            CommitError::other("the group-commit batch's transaction ended before its commands ran")
        });
        for job in jobs {
            job.pending.fail(&error);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    /// A job that reports its number when it is failed.
    struct Numbered(u32, mpsc::Sender<u32>);

    impl Pending for Numbered {
        fn run(self: Box<Self>) -> BoxFuture<Box<dyn Finish>> {
            unreachable!("never run in these tests")
        }

        fn fail(self: Box<Self>, _: &CommitError) {
            let _ = self.1.send(self.0);
        }
    }

    fn job(number: u32, failed: &mpsc::Sender<u32>) -> Job {
        Job::new(Box::new(Numbered(number, failed.clone())))
    }

    #[test]
    fn a_failed_start_hands_back_the_callers_own_job() {
        let writer = Arc::new(Writer::default());
        let (failed, numbers) = mpsc::channel();
        let mut other = None;
        let returned = writer.submit_with(job(1, &failed), || {
            // Another caller submits while this one starts the writer task.
            let writer = Arc::clone(&writer);
            let second = job(2, &failed);
            other = Some(std::thread::spawn(move || {
                writer.submit_with(second, || Err(laravel::Error::msg("shutting down")))
            }));
            std::thread::sleep(Duration::from_millis(100));
            Err(laravel::Error::msg("shutting down"))
        });
        let Err(returned) = returned else {
            panic!("the start failed, so the job comes back");
        };
        returned.pending.fail(&CommitError::other(""));
        assert_eq!(
            numbers.recv().unwrap(),
            1,
            "the first caller got its own job"
        );

        // The other caller queued after the first one was done, and got its own job back too.
        let Err(second) = other.unwrap().join().unwrap() else {
            panic!("the second start failed too");
        };
        second.pending.fail(&CommitError::other(""));
        assert_eq!(numbers.recv().unwrap(), 2);
        let queue = writer.queue.lock().unwrap();
        assert!(queue.jobs.is_empty() && !queue.running);
    }
}
