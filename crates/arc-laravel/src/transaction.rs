//! A `db::transaction` that runs again, whole, when the database was busy.

use arc_core::retry::RetryPolicy;
use laravel::db::{AnyConnection, AnyTransaction};
use tokio::time::Instant;

use crate::LaravelEventStore;
use crate::is_retryable;
use crate::sql::{Dialect, LOCK_FOR_WRITE};
use crate::store::in_transaction;

impl LaravelEventStore {
    /// [`transaction_with_policy`](Self::transaction_with_policy) under the store's own
    /// [`retry_policy`](Self::retry_policy) (`ARC_BUSY_RETRY_*`), on the store's connection.
    ///
    /// # Errors
    ///
    /// As [`transaction_with_policy`](Self::transaction_with_policy).
    ///
    /// # Panics
    ///
    /// Panics outside a Laravel application context.
    pub async fn transaction<T, F>(&self, callback: F) -> laravel::Result<T>
    where
        F: AsyncFnOnce(&mut AnyTransaction<'_>) -> laravel::Result<T> + Clone,
    {
        self.transaction_with_policy(self.retry_policy(), callback)
            .await
    }

    /// Run `callback` in a transaction on the store's connection, and run it again from the
    /// start, in a new transaction, when the transaction failed because the database was busy.
    ///
    /// This is the way to commit a model row and Arc commands together on a database that
    /// other writers share: [`LaravelCommandBus::dispatch`](crate::LaravelCommandBus::dispatch)
    /// never retries inside your transaction (a savepoint cannot be retried), so this retries
    /// the whole transaction instead.
    ///
    /// - A failure is retried when [`is_retryable`] says so: an Arc error that was transient
    ///   (SQLite `BUSY`/`LOCKED`, PostgreSQL 40001, 40P01 or 55P03, as the command bus
    ///   classifies them), or a raw database error of the same kind, such as a plain model
    ///   write that met a lock. The transaction is rolled back first (Laravel does that), then
    ///   the helper waits as `policy` says (exponential backoff with jitter, a cap on retries
    ///   and a total budget; see [`RetryPolicy`]) and calls a fresh clone of `callback`.
    /// - Never retried: a `ConcurrencyConflict`, a domain rejection, a constraint violation,
    ///   any other error, and anything after a successful commit (an
    ///   [`AfterCommitError`](laravel::db::AfterCommitError) is returned as it is: the data is
    ///   committed). A disabled policy (`ARC_BUSY_RETRY_ATTEMPTS=0`) runs the callback once.
    /// - On SQLite each attempt takes the database's write lock as its first statement, so a
    ///   callback that reads before it writes cannot fail at once with `SQLITE_BUSY_SNAPSHOT`
    ///   in the middle of the transaction: the wait for another writer happens once, at the
    ///   start, under the connection's busy timeout. PostgreSQL has no such statement, and
    ///   each attempt keeps the database's `default_transaction_isolation`: under REPEATABLE
    ///   READ or SERIALIZABLE an append that loses a race fails the attempt with `40001`, which
    ///   is retried, and the next attempt sees the other writer's events (a
    ///   `ConcurrencyConflict`, or success when the command reloads the aggregate).
    /// - Only the outermost transaction retries. Called while a transaction is already open on
    ///   this task, it runs `callback` once, in a savepoint, and returns its error for the
    ///   outer call to handle.
    ///
    /// The callback may run more than once: keep side effects other than database writes (and
    /// Arc commands) out of it, or in `db::after_commit` work, which only runs for the attempt
    /// that commits, and in listeners.
    ///
    /// ```ignore
    /// let customer = arc_laravel::transaction(async |_| {
    ///     let customer = Customer::create(...).await?;
    ///     commands.dispatch(Open { id: customer.id.clone() }, ctx.clone()).await?;
    ///     Ok(customer)
    /// })
    /// .await?;
    /// ```
    ///
    /// # Errors
    ///
    /// The callback's error, or the last attempt's when the retries ran out; also what
    /// `db::transaction` returns when it cannot begin, commit or roll back.
    ///
    /// # Panics
    ///
    /// Panics outside a Laravel application context.
    pub async fn transaction_with_policy<T, F>(
        &self,
        policy: RetryPolicy,
        callback: F,
    ) -> laravel::Result<T>
    where
        F: AsyncFnOnce(&mut AnyTransaction<'_>) -> laravel::Result<T> + Clone,
    {
        let connection = self.any_connection()?;
        run(&connection, policy, callback).await
    }
}

/// Run `callback` in a transaction on `connection`, retrying under `policy`.
pub(crate) async fn run<T, F>(
    connection: &AnyConnection,
    policy: RetryPolicy,
    callback: F,
) -> laravel::Result<T>
where
    F: AsyncFnOnce(&mut AnyTransaction<'_>) -> laravel::Result<T> + Clone,
{
    if in_transaction() {
        // A savepoint: a failure aborts the outer transaction too, so only the outermost
        // call can retry.
        return connection.transaction(callback).await;
    }
    let sqlite = Dialect::of(connection.driver()).is_ok_and(|dialect| dialect == Dialect::Sqlite);
    let started = Instant::now();
    let mut retries = 0u32;
    loop {
        let attempt = callback.clone();
        let result = connection
            .transaction(async move |tx| {
                if sqlite {
                    tx.query(LOCK_FOR_WRITE).statement().await?;
                }
                attempt(tx).await
            })
            .await;
        let error = match result {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if !policy.is_enabled() || !is_retryable(&error) {
            return Err(error);
        }
        let Some(delay) = policy.next_retry(retries, started) else {
            tracing::error!(
                attempts = retries + 1,
                elapsed_ms = started.elapsed().as_millis() as u64,
                %error,
                "transaction failed with a transient database error; retries exhausted"
            );
            return Err(error);
        };
        retries += 1;
        let delay_ms = delay.as_millis() as u64;
        if retries == 1 {
            tracing::warn!(
                attempt = retries,
                max_retries = policy.max_retries,
                delay_ms,
                %error,
                "transient database error; retrying the transaction"
            );
        } else {
            tracing::debug!(
                attempt = retries,
                max_retries = policy.max_retries,
                delay_ms,
                %error,
                "transient database error; retrying the transaction"
            );
        }
        tokio::time::sleep(delay).await;
    }
}

/// [`LaravelEventStore::transaction`] on the store the application registered
/// ([`ArcServiceProvider`](crate::ArcServiceProvider)): `callback` runs in a transaction on
/// the store's connection, and again, whole, when the database was busy, under the retry
/// policy from `ARC_BUSY_RETRY_*`. See
/// [`transaction_with_policy`](LaravelEventStore::transaction_with_policy) for the rules.
///
/// # Errors
///
/// As [`LaravelEventStore::transaction_with_policy`]; also fails when no
/// [`LaravelEventStore`] is registered.
///
/// # Panics
///
/// Panics outside a Laravel application context.
pub async fn transaction<T, F>(callback: F) -> laravel::Result<T>
where
    F: AsyncFnOnce(&mut AnyTransaction<'_>) -> laravel::Result<T> + Clone,
{
    let store = laravel::container::resolve::<LaravelEventStore>().await?;
    store.transaction(callback).await
}

/// [`transaction`] under an explicit `policy` instead of the one from `ARC_BUSY_RETRY_*`.
///
/// # Errors
///
/// As [`transaction`].
///
/// # Panics
///
/// Panics outside a Laravel application context.
pub async fn transaction_with_policy<T, F>(policy: RetryPolicy, callback: F) -> laravel::Result<T>
where
    F: AsyncFnOnce(&mut AnyTransaction<'_>) -> laravel::Result<T> + Clone,
{
    let store = laravel::container::resolve::<LaravelEventStore>().await?;
    store.transaction_with_policy(policy, callback).await
}
