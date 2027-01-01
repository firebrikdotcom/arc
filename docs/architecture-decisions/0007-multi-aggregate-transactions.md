# ADR 0007: Multi-aggregate command transactions

- Status: **Accepted** (2026-12-28; accepted by the owner)
- Date: 2026-12-23
- Deciders: Arc framework architecture, owner (accepted 2026-12-28)
- Related: [Command Bus](../command-bus.md#several-aggregates-in-one-transaction), [ADR 0005: One Database Backend](0005-single-database-backend-per-app.md), [ADR 0006: Projection Checkpoints](0006-projection-checkpoints.md), [Laravel for Rust](../laravel.md)

## Context

Every append opens and commits its own database transaction, so `CommandBus::dispatch` saves one
aggregate at a time. An application that must save two histories together (a withdrawal from one
account and a deposit to another) could be left with only one of them.

`arc-laravel` already offers such a transaction, on the transaction that Laravel opens. The Diesel
and sqlx stores had no equivalent.

## Decision

`bus.transaction(|tx| async move { tx.dispatch(&bus, command, context).await?; .. })` saves all of
its commands or none. It is opt-in: `dispatch` does not change.

### Buffer first, write once

The closure does **not** run inside an open database transaction. `tx.dispatch` loads the
aggregate, handles the command and keeps the events in memory. When the closure returns `Ok`, the
store writes everything in one database transaction (`EventStore::append_batch`) and checks every
version there.

- The SQLite store's write permit belongs to one blocking thread and may not be held across an
  `await`; a transaction open around user code would break that rule.
- No lock is held while user code runs, so a slow closure does not block other writers.
- The version checks at the commit give the same safety as in `dispatch`.

The price: a conflict shows only at the commit, and a command that returns no events leaves nothing
to check.

### A failure stops everything

A failed, cancelled or unfinished `tx.dispatch` stops the transaction even when the closure returns
`Ok`. Saving the rest would be a partial save that nobody asked for.

- A command counts from the call of `tx.dispatch`, not from the first poll of its future, so one that
  is never awaited stops the transaction too.
- Only the last `CommandTransaction` handle can commit. A clone that is still alive when the closure
  returns may belong to a spawned task that has not started yet; nothing else would show its command.
- Commands run one at a time, and a second one beside an unfinished one is refused. Letting it wait
  could hang for ever: in `select!` with a future by reference, nothing polls the first one again.
  Running them together would gain little, because they share one buffer.

### The closure takes the transaction by value

The closure is `Fn(CommandTransaction) -> Future`, and `CommandTransaction` is a cheap handle.
`AsyncFn(&CommandTransaction)` reads better, but its future is not accepted as `Send` in
`tokio::spawn` or an `async_trait` method (checked with Rust 1.94 and 1.99: "implementation of `Send`
is not general enough").

### One database, one way of writing

One store writes the events of every bus, so every bus must write the same way.
`EventStore::transaction_scope` describes that, and a bus with another scope is refused before
anything is written. The scope holds:

- the database: on SQLite the file (or, in memory, the connection pool); on PostgreSQL the cluster,
  the server, the database and the `events` table that `search_path` finds;
- the signing key, its id, and whether signatures cover the actor;
- whether the store accepts forgettable fields
  ([ADR 0008](0008-forgettable-payloads.md)), because every event is saved by one store of the
  transaction;
- on PostgreSQL the write guard. Only one store's guard runs, so another guard, or none, would mean
  that a rule is passed over.

### Lock order on PostgreSQL

1. The write guard, once.
2. For two or more commands, a transaction-level advisory lock per stream, sorted by lock key.
3. The inserts, in dispatch order, so that `events.id` keeps a cause before its effect.
4. The publication cursors, **last**, sorted by type.

Transactions that touch the same streams in opposite orders meet at step 2 and wait in line. A single
append takes no advisory lock; it holds only its own stream and waits for nothing but a cursor, and
whoever holds a cursor waits only for a later one. So these waits cannot form a circle. New code that
locks more must keep this order. What is left (the same event ids in two orders, a guard's own locks)
ends with PostgreSQL's deadlock error, which stores nothing and is retried.

SQLite takes its one write lock at the start (`BEGIN IMMEDIATE`).

### After the commit

Each command's events go through their own bus, in dispatch order, as after a single `dispatch`. A
delivery that fails does not stop the others. The first failure is returned as
`CommandBusError::CommittedDeliveryFailed { aggregate_id, source }`, which means *saved* and names the
aggregate whose events were not delivered. With durable publication the events stay pending for the
relay instead. `transaction` never returns `PublishFailed` for its own deliveries (owner decision,
2026-12-28): a `PublishFailed` out of `transaction` comes from the closure and means that the
transaction saved nothing. A single `dispatch` keeps `PublishFailed` for the same case.

The rest is lost when the caller is cancelled between two deliveries, so the documentation recommends
durable publication for transactions. The grace that keeps other relays away from new events counts
from the audit time of the event, which is when the command was handled. Moving it to the commit would
change events that the closure already received, so the closure has to be short instead.

### A lost answer to the commit

When the connection breaks during `COMMIT`, the events may be stored. Reporting that as an ordinary
database error invites a second try that saves everything twice. The store returns
`EventStoreError::CommitUnknown` instead, for a transaction and for a single append alike.

- PostgreSQL: a commit is a definite failure only when the server answers with severity `ERROR`,
  outside class 08 (connection errors, also used by poolers) and `40003`. No answer, `FATAL` and
  `PANIC` are unknown.
- SQLite has no connection to lose. The one equivalent is an I/O error while it syncs the finished
  commit, which a later recovery of the file may still find. A busy or full database is a definite
  failure.
- It is never retried. Fixed event ids make a second try by the client safe.

### Retry

A transient database error (while loading or committing) runs the whole closure again under the bus's
`RetryPolicy`. The closure's error type is the application's own, so the decision is made on what the
transaction recorded. A version conflict and a duplicate event id are never retried.

## Consequences

- Custom stores keep compiling: both new trait methods have defaults, and a transaction on such a
  store fails with `EventStoreError::Unsupported`.
- `arc-laravel` keeps its own `transaction`, which also covers model writes. Its store does not
  support `bus.transaction`.
- No schema change and no new setting.
- The closure can run more than once, so it must be free of side effects, like `handle`.

- A saved transaction whose delivery failed has its own variant, `CommittedDeliveryFailed`, so a
  `PublishFailed` of a plain `bus.dispatch` that the closure passes on can no longer be mistaken for
  it. Code that matched `PublishFailed` after `transaction` to mean "saved" must match the new variant
  ([Migrating to 0.14](../migrating-to-0.14.md#step-6-treat-committeddeliveryfailed-as-saved-after-commandbustransaction)).
  `arc-web` answers it with 500 and `"error":"CommittedDeliveryFailed"`.
- `EventStoreError` has a new variant, `CommitUnknown`. Every built-in store returns it, `arc-laravel`'s
  too (for an append outside the application's own `db::transaction`).

## Not chosen

- **A database transaction open around the closure**: see "Buffer first, write once".
- **Sagas**: out of scope. Steps that cannot share one database need them; this does not replace them.
