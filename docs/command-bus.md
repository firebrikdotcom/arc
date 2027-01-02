# Command Bus

The command bus coordinates a write: it loads the correct aggregate, sends it the command, saves the resulting events, and starts the configured event and projection flow.

## Where it fits

```text
HTTP route
  → CommandBus<ProductAggregate>
  → ProductAggregate
  → EventStore
  → EventBus
  → Projectors and external handlers
```

The route translates an incoming request into a command. The aggregate decides whether that command is allowed and returns events describing what happened. The command bus coordinates everything around that decision.

## What `dispatch` does

```rust
bus.dispatch(product_command, context).await
```

For one dispatch, the command bus:

1. Loads the aggregate's latest snapshot and the events after it (or the whole
   stream when no usable snapshot exists).
2. Rebuilds the aggregate's current state from that snapshot and events.
3. Calls the aggregate's `handle` method with the command.
4. Adds audit information from the command context.
5. Applies the new events to the aggregate and serializes it as the new snapshot.
6. Saves the new events and the snapshot in one `append_request`, with an
   optimistic version check.
7. Delivers the saved events: first to the before-response bus, if one is set,
   then to the main event bus, inline by default or in the background (see
   [Delivery timing](#delivery-timing)).

If the aggregate rejects the command or saving fails, `dispatch` returns an error.

## Retrying transient database errors

Two writers can race for the same database. When loading or appending loses that
race in a way that wrote nothing, the store returns
`EventStoreError::Transient`: SQLite `BUSY`/`LOCKED` ("database is locked",
after the busy timeout), or PostgreSQL `40001` (serialization failure), `40P01`
(deadlock) or `55P03` (lock timeout). `dispatch` then runs the whole command
again: it reloads the aggregate, calls `handle` again, and appends again.
`CommandBusError::is_transient()` tells whether an error is of this kind.

- A `ConcurrencyConflict` is never retried (the command was decided on a stale
  version), nor are a `DuplicateEvent` (see [Safe retries](#safe-retries)) and
  handler, audit or delivery errors.
- **A commit whose answer was lost is never retried.** When the connection breaks, or the
  database stops, while PostgreSQL commits, the store returns
  `EventStoreError::CommitUnknown`: the events are all stored, or none are, and nobody
  knows which. `CommandBusError::is_commit_unknown()` recognises it. Do not report it as a
  failure, and do not send the command again unless its events have fixed ids (see
  [Safe retries](#safe-retries)). SQLite runs inside your process, so no answer can get lost;
  it returns this error only when the disk reports an I/O error during the commit.
- Events are delivered once: a transient error only happens before the append
  commits, and delivery runs after it.
- `handle` can run more than once for one dispatch, so keep it free of side
  effects: decide and return events there, and put side effects (emails, calls
  to other systems) in event handlers.

Pauses grow exponentially with jitter: before retry `n` the bus sleeps between
half of `d` and `d`, where `d = min(10 ms * 2^n, max)`. The defaults are 5
retries, a 500 ms cap, and a 15 s budget: no retry starts after the budget (a
pause that would end past it is not taken), but the last attempt can add up to
the database's busy or lock timeout, so a dispatch can take somewhat longer than
the budget. When retries run out, the last error is
returned and logged once (`error`, with `attempts` and `elapsed_ms`); each retry
is logged at `warn` (the first) or `debug` (later ones) with the aggregate, the
attempt, `delay_ms` and the error.

```rust
use arc_core::retry::RetryPolicy;

let bus = CommandBus::<ProductAggregate>::new(store, event_bus)
    .with_retry_policy(RetryPolicy::from_env()?); // or RetryPolicy::disabled()
```

`CommandBus::new` uses the defaults and never reads the environment;
`arc_stack::es_stack` and `arc-web`'s `serve` read these variables, and an
invalid value stops startup:

| Variable | Default | Meaning |
|---|---|---|
| `ARC_BUSY_RETRY_ATTEMPTS` | `5` | Retries after the first attempt, `0..=20`; `0` turns retrying off. |
| `ARC_BUSY_RETRY_MAX_MS` | `500` | Longest pause in milliseconds, `10..=10000`. |
| `ARC_BUSY_RETRY_BUDGET_MS` | `15000` | Milliseconds from the first attempt after which no retry starts, `1..=600000`. The last attempt can add up to the database's busy or lock timeout. |

`dispatch` needs `A::Command: Clone` to run a command again.
Retrying pauses with `tokio::time::sleep`, so it needs a Tokio runtime with the time
driver enabled (for example `enable_all()`). On a runtime built without timers the first
pause panics: build the runtime with timers or use `RetryPolicy::disabled()`.

`CommandBus::dispatch_once` runs one attempt without retrying and needs no
`Clone`. Before each retry the bus asks the event store
(`EventStore::retry_allowed`, `true` by default; `arc-laravel`'s store answers
`false` inside an open Laravel transaction, so even a plain `CommandBus` on it
never retries there) and an optional `CommandBus::with_retry_guard(fn() -> bool)`
that lets a wrapper veto a retry.

## Safe retries

A client that gets no answer (a timeout, a lost connection) cannot tell whether its
request was saved, so it sends the request again. To make that safe, let the client
name the event:

1. The client creates a random UUID for the request once, and sends the same one with
   every retry of that request.
2. `handle` uses it as the event's `event_id`.
3. The store keeps each `event_id` once, across all streams. When it is already stored,
   the append stores nothing and returns `EventStoreError::DuplicateEvent { event_id }`,
   also when the resent request carries an old expected version.
4. The app loads the stored event and compares it with the request.

```rust
async fn handle(&self, command: Deposit) -> Result<Vec<Event>, AccountError> {
    // ...the business rules...
    let mut event = Event::new(NewEvent {
        aggregate_type: "Account",
        aggregate_id: &command.account_id,
        sequence: self.version + 1,
        event_type: "Deposited",
        payload: json!({ "amount": command.amount }),
    });
    event.event_id = command.request_id; // sent by the client
    Ok(vec![event])
}
```

```rust
use arc_core::command_bus::{CommandBus, CommandBusError, CommandContext};
use arc_core::event_store::EventStoreError;

// `Deposit` derives `Clone`.
enum Outcome {
    /// Saved, now or by an earlier try of the same request.
    Accepted,
    /// The request id was used for something else: a bug in the client.
    RequestIdReused,
}

async fn deposit(
    bus: &CommandBus<Account>,
    command: Deposit,
    context: CommandContext,
    actor_id: &str,
) -> Result<Outcome, CommandBusError> {
    let error = match bus.dispatch(command.clone(), context).await {
        Ok(_) => return Ok(Outcome::Accepted),
        Err(error) => error,
    };
    let duplicate = matches!(
        error,
        CommandBusError::AppendFailed { source: EventStoreError::DuplicateEvent { .. }, .. }
    );
    // A rule can refuse the second try because of what the first one changed.
    let refused = matches!(error, CommandBusError::HandleFailed { .. });
    if !duplicate && !refused {
        return Err(error);
    }

    let stream = bus
        .event_store()
        .load_stream("Account", &command.account_id)
        .await
        .map_err(|source| CommandBusError::LoadFailed {
            aggregate_id: command.account_id.clone(),
            source,
        })?;
    match stream.iter().find(|event| event.event_id == command.request_id) {
        Some(stored)
            if stored.event_type == "Deposited"
                && stored.payload == json!({ "amount": command.amount })
                && stored.audit.actor_id == actor_id =>
        {
            Ok(Outcome::Accepted)
        }
        // Another content or actor, or (`None`) an event of another stream.
        Some(_) => Ok(Outcome::RequestIdReused),
        None if duplicate => Ok(Outcome::RequestIdReused),
        // Refused, and never saved: a genuine rejection.
        None => Err(error),
    }
}
```

- **Always compare.** `DuplicateEvent` says that the id is taken, not that this request
  was saved. The same content means "already accepted": answer as for the first try. Other
  content means that the client used one id for two requests: reject it.
- **[Forgettable fields](forgettable-payloads.md) need `personal::compare_request`.** The stored event
  holds markers in their place, so `==` is always false. Pass the payload with the plain values, as
  `handle` builds it:

  ```rust
  use arc_core::personal::{compare_request, RequestMatch};

  let request = json!({ "customer_id": command.id, "plan": command.plan, "name": command.name });
  match compare_request(bus.event_store(), stored, &request).await? {
      RequestMatch::Same => { /* accepted earlier */ }
      RequestMatch::Different => { /* the id was used for something else */ }
      RequestMatch::PersonalDataGone => { /* all that is left is the same */ }
      _ => { /* a later release may add a case */ }
  }
  ```

  `PersonalDataGone` means that the person was erased (or the row was lost), so nobody can compare the
  personal fields any more. Usually "already accepted" is the right answer. The resend saved nothing,
  so it did not bring the data back.
- **A rule can answer first.** The second try is decided on the state that the first one
  changed, so `handle` may refuse it ("the account is already open") before anything is
  appended. That is why the example also looks for the event after a `HandleFailed`.
- **Several events from one command** each need an id that is the same on every try. Derive
  them from the request id, for example `Uuid::new_v5(&request_id, b"1")` for the second
  event (the `v5` feature of `uuid`). An append is all or nothing, so finding the first event
  is enough. The same id twice in one append is a `DuplicateEvent` too, although nothing is
  stored under it.
- **`ConcurrencyConflict` is another answer:** none of the request's ids are stored, another
  change came first, and the client can load the new state and decide again. If it still
  sends the same request, it keeps the same id.
- **After `CommitUnknown`** nobody knows whether the events are saved. Sending the same
  request again, with the same ids, answers it: either it is saved now, or the answer is
  `DuplicateEvent` and you compare as above. With new ids it could be saved twice. Loading the
  stream does not settle it: finding the events proves that they are saved, but not finding them
  proves nothing, because the database can still be finishing the commit.
  A timeout or a cancelled request around `dispatch` or `transaction` leaves the same doubt,
  without an error that says so.
  Events saved this way were not delivered. With [durable publication](#durable-publication) the
  relay delivers them. Without it, other event handlers never see them, and read models miss them
  until the next catch-up: `arc serve` runs one
  [every 60 seconds](configuration.md#periodic-projection-catch-up), other hosts call
  `ProjectionEngine::sync_all`. A resend that answers `DuplicateEvent` delivers nothing.
- **After `PublishFailed`** the events are saved and only their delivery failed. Do not send
  the command again with a new id.

Arc does not store request ids or first answers of its own; the event is the record.
For work done offline on a device and sent later, see [Sending offline work](offline-queue.md).
`arc-web`'s `AppError` answers a `DuplicateEvent` with 409 and
`{"error":"DuplicateEvent","message":"This event id is already used.","event_id":"..."}`,
and a `CommitUnknown` with 500 and `"error":"CommitUnknown"`. Its message tells the client to check
whether the request was saved, and to send it again only with an id of its own that stays the same.
That is safe only if your application makes its event ids from that id, as above.

## Several aggregates in one transaction

`dispatch` saves one aggregate. **That is enough for most work**, and it is the default to keep: an
aggregate is the boundary inside which a rule must always hold, and other parts of the application
can follow its events a moment later, through a projection or an event handler.

Use `bus.transaction` when two histories would be wrong without each other even for a moment, such as
a withdrawal from one account and the deposit to another. If you need it for most commands, the
aggregates are probably split in the wrong place.

```rust
use arc_core::command_bus::{CommandBus, CommandBusError, CommandContext};

async fn transfer(
    accounts: &CommandBus<Account>,
    ledger: &CommandBus<Ledger>,
    order: &Transfer,
    context: &CommandContext,
) -> Result<(), CommandBusError> {
    accounts
        .transaction(|tx| async move {
            tx.dispatch(accounts, order.withdrawal(), context.clone()).await?;
            tx.dispatch(accounts, order.deposit(), context.clone()).await?;
            tx.dispatch(ledger, order.record(), context.clone()).await?;
            Ok(())
        })
        .await
}
```

**Give the events fixed ids, a different one for each command.** Here `withdrawal()`, `deposit()` and
`record()` each derive their own from the id of the transfer, so that it is the same on every try:

```rust
let withdrawal_id = Uuid::new_v5(&transfer_id, b"withdrawal");
let deposit_id = Uuid::new_v5(&transfer_id, b"deposit");
let record_id = Uuid::new_v5(&transfer_id, b"record");
```

One id for all three is a `DuplicateEvent` on the first try already, and nothing is saved.
With fixed ids, a client that got no answer can send the transfer again without moving the money
twice. The answer is then `DuplicateEvent`, or `HandleFailed` when a rule refuses the second try
first, for example because the first one emptied the account. See [Safe retries](#safe-retries) for
how to tell both from a real refusal.

Each command names the command bus of its own aggregate. The closure uses references (`accounts`,
`order`), because it can run more than once; with an owned `Arc`, take `let accounts = &accounts;`
first. The closure can return any value, and any error type that implements `From<CommandBusError>`.

Commands run one at a time. Await each `tx.dispatch` before you start the next: two at once, with
`join!` for example, are refused.

**What it guarantees**

- All events are saved, or none are. Nothing is saved when a command is refused, when the closure
  returns an error, or on a `ConcurrencyConflict` or a `DuplicateEvent` of any of the aggregates.
- One error does not tell which of the two happened: `CommitUnknown`, when the connection was lost
  during the commit (`error.is_commit_unknown()`). Never treat it as "nothing was saved". Send the
  same commands again with the same event ids. Loading the streams is not enough: see
  [Safe retries](#safe-retries).
- A failed command stops the transaction even if the closure ignores its error: the first error is
  returned. A command that the closure cancels (a timeout) or never awaits counts as failed too.
- The closure must be finished with the transaction when it returns. If a clone of `tx` is still
  alive, in a spawned task that was not awaited for example, nothing is saved. If a task reports
  through a channel, await the task too, or drop its `tx` before it sends.
- A later command on the same aggregate sees the events of the earlier one.
- Projections, handlers and publication start only after the commit. The events of each command go
  through its own bus, in the order of the commands, with that bus's
  [delivery timing](#delivery-timing).

**After the commit, a delivery can still fail.** The events stay saved and the other deliveries still
run. Without durable publication the first failure is returned as
`CommandBusError::CommittedDeliveryFailed { aggregate_id, source }`, which names the aggregate whose
events were not delivered. It means *saved*: do not send the commands again. `arc-web` answers it
with 500 and `"error":"CommittedDeliveryFailed"`. (A single `dispatch` reports the same case as
`PublishFailed`.)

**Use [durable publication](#durable-publication) on every bus that takes part.** The events of a
transaction are delivered one command after another. If the caller goes away in between (a closed
request, a timeout around `transaction`, a crash), the later deliveries never run, and one aggregate
is projected and the other is not. The same goes for events that were saved although the answer was
`CommitUnknown`. With durable publication those events stay pending and the relay delivers them.

**Retries.** A [transient database error](#retrying-transient-database-errors) runs the whole closure
again, under the retry policy of the bus that `transaction` was called on. Keep emails, calls to other
systems and other side effects out of the closure. A `CommitUnknown` is not retried, because the
events may be saved already. A `ConcurrencyConflict` is not retried either: load the
new state and decide again. Two transactions that use the same aggregates in opposite orders wait for
each other in line; the later one then gets a conflict.

**Limits**

- Every bus must save to the same database and schema with the same signing key, the same
  [actor signing](integrity-chain.md#sign-the-actor) setting and, on PostgreSQL, the same `WriteGuard` (one `Arc`, shared). Another bus is refused before anything is written. Stacks
  that `arc_stack` built on one database URL fit together. An in-memory SQLite database fits only with
  clones of the same store.
- The events that `tx.dispatch` returns are not saved yet, and queries inside the closure do not see
  them.
- `bus.dispatch` inside the closure is not part of the transaction: it saves on its own. If you must
  call it there, do not pass its error on with a plain `?`. Its `PublishFailed` means that *its*
  events are saved, and nothing of the transaction. Coming out of `transaction`, a `PublishFailed`
  therefore always means that the transaction saved nothing; only `CommittedDeliveryFailed` means that
  it was saved. Turn it into an error of your own, or call `bus.dispatch` before or after the
  transaction.
- A command that returns no events writes nothing, so nothing checks that its aggregate stayed the
  same until the commit. For example, a transfer first sends `CheckOpen` to the receiving customer,
  which answers "yes, open" without an event. Someone closes that customer before the commit: there
  is no conflict, and the money goes to a closed customer. If the others depend on such a check, let
  the command record an event (`TransferAccepted`). The commit then checks that aggregate's version
  too, and the transaction gets a `ConcurrencyConflict`.
- Keep the closure short. A longer one meets more conflicts. And the
  [5-second grace](#durable-publication) in which other processes leave new events alone counts from
  the moment a command is handled, not from the commit. If the closure takes longer than that, the
  relay of another process can deliver an event at the same time as this one, so its handlers see it
  twice.
- The SQLite, PostgreSQL and in-memory stores support it. A custom store must implement
  `EventStore::append_batch` and `transaction_scope`; until then the first command fails with
  `EventStoreError::Unsupported`. Laravel for Rust applications use
  [`arc_laravel::transaction`](laravel.md#one-transaction-retried-arc_laraveltransaction), which also
  covers model writes.
- It is not a saga: it cannot include another database, a payment provider or a message broker.

The reasons are in
[ADR 0007](architecture-decisions/0007-multi-aggregate-transactions.md).

## Delivery timing

By default (`Delivery::BeforeResponse`) every handler runs before `dispatch`
returns, exactly as before: read models are current when the command returns,
and with durable publication the acknowledgement runs inline too.

`Delivery::AfterResponse` is an opt-in: `dispatch` returns as soon as the event's
transaction commits, and a background tokio task publishes to the main bus and
acknowledges afterwards. Batches of one command bus run one at a time; the events
of one aggregate arrive in commit order, but batches of different aggregates can
run in a different order than they committed. Handlers that the response depends on, such as projections, go on a
before-response bus, which always runs inline:

```rust
use arc_core::command_bus::CommandBus;
use arc_core::delivery::Delivery;

let bus = CommandBus::<ProductAggregate>::new(store, Box::new(side_effects))
    .with_before_response(Box::new(projections)) // inline, before dispatch returns
    .with_delivery(Delivery::AfterResponse);     // side_effects run afterwards

bus.dispatch(command, context).await?;  // products_view is current
bus.wait_for_deliveries().await;        // tests and shutdown: side effects ran
```

Applications built with `ArcAppBuilder` (the reference app and `arc new` apps)
read the choice from `ARC_EVENT_DELIVERY` (`before_response`, the default, or
`after_response`). They always register projectors on the before-response bus,
so `users_view`, the session user and admin pages read their own writes in both
modes. Under `EVENT_BUS=nats`, `after_response` moves the NATS publish off the
request path. `arc_stack::es_stack::build` reads the same variable.

Trade-offs of `after_response`:

- **Read models fed by the main bus are not up to date on return.** Only the
  before-response bus is.
- **Failures are logged, not returned.** With durable publication the event stays
  pending and the relay delivers it again; without it (`EVENT_BUS=inprocess`), a
  failed after-response handler is not retried.
- **Redelivery after a crash.** A process that stops after the commit but before
  the background delivery leaves durable events pending, and the relay delivers
  them later (at least once). Handlers must be idempotent.
- **Shutdown.** `CommandBus::wait_for_deliveries()` (one bus) and
  `arc_core::delivery::wait_for_deliveries()` (the whole process) wait for queued
  deliveries. After the server stops, `arc-web` first lets the relay and the
  projection catch-up finish their pass (up to ten seconds), then waits for the
  deliveries (up to ten seconds), then flushes buffered acknowledgements. To run
  code after that, see [Server Hooks](server-hooks.md). Do not call either from a handler. An event
  bus that finishes delivery in a task of its own after `publish` returns (as
  arc-laravel's does) registers it with `arc_core::delivery::track`, so the
  process-wide wait and the relay's in-flight check see it.

A before-response failure skips the main bus. Without durable publication
`dispatch` returns `PublishFailed` (the events stay committed); with it, the events
stay pending and `CommandBus::relay_pending_publications` delivers both buses again.

## Durable publication

`CommandBus::with_durable_publication()` (used under `EVENT_BUS=nats`) keeps every
committed event pending until its delivery is acknowledged. The SQLite and
Postgres stores track this with a cursor per aggregate type
(`event_publication_cursors`) and the delivered ids above it
(`event_publication_acks`): an event is pending when it sits after its type's
cursor without an acknowledgement, whether or not it was appended durably (seeders
and console writes of the type are published too). The only publication write on
the command path is one statement per type per process: the type's first durable
append makes sure its cursor exists, in the same transaction, so a crash right
after that commit cannot strand the event. Acknowledgements are buffered in memory
and a background flush persists them in one short transaction every 250 ms
(`with_ack_flush_interval`), moving the cursor over the delivered run; a failed
flush keeps them buffered and is retried every interval. On Postgres the flush
writes the acknowledgements first, in a transaction without a table lock, then
moves the cursor in a second, READ COMMITTED transaction (whatever
`default_transaction_isolation` says) under a lock on `events` that keeps
concurrent appends out for a few statements, waiting at most 50 ms for it
(`lock_timeout`), so it never queues appends behind autovacuum or
`CREATE INDEX CONCURRENTLY`. When the lock is not available the
acknowledgements still commit and only the cursor move waits for the next flush,
so a relay never delivers an acknowledged event again.

`pending_publications` skips events younger than a 5-second grace window
(`with_publication_grace`), counted from the moment the command was handled, so a relay does not redeliver deliveries still in
flight in another process, and the relay skips events whose delivery is running
in this process. Several processes can share one database. Acknowledgements lost
in a crash are only delivered again, never skipped. Call
`CommandBus::flush_publications()` (or the store's `flush_publication_cursor()`)
before a process stops.

## Refusing writes

`CommandBus::with_write_refusal(check)` refuses every command while `check` returns `true`. The command
fails with `CommandBusError::WritesRefused` before its aggregate is loaded: `handle` does not run,
nothing is saved and nothing is retried. Loading, relaying and flushing go on.

The check runs at the start of each attempt, for each command of a
[transaction](#several-aggregates-in-one-transaction) and again before its commit, and for
`erase_subject`, which fails with `EventStoreError::WritesRefused`. `is_writes_refused()` is `true` for
both, and for a PostgreSQL write guard that returns `EventStoreError::WritesRefused`. `arc-web`'s
`AppError` answers all of them with 503.

A server sets it for all its aggregates with `ArcAppBuilder::refuse_writes_when`: see
[Server Hooks](server-hooks.md#refuse-writes). The check is not a lock. To be certain, use a
[write guard](server-hooks.md#only-one-writer-for-certain).

## Snapshots

Once five events have accumulated since the last snapshot, the command that
crosses that threshold also writes a snapshot of the aggregate
(`SnapshotPolicy::EveryNEvents(5)`, the default). Later commands load that
snapshot plus any later events instead of replaying the whole stream. The event
log stays the source of truth; a snapshot only makes loading cheaper.

- **Aggregates are serializable.** `Aggregate` requires `Serialize` and
  `Deserialize`; derive both on the aggregate struct. `to_snapshot` and
  `from_snapshot` default to `serde_json` and rarely need overriding.
- **Revisions.** A snapshot is stored as `{"revision": R, "state": ...}`, where
  `R` is the aggregate's `SNAPSHOT_REVISION` (default `1`). When you change
  `apply` or what a field means, bump it:

  ```rust
  impl Aggregate for ProductAggregate {
      const SNAPSHOT_REVISION: u32 = 2;
      // ...
  }
  ```

  Snapshots from another revision, and state that no longer decodes, are
  ignored: the bus replays the stream and the next command that crosses the
  threshold rewrites the snapshot.
- **Atomic where supported.** The SQLite store commits the events and the
  snapshot in one transaction; if the snapshot
  write fails, the command fails and nothing is saved. Other stores (Postgres,
  custom stores using the default `append_request`) save the snapshot after
  the append, and a snapshot failure only logs a warning.
- **Integrity.** With `EVENT_INTEGRITY_KEY` set, the SQLite and Postgres stores
  add a `mac` and `key_id` to the stored snapshot. The MAC covers the aggregate
  type and ID, the version, the state, and the integrity signature of the event
  at that version. A snapshot that does not verify is ignored and the signed
  event stream is replayed instead.
- **Opting out.** `CommandBus::with_snapshot_policy(SnapshotPolicy::Disabled)`
  (or `USER_SNAPSHOT_INTERVAL_EVENTS=0` for the reference app's user
  aggregate) replays the full stream on every command and never writes
  snapshots. `EveryNEvents(n)` snapshots once `n` events have accumulated
  since the snapshot the command loaded from; `EveryNEvents(1)` writes one
  with every command. The reference app reads `n` from
  `USER_SNAPSHOT_INTERVAL_EVENTS` (default `5`).

## Why it exists

Controllers should handle HTTP concerns, while aggregates should enforce business rules. The command bus connects those layers and ensures every write follows the same persistence, concurrency, audit, event-publishing, and snapshot process.

## Why it has an aggregate type

```rust
CommandBus<ProductAggregate>
CommandBus<OrderAggregate>
```

Each bus accepts only the command type belonging to its aggregate. Rust therefore prevents a Product command from being sent to the Order aggregate.

Arc creates one typed command bus for every aggregate registered with the server:

```rust
ArcApp::builder()
    .register_aggregate::<ProductAggregate>()
    .register_aggregate::<OrderAggregate>()
```

Routes receive the bus they need through Actix:

```rust
async fn create_product(
    bus: web::Data<CommandBus<ProductAggregate>>,
) {
    bus.dispatch(product_command, context).await;
}
```

> **Note:** [`web::Data`](project-structure.md#actix-shared-application-data) gives the route access to the shared Product command bus that Arc created when the server started.

## Implementation

The framework implementation is in [`crates/arc-core/src/command_bus.rs`](https://github.com/lotharthesavior/arc/blob/master/crates/arc-core/src/command_bus.rs). Look for `CommandBus<A>` and its `dispatch` method.

Next, follow a complete request through [Application Workflows](workflows.md).

## Sharing one stack with other adapters

Build a stack once with the headless `arc-stack` crate and share its handles with the HTTP server and other adapters. The caller must bring projections up to date before serving, with `projection_engine.sync_all()` (it catches up from checkpoints and rebuilds only a projection that was never built or whose projector version changed; see [ADR 0006](architecture-decisions/0006-projection-checkpoints.md)). Arc does not sync a supplied stack or accept separate projector or snapshot configuration for it.

```rust,ignore
use arc_stack::{config::DatabaseDriver, es_stack};
use arc_web::ArcApp;

let stack: es_stack::SharedStack<ProductAggregate> = es_stack::build_with_driver(
    DatabaseDriver::Sqlite, database_url, projectors, snapshot_policy,
).await?.into();
let report = stack.projection_engine.sync_all().await?; // log report.failures
let app = ArcApp::builder()
    .register_aggregate_with_stack::<ProductAggregate>(stack.clone())
    .register_routes(product_routes);
// Other adapters can use stack.command_bus and stack.read_model_store.
```

A supplied stack uses the in-process event bus only: every `arc_stack::es_stack` builder wires one. If `EVENT_BUS` selects another bus (for example `EVENT_BUS=nats`), `serve` returns an `InvalidInput` error naming the aggregate and `EVENT_BUS` before it binds. Use `register_aggregate::<A>()` for a NATS deployment.

`ArcAppBuilder::refuse_writes_when` cannot add its check to the command bus of a supplied stack. Build that bus with `CommandBus::with_write_refusal` and the same check, or `serve` returns an `InvalidInput` error. A supplied stack cannot [start in standby](server-hooks.md#hand-over-without-stopping-reads). To give Arc only your own stores, use [`register_aggregate_with_stores`](server-hooks.md#only-one-writer-for-certain).

The stack and `DATABASE_URL`/`DATABASE_DRIVER` must name the same database. The server resolves those variables (and the backend pinned with `ArcAppBuilder::database`) before anything starts, and its health check and JWT session store use them, not the database the stack was built on. `es_stack::build(url, ..)` resolves the backend from `url` and the optional `DATABASE_DRIVER` assertion, rejecting a disagreement ([ADR 0005](architecture-decisions/0005-single-database-backend-per-app.md)).

The existing `arc_web::helpers::es_stack` and `arc_web::helpers::config::DatabaseDriver` paths remain available as re-exports of the same types and functions.
