# Arc on Laravel for Rust

`arc-laravel` runs Arc's event store and event bus on a [Laravel for Rust](https://laravel.com/rust)
application's SQLite or PostgreSQL connection. Arc events and Laravel models live in the same
database and can commit or roll back together in one `db::transaction`.

The crate targets `laravel-rust` **0.7.0** exactly (released 2026-12-26; edition 2024, Rust
1.99). Laravel for Rust is in beta and each minor version may change its public API, so the pin
is exact: your app must require the same `laravel-rust = "=0.7.0"`. If your app is on an older
version, start with [Moving from Laravel for Rust 0.4](#moving-from-laravel-for-rust-04) or
[from 0.2](#moving-from-laravel-for-rust-02).

## The developer choice: CRUD or event sourcing

Each operation in your application is one of two kinds:

- **CRUD**: you write a Laravel model (`create!`, `update!`). The row is the truth.
- **Event sourcing**: you dispatch an Arc command (`commands.dispatch(...)`). The aggregate's
  `handle` checks the business rules before anything is saved, so an invalid command never
  becomes an event. The events are the truth.

Both kinds can run in one `db::transaction`: the model row, the events and the aggregate's
snapshot commit together, or none of them does.

**One direction only.** Arc events reach Laravel listeners (as `ArcEventDispatched` after the
response, or `ArcEventCommitted` before it), but
Laravel events are not saved in Arc and reach only Laravel listeners. Put each reaction in one
kind of listener — an Arc `EventHandler` or a Laravel `#[listener]` — or it runs twice.

## Install

Run this from the root of your Laravel for Rust 0.7 app:

```sh
arc laravel install
laravel migrate
```

The command:

- adds `arc-core` and `arc-laravel` to `Cargo.toml`, with the database feature your
  `laravel-rust` line enables, and pins `laravel-rust` to `=0.7.0`, keeping its features;
- registers `ArcServiceProvider` in `src/app.rs`;
- adds two optional settings to `.env` and `.env.example`, commented out.

Running it again changes nothing. When it can't edit a file safely, or the app uses another Laravel
version, it changes nothing and tells you what to do. Next, [bind a command bus](#wire-it-up) and
[schedule a relay](#reacting-to-events) for each aggregate.

`laravel new` creates an app on Laravel's newest version. If that is no longer 0.7, start a new app
from Laravel's 0.7.0 starter instead:

```sh
git clone --branch v0.7.0 https://github.com/laravel/rust my-app
cd my-app
cp .env.example .env
laravel key:generate
```

Generate the key before you install Arc: with `ArcServiceProvider` registered, every command of the
app, `key:generate` included, needs a database it can reach.

### Install by hand

```toml
# Cargo.toml of your Laravel app
[dependencies]
arc-core = "0.13"
arc-laravel = "0.14"
laravel-rust = "=0.7.0"
```

A Laravel app already has a `laravel-rust` line: change its version and keep its features. Don't
add a second line.

`arc-laravel` enables `laravel-rust`'s `database-sqlite` feature (its default `sqlite`
feature). For PostgreSQL, enable `postgres` (`features = ["postgres"]`, or
`default-features = false, features = ["postgres"]` for PostgreSQL only); see
[PostgreSQL](#postgresql). Your app keeps its own features.

## Wire it up

`arc laravel install` adds the `with_providers` call. The command bus is yours to add, one for each
aggregate:

```rust
// src/app.rs
use arc_laravel::{ArcLaravelEventBus, ArcServiceProvider, LaravelEventStore};
use laravel::Application;
use laravel::container::Container;
use laravel::foundation::ApplicationBuilder;

use crate::domain::Account; // your arc_core::aggregate::Aggregate

laravel::db::migrations!(fn migrations = "database/migrations"); // your app's own migrations

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_migrations(migrations())
        .with_providers(|providers| {
            providers.add(ArcServiceProvider);
        })
        .with_services(|services| {
            services.singleton(async |app: Container| {
                let store = app.resolve::<LaravelEventStore>().await?;
                let bus = app.resolve::<ArcLaravelEventBus>().await?;
                Ok(arc_laravel::command_bus::<Account>(&store, &bus)?)
            });
        })
    // ... your routes, schedule and the rest
}
```

`ArcServiceProvider`:

- **config** reads `ArcConfig` from the environment:

  | Variable | Meaning |
  |---|---|
  | `ARC_DB_CONNECTION` | Laravel connection with Arc's tables. Unset: the default connection. Without `ARC_SEPARATE_DATABASE` it must be the default connection (the one `db::transaction` uses), or boot fails. |
  | `ARC_SEPARATE_DATABASE` | `true` keeps Arc's tables in a database of their own on `ARC_DB_CONNECTION` (see [Separate database](#separate-database)). Default `false`. |
  | `ARC_EVENT_DELIVERY` | When the provider's bus runs Arc handlers and `ArcEventDispatched` listeners: `after_response` (default; in the background, after the command returns) or `before_response` (inline after the commit). `ArcEventCommitted` listeners always run before the response. See [Reacting to events](#reacting-to-events). |
  | `ARC_GROUP_COMMIT_MAX_COMMANDS` | Standalone commands (outside any transaction) per shared transaction. Default `1` (off); `0` or above `1000` fails boot. Recommended on SQLite under many writers. On PostgreSQL leave it off unless hot-stream contention dominates: there it roughly matches throughput with lower tail latency, but spread workloads get about 2.5x fewer requests a second and higher latency. See [Group commit](#group-commit). |
  | `ARC_GROUP_COMMIT_MAX_WAIT_MS` | With group commit on, how long the first queued command waits for others. Default `2`; above `1000` fails boot. |
  | `ARC_BUSY_RETRY_ATTEMPTS` | How many times a command that failed because the database was busy runs again, outside any transaction (see [Busy databases](#busy-databases)). `0..=20`, default `5`; `0` turns it off. Out of range fails boot. |
  | `ARC_BUSY_RETRY_MAX_MS` | Longest pause between two attempts, in milliseconds (`10..=10000`, default `500`). Pauses start at 10 ms and double, with jitter. |
  | `ARC_BUSY_RETRY_BUDGET_MS` | No retry starts a pause ending later than this many milliseconds after the first attempt (`1..=600000`, default `15000`); the last attempt can add up to the database's busy or lock timeout. |
  | `ARC_PUBLICATION_GRACE_MS` | How old an event must be before the relay sees it as pending, so it doesn't redeliver events still being delivered after their commit (after-response delivery included). Default `5000`; `0` turns the window off (tests). |
  | `ARC_PUBLICATION_ACK_FLUSH_MS` | How long a delivery acknowledgement may stay only in memory before a background flush persists it, batched, in a transaction of its own. Default `250`. Must be below a non-zero grace window, or boot fails. |
  | `ARC_EVENT_INTEGRITY_KEY` | HMAC key (at least 32 bytes, raw) that signs events and is verified on every load. Falls back to `EVENT_INTEGRITY_KEY`. Both unset: no signing. Set it before the first event is saved: events saved without a key can't be loaded once a key is set. Create one with `openssl rand -base64 48`. |
  | `ARC_EVENT_INTEGRITY_KEY_ID` | Stored with each signature. Falls back to `EVENT_INTEGRITY_KEY_ID`, then `default`. |
  | `ARC_EVENT_INTEGRITY_SIGN_ACTOR` | `true` makes the signatures of new events also cover `actor_id`, which can then never be changed. Default `false`. Falls back to `EVENT_INTEGRITY_SIGN_ACTOR`. Without a key, or with a value that is not true or false, boot fails. Upgrade every process on the database first: see [Sign the actor](integrity-chain.md#sign-the-actor). |
  | `EVENT_INTEGRITY_KEY`, `EVENT_INTEGRITY_KEY_ID`, `EVENT_INTEGRITY_SIGN_ACTOR` | The variables Arc's own stack reads. Used only when the `ARC_` variable is unset, so an Arc process and a Laravel app sharing one file sign with the same key. |

- **register** adds Arc's migration (`events`, `snapshots`, `event_publications`,
  `event_publication_cursors`, `event_publication_acks`) to `migrate`, and binds `LaravelEventStore` and
  `ArcLaravelEventBus` as singletons.
- **boot** fails on a key shorter than 32 bytes, an unknown `ARC_EVENT_DELIVERY`, an out-of-range
  `ARC_BUSY_RETRY_*` setting, a connection that isn't SQLite or PostgreSQL (or whose cargo feature is off), a database
  that has only some of Arc's tables, or an inconsistent connection choice (see
  [Separate database](#separate-database)). A database with none of Arc's tables only logs a
  warning, so `migrate` can still run.

Run `laravel migrate` (or `cargo run -- migrate`) to create the tables.

`arc_laravel::command_bus` builds `CommandBus::new(store, bus).with_durable_publication()` and
wraps it in a `LaravelCommandBus<A>`, which derefs to the `CommandBus` and adds the optional
[group commit](#group-commit). Durable publication is the mode to use: delivery runs after the commit, and an event counts as
delivered only once delivery succeeded (see [Publication cursor](#publication-cursor)).

### Snapshots

The command bus snapshots the aggregate once 5 events accumulated since its last snapshot
(Arc's default `SnapshotPolicy::EveryNEvents(5)`; chain `.with_snapshot_policy(..)` on the
command bus to change it), and the store writes that snapshot in the append's own transaction (`EventStore::append_request`): a snapshot never exists without
its events, a failed snapshot write fails the command, and a rollback discards both. The next
command loads the snapshot and the events after it instead of replaying the whole stream.

Aggregates must derive `Serialize` and `Deserialize`. Snapshots are stored as
`{"revision": R, "state": ...}` and used only when `R` equals the aggregate's
`SNAPSHOT_REVISION`: **bump `SNAPSHOT_REVISION` whenever `apply` or the aggregate's fields
change meaning**, so old snapshots are ignored (replayed) and rewritten. With an integrity key,
each snapshot also carries a MAC over the signature of the event at its version; a snapshot that
is unsigned or doesn't verify is ignored and the stream is replayed.

## A handler: model and command in one transaction

```rust
use arc_core::command_bus::CommandContext;
use arc_laravel::LaravelCommandBus;
use laravel::container::Inject;
use laravel::model::create;
use laravel::prelude::*;

use crate::domain::{Account, AccountCommand};
use crate::models::Widget;

/// `POST /api/accounts/{id}`
pub async fn open_account(
    commands: Inject<LaravelCommandBus<Account>>,
    Params(id): Params<String>,
) -> laravel::Result<String> {
    // Like `db::transaction`, and run again, whole, when the database was busy.
    arc_laravel::transaction(async |_| {
        create!(Widget { name: &id }).await?;                       // CRUD
        commands
            .dispatch(AccountCommand::Open { id: id.clone() },      // event sourcing
                      CommandContext::for_actor("api"))
            .await?;
        Ok(format!("opened {id}"))
    })
    .await
}
```

If `handle` rejects the command, or anything after it fails, the transaction rolls back: no
widget, no events, no snapshot, and no handler or listener runs. (This handler is
the crate's `tests/handler.rs`.) `arc_laravel::transaction` is `db::transaction` plus a retry
of the whole closure on a busy database: see [Busy databases](#busy-databases). The closure
must be `Clone`, as for `db::transaction_with_attempts` (a closure that only borrows is).

### Busy databases

When the database is busy (SQLite `BUSY`/`LOCKED` after the connection's busy timeout, or
PostgreSQL `40001`, `40P01` or `55P03`), the store returns `EventStoreError::Transient` (its
message starts with `BUSY_PREFIX` or `RETRYABLE_PREFIX`). Nothing was written.

- **Outside a transaction** `LaravelCommandBus::dispatch` runs the whole command again (reload,
  `handle`, append) with jittered exponential backoff, under the store's retry policy
  (`ARC_BUSY_RETRY_*`, or `.with_retry_policy(RetryPolicy::..)` on the bus). A grouped command
  whose batch failed this way is resubmitted to a new batch. `handle` can therefore run more
  than once for one dispatch: keep it free of side effects and put them in listeners and
  handlers. Events are delivered once, after the attempt that committed. The aggregate's
  command type must be `Clone`; `dispatch_once` runs a single attempt without it.
- **Inside your transaction** the command runs once: a savepoint cannot be retried, and
  retrying the command alone would leave the rest of your transaction behind. Retry the whole
  transaction with `arc_laravel::transaction` (below).

### One transaction, retried: `arc_laravel::transaction`

Use it instead of `db::transaction` for "model row + command in one transaction":

```rust
let widget = arc_laravel::transaction(async |_| {
    let widget = create!(Widget { name: &id }).await?;
    commands.dispatch(AccountCommand::Open { id: id.clone() }, ctx.clone()).await?;
    Ok(widget)
})
.await?;
```

Commands on several aggregates in that closure are saved together too. The `bus.transaction` of the
other stores ([Several aggregates in one transaction](command-bus.md#several-aggregates-in-one-transaction))
is not available on arc-laravel's store: this one covers model writes as well. Arc's
`CommandBus::transaction` on a `LaravelEventStore` (reached through `Deref`, because
`LaravelCommandBus::transaction` is this Laravel transaction) fails at the first command with
`CommandBusError::AppendFailed { source: EventStoreError::Unsupported, .. }` and stores nothing.

Also `arc_laravel::transaction_with_policy(policy, ..)`, `LaravelEventStore::transaction(..)`
and `LaravelCommandBus::transaction(..)` (the bus's own policy). The free function resolves the
`LaravelEventStore` the provider registered, so it runs on the store's connection and under its
policy from `ARC_BUSY_RETRY_*` (`ARC_BUSY_RETRY_ATTEMPTS=0` turns it off).

- **What it retries.** A failure that `arc_laravel::is_retryable` accepts: an Arc error that was
  transient (above), or the database's own raw error of the same kind: SQLite `BUSY`/`LOCKED`
  (also `SQLITE_BUSY_SNAPSHOT`), PostgreSQL `40001`, `40P01`, `55P03`. So a plain model write
  that met a lock is retried too. Laravel rolls the transaction back, the helper waits (jittered
  exponential backoff, at most `ARC_BUSY_RETRY_ATTEMPTS` retries, within the budget) and runs a
  fresh clone of the closure in a new transaction.
- **What it never retries.** A `ConcurrencyConflict`, a domain rejection, a constraint
  violation, any other error, and anything after the commit: an `AfterCommitError` is
  returned as it is, the data is committed.
- **SQLite takes the write lock first.** Laravel for Rust begins every transaction on a
  writable SQLite connection with `BEGIN IMMEDIATE`, so each attempt holds the write lock
  before the closure runs, and a closure that reads before it writes cannot fail at once with
  `SQLITE_BUSY_SNAPSHOT` after another connection committed in between. The wait for a rival
  writer happens once, at the start, under the busy timeout; a start that stays busy is
  retried like any busy attempt. PostgreSQL needs nothing like it.
- **Keep SQLite transactions short, even read-only ones.** `BEGIN IMMEDIATE` doesn't depend on
  what the closure does, so a transaction that only reads also holds the write lock from its
  beginning to its end, and every other writer waits for it. Run plain reads outside a
  transaction, and slow work (HTTP calls, mail) before or after it.
- **Only the outermost transaction retries.** Called inside an open transaction (any of the
  helper, `db::transaction`, a handler running in one) it runs the closure once, in a
  savepoint, and returns the error for the outer call to handle.
- **The closure may run more than once**, and so may `handle`: keep side effects other than
  database writes out of it (or in `db::after_commit`, which runs only for the attempt that
  committed, or in listeners).
- Each retry is logged like the bus's (`warn` for the first, `debug` after), and an exhausted
  policy logs one `error` with the attempts and elapsed time.

For a loop of your own, `arc_laravel::is_retryable(&error)` is the test:

```rust
let mut attempts = 0;
loop {
    match db::transaction(async |_| { /* models + commands.dispatch(..) */ Ok(()) }).await {
        Err(error) if arc_laravel::is_retryable(&error) && attempts < 3 => attempts += 1,
        result => break result,
    }
}
```

#### Plain `db::transaction_with_attempts` on SQLite

`laravel::db::transaction_with_attempts(attempts, closure)` is Laravel's own retry, and it is
enough when the closure holds **only model writes** (no Arc command inside):

```rust
use laravel::db;

// Up to 3 runs in total: the first and at most 2 retries.
db::transaction_with_attempts(3, async |tx| {
    db::query!(tx, "UPDATE widgets SET stock = stock - 1 WHERE id = {id}")
        .update()
        .await?;
    Ok(())
})
.await?;
```

- **`attempts` counts the first run** and must be at least 1 (`0` is an error). The closure must
  be `Clone`: each run gets a fresh clone, so state captured by value is not carried over.
- **What it retries**: a raw SQLite `BUSY`/`LOCKED` (any extended code) that reaches Laravel as a
  database error, and PostgreSQL `40001`/`40P01`. Constraint violations, lost connections and
  your closure's own errors are never retried. Each failed run rolls back and drops its
  `db::after_commit` work; the next run starts at once, **with no pause** between runs.
- **Only the outermost transaction retries.** Inside an open transaction it runs once, in a
  savepoint.
- **It cannot retry an Arc command.** A busy database reaches Laravel inside Arc's
  `CommandBusError`/`EventStoreError::Transient`, which Laravel does not recognise, and the
  command bus itself never retries inside your transaction (a savepoint cannot be retried, and
  retrying only the command would leave the rest of your transaction behind). Use
  `arc_laravel::transaction` as soon as the closure dispatches a command.
- **The closure re-runs entirely.** Keep everything that is not a database write out of it (HTTP
  calls, mail, queue pushes, file writes), or register it with `db::after_commit`, which runs
  only for the run that committed. Arc appends, snapshots and model writes of a failed run
  roll back together, so database effects are never doubled. Read inputs inside the closure, not
  before it, so a retry sees the committed state. Make the closure's writes depend on that state
  (`stock = stock - 1`, an insert guarded by a unique key), not on a value read earlier.
- **Choosing `attempts`.** `3` to `5` is plenty. Each run waits up to the connection's
  `busy_timeout` (Laravel's default 5000 ms) for the lock before it fails with `BUSY`, so the
  worst case is about `attempts` times the timeout, and more attempts only queue writers behind
  a stalled disk. With a `busy_timeout` of zero every run fails at once and an immediate re-run
  mostly fails again. In WAL mode readers never block the writer, so contention is
  writer against writer.
- **PostgreSQL** has no busy timeout: the same call retries serialization failures and
  deadlocks (`40001`, `40P01`), again without a pause and not `55P03` lock timeouts.

Prefer `arc_laravel::transaction` for any transaction that touches Arc, or when you want
jittered backoff and a time budget (it also retries raw busy errors, `55P03`, and Arc errors that
wrap a busy database); see above. Both take SQLite's write lock as the transaction begins.

#### Under disk pressure or heavy write load

`busy_timeout` (Laravel's default 5000 ms is the recommended floor; set it in the connection URL
as `?busy_timeout=..`) is how long one attempt waits for the lock. The retry budget
(`ARC_BUSY_RETRY_BUDGET_MS`, 15 s) bounds the whole operation, so the worst-case latency is
about the budget plus one busy wait. When fsyncs stall for longer than that (a saturated disk),
raise the budget or shed load; retrying more only queues more writers behind the same stalled
disk. See [Configuration](configuration.md#retrying-busy-databases).

The store itself no longer retries a standalone append (one attempt instead of three), so
retries don't multiply. Each retry is logged (`warn` for the first, `debug` after), and a
command that runs out of retries logs one `error` with its attempts and elapsed time.

### Lost connections

When a connection drops during a query outside a transaction, Laravel reconnects and runs the query
once more, writes included. It never does this inside a transaction.

- **Arc's events are saved in a transaction**, so they are never written twice this way. If the
  connection drops while that transaction runs, the command fails with a `DatabaseError`; if it
  drops while the transaction commits, with `EventStoreError::CommitUnknown` (see
  [Mapping expected failures to HTTP](#mapping-expected-failures-to-http)). Arc doesn't run it
  again: `arc_laravel::is_retryable` is `false`.
- **The outcome can be unknown.** If the connection drops while the transaction commits, the
  database may have saved everything, or still be saving it, when the error reaches you. Dispatch the
  command again only if its events have fixed ids: a second try then saves nothing twice. Loading the
  aggregate first is not enough. See [Safe retries](command-bus.md#safe-retries).
- **Saved events still arrive.** The [relay](#reacting-to-events) delivers them after a lost commit.
  Your own `db::after_commit` work does not run, even if the data was saved.
- **Your own writes outside a transaction can be applied twice**, in listeners too. Put them in a
  `db::transaction`, or protect them with a unique index.

### Mapping expected failures to HTTP

A command that an aggregate rejects, and a lost optimistic-concurrency race, are expected
outcomes, not server errors. Left alone they become a generic 500. Map them where the request
ends, from the public error types (the e2e fixture's `http::domain_error`):

```rust
use arc_core::command_bus::CommandBusError;
use arc_core::event_store::EventStoreError;

fn domain_error(error: laravel::Error) -> laravel::Error {
    match error.downcast_ref::<CommandBusError>() {
        // `handle` rejected the command: the client sent something the aggregate refuses.
        Some(CommandBusError::HandleFailed { message, .. }) => laravel::abort_with(422, message.clone()),
        // Another writer won the race on this aggregate: the client can retry.
        Some(CommandBusError::AppendFailed { source: EventStoreError::ConcurrencyConflict { .. }, .. }) => {
            laravel::abort_with(409, "the account changed, try again")
        }
        // The event id is already stored: a request sent twice.
        Some(CommandBusError::AppendFailed { source: EventStoreError::DuplicateEvent { .. }, .. }) => {
            laravel::abort_with(409, "this event id is already used")
        }
        // Optional, for a bus built with `with_write_refusal`: this server must not write now.
        Some(error) if error.is_writes_refused() => laravel::abort_with(503, "no changes at the moment"),
        // Everything else, including a busy database that ran out of retries
        // (`arc_laravel::is_retryable`), stays a 500.
        _ => error,
    }
}
```

Apply it to the result of `arc_laravel::transaction(..)` or of `dispatch(..)`
(`.map_err(domain_error)`, converting a `CommandBusError` with `.into()` first). A conflict is
never retried by Arc: whether to retry, and how often, is the client's decision.

`DuplicateEvent` only happens when your commands set `event_id` themselves, so that a client can
send a request again safely. To answer such a request like the first one, compare the stored event
first: see [Safe retries](command-bus.md#safe-retries).

When the connection is lost during the commit of an append, the events may be saved although the
command failed. Like the other stores, this one then returns `EventStoreError::CommitUnknown`
(`CommandBusError::AppendFailed { source: CommitUnknown, .. }`, and `is_commit_unknown()` is `true`);
the bus never retries it. It does so for no answer, an I/O error, a session ended with `FATAL`, a lost
connection (PostgreSQL class 08 or 57P01 to 57P05), `40003`, and SQLite's `SQLITE_IOERR`. Another error
answer of the server stays a `DatabaseError`: nothing was stored. Treat `CommitUnknown` as "maybe
saved": read the stream, or rely on fixed event ids and `DuplicateEvent`, before you send the command
again (see [Safe retries](command-bus.md#safe-retries)). Inside your own `db::transaction`, the outcome
belongs to that transaction's commit, as before.

## Reacting to events

After the outermost transaction commits, `ArcLaravelEventBus` delivers the events in two parts,
and each listener or handler picks its timing:

| Timing | Laravel listeners | Arc `EventHandler`s | Command returns |
|---|---|---|---|
| **After the response** (default) | `Event<ArcEventDispatched>` | the inner bus: `ArcLaravelEventBus::new(inner)` | right after the commit; a background task delivers |
| **Before the response** | `Event<ArcEventCommitted>` | `.with_before_response(bus)` | once these finished |

```rust
use arc_laravel::{ArcEventCommitted, ArcEventDispatched};
use laravel::event::{Event, listener};

/// After the response: emails, search indexes, anything the response doesn't need.
#[listener]
pub async fn send_welcome(event: Event<ArcEventDispatched>) -> laravel::Result<()> {
    if event.event.event_type == "AccountOpened" {
        // the event is committed; queries here see it
    }
    Ok(())
}

/// Before the response: a read model the next page shows.
#[listener]
pub async fn project_balance(event: Event<ArcEventCommitted>) -> laravel::Result<()> {
    Ok(())
}
```

> **`#[listener]` discovery.** Laravel for Rust finds `#[listener]` functions only in the
> library crate named `app` (the application's `[lib] name = "app"`, or a package named `app`).
> In a crate with any other name the listener compiles but is silently never registered, so it
> never fires. Opt in from the application with
> `Application::configure().with_events(|events, _| { events.discover(env!("CARGO_CRATE_NAME")); })`
> (a package's service provider can call `discover` the same way). Discovery sees only the
> crate's compiled modules, and each crate is discovered once. A listener registered by hand,
> `events.listen(function)` in the same hook, needs no discovery. Check with a test that
> dispatches an event and asserts the listener ran (this crate's `tests/listener.rs` does).

The provider's bus has no Arc handlers. To add some, replace it in `with_services`:

```rust
use std::sync::Arc;
use arc_core::event_bus::{EventBus, InProcessEventBus};

let mut after = InProcessEventBus::new();
after.subscribe(Box::new(SearchIndexer)).await?;       // subscribe before wrapping
let mut before = InProcessEventBus::new();
before.subscribe(Box::new(BalanceProjector)).await?;
services.instance(
    ArcLaravelEventBus::new(Arc::new(after))           // after the response
        .with_before_response(Arc::new(before)),       // before the response
);
```

Order after a commit: before-response Arc handlers, `ArcEventCommitted` listeners, then (in the
background) the inner bus's handlers and `ArcEventDispatched` listeners. Background batches run
one at a time, in commit order, so an aggregate's events arrive in sequence; a slow
after-response listener delays the batches behind it, not the response. A standalone command
takes its place in that order inside its own append transaction, while it holds SQLite's write
lock, so two concurrent commands are delivered in the order they committed even when the
second one returns first. A command bus built by hand gets this with
`LaravelCommandBus::with_event_bus(&bus)` (`arc_laravel::command_bus` calls it). Background
delivery runs in a `laravel::task::background` task with the committing task's Laravel context,
and graceful shutdown waits for it. `ARC_EVENT_DELIVERY=before_response` (or
`.with_delivery(Delivery::BeforeResponse)`) runs the after-response part inline too, as before
this option existed; concurrent commands then deliver inline and concurrently, with no order
between commands.

A rollback runs neither part. Outside a transaction, delivery starts right away. If a
before-response listener or handler fails after a commit, `db::transaction` returns
`laravel::db::AfterCommitError`: the data is committed, so do not retry the transaction, and
the after-response part doesn't run. An after-response failure is reported to Laravel's error
handler; the command already succeeded. Either way the event is acknowledged only once both
parts succeeded, so a failed event stays pending; schedule a relay:

```rust
arc_core::publication::relay_pending_publications(&*store, &*bus, "Account", 100).await?;
```

**A relay is required, not optional.** An event is committed before it is delivered. If the
request is dropped between the two (the client disconnected, a timeout fired, the task was
cancelled) or the process dies, its delivery never happens and nothing retries it by itself: the
event stays pending **forever**, and because the publication cursor only moves past events
that were all acknowledged, it stops at the first such event and never advances beyond it, even
though later events are delivered normally. (`tests/dropped_requests.rs` shows both, and the
relay and a restart recovering it.) Schedule a relay in every application:

```rust
// Once per aggregate type; scheduled with Application::configure().with_schedule(..):
//     schedule.call(relay).every_five_seconds();
async fn relay(
    store: Inject<LaravelEventStore>,
    bus: Inject<ArcLaravelEventBus>,
) -> laravel::Result<()> {
    let delivered = arc_core::publication::relay_pending_publications(&*store, &*bus, "Account", 100)
        .await
        .map_err(|error| laravel::Error::msg(error.to_string()))?;
    if delivered > 0 {
        store.flush_publication_cursor().await.map_err(|error| laravel::Error::msg(error.to_string()))?;
    }
    Ok(())
}
```

`schedule:work` starts a run every minute, and a run executes the sub-minute tasks for the rest of
its minute, so the relay runs every few seconds from the first minute boundary; a relay that
runs less often only delays recovery. It delivers events older than `ARC_PUBLICATION_GRACE_MS`.
`tests/e2e-app` does this (`http::relay`), and `scripts/test-arc-laravel-e2e.sh` drops a request
after its commit and checks that the relay delivers the event and the cursor reaches the head.

A relay stops at an event whose delivery is still queued or running in this process and returns
the count it actually delivered: these deliveries are registered with `arc_core::delivery`, so
`arc_core::delivery::is_in_flight` reports them. Keep `ARC_PUBLICATION_GRACE_MS` longer than your slowest after-response delivery, or
another process's relay may deliver it a second time.

**Memory under load.** After-response deliveries wait in memory, one task per committed batch,
until the lane reaches them (they run one batch at a time, in commit order), so a listener slower
than the commit rate makes the queue, and the process, grow until it catches up; nothing bounds
the queue, so keep after-response listeners short and queue slow work as a job. The background
acknowledgement flush is bounded: there is at most one flush task at a time, however many
acknowledgements arrive while a flush waits for a busy database (it used to spawn one
per acknowledgement, which a load test measured at about 40 MB of parked tasks per 30 s of
SQLite contention). A process that peaked keeps its memory: the allocator rarely returns it.

In tests, wait for the after-response work before asserting on it:

```rust
commands.dispatch(command, context).await?;
arc_laravel::wait_for_deliveries().await;   // listeners and handlers ran; acks are in memory
store.flush_publication_cursor().await?;    // optional: persist the acks now
```

`commands.wait_for_deliveries()` (on `LaravelCommandBus`) and
`arc_core::delivery::wait_for_deliveries()` wait for the same work; each waits for every
delivery of the process, not only one bus's. Don't call any of them inside a transaction that
dispatched commands, or from a listener or handler: it would wait for itself.

## Group commit

Off by default. Under many concurrent writers, each standalone command pays for its own
`COMMIT` (on SQLite an fsync, unless the file is in WAL mode with `synchronous = NORMAL`) while the others wait for SQLite's write lock. Group commit shares one.

**SQLite or PostgreSQL.** Recommended on SQLite, whose single writer serializes commands
anyway. On PostgreSQL leave it off unless contention on a few hot streams dominates: there
transactions commit concurrently, and group commit funnels every standalone command through one
writer task. Under hot-stream contention it roughly matches the throughput with a lower tail
latency, because it runs the commands on one aggregate one after another instead of letting
all but one fail. For writes spread over many streams it is slower. In a load test (local
release build, 64 connections, 60 s; indicative figures, the group-commit runs on a partly
loaded host):

| PostgreSQL workload | Group commit off | Group commit on |
|---|---|---|
| Spread over many streams | 2940 req/s, p99 43 ms | 1169 req/s, p99 255 ms |
| Contended hot streams | 1546 req/s, p99 136 ms | 1560 req/s, p99 78 ms |

To turn it on:

```sh
ARC_GROUP_COMMIT_MAX_COMMANDS=32   # commands per transaction (1 = off)
ARC_GROUP_COMMIT_MAX_WAIT_MS=2     # how long the first one waits for company
```

or `store.with_group_commit(GroupCommit::new(32, Duration::from_millis(2))?)` before building
the command buses. A command dispatched through `LaravelCommandBus::dispatch` **outside any
transaction** is queued. One writer task per store takes up to `MAX_COMMANDS` queued commands
(starting once that many are queued, or `MAX_WAIT_MS` after the first), opens one transaction,
and runs each command (load, handle, append, snapshot) in a savepoint of its own, in its
caller's Laravel context, one after another, so commands on the same aggregate see each
other's writes. Then it commits once, runs the batch's after-commit work in commit order
(each command's before-response delivery; after-response batches join the lane in that order),
and hands every caller its own result.

- A command that fails (a business rule, a version conflict, an integrity error) rolls back its
  savepoint alone and gets its own error; the others commit.
- If the batch's transaction cannot begin (SQLite was busy) or its `COMMIT` fails, every command
  of the batch fails with that error
  (`CommandBusError::AppendFailed`; transient, and so retried in a new batch, when the database
  was busy). After a failed `COMMIT` that includes the ones that succeeded in their savepoint.
- A grouped command's failed before-response delivery doesn't fail it (or the batch): it is
  reported, and its events stay pending for the relay, as for a standalone command.
- If a command panics before the commit (in its aggregate, or in a handler of core's
  `CommandBus::with_before_response`, which runs inside the command's savepoint), the batch's
  transaction is abandoned: every command of that batch gets an error ("the group-commit
  writer stopped before the command finished") and nothing of the batch is committed. Commands
  queued behind it go to a new writer; only when none can start (the application is shutting
  down, or the shutdown cut-off ended the batch) do they fail too ("stopped before the command
  ran").
- A panic after the commit (in a before-response Arc handler of `ArcLaravelEventBus` or an
  `ArcEventCommitted` listener) undoes nothing: the batch stays committed and every caller gets
  its result. The panic is reported like a failed delivery: the panicking command's events stay
  pending for the relay, and the other commands' deliveries and acknowledgements run as usual.
- Every grouped command waits up to `MAX_WAIT_MS` more, even at low traffic. It pays off only
  when many commands are written at once; a quiet app only gets slower.
- Commands inside a `db::transaction` are not grouped (they commit with the transaction), so
  it brings nothing to handlers that wrap commands in one.

## Publication cursor

The store tracks delivery with one row per aggregate type in `event_publication_cursors`
instead of one marker row per event: every event of that type whose `events.id` is above the
row's `last_event_id`, and that has no row in `event_publication_acks`, is pending. The
command's transaction writes only the events and the snapshot: no marker and no
acknowledgement. The cursor row is written once per type per process, by the first published
append, inside its transaction.

An acknowledgement goes to memory first. A flush writes the pending acknowledgements to
`event_publication_acks` (one batched statement per type), moves the cursor over the
contiguous run of acknowledged events after it (whichever process acknowledged them), and
deletes the acknowledgements it passed. Flushes run in short transactions of their own:

- in a background task (`laravel::task::background`, which graceful shutdown waits for) once
  the oldest unpersisted acknowledgement is `ARC_PUBLICATION_ACK_FLUSH_MS` (250 ms) old, so a
  busy process commits at most one flush per interval for all its acknowledgements. A
  background flush that fails (SQLite busy past its timeout) is retried after the flush
  interval (at least 10 ms), up to 5 attempts, then left to the next acknowledgement or relay
  pass;
- at the start of `pending_publications`, and on `store.flush_publication_cursor()`.

A process's flushes run one at a time, so each acknowledgement is written once.

This is safe on SQLite because the transaction an append runs in holds the database's write lock
from its beginning until the outermost commit, so ids commit in order, and a rollback (savepoint or
whole transaction) gives its ids back to the next insert: no undelivered event can hide below
a committed id. PostgreSQL commits ids out of order; see [PostgreSQL](#postgresql) for how the
cursor stays safe there.

What to expect:

- **Never skipped, rarely repeated.** The cursor never passes an undelivered event. If B is
  delivered and an earlier A is not, the cursor stays below A, B's acknowledgement stays in
  `event_publication_acks`, and the relay delivers only A. Acknowledgements not yet persisted
  live in memory for at most the flush interval; a crash in that window means those events are
  delivered again. Make handlers idempotent on `event.event_id`.
- **Several processes on one file** (a web server and a queue worker, replicas) see each
  other's acknowledgements once they are persisted, which happens within the flush interval,
  before the grace window ends. Another process's relay can still redeliver an event whose
  delivery is held up longer than the grace window, for example in an application transaction
  that stays open longer than `ARC_PUBLICATION_GRACE_MS`.
- **The cursor starts at the first published append** of a type, just below it, so existing
  history is not replayed: that append's own transaction seeds it (`INSERT OR IGNORE`), so a
  crash right after the commit still leaves the event pending. A cursor that already exists is
  kept: SQLite commits in id order under its single writer, so it is below this event. From then
  on every event of that type is pending until delivered, including events written with plain
  `append_to` or by `arc-es-sqlite` on the same file. The next flush recreates a cursor row that
  a database reset removed, just below the earliest event this process published and hasn't
  seen delivered.
- **Each type has its own cursor**; a stuck type doesn't hold back the others.
- **Grace window.** `pending_publications` stops at the first event younger than
  `ARC_PUBLICATION_GRACE_MS` (5 s by default, by its audit timestamp, which is taken when the
  command is dispatched), so a relay doesn't redeliver events whose after-commit delivery is
  still running. An event stamped in the future (clock skew) doesn't hold back later events.
- `event_publications` (per-event markers) is retired and kept only for schema parity:
  `arc-es-sqlite` uses the same cursor and acknowledgement tables, so its events on the same
  file are pending under the same cursor.

## SQLite files: WAL and durability

Laravel for Rust opens a writable SQLite file in WAL mode unless the URL sets `journal_mode`,
and with `synchronous = NORMAL` unless the URL sets `synchronous`, whatever the journal mode.

**With the defaults, a power loss or an operating system crash can lose recently committed
transactions**, model rows and events alike, even events whose listeners already ran. The file
stays consistent, and a crash of the application alone loses nothing. If a committed event must
survive a power loss, set `synchronous=full`:

```dotenv
DATABASE_URL=sqlite://database/app.sqlite?mode=rwc&synchronous=full
```

| URL parameters | Journal | After a power loss |
|---|---|---|
| none (the default) | WAL | Recent commits can be lost. |
| `synchronous=full` | WAL | Commits are kept; each one waits for the disk. |
| `journal_mode=delete&synchronous=full` | Rollback journal, the setup of Laravel for Rust 0.2 | Commits are kept; readers and the writer block each other. |
| `journal_mode=delete` alone | Rollback journal | Not the setup of 0.2: `synchronous` is still `NORMAL`, and SQLite documents a small risk of corruption on older filesystems. |

WAL mode adds a `-wal` and a `-shm` file next to the database. Back up and move the three
together; see [Troubleshooting](troubleshooting.md#sqlite-leaves-wal-files-next-to-the-database),
also for going back to the rollback journal. The journal mode is stored in the file, so it applies
to every process that opens it; `synchronous` is a setting of each connection.

## PostgreSQL

Enable the `postgres` feature and point the application's default connection at PostgreSQL;
the store follows the connection's driver, so nothing else changes:

```toml
arc-laravel = { version = "0.14", features = ["postgres"] }
```

`migrate` creates the same tables, columns, defaults, constraints and indexes that
`arc_es_postgres::PostgresEventStore::initialize_schema` creates (`events.payload` is `json`,
which keeps the JSON text as written; `snapshots.state` is `jsonb`), so one database is read and
written by both stores. Every statement is `IF NOT EXISTS`, so the migration also runs on a
database Arc's own store initialized. Like `initialize_schema`, it looks each `events` index up
in the catalog before creating it, so on a database that already has them it takes no lock on
`events` and does not wait for open write transactions. It does not reshape an
`idx_events_aggregate` left in the `(aggregate_id, sequence)` shape of databases created before
Arc 0.6: `initialize_schema` rebuilds that one concurrently (see
[PostgreSQL setup](postgres-setup.md)). Nor does it create `idx_events_aggregate` while
`idx_events_aggregate_build` exists (an `initialize_schema` rebuild cut off between its drop and
its rename): the next `initialize_schema` finishes that swap.

**Starting together.** The migration and `initialize_schema` take the same session advisory
lock, so a Laravel app and an Arc process can start on one database at the same time: each
waits for the other's schema setup instead of
deadlocking with its `CREATE INDEX CONCURRENTLY` or racing it to create the tables. The
migration therefore runs outside the migrator's transaction, so it can take the lock first; its
statements still run in one transaction of their own. An application that boots while another
process is still creating Arc's tables logs a warning instead of failing the partially-migrated
check. The wait has no limit by default and logs a warning every 30 seconds naming the session
that holds the lock; `ARC_SCHEMA_LOCK_TIMEOUT_SECS` (whole seconds; unset, empty or 0 for no
limit) makes a longer wait fail `migrate` with an error naming that session, and a value that is
not a whole number fails boot. See
[Configuration](configuration.md#schema-setup-lock-wait-postgresql).

**The lock's session.** `migrate` takes the lock on one extra connection of its own, outside the
application's pools. So does boot, when only some of Arc's tables exist. The lock only works on
the server the application writes to, so arc-laravel tries these in order and keeps the first
that matches:

1. each host of the connection's write endpoint, one at a time: `DB_WRITE_URL`, or the hosts of
   `.write(Endpoint::hosts(["pg1", "pg2"]))` in `src/config/database.rs` (Laravel has no
   environment variable for a list of write hosts);
2. the connection's own URL (`DATABASE_URL`).

A match has the same database, schema, server address and port as the application's writer, and
is not in recovery, so a standby is never locked by mistake. Under `refresh_database`, the
database is the test's copy (such as `app_1`). When nothing matches, `migrate` or boot fails and
names the servers it found: see
[Troubleshooting](troubleshooting.md#arc-laravel-cannot-open-a-schema-lock-session).

**Index on a large table.** When `idx_events_type_id` is missing, the migration builds it
inside its transaction, which blocks appends while it builds. On a large existing `events`
table, create it first, without blocking: `CREATE INDEX CONCURRENTLY IF NOT EXISTS
idx_events_type_id ON events(aggregate_type, id)` (as Arc's store does); the migration then
skips it.

How it differs from SQLite:

- **Appends take no lock.** The `UNIQUE (aggregate_type, aggregate_id, sequence)` constraint
  decides between two appends at one version: the loser waits for the winner's commit and gets
  `ConcurrencyConflict` with the actual version (or `DuplicateEvent` when an `event_id` of the
  append is already stored). The insert uses `ON CONFLICT (aggregate_type, aggregate_id, sequence) DO
  NOTHING`, so a lost race logs no error on the server. Inside `db::transaction` the append is
  a savepoint; the store rolls it back (with any earlier events of the batch) and reads the
  stream head afterwards, and your transaction goes on. Concurrent commands on one aggregate inside application transactions
  are optimistic: all but one get a conflict, where SQLite's single writer serializes them.
- **Delivery order is per stream.** Transactions commit concurrently, so after-response
  delivery (`ArcEventDispatched`, the inner Arc bus) follows the order commits completed: a
  standalone command takes its place right after its commit, a command inside your transaction
  once that transaction commits. Each stream (aggregate) is delivered in order, because an
  append at its next version can only commit after the previous one did. Events of different
  streams committed at nearly the same time can be delivered in either order. A long
  application transaction doesn't hold back other requests' deliveries.
- **The cursor moves only when no append is in flight.** `BIGSERIAL` ids commit out of order,
  so a flush persists acknowledgements first (no lock), then moves cursors in a short
  transaction holding `SHARE ROW EXCLUSIVE` on `events`, taken with `NOWAIT`. After three
  misses in a row it waits up to 50 ms (`lock_timeout`, local to that transaction; appends
  queue behind it for that long at most). The move reads only after it holds the lock, so it
  is safe under any `default_transaction_isolation`. A miss only skips the move: acknowledged events are
  already left out of `pending_publications`, so the cursor only compacts
  `event_publication_acks`. Under constant load that table grows until a move succeeds; a
  warning is logged every 20 misses in a row. A flush inside your transaction persists
  acknowledgements only, without the lock (it would hold every append until you commit).
- **Seeding** a type's cursor keeps the lower of the existing and the new value (`LEAST`), so
  another process's uncommitted lower id stays pending.
- **Reads** go to the writer, never a read replica, so a replica never serves a stale stream
  head; they take no lock.
- **Isolation.** The transactions the store opens itself (a standalone append, the cursor
  flush, a group commit) are READ COMMITTED whatever `default_transaction_isolation` says
  (their first statement), so a lost race is a `ConcurrencyConflict`. Your own transactions,
  `db::transaction` and `arc_laravel::transaction`, keep the database's isolation: under
  REPEATABLE READ or SERIALIZABLE, a writer that committed the same version after your
  transaction's snapshot makes the append fail with PostgreSQL's serialization failure
  (`40001`), reported as a retryable `EventStoreError::Transient` (`RETRYABLE_PREFIX`;
  `is_busy` and `is_retryable` recognise it), not as a conflict. `arc_laravel::transaction`
  retries it: the next attempt's snapshot sees the other writer's events, so the outcome is a
  conflict or, when the command reloads the aggregate, a success. With `db::transaction`, run
  the whole transaction again yourself.
- **Retryable errors.** `40001`, `40P01` and `55P03` come back as
  `EventStoreError::Transient` starting with `RETRYABLE_PREFIX`; `is_busy` and
  `is_retryable` recognise them as they recognise SQLite's `BUSY`, and `LaravelCommandBus`
  retries them outside a transaction (see [Busy databases](#busy-databases)).

Run the PostgreSQL tests with `scripts/test-arc-laravel-postgres.sh` from the repository root:
it starts a throwaway `postgres:17-alpine` container, sets `ARC_LARAVEL_PG_URL` and runs
`cargo test --features postgres -- --skip ::sqlite` in `crates/arc-laravel` (plain
`cargo test` covers the SQLite variants). Without the variable the PostgreSQL runs are
skipped.

`scripts/test-arc-laravel-e2e.sh` runs the live end-to-end test: the fixture application in
`crates/arc-laravel/tests/e2e-app` served over HTTP on SQLite and PostgreSQL (see the crate's
README). It is the reference for wiring `ArcServiceProvider`, a `LaravelCommandBus` singleton and
an `ArcEventDispatched` listener into an application.

## Separate database

By default Arc's tables live in the application's database, so events, snapshot and models
commit in one transaction. Setting `ARC_SEPARATE_DATABASE=true` with `ARC_DB_CONNECTION=<name>`
keeps them in a database of their own (`LaravelEventStore::separate(name)`):

```dotenv
ARC_DB_CONNECTION=arc
ARC_SEPARATE_DATABASE=true
```

Boot fails when the flag is set without `ARC_DB_CONNECTION`, when that connection opens the
application's own database (on SQLite the same file, checked with `PRAGMA database_list`; on
PostgreSQL the same `current_database()`, `current_schema()`, server address and port), and
when `ARC_DB_CONNECTION`
names a connection other than the default without the flag. Run
`migrate --database=<name>` to create Arc's tables there (it also records your application's
migrations in that file; Arc ignores those tables).

The trade-offs:

- **No atomicity.** An append commits on its own connection right away, even inside
  `db::transaction` (where a busy database fails the command once, without a retry). If your transaction then rolls back, the events stay
  committed while your model writes are gone.
- **Events are visible before your commit.** Other processes can load them while your
  transaction is still open.
- **No ordering across the two files.** Nothing orders an event relative to model rows.
- Delivery still waits for your transaction: `ArcLaravelEventBus` delivers after it commits.
  After a rollback, the events stay pending and the relay delivers them later.
- Reads don't take the write lock, since they never join your transaction.

Dispatch commands outside application transactions in this mode, and treat models that follow
events as projections rebuilt from them (a listener or handler), not as rows written next to
the command.

## Shared file with `arc-es-sqlite`

Create the schema from one side: run Laravel's `migrate` (this crate's migration) or Arc's
Diesel migrations. The Diesel migrations fail on a file whose tables this crate's migration
created; the migration, whose statements are all `IF NOT EXISTS`, changes nothing on a file the
Diesel migrations created.

The migration creates the exact schema Arc's Diesel migrations end with, and rows use the same
encoding and integrity chain. `arc_es_sqlite::SqliteEventStore` can read and append to a file
that `LaravelEventStore` writes, and the reverse (the crate's `tests/parity.rs` checks
both, and compares the schemas).

WAL mode stays in the file once a Laravel process has opened it, so the Arc processes that share
it run in WAL mode too. Both stores work in either mode. Arc's own connections don't take the
`synchronous` setting from the Laravel URL: they keep SQLite's default, `FULL`.

## Projections and checkpoints

This crate has no read-model store and no projection engine; its migration creates the event
store's tables only, not `projection_checkpoints`, which belongs to the read-model store
([ADR 0006](architecture-decisions/0006-projection-checkpoints.md)). Two ways to keep Arc read
models over events a Laravel app appends:

- **[Forgettable payloads](forgettable-payloads.md) are not supported.** A command whose aggregate
  chooses forgettable fields is refused, and nothing is saved. If an Arc process on the same database
  saves such events, run every projection that handles them in the Arc process: a `ProjectionEngine`
  over `LaravelEventStore` stops there with "operation is not supported by this store".
- **An append-only `events` table.** `arc-laravel` does not read `ARC_EVENTS_APPEND_ONLY`, but works on
  a database where an Arc process turned it on. See
  [Append-only events table](append-only-events.md#rust-code-and-laravel-apps).
- **An Arc process on the same database** (`arc serve` with `arc-es-sqlite` or
  `arc-es-postgres`): its startup sync and its periodic catch-up
  (`ARC_PROJECTIONS_CATCH_UP_SECS`, default 60 s) read past each aggregate's checkpoint and
  apply the Laravel app's events. Its in-process bus never sees them, so they reach its read
  models at the next pass, not before the Laravel request returns. On SQLite the file needs
  Arc's `2026-12-20-000001_create_projection_checkpoints` migration (create the schema from
  Arc's Diesel migrations, or add that table with a Laravel migration of your own); on
  PostgreSQL `PostgresReadModelStore::initialize_schema` creates it.
- **A `ProjectionEngine` in the Laravel app**, reading through `LaravelEventStore`, with a
  checkpointing read-model store (`SqliteReadModelStore` on the shared file, or
  `PostgresReadModelStore`), run inside a Laravel context. `LaravelEventStore` keeps the
  trait's default `stream_for_projection`, which reads every event and filters by type in
  memory: the result is correct (the engine re-checks each event against its checkpoint), but
  every sync or catch-up pass reads the whole log.

A projection's name is its checkpoint identity. `arc serve` refuses two registrations sharing
one, but it cannot see an engine in another process: give every engine on one database its
own projection names. `tests/parity.rs` covers both ways on SQLite.

## Moving from Laravel for Rust 0.4

`arc-laravel` 0.13 runs on Laravel for Rust 0.4.0; 0.14 runs on 0.7.0 only. Both need Rust 1.99.
Arc's tables and existing settings do not change.

1. **Change the versions** of `arc-core`, `arc-laravel` and `laravel-rust` in `Cargo.toml` to the
   ones in [Install](#install). Move them together: two Laravel versions, or two `arc-core`
   versions, can't share one application.
2. **Follow Laravel's [upgrade guide](https://docs.rs/crate/laravel-rust/0.7.0/source/docs/upgrade.md)**,
   sections 0.5.0, 0.6.0 and 0.7.0. Some changes compile but behave differently, such as the default
   table names of a few models.
3. **Look at your own writes outside a transaction.** When a database connection drops during a
   query, Laravel now reconnects and runs the query once more. If the database had already saved
   the first write, it is saved twice. Arc's events are not affected: see
   [Lost connections](#lost-connections).
4. **Update code that uses Arc's error enums, `AppendRequest` or `ArcConfig`.** This release adds
   variants and fields to them: see [Upgrading](upgrading.md#to-the-next-release).
5. **Check the result.** `cargo tree -i laravel-rust` shows 0.7.0 only, your tests pass, and a
   dispatched command reaches its listeners.

## Moving from Laravel for Rust 0.2

`arc-laravel` 0.12.0 runs on Laravel for Rust 0.2.0; 0.14 runs on 0.7.0 only. Both need Rust
1.99. Arc's tables do not change.

1. **Back up the database.** On SQLite, stop the application first.
2. **Change the versions** of `arc-core`, `arc-laravel` and `laravel-rust` in `Cargo.toml` to the
   ones in [Install](#install). Two Laravel versions can't share one application.
3. **Follow Laravel's [upgrade guide](https://docs.rs/crate/laravel-rust/0.7.0/source/docs/upgrade.md)**,
   sections 0.3.0 to 0.7.0. It also covers changes that have nothing to do with Arc.
4. **Rename the types and methods** that touch Arc:

   | Before | After |
   |---|---|
   | `AnyTransaction<'_>`, also in closures and functions you pass to `arc_laravel::transaction` (`async \|_\|` needs no change) | `Transaction<'_>` |
   | `AnyConnection`, `Connection<Sqlite>` | `Connection` |
   | `AnyRow` | `Row` |
   | `store.any_connection()` | `store.connection()` |
   | `store.any_connection_in(&manager)` | `store.connection_in(&manager)` |
   | `LaravelEventStore::missing_tables_in(&connection)` | `LaravelEventStore::missing_tables(&connection)` |
   | `downcast_ref::<laravel::db::sqlx::Error>()` | `downcast_ref::<laravel::db::DatabaseError>()`, then `as_server_error()` |

5. **On SQLite, choose the journal and sync settings.** The defaults changed, and with the new
   ones a power loss can lose committed events. Add `synchronous=full` to the database URL to
   prevent that, or `journal_mode=delete&synchronous=full` to keep the setup of 0.2. See
   [SQLite files: WAL and durability](#sqlite-files-wal-and-durability).
6. **Check the result.** `cargo tree -i laravel-rust` shows 0.7.0 only, your tests pass,
   `laravel migrate:status` lists `create_arc_event_store_tables` as already run, the application
   boots without an Arc warning, and a dispatched command reaches its listeners.

### What changed

- **One connection type.** `LaravelEventStore::connection()`, `connection_in(&manager)` and
  `missing_tables(&connection)` work on SQLite and PostgreSQL alike. Before, they were
  SQLite-only, and `connection()` failed on PostgreSQL. The old `any_connection()`,
  `any_connection_in()` and `missing_tables_in()` still compile, as deprecated aliases.
- **Database errors are `laravel::db::DatabaseError`.** `arc_laravel::is_retryable` and `is_busy`
  recognise the new errors and keep their meaning, so code that uses them needs no change.
- **SQLite transactions begin with `BEGIN IMMEDIATE`.** Arc no longer runs a write-locking
  statement of its own. A busy database now fails a transaction as it begins, not at its first
  Arc read; the error is the same retryable one. A plain `db::transaction` that reads before it
  writes no longer fails with `SQLITE_BUSY_SNAPSHOT` in WAL mode. Transactions that only read
  now take the write lock too: see
  [One transaction, retried](#one-transaction-retried-arc_laraveltransaction).
- **SQLite files open in WAL mode with `synchronous = NORMAL`**: see
  [SQLite files: WAL and durability](#sqlite-files-wal-and-durability).
- **The PostgreSQL schema lock has a session of its own**, checked to be on the server the
  application writes to. `migrate` can fail when it finds no such session, and so can boot on a
  partly migrated database. See [PostgreSQL](#postgresql).

## Caveats

- The store and the bus need a Laravel context (a request, a command, a listener or
  `Application::scope`); Laravel's `db` helpers panic outside one.
- Use the same connection for the store and your transactions (or opt into a
  [separate database](#separate-database)). A store built with `on_connection` on another
  connection refuses to read or append inside a transaction open on the default one
  (`EventStoreError::Other` with `arc_laravel::OTHER_CONNECTION`), because its writes would
  commit even if your transaction rolls back. Outside a transaction it works normally.
- Delivery runs with the committing task's Laravel context (after-response delivery in a
  background task). An inner bus that spawns tasks (the async lane of `TwoLaneEventBus`) runs them without it; those handlers must not
  call Laravel.
- A before-response listener (`ArcEventCommitted`) or Arc handler that fails after the commit
  stops the after-commit work registered after it in that transaction, and `db::transaction`
  returns `AfterCommitError` although the data is committed. (After-response failures are only
  reported; the command already returned.) The default error rendering turns that into a 500; a client
  that retries the request runs the command again. Report listener errors yourself, or map
  `AfterCommitError` to a success response.
- Delivery is at least once. The relay redelivers events that have no persisted
  acknowledgement (after a failed delivery, a crash within the ack flush interval, or a
  delivery held up past the grace window), to inner Arc handlers and Laravel listeners alike,
  so both must be idempotent (key on `event.event_id`).
- After-commit work is in memory: if the process stops between commit and delivery, the
  events stay pending and the relay delivers them later.
- Out of scope for now: audit middleware, a read-model store of its own (see
  [Projections and checkpoints](#projections-and-checkpoints)), MySQL and MariaDB.
