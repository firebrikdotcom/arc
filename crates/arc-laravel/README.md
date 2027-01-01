# arc-laravel

Arc's event store and event bus on a [Laravel for Rust](https://laravel.com/rust) SQLite or
PostgreSQL connection, so Arc event appends and Laravel model writes commit or roll back in one
`db::transaction`. Full guide: [`docs/laravel.md`](../../docs/laravel.md).

Cargo features: `sqlite` (default) and `postgres`. The driver of the configured Laravel
connection picks the backend at run time; its feature must be on (`cargo build
--no-default-features --features postgres` builds a PostgreSQL-only store). MySQL and MariaDB
are refused at boot.

Pinned to `laravel-rust = "=0.4.0"` (edition 2024, Rust 1.99); your app must require the same
version. Moving an app from Laravel for Rust 0.2: see "Moving from Laravel for Rust 0.2" in the
guide.

## What it provides

| Item | Purpose |
|---|---|
| `LaravelEventStore` (alias `LaravelSqliteEventStore`) | Arc `EventStore` on Laravel's query API, SQLite or PostgreSQL. `connection()`, `connection_in(&manager)` and `missing_tables(&Connection)` work on either (`laravel::db::Connection`); `any_connection()`, `any_connection_in()` and `missing_tables_in()` are deprecated aliases from Laravel for Rust 0.2. Appends (with the command's snapshot, via `append_request`) are a transaction of their own, or a savepoint inside the caller's `db::transaction`. Durable publication through a per-type cursor (`event_publication_cursors`) and batched acknowledgements (`event_publication_acks`) instead of marker rows; `flush_publication_cursor()`, `with_publication_grace()`, `with_ack_flush_interval()`. Optional HMAC integrity chain, verified on every load, failing closed; snapshots sealed with a MAC. `separate(name)` keeps Arc's tables in a database of their own. |
| `ArcLaravelEventBus` | Arc `EventBus` that delivers only after the outermost transaction commits (`db::after_commit`). Before the response: an optional `with_before_response(bus)` Arc bus, then `ArcEventCommitted` listeners. After the response (a background task, batches in commit order): the inner Arc bus, then `ArcEventDispatched` listeners; `with_delivery(Delivery::BeforeResponse)` / `ARC_EVENT_DELIVERY=before_response` runs it inline. Nothing after a rollback. |
| `ArcEventDispatched` / `ArcEventCommitted` `{ pub event: arc_core::event::Event }` | The Laravel events carrying each committed Arc event, after / before the response. |
| `wait_for_deliveries()` | Waits for this process's queued after-response deliveries (tests). They are also registered with `arc_core::delivery`, so `arc_core::delivery::wait_for_deliveries()`, `LaravelCommandBus::wait_for_deliveries()` and a relay's in-flight check see them. |
| `ArcConfig` | `ARC_DB_CONNECTION`, `ARC_SEPARATE_DATABASE`, `ARC_PUBLICATION_GRACE_MS`, `ARC_PUBLICATION_ACK_FLUSH_MS`, `ARC_EVENT_INTEGRITY_KEY`, `ARC_EVENT_INTEGRITY_KEY_ID`, `ARC_EVENT_INTEGRITY_SIGN_ACTOR`, `ARC_GROUP_COMMIT_*`, `ARC_BUSY_RETRY_*`; the key, id and actor signing fall back to arc-stack's `EVENT_INTEGRITY_KEY`/`EVENT_INTEGRITY_KEY_ID`/`EVENT_INTEGRITY_SIGN_ACTOR` when the `ARC_` variable is unset. |
| `DEFAULT_PUBLICATION_GRACE` | 5 s: how old an event must be before `pending_publications` returns it. |
| `DEFAULT_ACK_FLUSH_INTERVAL` | 250 ms: the longest an acknowledgement stays only in memory. |
| `is_busy`, `is_retryable`, `BUSY_PREFIX`, `RETRYABLE_PREFIX` | Recognise SQLite `BUSY`/`LOCKED` and PostgreSQL `40001`/`40P01`/`55P03` failures: `is_busy` is `EventStoreError::is_transient()` (nothing written); `is_retryable(&laravel::Error)` also accepts the database's raw error of that kind (a plain model write that met a lock), and is false after a commit (`AfterCommitError`). `LaravelCommandBus` retries a busy command itself outside a transaction; inside a transaction use `arc_laravel::transaction`. |
| `arc_laravel::transaction(\|tx\| ..)`, `transaction_with_policy(policy, ..)`, `LaravelEventStore::transaction`, `LaravelCommandBus::transaction` | `db::transaction` that runs the whole closure again, in a new transaction, when it failed with a retryable (busy) error, under the `ARC_BUSY_RETRY_*` policy (jittered backoff, retry cap, total budget). The way to commit a model row and a command together on a shared database. On SQLite each attempt holds the write lock from its start (Laravel's `BEGIN IMMEDIATE`), so a read-then-write closure cannot hit `SQLITE_BUSY_SNAPSHOT`. Never retries a conflict, a rejection, a constraint violation or anything after the commit; inside an open transaction it runs once, in a savepoint. The closure must be `Clone` and may run more than once. Laravel's plain `db::transaction_with_attempts` suits model-only closures (no pause, cannot see Arc errors): see the [retry guidance](../../docs/laravel.md#plain-dbtransaction_with_attempts-on-sqlite). |
| `ARC_BUSY_RETRY_ATTEMPTS`, `ARC_BUSY_RETRY_MAX_MS`, `ARC_BUSY_RETRY_BUDGET_MS`, `store.with_retry_policy(..)`, `LaravelCommandBus::with_retry_policy(..)` | Automatic retry of a busy command outside any transaction (and of a whole `arc_laravel::transaction`), with jittered exponential backoff (defaults: 5 retries, 500 ms cap, 15 s budget). The whole command runs again, so `handle` may run more than once; commands must be `Clone` (`dispatch_once` runs one attempt). |
| `OTHER_CONNECTION` | The error a store returns inside a transaction open on another connection. |
| `ArcServiceProvider` | Loads `ArcConfig`, registers the migration and the store and bus singletons, checks the key, the schema and the connection choice at boot. |
| `command_bus::<A>(&store, &bus)` | `LaravelCommandBus<A>`: Arc's `CommandBus<A>` (it derefs to it) with durable publication on, plus the store's optional group commit. A standalone command takes its place in the bus's after-response order inside its append transaction (on PostgreSQL right after its commit), so `ArcEventDispatched` follows commit order (on PostgreSQL, per stream) (`LaravelCommandBus::new(..).with_event_bus(&bus)` for a bus built by hand). With `ARC_EVENT_DELIVERY=before_response`, concurrent commands deliver inline and concurrently, with no order between commands. |
| `GroupCommit::new(max_commands, max_wait)`, `store.with_group_commit(..)` | Opt-in group commit for standalone commands (`ARC_GROUP_COMMIT_MAX_COMMANDS`, `ARC_GROUP_COMMIT_MAX_WAIT_MS`): one transaction and one COMMIT per batch, each command in its own savepoint. |
| `migrations()` | The crate's Laravel migrations (also registered by the provider). |

```rust
Application::configure()
    .with_providers(|providers| { providers.add(arc_laravel::ArcServiceProvider); })
    .with_services(|services| {
        services.singleton(async |app: laravel::container::Container| {
            let store = app.resolve::<arc_laravel::LaravelEventStore>().await?;
            let bus = app.resolve::<arc_laravel::ArcLaravelEventBus>().await?;
            Ok(arc_laravel::command_bus::<Account>(&store, &bus)?)
        });
    })
```

## Things to know

- **`#[listener]` discovery.** Laravel for Rust discovers `#[listener]` functions only in the
  library crate named `app`. In a crate with another name the listener silently never fires:
  call `events.discover(env!("CARGO_CRATE_NAME"))` in `Application::configure().with_events(..)`
  (or keep the `[lib] name = "app"`, as `tests/e2e-app` does).
- Keep the store on the connection your `db::transaction` uses; on another one it refuses to
  work inside the transaction rather than commit on its own. `ARC_SEPARATE_DATABASE=true`
  opts into a database of its own, giving up atomicity with your models.
- **SQLite durability.** Laravel for Rust 0.4 opens SQLite files in WAL mode with
  `synchronous = NORMAL`, so a power loss can lose recently committed events. Add
  `synchronous=full` to the database URL to keep them; see "SQLite files: WAL and durability" in
  the guide.
- Every transaction on a writable SQLite connection holds the write lock from its beginning, even
  one that only reads: keep them short.
- Aggregates derive `Serialize`/`Deserialize`; the command bus writes a snapshot every 5 events
  (Arc's default policy) in the append's transaction. Bump `SNAPSHOT_REVISION` when `apply` changes.
- A before-response listener (`ArcEventCommitted`) failing after commit makes `db::transaction` return `AfterCommitError` (a 500 by
  default) although the data committed, and skips the after-commit work behind it; a client
  retrying runs the command again.
- **Schedule a relay (`arc_core::publication::relay_pending_publications`).** An event is
  committed before it is delivered: a request dropped in between (client disconnect, timeout,
  cancellation) or a crash leaves it pending, and nothing else ever delivers it. It waits
  **forever**, and the publication cursor stops below it (later events are delivered, but the
  cursor passes only fully acknowledged prefixes). `tests/e2e-app` schedules one
  (`schedule.call(relay).every_five_seconds()`); see "Reacting to events" in `docs/laravel.md`.
- Delivery is at least once (the relay redelivers events without a persisted acknowledgement,
  e.g. after a crash within the ack flush interval): Arc handlers and Laravel listeners must be
  idempotent. Acknowledgements are shared through the file, so several processes on it don't
  redeliver each other's events.
- **No read models here.** The crate has no read-model store and its migration does not create
  `projection_checkpoints`. An Arc process on the same database applies Laravel appends to its
  checkpointed projections at its startup sync and periodic catch-up; an engine reading through
  `LaravelEventStore` works too but reads the whole log per pass (default
  `stream_for_projection`). See "Projections and checkpoints" in `docs/laravel.md`.
- Create the schema from one side only on SQLite: Laravel `migrate` or Arc's Diesel
  migrations. On PostgreSQL the migration is `IF NOT EXISTS` throughout and matches
  `PostgresEventStore::initialize_schema`, so either order works.
- PostgreSQL: appends take no table lock (the unique index decides between two appends at one
  version); after-response delivery follows commit order per stream, not across streams; the
  publication cursor only moves when no append is in flight. See "PostgreSQL" in the guide.

## Why it is outside Arc's workspace

`crates/arc-laravel` is excluded from the root workspace and has its own `Cargo.lock` and CI
job (`arc-laravel` in `.github/workflows/ci.yml`): Laravel for Rust needs edition 2024 and Rust
1.99, above the workspace's MSRV. Since 0.3 it no longer uses `sqlx`: its own driver layer runs
on `rusqlite` (SQLite) and `tokio-postgres` (PostgreSQL). The lockfile resolves a single
`libsqlite3-sys` 0.40.0, shared by `rusqlite` 0.43 and Diesel (a dev-dependency), and the
crate requires `>= 0.39` (RUSTSEC-2026-0459). The tests also use `arc-es-postgres` and its
sqlx 0.9 driver crates (`sqlx-core`, `sqlx-postgres`, dev-dependencies only, for the
PostgreSQL tests' own sessions); nothing of sqlx is in the crate's normal dependencies.

```sh
cd crates/arc-laravel
cargo build --locked && cargo clippy --all-targets -- -D warnings && cargo test
cargo build --locked --no-default-features --features postgres
cargo clippy --all-targets --features postgres -- -D warnings
cargo tree -i libsqlite3-sys -e normal,build,dev --depth 0
```

## Tests

`cargo test` runs every test on SQLite. Most tests are written once with `backend_tests!`
(`tests/common/mod.rs`) and run as `name::sqlite` and `name::postgres`; the PostgreSQL run
needs `--features postgres` and `ARC_LARAVEL_PG_URL` (a server whose user may create
databases; each test creates a database of its own) and is skipped without it. From the
repository root,

```sh
scripts/test-arc-laravel-postgres.sh   # extra arguments go to `cargo test`
```

starts a throwaway `postgres:17-alpine` container (`arc-test-laravel-pg-*`, labelled
`arc.project=arc` and `arc.test=arc-laravel` plus its owner's host, pid and start time, data
on a tmpfs, removed on exit), exports the URL and runs `cargo test --features postgres` with
`RUST_TEST_THREADS=4` (override it to change). The test binaries get `--skip ::sqlite`, since
plain `cargo test` covers those variants (`ARC_LARAVEL_PG_WITH_SQLITE=1` runs both); arguments
after `--` go to the test binaries. A container left by an interrupted run is removed by the
next run once its owner process is gone or it is two hours old, never a concurrent run's.
Without Docker the script skips, except under `CI=true`, where it fails.

`scripts/test-arc-laravel-e2e.sh [sqlite|postgres|all] [--locked]` is the live end-to-end test: it builds
`tests/e2e-app` (a small Laravel for Rust application with its own lockfile: an `Account` aggregate,
a customers model and migration, two routes, an `ArcEventDispatched` listener and a JSON status
route), runs `serve` on a free port and drives it with curl against SQLite and a throwaway
`arc-test-laravel-e2e-pg-*` PostgreSQL container (same labels and cleanup as above). It checks
transactional writes and rollback, snapshots, concurrent commands, the publication cursor, the
listener and a restart, and fails on any unexpected server error.

Tests about SQLite's locks, journal modes, pragmas, files
and Diesel stay SQLite-only.

- `tests/dropped_requests.rs`: a request dropped after its commit leaves its event pending and the cursor below it; a relay (also after a restart) delivers it. `tests/flush_tasks.rs` (SQLite): acknowledgements during a slow flush share one background task.
- `tests/retrying_transactions.rs` (SQLite): `arc_laravel::transaction` waits out another
  connection's write lock and commits the model row and the command once, reruns the closure
  from scratch after a transient failure (nothing of the failed run left behind), retries a raw
  SQL write, never retries a conflict, a rejection, a constraint violation or an
  `AfterCommitError`, honours the retry cap, the budget and a disabled policy, runs once
  inside an open transaction, and lets a read-then-write closure survive a concurrent writer
  in WAL and rollback-journal mode (a plain `db::transaction` too, now that Laravel begins with
  `BEGIN IMMEDIATE`; a deferred one would fail with `SQLITE_BUSY_SNAPSHOT` in WAL mode).

- `tests/postgres.rs` (PostgreSQL only): a conflict inside `db::transaction` leaves the
  transaction usable (savepoint recovery after `23505`), racing appends give one winner and
  one `ConcurrencyConflict`, a `DuplicateEvent` leaves the transaction usable too, concurrent `Auto`
  appends leave no gaps, the cursor never passes an append still in flight, a later seed
  never raises the cursor (`LEAST`), flushes don't block appends behind a long transaction, a
  flush inside the application's transaction takes no table lock, `40001`/`55P03` are
  retryable and retried by `arc_laravel::transaction`, boot checks, a conflicting grouped command rolls back alone, and schema and row
  parity with `arc_es_postgres::PostgresEventStore` (columns, indexes, constraints; events,
  integrity chain, pending events and cursor both ways).

- `tests/transactions.rs`: atomic commit and rollback with a Laravel model, business-rule
  rejection, standalone append, concurrent appends (Laravel's default WAL and the rollback journal) and
  concurrent commands inside app transactions without `SQLITE_BUSY`, savepoint version checks,
  a writer outside the app transaction, `async_trait` keeping the task-local transaction,
  publication order and acknowledgement, failed delivery kept for the relay.
- `tests/cursor.rs`: the publication cursor never passes an undelivered event, rolled-back ids
  are reused, appends never flush (an app rollback keeps acknowledgements in memory), unflushed acknowledgements redelivered by a fresh
  store, no history replay, independent types, the grace window (incl. future stamps),
  concurrent deliveries, a recreated cursor row, two processes seeding one type keep the cursor
  below both, a crash right after the first published commit, two processes sharing
  acknowledgements, a failed background flush retried on its own, the ack flush interval and
  its boot check; an ignored `measure_ack_flush_cost` benchmark.
- `tests/delivery.rs`: after-response listeners run after the command returned
  (`wait_for_deliveries`), before-response listeners and handlers have run when it returns,
  `ARC_EVENT_DELIVERY=before_response`, nothing after a rollback in either mode, commit-order
  background batches, standalone commands delivered in commit order even when the second returns
  first, a failed append leaves the lane free, a running background delivery is in flight for
  `arc_core` (relay and both waits), no cursor or acknowledgement statement in the command's
  transaction (`db::listen`), each acknowledgement written once under concurrency.
- `tests/group.rs`: group commit: concurrent standalone commands share one COMMIT, a failing
  command rolls back alone, same-aggregate commands in one batch see each other's writes, a lone
  command waits at most the max wait, a failed COMMIT fails the whole batch, a panicking command
  doesn't hang later commands, an after-commit listener panic doesn't skip the batch's other
  deliveries, commands inside an app transaction bypass it, off by default and
  boot validation. A unit test in `src/group.rs` checks that a writer that can't start hands
  each caller back its own command.
- `tests/snapshots.rs`: the default snapshot at the fifth event, snapshots committed with their events (a failed snapshot write or an
  app rollback discards both), conflicts with exact versions, sealed snapshots verified, an
  older snapshot never replaces a newer one.
- `tests/separate.rs`: `ARC_SEPARATE_DATABASE` boot checks, independent commits, delivery after
  the app commit, relay after an app rollback.
- `tests/parity.rs`: schema identical to Arc's Diesel migrations (columns, indexes, foreign
  keys), events written by either store load and verify through the other, tampering fails
  closed, boot checks.
- `tests/store_contract.rs`: the `SqliteEventStore` unit tests, ported.
- `tests/listener.rs`, `tests/handler.rs`: a discovered `#[listener]`, and the documented
  HTTP handler.

Not ported from `arc-es-sqlite`: `event_pool_configures_initial_and_replacement_connections`
and `only_the_store_owned_pool_lends_without_testing_the_connection` test Diesel/r2d2 pool
setup that this store doesn't have (Laravel owns the pool);
`laravel_connections_have_a_bounded_busy_timeout` checks the equivalent bound.
