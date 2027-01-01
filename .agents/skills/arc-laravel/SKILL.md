---
name: arc-laravel
description: Use Arc event sourcing inside a Laravel for Rust (laravel-rust 0.7.0) application through the arc-laravel crate - wiring ArcServiceProvider, building a CommandBus, dispatching commands and writing Laravel models in one db::transaction, and reacting to ArcEventDispatched (after the response) or ArcEventCommitted (before it) in #[listener]s. Use when adding or changing event-sourced operations in a Laravel for Rust app, or when working on crates/arc-laravel itself.
---

# arc-laravel

Read `docs/laravel.md` first; it is the user guide. Laravel for Rust APIs come from the crate's
own docs (`cargo metadata` -> the `laravel-rust` package dir -> `docs/`), never from PHP
Laravel.

## Decide per operation

- CRUD: write a Laravel model (`create!`, `update!`).
- Event sourcing: `commands.dispatch(command, CommandContext::for_actor(..))`. Business rules go
  in the aggregate's `handle`, which runs before anything is saved.
- Both may share one `db::transaction`; they commit or roll back together.
- One direction only: Arc events reach Laravel listeners as `ArcEventDispatched` (default: in the
  background, after the command returned) or `ArcEventCommitted` (inline after the commit, before
  the command returns); Laravel events never reach Arc. Put each reaction in exactly one kind of
  listener, and choose its timing by the event type it listens to.

## Wiring (in the app's `src/app.rs`)

`arc laravel install`, run at the app's root, adds the dependencies, step 1 and the settings.

1. `.with_providers(|p| { p.add(arc_laravel::ArcServiceProvider); })`
2. Register `LaravelCommandBus<A>` (derefs to Arc's `CommandBus<A>`) per aggregate:
   `services.singleton(async |app: Container| { let store = app.resolve::<LaravelEventStore>().await?; let bus = app.resolve::<ArcLaravelEventBus>().await?; Ok(arc_laravel::command_bus::<A>(&store, &bus)?) })`
3. Inject it in handlers: `commands: Inject<LaravelCommandBus<A>>`.
4. Run `migrate` (creates `events`, `snapshots`, `event_publications`,
   `event_publication_cursors`, `event_publication_acks`).
5. Optional env: `ARC_DB_CONNECTION`, `ARC_SEPARATE_DATABASE`, `ARC_PUBLICATION_GRACE_MS`
   (default 5000), `ARC_PUBLICATION_ACK_FLUSH_MS` (default 250, must stay below a non-zero
   grace), `ARC_EVENT_DELIVERY` (`after_response` default, or `before_response`),
   `ARC_EVENT_INTEGRITY_KEY` (>= 32 bytes), `ARC_EVENT_INTEGRITY_KEY_ID`,
   `ARC_GROUP_COMMIT_MAX_COMMANDS` (default 1 = off) / `ARC_GROUP_COMMIT_MAX_WAIT_MS` (default 2):
   group commit for standalone commands only — up to N per transaction, each in its own savepoint
   with its own result; a transaction that cannot begin or a failed COMMIT fails the whole batch; adds up to the max wait per
   command; useless inside `db::transaction` and for low traffic.

## Rules

- Always use `arc_laravel::command_bus` (durable publication). Never give `CommandBus` a plain
  Arc bus: it would deliver inside the open transaction.
- Keep the store on the same connection as `db::transaction` (boot fails otherwise). Only with
  `ARC_SEPARATE_DATABASE=true` may Arc use its own file; then appends commit on their own (no
  atomicity, visible before the app commits): dispatch outside app transactions and treat
  models as projections. Migrate it with `migrate --database=<name>`.
- Aggregates derive `Serialize` + `Deserialize`; the command bus snapshots every 5 events (Arc's
  default policy) in the append's transaction. Bump the aggregate's `SNAPSHOT_REVISION` whenever `apply` or its fields change.
- Laravel for Rust begins SQLite transactions with `BEGIN IMMEDIATE` (the write lock is
  taken first, so reading before writing is safe); under concurrent writers a transaction can
  still meet a busy database as it begins: retry the whole transaction when
  `arc_laravel::is_retryable(&error)`, or use `arc_laravel::transaction`, which does. A
  transaction that only reads takes the lock too: keep them short.
- After a lost connection Laravel runs a query again when it is outside a transaction, writes
  included. Arc's appends are never run again; put your own writes in a transaction or guard them
  with a unique index.
- SQLite files open in WAL mode with `synchronous = NORMAL`: a power loss can lose recently
  committed events. Put `synchronous=full` in the URL when they must survive one.
- Delivery is at least once: make Arc handlers and Laravel listeners idempotent. Publication is
  a per-type cursor, never passing an undelivered event. Acknowledgements are persisted to
  `event_publication_acks` in batches by a background flush (within the ack flush interval;
  commands never write them), so other processes on the file see them; only a crash inside that interval redelivers. Call
  `store.flush_publication_cursor()` before exit. The relay skips events younger than the grace
  window; set `ARC_PUBLICATION_GRACE_MS=0` in tests.
- SQLite: create the schema from one side only (Laravel `migrate` or Arc's Diesel migrations).
  PostgreSQL (`features = ["postgres"]`, the default connection on `postgres://`): the
  migration is `IF NOT EXISTS` and matches `PostgresEventStore::initialize_schema`; on a large
  existing `events` table build `idx_events_type_id` with `CREATE INDEX CONCURRENTLY` first.
- PostgreSQL differences: concurrent commands on one aggregate get `ConcurrencyConflict`
  instead of serializing; after-response delivery is ordered per stream only; the cursor moves
  only when no append is in flight (acknowledgements are still persisted); `40001`, `40P01`
  and `55P03` are `is_retryable`.
- An `event_id` that is already stored is `EventStoreError::DuplicateEvent` (never retried, wins
  over `ConcurrencyConflict`). To make client retries safe, see "Safe retries" in
  `docs/command-bus.md`.
- Integrity key: `ARC_EVENT_INTEGRITY_KEY`, falling back to arc-stack's `EVENT_INTEGRITY_KEY`.
  `ARC_EVENT_INTEGRITY_SIGN_ACTOR=true` (off by default) also signs `actor_id`; read
  `docs/integrity-chain.md` first: upgrade every process, then turn it on; a signed actor can never be changed.
- Arc handlers on the inner bus are subscribed before wrapping it in `ArcLaravelEventBus::new`
  (they run after the response); handlers that must run before the response go on a second bus
  passed to `.with_before_response(bus)`. Handlers on a `TwoLaneEventBus` async lane must not
  call Laravel helpers.
- A failed before-response delivery returns `AfterCommitError`; never retry the transaction. A
  failed after-response delivery is reported and leaves the event pending.
  Schedule `arc_core::publication::relay_pending_publications` per aggregate type.

## Testing in an app

Use `#[laravel::test]` (or `Application::scope`) with a file-backed SQLite database
(`sqlite://…?mode=rwc`, `max_connections >= 2`) and run `app.command("migrate")`. Do not use
`refresh_database()` for these tests: it never commits, so after-commit delivery never runs.
Assert rows with queries, listeners with an injected recorder service. Call
`arc_laravel::wait_for_deliveries().await` (outside any transaction) before asserting on
`ArcEventDispatched` listeners or after-response Arc handlers.

## Working on the crate

`cd crates/arc-laravel` (it is excluded from Arc's workspace): `cargo fmt`, `cargo clippy
--all-targets -- -D warnings`, `cargo clippy --all-targets --features postgres -- -D warnings`,
`cargo build --no-default-features --features postgres`, `cargo test`, `cargo tree -i
libsqlite3-sys -e normal,build,dev` (one version, >= 0.39). Write new tests with
`backend_tests!` so they run on both backends; run the PostgreSQL half with
`scripts/test-arc-laravel-postgres.sh` (Docker). At the root, `cargo check --workspace` must
still pass.
