# ADR 0006: Checkpoint-based projection catch-up

- Status: **Proposed** (2026-12-20). The owner approved the goal and its five
  points; this ADR is the specification for the engineer and QA.
- Date: 2026-12-20
- Deciders: Arc framework architecture, owner (goal approved 2026-12-20)
- Related: [ADR 0001: Benthos Routing](0001-benthos-only-event-routing.md), [ADR 0003: Shared Stack UI Adapters](0003-shared-stack-ui-adapters.md), [ADR 0005: One Database Backend](0005-single-database-backend-per-app.md), [Event Handlers](../event-handlers.md), [Upgrading](../upgrading.md)

## Context

The owner's goal: `arc serve` must stop deleting and rebuilding every read
model at every start. Each projection keeps a checkpoint per aggregate, startup
reads only the events past it, and a full rebuild happens only when a
projection has never been built or its projector version changed. A rebuild
must never let a reader see empty tables.

The relevant facts on `master` at 16c262c:

- With the in-process bus, `build_aggregate_runtime` subscribes the engine and
  then calls `ProjectionEngine::rebuild_all()` on every start
  (`crates/arc-web/src/commands/serve.rs:98-122`). An error is logged and
  startup continues (`serve.rs:108-114`). With `EVENT_BUS=nats` no startup
  read happens at all (`serve.rs:117-121`).
- `rebuild_all` loads every event with `stream_all(0)` and hands each
  projection a clone of the whole list (`crates/arc-core/src/projection.rs:523-546`).
  `Projection::rebuild` calls `clear()` and then `handle()` per matching event
  (`projection.rs:306-314`). `ProjectionUnit::clear` is
  `ReadModelStore::truncate` (`projection.rs:387-392`), which on SQLite is a
  `DELETE FROM {table}` in its own write transaction
  (`crates/arc-es-sqlite/src/read_model_store.rs:332-358`). Between that
  commit and the end of the replay, readers see an empty or partial table; if
  the replay fails, the table stays that way.
- Every `ReadModelStore` write is its own transaction; the trait has no way to
  group writes (`crates/arc-core/src/read_model_store.rs:197-235`).
- The SQLite stores serialize writers through `FileGate`. A permit is taken and
  released on one blocking thread and is never held across an `await`
  (`crates/arc-es-sqlite/src/file_gate.rs:51-53`); writes run inside
  `connection::write_transaction` (`BEGIN IMMEDIATE`,
  `crates/arc-es-sqlite/src/connection.rs:57-91`). An open SQLite transaction
  that spans async projector code would break that rule.
- Events and read models live in one database: `build_stores` opens both stores
  on the same URL (`crates/arc-stack/src/es_stack.rs:76-140`, ADR 0005).
  Postgres creates its tables in `initialize_schema`
  (`crates/arc-es-postgres/src/lib.rs:526-542`,
  `crates/arc-es-postgres/src/read_model_store.rs:87-93`); SQLite DDL lives in
  Diesel migrations (`migrations/`, and `crates/arc-cli/templates/migrations/arc_base/up.sql`
  plus `crates/arc-cli/templates/android/rust/migrations/00000000000000_arc_base/up.sql`
  for generated apps). The SQLite read-model store never creates tables
  (`crates/arc-es-sqlite/src/read_model_store.rs:31-34`).
- Order is guaranteed only within one aggregate: `events.sequence`, unique per
  `(aggregate_type, aggregate_id, sequence)`. `load_stream_from` is inclusive,
  `sequence >= from_sequence` (`crates/arc-es-sqlite/src/lib.rs:798-838`).
  `stream_all` orders by `events.id` and verifies integrity per aggregate,
  including partial streams, through `previous_signature_for_aggregate`
  (`lib.rs:523-553`, `lib.rs:841-866`). Both backends index `events(event_type)`.
- The in-process bus calls a handler only for its `handles()` types; the
  `ProjectionEngineHandler` declares the union of its projections' types
  (`projection.rs:609-633`, `crates/arc-core/src/event_bus.rs:400-415`). A
  handler error stops dispatch of the remaining events of that batch, after the
  events are already appended (`event_bus.rs:407-413`,
  `crates/arc-core/src/command_bus.rs:376`).
- Benthos delivers only selected event types: a handler manifest requires
  `subscribe.event_types` and compiles to an `event_type` check
  (`scripts/generate-benthos-config.mjs:93-104`, `:160`). Deliveries that
  exhaust retries go to a DLQ (`:365-370`), and dedupe has a 5-minute window
  (`config/benthos/events.yaml:67-71`, `:82-85`). The projection endpoint
  therefore sees sequence gaps as the normal case, plus redeliveries and
  reordering.
- `process_external_delivery` loads the event by its stream identity, rejects
  a mismatch, then calls `process` (`projection.rs:490-512`). The controller
  maps the outcomes to 204, 400, 503 and 500
  (`crates/arc-app/src/http/controllers/internal_projection_controller.rs:38-67`).
- `UserProjector::apply_authoritative` folds the whole stream from the event
  store before one version-gated upsert, and reads the current row
  (`crates/arc-app/src/domain/user/projector.rs:59-100`). Replay uses the plain
  `apply` (`projection.rs:310`).
- Each aggregate registration builds its own stores and its own engine
  (`serve.rs:79-93`); projector names are not checked for uniqueness anywhere.
- Custom `Projection` (`crates/arc-es-postgres/src/lib.rs:1265`,
  `crates/arc-core/DX_GUIDELINES.md:570`) and custom `ReadModelStore` test
  doubles (`crates/arc-app/src/domain/user/projector.rs:237`) exist.
- The supplied-stack path (`register_aggregate_with_stack`, arc-ffi) leaves the
  startup rebuild to the caller (ADR 0003, `docs/ffi.md:102`,
  `docs/command-bus.md:86`).

## Decision

### 1. Checkpoint meaning

A checkpoint row `(projection, aggregate_type, aggregate_id) -> (version,
last_sequence)` means: every event of that aggregate with
`sequence <= last_sequence` whose type the projection handles has been applied
to the projection's rows, and `version` is the projector version that built
the aggregate's rows.

- `events.id` is never stored or compared. It is used only to keep today's
  replay order for a full rebuild.
- Events of types a projection does not handle never create or move a
  checkpoint by themselves. Reasons: the in-process bus never delivers them to
  the engine (`ProjectionEngineHandler::handles`), Benthos manifests filter
  them out, and writing them would create a row per projection for every
  aggregate it never reads (a User projection would get a row for every Order).
  Their only cost is one bounded read when the next handled event of the same
  aggregate arrives (gap rule, section 5). During catch-up and gap filling they
  are passed over, so `last_sequence` is always the sequence of the last
  handled event applied.
- A projection's name is its checkpoint identity. Renaming a projection
  rebuilds it under the new name; rows of the old name stay until deleted by
  hand (documented, not automated).
- **Projection marker** (added after review): one reserved row per
  projection, `(projection, aggregate_type = '', aggregate_id = '')`, with
  `last_sequence = 0` and `version` = the projector version of the last
  rebuild. Only a reset writes it, in the same transaction as the rebuild; the
  live path and catch-up never create or move it. It records "this projection
  was built at version V", which per-aggregate rows cannot: a projection with
  no handled events yet has no aggregate rows, and one live event after a
  failed first rebuild creates an aggregate row at `V` although nothing was
  built. Every built-in event store refuses at append an event whose
  `aggregate_type` or `aggregate_id` is empty or whitespace-only
  (`validate_audit_batch`, `EventStoreError::InvalidStreamIdentity`), and
  `ReadModelBatch::validate` rejects any aggregate checkpoint with an empty
  `aggregate_type`, so the marker never collides with a real aggregate. (Before
  the append check, such an event made every rebuild of a projection handling
  its type fail at that validation; Upgrading gives the SQL to find legacy
  rows.) It is
  excluded from `checkpoint_versions` and from the catch-up join
  (`c.aggregate_type <> ''`). One table still holds everything.

### 2. Schema

One table, the same on both backends:

```sql
CREATE TABLE projection_checkpoints (          -- Postgres: CREATE TABLE IF NOT EXISTS
    projection     TEXT   NOT NULL,
    version        BIGINT NOT NULL,
    aggregate_type TEXT   NOT NULL,
    aggregate_id   TEXT   NOT NULL,
    last_sequence  BIGINT NOT NULL,
    PRIMARY KEY (projection, aggregate_type, aggregate_id)
);
```

`down.sql`: `DROP TABLE IF EXISTS projection_checkpoints;`

Where it is created:

| Target | File |
|---|---|
| Repository app (SQLite) | new `migrations/2026-12-20-000001_create_projection_checkpoints/{up,down}.sql` |
| New web apps (SQLite) | `crates/arc-cli/templates/migrations/arc_base/up.sql` (and `DROP` first in `down.sql`) |
| New Android apps | `crates/arc-cli/templates/android/rust/migrations/00000000000000_arc_base/{up,down}.sql` |
| Postgres (all apps) | `PostgresReadModelStore::initialize_schema`, as a `PROJECTION_CHECKPOINTS_SCHEMA` const, run inside a transaction that first takes `pg_advisory_xact_lock` (the `crates/arc-es-postgres/src/session.rs:64-75` pattern) so concurrent starts do not race on `CREATE TABLE IF NOT EXISTS` |

The read-model store is the only owner of the DDL. `PostgresEventStore` reads
the table (section 4) but does not create it; `build_stores` already
initializes both stores (`es_stack.rs:134-137`).

Upgrade path:

- Postgres apps: nothing to do; the next start creates the table.
- Existing SQLite web and Android apps own their `migrations/`: they add a
  migration with the DDL above and run `make migrate`. `docs/upgrading.md`
  gives the folder name and the SQL.
- On first start after the upgrade, no checkpoints exist, so every
  checkpointed projection is rebuilt once (section 6), now atomically.
- If the SQLite table is missing, startup fails with a message that names the
  migration (section 9). It never falls back to the old rebuild silently.

### 3. `ReadModelStore` changes (`crates/arc-core/src/read_model_store.rs`)

New types:

```rust
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CheckpointKey {
    pub projection: String,
    pub aggregate_type: String,
    pub aggregate_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Checkpoint {
    pub version: i64,
    pub last_sequence: i64,
}

/// Compare-and-set of one checkpoint row. `expected: None` means "no row".
#[derive(Debug, Clone)]
pub struct CheckpointWrite {
    pub key: CheckpointKey,
    pub expected: Option<Checkpoint>,
    pub next: Checkpoint,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetCondition {
    /// Forced rebuild (`rebuild_all`, `rebuild_projection`).
    Always,
    /// Startup rebuild at the reset's version V: proceed when the marker is
    /// missing or older than V, or is V while some aggregate row is older;
    /// never when the marker or any row is newer than V.
    UnlessBuilt,
}

/// The state a condition is evaluated against.
pub struct ProjectionCheckpoints {
    pub built: Option<i64>,              // marker version
    pub versions: Option<(i64, i64)>,    // (MIN, MAX) over aggregate rows
}

#[derive(Debug, Clone)]
pub struct ProjectionReset {
    pub projection: String,
    pub table: String,
    pub version: i64,                    // the marker is written at this version
    pub condition: ResetCondition,
}

#[derive(Debug, Clone)]
pub enum RowOp {
    Upsert(Upsert),
    Delete { table: String, key: String },
    Truncate { table: String },
}

/// Everything one transaction commits, all or nothing.
#[derive(Debug, Clone, Default)]
pub struct ReadModelBatch {
    pub reset: Option<ProjectionReset>,
    pub checkpoints: Vec<CheckpointWrite>,
    pub ops: Vec<RowOp>,
}
```

New `ReadModelError` variants: `Conflict { message: String }` (a checkpoint
compare-and-set or reset condition failed; nothing was written) and
`Unsupported { operation: String }`.

New trait methods, all with defaults so custom stores keep compiling:

```rust
/// True when the store implements the four methods below.
fn supports_checkpoints(&self) -> bool { false }

async fn checkpoint(&self, key: &CheckpointKey) -> ReadModelResult<Option<Checkpoint>>;
    // default: Err(Unsupported)

/// (MIN(version), MAX(version)) over the projection's aggregate rows (the
/// marker excluded); None when it has none.
async fn checkpoint_versions(&self, projection: &str) -> ReadModelResult<Option<(i64, i64)>>;
    // default: Err(Unsupported)

/// The marker version and `checkpoint_versions`, what a reset condition reads.
async fn projection_checkpoints(&self, projection: &str) -> ReadModelResult<ProjectionCheckpoints>;
    // default: checkpoint(marker key) + checkpoint_versions

/// Apply a batch in one database transaction, in this order:
/// 1. `reset`: evaluate `condition` against the marker and the aggregate rows
///    (Conflict if it does not hold), then
///    `DELETE FROM projection_checkpoints WHERE projection = ?`,
///    `DELETE FROM {table}`, and insert the marker
///    `(projection, reset.version, '', '', 0)`;
/// 2. `checkpoints`, sorted by key: `expected: None` ->
///    `INSERT ... ON CONFLICT (projection, aggregate_type, aggregate_id) DO NOTHING`;
///    `expected: Some(e)` -> `UPDATE ... SET version = next.version,
///    last_sequence = next.last_sequence WHERE <key> AND version = e.version
///    AND last_sequence = e.last_sequence`. Zero affected rows -> Conflict;
/// 3. `ops` in order, with the same SQL and version gate as the single-row methods.
/// Any error rolls everything back. An empty batch is a no-op.
/// Rejects (WriteFailed) a write whose next.last_sequence is not greater than
/// expected.last_sequence (or < 1 when expected is None), and invalid identifiers.
async fn commit_batch(&self, batch: ReadModelBatch) -> ReadModelResult<()>;
    // default: Err(Unsupported)
```

Backends:

- **SQLite**: `commit_batch` is one `spawn_blocking` closure: `gate.write`,
  then one `write_transaction` that runs all three steps; the permit is
  released on the same thread, as the gate requires. A missing table maps to
  `SchemaFailed("projection_checkpoints table is missing; apply the Arc
  migration create_projection_checkpoints (docs/upgrading.md)")`.
- **Postgres**: one `pool.begin()` transaction. When `reset` is present, the
  first statement is
  `SELECT pg_advisory_xact_lock(hashtextextended('arc.projection:' || $1, 0))`
  so two resets of one projection run one after the other; the condition is
  evaluated after the lock.
- **InMemory**: checkpoints in a `HashMap<CheckpointKey, Checkpoint>` beside
  the tables; `commit_batch` checks the reset condition and every
  compare-and-set first, then applies everything under one lock. Nothing is
  durable, so a new process starts with no checkpoints and rebuilds, which is
  correct for an in-memory store.

**The transaction is staged, not a held database transaction.** New type in
`arc-core`:

```rust
pub struct ReadModelTransaction<'a> { /* base: &'a dyn ReadModelStore, staged state behind a Mutex */ }

impl<'a> ReadModelTransaction<'a> {
    /// Err(Unsupported) unless base.supports_checkpoints().
    pub fn begin(base: &'a dyn ReadModelStore) -> ReadModelResult<Self>;
    /// Same, with a reset that the commit runs first; the overlay starts with
    /// the table empty and the projection's checkpoints absent.
    pub fn begin_with_reset(base: &'a dyn ReadModelStore, reset: ProjectionReset) -> ReadModelResult<Self>;
    /// Staged value if any, else None after a reset, else base.checkpoint.
    pub async fn checkpoint(&self, key: &CheckpointKey) -> ReadModelResult<Option<Checkpoint>>;
    pub fn advance_checkpoint(&self, write: CheckpointWrite);
    /// base.commit_batch(staged batch). Dropping without commit writes nothing.
    pub async fn commit(self) -> ReadModelResult<()>;
}

#[async_trait]
impl ReadModelStore for ReadModelTransaction<'_> { /* see below */ }
```

Writes (`upsert`, `delete`, `truncate`) append a `RowOp` and update an
in-memory overlay; nothing reaches the database until `commit`. Reads see the
overlay on top of the base: `get`, `find_by` and `list` return staged rows,
hide staged deletes and tombstones, and ignore base rows of a table truncated
in this transaction. `upsert` applies the version gate against the overlay
row, or the base row when none is staged (base reads hide tombstones, so the
overlay may accept a write that the commit's database gate then discards; the
database gate is the authority). `collection` returns `Unsupported`: it is a
page reader for HTTP, not for projectors. `supports_checkpoints` is false and
`commit_batch` is `Unsupported` (no nesting).

Why staged: an open SQLite transaction across async projector code would hold
the file's write slot across `await`s, which `FileGate` forbids
(`file_gate.rs:51-53`) and which would block every append in the process for
the whole replay. Staging gives one atomic commit per backend with a
three-step contract, one overlay implementation in `arc-core` tested once, and
the same behavior on SQLite, Postgres and in memory. Its cost is memory: a
rebuild holds its op list until commit, the same order of size as today's
`stream_all(0)` vector.

### 4. `EventStore` change (`crates/arc-core/src/event_store.rs`)

```rust
#[derive(Debug, Clone, Copy)]
pub enum ProjectionRead<'a> {
    /// Every event of the given types (full rebuild).
    All,
    /// Events past the projection's checkpoint for their aggregate, plus every
    /// event of aggregates with no checkpoint row for that projection.
    AfterCheckpoints { projection: &'a str },
}

/// Ordered by events.id. Integrity is verified as in `stream_all`.
/// Correctness never depends on the filter: the engine re-checks every event
/// against the checkpoint.
async fn stream_for_projection(
    &self,
    event_types: &[String],
    read: ProjectionRead<'_>,
) -> EventStoreResult<Vec<Event>> {
    let _ = read;
    let mut events = self.stream_all(0).await?;
    events.retain(|event| event_types.contains(&event.event_type));
    Ok(events)
}
```

SQLite and Postgres override it. Empty `event_types` returns no events.
`AfterCheckpoints` is:

```sql
SELECT e.* FROM events e
LEFT JOIN projection_checkpoints c
       ON c.projection = ? AND c.aggregate_type = e.aggregate_type
      AND c.aggregate_id = e.aggregate_id
WHERE e.event_type IN (...)
  AND (c.last_sequence IS NULL OR e.sequence > c.last_sequence)
ORDER BY e.id
```

`All` is the same without the join. Both verify signatures with the existing
partial-stream verifier (`verify_stream_integrity_records` on SQLite, its
Postgres equivalent). The event store reads a table the read-model store owns;
this is acceptable because ADR 0005 puts both in one database and one backend
crate, and it is the only way to read "only events past each aggregate's
checkpoint" in one query.

### 5. `Projector`, `Projection`, `ProjectionUnit` (`crates/arc-core/src/projection.rs`)

`Projector` gains one method:

```rust
/// Bump when `apply` changes so that existing rows must be rebuilt.
fn version(&self) -> i64 { 1 }
```

`Projection` gains (all defaulted, so custom projections keep compiling and
keep today's behavior):

```rust
fn version(&self) -> i64 { 1 }

/// Some(..) makes the projection checkpointed.
fn checkpoint_target(&self) -> Option<CheckpointTarget<'_>> { None }

/// Apply one event against `store` (a transaction). Default: Err(Other).
async fn apply_in(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()>;
async fn apply_authoritative_in(
    &self, event: &Event, store: &dyn ReadModelStore, event_store: &dyn EventStore,
) -> ProjectionResult<()>;

pub struct CheckpointTarget<'a> {
    pub store: &'a dyn ReadModelStore,
    pub table: &'a str,
}
```

`ProjectionUnit` delegates `version` to the projector, returns
`Some(CheckpointTarget { store, table })` when `store.supports_checkpoints()`,
and implements `apply_in` / `apply_authoritative_in` with
`projector.apply` / `projector.apply_authoritative` against the given store.
`handle`, `handle_authoritative`, `clear` and `rebuild` stay for
non-checkpointed projections.

A projection is **checkpointed** when `checkpoint_target()` is `Some`. A
non-checkpointed projection (a custom `Projection`, or a store without
checkpoint support) keeps exactly today's behavior on every path. Each table
belongs to one projection: a reset deletes the whole `table`.

### 6. `ProjectionEngine`

New and changed public API:

```rust
pub async fn sync_all(&self) -> ProjectionResult<SyncReport>;   // new: the startup entry point
pub async fn rebuild_all(&self) -> ProjectionResult<()>;        // kept: forced, now atomic
pub async fn rebuild_projection(&self, name: &str) -> ProjectionResult<()>; // kept: forced, now atomic
pub async fn process(&self, event: &Event) -> ProjectionResult<()>;         // checkpoint-aware
pub async fn process_live(&self, event: &Event) -> ProjectionResult<()>;    // in-process: skips VersionAhead
pub async fn sync_all_with(&self, forced: &ForcedRebuild)
    -> ProjectionResult<SyncReport>;                            // ARC_PROJECTIONS_REBUILD
pub async fn process_external_delivery(&self, submitted: &Event)
    -> Result<(), ExternalProjectionError>;                     // signature unchanged
pub async fn catch_up_all(&self) -> ProjectionResult<SyncReport>; // periodic catch-up-only pass

#[derive(Debug, Default)]
pub struct SyncReport {
    pub rebuilt: Vec<String>,          // projections fully rebuilt
    pub caught_up_events: usize,       // events applied by catch-up
    pub failures: Vec<SyncFailure>,
}

#[derive(Debug)]
pub struct SyncFailure {
    pub projection: String,
    pub aggregate: Option<(String, String)>, // (aggregate_type, aggregate_id); None = whole projection
    pub error: String,
}
```

New `ProjectionError::VersionAhead { name: String, stored: i64, current: i64 }`
and `ProjectionError::InitFailed { name: String, message: String }`.

**Initialization.** Every entry point above (`sync_all_with`, `catch_up_all`,
`rebuild_all`, `rebuild_projection`, `process`, `process_live`) first runs
the projection's `Projection::init` (`ProjectionUnit` calls `Projector::init`
on its base store, outside any read-model transaction) unless it already
succeeded on this engine: once per engine and projection, guarded by a
`tokio::sync::OnceCell`, so concurrent first calls run it once. A failure
returns `InitFailed` before anything is read or applied and is retried by the
next call; the sync entry points therefore treat it as fatal. `init` must be
idempotent: every engine runs it at every start. This makes the documented
contract ("called before rebuilds") true; earlier the engine never called it.

Let `P` be a checkpointed projection with version `V`, handled types `H`,
table `T`, and `es` the engine's event store.

**`sync_all`**:

0. If two registered projections share a name, return `Err` before any read
   or write.
1. For each non-checkpointed projection: today's `rebuild` (clear, replay).
   A failure goes into `failures`.
2. For each checkpointed `P`: `state = store.projection_checkpoints(P)` (the
   marker version `built` and the aggregate rows' `versions`). An `Err` here
   (including the missing-table error) makes `sync_all` return `Err`.
3. If the marker or any row is newer than `V`, log a warning, record a
   projection-level `VersionAhead` failure and change nothing for `P`: no
   reset, no catch-up, no checkpoint write (skip step 4). An older binary
   during a rolling deploy must not overwrite a newer projector's rows.
   Otherwise the marker decides: missing or older than `V` → rebuild; equal
   to `V` → already built, catch up only, unless some aggregate row is older
   than `V` (an older projector wrote it after the rebuild, during a rolling
   deploy), which also rebuilds. Aggregate rows alone never mean "built". To
   rebuild: `events = es.stream_for_projection(H, All)` (`Err` makes
   `sync_all` return `Err`); `tx = begin_with_reset(store, { P, T, V,
   UnlessBuilt })`; apply each event in order with `apply_in`; record the
   highest sequence per aggregate; one `advance_checkpoint { expected: None,
   next: { V, max } }` per aggregate; `commit` (which writes the marker at
   `V`, also when there are no events). `Conflict` means the condition
   stopped holding before the commit: re-read `projection_checkpoints(P)`; if
   it is now newer than `V`, handle it as above, otherwise another engine
   rebuilt it first: log at info and continue to step 4. Any other error: add a projection-level
   failure and skip step 4 for `P`. On success push `P` to `rebuilt`.
4. Catch-up: `events = es.stream_for_projection(H, AfterCheckpoints { P })`
   (`Err` makes `sync_all` return `Err`). Group by aggregate, keeping the
   order of first appearance, each group sorted by `sequence`. Per aggregate,
   up to 3 attempts: `tx = begin`, `cp = tx.checkpoint(key)`; if
   `cp.version > V`, record a `VersionAhead` failure and move on. The read
   only selects the aggregate: when none of its handled events in the read is
   past `cp.last_sequence` (0 when no row), there is nothing to do. Otherwise
   load `load_stream_from(type, id, cp.last_sequence + 1)` (with the store's
   integrity checks) and apply with `apply_in` its handled events in sequence
   order; `advance_checkpoint { expected: cp, next: { cp.version or V, last
   applied sequence } }`; `commit`. The read's own rows are never applied:
   they were filtered against the checkpoint as it was when they were read
   (on SQLite per range), and live writes and a concurrent reset move it
   meanwhile, so the read can lack events below `cp.last_sequence + 1` or in
   the middle; applying it as read would move the checkpoint past events
   never applied. The cost is one stream read per aggregate with pending
   events. `Conflict`: retry from `begin`. After 3
   conflicts or any other error: record an aggregate-level failure and go on.
   Each aggregate commits on its own, so one bad event does not hold back the
   rest.

**`rebuild_all` / `rebuild_projection`**: step 3 with
`ResetCondition::Always` for checkpointed projections (they write
checkpoints), today's `rebuild` for the others. Errors are returned as today.

**`process(event)`**, per projection whose `handles()` contains the event type:

- Non-checkpointed: `handle_authoritative`, as today.
- Checkpointed, up to 3 attempts:
  1. `tx = begin`, `cp = tx.checkpoint(key)`, `last = cp.last_sequence or 0`.
  2. `cp.version > V`, or, when there is no row for the aggregate, the
     projection marker's version `> V`: return `VersionAhead`, write nothing.
     (Catch-up applies the same check.) Without the marker check an older
     projector would start new aggregates' rows at `V` under a rebuild by a
     newer version.
  3. **Duplicate** (`event.sequence <= last`): return `Ok` without applying or
     writing.
  4. **Gap** (`event.sequence > last + 1`): `es.load_stream_from(type, id,
     last + 1)`; apply with `apply_in`, in sequence order, the loaded events
     with `sequence < event.sequence` whose type is in `H`.
  5. Apply the event with `apply_authoritative_in(event, tx, es)`.
  6. `advance_checkpoint { expected: cp, next: { version: cp.version or V,
     last_sequence: event.sequence } }`, then `commit`. `Conflict`: retry
     from step 1 (the retry usually ends as a duplicate). Other errors and a
     third conflict: return `HandleFailed`, as today.

**`process_live(event)`**, the in-process live path (`ProjectionEngineHandler`
calls it): the same as `process`, except that a projection returning
`VersionAhead` is logged at `warn` (projection, aggregate, sequence, stored and
projector versions) and skipped, and the event goes on to the other
projections; the result is `Ok`. The command that produced the event has
already appended it, so failing the handler would only turn a stored event
into a failed command (`CommandBus` returns `PublishFailed` after the append)
without writing anything. The event is not lost: it is past the aggregate's
checkpoint, so the next periodic catch-up pass of an up-to-date instance
(`catch_up_all`, below), the aggregate's next event or the next start of an
up-to-date instance applies it, or the forced rebuild below after a rollback. `process` itself keeps returning
`VersionAhead` for retrying paths.

**`sync_all_with(forced)`** (`sync_all()` is `sync_all_with(&None)`):
`ForcedRebuild::parse` reads a comma-separated list of names or `all`. Each
selected checkpointed projection skips steps 2 and 3: it is rebuilt with
`ResetCondition::Always` (replacing rows and checkpoints a newer version
wrote, and writing the marker at `V`), pushed to `rebuilt`, then caught up as
in step 4. A failure of that forced rebuild returns `Err`: the operator asked
for it. Names no projection of the engine has are ignored there; `serve`
checks them against every registration.

The live path never changes an existing row's `version`: only a reset does.
A projection whose rebuild failed, or was never rebuilt for a new version,
keeps getting events applied, keeps its old version (or, for new aggregate
rows, `V`), and is rebuilt at the next `sync_all`, because its marker is
missing or older. No path lets an older projector overwrite a newer row:
`process` and catch-up return `VersionAhead`, sync leaves the projection
untouched, and the `UnlessBuilt` reset condition is refused by every
backend's `commit_batch` when the marker or any row is newer than `V`.
Only a forced rebuild (`ResetCondition::Always`) replaces newer rows; that is
the deliberate path after an intended rollback.

**`catch_up_all()`**, the periodic pass `arc serve` runs while serving: step 0
(duplicate names), then, for each checkpointed `P` only, read
`projection_checkpoints(P)` (`Err` returns `Err`); if the marker or any row is
newer than `V`, record a projection-level `VersionAhead` failure and leave `P`
untouched (logged at `debug` by the engine; `serve` logs the failure at
`warn`); otherwise run step 4 (catch-up) exactly as `sync_all` does. It never
resets: no rebuild for a missing or older marker, no forced rebuild; a
version bump is still rebuilt by the next `sync_all`. Non-checkpointed
projections are skipped (their only catch-up is clear-and-replay). Per
aggregate failures go into `failures`, and the next pass retries them.

**Benthos path**: `process_external_delivery` keeps its verification and calls
`process(&stored)`, so the duplicate, gap and version rules above are the same
on both paths. The gap rule is required there: manifests filter by event type
and dead-letter failures, so gaps are routine. A duplicate returns `Ok` (HTTP
204), so Benthos acks it; a conflict that survives 3 attempts or a
`VersionAhead` maps to `ExternalProjectionError::Projection` (HTTP 500), so
Benthos retries it. The controller needs no change.

Replay (rebuild, catch-up, gap events) uses `apply`, as `rebuild` does today;
only the delivered live event uses `apply_authoritative`. Calling the
authoritative fold for each replayed event would make a rebuild quadratic per
aggregate.

### 7. Concurrency

- **Two instances or two engines processing one aggregate**: each stages its
  writes and commits with a compare-and-set on `(version, last_sequence)`.
  Postgres `UPDATE` blocks on the row and re-checks the `WHERE` after the
  other commit; `INSERT ... DO NOTHING` waits and inserts nothing; SQLite
  serializes writers with `BEGIN IMMEDIATE`. Exactly one commit wins; the
  loser gets `Conflict`, retries, and normally finds a duplicate. Read-model
  rows and checkpoint commit together, so a non-idempotent projector is
  applied exactly once per event.
- **Two instances starting at once**: both may decide to rebuild. Postgres
  serializes resets with the advisory lock, SQLite with `BEGIN IMMEDIATE`; the
  second one's `UnlessBuilt` condition then finds the marker the first one
  wrote and fails with `Conflict`; it discards its staged replay and only
  catches up. This holds for an empty log too: the marker is written without
  any aggregate row.
- **A live commit racing a rebuild**: the rebuild deletes and re-creates the
  checkpoint rows. If the rebuild commits first, the live compare-and-set
  either fails (retry, usually a duplicate) or, when the rebuild stopped
  before the live event, succeeds on top of the rebuilt rows, which is
  correct. Events appended by other instances after the rebuild's read are
  picked up by the catch-up pass that follows it, or by the gap rule.
- **Rolling deploy with two projector versions**: the older instance gets
  `VersionAhead` on aggregates the newer one rebuilt, and writes nothing
  there; its `sync_all` reports the projection as a `VersionAhead` failure and
  leaves it untouched. In-process, `process_live` skips that event with a
  warning and the command succeeds; it is applied by the next periodic
  catch-up pass of an up-to-date instance, the aggregate's next event, or the
  next start of an up-to-date instance, whichever comes first. Under Benthos
  the endpoint returns 500, which the projection output retries (`backoff_on`)
  and then dead-letters; the same rule applies.
- **Rollback (`V+1` back to `V`)**: no instance at `V+1` is left to own the
  projection, so it would stay frozen at `V+1` rows with every live event
  skipped. Recovery is the operator switch `ARC_PROJECTIONS_REBUILD=<name>`
  (or `all`) for one start, or the equivalent `DELETE FROM
  projection_checkpoints WHERE projection = '<name>'` and a restart (no marker
  → rebuild at `V`).
- **Several aggregate registrations**: each engine syncs only its own
  projections, and a projection's name is its checkpoint identity, so a name
  registered in two engines would share one marker and one set of
  checkpoints: one engine's rebuild would count as built for the other, whose
  events would then never be replayed. `serve` refuses it at startup, before
  any connection (`InvalidInput` naming the projection and both aggregates),
  for `register_projector(s)` and supplied stacks alike, even when name, view
  and version match (closing open question 2). `arc-ffi`'s `CoreRegistry`
  applies the same rule per `CoreKey` with the same check
  (`arc_core::projection::find_shared_projection_name`): `open` records the
  projection names of each ready core and fails a core of another aggregate
  that runs one of them (or runs one twice) with
  `FfiError::ProjectionNameConflict`, before the core is handed out. Its
  names are only known once the host's initializer returns the stack, so a
  `sync_all()` the initializer already ran is not prevented; `docs/ffi.md`
  tells hosts to rename and force one rebuild then.
- **Periodic catch-up**: `catch_up_all` follows the catch-up rules above, so
  it is safe beside live writes, Benthos deliveries, other instances' passes
  and another instance's startup reset (criterion 25 applies to it too).
- **Startup order**: `sync_all` runs first, in both bus modes, then the bus
  is built (and, in-process, the engine subscribed), before the HTTP server
  starts. No command runs before the server starts, so the in-process engine
  misses nothing by subscribing after the sync.
- **Benthos deliveries during a NATS-mode sync** are safe: each delivery's
  `process` is a checkpoint compare-and-set against the same rows, a reset
  cannot run twice (`UnlessBuilt`), and a delivery committed before a reset
  whose read missed it is caught up by the catch-up pass that follows the
  reset (or, for a later event, by the gap rule).

### 8. `serve.rs` and adapters

`build_aggregate_runtime` calls `sync_all()` in place of `rebuild_all()`, in
both bus modes, before it builds the event bus:

- `Ok(report)`: one info line with `rebuilt` and `caught_up_events`, and one
  error line per `SyncFailure` (projection, aggregate, error). Startup goes on.
- It calls `sync_all_with(forced)` with `ARC_PROJECTIONS_REBUILD`, read once
  when `serve` starts, before any connection. A name that matches no
  projection of any registration returns `InvalidInput` and startup fails,
  listing the registered names. A supplied stack's projections selected by
  the switch are rebuilt with `rebuild_projection` before serving; its normal
  sync stays caller-owned.
- `Err(error)`: return `io::Error` and startup fails.

Before any connection, `serve` also checks that no projection name is
registered by two aggregate registrations (or twice by one), and reads
`ARC_PROJECTIONS_CATCH_UP_SECS` (unset: 60; `0`: off; anything else that is
not a whole number of seconds fails startup).

After the sync, in both bus modes and for supplied stacks too, `serve` starts
one background loop per aggregate registration that calls `catch_up_all()`
every `ARC_PROJECTIONS_CATCH_UP_SECS`, first one interval after startup. Its
passes run one after another (`MissedTickBehavior::Delay`), so they never
overlap; an `Err` or a panic (caught with `catch_unwind`) is logged at
`error` and the next pass runs; failures in the report are logged at `warn`,
and applied events at `info`. `run` holds the loops' handles and drops them
(aborting the loops) when the HTTP server stops; an interrupted pass has
committed only whole aggregates.

The default of 60 s was chosen from the query plans of the pass's only
read, `stream_for_projection(H, AfterCheckpoints)`, on a seeded log (2,000,000
events, 100,000 of the projection's two handled types over 10,000
aggregates, all checkpointed, nothing pending): SQLite `SEARCH events USING
INDEX idx_events_type (event_type=?)` with a primary-key probe of
`projection_checkpoints` per row, about 60 ms; PostgreSQL a bitmap index scan
on `idx_events_type` hash-joined to the checkpoints, about 21 ms. Both are
index-backed and grow with the projection's handled events, not with the
log; no new index was needed. (When the handled types are about half the
log, both planners choose a sequential scan instead, which is then cheaper;
200,000 events took about 55-130 ms on SQLite and 50 ms on PostgreSQL.)
Operators with very large projections raise the interval or set `0`.

On SQLite that read is split by `events.id` range (see Implementation
notes), because in rollback-journal mode a running SELECT holds the shared
lock and every commit waits for it: `FileGate` gives running readers only
`DRAIN_GRACE` (20 ms), then the commit waits in SQLite's busy handler (up to
`BUSY_TIMEOUT_MS`, 5 s, then `database is locked`). Measured on a
1,000,000-event log with every event handled and nothing pending, a pass took
about 0.38 s either way; commits made while passes ran back to back waited
p50 349 ms (max 350 ms) with the single statement and p50 1.9 ms (max 39 ms)
with ranges of 10,000 ids.

Under `EVENT_BUS=nats` the same sync applies projector version bumps and
catches up events Benthos dead-lettered; it runs before the NATS connection,
so a missing table fails startup with the migration message in both modes
(owner decision, closing open question 1). The supplied-stack path stays
caller-owned; the docs tell callers to use `sync_all()`.

### 9. Startup failure behavior

Today any rebuild error is logged and startup continues, possibly with an
empty table. The new rule:

- **Fatal** (`sync_all` returns `Err`, `serve` exits non-zero): duplicate
  projection names (in one engine, or across aggregate registrations), a
  missing `projection_checkpoints` table, a failed
  `checkpoint_versions` / `stream_for_projection` read, a failed
  `Projector::init`, an unknown name in `ARC_PROJECTIONS_REBUILD`, an invalid
  `ARC_PROJECTIONS_CATCH_UP_SECS`, or a failed forced rebuild. Then the database or
  schema is unusable: with no table, every live event would fail too, and the
  app would serve a read model that never updates.
- **Not fatal** (logged in `SyncReport.failures`): a projector error or
  repeated conflict for one projection or aggregate. Nothing partial is ever
  committed, so the read model is still a consistent earlier state, never
  empty. Refusing to start because of one bad event would turn one projector
  bug into a full outage; the failed aggregate is retried by the gap rule on
  its next event, by the next periodic catch-up pass and by the next start.
  While serving, a failing pass (`Err`, panic) is never fatal either: it is
  logged and the next pass runs.

## Rejected alternatives

- **`events.id` as a global position**: ids are not commit order under
  concurrent Postgres writers, and the owner ruled it out.
- **A held database transaction per projection**: breaks the SQLite
  `FileGate` rule and blocks appends for a whole replay.
- **Checkpointing unhandled event types**: one row per projection for every
  aggregate it never reads; neither live path delivers those events anyway.
- **Rebuild into a shadow table and swap**: needs DDL per projection and
  backend; one transaction already hides the rebuild from readers. Kept as a
  follow-up if large rebuilds hold the SQLite lock too long.

## Backward compatibility

Every new trait method has a default, so custom `EventStore`,
`ReadModelStore` and `Projection` implementations compile unchanged and keep
today's behavior (full replay at sync, no checkpoints). Breaking for callers:
new `ReadModelError` and `ProjectionError` variants (exhaustive matches), and
`rebuild_all` now also writes checkpoints. Existing SQLite apps must add one
migration. Per ADR 0002 this goes into the next minor release.

## Consequences

### Positive

- A restart with no new events reads no events into the engine and writes
  nothing to the read model.
- No reader ever sees an empty or half-built read model; a failed rebuild
  leaves the previous state.
- Events lost by a failing in-process handler or a dead-lettered Benthos
  delivery are repaired by the next event of the aggregate or the next start.
- Benthos redeliveries are skipped by sequence, not only by the 5-minute
  dedupe window.

### Costs and risks

- A large rebuild holds its staged ops in memory and holds the SQLite write
  lock for the whole flush. Other processes wait up to their 5-second busy
  timeout and then fail. Same memory as today; the lock is new. Mitigation if
  it shows up: the shadow-table follow-up.
- An aggregate that mixes handled and unhandled event types costs one
  `load_stream_from` read per live handled event after an unhandled one.
- One more table, and one more upgrade step for existing SQLite apps.
- The event store reads a table the read-model store owns (section 4).

## Implementation checklist (engineer, in order)

1. `arc-core/src/read_model_store.rs`: types, error variants, trait defaults,
   `ReadModelTransaction` with overlay, InMemory checkpoints and
   `commit_batch`; unit tests.
2. `arc-core/src/event_store.rs`: `ProjectionRead`, default
   `stream_for_projection`.
3. `arc-core/src/projection.rs`: `Projector::version`, `Projection` additions,
   `ProjectionUnit`, `SyncReport`/`SyncFailure`, `VersionAhead`, `sync_all`,
   atomic `rebuild_*`, checkpoint-aware `process`.
4. `arc-es-sqlite`: migration (repo), `commit_batch`, `checkpoint`,
   `checkpoint_versions`, `stream_for_projection` with integrity.
5. `arc-es-postgres`: `PROJECTION_CHECKPOINTS_SCHEMA` in
   `PostgresReadModelStore::initialize_schema` under an advisory lock, the
   same four methods, `stream_for_projection`.
6. `arc-cli` templates: both `arc_base` migrations (web, Android).
7. `arc-web/src/commands/serve.rs`: `sync_all`, report logging, fatal `Err`.
8. Existing tests that call `rebuild_all` at startup (`arc-stack/tests/assembly.rs`,
   `arc-web/tests/shared_stack.rs`, `arc-ffi/tests/sqlite.rs`): switch to
   `sync_all` where they model startup.
9. Docs listed below; CHANGELOG.

## Docs that must change

- `docs/upgrading.md`: the SQLite migration (folder name and SQL), automatic
  Postgres table, one-time rebuild, `Projector::version`, `sync_all`.
- `CHANGELOG.md` (Unreleased): Added (checkpoints, `sync_all`,
  `Projector::version`, `stream_for_projection`, `commit_batch`); Changed and
  **Breaking** (new error variants, startup behavior, `rebuild_all` writes
  checkpoints); Operations (migration step).
- `crates/arc-core/ARCHITECTURE.md`, `crates/arc-core/README.md`,
  `crates/arc-core/DX_GUIDELINES.md`: projection lifecycle, checkpoints,
  versioning, transactions, the custom-`Projection` fallback.
- `docs/command-bus.md`, `docs/ffi.md`: call `sync_all()` at startup instead
  of `rebuild_all()`.
- `docs/event-handlers.md`: duplicate, gap and version rules of the projection
  endpoint, and the HTTP status for each.
- `docs/postgres-setup.md`: `projection_checkpoints` among the tables created
  at startup.
- `docs/troubleshooting.md`: the missing-table startup error and
  `VersionAhead`.
- `docs/_sidebar.md`: link to this ADR.
- Every other hit of `git grep -n -i rebuil -- docs crates/*/README.md
  crates/arc-core/*.md AGENTS.md` (`workflows.md`, `project-structure.md`,
  `packages.md`, `firebrik-environment.md`, ADR 0003's rollout note): review,
  and correct where it says projections are rebuilt at every start.
- `progress.md`: status line.

## Acceptance criteria (QA)

Each criterion runs on InMemory, SQLite and live Postgres unless it names a
backend. "Apply count" means a counting test projector.

1. Schema: the SQLite migration creates `projection_checkpoints` with the
   primary key above and its `down.sql` drops it; both `arc_base` templates
   contain the DDL; `PostgresReadModelStore::initialize_schema` creates it,
   runs twice without error, and runs from two tasks at once without error.
2. First sync with events and no checkpoints rebuilds every checkpointed
   projection: one row per (projection, aggregate with at least one handled
   event), `last_sequence` = that aggregate's highest handled sequence,
   `version` = projector version; `SyncReport.rebuilt` names it.
3. A second sync with no new events: apply count 0, no read-model write, and
   on SQLite and Postgres `stream_for_projection(.., AfterCheckpoints)` returns
   no events.
4. Events appended straight to the event store (bypassing the bus) are
   applied by the next sync exactly once each; events already checkpointed are
   not applied again; checkpoints advance.
5. Changing `Projector::version` causes exactly one rebuild, and the sync
   after it does not rebuild. Mixed versions in the table also cause one.
6. A rebuild is atomic: a reader on another connection sees the old rows,
   never an empty or partial table, while a projector is blocked mid-replay; a
   projector error mid-rebuild leaves the old rows and old checkpoints
   unchanged.
7. The live path is atomic: a projector that stages an upsert and then fails
   leaves both the row and the checkpoint unchanged.
8. In-process, each processed event advances the checkpoint to its sequence;
   processing it again returns `Ok` and leaves the apply count unchanged.
9. Gap, in-process: with the checkpoint at 2, processing sequence 5 first
   applies the handled events 3 and 4 from the event store, skips an
   unhandled one among them, then applies 5; the checkpoint becomes 5.
10. Benthos path (`/internal/projections/users/handle`): a delivery advances
    the checkpoint; a redelivery returns 204 and is not applied; a gap is
    filled as in 9; a mismatched or missing event returns 400 and changes no
    checkpoint.
11. Event types a projection does not handle create no checkpoint rows and
    move no checkpoint, on both paths and in sync.
12. Two engines on separate store instances over one SQLite file, and over
    one Postgres database, process the same event at once: both return `Ok`,
    the checkpoint equals the sequence, and a projector that increments a
    counter row shows the event counted once.
13. Two engines run `sync_all` at once on a database that needs a rebuild:
    both return `Ok`, the final rows and checkpoints equal one rebuild, and at
    most one report lists the projection as rebuilt.
14. A checkpoint row with a higher version than the projector makes `process`
    return `VersionAhead` (Benthos: HTTP 500) and write nothing; in sync it
    is reported as a failure.
15. The live path keeps an existing row's older version, and the next sync
    rebuilds that projection.
16. Startup failures: a projector that fails on one aggregate during catch-up
    gives `Ok(report)` naming that aggregate, the other aggregates are caught
    up, and `arc serve` keeps running; a SQLite database without the table
    makes `arc serve` exit non-zero with a message naming the migration;
    duplicate projection names in one engine give `Err` before any write.
17. InMemory: checkpoints work within one process; a new store instance
    triggers a full rebuild.
18. A non-checkpointed custom `Projection` (like the `ApplyCounter` in
    `arc-es-postgres`) is cleared and replayed by `sync_all` and handled by
    `process` exactly as before; no checkpoint rows are written for it.
19. `arc serve` calls `sync_all` (log line with the report) and never
    `rebuild_all`, with the in-process bus and with `EVENT_BUS=nats`; under
    NATS the sync runs before the bus connects, so a missing table exits with
    the migration message and an event Benthos never delivered is caught up
    at the next start.
20. `rebuild_all` and `rebuild_projection` always rebuild, atomically, and
    write checkpoints at the current version.
21. With `EVENT_INTEGRITY_KEY` set, catch-up of a partial stream verifies
    signatures; a tampered event past a checkpoint makes `sync_all` return
    `Err` (SQLite and Postgres), including a handled event retyped to a type
    the projection does not read.
24. Built state comes from the marker: a failed first rebuild followed by one
    live event still rebuilds at the next sync; a projection with no handled
    events is rebuilt once, not at every sync, and two engines syncing it at
    once report at most one rebuild.
25. Catch-up whose checkpoint was lowered by a concurrent reset after its
    read applies the events in between instead of skipping them, and a read
    with a hole in the middle of an aggregate's events (ranges filtered
    against different checkpoints) still applies every handled event and ends
    at the highest one.
26. Rollback: with the marker and rows at `V+1`, a version-`V` engine's
    in-process path (`process_live`, `ProjectionEngineHandler`) returns `Ok`,
    logs a warning and writes nothing, and a command through `CommandBus`
    succeeds; `process` and the Benthos endpoint still refuse it (HTTP 500).
    `sync_all_with` selecting the projection rebuilds it at `V` with no
    failures, after which `process` succeeds; an unknown name in
    `ARC_PROJECTIONS_REBUILD` fails `serve` before any connection.
27. With the marker at `V+1`, a version-`V` engine processing the first event
    of a new aggregate writes no row and no checkpoint.
28. Every store refuses at append an event with an empty or whitespace-only
    `aggregate_type` or `aggregate_id` (the marker's key).
29. Periodic catch-up: an event a version-`V` engine skipped under a
    `V+1` marker (an existing aggregate and a new one) is applied by the
    `V+1` engine's `catch_up_all` without a restart and without a rebuild;
    the `V` engine's pass reports `VersionAhead` and writes nothing. In
    `serve`, the loop applies it within one interval; a failing pass is
    logged at `error` and the next pass runs; `0` starts no loop, an invalid
    value fails startup; dropping the handle stops the loop.
30. `serve` fails before any connection when two aggregate registrations
    (plain or supplied stack), or one registration twice, register a
    projection of the same name, naming the projection and the aggregates.
31. `Projector::init` runs once per engine before the projection's first
    sync, catch-up, rebuild or processed event; a failing `init` returns
    `InitFailed` before anything is applied and is retried by the next call.
22. `ReadModelTransaction`: `get`, `find_by` and `list` reflect staged
    upserts, deletes, tombstones and truncates; `collection` returns
    `Unsupported`; dropping it writes nothing; `begin` on a store without
    checkpoint support returns `Unsupported`.
23. `make test`, `make lint` and coverage pass with the Postgres service, and
    the docs listed above are updated.

## Acceptance evidence

Scenarios named below live in `crates/arc-core/tests/support/checkpoint_scenarios.rs`
and run on InMemory (`crates/arc-core/tests/projection_checkpoints.rs`), SQLite
(`crates/arc-es-sqlite/tests/projection_checkpoints.rs`) and live Postgres
(`crates/arc-es-postgres/tests/projection_checkpoints.rs`, needs
`ARC_POSTGRES_TEST_DATABASE_URL`). Startup tests are in
`crates/arc-web/tests/startup_projection_sync.rs`; the HTTP endpoint test is
`crates/arc-app/tests/projection_checkpoints_http.rs`.

| # | Test |
|---|------|
| 1 | `arc` (`crates/arc-app/tests/projection_checkpoint_migrations.rs`, workspace-only because it reads the repository migration and templates): `the_migration_and_both_arc_base_templates_create_the_table_and_the_down_migration_drops_it`; SQLite: `the_schema_fixture_defines_the_checkpoint_primary_key_and_a_missing_table_is_named`; Postgres: `initialize_schema_creates_the_checkpoint_table_and_is_idempotent_and_race_free` |
| 2, 3 | `restart_keeps_and_does_not_replay_checkpointed_read_models`, `an_empty_projection_is_built_once` |
| 4 | `catch_up_applies_only_events_past_each_checkpoint` |
| 5 | `version_bump_rebuilds_exactly_once`, `mixed_checkpoint_versions_rebuild_once` |
| 6 | `rebuild_is_atomic_for_concurrent_readers`, `failed_rebuild_keeps_old_rows_and_checkpoints` |
| 7 | `live_path_is_atomic_when_a_projector_fails` |
| 8, 9 | `process_skips_duplicates_and_fills_gaps` |
| 10 | `benthos_delivery_advances_checkpoints_and_rejects_bad_events`; HTTP: `deliveries_advance_checkpoints_and_redeliveries_are_204_without_reapplying`, `a_sequence_gap_delivered_to_the_endpoint_is_filled` |
| 11 | `unhandled_events_create_and_move_no_checkpoint`, and aggregate `d` in the restart scenario |
| 12 | `two_engines_process_the_same_event_once` |
| 13 | `two_engines_sync_a_pending_rebuild_once`, `an_empty_projection_is_built_once` |
| 14 | `a_checkpoint_from_a_newer_projector_is_refused` (process, Benthos 500), `sync_reports_a_newer_checkpoint_version_as_a_failure` (sync: one projection-level failure, no rebuild, no catch-up, rows and checkpoints unchanged; the backend refuses an `UnlessBuilt` reset over a newer row), unit `a_startup_reset_never_holds_over_a_newer_version` |
| 15 | `live_path_keeps_the_older_version_and_the_next_sync_rebuilds` |
| 16 | `failing_aggregate_mid_batch_leaves_it_unchanged_and_others_catch_up`, `duplicate_projection_names_fail_before_any_write`, `serve_keeps_running_when_one_aggregate_cannot_be_projected`, `serve_exits_with_the_missing_migration_named_when_the_checkpoint_table_is_absent` |
| 17 | `a_new_in_memory_store_instance_rebuilds_everything` |
| 18 | `non_checkpointed_projections_are_cleared_and_replayed` |
| 19 | `serve_catches_up_from_checkpoints_and_never_rebuilds_existing_read_models`; NATS: `serve_syncs_projections_at_startup_with_the_nats_bus`, `serve_with_the_nats_bus_exits_with_the_missing_migration_named` (an unreachable `NATS_URL`, so no `nats-server` is needed: the sync runs before the bus connects) |
| 20 | `rebuild_all_and_rebuild_projection_always_rebuild`, `failed_rebuild_keeps_old_rows_and_checkpoints` |
| 21 | `a_tampered_event_past_a_checkpoint_fails_sync`, `a_handled_event_retyped_past_a_checkpoint_fails_sync` (SQLite and Postgres) |
| 22 | `read_model_transaction_overlays_and_drops_cleanly`, `a_transaction_needs_a_store_with_checkpoint_support` |
| 23 | `make check`, `make lint`, `cargo test --workspace --all-features` |
| 24 | `a_live_write_after_a_failed_first_rebuild_still_rebuilds`, `an_empty_projection_is_built_once`; units `a_startup_reset_never_holds_over_a_newer_version`, `only_a_reset_may_write_the_projection_marker`, `a_reset_writes_the_marker_and_aggregate_reads_ignore_it` |
| 25 | `catch_up_fills_events_below_the_read_when_a_checkpoint_was_lowered` (an event-store double lowers the checkpoint between the read and the catch-up commit), `catch_up_reloads_an_aggregate_whose_read_has_a_hole` (a double leaves events out of the middle of the read; InMemory, SQLite, Postgres); SQLite unit `a_checkpoint_moved_between_pages_skips_no_event_of_the_aggregate` (between ranges the live path advances the checkpoint, then a reset lowers it) |
| 26 | `the_in_process_live_path_skips_an_aggregate_a_newer_projector_owns`, `a_forced_rebuild_recovers_a_rolled_back_projector`; unit `the_in_process_handler_skips_a_newer_projection_with_a_warning` (log captured); arc-web `a_newer_projection_does_not_fail_commands_and_the_switch_rebuilds_it`, `an_unknown_projection_in_the_rebuild_switch_fails_startup`; arc-app `a_delivery_for_a_newer_projection_is_retried_not_acknowledged` |
| 27 | `a_new_aggregate_under_a_newer_marker_is_not_written`, and the arc-app 500 test above (its user has no checkpoint) |
| 28 | `an_event_with_a_blank_stream_identity_is_refused`; unit `test_validate_audit_batch_rejects_a_blank_stream_identity` |
| 29 | `the_catch_up_pass_applies_skipped_events_without_rebuilding` (InMemory, SQLite, Postgres); units `the_catch_up_pass_applies_an_event_an_older_engine_skipped`, `the_catch_up_pass_never_rebuilds_and_retries_failures`; arc-web `the_periodic_catch_up_applies_a_skipped_event_without_a_restart`, `a_failing_catch_up_pass_is_logged_and_the_next_one_runs` (log captured), `the_catch_up_interval_defaults_to_a_minute_and_zero_disables_it`, `a_disabled_catch_up_starts_no_loop`, `a_bad_catch_up_interval_fails_startup_before_any_connection` |
| 30 | arc-web `two_registrations_sharing_a_projection_name_fail_startup` |
| 31 | units `init_runs_once_per_engine_before_the_first_use`, `a_failed_init_fails_the_call_and_is_retried` |

## Implementation notes

Where the implementation had to be more precise than the text above:

- **Integrity of type-filtered reads.** `stream_all`'s partial-stream verifier
  chains each event to the previous event *returned* for its aggregate. A read
  filtered by event type skips sequences, so that chain would compare against
  the wrong predecessor. `stream_for_projection` on SQLite and Postgres uses a
  variant that takes the returned predecessor only when its sequence is
  exactly one less. Otherwise it loads and chain-verifies every stored event
  the read skipped, from the aggregate's floor (its checkpoint's
  `last_sequence` for `AfterCheckpoints`, 0 for `All`) up to the event, so a
  skipped event's own signature is recomputed too. Tampering past a
  checkpoint fails the read, so `sync_all` returns `Err` (criterion 21),
  including a handled event retyped to an unhandled type. A retyped event
  after the aggregate's last handled one is not read until the next handled
  event of that aggregate arrives, and then fails the same way (or the live
  gap rule's `load_stream_from` fails on it).
- **Postgres schema lock.** `PostgresReadModelStore::initialize_schema` runs
  the `users_view` DDL and `PROJECTION_CHECKPOINTS_SCHEMA` in the same
  transaction behind one `pg_advisory_xact_lock`. Locking only the checkpoint
  DDL would leave the concurrent `users_view` `CREATE ... IF NOT EXISTS`
  racing, and criterion 1 runs the whole method from two tasks at once.
- **Overlay row identity.** `ReadModelTransaction` matches rows returned by
  the base store's `find_by`/`list` to staged rows by their `id` field (the
  trait already requires rows to carry their primary key). A base row without
  an `id` cannot be hidden by a staged write of the same key.
- **`advance_checkpoint` twice for one key** keeps the first write's
  `expected` and replaces `next`, so the commit compares against the row as it
  was first read.
- **Sync step 1.** When `stream_all(0)` fails for a non-checkpointed
  projection, that is recorded as a projection-level failure (as the step
  says), not a fatal `Err`; it is read once and shared by all
  non-checkpointed projections.
- **Forced rebuilds.** A `Conflict` from a `rebuild_all`/`rebuild_projection`
  commit (`ResetCondition::Always`) is returned as an error; only the startup
  rebuild treats it as "another engine rebuilt it first".
- **Missing SQLite table.** Both the read-model store and the event store's
  `AfterCheckpoints` read map `no such table: projection_checkpoints` to the
  message that names the migration; `serve` returns it as the startup error.
- **Existing tests.** The arc-ffi fixture that held an external SQLite lock
  only around the projector's `upsert` now holds it until the test releases
  it, because the projector's write is staged and reaches the database at the
  commit, after `apply` returns. The arc-ffi "explicit replay" test keeps
  `rebuild_all` (it asserts a forced replay); the startup-modelling tests in
  arc-stack, arc-web and arc-ffi call `sync_all`. With the marker, the
  arc-stack assembly test syncs once at its first start (before it dispatches)
  instead of only after a live write: rows a live write created without a
  prior build are not a build, so a sync after them alone rebuilds once.

- **Paged SQLite catch-up read.** `SqliteEventStore::stream_for_projection`
  with `AfterCheckpoints` reads `MIN(id)` and `MAX(id)` first, then runs the
  query above once per range `id > lo AND id <= lo + 10_000`
  (`PROJECTION_READ_PAGE`) up to that `MAX(id)`, each statement under its own
  `FileGate` read permit, concatenating the results in id order. Between
  statements no lock is held, so writers commit. A range, not a `LIMIT`: a
  keyset page that matches nothing (the usual case, nothing pending) still
  scans to the end of the table. SQLite plans each range as `SEARCH events
  USING INDEX idx_events_type (event_type=? AND rowid>? AND rowid<?)`, so a
  small projection still reads only its own events. Correctness does not
  depend on ids being commit order or on the checkpoint staying put: the
  engine uses the read only to pick aggregates and loads each one's events
  from its checkpoint in the catch-up transaction (step 4). An event
  committed meanwhile below a range already read is applied then when a
  later event of its aggregate was read, otherwise by the next pass, since
  the checkpoint has not moved past it. The checkpoint join is evaluated per
  range, so one aggregate's rows can be filtered against different
  checkpoints; that leaves holes in the read, never in what is applied. The integrity verifier keeps the last verified event per aggregate
  across ranges, so the skipped-event chain check works when a predecessor
  was read in an earlier range. An empty log still runs one empty statement,
  so a missing table is reported as before. `All` (a rebuild's read, at
  startup or forced) stays one statement: the rebuild has no gap rule, and one
  statement is one snapshot whatever order ids were committed in. Postgres is
  unchanged: under MVCC its read never blocks writers, and ranges would give
  each its own snapshot while its sequence-assigned ids are not commit order,
  so the result would not be identical to the single read.

- **arc-laravel.** `crates/arc-laravel` ships an `EventStore` and an
  `EventBus` on a Laravel for Rust connection, but no `ReadModelStore` and no
  projection engine, so this ADR's schema and engine changes do not apply to
  it and its migration does not create `projection_checkpoints` (the
  read-model store owns that DDL, section 2). Its store refuses blank stream
  identities through `validate_audit_batch`, like the built-in stores. It keeps
  the trait's default `stream_for_projection` (every event, filtered by type in
  memory): an engine reading through it is still correct, because the engine
  re-checks every event against its checkpoint, but each sync or catch-up pass
  reads the whole log. An Arc process sharing the database reads Laravel's
  appends through its own SQL store, so its startup sync and periodic catch-up
  apply them; its in-process bus never sees them, so they reach its read
  models at the next catch-up pass, not at once. Tested in
  `crates/arc-laravel/tests/parity.rs`.

## Open questions (owner)

1. ~~**Should NATS mode also run `sync_all` at startup?**~~ Closed: the
   owner decided yes, in this change. `arc serve` syncs in both bus modes
   (sections 7 and 8, criterion 19).
2. ~~**Projection names across aggregate registrations.**~~ Closed: `serve`
   rejects any projection name registered by two aggregate registrations (or
   twice by one) at startup, even when name, view and version match: two
   engines over one name would share the marker, so one engine's rebuild
   would count as the other's and its events would never be replayed
   (sections 7, 8 and 9).
3. ~~**Follow-up:** a periodic catch-up-only pass in `serve`.~~ Closed:
   `ProjectionEngine::catch_up_all` and the `ARC_PROJECTIONS_CATCH_UP_SECS`
   loop (default 60 s, `0` disables it) in both bus modes (sections 6 to 9).
