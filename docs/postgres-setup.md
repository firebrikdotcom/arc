# Postgres Setup Guide

## Overview

Arc supports **Postgres** as an alternative storage backend. A generated
application is entirely SQLite or entirely PostgreSQL, chosen once with
`arc new --database` ([ADR 0005](architecture-decisions/0005-single-database-backend-per-app.md)).
The backend follows `DATABASE_URL`; `DATABASE_DRIVER` is an optional assertion
that must agree with it.

## Generated applications

```bash
arc new my-app --ui --database postgres
cd my-app
make db-up      # development postgres:16-alpine from compose.yaml, port 5433
make setup
make dev
```

The application pins the backend (`const DATABASE` in `src/main.rs`, arc-web's
`postgres` feature in `Cargo.toml`) and keeps everything in the one database:

| Data | Table | Created by |
|---|---|---|
| Event log, publications, snapshots | `events`, `event_publications`, `snapshots` | arc-web at startup |
| User read model | `users_view` | arc-web at startup and the generated migration |
| Projection checkpoints ([ADR 0006](architecture-decisions/0006-projection-checkpoints.md)) | `projection_checkpoints` | arc-web at startup (`PostgresReadModelStore`) |
| Resource read models | `<name>_view` (`data JSONB`) | `arc generate resource` migration |
| JWT session registry | `jwt_sessions` | arc-web at startup (`PostgresSessionStore`) |
| Identities and roles (with `arc plugin add auth-db`) | `users`, `roles`, `user_roles`, `browser_sessions`, `role_changes` | `DbIdentityPlugin` setup |

No SQLite file is opened. Building needs the libpq client library, because the
generated `migrate` command and `arc-auth-db` use Diesel's `postgres` driver.
`arc plugin add auth-db` (and the `auth-db-session` / `auth-db-jwt` bundles)
enables `arc-auth-db`'s `postgres` feature automatically in a PostgreSQL
application.

The application refuses a `DATABASE_URL` or `DATABASE_DRIVER` that names
SQLite, before connecting. With `EVENT_INTEGRITY_KEY` set, PostgreSQL events
are signed exactly like SQLite events.

## Configuration of the framework repository

To enable Postgres support in the repository app:

1. **Build with the `postgres` feature**:
   ```bash
   cargo build --features postgres
   ```

2. **Configure environment variables**:
   ```env
   DATABASE_DRIVER=postgres
   DATABASE_URL=postgres://user:password@localhost:5432/database_name
   ```

## Schema Initialization

Unlike the SQLite implementation which uses Diesel migrations, the Postgres implementation (`arc-es-postgres`) handles its own schema initialization.

The `initialize_schema()` method is called during application startup (in `build_stores`) and creates the following tables if they do not exist:

- `events`: The append-only event log.
- `snapshots`: The aggregate snapshots table.
- `event_publications`: Legacy durable publication markers; `initialize_schema()` converts any it finds.
- `event_publication_cursors` and `event_publication_acks`: Durable publication, a per-type cursor plus acknowledged ids above it.
- `event_personal_data` and `event_personal_erasures`: only with
  [`ARC_FORGETTABLE_PAYLOADS`](forgettable-payloads.md) on.
- `users_view`: The default projection table for users.
- `projection_checkpoints`: Per projection and aggregate, the projector
  version and the last applied sequence, so startup catches up instead of
  rebuilding ([ADR 0006](architecture-decisions/0006-projection-checkpoints.md)).
  `PostgresReadModelStore::initialize_schema()` creates it (with `users_view`)
  in one transaction behind an advisory lock, so concurrent starts do not race.

`ArcAppBuilder::serve` also creates `jwt_sessions` (the JWT session-revocation
registry) through `PostgresSessionStore::initialize_schema()`.

Processes that start at once run this setup one at a time under an advisory lock. A process that
finds it taken waits with no limit by default, logging a warning every 30 seconds that names the
holding session (pid, `application_name`, state, duration, query); set
`ARC_SCHEMA_LOCK_TIMEOUT_SECS` to fail instead after that many seconds, with the holder in the
error. See [Configuration](configuration.md#schema-setup-lock-wait-postgresql). Every table is
created before the concurrent index builds below (`idx_events_aggregate` when it needs a rebuild,
`idx_events_type_id` when it is missing or INVALID), so a process that starts during a long build
finds all of them and lacks at most an index. arc-laravel's PostgreSQL migration takes the same
lock (see [Laravel for Rust](laravel.md#postgresql)), on a session it first checks; when that fails,
see [Troubleshooting](troubleshooting.md#arc-laravel-cannot-open-a-schema-lock-session).

A server that [starts in standby](server-hooks.md#hand-over-without-stopping-reads) only checks that the
tables and columns are there (`PostgresEventStore::check_schema()`), and runs this setup when it is
activated. To check every write in its own transaction, build the stores with a
[write guard](server-hooks.md#only-one-writer-for-certain).

This "self-healing" schema boundary ensures that the database is always ready for use without requiring manual migration steps during initial setup or testing.

### Locks and index builds during `initialize_schema()`

`PostgresEventStore::initialize_schema()` is safe to run on every start and from
several replicas at once (for example each one running `migrate`):

- Against an up-to-date database it only reads the catalog. It takes no lock on
  `events`, so appends are not blocked, even by a write transaction that is
  already open.
- Calls take turns under a session advisory lock. A call that has to wait polls
  for the lock and logs a warning every 30 seconds, naming the session that
  holds it, until it gets it (or until `ARC_SCHEMA_LOCK_TIMEOUT_SECS` runs out).
- With [`ARC_EVENTS_APPEND_ONLY=true`](append-only-events.md), the last step installs a trigger on
  `events`; `false` and not set leave it as it is. Only a change takes a lock, in attempts of half a
  second more than the server's `deadlock_timeout` (1.5 seconds by default, 10 seconds at most). New
  events wait during an attempt; reads also wait while the trigger is repaired. The app's
  `events append-only off` command removes it, under the same lock.
- The stream index `idx_events_aggregate` must be a valid index on
  `(aggregate_type, aggregate_id, sequence)`. If it is missing, still has the
  `(aggregate_id, sequence)` shape of databases created before 0.6, or is
  INVALID (left by an interrupted concurrent build), it is rebuilt with
  `CREATE INDEX CONCURRENTLY` under the name `idx_events_aggregate_build`, then
  the old index is dropped with `DROP INDEX CONCURRENTLY` and the new one
  renamed. Appends continue during the build. The build has to wait for every
  transaction that is already open in the database, so a long-running or
  idle-in-transaction session delays `migrate` until it ends.
- If a call is cut off during the build (the process killed, a startup deadline
  hit), the server usually still finishes the build and only then ends the
  session and releases the advisory lock, so the next call waits for it. A
  leftover `idx_events_aggregate_build` that is valid and has the right columns
  is reused: the next call only drops the old index and renames it, without
  building again. One that is INVALID or has other columns is dropped and built
  again.
- A database from before 0.6 also still has the unique constraint
  `events_aggregate_id_sequence_key`. The first call replaces it with
  `ALTER TABLE ... DROP CONSTRAINT` / `ADD CONSTRAINT ... UNIQUE`, which takes an
  ACCESS EXCLUSIVE lock on `events` and blocks reads and writes while the new
  unique index builds. Appends keep going during `initialize_schema()` only on
  databases already at 0.6 or later; time that first upgrade on a copy of a
  large database.
- The relay's `idx_events_type_id` on `(aggregate_type, id)` is checked the
  same way: a valid one is left alone; a missing one is built with
  `CREATE INDEX CONCURRENTLY`, and an INVALID one is dropped with
  `DROP INDEX CONCURRENTLY` and built again.
- The other `events` indexes are created with a plain `CREATE INDEX`, and only
  when they are missing. On a large table that has lost one of them, create it
  yourself first with `CREATE INDEX CONCURRENTLY` and the same name.

Up to 0.11.1, every call dropped and recreated `idx_events_aggregate` with a
plain `CREATE INDEX`, which blocked appends until the build finished.

### Event payload representation for origin validation

The Phase 2 PostgreSQL change stores event payloads as `JSON` rather than
`JSONB`. PostgreSQL `JSONB` normalizes JSON values, including numeric
representations; preserving the original serialized number form is needed for
strict comparison of a delivered event with its persisted authoritative event.
This change applies only to the event log's payload column. Projection
read-model documents remain `JSONB`.

Existing schemas are upgraded with an idempotent forward migration. Its guard
resolves the `events` table through the active `search_path` and changes the
payload column only when it is `JSONB`. If the target column is already `JSON`,
the guard skips the `ALTER TABLE`, avoiding an unnecessary exclusive lock; this
does not imply that the full schema initializer is lock-free. On 2026-10-24, the
focused PostgreSQL 16 suite passed 28/28 tests, covering integrity
disabled/enabled, JSON numeric round-trips, a signed legacy JSONB upgrade,
migration idempotency, tamper rejection without projection mutation, and numeric
command → publish → external projection. The suite also uses two schemas and an
`ACCESS SHARE` lock with a 250 ms lock timeout to verify search-path targeting
and that an already-JSON payload avoids redundant DDL. The broader
`bash tests/bounded-reads/run.sh` harness exited 0 with PostgreSQL-enabled Rust
tests, a generated fixture (5/5), and the browser workflow. These are local test
results; they do not establish that the migration has been applied to any
external or deployed database. Historical signatures that no longer validate
after prior JSONB normalization remain invalid and fail closed. They are not
resealed or rewritten to make verification pass.

## Live Testing

To run the Postgres-specific tests against a live database, set the `ARC_POSTGRES_TEST_DATABASE_URL` environment variable:

```bash
ARC_POSTGRES_TEST_DATABASE_URL=postgres://user:password@localhost:5432/test_db cargo test -p arc-es-postgres
```

## Using Docker Compose

The project includes a `docker-compose.yml` with a Postgres service. To start it:

```bash
docker compose up -d postgres
```

By default, it is configured to use port **5433** to avoid conflicts with local Postgres instances. You can adjust this in `docker-compose.yml`.

The default connection URL for local development with Docker is:
`postgres://arc:password@localhost:5433/arc_dev`

## Startup Validation

Use the bundled compose services for a local parity check:

```bash
docker compose up -d postgres nats
ARC_POSTGRES_TEST_DATABASE_URL=postgres://arc:password@127.0.0.1:5433/arc_dev cargo test -p arc-es-postgres
DATABASE_DRIVER=postgres DATABASE_URL=postgres://arc:password@127.0.0.1:5433/arc_dev cargo run -p arc --features postgres -- migrate
```

For app startup checks, build with the `postgres` feature and set a
`postgres://` `DATABASE_URL` (`DATABASE_DRIVER=postgres` is optional and must
agree). The app calls both event-store and read-model
`initialize_schema()` during `build_stores`. Durable event consumption and
routing in distributed mode run in Benthos (Redpanda Connect), not a Rust
process — see
`architecture-decisions/0001-benthos-only-event-routing.md` and
`event-handlers.md`. Benthos must never write directly to the
database; projection writes should go through an Arc-owned handler/service that
uses the configured read-model store. Run the app (or `migrate`) once against
the database before starting the routing layer so the Arc-owned projection path
has the expected schema.

## Production Readiness

- **Optimistic Concurrency**: Postgres implementation uses `UNIQUE(aggregate_id, sequence)` and a version-check query within a transaction to ensure consistency.
- **Idempotent Upserts**: Read-model upserts use `ON CONFLICT (id) DO UPDATE ... WHERE version < EXCLUDED.version` to ensure that replay and out-of-order delivery converge to the correct state.
- **Audit Metadata**: Audit fields (who, when, from where, why) are persisted inline on each event row.
- **Integrity Metadata**: When `EVENT_INTEGRITY_KEY` is configured, signatures and key ids are persisted inline on each event row and verified on load/stream.
- **Upgrading to 0.10.0 with `EVENT_INTEGRITY_KEY` set**: before 0.10.0 the stores built by `arc-stack` (and so every Arc application) ignored `EVENT_INTEGRITY_KEY` on PostgreSQL and wrote unsigned events. From 0.10.0 the key is honoured, so a PostgreSQL deployment that already sets the key over that unsigned history fails appends with `IntegrityError::BrokenAt`. Before upgrading, either unset `EVENT_INTEGRITY_KEY` (keep writing unsigned events) or begin signing on a fresh event log; unsigned history is never resealed.
- **Append-only Events (optional)**: `ARC_EVENTS_APPEND_ONLY=true` makes the database refuse `UPDATE`, `DELETE` and `TRUNCATE` on `events`. The role that installs the trigger needs the `TRIGGER` right on `events`, and must own the table to remove it. No value of the setting removes the trigger: the app's `events append-only off` command does, once. See [Append-only events table](append-only-events.md), also for [an app role that does not own `events`](append-only-events.md#a-role-that-does-not-own-events-postgresql).
- **Forgettable Payloads (optional)**: `ARC_FORGETTABLE_PAYLOADS=true` keeps chosen personal fields in `event_personal_data`. Saving, reading and erasing need [different rights](forgettable-payloads.md#database-rights-postgresql) on it and on `event_personal_erasures`. The server log can hold statement parameters: set `log_parameter_max_length = 0`. See [Forgettable payloads](forgettable-payloads.md#erase-a-person).
- **Access Log (optional)**: `ACCESS_LOG_DRIVER=postgres` saves who read sensitive data in an `access_log` table of this database, shared by every server. Each logged read adds one write and one row, and each server opens up to four more connections. See [Access logging](access-logging.md#save-entries-in-postgres).
- **Write Guard (optional)**: `PostgresEventStore::with_write_guard` runs an application-supplied `WriteGuard` as the first query of every event-store write transaction (appends, publication acknowledgements, snapshot saves, erasures; each is READ COMMITTED whatever `default_transaction_isolation` says), for example a `SELECT ... FOR SHARE` on a writer-epoch row to fence superseded writers. A refusal rolls back and persists nothing; locks the guard takes are held until the write commits. Disabled by default; with a guard, acknowledgements and snapshot saves use an explicit transaction. The guard runs under the connection's own `statement_timeout`/`lock_timeout`. See the `arc-es-postgres` README for the full semantics.
