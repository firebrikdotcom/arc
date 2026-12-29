# Configuration

`make setup` copies `.env.example` to `.env`, generates a local secret, creates the database (SQLite by default), and runs migrations.

## Generated variables

```dotenv
APP_NAME=my-app
APP_ENV=development
APP_URL=127.0.0.1
APP_PORT=8080
DATABASE_DRIVER=sqlite
DATABASE_URL=database/database.sqlite
EVENT_BUS=inprocess
SECRET_KEY=generate-me
JWT_SECRET=generate-me
JWT_EXPIRY_HOURS=24
RUST_LOG=my_app=info,arc_web=info,arc_core=info,arc_es=info,arc_auth=info,actix_web=info
```

`RUST_LOG` shows only the names that it lists, errors included. A name also covers longer ones:
`arc_es` is `arc_es_sqlite` and `arc_es_postgres`, and `arc_auth` is every `arc-auth-*` crate. Keep
the Arc names at `warn` or lower, or Arc's warnings do not appear. Without `RUST_LOG`, everything is
logged at `info`.

The `generate-me` placeholders appear only in `.env.example`; `make setup` replaces them in `.env`.

An application created with `arc new <name> --database postgres` writes instead:

```dotenv
DATABASE_DRIVER=postgres
DATABASE_URL=postgres://arc:arc@127.0.0.1:5433/my_app
```

## Database selection

The backend is chosen once, by `arc new --database sqlite|postgres` (default `sqlite`), and baked
into the application: `src/main.rs` declares `const DATABASE: DatabaseDriver` and passes it to
`ArcApp::builder().database(DATABASE)`, and a PostgreSQL application enables arc-web's `postgres`
feature in `Cargo.toml`. At runtime one shared resolver
(`arc_web::helpers::config::DatabaseConfig`) decides, in this order:

1. `DATABASE_URL` decides the backend: `postgres://` or `postgresql://` (any case) is PostgreSQL; a
   path, `:memory:` or a `file:` URL is SQLite; any other `scheme://` (including `sqlite://`) is an error.
2. `DATABASE_DRIVER` is optional. When set and non-empty it must be `sqlite`, `postgres`,
   `postgresql` or `pg`, and must name the same backend as the URL.
3. With `DATABASE_URL` unset, SQLite's `database/database.sqlite` is used, unless the driver says
   PostgreSQL or the application was created with `--database postgres`; PostgreSQL is never
   inferred from nothing.
4. The backend must equal the one the application was created with.
5. A PostgreSQL URL in a binary built without arc-web's `postgres` feature is an error.

Every disagreement stops `setup`, `migrate` and `serve` (and `arc console`) with a non-zero exit
before any connection, migration or listener is opened, for example:

```text
DATABASE_DRIVER=postgres does not match DATABASE_URL, which names a sqlite database; set both to the same backend
this application was created with --database postgres, but DATABASE_URL names a sqlite database
```

See [Troubleshooting](troubleshooting.md#database-backend-errors) for every message and
[ADR 0005](architecture-decisions/0005-single-database-backend-per-app.md) for the decision.

A PostgreSQL application keeps everything in that one database, including the JWT
session-revocation registry (`jwt_sessions`). `SESSION_DATABASE_URL` and the separate
`database/sessions.sqlite` it used to default to have been removed. The optional [access
log](#access-log) can use the same database (`ACCESS_LOG_DRIVER=postgres`); a PostgreSQL application
that chooses the SQLite journal instead logs a startup warning.

## Retrying busy databases

A command that failed because the database was busy (SQLite "database is
locked", or a PostgreSQL serialization failure, deadlock or lock timeout) is run
again automatically. These optional variables tune it; an invalid value stops
startup. See [Command Bus](command-bus.md#retrying-transient-database-errors).

```dotenv
# Retries after the first attempt (0..=20); 0 turns retrying off.
ARC_BUSY_RETRY_ATTEMPTS=5
# Longest pause between attempts, in milliseconds (10..=10000).
ARC_BUSY_RETRY_MAX_MS=500
# No retry starts after this many milliseconds from the first attempt (1..=600000);
# the last attempt can add up to the database's busy or lock timeout.
ARC_BUSY_RETRY_BUDGET_MS=15000
```

Sizing under heavy write load or a slow disk (Laravel for Rust, SQLite):

- The connection's `busy_timeout` (5000 ms by default; keep it at or above that) is how long
  **one attempt** waits for another writer's lock. `ARC_BUSY_RETRY_BUDGET_MS` bounds the
  **whole** operation, so the worst case is about the budget plus one busy wait (20 s with the
  defaults). The budget only stops new retries; it cannot cut an attempt short.
- When fsyncs stall for longer than that (a saturated disk), writers queue behind one stalled
  commit: raise the budget (and the busy timeout) to match the longest stall you accept, or
  shed load. More retries alone only add waiting writers.
- A command or transaction may run more than once: `handle` and the closures given to
  `arc_laravel::transaction` must keep side effects other than database writes out, or put them
  in after-commit work and listeners.
- Inside your own transaction use `arc_laravel::transaction`, which retries the whole
  transaction; `LaravelCommandBus::dispatch` alone cannot (see
  [Laravel for Rust](laravel.md#one-transaction-retried-arc_laraveltransaction)).

## Schema setup lock wait (PostgreSQL)

On PostgreSQL, processes that start at the same time set up the event store schema one at a
time, under an advisory lock. The same lock and the same `ARC_SCHEMA_LOCK_TIMEOUT_SECS` cover
`arc_es_postgres`'s `initialize_schema` and the `migrate` of an [arc-laravel](laravel.md)
application (which reads it from the environment or the application's `.env`). A process that finds the lock taken waits, by default with no
limit: building `idx_events_type_id` on a large `events` table can take minutes, and a holder that
dies releases the lock with its session. Every 30 seconds it logs a warning naming the session
that holds the lock: its pid, `application_name`, state and for how long, its open transaction
and a truncated query.

```dotenv
# Longest wait for another process's schema setup, in whole seconds; past it, setup fails
# with an error naming the holder. Unset, empty or 0 waits with no limit (the default).
ARC_SCHEMA_LOCK_TIMEOUT_SECS=300
```

A value that is not a whole number of seconds stops setup before it takes the lock (an
arc-laravel application refuses to boot). To unblock a
stuck start, let the named session finish, or end it with `SELECT pg_terminate_backend(<pid>)`.
See [Postgres Setup](postgres-setup.md#schema-initialization). An arc-laravel application can also
fail before it waits, when it finds no session on the server it writes to: see
[Troubleshooting](troubleshooting.md#arc-laravel-cannot-open-a-schema-lock-session).

## Authentication configuration

Authentication plugins add these optional settings:

```dotenv
SESSION_IDLE_TIMEOUT_SECS=900
SESSION_SAME_SITE=Lax
JWT_EXPIRY_HOURS=24
```

Fresh interactive setup prompts for the first administrator. Noninteractive setup must provide
`ARC_SETUP_ADMIN_NAME`, `ARC_SETUP_ADMIN_EMAIL`, and `ARC_SETUP_ADMIN_PASSWORD`; these one-shot
values are not persisted to `.env`. See [Authentication Plugins](auth-plugins.md).

## Force a projection rebuild

`ARC_PROJECTIONS_REBUILD` is an operator switch, not a generated variable. Set it to a
comma-separated list of projection names (`Projector::name()`), or to `all`, and `arc serve`
rebuilds those projections at startup in both bus modes, whatever their checkpoints say: each in
one transaction, replacing every row and checkpoint (also ones a newer projector version wrote)
and writing the marker at the running version. Then the usual catch-up runs.

```bash
ARC_PROJECTIONS_REBUILD=UserProjector,OrderList make serve
```

Use it to recover after rolling a projector back to an older `Projector::version()`
([Troubleshooting](troubleshooting.md#a-projection-reports-versionahead)). A name that matches no
registered projection fails startup with the list of registered names. A failing forced rebuild
also fails startup. Every start rebuilds again while the variable is set, so remove it after one
successful start. Stacks registered with `register_aggregate_with_stack` get the same forced
rebuild through `rebuild_projection`.

## Periodic projection catch-up

While it serves, `arc serve` runs a catch-up pass for every registered projection every
`ARC_PROJECTIONS_CATCH_UP_SECS` seconds (default `60`), in both bus modes and for supplied stacks
too. It applies events that are stored past their aggregate's checkpoint but were never applied:
an event an older instance skipped during a rolling deploy (`VersionAhead`), or a Benthos
delivery that was dead-lettered. Without it such an event waits for its aggregate's next event or
the next start.

```dotenv
ARC_PROJECTIONS_CATCH_UP_SECS=60   # 0 disables the periodic pass
```

A pass only catches up: it never resets or rebuilds a projection (a `Projector::version()` bump
is still rebuilt at the next start), each aggregate commits its rows and checkpoint together with
the same compare-and-set as the live path, and a projection owned by a newer projector version is
left alone. Passes of one aggregate registration run one after another, never overlapping; an
error or a panic in a pass is logged and the next pass runs; the loop stops with the server.
Custom projections without checkpoints are skipped. A pass with nothing pending reads the
projection's handled event types through the `event_type` index joined to its checkpoints, so its
cost grows with that projection's events, not with the whole log (about 20 ms on PostgreSQL and
60 ms on SQLite for 100,000 handled events in a 2,000,000-event log). Raise the interval or set
`0` for very large logs. A value that is not a whole number of seconds fails startup.

On SQLite in rollback-journal mode (Arc's default; a file that an
[arc-laravel](laravel.md#shared-file-with-arc-es-sqlite) application also opens is normally in WAL
mode, where reads don't hold up commits) a running read holds the database file and
commits wait for it, so the pass reads in short statements of 10,000 event ids each and commands
commit between them: on a 1,000,000-event log a pass takes about 0.4 s, and commits made during it
wait a few milliseconds instead of up to the whole pass. The pass still costs that read time and
adds a short wait to the commits that overlap it, so raise `ARC_PROJECTIONS_CATCH_UP_SECS` when
the log is large enough that a pass takes a noticeable share of the interval. PostgreSQL reads
never block writers.

## Sign the actor

Off by default. Event signatures normally do not cover who did it. Read the
[limits and the upgrade order](integrity-chain.md#sign-the-actor) before you turn this on: a signed
`actor_id` can never be changed or anonymized, and older Arc versions reject the new signatures.

| Variable | Default | Meaning |
|---|---|---|
| `EVENT_INTEGRITY_KEY` | none | Secret of at least 32 bytes. Signs new events and verifies events when they are read |
| `EVENT_INTEGRITY_KEY_ID` | `default` | Saved with each signature |
| `EVENT_INTEGRITY_SIGN_ACTOR` | `false` | `true` makes new signatures also cover `actor_id` |

Another value than `true`, `false`, `1` or `0`, or `true` without a key, stops startup.

## Append-only events table

Off by default. Makes the database refuse to change or delete a saved event. See
[Append-only events table](append-only-events.md) for the limits and for
[changing events on purpose](append-only-events.md#change-events-on-purpose).

| Variable | Default | Meaning |
|---|---|---|
| `ARC_EVENTS_APPEND_ONLY` | not set | `true` installs a trigger at start that refuses `UPDATE` and `DELETE` on `events` (and `TRUNCATE` on PostgreSQL); `false` and not set or empty never remove it (they only log that it is on); remove it once with the app's `events append-only off` command |

No value removes it: `false` and not set leave the trigger in place and log that it is on. Remove it
once with the app's `events append-only off` command ([Turn it off](append-only-events.md#turn-it-off)).
Another value than `true`, `false`, `1` or `0` stops startup.

## Forgettable payloads

Off by default. Keeps the payload fields that an aggregate chooses in a separate table, so that a
person's data can be erased. See [Forgettable payloads](forgettable-payloads.md) for how to choose
fields, the steps to erase a person, and the limits.

| Variable | Default | Meaning |
|---|---|---|
| `ARC_FORGETTABLE_PAYLOADS` | `false` | `true` accepts events with forgettable fields, saved in `event_personal_data` and `event_personal_erasures` (SQLite: from the migration `create_forgettable_payloads`, checked at start; PostgreSQL: created at start); `false` refuses such events, and still reads and erases stored fields |

Give every process of the application the same value. Another value than `true`, `false`, `1` or `0`
stops startup.

## Access log

Records who read sensitive data, in the handlers that call the logger. Off by default. See
[Access logging](access-logging.md) for the limits and for searching the entries.

| Variable | Default | Meaning |
|---|---|---|
| `ACCESS_LOG_DRIVER` | `noop` | `noop` saves nothing; `sqlite` uses a file on each server; `postgres` uses one table in the `DATABASE_URL` database, shared by every server |
| `ACCESS_LOG_REQUIRED` | `false` | `true` refuses to start with `noop` |
| `ACCESS_LOG_SQLITE_PATH` | none | The file; required for `sqlite` |
| `ACCESS_LOG_BUSY_TIMEOUT_MS` | `1000` | Longest wait for the database, 1 to 30000 |
| `ACCESS_LOG_INCLUDE_SOURCE_IP` | `false` | Save the reader's IP address |
| `ACCESS_LOG_INCLUDE_USER_AGENT` | `false` | Save the reader's User-Agent |

An invalid value, or a `sqlite` or `postgres` log that cannot be opened, stops startup.

## Block changes to your own roles

| Variable | Default | Meaning |
|---|---|---|
| `AUTH_BLOCK_OWN_ROLE_CHANGE` | `false` | `true` refuses an administrator's change to their own roles (with `arc-auth-db`); a value other than `true`, `false`, `1`, `0` or empty stops the start |

With `DbIdentityPlugin`, an invalid value stops the start. A `DbIdentityStore` used without the
plugin refuses changes to one's own roles and logs an error. See
[Stop administrators from changing their own roles](auth-plugins.md#stop-administrators-from-changing-their-own-roles).

## Projection names

A projection's name (`Projector::name()`) is its checkpoint identity. `arc serve` fails at
startup, before any connection, when two aggregate registrations (or one registration twice)
register projectors with the same name, naming the projection and both aggregates; this covers
`register_projector`, `register_projectors` and the engine of `register_aggregate_with_stack`.
Native hosts get the same rule from `arc-ffi`'s `CoreRegistry` (see [FFI](ffi.md)).

## Change the port

```dotenv
APP_PORT=8081
```

Restart with `make dev`.

`ARC_INSTANCE_ID` optionally sets a non-secret `X-Arc-Instance-Id` response header for process
identification; the browser-test launcher supplies a fresh value and verifies it on health checks.
Invalid header values fail startup. Do not use this value as an authentication credential.

Request and login throttles use the socket peer IP, ignoring client-supplied `Forwarded` and
`X-Forwarded-For` headers. Behind a reverse proxy, clients share that proxy's Arc rate-limit bucket;
configure per-client limits at the trusted edge if needed.

## Change the bind address

For local access from other devices:

```dotenv
APP_URL=0.0.0.0
```

Do not expose a development server publicly.

## Database ownership

The generated application owns:

- `DATABASE_URL` (and the backend it was created with)
- every migration under `migrations/`
- its read-model tables
- its schema evolution

Run pending migrations with:

```bash
make migrate
```

Do not add application-specific migrations to an Arc package.

## Keep secrets local

`.env` is ignored by the generated `.gitignore`. Commit `.env.example`, never `.env`.
