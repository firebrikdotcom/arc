# Troubleshooting

## `arc-web-cli` cannot be found

Update the crates.io index and install:

```bash
cargo install arc-web-cli
```

Confirm:

```bash
arc --version
```

## Port 8080 is busy

Set another port in `.env`:

```dotenv
APP_PORT=8081
```

Then run `make dev`.

## The database is missing

Run:

```bash
make setup
```

or, if `.env` already exists:

```bash
make migrate
```

## Database backend errors

An application is entirely SQLite or entirely PostgreSQL, fixed by `arc new --database`
([Configuration](configuration.md#database-selection)). `setup`, `migrate`, `serve` and
`arc console` check `DATABASE_URL` and `DATABASE_DRIVER` before opening anything and exit non-zero
with one of these messages:

| Message | Fix |
|---|---|
| ``unsupported DATABASE_DRIVER `mysql`; expected sqlite or postgres`` | Set `DATABASE_DRIVER` to `sqlite` or `postgres`, or remove it. |
| ``unsupported DATABASE_URL scheme `mysql`; expected a SQLite path or a postgres:// URL`` | Use a SQLite path or a `postgres://` URL. |
| ``unsupported DATABASE_URL: libpq key-value connection strings (`host=... dbname=...`) are not supported; ...`` | Rewrite the key-value string as a URL, for example `postgres://user:password@host:5432/dbname`. |
| `DATABASE_DRIVER=postgres does not match DATABASE_URL, which names a sqlite database; set both to the same backend` (or the reverse) | Make `DATABASE_DRIVER` agree with `DATABASE_URL`, or remove `DATABASE_DRIVER`. |
| `DATABASE_DRIVER=postgres requires DATABASE_URL` | Set `DATABASE_URL` to the PostgreSQL URL. |
| `this application was created with --database postgres, but DATABASE_URL names a sqlite database` | Point `DATABASE_URL` at PostgreSQL; the application cannot switch backends. |
| `this application was created with --database postgres, but DATABASE_URL is not set` (`setup`, `migrate`, `arc console`) or ``missing DATABASE_URL; run `make setup` first`` (generated `serve`, which checks for the variable before resolving) | Set `DATABASE_URL` in `.env`; `make setup` writes it from `.env.example`. |
| `this application was created with --database sqlite, but DATABASE_URL names a postgres database` | Point `DATABASE_URL` at the SQLite file, or create a new application with `--database postgres`. |
| ``DATABASE_URL is a PostgreSQL URL, but this binary was built without the `postgres` cargo feature; ...`` | Enable arc-web's `postgres` feature, or create the application with `--database postgres`. |

A PostgreSQL application that fails to build with a linker error for `pq` needs the libpq client
library (`libpq-dev`, `postgresql-libs` or Homebrew `libpq`).

## A projector fails with “no such table”

Every SQLite read model needs an application migration:

```sql
CREATE TABLE products_view (
    id TEXT PRIMARY KEY NOT NULL,
    version BIGINT NOT NULL,
    data TEXT NOT NULL
);
```

PostgreSQL applications use `CREATE TABLE IF NOT EXISTS ... data JSONB NOT NULL` (the generator
writes it). Add the migration, then run `make migrate`.

## Startup fails: `projection_checkpoints table is missing`

A SQLite application upgraded from a release before projection checkpoints has not applied the
checkpoint migration. Add `migrations/2026-12-20-000001_create_projection_checkpoints/` with the
SQL in [Upgrading](upgrading.md), then run `make migrate`. Arc does not fall back to rebuilding
every read model at every start. PostgreSQL applications create the table themselves. The check
runs with `EVENT_BUS=nats` too: `arc serve` syncs projections at startup in both bus modes,
before it connects to NATS.

## The database schema does not fit this version of Arc

```
the database schema does not fit this version of Arc: missing events.integrity_key_id, jwt_sessions. Nothing was changed. Run the migrations, or start one server without standby
```

A server that [starts in standby](server-hooks.md#hand-over-without-stopping-reads) does not change the
database, so everything it reads must be there. The message names all tables and columns that are not.

- **SQLite:** run `make migrate`.
- **PostgreSQL:** start one server without standby. It creates or upgrades Arc's tables.
- `standby cannot read view ...` is about a table of your application: run its migrations. When the
  projector creates that table in `init`, start one server of this version without standby first.

## A projection reports `VersionAhead`

A checkpoint row, or the projection's marker row (`aggregate_type = ''`, written by the last
rebuild), was written by a newer `Projector::version()` than the running code, usually during a
rolling deploy. The older instance writes nothing for that projection, also not for an aggregate
it has never seen:

- **In-process** (`EVENT_BUS=inprocess`): the event is skipped with a `warn` log line naming the
  projection, aggregate and both versions. The command still succeeds; the event is stored, and
  the next periodic catch-up pass of an up-to-date instance (`ARC_PROJECTIONS_CATCH_UP_SECS`,
  default 60 s), the aggregate's next event, or the next start of an up-to-date instance applies
  it, whichever comes first.
- **Benthos endpoint** (`EVENT_BUS=nats`): the endpoint returns 500. The projection output's
  `http_client` retries 500 (`backoff_on`), and after its retries the fallback dead-letters the
  delivery; the next periodic catch-up pass of an up-to-date instance, the aggregate's next event,
  or the next start of an up-to-date instance applies it. It is never acknowledged with 204.
- **Startup sync and periodic catch-up**: the projection is reported as a `VersionAhead` failure
  and left unchanged (the periodic pass logs it at `warn` once per pass while the older instance
  runs).

After a rolling deploy, the up-to-date instances' periodic pass applies skipped events within
one interval. With `ARC_PROJECTIONS_CATCH_UP_SECS=0`, restart one up-to-date instance to apply
them at once; otherwise each is applied on its aggregate's next event. If you
rolled back on purpose and want the older version's read model, rebuild it at the running version
with the operator switch, then remove it:

```bash
ARC_PROJECTIONS_REBUILD=UserProjector make serve   # or a comma-separated list, or `all`
```

At startup, in both bus modes, each named projection is rebuilt in one transaction, replacing
the newer rows and checkpoints and writing the marker at the running version; readers keep the
old rows until it commits. A name that matches no registered projection fails startup. While the
variable is set, every start rebuilds again, so unset it after one successful start.

Without restarting through the switch, the same effect in SQL is to delete the projection's
checkpoints and restart; the next start rebuilds it, since its marker is missing:

```sql
DELETE FROM projection_checkpoints WHERE projection = 'UserProjector';
```

Do this while no newer instance is running, or that instance's next start rebuilds it at its own
version again.

## The application exits without serving

The generated entry point reports the cause. Check:

1. `make setup` completed.
2. `.env` contains `APP_URL`, `DATABASE_URL`, and `SECRET_KEY`.
3. `DATABASE_URL` is writable (SQLite) or reachable (PostgreSQL: `make db-up`), and names the
   backend the application was created with.
4. `APP_PORT` is free.

## Authentication examples are missing

This is intentional rather than hidden: a complete generated authentication feature is not shipped yet. Session infrastructure alone is not authentication.

## Startup fails: "projection … is registered by aggregates …"

Two aggregate registrations register projectors with the same `Projector::name()` (or one
registration registers it twice). A projection's name is its checkpoint identity, so they would
share one marker and one set of checkpoints, and a rebuild by one would count as built for the
other. Give each projector its own name. Renaming a projector rebuilds it under the new name at
the next start; the old name's rows stay in `projection_checkpoints` until you delete them.

## Startup fails: "ARC_PROJECTIONS_CATCH_UP_SECS must be a whole number of seconds"

Set the variable to a whole number of seconds, `0` to disable the periodic catch-up pass, or
remove it for the default of 60.

## The periodic projection catch-up logs errors

`Periodic projection catch-up failed; the next pass retries` means a pass could not read
checkpoints or events (for example the database was unreachable); nothing was written, and the
next pass tries again. `Periodic projection catch-up left a projection or aggregate behind`
names a projection that a newer projector version owns (`VersionAhead`, expected during a rolling
deploy) or an aggregate whose projector failed; the other aggregates were caught up, and the next
pass retries the failed one.

## SQLite commands slow down once per catch-up interval

On SQLite in rollback-journal mode a running read holds the database file and commits wait for it. The periodic catch-up
pass reads in statements of 10,000 event ids, so a commit waits at most for one of them, but on a
very large log the pass still runs for a while each interval. Raise
`ARC_PROJECTIONS_CATCH_UP_SECS` (or set `0`) so passes run less often; see
[Periodic projection catch-up](configuration.md#periodic-projection-catch-up).

## `arc: events is append-only (ARC_EVENTS_APPEND_ONLY)`

A statement tried to change or delete saved events, and a process of the application was started with
[`ARC_EVENTS_APPEND_ONLY=true`](append-only-events.md). Deleting that line, or setting it to `false`, does
not turn it off: only the app's one-shot command `events append-only off` removes the trigger (see
[Turn it off](append-only-events.md#turn-it-off)). If the change is intended, follow
[Change events on purpose](append-only-events.md#change-events-on-purpose). If a migration fails with
this error, it runs `UPDATE events` or `DELETE FROM events`: the same steps apply.

## `ProjectionError::InitFailed`

A projector's `init` (schema setup) failed. The call that needed it (startup sync, catch-up,
rebuild or a processed event) fails before anything is applied, and the next call runs `init`
again. `init` must be idempotent: every engine calls it once, at every start.

## SQLite leaves WAL files next to the database

`app.sqlite-wal` and `app.sqlite-shm` belong to a database in WAL mode, which is the default of an
[arc-laravel](laravel.md#sqlite-files-wal-and-durability) application. They are not leftovers:
`-wal` can hold committed transactions that are not in the main file yet.

- **Don't delete them**, not even after a crash. SQLite reads `-wal` at the next open, and removes
  both files when the last connection closes cleanly.
- **Back up** with `sqlite3 app.sqlite ".backup 'backup.sqlite'"`, which is safe while the
  application runs, or stop every process and copy all the files together.
- **Keep the directory writable** for the application's user, since SQLite creates the files there.
- **Use a local disk.** WAL mode does not work over a network filesystem.

To go back to the rollback journal, stop every process that uses the file, then start with
`journal_mode=delete&synchronous=full` in the URL. While another process has the file open, the
switch fails and the application cannot open its connection.

## arc-laravel cannot open a schema lock session

On PostgreSQL, `migrate` fails, or boot fails on a database that has only some of Arc's tables,
with:

```text
couldn't open a session on database "app" (schema "public") on 10.0.0.1:5432 (the one Arc's tables are in, which connection `postgres` writes to) for Arc's event store schema lock; its configuration led to the write endpoint: <reason>, then the source: <reason>
```

Arc sets up its tables under a lock that only works on the server the application writes to. The
first server in the message is that one. The rest lists what each address in the connection's
configuration led to (`the write endpoint` or `write host 1`, `write host 2`, then `the source`,
which is the connection's own URL). None was usable, so nothing was locked or changed.
[Laravel for Rust](laravel.md#postgresql) has the order and the rules.

| Reason | Meaning | What to do |
|---|---|---|
| `database "app" (schema "public") on 10.0.0.2:5432` | The address led to another server, database or schema. | Point `DB_WRITE_URL` (or `DATABASE_URL` without one) at the writer itself. A load balancer or DNS name that picks a different server for each connection causes this. |
| `database ... in recovery (a standby)` | The server the application writes to is itself a standby. | Point the connection at the primary. During a failover, wait until it ends and run it again. |
| `an error (...)` | The connection or its first query failed. | Fix the error in the parentheses: credentials, network, or no free connection (the lock needs one more than the application uses). |

A rejected address that is followed by a usable one is only logged at debug level
(`LOG_LEVEL=info,arc_laravel=debug`).

Related warnings in the log:

- `still waiting for another process to finish setting up Arc's event store schema` and the error
  `gave up after ...s waiting for Arc's event store schema lock`: another process holds the lock.
  See [Schema setup lock wait](configuration.md#schema-setup-lock-wait-postgresql).
- `another process is setting up Arc's event store tables`: the application booted during another
  process's setup. Nothing to do once that setup finishes.
- `Arc's event store schema lock was released before its work finished: the session holding it
  ended`: the lock's connection broke, or a pooler in transaction mode moved it to another
  session. The setup itself completed, but another process may have run its own at the same time.
  Check `laravel migrate:status`, and give `migrate` a direct connection to PostgreSQL.
- The error `the session for Arc's event store schema lock reconnected to ..., not to ..., which the
  application writes to`: the lock's connection broke while it waited, and the new one led to
  another server or a standby, as in a failover. Arc's tables were not changed; migrations that ran
  before Arc's stay applied. Run the command again once the failover ends.
- `couldn't release Arc's event store schema lock; closing its session releases it`: nothing to do.

## A scheduled task overflows its stack in a debug build

`thread 'tokio-rt-worker' has overflowed its stack` under `schedule:run` or `schedule:work` comes
from the size of debug builds: a worker thread's stack is 2 MiB by default. Laravel for Rust keeps
its own large futures off the stack since 0.5, and Arc's relay fits. If a task of yours still
overflows, give the threads more stack:

```bash
RUST_MIN_STACK=4194304 cargo run -- schedule:work
```
