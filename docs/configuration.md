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
RUST_LOG=my_app=info,arc_web=info,actix_web=info
```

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
`database/sessions.sqlite` it used to default to have been removed. The opt-in durable access-log
journal (`ACCESS_LOG_DRIVER=sqlite`, off by default) is still SQLite only; a PostgreSQL application
logs a startup warning when it is enabled.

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

On SQLite (rollback-journal mode, Arc's default) a running read holds the database file and
commits wait for it, so the pass reads in short statements of 10,000 event ids each and commands
commit between them: on a 1,000,000-event log a pass takes about 0.4 s, and commits made during it
wait a few milliseconds instead of up to the whole pass. The pass still costs that read time and
adds a short wait to the commits that overlap it, so raise `ARC_PROJECTIONS_CATCH_UP_SECS` when
the log is large enough that a pass takes a noticeable share of the interval. PostgreSQL reads
never block writers.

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
