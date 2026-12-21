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
