# Create Your First Arc App

Create a self-contained application without cloning the Arc repository.

## Requirements

- Stable Rust 1.95 or newer. Arc's own minimum is 1.94, but a new app resolves
  current dependencies without a lockfile, and some (such as `parking_lot` 0.13,
  through Diesel's `r2d2` pool) need 1.95
- `make`
- SQLite development libraries (default backend), or for `--database postgres`
  the libpq client library (`libpq-dev` on Debian/Ubuntu, `postgresql-libs` on
  Arch, `libpq` on Homebrew) and a PostgreSQL server (Docker is enough for
  development)

To create a native Android app, follow [Your first Android app](android.md).
That guide covers the verified scaffold, FFI resource generation, emulator
acceptance, and explicit in-place deployment.

## 1. Install the generator

```bash
cargo install arc-web-cli
```

The package installs the `arc` command.

Use `--help` or `-h` on any generator command to see its own usage and options:

```bash
arc --help
arc new --help
arc generate --help
arc generate resource --help
arc generate aggregate --help
arc plugin --help
arc plugin add --help
arc plugin migrate-auth-ui --help
arc console --help
```

Help works before or after a resource, project, or plugin name, including when a
required name or option value is missing. It does not generate files, install
plugins, or migrate a UI, and works outside an Arc application directory.

## 2. Create a project

Minimal server:

```bash
arc new my-app
```

Server-rendered UI with Tera views and browser assets:

```bash
arc new my-app --ui
```

`--ui` creates a web UI for the generated web application. The Android app uses
the native FFI adapter; web UIs are for web deployments.

### Choose the database

One argument at creation decides where the whole application stores its data:

```bash
arc new my-app --ui                       # SQLite (the default)
arc new my-app --ui --database postgres   # PostgreSQL
```

`--database` accepts exactly `sqlite` or `postgres`. The application is then
entirely SQLite or entirely PostgreSQL: events, snapshots, read models
(including generated resources), identities, roles, browser sessions and JWT
sessions all live in that one database. The choice is fixed in two generated
places, the `DATABASE` constant in `src/main.rs` and arc-web's `postgres`
feature in `Cargo.toml`, and the application refuses to start, set up or
migrate when `DATABASE_URL` or `DATABASE_DRIVER` names the other backend. See
[ADR 0005](architecture-decisions/0005-single-database-backend-per-app.md) and
[Configuration](configuration.md#database-selection).

A PostgreSQL application also gets `compose.yaml` (a development
`postgres:16-alpine` on port 5433) and `make db-up` / `make db-down`.
`--database` cannot be combined with `--android`; Android apps store data on
the device with SQLite.

Arc initializes a Git repository by default without creating a commit. Pass `--no-git` to skip it.

## 3. Set up and run

```bash
cd my-app
make setup
make dev
```

`make setup` creates `.env` with a random local secret, creates the SQLite database, and runs the generated application's migrations. It is idempotent and preserves an existing `.env`.

For a PostgreSQL application, start the database first:

```bash
cd my-app
make db-up      # docker compose up -d --wait postgres
make setup
make dev
```

`.env.example` points `DATABASE_URL` at that container
(`postgres://arc:arc@127.0.0.1:5433/my_app`); change it in `.env` to use another
server. Arc creates its own tables (`events`, `snapshots`, `event_publications`,
`users_view`, `jwt_sessions`) at startup, and `make setup` / `make migrate`
apply the generated migrations. No SQLite file is created.

Open:

- Minimal and UI health check: <http://127.0.0.1:8080/health>
- UI home page: <http://127.0.0.1:8080/home>

Stop the server with `Ctrl+C`.

## 4. Add authentication

For browser sessions, administration pages, JWT API tokens, and RBAC:

```bash
arc plugin add auth-db-session
arc plugin add auth-db-jwt
make setup
```

The first setup prompts for administrator credentials. See
[Authentication Plugins](auth-plugins.md) for noninteractive variables and capability details.

## 5. Generate your first resource

From the generated application root:

```bash
arc generate resource Product --api --ui --api-auth jwt
make migrate
make test
```

Arc creates and registers a Product aggregate, commands, events, projector, read-model migration,
focused tests, JWT-protected JSON CRUD API, and session-protected browser pages. It refuses to
overwrite an existing resource. Continue with [Build an Event-Sourced Resource](resources.md).

## 6. Explore the application in a console

With [irust](https://github.com/sigmaSd/IRust) installed (`cargo install irust`),
open a REPL with the application's dependencies, `.env`, modules and data
helpers loaded:

```bash
arc console
```

```text
In: users().len()
Out: 1
```

`dispatch::<A>(command)` writes through the application's `CommandBus`, for
example to create a record from the console. See
[Application Console](console.md) for the helpers, how repeated evaluations
are kept from writing twice, and the limits.

## Port 8080 is busy

Edit `.env`:

```dotenv
APP_PORT=8081
```

Run `make dev` again and use port 8081.

## Useful generated commands

```bash
make setup
make dev
make serve
make migrate
make check
make test
```

Clone the Arc repository only when contributing to the framework itself.

## Working on the framework repository

Run `npm ci` and `npm run build` to build the repository frontend with Vite.
The repository app uses the same Workbench design that `arc new --ui` generates:
its stylesheet imports `crates/arc-cli/templates/public/styles.css` and the build
copies `crates/arc-cli/templates/public/workbench.js`. Generated UI starters do not
use this repository frontend toolchain; they serve those two files from `public/`.

Run `make docs` (or `npm run docs:serve`) to serve the existing Docsify site through
Vite on port 3001. `make docs DOCSIFY_PORT=3002` selects another port.

Before finishing a change, run local verification and confirm that CI and Security
pass on the final pushed commit. Security scans cover the Rust and npm lockfiles
and full Git history; the standalone Gitleaks scanner needs no organization license.
