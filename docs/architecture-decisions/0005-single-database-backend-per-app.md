# ADR 0005: One database backend per generated application

- Status: **Accepted** (2026-12-19; owner authorized merge and release in 0.10.0)
- Date: 2026-12-18
- Deciders: Arc framework architecture, owner (approved 2026-12-19)
- Related: [ADR 0003: Shared Stack UI Adapters](0003-shared-stack-ui-adapters.md), [ADR 0004: Android Scaffold](0004-android-scaffold.md), [Postgres Setup](../postgres-setup.md), [Authentication Plugins](../auth-plugins.md), [Configuration](../configuration.md)

## Context

The owner's requirement: one argument at creation makes an Arc instance
entirely SQLite or entirely PostgreSQL, never both at once.

The relevant facts on `master` at 50e26d0:

- `arc new` accepts `--ui`, `--api`, `--android`, `--arc-path` and `--no-git`
  and has no database option. The web scaffold (`crates/arc-cli/templates/`)
  hard-codes SQLite: `Cargo.toml.tpl` enables diesel `sqlite`,
  `env.example.tpl` writes `DATABASE_DRIVER=sqlite` and
  `DATABASE_URL=database/database.sqlite`, `src/main.rs` runs migrations
  through `SqliteConnection` with a `database/database.sqlite` fallback, and
  `migrations/` holds SQLite DDL only.
- Two selection rules disagree. `arc-stack` (`DatabaseDriver::from_env`) picks
  the event and read-model stores from `DATABASE_DRIVER` alone and silently
  maps any unknown value to SQLite; it never looks at the URL, so
  `DATABASE_DRIVER` unset plus a `postgres://` URL opens a SQLite store at a
  file literally named after the URL. `arc-auth-db` (273eb14) picks its backend
  from the URL scheme and rejects a disagreeing `DATABASE_DRIVER`.
- `arc-web`'s JWT session-revocation registry is SQLite only. Under
  `DATABASE_DRIVER=postgres` it silently opens a second database,
  `database/sessions.sqlite` (`SESSION_DATABASE_URL`), so every Postgres
  instance today is half SQLite.
- Postgres stores self-initialize `events`, `snapshots`, `event_publications`
  and `users_view`, but nothing creates a generated resource's `<name>_view`
  table on Postgres (documented as a limitation in `docs/console.md`). The
  resource generator writes `data TEXT`, while `PostgresReadModelStore` binds
  `serde_json::Value`, which requires `JSONB`.
- `arc-auth-db` is installed by `arc plugin add auth-db` (and the
  `auth-db-session` / `auth-db-jwt` bundles), not by `arc new`. The installer
  writes `arc-auth-db = "<version>"` with no features and registers
  `DbIdentityPlugin::new(... "database/database.sqlite")`, so a Postgres app
  would fail setup with "requires arc-auth-db's `postgres` cargo feature".
- `arc-stack::build_stores` ignores `EVENT_INTEGRITY_KEY` on Postgres
  (`PostgresEventStore::new` instead of `new_with_integrity_key`), so event
  signing silently turns off when an app moves to Postgres.
- `arc-auth-db`'s `postgres` feature uses diesel's libpq driver; the event
  store uses `sqlx-postgres` (pure Rust). The generated `migrate` command runs
  Diesel migrations, so on Postgres it uses diesel's `PgConnection` too. Every
  Postgres app therefore needs the libpq client library at build time, and
  `arc-auth-db` adds a second libpq user.

## Decision

The backend is chosen once, by `arc new`, and is baked into the generated
application. At runtime the URL says where the data is, `DATABASE_DRIVER` is an
optional assertion, and every disagreement fails before any connection,
migration, or listener is opened. One shared resolver in `arc-stack` is the
only place that decides; every caller uses it.

### 1. The `arc new` flag

`arc new <name> [--ui] [--api] [--database sqlite|postgres] [--no-git]`

- Values: exactly `sqlite` or `postgres` (lowercase). Default `sqlite`, so
  existing commands produce the same application as today.
- A missing or other value fails before writing: ``--database requires
  `sqlite` or `postgres` ``.
- `--database` with `--android` fails before writing: `--database applies to
  web applications; Android projects store data on the device with SQLite`.
- The choice is recorded in exactly two generated places:
  - `src/main.rs`: `const DATABASE: DatabaseDriver = DatabaseDriver::Postgres;`
    (or `Sqlite`), passed to the builder (`ArcApp::builder().database(DATABASE)`)
    and to `migrate()`/`setup_plugins()`. This pins the running binary.
  - `Cargo.toml`: `arc-web` with `features = ["postgres"]` for Postgres. Later
    generators (`arc plugin add`, `arc generate resource`, `arc console`) read
    this as the project's backend marker. No new manifest file is added.

What `--database postgres` writes, compared with the SQLite default:

| File | SQLite (default, unchanged) | PostgreSQL |
|---|---|---|
| `Cargo.toml` | `arc-web = "<v>"`, diesel `["sqlite", "r2d2"]` | `arc-web = { version = "<v>", features = ["postgres"] }`, diesel `["postgres", "r2d2"]` |
| `.env.example` | `DATABASE_DRIVER=sqlite`, `DATABASE_URL=database/database.sqlite` | `DATABASE_DRIVER=postgres`, `DATABASE_URL=postgres://arc:arc@127.0.0.1:5433/<crate_name>` |
| `src/main.rs` | `const DATABASE = Sqlite`; `SqliteConnection` migrate; creates `database/` | `const DATABASE = Postgres`; `PgConnection` migrate; no `database/` directory, no SQLite default |
| `migrations/` | current `00000000000000_arc_base/` (SQLite DDL) | `00000000000000_users_view/` only, Postgres DDL, `CREATE TABLE IF NOT EXISTS`, `data JSONB`; no `arc_base` (stores self-initialize it) |
| `compose.yaml` | not written | one `postgres:16-alpine` service, container and volume named `<crate_name>-postgres`, host port 5433, user/password/db matching `.env.example` (development only) |
| `Makefile` | unchanged | adds `db-up` / `db-down` (`docker compose up -d --wait postgres` / `down`) |
| `README.md` | unchanged | states the backend, the libpq prerequisite and `make db-up` before `make setup` |

`arc plugin add auth-db` (and the bundles) on a Postgres project writes
`arc-auth-db = { version = "<v>", features = ["postgres"] }` and registers the
plugin with the resolved URL (`arc_web::helpers::config::database_url()`),
never a SQLite literal. `arc-auth-db` stays opt-in; `arc new` does not add
authentication. The plugin installer's dependency renderer is the arc-cli
template that wires `arc-auth-db` into generated apps.

`arc generate resource` on a Postgres project writes
`CREATE TABLE IF NOT EXISTS <view>_view (id TEXT PRIMARY KEY NOT NULL, version BIGINT NOT NULL, data JSONB NOT NULL)`;
SQLite projects are unchanged.

### 2. Precedence and disagreement

New in `arc-stack::config` (re-exported by `arc-web::helpers::config`):

- `DatabaseConfig { driver, url }` (plus a private "URL was defaulted" flag).
- `DatabaseConfig::resolve(driver: Option<&str>, url: Option<&str>)`: rules 1
  to 3 and 5, for callers with no pinned backend.
- `DatabaseConfig::resolve_pinned(driver, url, pinned: Option<DatabaseDriver>)`
  and `DatabaseConfig::from_env_pinned(pinned)`: rules 1 to 5 in order, so a
  SQLite app given a Postgres URL reports the pin, not the missing feature.
- `DatabaseConfig::from_env()`: `resolve` on `DATABASE_DRIVER` and
  `DATABASE_URL`.
- `DatabaseConfig::require(self, pinned: DatabaseDriver)`: rule 4 alone.
- `DatabaseConfig::classify(driver, url)`: rules 1 and 2 only, for capability
  packages with their own backend feature message (`arc-auth-db`).
- `DatabaseConfig::sqlite_path()`: the file path of a SQLite URL (`file:`
  prefix and `?query` stripped; `None` for Postgres and in-memory databases).
- `DatabaseDriver::try_parse` (strict driver names) and
  `DatabaseDriver::from_url` (rule 1).

`DatabaseDriver::parse` stays for source compatibility but is no longer used
on startup paths; `DatabaseDriver::try_parse` replaces it there.

Rules, in order:

1. URL scheme decides the backend: `postgres://` or `postgresql://`
   (case-insensitive) is Postgres. Any other `scheme://`, including
   `sqlite://`, is an error. Anything else (a path, `:memory:`, `file:`) is
   SQLite.
2. `DATABASE_DRIVER`, when set and non-empty, must be `sqlite`, `postgres`,
   `postgresql` or `pg`, and must name the same backend as the URL.
3. `DATABASE_URL` unset: SQLite default `database/database.sqlite` only when
   the driver is unset or `sqlite` and the binary is not pinned to Postgres;
   otherwise an error. Postgres is never inferred from nothing.
4. Pinned backend (the generated `DATABASE` constant) must equal the result.
5. A Postgres result in a binary built without the `postgres` feature is an
   error.

Errors (exact text, all `io::ErrorKind::InvalidInput` or `Unsupported`):

| Case | Message |
|---|---|
| Unknown driver | ``unsupported DATABASE_DRIVER `mysql`; expected sqlite or postgres`` |
| Unknown scheme | ``unsupported DATABASE_URL scheme `mysql`; expected a SQLite path or a postgres:// URL`` |
| Driver vs URL | `DATABASE_DRIVER=postgres does not match DATABASE_URL, which names a sqlite database; set both to the same backend` (and the mirror) |
| Postgres driver, no URL | `DATABASE_DRIVER=postgres requires DATABASE_URL` |
| Pinned mismatch (Postgres app, SQLite URL) | `this application was created with --database postgres, but DATABASE_URL names a sqlite database` |
| Pinned mismatch (SQLite app, Postgres URL) | `this application was created with --database sqlite, but DATABASE_URL names a postgres database` |
| Postgres app, `DATABASE_URL` unset | `this application was created with --database postgres, but DATABASE_URL is not set` |
| Missing feature | ``DATABASE_URL is a PostgreSQL URL, but this binary was built without the `postgres` cargo feature; create the app with `arc new <name> --database postgres` or enable arc-web's `postgres` feature`` |

`DATABASE_DRIVER=postgres` with no `DATABASE_URL` reports
`DATABASE_DRIVER=postgres requires DATABASE_URL` first (rule 3 precedes the
pin).

Where it is enforced, first thing, before any connect or listen:
generated `setup` (before `migrate`), generated `migrate`, `ArcAppBuilder::serve`
and `setup_plugins`, `arc-stack::build_stores` callers in `arc-web`,
`check_database_health`, `arc-auth-db` setup (its private `check_driver`
delegates to the shared resolver, keeping its own feature message), and
`arc console`'s `stores()` / `identities()`. Exit is non-zero with the message
on stderr. The generated `serve` keeps its earlier guard, which runs before the
resolver: with `DATABASE_URL` unset it prints ``missing DATABASE_URL; run `make
setup` first``.

### 3. One backend at runtime

- Add `PostgresSessionStore` (sqlx, self-initializing `jwt_sessions`, same
  `SessionStore` semantics and tests as `SqliteSessionStore`) to
  `arc-es-postgres`. `arc-web` serve picks the session store from the resolved
  driver. Remove the `database/sessions.sqlite` fallback and
  `SESSION_DATABASE_URL` (beta: no compatibility shim).
- `build_postgres_stores` honours `EVENT_INTEGRITY_KEY` /
  `EVENT_INTEGRITY_KEY_ID` exactly like SQLite.
- After this, a Postgres app stores events, snapshots, publications, read
  models (including resource views), identities, roles, user roles, browser
  sessions and JWT sessions in its one Postgres database, and opens no SQLite
  file. A SQLite app is unchanged.

## SQLite audit

Every place in `crates/` that still assumes SQLite, and its disposition.

| # | Location | Breaks "entirely one backend"? | This pass? |
|---|---|---|---|
| 1 | `arc-cli/templates/{Cargo.toml.tpl,env.example.tpl,src/main.rs,migrations/}` | Yes: every generated app is SQLite | In scope (section 1) |
| 2 | `arc-cli/src/main.rs` / `scaffold.rs` (`NewProject`, help text) | Yes: no way to choose | In scope |
| 3 | `arc-cli/src/plugin.rs` (`dependency()`, auth-db registration literal) | Yes: auth-db without `postgres`, SQLite fallback | In scope |
| 4 | `arc-cli/src/resource.rs` + `templates/resource/up.sql.tpl` (`data TEXT`, no Postgres DDL) | Yes: resource views missing/incompatible on Postgres | In scope |
| 5 | `arc-cli/src/console.rs` (`database_url()` SQLite default, `DatabaseDriver::from_env`) | Yes: console can open the wrong backend | In scope (use resolver) |
| 6 | `arc-stack/src/config.rs` (`DatabaseDriver::parse` silent SQLite fallback; no URL check) | Yes: silent split | In scope |
| 7 | `arc-stack/src/es_stack.rs` (Postgres path drops integrity key) | Parity bug, silent loss of signing | In scope (small) |
| 8 | `arc-web/src/commands/serve.rs` + `helpers/config.rs` (`SqliteSessionStore`, `sessions.sqlite`) | Yes: second SQLite DB in every Postgres app | In scope (`PostgresSessionStore`) |
| 9 | `arc-web/src/lib.rs` `check_database_health` | No once it uses the resolver | In scope (use resolver) |
| 10 | `arc-auth-db/src/lib.rs` (`check_driver`, URL scheme rule) | No; already URL-driven | In scope only to delegate to the shared resolver |
| 11 | `arc-web/src/helpers/access_log_config.rs` (`ACCESS_LOG_DRIVER=sqlite` journal) | Only if an operator opts in; default `noop` | Deferred: deployment audit policy is an open owner decision (AGENTS.md feedback 2026-10-23). A Postgres-pinned app logs a startup warning when it is enabled. Later: `ACCESS_LOG_DRIVER=postgres` keeps the entries in the application's database; still off by default. |
| 12 | `arc-web/Cargo.toml` (`arc-es-sqlite` and `arc-stack/sqlite` non-optional), workspace diesel `sqlite` feature, `libsqlite3-sys` bundled | Compile-time only: SQLite code is linked into Postgres binaries but never opened | Deferred: making SQLite optional in `arc-web` touches the access logger, session store and public `helpers::database`; a separate refactor |
| 13 | `arc-web/src/helpers/database.rs` (`SqliteConnection` r2d2 pool) | No: used only by the `arc-app` reference app, not by generated apps | Deferred |
| 14 | `arc-app` (`default = ["sqlite"]`, diesel SQLite migrations, `commands/migrate.rs`, tests) | No: reference app, not generated | Deferred |
| 15 | `arc-ffi`, `arc-cli/templates/android/**`, `android.rs` | No: on-device SQLite by design (ADR 0004); `--database` rejected with `--android` | Out of scope |
| 16 | `arc-core` (`access_log`, `projection`, `read_model_store`, `session` doc/test mentions) | No: trait-level, backend neutral | None needed |
| 17 | `arc-auth-session`, `arc-auth-jwt`, `arc-auth-rbac`, `arc-auth-admin` | No: use `IdentityStore` / `SessionStore` traits only (`arc-auth-rbac` test fixture uses SQLite) | None needed |
| 18 | CI (`.github/workflows/ci.yml`): no Postgres service, `ARC_POSTGRES_TEST_DATABASE_URL` unset, so every live Postgres test skips | Hides Postgres regressions | In scope: add a `postgres:16` service and set the variable for the test and coverage jobs |

## Achievability

A single `--database` flag is achievable in this pass for everything a
generated web application stores: with items 1 to 10 and 18 done, a Postgres
app keeps all data in one Postgres database and opens no SQLite file, and a
SQLite app keeps everything in one SQLite file.

Not achieved in this pass, stated plainly:

1. Postgres binaries still link SQLite code (audit 12). It is dead at runtime,
   not removed from the build.
2. (Superseded: `ACCESS_LOG_DRIVER=postgres` now exists.)
   The opt-in durable access-log journal (audit 11) stays SQLite only until the
   owner decides the deployment audit policy. It is off by default.
3. Every Postgres app needs the libpq client library to build: the generated
   `migrate` uses diesel's `PgConnection`, and `arc-auth-db` uses diesel
   `postgres` as well. Removing it (pq-sys `bundled`, or sqlx-based migrations
   and an sqlx port of `arc-auth-db`) is a follow-up.
4. Existing generated applications are not converted (Arc is beta; no upgrade
   tooling is required by AGENTS.md).
5. Android is SQLite on the device by design.

## Backward compatibility

`arc new` without `--database` is unchanged except for the generated
`DATABASE` constant and the builder call. Behaviour changes for existing
deployments: an unknown `DATABASE_DRIVER`, or a driver that disagrees with the
URL, now fails instead of silently using SQLite; `SESSION_DATABASE_URL` is
removed; Postgres deployments with `EVENT_INTEGRITY_KEY` start signing events.
`DatabaseDriver::parse` and `build_stores(driver, url)` keep their signatures.

## Consequences

### Positive

- One creation-time argument decides the backend, and the binary refuses any
  configuration that would split data.
- One resolver replaces two conflicting selection rules.
- Postgres apps gain resource views, JWT revocation and event signing that
  previously silently fell back or were missing.

### Costs and risks

- Generated `main.rs` gains one constant and one builder call that later
  hand edits must keep consistent with `Cargo.toml`.
- libpq becomes a build prerequisite for every Postgres app (generated
  `migrate` and `arc-auth-db` both use diesel's `postgres` driver).
- Postgres `users_view` keeps its existing email index (`data ->> 'email'`,
  not lower-cased or active-filtered); SQLite's index differs. Not changed here.

## Implementation checklist (engineer, in order)

1. `crates/arc-stack/src/config.rs`: `DatabaseConfig`, `resolve`, `from_env`,
   `require`, `DatabaseDriver::try_parse`, error messages above; unit tests for
   every row of the precedence table.
2. `crates/arc-stack/src/es_stack.rs`: Postgres path honours the integrity key.
3. `crates/arc-es-postgres/src/session.rs` (new) + `lib.rs` export:
   `PostgresSessionStore` with self-initializing `jwt_sessions`.
4. `crates/arc-web/Cargo.toml` (`postgres` also enables `dep:arc-es-postgres`),
   `helpers/config.rs` (drop `session_store_url`/`SESSION_DATABASE_URL`, add
   `database_url()` via resolver), `commands/serve.rs` (resolver, session store
   by driver, access-log warning), `lib.rs` (`check_database_health`),
   `ArcAppBuilder::database(DatabaseDriver)` pin enforced in `serve` and
   `setup_plugins`.
5. `crates/arc-auth-db/src/lib.rs`: delegate `check_driver` to the resolver.
6. `crates/arc-cli/src/main.rs` + `scaffold.rs`: parse and validate
   `--database`, `NewProject.database`, help text, conditional files; handle
   the `ARC_CLI_TEST_LOCAL_ROOT` rewrite for `arc-web` with a features table.
7. `crates/arc-cli/templates/`: `Cargo.toml.tpl`, `env.example.tpl`,
   `src/main.rs` (`DATABASE` constant, backend-specific `migrate`), Postgres
   `migrations` variant, `compose.yaml`, `Makefile`, `README.md.tpl`.
8. `crates/arc-cli/src/plugin.rs`: backend-aware `arc-auth-db` dependency and
   registration.
9. `crates/arc-cli/src/resource.rs` + a Postgres `up.sql` template.
10. `crates/arc-cli/src/console.rs`: resolver for `stores()`/`identities()`.
11. `.github/workflows/ci.yml`: Postgres service and
    `ARC_POSTGRES_TEST_DATABASE_URL` for test and coverage jobs.
12. Docs: `getting-started.md`, `configuration.md`, `postgres-setup.md`,
    `auth-plugins.md` (postgres feature, `POSTGRES_IDENTITY_ROLES_MIGRATION`,
    `POSTGRES_BROWSER_SESSIONS_MIGRATION`), `session-revocation.md`,
    `console.md` (remove the Postgres resource-table caveat), `command-bus.md`,
    `resources.md`, `troubleshooting.md` (the error messages), `_sidebar.md`
    (this ADR); CHANGELOG.

## Acceptance checks (QA)

1. Resolver: table-driven tests for every precedence row and message,
   including no-`postgres`-feature (`cargo test -p arc-stack --no-default-features --features sqlite`).
2. `arc-auth-db`: URL-based selection; setup creates `users`, `roles`,
   `user_roles`, `browser_sessions` on SQLite and on live Postgres; a
   disagreeing `DATABASE_DRIVER` is rejected on both.
3. `PostgresSessionStore`: the `SqliteSessionStore` test suite passes against
   live Postgres.
4. CLI: `--database` default equals `sqlite`; invalid value and
   `--database` with `--android` fail with no files written; the Postgres
   scaffold matches the table in section 1; `plugin add auth-db-session` and
   `generate resource` on a Postgres project produce the Postgres variants.
5. Fresh app on SQLite: `arc new` (local root), `arc plugin add
   auth-db-session`, one resource, noninteractive `make setup`, serve with a
   unique `ARC_INSTANCE_ID`, verify that header, log in, create and list a
   resource; only `database/database.sqlite` exists.
6. Fresh app on Postgres: same flow against a container named `arc-test-*`
   with label `arc.project=arc`, removed on every exit path; assert tables
   `events`, `snapshots`, `event_publications`, `users_view`, `<resource>_view`,
   `users`, `roles`, `user_roles`, `browser_sessions`, `jwt_sessions` exist in
   Postgres, a JWT revoke works, and no `*.sqlite` file exists in the app.
7. Negative: the Postgres app with a SQLite `DATABASE_URL`, and the SQLite app
   with a Postgres URL, each fail `setup` and `serve` with the pinned-mismatch
   message, non-zero exit, no listener and no new database file.
8. `make test`, `make lint` and coverage pass with the Postgres service present.
