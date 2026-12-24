# Published Packages

The latest published package version is **0.13.1**. Source version **0.13.1** adds `arc laravel install`, which sets up `arc-laravel` in a Laravel for Rust 0.4 app, and breaks nothing. 0.13.0 was a breaking release for `arc-laravel` apps (Laravel for Rust 0.4.0 required; see [Upgrading](upgrading.md) and [Laravel](laravel.md)); the other crates only take the lockstep version. 0.12.0 added `arc-laravel` (Arc's event store and bus on Laravel for Rust). 0.11.2 stops PostgreSQL schema setup from rebuilding the events stream index on every `migrate` and start, which blocked writes; 0.11.1 packages the adapter crates' checkpoint tests with them; 0.11.0 saves a checkpoint per projection and aggregate, so `arc serve` replays only events it has not applied instead of rebuilding every read model at each start, and moves `arc-es-postgres` to sqlx 0.9 (Rust 1.94; breaking, see [Upgrading](upgrading.md)); 0.10.0 adds `arc new --database sqlite|postgres`, which makes a generated
application entirely SQLite or entirely PostgreSQL, PostgreSQL support in `arc-auth-db`
(`postgres` feature) and a PostgreSQL JWT session store;
0.9.6 adds the `arc console` write helpers `dispatch` and `dispatch_with`;
0.9.5 adds the `arc console` command, an irust REPL prepared for an application;
0.9.4 fixes a stall of the first read on a new `arc-es-sqlite` connection under
nonstop commits; 0.9.3 removes
the `sqlx` facade from `arc-es-postgres` so Arc's lockfile carries a patched `libsqlite3-sys`,
with no API change, and queues `arc-es-sqlite` operations per database file; 0.9.2 adds
the optional `arc-es-postgres` write guard and patched Actix dependencies; 0.9.1 is the
security and reliability patch. All are described in the [changelog](https://github.com/firebrikdotcom/arc/blob/master/CHANGELOG.md). The
0.9.0 minor release is the Phase 2 release: it hardens WebSocket and projection security (with breaking changes;
see [Upgrading](upgrading.md#phase-2-security-hardening-090--compatibility-notes)),
adds the headless `arc-stack` and native `arc-ffi` adapters, and adds native Android
scaffolding with `arc new <name> --android`. Install the latest published CLI from crates.io:

```bash
cargo install arc-web-cli --version 0.13.1 --locked --force
```

All fourteen matching 0.13.1 packages, and `arc-laravel` 0.13.1, are published to crates.io. `arc-stack` and
`arc-ffi` first joined the lockstep package set in 0.9.0. Generated
applications resolve the same framework and authentication-plugin versions.
Version 0.8.11 gives the generated admin layout a collapsible navigation rail
(`public/workbench.js`); all twelve 0.8.11 packages are published to crates.io.
Version 0.8.10 adds
command-specific, read-only CLI help, and all twelve 0.8.10 packages are published
to crates.io.
Version 0.8.9 includes
the merged security workstreams and publishes all twelve Arc crates under
`MIT OR Apache-2.0`, with the repository set to
<https://github.com/firebrikdotcom/arc>. Crates.io publication for this release is
performed manually in dependency order. Tagging also triggers the GitHub release,
prebuilt binaries and documentation site workflows.

Generated applications use published crates; they do not depend on an Arc repository checkout.

| Package | Purpose |
|---|---|
| `arc-web-cli` | Installs the `arc` generator command |
| `arc-core` | Commands, aggregates, events, command bus, projections, read models |
| `arc-stack` | Headless stack assembly |
| `arc-ffi` | Async native adapter runtime and shared core registry (see [Native Adapters](ffi.md)) |
| `arc-web` | Actix runtime, server builder, middleware, and application wiring |
| `arc-es-sqlite` | SQLite event, read-model, snapshot, and session stores |
| `arc-es-postgres` | Optional Postgres stores |
| `arc-es-nats` | Optional NATS JetStream event publishing for Arc's distributed topology |
| `arc-auth-core` | Identity and authorization contracts |
| `arc-auth-db` | SQLite or PostgreSQL (`postgres` feature) identity and role provider |
| `arc-auth-session` | Browser session authentication protocol and guard |
| `arc-auth-admin` | Sign-in, profile, password, and user-management UI |
| `arc-auth-jwt` | API token issuance and JWT guard |
| `arc-auth-rbac` | Role-based authorization policy and middleware |
| `arc-laravel` | Arc's event store and event bus on a Laravel for Rust application's SQLite or PostgreSQL connection (see [Laravel for Rust](laravel.md)) |

> The in-process event bus remains the zero-dependency default and is read-after-write
> consistent. For distributed delivery, select `EVENT_BUS=nats`; Benthos (Redpanda Connect)
> consumes `events.>` and routes generated handler pipelines. The routing generator, config
> freshness check, lint gate, and projection-routing integration coverage are implemented.

## Installation model

The CLI writes normal Cargo dependencies:

```toml
[dependencies]
arc-core = "0.13.1"
arc-web = "0.13.1"
```

You may create the same application manually, but then you must also supply the environment bootstrap, migrations, aggregate, routes, and runtime entry point that the CLI normally generates.

## Versioning

Keep Arc packages on the same version unless release notes explicitly say otherwise. Review dependency updates like any framework upgrade and run:

```bash
make setup
make check
make test
```

Before publishing a workspace release, run `make publish-check`. It packages the
selected crates together, then compiles their tests and an external consumer using
only extracted archives for local Arc dependencies. This supports versions that
are not yet on crates.io. Publication still requires a dry run and upload for each
crate in dependency order.

Authentication packages and their installation bundles are documented in
[Authentication Plugins](auth-plugins.md).
