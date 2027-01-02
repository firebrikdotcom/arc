# Published Packages

Each Arc crate has its own version and is released on its own. These versions work together:

| Crate | Version | Purpose |
| --- | --- | --- |
| `arc-core` | 0.13.1 | Event sourcing primitives |
| `arc-auth-core` | 0.13.1 | Identity and authorization contracts |
| `arc-es-sqlite` | 0.13.1 | SQLite stores |
| `arc-es-postgres` | 0.13.1 | PostgreSQL stores |
| `arc-es-nats` | 0.13.1 | NATS JetStream event bus |
| `arc-stack` | 0.13.1 | Headless stack assembly |
| `arc-ffi` | 0.13.1 | Native (UniFFI) adapter |
| `arc-web` | 0.13.1 | Actix/Tera web runtime |
| `arc-auth-db` | 0.13.1 | Database identity and roles |
| `arc-auth-session` | 0.13.1 | Browser session authentication |
| `arc-auth-jwt` | 0.13.1 | JWT API authentication |
| `arc-auth-admin` | 0.13.1 | Browser administration of accounts |
| `arc-auth-rbac` | 0.13.1 | Role-based authorization |
| `arc-laravel` | 0.14.0 | Arc on Laravel for Rust |
| `arc-web-cli` | 0.14.0 | The `arc` command |

A compatible release of one crate reaches applications with `cargo update`; no other crate has to
move. Generated Android projects pin exact versions and are the exception: see
[Your first Android app](android.md). This table comes from the source, so a version may be newer
than crates.io while its release is in progress, and this site is updated with each CLI release.
`cargo search arc-web` shows the newest published version of a crate.

## Release history

`arc-laravel` 0.14 runs on Laravel for Rust 0.7.0 and no longer on 0.4.0, and `arc-web-cli` 0.14 installs it; see [Upgrading](upgrading.md). Up to 0.13.1 all crates were released together under one version. 0.13.1 added `arc laravel install`, which sets up `arc-laravel` in a Laravel for Rust 0.4 app, and broke nothing. 0.13.0 was a breaking release for `arc-laravel` apps (Laravel for Rust 0.4.0 required; see [Upgrading](upgrading.md) and [Laravel](laravel.md)). 0.12.0 added `arc-laravel` (Arc's event store and bus on Laravel for Rust). 0.11.2 stops PostgreSQL schema setup from rebuilding the events stream index on every `migrate` and start, which blocked writes; 0.11.1 packages the adapter crates' checkpoint tests with them; 0.11.0 saves a checkpoint per projection and aggregate, so `arc serve` replays only events it has not applied instead of rebuilding every read model at each start, and moves `arc-es-postgres` to sqlx 0.9 (Rust 1.94; breaking, see [Upgrading](upgrading.md)); 0.10.0 adds `arc new --database sqlite|postgres`, which makes a generated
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
cargo install arc-web-cli --locked --force
```

`arc-stack` and `arc-ffi` were first published in 0.9.0. Generated applications use the crate
versions their CLI release was tested with.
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

`arc-desktop-rune`, the Workbench design system for native Rune apps, is a preview and is not
published; use it from git (see [Workbench Design System (Rune)](desktop-rune.md#use-it-from-git)).
`arc-mobile-rune`, the same design system for Android and iOS apps built with Rune, is a preview
too and is not published; use it from git (see [Workbench on Mobile (Rune)](mobile-rune.md#use-it-from-git)).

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

Arc crates do not have to share a version number. Cargo picks versions that work together: a crate
states the oldest sibling release it works with, and a breaking release of one crate (`0.13` to
`0.14`) comes with a new release of every crate that exposes its types. Move those together, and
check with `cargo tree -d` that no `arc-*` crate appears twice. Review dependency updates like any framework upgrade and run:

```bash
make setup
make check
make test
```

Maintainers release crates as described in [Publishing Crates](publishing-crates.md).

Authentication packages and their installation bundles are documented in
[Authentication Plugins](auth-plugins.md).
