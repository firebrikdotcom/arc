# Arc

Arc is a Rust framework for building event-sourced Actix Web applications.

All fourteen Arc packages, and `arc-laravel`, are published at **0.13.1**, including projection checkpoints (a restart replays only new events), sqlx 0.9 in `arc-es-postgres`, one-backend apps (`arc new --database`), PostgreSQL support in `arc-auth-db`
and the security and reliability fixes described in [Published Packages](packages.md).

Release 0.13.1 adds [`arc laravel install`](laravel.md#install), which sets up `arc-laravel` in a
Laravel for Rust 0.4 app, and breaks nothing. Release 0.13.0 broke only applications that use
`arc-laravel`, which needs Laravel for Rust 0.4.0 since then: see [how to move from 0.2](laravel.md#moving-from-laravel-for-rust-02).

Start here:

```bash
cargo install arc-web-cli
arc new my-app --ui
cd my-app
make setup
make dev
```

This documentation covers the application you receive from `arc new`: what is included, where to put your code, and how to build working features with published Arc APIs.

Arc separates headless stack construction (`arc-stack`) from its UI adapters:
`arc-web` serves web deployments and `arc-ffi` supports native UIs. The Android
app is FFI-only; web UIs are for web deployments. These adapter crates are
part of 0.9.0, published to crates.io.

Arc on Android stores events only in a database on the device. Arc does not sync them
with a server or another device.
To send offline work to a server, see [Sending offline work](offline-queue.md).

## What Arc gives your application

- An Actix Web server configured through `ArcApp`
- SQLite event, snapshot, read-model, and session storage
- A `CommandBus` that loads aggregates, persists events, and publishes them
- In-process projections with read-after-write consistency
- Cookie-session, rate-limit, compression, tracing, and path middleware
- Application-owned migrations and environment configuration
- Optional Tera page and static assets with `--ui`
- Optional database, session, JWT, admin UI, and RBAC authentication plugins
- Resource generation for event-sourced APIs and browser pages

Authentication is installed explicitly with `arc plugin add`; it is not implied by `--ui` alone.
See [Authentication Plugins](auth-plugins.md).

## Build something

- [Create an application](getting-started.md)
- [Understand every generated source file](project-structure.md)
- [Follow request, domain, view, and form lifecycles](workflows.md)
- [Add an endpoint](endpoints.md)
- [Build an event-sourced resource](resources.md)
- [Install and configure authentication plugins](auth-plugins.md)
- [Add a server-rendered page](ui.md)
- [Use Arc in a Laravel for Rust application](laravel.md)
- [Test the application](testing.md)
- [Fix common startup problems](troubleshooting.md)

## Upgrade an application

- [Upgrade to a new Arc release](upgrading.md): the steps for an `arc new` application, then each
  release's section.
- [Migrate to 0.14](migrating-to-0.14.md): the Rust API changes of 0.14, step by step, with search
  commands, exact replacements and a table from each compiler error to its fix. Written so that a
  coding agent can follow it.

## License

Arc is licensed under either of the MIT license ([LICENSE-MIT](https://github.com/firebrikdotcom/arc/blob/master/LICENSE-MIT)) or the Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/firebrikdotcom/arc/blob/master/LICENSE-APACHE)), at your option. Unless you state otherwise, any contribution you submit for inclusion is dual licensed as above, without any additional terms or conditions.
