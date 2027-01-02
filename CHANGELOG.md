# Changelog

Each crate has its own version. Entries up to 0.13.1 cover all crates; later ones name theirs.

## Unreleased

A breaking release of `arc-core`, and so of every Arc crate that depends on it, for Rust code that
matches Arc's error enums, builds an `AppendRequest`, a
`BatchAppendError` or an `ArcConfig`, implements or calls `IdentityStore`, or handles the result of
`CommandBus::transaction`, and for applications with `arc-auth-db`, which need `make setup` again. The
public API breaks once, so that later releases can add error variants and request fields without
breaking applications. The new settings are off by default. Steps for each item:
[Upgrading](docs/upgrading.md#to-the-next-release), and for the Rust API, step by step with each
compiler error and its fix: [Migrating to 0.14](docs/migrating-to-0.14.md).

### Breaking changes

- `EventStoreError`, `CommandBusError`, `IntegrityError`, `AccessLogError`, `EventBusError` and
  `AuthError` are `#[non_exhaustive]`: every `match` on them needs a `_` arm (`E0004`). Their variants are not, so they
  can still be built and their fields matched. New variants:
  - `EventStoreError::DuplicateEvent`, `CommitUnknown` and `PersonalDataMismatch`;
  - `CommandBusError::CommittedDeliveryFailed`;
  - `IntegrityError::ActorSigningUnsupported`;
  - `AccessLogError::Unsupported` and `Database`;
  - `AuthError::UnknownRoles` and `OwnRoleChange`.
- `AppendRequest` is `#[non_exhaustive]`, with a new field `personal`: build one with
  `AppendRequest::new(aggregate_type, aggregate_id, version_check, events)` and the setters
  `with_snapshot`, `with_queue_publication` and `with_personal`, and destructure it with `..` (`E0639`,
  `E0638`). Its fields stay public.
- `BatchAppendError` is `#[non_exhaustive]`: build it with `BatchAppendError::at(index, source)` or
  `BatchAppendError::whole(source)` (also `From<EventStoreError>`). Its `index` is now
  `Option<usize>`, `None` when the transaction failed as a whole (before: `0`), and its text says
  `the transaction failed: ...` then.
- `IdentityStore::set_roles` takes a third argument, `&RoleActor`. `create_user_as` and `role_history`
  are required methods (`E0046`); before, their defaults returned an error at run time, so
  `arc-auth-admin` could not create users or show role changes with a store of your own.
- `CommandBus::transaction` returns the new `CommandBusError::CommittedDeliveryFailed { aggregate_id,
  source }` when the transaction is saved and a delivery failed, instead of `PublishFailed`. A
  `PublishFailed` out of `transaction` now always means that the transaction saved nothing. `dispatch`
  is unchanged. `arc-web`'s `AppError` answers it with 500 and
  `{"error":"CommittedDeliveryFailed","message":"The request was saved, but delivering its events failed. Do not send it again."}`
  (before: the generic 500 `InternalServerError`).
- Android resources of `arc generate resource --ffi`: `<Type>ResourceError` has two new variants,
  `Duplicate` and `CommitUnknown` (before: `Storage`), and `CommittedDeliveryFailed` also covers a
  transaction. Kotlin gets two new exception subclasses. Existing resources: copy them into
  `rust/src/domain/<module>/ffi.rs` (see docs/migrating-to-0.14.md).
- `arc-laravel`: two new `ArcConfig` fields, `integrity_sign_actor` and `event_integrity_sign_actor`,
  for code that builds one by hand.
- `arc-auth-db` needs the new `role_changes` table: run `make setup` again. Until then the server does
  not start (``plugin auth-db cannot start: the role_changes table is missing; run `make setup` to create it``).
- `arc-laravel`: an append whose commit lost its answer returns `EventStoreError::CommitUnknown`
  instead of `DatabaseError`.
- Assigning a role that does not exist now fails instead of doing nothing.
- An append with an event id that is already stored returns `DuplicateEvent`, not `DatabaseError`,
  `ConcurrencyConflict` or `InvalidSequence`, and `arc-web` answers it with 409 instead of 500. The
  in-memory store refuses it too.
- A connection lost during a commit on PostgreSQL returns `CommitUnknown`, not `DatabaseError`.
- A 403 answer of `RequireRoles` now has a body.
- `arc generate resource --roles` and `--write-roles` refuse a role name that is empty, quoted or has
  a space anywhere in it (`my role`). The error shows the list corrected (`--roles admin,viewer` for
  `admin, viewer`).

### Added

- **New types can grow too.** The types new in this release that applications match or build are
  `#[non_exhaustive]` from the start: `RoleActor`, `RequestMatch` and `PersonalLookup` (match them
  with a `_` arm), and `RoleChange`, `PersonalRecord`, `ErasureReport` and `AccessLogPage` (build
  them with `new`). `RoleActor::kind` and `RoleActor::user_id` read it without a `match`.
- **Several aggregates in one transaction.** New `CommandBus::transaction`: several commands, on
  different aggregates and command buses, are saved in one database transaction, or none of them is.
  Works on the SQLite, PostgreSQL and in-memory stores. Projections, handlers and publication run only
  after the commit; a version conflict or a duplicate event id on any aggregate saves nothing; a
  transient database error runs the whole closure again. `dispatch` still saves one aggregate at a
  time. See "Several aggregates in one transaction" in docs/command-bus.md, and ADR 0007.
  - New optional `EventStore` methods `append_batch` and `transaction_scope`, with defaults, so custom
    stores keep compiling (a transaction on them fails with `EventStoreError::Unsupported`). Helpers
    for them: `event_store::{BatchAppendError, TransactionScope, validate_batch}` and
    `integrity::signing_fingerprint`.
  - `AuditError` and `EventBusError` implement `Clone`. `EventBusError` is `#[non_exhaustive]` too.
- **Forgettable payloads.** `ARC_FORGETTABLE_PAYLOADS=true` lets an aggregate keep chosen payload
  fields out of its events, so that a person's data can be erased (`Aggregate::forgettable`). The event
  holds a marker and a salted hash that the signature covers; the values are saved in
  `event_personal_data`, in the same transaction. Off by default, and nothing changes then. Works on
  SQLite, PostgreSQL and the in-memory store, also in `CommandBus::transaction`. `arc-laravel` refuses
  such fields. See docs/forgettable-payloads.md, with the steps to erase a person and the limits, and
  ADR 0008.
  - `CommandBus::erase_subject` and `EventStore::erase_subject` erase one person's fields in all
    events. Signatures still verify, aggregates load and read models rebuild; the fields read as
    erased, which is not the same as missing or changed. Read models, backups, logs and other copies
    need steps of your own.
  - Projectors get the values, also in the events that they load in `apply_authoritative`. An error of
    a projector, or of the database that refuses its row, never repeats one. When a value is gone and a
    projector reads a plain type, the error names the event, the field and `Personal<T>`. Snapshots,
    NATS messages, dead letters, event handlers and the result of `dispatch` hold markers.
  - New module `arc_core::personal`, with `Personal<T>` for payload structs, `load` to read the values,
    and `compare_request` for "Safe retries".
  - SQLite: the two tables come from the new Diesel migration
    `2026-12-28-000001_create_forgettable_payloads`, and new `arc new` applications have them in their
    base migration. A start only checks that they exist; without them, a start with the setting on
    stops and names the migration. Existing SQLite applications add it before they turn the setting on
    (docs/migrating-to-0.14.md, step 8).
  - PostgreSQL: a start with the setting on creates the two tables, and so does `migrate` of the sample
    application `arc-app`.
  - The projector of `arc generate resource` writes `[erased]` or `[missing]` when a forgettable name
    is gone.
- **Signing the actor.** `EVENT_INTEGRITY_SIGN_ACTOR=true` makes the signatures of new events also
  cover `actor_id`, so changing it directly in the `events` table is reported as a broken chain. Off by
  default; without it, stored signatures are the same as before. Works on SQLite, PostgreSQL and in
  `arc-laravel` (`ARC_EVENT_INTEGRITY_SIGN_ACTOR`), and in code with `with_actor_signing(true)` on the
  event store. See docs/integrity-chain.md.
  - The costs: a signed `actor_id` can never be anonymized or corrected, the database holds two
    signature formats, and older Arc versions reject the new signatures. **Upgrade every server first,
    then turn it on.**
  - The new signatures are stored as `v2:<hex>` in the same column; there is no database change. Events
    signed before still verify, and changing the marker breaks the chain.
  - A custom `IntegrityChain` keeps compiling and returns `ActorSigningUnsupported` until it implements
    `sign_event_with_actor`.
  - New in `arc_core::integrity`: `verify_event`, `sign_next_event`, `SignatureFormat`,
    `EventSignature::format` and `parse_sign_actor`.
- **Server hooks.** An application can run its own code in the life of the server:
  `ArcAppBuilder::on_startup` (before the database and the port), `on_ready` (the server answers requests;
  it gets the real addresses) and `on_shutdown` (after Arc's own work has stopped, with a
  `ShutdownReport`). `server_handle().stop()` stops the server from code. Arc has no writer lock: it
  belongs to the application. Nothing changes without them. See docs/server-hooks.md and ADR 0011.
- **Supplied stores.** `ArcAppBuilder::register_aggregate_with_stores` takes stores that the application
  builds, and keeps projectors, the snapshot policy and NATS. `arc_web::build_stores_with` and
  `StoreOptions` build Arc's stores with a PostgreSQL write guard.
- **Refusing writes.** `CommandBus::with_write_refusal` and `ArcAppBuilder::refuse_writes_when` refuse
  commands while a check says so; reads go on. New `CommandBusError::WritesRefused`,
  `EventStoreError::WritesRefused` and `CommandBusError::is_writes_refused`. `arc-web`'s `AppError` answers
  them with 503, and so do the API handlers and admin pages of new `arc generate resource` resources. `AppError`
  implements `From<EventStoreError>`.
- **Standby.** `ArcAppBuilder::start_in_standby` serves reads without changing the database, until
  `ServerHandle::activate` makes the server the writer: for a deploy without a break in reads. The stores
  have a new `check_schema`, `SchemaSetup::CheckOnly` asks for it, and
  `ProjectionEngine::with_delivery_refusal` refuses every change of a read model, except the new
  `sync_while_refusing`.
- **Append-only events table.** `ARC_EVENTS_APPEND_ONLY=true` makes the database refuse `UPDATE` and
  `DELETE` on the `events` table (and `TRUNCATE` on PostgreSQL), with an error that names the setting.
  Off by default, for new and existing apps. Saving events and Arc's own schema upgrades work either
  way. It stops mistakes, not a database admin or the owner of the table. See
  docs/append-only-events.md: how to turn it on, how to change events on purpose, how to run the app
  with a PostgreSQL role that does not own `events`, and how it differs from `integrity_signature`.
  - The setting only tightens: no value removes the trigger. With `false`, or without the setting, a
    start leaves it and logs once that it is still on (`WARN` for `false`, `INFO` when not set), so a
    laptop or a test run cannot remove it for every server.
  - The new one-shot command `events append-only off` (`cargo run -- events append-only off`, in the
    sample application and in new `arc new` applications) removes it. On PostgreSQL only the owner of
    `events` can run it. Applications generated earlier add the command to `src/main.rs`
    (docs/migrating-to-0.14.md, step 10).
  - In code: `PostgresEventStore::with_append_only`, `SqliteEventStore::apply_append_only` (both take
    a `bool` or an `Option<bool>`, and only install) and `arc_stack::config::events_append_only`, an
    `Option<bool>`. To remove: `SqliteEventStore::remove_append_only()`,
    `PostgresEventStore::remove_append_only()`, `arc_stack::es_stack::remove_events_append_only` and
    `arc_web::commands::events::{run, USAGE}`.
- **Access log in PostgreSQL.** `ACCESS_LOG_DRIVER=postgres` saves access log entries in one
  `access_log` table of the application's database, shared by every server
  (`arc_es_postgres::PostgresAccessLogger`). Off by default. If the table cannot be prepared, the
  server does not start. Every logged read adds a database write, and the table grows until you delete
  old entries (`purge_before`). See docs/access-logging.md.
  - `AccessLogger::search` finds entries by record, person and date range, with paging. The `noop` and
    `sqlite` drivers and custom loggers without their own `search` return `AccessLogError::Unsupported`.
  - `AccessLogError::Database { action, reason }` reports failures of a sink's database, with the
    reason as an `AccessLogFailure`. It holds no SQL, values or credentials, so `record_read` now logs
    it as `reason`.
- **Roles for reading and changing.**
  `RequireRoles::new(&["viewer", "editor"]).with_write_roles(&["editor"])` gives requests that change
  data (every method except `GET`, `HEAD`, `OPTIONS` and `TRACE`) their own role list. An empty write list means nobody may change data. With a
  single list, the same requests are allowed and refused as before. See docs/auth-plugins.md.
  - Every refusal by `RequireRoles` writes one `WARN` line (target `arc_web::roles`) with the user id,
    method, route pattern, required roles and reason, and no request data.
  - `arc generate resource` accepts `--write-roles LIST` next to `--roles`. It refuses `--write-roles`
    when the API (no `--api-auth jwt`) or the browser pages (no `arc-auth-session` in the application)
    would have no guard.
  - New `UiRegistry::render_forbidden` and `arc_web::ui::plain_forbidden_page`. New `--ui` applications
    can edit the page in `resources/views/errors/403.html`.
- **Role history.** `arc-auth-db` records every change of a user's roles in the new `role_changes`
  table, in the same transaction: who, whose, old roles, new roles and time. Changes made directly in
  the database are not recorded.
  - `RoleActor` is `User(id)` or `System`. New `create_user_as` (`create_user` records the system) and
    `role_history`.
  - New setting `AUTH_BLOCK_OWN_ROLE_CHANGE`, off by default, refuses a user's change to their own
    roles with `AuthError::OwnRoleChange`. A value other than `true`, `false`, `1`, `0` or empty stops
    the start (``plugin auth-db cannot start: invalid AUTH_BLOCK_OWN_ROLE_CHANGE `ture`; expected true or false``).
    `arc_auth_db::BLOCK_OWN_ROLE_CHANGE` is public, and `arc_stack::config::on_off_setting` /
    `parse_on_off_setting` (also in `arc_web::helpers::config`) parse such settings.
  - The admin pages show a user's last 50 role changes.
- **Checks before a start.** New `ArcPlugin::check` hook, with a default that does nothing:
  `ArcAppBuilder::serve` runs it for every plugin before it opens a store or a listener, and an error
  stops the start with `plugin <name> cannot start: <message>`. `DbIdentityPlugin` uses it (new
  `DbIdentityStore::check()`).
- **Safe retries.** New guide in docs/command-bus.md: how a client can send a request again without
  saving it twice. New `arc_core::event_store::first_repeated_id` for implementations of `EventStore`,
  and `is_commit_unknown()` on `EventStoreError` and `CommandBusError`.
- **Sending offline work.** New guide docs/offline-queue.md: how your app can queue commands on the
  device and send them to your server. It is application code; Arc's behavior is unchanged.
- New type `arc_web::ProjectionEngines`: `web::Data<ProjectionEngines>` rebuilds a projection of any
  aggregate by its name. `web::Data<ProjectionEngine>` is still only the engine of the aggregate that
  was registered last.
- **`arc-mobile-rune` (preview)**: Arc's Workbench design system on Android and iOS apps built with
  Rune, over `arc-desktop-rune`: safe-area and soft-keyboard insets, 48 pt (Android) and 44 pt (iOS)
  touch targets, mobile shells and Android Back, plus a sample app with an Android manifest and
  phone-size tests. The sample stays signed in after it is closed: the session token, never the
  password, is kept in the platform's credential store until sign out or an optional lifetime. Its
  own workspace and CI job; not on crates.io, see
  [Workbench on Mobile (Rune)](docs/mobile-rune.md#use-it-from-git). Sign in and the session were
  checked by hand on one Android phone; not yet run on an emulator or on iOS, see
  [Verification status](docs/mobile-rune.md#verification-status).

### Changed

- **Startup and shutdown order of `arc-web`.** Every setting is checked before the plugins and the
  database, so another error than before can come first. At shutdown, the publication relay and the
  projection catch-up finish their pass (up to ten seconds) before the last acknowledgements are saved;
  before, the relay still ran during that. The relay and the periodic catch-up start when the port is
  open, so a start that fails publishes nothing. An invalid setting of the stores is an `InvalidInput`
  error of `serve` (before: `Other`), and other store errors keep the kind of their cause.
  On PostgreSQL with `EVENT_BUS=nats`, a save of publication acknowledgements that takes longer than
  30 seconds is given up and tried again, with `the publication flush got no answer within 30s` in the log.
- **Breaking, `arc-laravel` 0.14: it requires Laravel for Rust 0.7.0** (`laravel-rust = "=0.7.0"`) and
  no longer runs on 0.4.0. Arc's tables and existing settings do not change. After a lost
  connection Laravel now runs a query outside a transaction once more, writes included: Arc's events
  are not affected, but your own writes can be. See
  [Moving from Laravel for Rust 0.4](docs/laravel.md#moving-from-laravel-for-rust-04).
- **`arc-web-cli` 0.14: `arc laravel install` sets up Laravel for Rust 0.7 apps**, which `laravel new`
  creates today, and refuses other versions.
- **`arc-workbench-rune` is renamed `arc-desktop-rune`** (directory `crates/arc-desktop-rune`,
  library `arc_desktop_rune`), along with its CI job. It is still a preview and is not on crates.io; a
  Rust app can use it as a git dependency, see [Workbench Design System (Rune)](docs/desktop-rune.md#use-it-from-git).
- **`arc-desktop-rune` serves touch screens too**, with no change to its desktop rendering: a new
  `Ui::min_target` (24 pt by default, `Ui::with_min_target`) that pressable controls, and the
  collapsed rail, grow to; email fields set the email keyboard and `FieldSpec::enter_key` labels a
  virtual keyboard's Enter key; `layout::focused_body` and `layout::stacked_body` are the shells' columns without their scroll
  viewports. `Ui` and `FieldSpec` have new public fields, for code that builds them as literals.
  See [Shared with mobile](docs/desktop-rune.md#shared-with-mobile).
- **Arc crates are versioned and published independently.** A compatible release of one crate no
  longer moves the others. `scripts/crates.py` bumps, checks and publishes them; see
  [Publishing Arc Crates](docs/publishing-crates.md).
- `arc new`, `arc plugin add` and `arc laravel install` write a version per Arc crate instead of the CLI's
  own version. `arc console` takes `arc-auth-core` from the application's lockfile.
- `arc plugin add` refuses an application whose `arc-*` crates are on another release line than the
  plugins it installs, instead of installing a second copy of `arc-web`.
- The Release workflow no longer has its unused job that ran `cargo publish` for the whole
  workspace; crates are uploaded with `scripts/crates.py`.
- **Duplicate events:** an append with an `event_id` that is already stored, or with the same id twice,
  returns `EventStoreError::DuplicateEvent { event_id }` in the SQLite, PostgreSQL, Laravel and
  in-memory stores. Nothing of the append is stored, and the command bus does not retry it. A duplicate
  wins over a version conflict; an append with new ids gets the same errors as before. `arc-web`'s
  `AppError` maps it to 409 with `"error": "DuplicateEvent"` and the `event_id` (before: 500 "Storage
  error.").
- **Lost commits:** `EventStoreError::CommitUnknown { message }` says that the connection was lost while
  the database was committing, so the events may or may not be stored. `dispatch`, `append` and
  `transaction` on PostgreSQL return it instead of a `DatabaseError`, and never retry it; SQLite returns
  it only for a disk I/O error during the commit. `arc-web`'s `AppError` answers it with 500 and
  `"error": "CommitUnknown"`, and a message that says to check before sending again. `arc-laravel`
  returns it too for an append outside the app's own `db::transaction` (no answer, an I/O error, a
  lost connection, `40003`, or SQLite's `SQLITE_IOERR` during the commit).
- PostgreSQL: losing a race while a publication cursor is first written is now a `Transient` error,
  which is retried, instead of a `DatabaseError`.
- **403 answers:** a refusal by `RequireRoles` used to have an empty body. Browsers now get a page in
  the app's public layout, and API clients get `{"error":"Forbidden","message":"..."}`. The status is
  still 403.
- `arc generate resource --roles` still generates when the API routes or the browser pages stay open,
  and now warns about it.
- `arc generate resource` with `--roles` or `--write-roles` naming a role other than `admin` and
  `user` reminds you to create that role first, with a link to "Create a role" in
  docs/auth-plugins.md.
- Assigning a role that does not exist used to report success. It now fails with
  `AuthError::UnknownRoles`, which names every missing role, and changes nothing.
- Setting the roles a user already has keeps their browser sessions.
- The admin pages show the reason of a refused role change, or of a new user that cannot be created, in
  the form and keep what was typed.
- The user pages show role names in the letter case they are stored in, because `Admin` and `admin` are
  different roles. Long names in page headings and breadcrumbs wrap instead of making the page scroll
  sideways. Both need new rules in the stylesheet of an existing application; see docs/upgrading.md.
- The `RUST_LOG` of new applications also lists `arc_core`, `arc_es` and `arc_auth`, so that errors and
  warnings of these crates are shown. **Existing applications: add them to `.env`**, or the new errors
  and warnings stay hidden. See docs/upgrading.md.
- `AccessLogPrivacy` moved to `arc_core::access_log`; `arc_es_sqlite` still exports it.
- Startup errors for access log settings now name the setting.
- The documentation now says that Arc on Android stores events only on the device and does not sync
  them with a server or another device.

### Fixed

- With several `arc generate resource ... --api` in one app, only the first one answered; the others
  gave 404. The routes of a resource are now in `web::scope("/customers")` instead of `web::scope("")`.
  The addresses do not change. Existing apps: see docs/upgrading.md.
- The home links on the public layout and the 404 and 500 pages of new `--ui` applications, and in
  their README, pointed to `/home`. They now point to `/`.
- Reloading or reopening the address of a refused role change (`/admin/users/{id}/roles`) goes to the
  user's page instead of an empty 405.

### Security

- The last active administrator could be lost when two administrators acted on each other at the same
  moment: both deactivating (SQLite and PostgreSQL), one deactivating while the other removed the
  `admin` role (both), or both removing the role (PostgreSQL). `set_active` and `set_roles` now check
  and change one at a time, so one of the two is refused.

## 0.13.1 - 2026-12-23

A compatible release: no application needs changes. All fourteen crates and `arc-laravel` move
to 0.13.1 together.

### Added

- **`arc laravel install`** sets up `arc-laravel` in an existing Laravel for Rust 0.4 app: it adds
  `arc-core` and `arc-laravel`, pins `laravel-rust` to `=0.4.0`, registers `ArcServiceProvider`
  and adds optional `ARC_*` settings to `.env` and `.env.example`, commented out. Running it again
  changes nothing. An app on another Laravel version, or with a file it can't edit safely, is
  refused without changes. See [Arc on Laravel for Rust](docs/laravel.md#install).

### Fixed

- Commands that replace several files at once (`arc generate resource --ffi`) keep each file's
  permissions.

## 0.13.0 - 2026-12-22

A breaking release for `arc-laravel` apps: `arc-laravel` now requires Laravel for Rust 0.4.0
and no longer runs on 0.2.0. The other fourteen crates are unchanged apart from the lockstep
version bump to 0.13.0.

### Changed

- **arc-laravel requires Laravel for Rust 0.4.0** (`laravel-rust` and `laravel-rust-core`
  pinned to `=0.4.0`, edition 2024, Rust 1.99). Breaking for apps on 0.2: move the app to
  `laravel-rust = "=0.4.0"` with Laravel's upgrade guide (0.3 replaced `sqlx` with its own
  driver layer and collapsed `AnyConnection`/`AnyTransaction`/`AnyRow` into
  `Connection`/`Transaction`/`Row`; migrations take `&mut Transaction<'_>` or `&Connection`).
  In arc-laravel:
  - `LaravelEventStore::connection()`, `connection_in()` and `missing_tables()` return or take
    `laravel::db::Connection` on SQLite and PostgreSQL alike (before: SQLite-only
    `Connection<Sqlite>`). `any_connection()`, `any_connection_in()` and `missing_tables_in()`
    are deprecated aliases.
  - Busy and conflict errors are classified from Laravel's `DatabaseError`; `is_busy` and
    `is_retryable` keep their meaning (SQLite `BUSY`/`LOCKED`, PostgreSQL
    40001/40P01/55P03).
  - On SQLite, Laravel 0.4 begins transactions with `BEGIN IMMEDIATE`, so arc-laravel no
    longer runs its own write-locking statement first; a busy database fails a transaction as
    it begins, with the same retryable error, and `arc_laravel::transaction` and group-commit
    batches retry it. Group-commit batches whose transaction could not begin now fail their
    commands with that error, so the command bus retries them in a new batch.
  - SQLite database files open in WAL mode unless the URL sets `journal_mode`, and with
    `synchronous = NORMAL` unless it sets `synchronous`, whatever the journal mode. A power loss
    can then lose recently committed transactions, events included: `synchronous=full` prevents
    it, and `journal_mode=delete&synchronous=full` is the setup of 0.2. See "SQLite files: WAL
    and durability" in docs/laravel.md.
  - On PostgreSQL, the schema advisory lock is held on an unregistered one-connection Laravel
    connection (0.4 has no detachable pooled connection), to the database the application's
    connection is on: under `refresh_database`, the test's copy of the configured database.
    The session must be on the application writer's server (same database, schema, server
    address and port) and not in recovery, so a source that is a hot standby with the same
    database name is never locked instead of the write endpoint. The session tries each
    write host on its own, then the source, so a failover list (a `write` endpoint of
    `Endpoint::hosts(["pg1", "pg2"])` in the connection's configuration) reaches the writer; each rejected candidate is logged at debug level, and `migrate`
    fails naming the expected and found servers when no candidate matches.
  - After-commit and after-response deliveries are boxed futures: Laravel 0.4's scheduler
    leaves a debug build's scheduled task little of a 2 MiB worker stack, and a scheduled
    relay overflowed it.
  - The crate no longer depends on `sqlx`; the lockfile keeps one `libsqlite3-sys` 0.40
    (`rusqlite` 0.43 and Diesel). See "Moving from Laravel for Rust 0.2" in docs/laravel.md.

## 0.12.0 - 2026-12-21

A breaking release: `CommandBus::dispatch` requires
`A::Command: Clone`; `EventStoreError` has a new `Transient` variant; every
`Aggregate` must be `Serialize + DeserializeOwned` (and gains a defaulted
`SNAPSHOT_REVISION` constant); and snapshots are on by default, so a `None`
snapshot policy (`apply_snapshot_policy`, `ArcAppBuilder::snapshot_policy`,
`arc_ffi::build_stack`) now writes a snapshot every 5 events instead of none,
with no compile error. See docs/upgrading.md.

### Added

- **`arc_laravel::transaction` retries a whole transaction on a busy database.** Under synced-write
  disk pressure, commands dispatched inside the application's `db::transaction` (the "model row +
  command in one transaction" pattern) failed with `SQLITE_BUSY` and were never retried, because a
  savepoint cannot be retried. `arc_laravel::transaction(callback)`,
  `transaction_with_policy(policy, callback)`, `LaravelEventStore::transaction` and
  `LaravelCommandBus::transaction` run the closure in a transaction and, when it fails with a
  retryable error, roll back, pause (jittered exponential backoff under the `ARC_BUSY_RETRY_*`
  policy: retry cap and total budget) and run a fresh clone of the closure in a new transaction.
  Never retried: concurrency conflicts, rejections, constraint violations, other errors and
  anything after the commit (`AfterCommitError`). On SQLite each attempt takes the write lock as
  its first statement, so a closure that reads before it writes cannot fail instantly with
  `SQLITE_BUSY_SNAPSHOT`. Inside an open transaction the closure runs once, in a savepoint.
  `is_retryable` now also accepts the database's raw busy error (SQLite `BUSY`/`LOCKED`,
  PostgreSQL 40001/40P01/55P03) and rejects an `AfterCommitError`. `arc_core::retry::RetryPolicy`
  gains `next_retry(retries, started)` for callers with a retry loop of their own. Documented in
  docs/laravel.md and docs/configuration.md: `busy_timeout` per attempt versus the retry budget,
  and that closures and handlers may run more than once. The e2e fixture's open route uses it.
- **arc-laravel runs at most one background acknowledgement flush task**, which flushes again
  when acknowledgements arrived while it waited for the database, so a busy SQLite file does not
  pile up tasks (a load test of 8,800 events stayed at 54 MB RSS). A failed flush is retried up
  to 5 times, and ids of a rolled-back append are not kept in memory.
- arc-laravel delivery: `ArcEventDispatched` listeners and after-response Arc handlers see
  standalone commands in commit order (the store reserves each command's place inside its
  append transaction; `LaravelCommandBus::with_event_bus`, called by `command_bus`, with no
  extra SQL). Background deliveries are registered with `arc_core::delivery`, so a relay stops
  at an event still being delivered, and `arc_core::delivery::wait_for_deliveries()` and
  `LaravelCommandBus::wait_for_deliveries()` wait for them. In group commit, a command whose
  writer couldn't start during shutdown fails instead of running another caller's command, a
  panic in a grouped command (or the shutdown cut-off) fails the batch, and a panic in a grouped
  command's after-commit delivery (an `ArcEventCommitted` listener or a before-response Arc
  handler) is reported like a failed delivery, leaving its events pending for the relay.
  `save_snapshot` and the append path never replace a stored snapshot with an older one.
- arc-laravel's PostgreSQL migration takes the schema advisory lock used by
  `arc_es_postgres` `initialize_schema`, so a Laravel app and an Arc process setting
  up one database at once take turns instead of deadlocking or racing to create
  tables. Boot only warns about a partially created schema while another process
  holds that lock. The migration honours `ARC_SCHEMA_LOCK_TIMEOUT_SECS` like
  `initialize_schema`: no limit by default, a warning every 30 seconds naming the
  holder, and past the limit a `migrate` error naming it. An invalid value fails
  boot. `ArcConfig` gains `schema_lock_timeout_secs`. On SQLite the migration's
  statements are `IF NOT EXISTS`, so a crash before the migrator records the
  migration does not break the next run. Like `initialize_schema` since 0.11.2, it
  looks each `events` index up in the catalog before creating it, so on a database
  Arc already set up it takes no lock on `events`; while `idx_events_aggregate_build`
  exists (an `initialize_schema` stream index rebuild cut off before its rename) it
  leaves `idx_events_aggregate` to `initialize_schema`, which finishes the swap. It
  also replaces the `(aggregate_id, sequence)` unique key of an `events` table older
  than stream scoping (2026-07-30), as `initialize_schema` does, so appends'
  `ON CONFLICT` target exists.
- arc-laravel and projection checkpoints (ADR 0006): its migration does not create
  `projection_checkpoints` (the read-model store owns it), its store refuses blank
  stream identities like the built-in stores, and it keeps the default
  `stream_for_projection`. An Arc process sharing the database applies Laravel
  appends at its startup sync and periodic catch-up. See "Projections and
  checkpoints" in docs/laravel.md.
- arc-laravel's PostgreSQL cursor flush checks `pg_locks` before its `NOWAIT` table
  lock and skips the move without a server error while appends hold `events`. A
  probe that found `events` busy is reused for 100 ms, so a relay polling often does
  not run it on every call.
- **Documented: a relay is required.** An event committed by a request that was then dropped (a
  client disconnect, a timeout) or by a process that crashed stays pending, and the publication
  cursor stops below it; only `relay_pending_publications` delivers it. `tests/dropped_requests.rs`
  shows this and the recovery, also after a restart; the e2e fixture now schedules a relay and
  the e2e script checks that a dropped request's event is delivered and the cursor reaches the
  head. Also documented, and applied in the fixture: mapping a rejected command to 422 and a
  lost concurrency race to 409.
- **Documented: retries need Tokio timers.** `RetryPolicy` pauses with `tokio::time::sleep`; a
  host with its own runtime must enable the time driver (`enable_all()`) or use
  `RetryPolicy::disabled()`. Added unit tests for `RetryPolicy::next_retry`.
- **Documented: `#[listener]` discovery.** Laravel for Rust finds `#[listener]` functions only
  in the crate named `app`; in a crate with another name the listener never fires. Use
  `events.discover(env!("CARGO_CRATE_NAME"))` in `with_events`.
- **Live end-to-end test of arc-laravel.** `scripts/test-arc-laravel-e2e.sh [sqlite|postgres|all]`
  builds `crates/arc-laravel/tests/e2e-app`, a minimal Laravel for Rust application on
  `ArcServiceProvider` and `LaravelCommandBus`, serves it over HTTP and checks it with curl on
  SQLite and on PostgreSQL (throwaway `arc-test-*` container): a customers row and an Arc
  command in one transaction, rollback of a rejected command, snapshots, concurrent commands,
  the publication cursor, the after-response listener and a restart. The `arc-laravel` CI job
  runs it, and formats and lints the fixture.
- Automatic retry of transient database errors. A new
  `EventStoreError::Transient` variant (with `EventStoreError::transient`,
  `is_transient`, and `CommandBusError::is_transient`) marks a lost race after
  which nothing was written: SQLite `BUSY`/`LOCKED` in `arc-es-sqlite`,
  PostgreSQL `40001`/`40P01`/`55P03` in `arc-es-postgres` and `arc-laravel`.
  `CommandBus::dispatch` runs such a command again, whole (reload, `handle`,
  append), with jittered exponential backoff under a new
  `arc_core::retry::RetryPolicy` (defaults: 5 retries, 10 ms base, 500 ms cap,
  15 s budget; `with_retry_policy`, `RetryPolicy::disabled()`,
  `RetryPolicy::from_env()`, `with_retry_guard`, `dispatch_once`, and a
  defaulted `EventStore::retry_allowed` hook that `LaravelEventStore` answers
  `false` inside an open Laravel transaction). The budget only stops new
  retries; the last attempt can add up to the busy or lock timeout.
  Concurrency conflicts and delivery failures are never retried, and events are
  delivered once. `arc_stack::es_stack` and `arc-web` read
  `ARC_BUSY_RETRY_ATTEMPTS`, `ARC_BUSY_RETRY_MAX_MS` and
  `ARC_BUSY_RETRY_BUDGET_MS`; an invalid value stops startup. `arc-laravel`:
  `LaravelCommandBus` retries outside any transaction (a failed group-commit
  batch resubmits each command to a new batch) and never inside the caller's
  `db::transaction`; `ArcConfig` reads the same variables (boot fails on an
  invalid value) and passes them through `LaravelEventStore::with_retry_policy`;
  `LaravelCommandBus::with_retry_policy`. See docs/command-bus.md.
- `arc-laravel` (first published in 0.12.0) supports PostgreSQL behind its new
  `postgres` cargo feature (`sqlite` stays the default). The store, renamed
  `LaravelEventStore` (`LaravelSqliteEventStore` remains as an alias), follows the
  driver of the configured Laravel connection; boot refuses MySQL and MariaDB.
  The migration creates `arc_es_postgres`'s exact schema (`IF NOT EXISTS`), so
  both stores share one database. Appends take no lock and a unique violation
  inside `db::transaction` rolls back only the append's savepoint; after-response
  delivery is ordered per stream; the publication cursor moves only under a
  short `NOWAIT`/50 ms table lock, with acknowledgements persisted first;
  `40001`/`40P01`/`55P03` are retryable (`RETRYABLE_PREFIX`); separate-database
  mode compares database, schema and server. New `any_connection()` and
  `missing_tables_in()`; `scripts/test-arc-laravel-postgres.sh` runs the suite
  against a PostgreSQL 17 container.
- Event delivery timing (`arc_core::delivery`). `CommandBus::with_delivery`
  chooses `Delivery::BeforeResponse` (the default, unchanged behaviour) or
  `Delivery::AfterResponse`, where `dispatch` returns once the event commits
  and a background task delivers to the event bus and acknowledges, one batch at
  a time (one aggregate's events in commit order; batches of different
  aggregates can run in a different order than they committed).
  `CommandBus::with_before_response` adds a bus that always runs inline;
  `wait_for_deliveries` (per bus and process-wide), `flush_publications` and
  `relay_pending_publications` complete the API. `ArcAppBuilder` and
  `arc_stack::es_stack` read `ARC_EVENT_DELIVERY` and keep projections before
  the response.
- `arc_core::delivery::track(ids)` returns an `InFlight` guard that registers a
  delivery finishing after `EventBus::publish` returns, so
  `delivery::is_in_flight`, the relay and `delivery::wait_for_deliveries` see it
  until the guard drops.

- `ARC_SCHEMA_LOCK_TIMEOUT_SECS` (or `PostgresEventStore::with_schema_lock_policy`)
  optionally limits how long PostgreSQL schema setup waits for another process's
  schema lock; a longer wait fails with an error naming the holder. Unset or `0`
  keeps waiting with no limit.
- `scripts/load-test-arc-laravel.sh [sqlite|postgres|all]` runs a release build of
  the arc-laravel e2e app under concurrent HTTP load and audits the results: no lost
  or duplicate events, contiguous streams, model rows matching events, snapshots,
  the publication cursor and listener delivery.
- Documentation: retrying SQLite application transactions with
  `db::transaction_with_attempts`, and when to use `arc_laravel::transaction`
  instead.

### Changed

- **Breaking:** `CommandBus::dispatch` and `LaravelCommandBus::dispatch`
  require `A::Command: Clone` (to run a command again), and `EventStoreError`
  has a new `Transient` variant (exhaustive matches need an arm). Busy SQLite
  errors from `arc-es-sqlite` and PostgreSQL `40001`/`40P01`/`55P03` errors are
  now `Transient` instead of `DatabaseError` (the message and `Display` are
  unchanged). `handle` may run more than once per dispatch: keep it free of side
  effects. See docs/upgrading.md.
- `arc-laravel`: `BUSY_PREFIX`/`RETRYABLE_PREFIX` errors are
  `EventStoreError::Transient` (`is_busy` and `is_retryable` still recognise
  them), and a standalone append makes one attempt instead of three, so store
  and bus retries don't multiply.
- Durable publication in `arc-es-sqlite` and `arc-es-postgres` uses a per-type
  cursor plus batched acknowledgements instead of per-event marker rows: only a
  type's first durable append in a process writes (it seeds the cursor in the
  same transaction), and a background flush (every 250 ms, retried on failure,
  50 ms lock timeout on Postgres) persists acknowledgements. Every event after a
  type's cursor is published, including seeder and console writes. `pending_publications` applies a
  5-second grace window. On Postgres a flush writes the acknowledgements in a
  transaction of its own, then moves the cursor in a second one under the
  `events` lock (a lock timeout skips only the move, which the next flush
  retries); the cursor move and the marker conversion are always READ COMMITTED.
  Leftover markers are converted by the `2026-12-06-000001_convert_publication_markers`
  SQLite migration and by Postgres `initialize_schema`; a type that already has a
  cursor gets it lowered below its oldest marked event, so an event marked by an
  older node during a rolling upgrade is still published, and the SQLite down
  migration rebuilds a marker for every pending event. See docs/upgrading.md.

- **Breaking:** snapshots are on by default. `SnapshotPolicy::default()` and
  `CommandBus::new` use `SnapshotPolicy::EveryNEvents(5)`: the bus writes a
  snapshot once five events have accumulated since the last one. In 0.11.2 the
  bus default was `SnapshotPolicy::Disabled`, so a `None` policy
  (`arc_stack::es_stack::apply_snapshot_policy`/`build`/`build_with_driver`,
  `ArcAppBuilder::snapshot_policy`, or no call, and `arc_ffi::build_stack`) wrote
  no snapshots; it now writes one every 5 events, silently. `Aggregate` requires
  `Serialize + DeserializeOwned`, and `to_snapshot`/`from_snapshot` now default to
  `serde_json` (in 0.11.2 they returned `None`, which opted an aggregate out). The
  new `Aggregate::SNAPSHOT_REVISION` (default `1`) is stored with each snapshot as
  `{"revision": R, "state": ...}`; a snapshot written by 0.11.2 is ignored once
  (full replay) and rewritten. `USER_SNAPSHOT_INTERVAL_EVENTS` defaults to `5`
  (was `50`). To keep 0.11.2's behaviour exactly, pass
  `Some(SnapshotPolicy::Disabled)` wherever you passed `None` or built a bare
  `CommandBus::new`, set `USER_SNAPSHOT_INTERVAL_EVENTS=50`, and give an aggregate
  that did not override `to_snapshot` one that returns `None`. See
  docs/upgrading.md.

- PostgreSQL schema setup waiting for another process's schema lock (the
  advisory lock 0.11.2 introduced) now names the holder in its warning every 30
  seconds (pid, application name, state, duration and query).
- `arc_es_postgres` `initialize_schema` also builds the relay's
  `idx_events_type_id` with `CREATE INDEX CONCURRENTLY` when it is missing or
  INVALID, under the same schema lock, after creating every table (`snapshots`
  and the publication tables included) and after the 0.11.2 stream index check,
  so a process starting during a long build lacks at most an index. A valid
  index is left alone, as `idx_events_aggregate` is.

### Fixed

- `arc-es-postgres`: two concurrent appends to the same aggregate could both
  pass the version check; the loser's insert then hit the stream's unique
  `(aggregate_type, aggregate_id, sequence)` key and returned a database error
  that command retry loops did not retry. That violation now returns
  `EventStoreError::ConcurrencyConflict`, with `actual` re-read from the
  committed stream. Other unique violations (such as a duplicate `event_id`)
  still return a database error.
- On PostgreSQL, an append that loses a race (`arc_es_postgres`, and arc-laravel)
  uses `INSERT ... ON CONFLICT (aggregate_type, aggregate_id, sequence) DO
  NOTHING`. The loser still gets `ConcurrencyConflict` and the whole append still
  rolls back, but the server no longer logs a unique-violation error per lost race.
  Under hot-stream contention those errors filled the server's log pipe and stalled
  every connection for seconds.
- `arc_es_postgres` runs every write transaction it opens itself (appends,
  acknowledgements and guarded snapshot saves) as READ COMMITTED, whatever
  `default_transaction_isolation` says. Under a REPEATABLE READ or SERIALIZABLE
  default, a lost race came back as an error (and logged an ERROR) instead of
  `ConcurrencyConflict`. arc-laravel's own append, flush and group-commit
  transactions do the same; application transactions, `db::transaction` and
  `arc_laravel::transaction` alike, keep the database's isolation, where the lost
  race is a retryable `40001` (`RETRYABLE_PREFIX`) that `arc_laravel::transaction`
  retries into a conflict or a success.
- `arc_es_postgres` `initialize_schema`'s upgrade of the `(aggregate_id,
  sequence)` unique key of an `events` table older than stream scoping
  (2026-07-30) looks only at the `events` table the search path resolves, so a
  second `events` table in another schema no longer makes it fail or leave that
  table without a unique stream key.

## 0.11.2 - 2026-12-21

### Fixed

- `PostgresEventStore::initialize_schema()` (run by `migrate` and at
  startup) no longer drops and recreates `idx_events_aggregate` on every
  call. That rebuild locked `events` against appends for as long as the
  index took to build. Now a correct index is left alone and no lock is
  taken on `events`. An index that is missing, still has the
  `(aggregate_id, sequence)` shape of databases created before 0.6, or was
  left INVALID by an interrupted build is rebuilt with
  `CREATE INDEX CONCURRENTLY`, so appends keep going on databases already at
  0.6 or later. A database from before 0.6 also has its old unique
  constraint `events_aggregate_id_sequence_key` replaced once, which takes an
  ACCESS EXCLUSIVE lock and blocks reads and writes while the new unique
  index builds. A valid build index left by an interrupted run is reused
  rather than built again. Several processes initializing at once take turns
  under an advisory lock. The other `events` indexes are looked up before being created, so
  an open append no longer makes startup wait.

## 0.11.1 - 2026-12-21

### Fixed

- The packaged `arc-es-sqlite` and `arc-es-postgres` crates now compile
  their own tests: 0.11.0's checkpoint tests read the shared scenario suite
  and migration files from outside the crate. The suite now ships inside
  each crate (a symlink, like the license files), and the migration and
  template check moved to the unpublished reference app. No library change.

## 0.11.0 - 2026-12-21

### Added

- A Firebrik environment for developing Arc on a hosted server without Docker:
  `.agents/setup` installs a pinned Rust, Node 22, PostgreSQL 16, nats-server,
  redpanda-connect, Chromium and cargo-watch and builds the workspace;
  `.agents/resume` gives each server its own keys and starts the app on
  127.0.0.1:8080; `.agents/services` starts and stops it. See
  `docs/firebrik-environment.md`.
- Projection checkpoints (ADR 0006). A new `projection_checkpoints` table
  keeps, per projection and aggregate, the projector version and the last
  applied sequence, plus one reserved marker row per projection
  (`aggregate_type = ''`, `aggregate_id = ''`) that only a rebuild writes, at
  the projector version it rebuilt with. `ProjectionEngine::sync_all()` is the
  new startup entry point: it rebuilds a projection only when its marker is
  missing or older than the projector version (or an aggregate row is older
  than the marker), then reads only the events past each aggregate's
  checkpoint. A projection that was built with no handled events yet is not
  rebuilt again. A projection whose marker or any checkpoint is at a newer
  projector version (an older binary during a rolling deploy) is left
  untouched and reported as a `VersionAhead` failure. New API: `Projector::version()` (default 1),
  `EventStore::stream_for_projection` with `ProjectionRead`,
  `ReadModelStore::{supports_checkpoints, checkpoint, checkpoint_versions,
  projection_checkpoints, commit_batch}` with
  `ReadModelBatch`/`CheckpointWrite`/`ProjectionReset`/`ResetCondition`/`ProjectionCheckpoints`,
  `CheckpointKey::projection_marker`,
  the staged `ReadModelTransaction`, `Projection::{version,
  checkpoint_target, apply_in, apply_authoritative_in}`, and
  `SyncReport`/`SyncFailure`. Every new trait method has a default, so custom
  stores and projections compile unchanged and keep clear-and-replay.
- `ARC_PROJECTIONS_REBUILD` operator switch (comma-separated projection names,
  or `all`): `arc serve` force-rebuilds those projections at startup in both
  bus modes, replacing rows and checkpoints a newer projector version wrote and
  writing the marker at the running version. This is the recovery after
  rolling a projector back. An unknown name, or a failing forced rebuild, fails
  startup. New API: `ProjectionEngine::sync_all_with(&ForcedRebuild)` and
  `ForcedRebuild::{parse, includes, unknown}`.
- Periodic projection catch-up: while it serves, `arc serve` runs the new
  `ProjectionEngine::catch_up_all()` every `ARC_PROJECTIONS_CATCH_UP_SECS`
  seconds (default 60, `0` disables it), in both bus modes and for supplied
  stacks. It applies stored events that live delivery missed (an older
  instance's `VersionAhead` skip during a rolling deploy, a dead-lettered
  Benthos delivery) without waiting for the aggregate's next event or a
  restart. It only catches up, with the startup catch-up's transactional
  checkpoint rules, never resets or rebuilds, and leaves a projection a newer
  projector owns alone. Passes never overlap; an error or panic is logged and
  the next pass runs; the loop stops with the server. An invalid value fails
  startup. On SQLite a pass (and the startup catch-up) reads in statements of
  10,000 event ids, so commands commit between them instead of waiting for
  the whole read in rollback-journal mode.

### Changed

- **Breaking:** `arc serve` no longer clears and replays every read model at
  every start; it calls `sync_all()`, with the in-process bus and with
  `EVENT_BUS=nats` alike, before the bus is connected. Under NATS this is what
  applies a projector version bump and catches up events Benthos
  dead-lettered; Benthos deliveries during the sync stay safe because every
  write is a checkpoint compare-and-set. Each
  read-model change and its checkpoint commit in one transaction, so a reader
  never sees an empty or half-built table and a failed rebuild leaves the
  previous rows. Startup now **fails** (non-zero exit) on duplicate projection
  names, a missing `projection_checkpoints` table, or a failed checkpoint or
  event read; a projector error for one projection or aggregate is logged and
  startup continues.
- **Breaking:** `ProjectionEngine::process` (and so the in-process bus and the
  Benthos endpoint `process_external_delivery`) is checkpoint-aware: a
  redelivered event (sequence at or below the checkpoint) is acknowledged
  without being applied, a gap is filled from the event store first, and a
  checkpoint written by a newer projector version returns the new
  `ProjectionError::VersionAhead` (HTTP 500 at the projection endpoint, so
  Benthos retries). New error variants `ReadModelError::{Conflict,
  Unsupported}` and `ProjectionError::VersionAhead` break exhaustive matches.
- The in-process live path (`ProjectionEngineHandler`, now calling the new
  `ProjectionEngine::process_live`) no longer fails a command whose events are
  already stored when a projection is owned by a newer projector version: it
  logs a warning (projection, aggregate, both versions), writes nothing for
  that projection, and the other projections still get the event; an
  it is applied by the next periodic catch-up pass of an up-to-date instance, the aggregate's next event, or the next start of an up-to-date instance. `process` and the Benthos
  endpoint still return `VersionAhead` (HTTP 500, retried by Benthos).
- **Breaking:** `arc serve` fails at startup, before any connection, when two
  aggregate registrations (or one registration twice) register projectors
  with the same name, naming the projection and both aggregates: a
  projection's name is its checkpoint identity, so they would share one
  marker and one set of checkpoints. Covers `register_projector(s)` and
  `register_aggregate_with_stack`. `arc-ffi`'s `CoreRegistry::open` applies
  the same rule per database: a core whose engine runs a projection name that
  another aggregate's core on the same `CoreKey` already runs (or runs one
  twice) fails with the new `FfiError::ProjectionNameConflict` and is never
  handed out (breaks exhaustive matches). The shared check is
  `arc_core::projection::find_shared_projection_name`.
- **Breaking:** `Projector::init` is now called, as documented: the engine
  runs it once per engine, before a projection's first sync, catch-up, rebuild
  or processed event (new `Projection::init`, delegated by `ProjectionUnit`).
  It must be idempotent. A failure returns the new
  `ProjectionError::InitFailed` (breaks exhaustive matches) and is retried by
  the next call.
- `process` and catch-up check an aggregate with no checkpoint yet against the
  projection's marker, so an older projector no longer starts a row under a
  rebuild by a newer version.
- **Breaking:** every built-in event store refuses at append an event whose
  `aggregate_type` or `aggregate_id` is empty or whitespace-only (new
  `EventStoreError::InvalidStreamIdentity`, raised by `validate_audit_batch`):
  the empty pair is the reserved projection marker key. See Upgrading for the
  SQL that finds legacy rows.
- **Breaking:** `rebuild_all()` and `rebuild_projection()` still always
  rebuild, now atomically, and write checkpoints at the current projector
  version.
- `PostgresReadModelStore::initialize_schema` creates `projection_checkpoints`
  and runs its DDL (with `users_view`) in one transaction behind an advisory
  lock, so concurrent starts do not race.

- **Breaking:** `arc-es-postgres` now uses `sqlx-core` and `sqlx-postgres`
  **0.9** (0.9.1 in `Cargo.lock`) instead of 0.8.6, so its `PgPool`,
  `PgConnection` and `Transaction` types are the same ones the `sqlx` 0.9
  facade re-exports. An application that depends on `sqlx` 0.9 (or a framework
  that does, such as laravel-rust 0.1.x) can pass its pool to
  `PostgresEventStore::with_pool`/`PostgresReadModelStore::with_pool` and share
  a transaction with Arc without a second sqlx version in the graph. The
  dependency stays split across the two driver crates, with no `sqlx` facade
  and no `sqlx-sqlite` in `Cargo.lock`; the `libsqlite3-sys` range and the
  Diesel/SQLite stack are unchanged. The `PostgresEventStore` function
  signatures are unchanged (constructors, `pool()`, `initialize_schema()`, the
  `EventStore` methods and `with_write_guard`/`WriteGuard`), but the sqlx types
  they accept are now 0.9 types. Per ADR 0002 a pre-1.0 breaking change bumps
  the minor version, so this release is **0.11.0**.
- **MSRV is now Rust 1.94**, required by sqlx 0.9. `Cargo.toml` declares
  `rust-version = "1.94"`; `arc-es-postgres` and the crates that can build it
  (`arc-stack`, `arc-web`) inherit it; the build images
  that were pinned to Rust 1.90 (`Dockerfile`,
  `tests/durable-audit/Dockerfile`, `tests/security/compose.yml`) now use
  `rust:1.94-slim-bookworm`. A new `msrv` CI job checks the workspace on Rust
  1.94 with the committed lockfile. A newly generated app needs Rust 1.95,
  because it resolves current dependencies (such as `parking_lot` 0.13)
  without a lockfile; `docs/getting-started.md` says so.
- `Cargo.lock` keeps one sqlx version: `cargo tree -i sqlx-core` shows only
  0.9.x. The Postgres driver still brings in neither the `sqlx` facade nor
  `sqlx-sqlite`, and `libsqlite3-sys` is unchanged through Diesel's range.

### Fixed

- Internal compile fixes for sqlx 0.9, with no behavior change. (1) `query`,
  `query_scalar` and `raw_sql` now take `impl SqlSafeStr`
  and no longer accept `&String`/`&str` built with `format!`; every dynamic
  statement (table names already validated by `check_ident`, allow-listed
  `CollectionOrder` fragments, and test-only schema setup and teardown in
  `arc-es-postgres` and `arc-stack`) is wrapped in `sqlx_core::sql_str::AssertSqlSafe`. Static SQL
  string literals are unchanged.
  (2) The `Database::Arguments` and `Database::Statement` associated types lost
  their `'q` lifetime parameter (the `Query<'q, DB, A>` and
  `QueryScalar<'q, DB, O, A>` structs keep it), and `Execute::sql` now returns
  `SqlStr`; this is transparent here because the shim re-exports the types and
  no query type or `Execute` impl is named explicitly. (3)
  `Connection`/`TransactionManager` return `impl Future` instead of
  `BoxFuture`; call sites are unchanged.

### Upgrade notes

- **SQLite apps add one migration** (web and Android):
  `migrations/2026-12-20-000001_create_projection_checkpoints/` with the SQL in
  `docs/upgrading.md`, then `make migrate`. Without it `arc serve` exits with
  a message naming the migration. Postgres apps need nothing: the next start
  creates the table. The first start after the upgrade rebuilds every
  projection once, atomically, in both bus modes. A database that already has
  checkpoint rows from a pre-release build of this change but no marker rows
  is also rebuilt once, at its next start. Supplied-stack and FFI callers should call
  `projection_engine.sync_all()` at startup instead of `rebuild_all()`.
- An application on sqlx 0.8 can no longer pass its `PgPool` or `PgConnection`
  to `PostgresEventStore::with_pool`, `PostgresReadModelStore::with_pool`,
  `with_write_guard` or `PostgresSessionStore`: the types come from a different
  sqlx version and do not unify. Move the application to sqlx 0.9 (and Rust
  1.94), or stay on Arc 0.10.x.


## 0.10.0 - 2026-12-19

### Added

- `arc new <name> --database sqlite|postgres` (default `sqlite`) makes a generated
  web application entirely SQLite or entirely PostgreSQL (ADR 0005). The choice is
  recorded as `const DATABASE` in `src/main.rs` (passed to the new
  `ArcAppBuilder::database`) and, for PostgreSQL, arc-web's `postgres` feature in
  `Cargo.toml`. A PostgreSQL application gets Postgres DDL migrations,
  `compose.yaml` with a development `postgres:16-alpine`, `make db-up` /
  `make db-down`, and a README note on the libpq build prerequisite.
  `--database` is rejected with `--android`.
- `arc plugin add auth-db` (and the `auth-db-session` / `auth-db-jwt` bundles)
  enables `arc-auth-db`'s `postgres` feature in a PostgreSQL application and
  registers `DbIdentityPlugin` with the resolved `DATABASE_URL`;
  `arc generate resource` writes a `JSONB` view migration there.
- `arc-es-postgres::PostgresSessionStore`: the JWT session-revocation registry on
  PostgreSQL, with a self-initializing `jwt_sessions` table.
- `arc-stack::config::DatabaseConfig` (re-exported by
  `arc_web::helpers::config`) is the one resolver for the database backend:
  the URL scheme decides, `DATABASE_DRIVER` is an optional assertion that must
  agree, PostgreSQL is never inferred without a URL, and a pinned application
  refuses the other backend. Also `DatabaseConfig::resolve_pinned`,
  `from_env_pinned`, `classify` and `sqlite_path`, `DatabaseDriver::try_parse`
  and `DatabaseDriver::from_url`.
- `arc-auth-db` supports PostgreSQL behind its new `postgres` cargo feature.
  `DbIdentityPlugin::new(url)` and `DbIdentityStore::new(url)` select
  PostgreSQL when the URL starts with `postgres://` or `postgresql://` and
  SQLite otherwise; setup creates the `users`, `roles`, `user_roles` and
  `browser_sessions` tables on either backend (exported as
  `POSTGRES_IDENTITY_ROLES_MIGRATION` and `POSTGRES_BROWSER_SESSIONS_MIGRATION`).
  Setup rejects a `DATABASE_DRIVER` that disagrees with the URL, with the shared
  resolver's error text (`DATABASE_DRIVER=postgres does not match DATABASE_URL,
  which names a sqlite database; set both to the same backend`). On PostgreSQL,
  concurrent first-time setups are serialized by advisory locks and create one
  first administrator.

### Changed

- `ArcAppBuilder::serve`, `setup_plugins`, `check_database_health`,
  `es_stack::build`, `arc-auth-db` setup and `arc console` all use the shared
  resolver and fail before connecting on an unknown `DATABASE_DRIVER`, an
  unknown `DATABASE_URL` scheme, or a driver that disagrees with the URL; these
  used to fall back to SQLite silently. An empty `DATABASE_DRIVER` counts as
  unset.
- A PostgreSQL application keeps its JWT sessions in PostgreSQL.
- `DatabaseConfig` lower-cases a PostgreSQL URL scheme once (`POSTGRES://` becomes
  `postgres://`), so `DatabaseConfig::url`, the generated `migrate` and the sqlx
  stores all receive a URL libpq and sqlx accept; the helper is
  `arc_stack::config::normalize_database_url`. A libpq key-value
  `DATABASE_URL` (`host=... dbname=...`) is rejected as unsupported instead of
  being opened as a SQLite file.
- `arc-auth-db` on SQLite: every connection sets `PRAGMA busy_timeout = 5000`,
  browser login verifies the password before taking the write lock, and the
  first-administrator bootstrap runs under `BEGIN IMMEDIATE`, so concurrent
  logins and setups wait instead of failing with `database is locked`, and
  concurrent first-time setups create exactly one administrator. Setup reads
  the administrator values (environment or prompt) before taking any lock.
- `DATABASE_URL` with a `sqlite://` scheme is rejected as an unsupported
  scheme; use a path or a `file:` URL.
- Generated `src/main.rs` resolves the database once and passes it to
  `migrate` and `setup_plugins`.
- PostgreSQL event stores built by `arc-stack` honour `EVENT_INTEGRITY_KEY` /
  `EVENT_INTEGRITY_KEY_ID`, so events are signed as on SQLite. Upgrade hazard:
  an existing PostgreSQL deployment that already sets `EVENT_INTEGRITY_KEY`
  over unsigned event history now fails appends with
  `IntegrityError::BrokenAt`. Unset the key, or start signing on a fresh event
  log, before upgrading; see `docs/postgres-setup.md`.

### Removed

- Breaking: `arc_web::helpers::config::session_store_url` and
  `DEFAULT_SESSION_DATABASE_URL`, and the `SESSION_DATABASE_URL` variable with
  its `database/sessions.sqlite` fallback. The JWT session registry uses the
  application's own database.

### Fixed

- `check_database_health` and the generated `migrate` handle a `file:` SQLite
  URL (prefix and `?query` stripped) instead of treating it as a literal path.
- A fresh `arc new` without `--ui` passes `cargo fmt --check`: the UI host
  placeholder no longer leaves a blank line in the `builder()` chain.

### Security

- Upgrade `serde_json` to 1.0.157 (RUSTSEC-2026-0649, RUSTSEC-2026-0650,
  RUSTSEC-2026-0659) and replace the yanked `serde`/`serde_core`/`serde_derive`
  1.0.229 and `pin-project-lite` 0.2.17.
- `async-nats` is built without its `nkeys` feature, which removes
  `curve25519-dalek` 4.1.3 (RUSTSEC-2026-0620) from the dependency tree; Arc
  connects to NATS by URL and never used NKey or JWT credentials.
- Upgrade Vite to 6.4.6 (GHSA-p4f5-76q4-ffq7, development server
  remote code execution).

### Upgrade notes

- `arc console` from a 0.10.0 CLI needs the application's `arc-web` at 0.10.0.
  In an application created by an earlier CLI, run `cargo update -p arc-web`
  (or raise the `arc-web` version in `Cargo.toml`) first.

### Known limitations

- The `arc-auth-db` identity store opens a connection per call, without a pool,
  and runs its queries and the Argon2 check on the Actix worker thread
  (follow-up).

## 0.9.6 — 2026-11-27

### Added

- `arc console` write helpers: `dispatch::<A>(command)` dispatches an aggregate
  command through `CommandBus<A>` on an in-process event bus with the
  projectors `src/main.rs` registers for `A`, so read models reflect the write
  at once; `dispatch_with::<A>(command, projectors)` names the projectors
  explicitly. Writes are replay-guarded per console session: irust reruns
  earlier statements on every evaluation, and a statement that already wrote
  returns its first result instead of dispatching again. The helpers refuse
  with `EVENT_BUS=nats` and are dropped with a warning when they do not
  compile against the application's Arc version.

### Security

- Upgrade `url` to 2.5.9 (RUSTSEC-2026-0592). The Security Audit temporarily
  ignores RUSTSEC-2026-0594 (`cookie` 0.16 private-cookie nonce reuse after
  `fork()`): Actix Web 4 pins `cookie` 0.16 and Arc never forks. The exception
  goes when Actix Web adopts `cookie` 0.18.3 or later.

## 0.9.5 — 2026-11-26

### Added

- `arc console` opens an irust REPL for the Arc application in the current
  directory. It generates a console crate under `target/arc-console/` that uses
  the application's dependencies at its locked versions, loads its `.env`,
  compiles its top-level modules in place (skipping, with a warning, any that
  only compile inside the application binary), and provides helpers such as
  `users()`, `rows(table)`, `stores()` and `block_on(future)`. irust stays an
  external tool (`cargo install irust`); the command refuses outside an
  application root and never modifies the application's sources, `.env` or
  database. See `docs/console.md`.

## 0.9.4 — 2026-11-21

### Fixed

- `arc-es-sqlite`: the first read on a new store, or on a replacement connection, no longer
  stalls for seconds under nonstop commits in rollback-journal mode. The first statement on a
  connection loads the schema and needs a shared lock on the file; it ran outside the queue
  (r2d2's `SELECT 1` check at check-out, and the stores' question about the journal mode), so
  it polled with SQLite's unfair busy retry. Pools built by the stores (`new`) now lend
  connections without r2d2's check-out test, and the journal mode is asked as a queued read,
  so that first read waits for one commit like any queued read. SQLite connections do not go
  stale, and Diesel still has r2d2 discard a connection left in a broken transaction.
  Measured with four tasks appending nonstop for 12 seconds (rollback journal, real disk,
  3 runs): the first `get` on a fresh `SqliteReadModelStore::new` took at most 8.4, 6.0 and
  4.0 s before, with 8 of 15 attempts over 500 ms, and at most 7.8, 21.9 and 36.7 ms after,
  with none over 500 ms.
- `arc-es-sqlite`: `SqliteAccessLogger` prepares each new connection (`PRAGMA synchronous`,
  which also loads the schema) after taking its turn as a writer instead of before, so a
  journal that shares a database file with other writers of the process no longer fails with
  a sink error on its busy timeout while they commit one after another.
- Limit: a pool passed to `with_pool` keeps the caller's policy. With r2d2's default
  `test_on_check_out(true)`, each new connection's `SELECT 1` still runs outside the queue and
  can stall up to the connection's busy timeout. Build such a pool with
  `test_on_check_out(false)` when the file is shared with heavy writers. Connections opened
  outside the stores are unchanged. No public API, journal mode, durability or busy-timeout
  setting changes.

## 0.9.3 — 2026-11-21

### Security

- `arc-es-postgres` depends on `sqlx-core` and `sqlx-postgres` 0.8 directly instead of the
  `sqlx` facade crate. The facade kept its optional MySQL and SQLite drivers in `Cargo.lock`,
  which pinned `libsqlite3-sys` to 0.30 (RUSTSEC-2026-0459) and carried `rsa`
  (RUSTSEC-2023-0071). Arc's lockfile now resolves `libsqlite3-sys` 0.40 through Diesel, and
  both `cargo audit` exceptions are removed. The public API is unchanged: `sqlx::PgPool`,
  `sqlx::PgConnection` and `sqlx::Transaction` in the facade are re-exports of the same
  types, so applications on `sqlx` 0.8 compile without changes.
- `arc-web` and the reference application declared the `sqlx` SQLite driver only for its
  effect of compiling SQLite from bundled source. They now request that directly
  (`libsqlite3-sys` with `bundled`), so SQLite is still built in rather than linked from the
  system. Arc's own SQLite tests use Diesel.
- `arc new --android` no longer generates code on the `sqlx` SQLite driver. The generated
  `rust/src/schema.rs` and resource tests use Diesel, and `rust/Cargo.toml` requests
  `diesel` (`sqlite`), `libsqlite3-sys` with `bundled` (Android has no system SQLite) and
  `tokio` (`rt`, `sync`) instead of `sqlx`, so a new project's lockfile resolves `libsqlite3-sys`
  0.40 and no `sqlx` crate. The schema, the `arc_schema_migrations` ledger, the statements
  and the signature of `schema::initialize(path)` are the same. Its implementation differs:
  Diesel blocks, so the work runs on Tokio's blocking pool, or on a plain thread when the
  future is polled outside a Tokio runtime, and a panic in it is resumed in the caller.
  Once started, the work runs to commit or rollback even if the future is dropped. The
  connection closes on drop, so a close error is no longer reported, and a path passed
  directly to `schema::initialize` is opened as Diesel opens it (a `sqlite://` prefix is
  stripped and `file:` URIs are honoured); paths that go through `CoreKey::sqlite_file`
  never have those forms.
- An Android project generated by an earlier release keeps the `sqlx` driver and
  `libsqlite3-sys` 0.30 in its own lockfile. `rust/src/schema.rs` is a managed skeleton file
  with a recorded block, so move it by hand: replace the `sqlx` line in `rust/Cargo.toml`
  with the three dependencies above, copy `rust/src/schema.rs` from a freshly generated
  project while keeping the entries of its `MIGRATIONS` list, change the `PRAGMA
  journal_mode` check in each `rust/tests/<resource>.rs` likewise, and refresh
  `rust/Cargo.lock`.
- An application's own `Cargo.lock` decides its `libsqlite3-sys`. One that also depends on the
  `sqlx` facade keeps `libsqlite3-sys` 0.30 until it drops the facade or moves to a release
  of it that accepts the patched line.

### Fixed

- `arc-es-sqlite`: sustained contention inside one process no longer ends in
  `database is locked`. SQLite makes a connection that finds the file locked poll for it, and
  the first to poll after a commit wins, so under continuous writes one caller could lose
  every retry for the whole 5-second busy timeout although nobody held the file for long.
  `SqliteEventStore`, `SqliteReadModelStore`, `SqliteSessionStore` and `SqliteAccessLogger`
  now queue among themselves, per database file, before they enter SQLite: writers take turns
  first-in, first-out. In rollback-journal mode reads run together and beside a writer until
  it commits; a commit gives the reads already running 20 ms to finish, and reads that arrive
  during it all run before the next commit. In WAL mode reads are not queued. The queue is
  shared by all stores and pools of the process that open the same file, under any spelling
  of its path, and is held on the blocking thread for one operation, never across an `await`.
  No public API, journal mode, durability or busy-timeout setting changes.
- Read-model upserts, deletes and truncates, publication acknowledgements, snapshot saves and
  session writes now run as one `BEGIN IMMEDIATE` transaction each, as appends already did,
  instead of a bare statement. The effect of each is the same.
- Unchanged, and still bounded by the busy timeout: contention with another process or with
  a connection opened outside these stores (including `arc-auth-db` and an application's own
  Diesel pool on the same file), and a read that outlasts the 20 ms. A writer always makes
  its own attempt; time it queued behind attempts refused by such a lock is taken off that
  attempt's busy timeout. A queued writer has no deadline of its own, only the bounded
  writers ahead of it. In-memory databases are not queued.
- Two effects on connections that share the file but are not these stores (`arc-auth-db`,
  an application's own pool, `arc-web`'s `get_connection`), compared with 0.9.2:
  - Under a write-heavy load on a fast file system they get fewer turns. Store writers hand
    the write slot to each other directly, so the file is seldom free when an outside
    connection polls for it. Measured on tmpfs, four store writers against one outside
    writer for 8 seconds: 56 outside writes instead of 231 with a 5-second busy timeout; with
    500 ms, 62 writes and 10 `database is locked` instead of 335 and 1.
  - When an outside lock is held longer than the busy timeout, each store writer is held to
    its own timeout, so more callers can see `database is locked` than before: 10 of 10
    instead of 2 of 10 were measured in review for a 700 ms lock with a 300 ms timeout.

## 0.9.2 — 2026-11-19

All fourteen reusable crates are published to crates.io.

### Added

- `arc-es-postgres`: optional in-transaction write guard. `PostgresEventStore::with_write_guard`
  installs a `WriteGuard` whose `check` runs as the first statement of every write
  transaction (appends, publication acknowledgements, snapshot saves) on the same
  connection, so its locks are held until Arc commits and a refusal persists nothing.
  Additive: without a guard behaviour is unchanged. With a guard, publication
  acknowledgements and snapshot saves run in an explicit transaction instead of a single
  auto-commit statement. PostgreSQL only; `arc-core` and `arc-es-sqlite` are unchanged.

### Security

- Upgrade `actix-web` to 4.20, `actix-http` to 3.22 and `actix-files` to 0.7 (workspace
  requirement `0.7.4`), clearing the RustSec advisories against the earlier releases.
  Applications that also depend on `actix-files` directly should move to 0.7.
- `libsqlite3-sys` RUSTSEC-2026-0459 remains open: the patched line needs sqlx 0.9 in every
  crate, which changes the public pool and connection types of the storage adapters. It is an
  explicit `cargo audit` exception until that migration.

## 0.9.1 — 2026-11-06

All fourteen reusable crates are published to crates.io.

### Security and reliability

- Contain public asset paths, bind password confirmation to the signed-in account,
  and ignore untrusted forwarding headers in request/login throttles.
- Keep profile/password CSRF tokens valid across retries and repeated saves;
  prevent Turbo from prefetching the reference app's Sign out action.
- Queue NATS publication atomically with event persistence and retry automatically
  after failures/restarts, preserving event IDs and at-least-once delivery.
- Reconcile authoritative projection state under reordered/concurrent delivery;
  retain hidden versioned deletion tombstones to prevent stale replay restoring users.
- Include the publication queue in generated web/Android migrations and update
  generated projectors to reconcile authoritative state.
- Fail the CI summary on every unsuccessful dependency, including coverage, and
  identify/lock/clean up the exact browser-test server process.

### Operations

Existing SQLite deployments must apply the new `event_publications` migration before
using durable NATS publication. Custom stores opt in through the additive durable
publication APIs; the default command-bus mode remains unchanged. Committed NATS
writes succeed when durably queued even if the immediate broker call fails. Proxy
users share the socket peer's rate-limit bucket; enforce per-client limits at the edge.
Deployment audit policy remains pending owner approval.

All fourteen reusable packages move together at 0.9.1; publication status is tracked
in [Published Packages](docs/packages.md).

## 0.9.0 — 2026-10-31

Published to crates.io. `arc-stack` and `arc-ffi` are published for the first time.

### Breaking changes (Phase 2 security hardening)

Details and migration steps: [Upgrading](docs/upgrading.md#phase-2-security-hardening-090--compatibility-notes).

- The `/ws` handshake fails closed unless the app configures an origin
  allowlist and a principal provider ([Upgrading](docs/upgrading.md#phase-2-security-hardening-090--compatibility-notes)).
- Room subscriptions outside `user:<id>` are silently dropped
  ([Upgrading](docs/upgrading.md#phase-2-security-hardening-090--compatibility-notes)).
- Postgres `events.payload` is rewritten from JSONB to JSON at startup
  ([Upgrading](docs/upgrading.md#phase-2-security-hardening-090--compatibility-notes)).
- Event timestamps are stored at whole-second precision
  ([Upgrading](docs/upgrading.md#phase-2-security-hardening-090--compatibility-notes)).

### Fixed

- `arc new` no longer lets inherited `GIT_DIR` and related variables (for example under a Git hook) redirect `git init` to the caller's repository.

### Security

- Update `actix-http` to 3.20.0 (zstd 0.14.3, zstd-safe 8.2.0) to fix RUSTSEC-2026-0391 and RUSTSEC-2026-0403 in the locked workspace and `cargo install --locked` CLI; downstream apps resolve their own lock.
- Repair the Cargo.lock and package-lock.json dependency audit findings.

### Added and changed

- Phase 2 security hardening: WebSocket origin and identity authorization, and
  projection event-origin controls (see `docs/phase-2-security-hardening.md`).

- Add `arc new --android`, `arc doctor --android`, and
  `arc generate resource --ffi` for native Android app scaffolding. Generated
  projects depend on the published `arc-core`, `arc-stack`, and `arc-ffi`
  crates pinned to the CLI's own version; `--arc-path PATH` or `ARC_PATH`
  opts into a local Arc checkout for framework development.

- Add headless `arc-stack` for shared event-sourced stack assembly and retain
  the existing `arc-web` stack/config public paths as re-exports.
- Add `arc-ffi` native adapter infrastructure with an owned async runtime,
  shared core registry, and UniFFI support; Android uses FFI only while web UIs
  are for web deployments.
- Add `ArcAppBuilder::register_aggregate_with_stack` and `SharedStack` so an
  application can share a caller-built event-sourced stack with its HTTP
  handlers. Limits: in-process event bus only (`EVENT_BUS=nats` fails at serve
  with an error naming the aggregate); the caller owns projection rebuild at
  startup; the stack and `DATABASE_URL`/`DATABASE_DRIVER` must name the same
  database.
- SQLite event-store and read-model connections now use a 5-second busy timeout.
  Appends acquire an IMMEDIATE write transaction before reading the current
  version, so competing writers queue instead of failing immediately. A lock
  held longer than 5 seconds can still fail. Journal mode remains unchanged;
  see [Upgrading](docs/upgrading.md).
