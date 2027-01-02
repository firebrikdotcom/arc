# Upgrading an Arc application

Arc is an upgradeable framework, not a clone-and-edit starter. The framework
lives in versioned crates you depend on; your application is a thin crate you
own. Upgrades are dependency bumps, not manual re-application of edits.

The normative contract for what Arc owns vs. what you own is
[ADR 0002](architecture-decisions/0002-framework-upgrade-contract.md). This guide is the
practical procedure.

## Ownership in one paragraph

- **Framework (Arc-owned, consumed by version):** `arc-core`, `arc-es-sqlite`,
  `arc-es-postgres`, `arc-es-nats`, `arc-stack`, `arc-web`, `arc-ffi`, and
  `arc-laravel` (for [Laravel for Rust](laravel.md) apps).
  `arc-stack` owns headless generic event-sourced stack assembly; `arc-web` is
  the Actix web adapter and keeps its prior stack/config imports as re-exports;
  `arc-ffi` supplies native async runtime and registry infrastructure. The
  Android app uses FFI only; web UIs are for web deployments. Never hand-edit
  these framework crates in an application.
- **Your app (`crates/arc-app`, package `arc`):** your domain aggregates,
  services, validation, controllers, routes, templates, and seeders. You plug
  them into the framework through
  `ArcApp::builder().register_aggregate::<YourAggregate>()`.

## How the app plugs into the framework

`crates/arc-app/src/main.rs` wires your app to the framework via the builder:

```rust
ArcApp::builder()
    .register_aggregate::<UserAggregate>()
    .register_projectors(user_projectors())  // your read-model projectors
    .snapshot_policy(user_snapshot_policy())  // optional; default snapshots every 5 events
    .register_routes(routes::config)          // your controllers/routes
    .serve(app_url, app_port)
    .await
```

You customize framework surfaces through hooks, never by editing framework
source:

| Surface        | How you customize it                                             |
|----------------|------------------------------------------------------------------|
| Routes         | `register_routes(cfg)` — mount your controllers                  |
| Aggregate      | `builder()` + `register_aggregate::<A>()` + projectors           |
| Snapshots      | `snapshot_policy(..)` (default: every 5 events; `Some(Disabled)` turns off) |
| Event handlers | Benthos handler manifests under `config/handlers/*.yaml` (ADR 0001) |

## Upgrade procedure

Choose the path of your application:

- [An application created with `arc new`](#an-application-created-with-arc-new);
- [This repository's sample application (`arc-app`)](#this-repositorys-sample-application-arc-app);
- a [Laravel for Rust](laravel.md) application: change the `arc-core` and `arc-laravel` versions in
  its `Cargo.toml` (see step 2 below), then run `cargo update -p arc-core -p arc-laravel`. Skip the
  steps of the two other paths; its own are in the Laravel guide,
  [from 0.4](laravel.md#moving-from-laravel-for-rust-04) or
  [from 0.2](laravel.md#moving-from-laravel-for-rust-02).

On every path, **read the release sections below** for each version that you pass, starting with
[To the next release](#to-the-next-release). They name what breaks, also for `arc-laravel`, and the
steps to take.

### An application created with `arc new`

1. **Upgrade the CLI**, so that `arc generate` writes code that matches the new crates:
   ```bash
   cargo install arc-web-cli --version 0.14.0
   arc --version
   ```
2. **Change the versions** of every `arc-*` dependency in `Cargo.toml`: `arc-core`, `arc-web`, and the
   ones that `arc plugin add` added (such as `arc-auth-db`, `arc-auth-session`, `arc-auth-jwt`,
   `arc-auth-rbac`). A breaking release of `arc-core` moves all of them, as in 0.14. A version such as `"0.13.1"` accepts only `0.13.x`, so
   `cargo update` alone never reaches a minor release such as 0.14, which may break the public
   API (ADR 0002).
   ```toml
   arc-core = "0.14.0"
   arc-web = "0.14.0"
   arc-auth-db = "0.14.0"   # and every other arc-* line
   ```
   Then update the lockfile. Do not name `arc-ffi` or other crates the application does not use:
   `cargo update -p` fails for them.
   ```bash
   cargo update
   ```
3. **Make the changes** that the release sections below list for your application. For 0.14, start
   with [Migrating to 0.14](migrating-to-0.14.md).
4. **Run the migrations.** With `arc-auth-db`, run `make setup` instead: it also runs the
   application's pending migrations and adds the tables that the plugin owns.
   ```bash
   make migrate      # or: make setup, with arc-auth-db
   ```
5. **Build and test:**
   ```bash
   make test
   ```

The `Makefile` of an `arc new` application has no `doctor`, `lint`, `e2e` or `benthos-config`
target. Those steps below are only for this repository's sample application.

### This repository's sample application (`arc-app`)

1. **Bump the framework crates** in `crates/arc-app/Cargo.toml` (and the
   workspace) to the new versions. Each `arc-*` crate has
   its own version ([Published Packages](packages.md)). On a breaking release, move every
   `arc-*` crate your application names together. For a minor release, change the versions first, as in step 2 above.

   ```bash
   cargo update -p arc-web -p arc-stack -p arc-ffi -p arc-core -p arc-es-sqlite
   ```
   Name only the crates your application uses.
2. **Run migrations**: framework-shipped Diesel migrations are forward-only.
   ```bash
   make migrate
   ```
3. **Regenerate machine-owned files** (Benthos runtime config, `schema.rs`):
   ```bash
   make benthos-config
   diesel print-schema > crates/arc-app/src/schema.rs   # if migrations changed
   ```
4. **Revalidate the ownership boundary and build:**
   ```bash
   make doctor      # ADR 0002 drift guard: framework/app boundary + generated files
   make lint
   make test
   make e2e         # Playwright end-to-end
   ```

If `make doctor` fails, you have either edited an Arc-owned file in place or a
generated file is stale — the message names the offending path. Re-generate or
revert the edit rather than working around it; hand-edits to Arc-owned files
void the upgrade promise.

## To the next release

### 0.13 to 0.14: API migration

0.14 breaks the public Rust API once, so that later releases can add error variants and request
fields without breaking applications again. **Follow [Migrating to 0.14](migrating-to-0.14.md)**: an ordered procedure
with a search command and an exact replacement for each change, and a table from each compiler error
to its fix. In short:

- `EventStoreError`, `CommandBusError`, `IntegrityError`, `AccessLogError`, `EventBusError` and
  `AuthError` are `#[non_exhaustive]`: every `match` on them needs a `_` arm (`E0004`).
- `AppendRequest` is `#[non_exhaustive]`: build it with `AppendRequest::new(..)` and `with_*`
  setters, and destructure it with `..` (`E0639`, `E0638`).
- `BatchAppendError` is `#[non_exhaustive]`, with `BatchAppendError::at` and `::whole`, and its
  `index` is an `Option<usize>` (`E0639`, `E0308`, `E0277`).
- `IdentityStore::create_user_as` and `role_history` are required (`E0046`).
- `CommandBus::transaction` returns the new `CommandBusError::CommittedDeliveryFailed` instead of
  `PublishFailed` when the transaction is saved and a delivery failed. `arc-web` answers it with 500
  and `"error":"CommittedDeliveryFailed"`. No compiler error.
- Android resources made with `arc generate resource --ffi` gain the errors `Duplicate` and
  `CommitUnknown`. No compiler error.
- Without a compiler error: SQLite applications add the migration `create_forgettable_payloads`;
  `ARC_EVENTS_APPEND_ONLY=false` never removes the trigger, and older generated applications add
  the `events append-only off` command; `arc-auth-db` refuses to start with an invalid
  `AUTH_BLOCK_OWN_ROLE_CHANGE` or without `role_changes`; `arc-laravel` returns `CommitUnknown` for a
  lost commit.

### What breaks

What breaks, each with its steps below:

- the Rust API changes above, in [Migrating to 0.14](migrating-to-0.14.md);
- code that builds an `ArcConfig` of `arc-laravel`;
- calls and implementations of `IdentityStore::set_roles`;
- applications with `arc-auth-db`: run `make setup` again, and create roles before you assign them;
- code, clients and tests that expect the old error of a repeated event id or of a commit whose
  connection was lost, or an empty 403;
- `arc generate resource --roles` with spaces, quotes or empty names.

### Logs

Add `arc_core=info,arc_es=info,arc_auth=info` to `RUST_LOG` in the `.env` of every environment, and
in `.env.example`: `make setup` builds a missing `.env` from it.

```dotenv
RUST_LOG=my_app=info,arc_web=info,arc_core=info,arc_es=info,arc_auth=info,actix_web=info
```

`my_app` is the package name in your `Cargo.toml`, with each `-` written as `_` (`my-app` becomes
`my_app`).

`RUST_LOG` shows only the names that it lists, and applications created with 0.13 or earlier list only
their own name, `arc_web` and `actix_web`. Without the new names, these errors and warnings are not
shown:

- `arc_core`: the personal fields of an event are missing, or a delivery failed;
- `arc_es`: the append-only trigger is still on although the setting is missing, or a start waits for
  another server's schema lock and looks as if it hangs;
- `arc_auth`: a browser session could not be read, saved or ended. (A value of
  `AUTH_BLOCK_OWN_ROLE_CHANGE` that is not allowed now stops the start instead.)

### Duplicate events

`EventStoreError` has a new variant, `DuplicateEvent { event_id }`: the append carries an event id
that is already stored. No database change is needed.

- To handle it, add an arm before the `_` arm that every `match` on `EventStoreError` now has:

  ```rust
  EventStoreError::DuplicateEvent { event_id } => { /* already stored: compare, then answer */ }
  ```

- `arc-web`'s `AppError` answers it with 409 and `"error":"DuplicateEvent"`. It used to be a 500 with
  "Storage error.".
- Code that recognised a repeated id by a `DatabaseError` and its text, or by a
  `ConcurrencyConflict` or `InvalidSequence` after sending the same event again, should match
  `DuplicateEvent`.
- Tests that append one `Event` value twice (a clone keeps its `event_id`) now get
  `DuplicateEvent`, also from `InMemoryEventStore`: create a new event for the second append.
- A custom `EventStore` should return it too; `arc_core::event_store::first_repeated_id` finds an
  id repeated inside one batch.

To let clients send a request again safely, see [Safe retries](command-bus.md#safe-retries).

### Several aggregates in one transaction

`CommandBus::transaction` is new and opt-in, and there is no database change. One new error also
concerns plain `dispatch` and `append`:

- `EventStoreError` has a new variant, `CommitUnknown { message }`: the connection was lost while the
  database was committing, so the events may or may not be stored. On PostgreSQL this used to be a
  `DatabaseError`. Code that sends a command again
  after a `DatabaseError` should ask `CommandBusError::is_commit_unknown()` first. See
  [Safe retries](command-bus.md#safe-retries).
- `arc-laravel` returns it too, for an append whose commit lost its answer (PostgreSQL and SQLite);
  before, it was a `DatabaseError`. See [the Laravel guide](laravel.md#mapping-expected-failures-to-http) for
  which errors count.
- A custom `EventStore` that sends its commit over a network should return it too.
- When the transaction is saved and a delivery fails, `transaction` returns the new
  `CommandBusError::CommittedDeliveryFailed`, not `PublishFailed`; see
  [step 6 of Migrating to 0.14](migrating-to-0.14.md#step-6-treat-committeddeliveryfailed-as-saved-after-commandbustransaction).
- A custom `EventStore` keeps compiling. To support transactions, implement `append_batch` and
  `transaction_scope` together. A wrapper around another store must forward both; without that,
  transactions through it fail with `EventStoreError::Unsupported`.
- Code that saves two aggregates with two `dispatch` calls and repairs a half-finished result can use
  it instead: see
  [Several aggregates in one transaction](command-bus.md#several-aggregates-in-one-transaction).

### Signing the actor

Nothing changes unless you set `EVENT_INTEGRITY_SIGN_ACTOR=true`, and there is no database change. To
use it:

1. Upgrade **every** process that reads the database, with the setting still off.
2. Then set it everywhere and restart them all.

An older Arc version cannot read events signed this way. One such event is enough: the older process
stops updating read models and publishing events, for every stream, and may not start again. It fails
with `Integrity validation failed: event 5 signature mismatch (aggregate_id: ...)`. Nothing is
damaged, and it works again once you upgrade it. So after the first such event you cannot go back to an older version; turning the setting
off does not change that. Also read [what it costs](integrity-chain.md#sign-the-actor): a signed
`actor_id` can never be anonymized or corrected.

For your code:

- `IntegrityError` has a new variant, `ActorSigningUnsupported`.
- Code that recomputes stored signatures with `sign_event` should call
  `arc_core::integrity::verify_event`, which knows both formats. The same goes for scripts that read
  `integrity_signature`: it can now start with `v2:`.
- A Laravel app that builds an `ArcConfig` by hand needs two new fields, `integrity_sign_actor` and
  `event_integrity_sign_actor` (`None` keeps the behavior).

### Append-only events table

Nothing changes unless you set `ARC_EVENTS_APPEND_ONLY=true`. There is no migration: Arc installs the
trigger at start. The setting only tightens: **no value removes the trigger**, not `false` and not
deleting the line. To remove it, run the app's one-shot command `events append-only off` (see
[Turn it off](append-only-events.md#turn-it-off)). Before you turn it on:

- Give every process the same value. A process without the setting, with `false`, or with an older Arc
  version leaves the trigger as it is and logs that it is on.
- Look for code, scripts and tests that run `UPDATE`, `DELETE` or `TRUNCATE` on `events`: they will
  fail. See [Change events on purpose](append-only-events.md#change-events-on-purpose).
- An application generated before 0.14 has no `events` command: add it with
  [step 10 of Migrating to 0.14](migrating-to-0.14.md#step-10-add-the-events-command-to-srcmainrs).
- Code written against a pre-release build of 0.14 that called
  `SqliteEventStore::apply_append_only(false)` or `PostgresEventStore::with_append_only(false)` to
  remove the trigger (tests that edit `events` by hand, for example) now leaves it in place, without a
  compiler error: call `remove_append_only()` instead ([step 9](migrating-to-0.14.md#step-9-replace-code-that-removed-the-append-only-trigger-with-false)).
- To go back to an older Arc version without the trigger, run `events append-only off` first.

### Access log in PostgreSQL

Nothing changes unless you set `ACCESS_LOG_DRIVER=postgres` (see
[Access logging](access-logging.md#save-entries-in-postgres)). The `access_log` table is created
at the next start; entries of an existing SQLite journal are not copied. If your database already
has a table named `access_log`, the server does not start with this driver.

`AccessLogError` has two new variants, `Unsupported` and `Database`. Your own `AccessLogger` keeps compiling; its `search` returns
`Unsupported` until you write one.

### Forgettable payloads

Nothing changes unless you set `ARC_FORGETTABLE_PAYLOADS=true` and choose fields. The two tables of the
fields, `event_personal_data` and `event_personal_erasures`:

- **SQLite:** come from a new Arc migration. An application created with `arc new` before 0.14 must add
  `migrations/2026-12-28-000001_create_forgettable_payloads/` with the `up.sql` and `down.sql` in
  [step 8 of Migrating to 0.14](migrating-to-0.14.md#step-8-add-the-forgettable-payloads-migration-sqlite), then run `make migrate`. Without them, a start with the
  setting on stops with "ARC_FORGETTABLE_PAYLOADS=true, but the tables event_personal_data and
  event_personal_erasures are missing"; with the setting off nothing changes. New applications and
  `arc-app` have the migration.
- **PostgreSQL:** no change: Arc creates them at the first start with the setting on.

To use it, follow
[Turn it on](forgettable-payloads.md#turn-it-on). Upgrade every process first, and do not go back to an
older Arc version after the first event with such fields: it would show markers as values.

For your code:

- `AppendRequest` has a new field, `personal` (empty unless set with `with_personal`). A store
  of your own that destructures it must refuse a request where it is not empty
  (`arc_core::personal::not_enabled()`), or save it.
- `EventStoreError` has a new variant, `PersonalDataMismatch { event_id }`.
- An event store of your own that wraps another one must forward `supports_personal_data`,
  `personal_data` and `erase_subject`.
- Projectors that an earlier `arc generate resource` or `arc new` made stop at the first erased name. The
  guide has [the function to replace](forgettable-payloads.md#a-generated-app). Do this before you
  choose fields.
- With the setting off, a command is refused when its payload has a top-level `$arc_personal` that looks
  exactly like Arc's. Other uses of that key keep working.

### Several resources with an API

In an app with more than one `arc generate resource ... --api`, only the first resource answered, and
the others gave 404. When the first one was generated with `--api-auth jwt` or `--roles`, the others
answered 401 or 403 instead, by the first resource's login and roles. Correct every existing resource before you generate another one: an old one that
is registered first also hides the new ones. Change its `src/domain/<resource>/api.rs`. The addresses
stay the same:

- in `config`: `web::scope("")` becomes `web::scope("/customers")`;
- above the handlers: `"/customers"` becomes `""`, and `"/customers/{id}"` becomes `"/{id}"`.

### Server hooks and refused writes

[Server hooks](server-hooks.md) are off until you use them. This changes for every application:

- All settings are checked before the plugins and the database. When two things are wrong, another error
  than before can come first. `EVENT_BUS=nats` in a build without the `nats` feature is reported there.
- At shutdown, the publication relay and the projection catch-up finish their pass before the last
  acknowledgements are saved. A stop can take up to ten seconds longer when one of them hangs.
- Saving the last acknowledgements is given up after ten seconds for each aggregate, with a warning. Their
  events may be delivered again.
- On PostgreSQL with `EVENT_BUS=nats`, a save of acknowledgements that takes longer than 30 seconds, also
  while the server runs, is given up and tried again. The log then has a warning with
  `the publication flush got no answer within 30s`.
- Dropping the future of `serve` closes the port. Before, Actix went on serving.
- At startup, the relay and the periodic catch-up start when the port is open, no longer while the
  other aggregates are still being prepared. A start that fails publishes nothing.
- An invalid `EVENT_INTEGRITY_*`, `ARC_EVENTS_APPEND_ONLY`, `ARC_FORGETTABLE_PAYLOADS` or
  `ARC_SCHEMA_LOCK_TIMEOUT_SECS` is an `ErrorKind::InvalidInput` of `serve` (before: `Other`), and its text no
  longer starts with `failed to initialize stores:`. Other errors of the stores keep that text and now
  have the kind of their cause.

Only when you use `refuse_writes_when`, standby or a write guard that returns
`EventStoreError::WritesRefused`: resource handlers that `arc generate resource` made earlier answer
a refused write like a wrong input, with 400 (`--api`) or 422 (`--ui`). Answer it with 503.

In the three `Err` arms of `src/domain/<resource>/api.rs`:

```rust
Err(error) if error.is_writes_refused() => HttpResponse::ServiceUnavailable().json(json!({ "error": error.to_string() })),
Err(error) => HttpResponse::BadRequest().json(json!({ "error": error.to_string() })),
```

In `src/domain/<resource>/ui.rs`, in the `Err` arms of `create` (with `"create"`) and `update` (with `"edit"`):

```rust
Err(error) => {
    let mut response = invalid_form(&registry, &req, &session, &form, &error.to_string(), "create");
    if error.is_writes_refused() {
        *response.status_mut() = actix_web::http::StatusCode::SERVICE_UNAVAILABLE;
    }
    response
}
```

In a route that erases a person, as in [Forgettable payloads](forgettable-payloads.md#a-generated-app), add
this before the other `Err` arm of `erase_subject`, with `use arc_core::event_store::EventStoreError;`:

```rust
Err(error @ EventStoreError::WritesRefused) => {
    return HttpResponse::ServiceUnavailable().json(json!({ "error": error.to_string() }))
}
```

Handlers that return `AppError` need no change.

### Android and offline work

Documentation only; nothing to change. See [Sending offline work](offline-queue.md) if your app
needs to send work done offline to a server.

### Roles for reading and changing

`RequireRoles` allows and refuses the same requests as before until you add `with_write_roles`. Two
things around a refusal change:

- The 403 now has a body: a page for browsers, JSON for API clients. Change tests that expect an
  empty body. To write the page yourself, see [The access denied page](ui.md#the-access-denied-page).
- Each refusal writes a `WARN` line with target `arc_web::roles`. Expect new lines if you alert on
  warnings.

To let some roles only read, see
[Separate roles for reading and changing](auth-plugins.md#separate-roles-for-reading-and-changing).
Look first for `GET` routes that change data: they count as reading.

`arc generate resource` is stricter. `--roles "viewer, editor"` and `--roles "my role"` are now
refused, and the error shows the list corrected (`viewer,editor`). Check resources you generated
earlier for a role that starts with a space:

```bash
grep -rnE 'RequireRoles::new\(&\[[^]]*" ' src/
```

A role other than `admin` and `user` must be created before you assign it; the command now reminds
you (see [Create a role](auth-plugins.md#create-a-role)). As
before, `--roles` needs `--api-auth jwt` or `--ui-auth session` in the same command. New: if the
command still leaves the API open (`--api --ui --ui-auth session`, no `--api-auth jwt`) or the browser
pages open (`--api --ui --api-auth jwt` without `arc-auth-session` in the application), it generates
with a warning. Check resources that you generated earlier with such a command: anyone can use the
open part.

Generated `--ui` applications serve their home page at `/`, not `/home`. In an existing
application, change `href="/home"` to `href="/"` in `resources/views/layouts/public.html`,
`resources/views/errors/403.html`, `resources/views/errors/404.html` and
`resources/views/errors/500.html`, unless you added a `/home` route. Do it in `errors/403.html`
before you register it as [the access denied page](ui.md#the-access-denied-page).

### Role history

Only for applications with `arc-auth-db`:

1. **Run `make setup` again** on each database, with the new version and before you serve it. It
   adds the `role_changes` table, and also runs the application's pending migrations. Until then, the server does not start:
   ``plugin auth-db cannot start: the role_changes table is missing; run `make setup` to create it``. If you manage
   the PostgreSQL schema yourself, apply `arc_auth_db::POSTGRES_ROLE_CHANGES_MIGRATION`.
2. **Say who changes roles.** `set_roles` has a third argument:

   ```rust
   store.set_roles(&id, &roles).await?;                                   // before
   store.set_roles(&id, &roles, &RoleActor::User(admin.id.clone())).await?;  // after, in a handler
   store.set_roles(&id, &roles, &RoleActor::System).await?;               // after, in a seeder
   ```

   `create_user` is unchanged and records the system. In a handler, use `create_user_as`.
3. **Create roles before you assign them.** `set_roles` and `create_user` used to ignore a role that
   does not exist and report success. They now fail with `AuthError::UnknownRoles` and change
   nothing. See [Create a role](auth-plugins.md#create-a-role).

`AuthError` has two new variants, `UnknownRoles` and `OwnRoleChange`. `set_roles` with the roles a user already has no longer ends their
browser sessions; to sign someone out everywhere, change their password or deactivate them.

Your own `IdentityStore` needs the new `set_roles` argument, and you must implement `create_user_as`
and `role_history` ([step 5 of Migrating to 0.14](migrating-to-0.14.md#step-5-implement-create_user_as-and-role_history-in-your-identitystore)). If your store keeps no history, `create_user_as` may call `create_user`, and
`role_history` may return `Ok(vec![])`. Either way, `set_roles` must return `AuthError::UnknownRoles`
for a role that does not exist, and change nothing.

Changes made directly in the database are not recorded. To refuse administrators changing their own
roles, set `AUTH_BLOCK_OWN_ROLE_CHANGE=true`. A value other than `true`, `false`, `1`, `0` or empty
stops the start (``plugin auth-db cannot start: invalid AUTH_BLOCK_OWN_ROLE_CHANGE `ture`; expected true or false``):
check the value in every `.env` before you upgrade.

A plugin of your own can refuse a start the same way, with the new `ArcPlugin::check` hook. Its default
does nothing, so existing plugins compile unchanged: see
[Checks before a start](auth-plugins.md#checks-before-a-start-for-plugin-authors).

Optional, for the pages to read well: add these rules to your `public/styles.css`. They are in the
`public/styles.css` of a new `--ui` application.

- On a phone, the history table shows each row as a block, instead of scrolling sideways:

  ```css
  @media (max-width: 40rem) {
    .data-table--stack, .data-table--stack tbody, .data-table--stack tr { display: block; }
    .data-table--stack thead { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
    .data-table--stack tr { padding: .5rem 1rem; border-bottom: 1px solid var(--border); }
    .data-table--stack tr:last-child { border-bottom: 0; }
    .data-table--stack td { position: relative; display: block; min-height: 1.9rem; padding: .35rem 0 .35rem 7.25rem; border: 0; overflow-wrap: anywhere; }
    .data-table--stack td::before { content: attr(data-label); position: absolute; left: 0; color: var(--ink-muted); font: 800 .68rem var(--mono); text-transform: uppercase; }
  }
  ```

- Role names show in the letter case they are stored in (`Admin` and `admin` are different roles),
  a long user name wraps in the page heading and the breadcrumbs, and a field that a form error
  scrolls to stays below the top bar:

  ```css
  .badge--verbatim { text-transform: none; }
  .page-head h1, .breadcrumbs { overflow-wrap: anywhere; }
  .field input { scroll-margin-top: 6rem; }
  ```

## Compatibility notes

The `arc-web::helpers::es_stack` and related public config paths remain
source-compatible re-exports of `arc-stack` items. The extraction is additive;
it ships in 0.9.0, published to crates.io. `arc-ffi` is a native adapter and
does not imply an Android web UI.

The 0.9.0 SQLite behavior change sets a 5-second busy timeout on every new or
replacement event-store and read-model connection. Appends acquire an IMMEDIATE
write transaction before reading the current version, so competing writers
queue instead of failing immediately. A write waits while another connection
holds the lock; it can still fail if the lock remains held longer than 5
seconds, such as during a long transaction or by another process. Journal mode
is unchanged (WAL is not enabled). This changes contention latency and lock
acquisition behavior; it ships in 0.9.0, published to crates.io.

Since 0.9.3 the `arc-es-sqlite` stores queue their operations first-in,
first-out per database file inside one process (writers take turns; in
rollback-journal mode reads wait only for a commit), because SQLite's busy retry is not fair and sustained contention
longer than the timeout could starve one caller into `database is locked`. No
API or setting changes. The busy timeout still bounds locks held by another
process or by connections opened outside these stores
(`arc-auth-db`, an application's own pool); see the `arc-es-sqlite` README.

Release 0.11.0 (a breaking minor per ADR 0002) moves
`arc-es-postgres` to sqlx 0.9 and raises the minimum Rust version to 1.94. An
application on sqlx 0.8 can no longer pass its `PgPool` or `PgConnection` to
`PostgresEventStore::with_pool`, `PostgresReadModelStore::with_pool`,
`with_write_guard` or `PostgresSessionStore`, because the two sqlx versions'
types do not unify. Move the application to sqlx 0.9 and Rust 1.94, or stay on
Arc 0.10.x.

After 0.11.1, `PostgresEventStore::initialize_schema()` (and so `migrate`) no
longer rebuilds `idx_events_aggregate` on every call; a correct index is left
alone and appends are not blocked. Nothing to do. A database whose index is
missing, has the `(aggregate_id, sequence)` shape of databases created before
0.6, or is INVALID gets it rebuilt once with `CREATE INDEX CONCURRENTLY`, which
waits for transactions already open. A database from before 0.6 also has its
old unique constraint `events_aggregate_id_sequence_key` replaced once, under an
ACCESS EXCLUSIVE lock that blocks reads and writes while the new unique index
builds, so appends keep going only on databases already at 0.6 or later; see
[Postgres setup](postgres-setup.md#locks-and-index-builds-during-initialize_schema).

### arc-laravel 0.13 → 0.14 (Laravel for Rust 0.7.0): breaking changes

**Only applications that use `arc-laravel` are affected.** `arc-laravel` 0.14 requires Laravel for
Rust 0.7.0 (`laravel-rust = "=0.7.0"`) and no longer runs on 0.4.0. Move `arc-core` with it. Laravel
itself changed: your own writes outside a transaction can now run twice after a lost connection.
Follow the steps in [Moving from Laravel for Rust 0.4](laravel.md#moving-from-laravel-for-rust-04),
and see [To the next release](#to-the-next-release) for the changes in Arc's own types.

### 0.12 → 0.13 (arc-laravel on Laravel for Rust 0.4.0) — breaking changes

**If your application does not use `arc-laravel`, only the version numbers change.** Bump them
and you are done.

`arc-laravel` 0.13.0 requires Laravel for Rust 0.4.0 (`laravel-rust = "=0.4.0"`) and no longer
runs on 0.2.0. Types are renamed, and the new SQLite defaults can lose committed events in a power
loss unless you set `synchronous=full`. Follow the steps in
[Moving from Laravel for Rust 0.2](laravel.md#moving-from-laravel-for-rust-02).

0.13.1 is compatible with 0.13.0. Bump the version numbers; nothing else changes.

### Transient-error retry (0.12.0) — breaking changes

The command bus now runs a command again when the database was busy (SQLite
"database is locked", PostgreSQL `40001`, `40P01` or `55P03`). This changes the
public API, so the release that ships it is a minor bump (`0.12.0`).

- **Commands must be `Clone`.** `CommandBus::dispatch` (and
  `LaravelCommandBus::dispatch`) require `A::Command: Clone`. Add
  `#[derive(Clone)]` to each command type. `dispatch_once` runs one attempt
  without the bound.
- **`handle` may run more than once** for one dispatch. Keep it free of side
  effects (no emails, HTTP calls or counters there); do side effects in event
  handlers, which still run once per committed event.
- **`EventStoreError::Transient`.** Busy errors from `arc-es-sqlite`,
  `arc-es-postgres` and `arc-laravel` are `Transient` instead of
  `DatabaseError`; the message and `Display` text are unchanged. Exhaustive
  `match`es on `EventStoreError` need an arm; code that matched
  `DatabaseError { message }` containing "locked" should call
  `error.is_transient()`. Custom stores can return
  `EventStoreError::transient(..)` for their own retryable failures.
- **Retries need a Tokio runtime with timers.** The pause between attempts uses
  `tokio::time::sleep`: a host that builds its own runtime must enable the time driver
  (`enable_all()`), or call `.with_retry_policy(RetryPolicy::disabled())`; otherwise the first
  transient error panics ("timers are disabled") instead of returning an error.
- **Your own retry loops** around `dispatch` can go: the bus retries up to 5
  times by default and starts no retry after 15 s (the last attempt can add up
  to the busy or lock timeout). Around a whole transaction use
  `arc_laravel::transaction` (or a loop on `arc_laravel::is_retryable`), because the bus never retries inside one in
  `arc-laravel`, whether through `LaravelCommandBus` or a plain `CommandBus` on
  its store (`EventStore::retry_allowed`). Set `ARC_BUSY_RETRY_ATTEMPTS=0` (or
  `.with_retry_policy(RetryPolicy::disabled())`) to turn retrying off;
  `ARC_BUSY_RETRY_MAX_MS` and `ARC_BUSY_RETRY_BUDGET_MS` tune it. An invalid
  value stops startup.
- **`arc-laravel`:** a standalone append makes one attempt instead of three;
  the bus retries instead. `ArcConfig` has three new public fields
  (`busy_retry_attempts`, `busy_retry_max_ms`, `busy_retry_budget_ms`), so a
  struct literal needs them.

### Automatic snapshots (0.12.0) — breaking changes

The command bus now snapshots every aggregate by default, once five events have
accumulated since its last snapshot. Arc is beta, so there is no compatibility
shim; update applications as follows.

- **`Aggregate: Serialize + DeserializeOwned`.** Every aggregate must derive
  `Serialize` and `Deserialize` (add `serde` with the `derive` feature if the
  crate lacks it). Hand-written `to_snapshot`/`from_snapshot` that only call
  `serde_json` can be deleted; the trait defaults do the same. Bump the new
  `const SNAPSHOT_REVISION: u32` (default `1`) whenever `apply` or a field's
  meaning changes.
- **`None` now means "snapshot every 5 events".** `SnapshotPolicy::default()`
  and `CommandBus::new` use `EveryNEvents(5)`. A policy of `None` passed to
  `arc_stack::es_stack::apply_snapshot_policy`/`build`/`build_with_driver`,
  `ArcAppBuilder::snapshot_policy(None)` (or no call at all), or
  `arc_ffi::build_stack` keeps that default. It used to mean "disabled". An app
  that copied the old `user_snapshot_policy()`, which returned `None` for
  `USER_SNAPSHOT_INTERVAL_EVENTS <= 0`, silently switches from disabled to
  every 5 events. Return `Some(SnapshotPolicy::Disabled)` to opt out, as the
  current `crates/arc-app/src/main.rs` does.
- **`USER_SNAPSHOT_INTERVAL_EVENTS`** now defaults to `5` (was `50`).
  Use `EveryNEvents(1)` (or `USER_SNAPSHOT_INTERVAL_EVENTS=1`) for a snapshot
  with every command. `0` or less disables snapshots only with the new
  `main.rs` mapping above.
- **Keeping 0.11.2's snapshots exactly.** In 0.11.2 a bus without a policy
  wrote no snapshots, and an aggregate was snapshotted only when it overrode
  `to_snapshot`. Pass `Some(SnapshotPolicy::Disabled)` (or call
  `.with_snapshot_policy(SnapshotPolicy::Disabled)`) wherever you passed `None`
  or built a `CommandBus::new` without a policy; set
  `USER_SNAPSHOT_INTERVAL_EVENTS=50` to keep the old interval of the user
  aggregate; and give an aggregate that never overrode `to_snapshot` a
  `to_snapshot` that returns `None`.
- **Stored format.** Snapshots are stored as `{"revision": R, "state": ...}`;
  with `EVENT_INTEGRITY_KEY` set, SQLite and Postgres add `mac` and `key_id`.
  Snapshots written by earlier versions do not match and are ignored once: the
  next command replays the stream and rewrites the snapshot. No migration is
  needed.
- **Store implementers.** `EventStore` gains defaulted `append_request` and
  `acknowledge_publications`. `save_snapshot` must not replace a stored snapshot
  with a lower version (the bundled stores enforce this).

### Event delivery timing and cursor publication (0.12.0)

Default behaviour is unchanged: event handlers, projections and the publication
acknowledgement still run before `dispatch` returns. Things to know:

- **Opt-in background delivery.** `ARC_EVENT_DELIVERY=after_response` (or
  `CommandBus::with_delivery(Delivery::AfterResponse)`) returns from `dispatch`
  as soon as the event commits and runs the main event bus afterwards. See
  [Command Bus → Delivery timing](command-bus.md#delivery-timing) for its
  trade-offs (stale read models outside the before-response bus, redelivery
  after a crash).
- **Projections moved to a before-response bus.** `ArcAppBuilder` and
  `arc_stack::es_stack::build`/`build_with_driver` now register the projection
  engine with `CommandBus::with_before_response`; the main bus starts empty.
  `CommandBus::event_bus()` therefore no longer reaches the projection engine;
  use `before_response_bus()`, and relay with
  `CommandBus::relay_pending_publications` so both buses are delivered.
- **Publication markers retired.** `arc-es-sqlite` and `arc-es-postgres` no
  longer write `event_publications` rows; pending events are found after a
  per-type cursor (`event_publication_cursors`, `event_publication_acks`). Run
  the SQLite migrations (`2026-12-06-000001_convert_publication_markers`
  converts leftover markers); Postgres converts them on every
  `initialize_schema` that finds some. A type's cursor is lowered below its
  oldest marked event when needed, so no marked event is lost. During a rolling
  upgrade from a marker-writing version, a marker an old node writes is
  converted at the next start of a new node: start (or restart) one new node
  after the last old node has stopped. The SQLite down migration rebuilds a
  marker for every event still pending, so a downgrade keeps them.
  Generated apps created before the cursor tables existed need the
  `2026-12-05-000001` and `2026-12-06-000001` migrations copied in. They are
  dated before 0.11.0's `2026-12-20-000001_create_projection_checkpoints`;
  Diesel runs every migration not yet applied, whatever its date, so an app
  already on 0.11 applies them with its next `make migrate`.
- **Acknowledgements are buffered.** `acknowledge_publication(s)` no longer
  writes; a background flush persists them every 250 ms (retried while it
  fails). Call `flush_publication_cursor()` (or `CommandBus::flush_publications()`)
  before a process stops. On Postgres the `WriteGuard` now runs once in each of
  a flush's two transactions instead of once per acknowledgement: the first
  writes the acknowledgements, the second moves the cursor and briefly takes
  `LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE` with a 50 ms `lock_timeout`.
  The second is always READ COMMITTED, so it never moves the cursor past an
  append that committed while it waited; the acknowledgements stay committed
  when the lock times out. `initialize_schema` builds
  `idx_events_type_id` with `CREATE INDEX CONCURRENTLY`, after creating every
  table, and runs its DDL one
  process at a time (an advisory lock held by a connection of its own, so a
  setup cut off by a startup timeout releases it). A start that waits for
  another process's setup keeps waiting with no limit by default and logs a
  warning every 30 seconds naming the session that holds the lock (pid,
  `application_name`, state, how long, its query). Set
  `ARC_SCHEMA_LOCK_TIMEOUT_SECS` to a whole number of seconds to make a longer
  wait an error that names the holder; an invalid value fails setup before it
  takes the lock. arc-laravel's migration waits under the same lock and variable. Code that builds `PostgresEventStore` itself can pass
  `with_schema_lock_policy(SchemaLockPolicy::default().with_timeout(...))`.
- **Every event after a type's cursor is published.** Under `EVENT_BUS=nats`,
  events of a durably published type written by seeders, `migrate --seed` or
  `arc console` are now relayed to NATS too.
- **Grace window.** `pending_publications` skips events younger than 5 seconds
  (`with_publication_grace(Duration::ZERO)` in tests).
- **Store implementers.** `EventStore` gains a defaulted `flush_publications`.

### Projection checkpoints (0.11.0) — upgrade steps

`arc serve` no longer clears and replays every read model at every start
([ADR 0006](architecture-decisions/0006-projection-checkpoints.md)). Each
projection keeps a checkpoint per aggregate in a new `projection_checkpoints`
table, and `ProjectionEngine::sync_all()` reads only the events past them.
`arc serve` runs `sync_all()` at every start with the in-process bus and with
`EVENT_BUS=nats` alike, before it connects the bus; under NATS that applies
projector version bumps and catches up events Benthos dead-lettered.

- **SQLite web and Android apps** own their `migrations/`. Add
  `migrations/2026-12-20-000001_create_projection_checkpoints/up.sql`:

  ```sql
  CREATE TABLE projection_checkpoints (
      projection     TEXT   NOT NULL,
      version        BIGINT NOT NULL,
      aggregate_type TEXT   NOT NULL,
      aggregate_id   TEXT   NOT NULL,
      last_sequence  BIGINT NOT NULL,
      PRIMARY KEY (projection, aggregate_type, aggregate_id)
  );
  ```

  and `down.sql`: `DROP TABLE IF EXISTS projection_checkpoints;`. Then run
  `make migrate`. (An Android app adds the same folder under
  `rust/migrations/` and lists it in `rust/src/schema.rs`.) Without the table
  `arc serve` exits with `projection_checkpoints table is missing; apply the
  Arc migration create_projection_checkpoints`; it never falls back to the old
  rebuild.
- **Postgres apps:** nothing to do. `PostgresReadModelStore::initialize_schema`
  creates the table at the next start.
- **First start after the upgrade:** no checkpoints exist yet, so every
  projection is rebuilt once, in one transaction; readers keep seeing the old
  rows until it commits. Later starts only catch up. Each rebuild also writes
  one marker row for the projection (`aggregate_type = ''`,
  `aggregate_id = ''`, `last_sequence = 0`, `version` = the projector version);
  startup decides from it whether the projection is built, so a projection
  with no handled events yet is built once, not at every start. A database
  that already has checkpoint rows but no marker rows (from a pre-release
  build of this change, or rows a live event wrote after a failed first
  rebuild) is rebuilt once more at its next start.
- **Changing a projector:** bump `Projector::version()` (default `1`) when
  `apply` changes in a way that requires existing rows to be rebuilt. The next
  start rebuilds that projection once. A projection's `name()` is its
  checkpoint identity: renaming it rebuilds it under the new name, and the old
  name's rows stay in `projection_checkpoints` until you delete them.
- **Periodic catch-up:** `arc serve` now runs `ProjectionEngine::catch_up_all()`
  every `ARC_PROJECTIONS_CATCH_UP_SECS` (default 60; `0` disables it) in both
  bus modes, including supplied stacks. It only catches up (no rebuilds); see
  [Configuration](configuration.md#periodic-projection-catch-up).
- **`Projector::init` is now called:** the engine runs it once per engine
  before a projection's first sync, catch-up, rebuild or processed event (it
  was documented but never called). Make an `init` you implemented idempotent
  (`CREATE TABLE IF NOT EXISTS`); a failure returns the new
  `ProjectionError::InitFailed`, which breaks exhaustive matches.
- **Supplied stacks and FFI hosts** that call `rebuild_all()` at startup
  should call `sync_all()` instead and log its `SyncReport`. `rebuild_all()`
  still forces a full rebuild, now atomically.
- **Startup failures:** `sync_all()` returns `Err` (and `arc serve` exits) on
  duplicate projection names in one registration, a missing checkpoint table,
  a failed read, or a failing `Projector::init`. `arc serve` also fails
  before any connection when two aggregate registrations register projectors
  with the same name (they would share checkpoints): rename one of them. A projector error for one projection or aggregate is
  reported in `SyncReport::failures`, logged, and startup continues with the
  last committed state.
- **Rolling back a projector version:** an older binary never overwrites rows
  a newer `Projector::version()` wrote. In-process it skips those events with
  a warning (the command still succeeds; the event is applied by the next
  periodic catch-up pass of an up-to-date instance, the aggregate's next
  event, or the next start of an up-to-date instance); its startup sync reports the
  projection as `VersionAhead` and leaves it alone. To serve the older
  version's read model, start once with `ARC_PROJECTIONS_REBUILD=<name>` (or
  `all`), then remove the variable; see
  [Troubleshooting](troubleshooting.md#a-projection-reports-versionahead).
- **Events with an empty `aggregate_type` or `aggregate_id`** are now refused
  at append (`EventStoreError::InvalidStreamIdentity`) by every built-in
  store: the empty pair is the projection marker's key. A legacy event log
  that already holds such rows makes the rebuild of any projection that
  handles their event type fail. Find them before upgrading:

  ```sql
  SELECT aggregate_type, aggregate_id, sequence, event_type
  FROM events
  WHERE TRIM(aggregate_type) = '' OR TRIM(aggregate_id) = '';
  ```

  The event log is append-only, so move such streams with a deliberate data
  migration (or drop that event type from the projection's `handles()`) rather
  than editing rows in place.
- **Breaking API details:** exhaustive matches on `ReadModelError` gain
  `Conflict` and `Unsupported`, on `ProjectionError` `VersionAhead`, on
  `EventStoreError` `InvalidStreamIdentity`. Custom
  `EventStore`, `ReadModelStore` and `Projection` implementations compile
  unchanged and keep clear-and-replay (no checkpoints).

- **SemVer:** each crate has its own version (up to 0.13.1 they moved in lockstep).
  Before 1.0 a patch bump is compatible; a minor bump may break the public API surface defined in ADR 0002.
- **Event envelopes** evolve additively within an `envelope_version`.
- **Handler manifests** reject unknown keys at generation time, so a manifest
  that references a removed capability fails fast at `make benthos-config`.

### Phase 2 security hardening (0.9.0) — compatibility notes

This release changes runtime behaviour. It is 0.9.0 rather than a patch
release because Phase 2 includes these breaking changes (decision U-9). Read
all four items before upgrading.

**1. `/ws` fails closed unless the app configures it.** The `ws_handler` in
`arc-web` now checks every handshake before upgrading:

- A missing, `null`, malformed, repeated, or unlisted `Origin` header gets 403.
  The allowlist is empty by default, and Arc never derives it from `Host`,
  forwarded headers, or `APP_URL`.
- If no `WebSocketPrincipalProvider` is registered, or the identity store
  cannot be reached, the handshake gets 503.
- A missing, expired, revoked, or inactive browser identity gets 401. The
  cached `SessionUser` in the cookie no longer counts as authentication.

An app that serves `/ws` must register an origin allowlist and a principal
provider. The session-auth plugin registers the provider; it checks the
browser's session handle against the identity store (for example the one
`arc-auth-db` registers):

```rust
use std::sync::Arc;
use arc_web::websocket::security::WebSocketOriginAllowlist;

ArcApp::builder()
    .register_data(Arc::new(WebSocketOriginAllowlist::new(["https://app.example.test"])?))
    .register_plugin(arc_auth_session::SessionAuthPlugin)
    // identity-store plugin, aggregates and routes as usual
```

An app that does not need sockets should stop mounting `/ws` and stop opening
a socket from its pages; otherwise browsers retry the failed handshake
forever. The reference app (`crates/arc-app`) does this: its pages subscribe
to no room, and its login keeps no server-side session handle a provider could
check. See [WebSocket security](websocket-security.md).

**2. Room subscriptions outside `user:<id>` are dropped without an error.**
`WsServer::new()` now uses `OwnUserRoomPolicy`: a connection may join only
`user:<its verified user id>`. Any other `subscribe` is ignored and the client
gets no error, so broadcasts to shared rooms simply stop arriving. To allow
other rooms, implement `WebSocketRoomPolicy` and register your own server,
which replaces the default one:

```rust
use arc_web::websocket::server::WsServer;

let server = WsServer::with_room_policy(Arc::new(MyRoomPolicy)).start();
builder.register_data(Arc::new(server))
```

**3. Postgres: `events.payload` is rewritten from JSONB to JSON at startup.**
`PostgresEventStore::initialize_schema()` runs on every app start with
`DATABASE_DRIVER=postgres`, and in `arc migrate`. It now converts the column
so payloads keep their exact JSON text (number formatting and key order),
which signature checks and exact event comparison need. Read-model and
snapshot columns stay JSONB.

- The conversion runs `ALTER TABLE events ALTER COLUMN payload TYPE JSON`. It
  rewrites the whole `events` table and rebuilds its indexes under an
  `ACCESS EXCLUSIVE` lock, so every read and write of `events` waits until it
  finishes. The time grows with the table size; measure it on a copy of
  production data first.
- It runs only while the column is still JSONB. Once converted, startup does a
  catalog lookup and nothing else: no rewrite and no long lock.
- It is one way. Arc does not convert the column back.
- Any index that only works on JSONB (for example a GIN index on
  `events.payload`) makes the conversion fail, and the app then refuses to
  start. Check before upgrading:

  ```sql
  SELECT pg_get_indexdef(indexrelid) FROM pg_index
  WHERE indrelid = 'events'::regclass
    AND pg_get_indexdef(indexrelid) ILIKE '%payload%';
  ```

Recommended procedure: back up the database, schedule a maintenance window,
drop or replace any JSONB-only index on `events.payload`, run `arc migrate`
once from a single instance, and only then start the new version everywhere.
New instances started together against an unconverted table queue on the same
lock.

**4. `CommandBus` truncates `Event.timestamp` to whole seconds.** The SQLite
and Postgres stores have always stored the event timestamp in seconds. Before
this release, `CommandBus` published and returned the millisecond value while
the store kept seconds, so the published event did not match the stored one.
Projection delivery now compares the full event with the stored copy, and that
mismatch would reject valid deliveries. `CommandBus` therefore rounds the
timestamp down to the second before it appends, publishes, or returns events.
`InMemoryEventStore` (the `test-utils` store) applies the same rounding on
append, so tests see what the real stores return.

Effect on consumers: `Event.timestamp` from `dispatch`, from event handlers,
and from published events is always a whole second (a multiple of 1000 ms).
Use `sequence` for ordering, and `audit.timestamp_utc_us` when you need
sub-second time. A producer that calls `EventStore::append` and then publishes
the same events itself must round them with
`Event::with_stored_timestamp_precision()` first, or projection delivery
rejects them.

### 0.3 to 0.4

`Event::new` now takes a named-field `NewEvent` parameter struct. Replace
positional construction:

```rust
Event::new(NewEvent {
    aggregate_type: "Product",
    aggregate_id: product_id,
    sequence: next_sequence,
    event_type: "ProductCreated",
    payload,
})
```

Import both types with `use arc_core::event::{Event, NewEvent};`.
