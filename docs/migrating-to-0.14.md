# Migrating an application to Arc 0.14

Arc 0.14 breaks the public Rust API once, on purpose, so that later releases can add error variants
and request fields without breaking applications again
([ADR 0009](architecture-decisions/0009-actor-signing-and-event-store-errors.md#non-exhaustive-public-types-owner-decision)).
This page is the mechanical procedure: follow the steps in order. Each step says how to find every
affected place and what to write there. It is written so that a person or a coding agent can follow it
without making choices.

The other changes of the release (settings, migrations, `make setup`, logs, CSS) are in
[Upgrading: To the next release](upgrading.md#to-the-next-release). Do those too.

## Before you start

- Commit or stash your work, so that every change below is one reviewable diff.
- Run every command from the application's root folder (where its `Cargo.toml` is). In an Android
  application (`arc new --android`), the Rust code is in `rust/`: run the Rust steps there.
- The search commands use `grep` on every `.rs` file outside `target/`. A search that prints nothing
  means that the step does not concern your application: go to the next step.

## Step 1: move to the new versions

1. Upgrade the CLI, so that `arc generate` writes code for 0.14:
   ```bash
   cargo install arc-web-cli --version 0.14.0
   ```
2. In `Cargo.toml`, set every `arc-*` dependency to `"0.14.0"` (for example `arc-core`, `arc-web`,
   `arc-auth-db`, `arc-auth-session`, `arc-auth-jwt`, `arc-auth-rbac`, `arc-ffi`, `arc-stack`). List
   them with:
   ```bash
   grep -nE '^arc-[a-z-]+ *=' Cargo.toml
   ```
   A Laravel for Rust application with `arc-laravel`: `arc-laravel` 0.14 requires Laravel for Rust
   0.7.0 (`laravel-rust = "=0.7.0"`). Move to it first, with
   [Moving from Laravel for Rust 0.4](laravel.md#moving-from-laravel-for-rust-04), then set
   `arc-core` and `arc-laravel` to `"0.14.0"`.
3. Update the lockfile:
   ```bash
   cargo update
   ```
4. Build everything and keep the list of errors:
   ```bash
   cargo build --all-targets --all-features 2>&1 | grep -E '^error\[E[0-9]+\]' -A 3
   ```
   Every error code that it prints is in the [table below](#compiler-errors-and-their-fixes), with
   the step that fixes it. Steps 6 to 12 cause no compiler error: do them anyway.

## Step 2: add a `_` arm to every `match` on an Arc error

Error: `error[E0004]: non-exhaustive patterns: '_' not covered` (or `'&_' not covered`), with
`note: 'EventStoreError' is marked as non-exhaustive`.

These enums are now `#[non_exhaustive]`: `arc_core::event_store::EventStoreError`,
`arc_core::command_bus::CommandBusError`, `arc_core::integrity::IntegrityError`,
`arc_core::access_log::AccessLogError`, `arc_core::event_bus::EventBusError` and
`arc_auth_core::AuthError`. Their variants and fields do not
change: you can still build them and match their fields.

Find them: the compiler lists every such `match` (file and line). To see them all at once:

```bash
grep -rnE --include='*.rs' --exclude-dir=target \
  'EventStoreError::|CommandBusError::|IntegrityError::|AccessLogError::|EventBusError::|AuthError::' .
```

A `match` that already ends with `_ =>` or with a binding (`other =>`, `error =>`) needs no change.

Fix: add one last arm, `_ =>`, whose body is a copy of the body of the arm for this variant of the
same `match`:

| Enum | Copy the body of the arm for |
|---|---|
| `EventStoreError` | `EventStoreError::Other { .. }` |
| `CommandBusError` | `CommandBusError::Other { .. }` |
| `IntegrityError` | `IntegrityError::BrokenAt { .. }` |
| `AccessLogError` | `AccessLogError::Sink(..)` |
| `EventBusError` | `EventBusError::Other { .. }` |
| `AuthError` | `AuthError::Store(..)` |

Before:

```rust
match error {
    AuthError::InvalidCredentials => unauthorized(),
    AuthError::NotFound => not_found(),
    // .. one arm for each variant ..
    AuthError::Store(_) => internal_error(),
}
```

After:

```rust
match error {
    AuthError::InvalidCredentials => unauthorized(),
    AuthError::NotFound => not_found(),
    // .. one arm for each variant ..
    AuthError::Store(_) => internal_error(),
    _ => internal_error(), // a variant added by a later Arc release
}
```

If the copied body uses a value that the copied pattern bound (such as `message`), the compiler
reports it as not found: replace that value with `error.to_string()`, where `error` is the value the
`match` is on.

## Step 3: build `AppendRequest` with its constructor

Errors: `error[E0639]: cannot create non-exhaustive struct using struct expression`, and
`error[E0638]: '..' required with struct marked as non-exhaustive`.

`arc_core::event_store::AppendRequest` is `#[non_exhaustive]`. Only code that builds or destructures
one itself is affected, usually a custom `EventStore` or its tests. Its fields stay `pub`: reading
them and changing one of a built request still work.

Find them:

```bash
grep -rnE --include='*.rs' --exclude-dir=target 'AppendRequest *\{' .
```

Fix a **struct expression** (`AppendRequest { aggregate_type: .., .. }` as a value). Replace it with
`AppendRequest::new(aggregate_type, aggregate_id, version_check, events)` and add one setter for each
other field, by this table:

| Field in the struct expression | Write |
|---|---|
| `snapshot: None` | nothing |
| `snapshot: <expr>` (anything else) | `.with_snapshot(<expr>)` |
| `queue_publication: false` | nothing |
| `queue_publication: <expr>` (anything else) | `.with_queue_publication(<expr>)` |
| `personal: Vec::new()` or `personal: vec![]` | nothing |
| `personal: <expr>` (anything else) | `.with_personal(<expr>)` |

Before:

```rust
let request = AppendRequest {
    aggregate_type: "Account",
    aggregate_id: &id,
    version_check: VersionCheck::Expected(4),
    events,
    snapshot: Some(snapshot),
    queue_publication: true,
    personal: Vec::new(),
};
```

After:

```rust
let request = AppendRequest::new("Account", &id, VersionCheck::Expected(4), events)
    .with_snapshot(Some(snapshot))
    .with_queue_publication(true);
```

Fix a **pattern** (`let AppendRequest { .. } = request;`, or `AppendRequest { .. } =>` in a `match`):
add `..` before the closing `}`.

```rust
let AppendRequest { aggregate_type, aggregate_id, version_check, events, snapshot, queue_publication, personal } = request; // before
let AppendRequest { aggregate_type, aggregate_id, version_check, events, snapshot, queue_publication, personal, .. } = request; // after
```

## Step 4: build `BatchAppendError` with its constructors, and read `index` as an `Option`

Errors: `error[E0639]` on `BatchAppendError { .. }`, `error[E0308]: mismatched types ... expected
'Option<usize>', found integer`, and `error[E0277]: cannot add 'Option<usize>' to 'usize'`.

`arc_core::event_store::BatchAppendError` is `#[non_exhaustive]`, and its `index` is now
`Option<usize>`: `Some(i)` when request `i` of the batch failed, `None` when the transaction failed
as a whole (it could not begin or commit). Before, both were `0`. Only custom implementations of
`EventStore::append_batch` and their tests are affected.

Find them:

```bash
grep -rnE --include='*.rs' --exclude-dir=target 'BatchAppendError|\.index\b' .
```

Fix each site by this table:

| Before | After |
|---|---|
| `BatchAppendError { index, source }` where a request failed | `BatchAppendError::at(index, source)` |
| `BatchAppendError { index: 0, source }` where begin or commit failed | `BatchAppendError::whole(source)` (or `source.into()`, or `?`) |
| `assert_eq!(error.index, 1)` | `assert_eq!(error.index, Some(1))` |
| `offset + error.index` (offsetting the error of a sub-batch) | `offset + error.index.unwrap_or(0)` |
| `requests[error.index]` | `error.index.and_then(\|i\| requests.get(i))` |

Its text changes too: `append 1 of the transaction failed: ...` for a request, and
`the transaction failed: ...` for the whole. Change tests that compare it.

## Step 5: implement `create_user_as` and `role_history` in your `IdentityStore`

Error: `error[E0046]: not all trait items implemented, missing: 'create_user_as', 'role_history'`.

Both methods of `arc_auth_core::IdentityStore` are now required; before, their defaults returned an
error at run time. `arc-auth-db`'s store already implements them. Only an `IdentityStore` of your own is
affected.

Find it:

```bash
grep -rnE --include='*.rs' --exclude-dir=target 'impl +IdentityStore +for' .
```

Fix: if the store records who changed roles, return its records. Otherwise add these two methods
inside the `impl` block, as they are:

```rust
async fn create_user_as(
    &self,
    name: &str,
    email: &str,
    password: &str,
    roles: &[String],
    _created_by: &RoleActor,
) -> Result<Identity, AuthError> {
    self.create_user(name, email, password, roles).await
}

async fn role_history(&self, _id: &str, _limit: u32) -> Result<Vec<RoleChange>, AuthError> {
    Ok(Vec::new()) // the admin pages show "No role changes recorded."
}
```

and add `RoleActor` and `RoleChange` to the file's `use arc_auth_core::{..}` line. A store that
returns its records builds each one with `RoleChange::new(user_id, changed_by, changed_by_name,
old_roles, new_roles, changed_at_us)`, and saves who made the change with `changed_by.kind()` and
`changed_by.user_id()`: both types are `#[non_exhaustive]`. Also check that its
`set_roles` returns `AuthError::UnknownRoles` for a role that does not exist and then changes nothing
(see [Role history](upgrading.md#role-history)).

## Step 6: treat `CommittedDeliveryFailed` as "saved" after `CommandBus::transaction`

No compiler error: this is a change of behavior.

`CommandBus::transaction` now returns the new variant `CommandBusError::CommittedDeliveryFailed {
aggregate_id, source }` when the transaction **is saved** and delivering the events of `aggregate_id`
failed. Before, it returned `PublishFailed`. A `PublishFailed` that comes out of `transaction` now
means that nothing of the transaction was saved: it is the error of a plain `bus.dispatch` that the
closure passed on with `?`. `dispatch` of one command does not change: its `PublishFailed` still means
"saved, delivery failed".

Find the calls:

```bash
grep -rnE --include='*.rs' --exclude-dir=target '\.transaction\(' .
```

Fix: in the code that handles the result of each `.transaction(..)` call, replace
`CommandBusError::PublishFailed` with `CommandBusError::CommittedDeliveryFailed`. Leave
`PublishFailed` everywhere else (after `dispatch`) as it is.

Before:

```rust
match bus.transaction(|tx| async move { /* .. */ }).await {
    Ok(value) => saved(value),
    Err(CommandBusError::PublishFailed { .. }) => saved_but_not_delivered(),
    Err(error) => not_saved(error),
}
```

After:

```rust
match bus.transaction(|tx| async move { /* .. */ }).await {
    Ok(value) => saved(value),
    Err(CommandBusError::CommittedDeliveryFailed { .. }) => saved_but_not_delivered(),
    Err(error) => not_saved(error),
}
```

`is_transient()` and `is_commit_unknown()` are `false` for it: do not send the commands again.

**HTTP clients.** `arc-web`'s `AppError` answers it with status 500 and this body (before, the generic
500 body with `"error":"InternalServerError"`):

```json
{"error":"CommittedDeliveryFailed","message":"The request was saved, but delivering its events failed. Do not send it again."}
```

Find clients and tests that read the 500 body of a request that runs a transaction:

```bash
grep -rnE --exclude-dir=target --exclude-dir=node_modules 'InternalServerError' .
```

A client must not resend a request that got `"error":"CommittedDeliveryFailed"`.

## Step 7: Android resources

Only for applications made with `arc new --android`, and resources made with
`arc generate resource <Name> --ffi`. Each resource that `arc generate resource --ffi`
made before 0.14 has its own `rust/src/domain/<module>/ffi.rs`. Its `<Type>ResourceError` gains two
variants, `Duplicate` and `CommitUnknown`; before, both cases were `Storage`. Generating the
resource again is refused or changes nothing, because the resource exists: change the file by hand.

Find the files that still lack them (from the application root):

```bash
grep -rL 'Duplicate,' rust/src/domain/*/ffi.rs
```

In each file it prints, with `<Type>` the resource's type name (as in `<Type>ResourceError`):

1. Insert these two variants in `pub enum <Type>ResourceError`, right after `Conflict,`:
   ```rust
       /// The change's event id is already stored: a resend of a change that was saved before
       /// (an offline queue can count it as saved once it compared the stored change).
       #[error("this change was already saved")]
       Duplicate,
       /// The commit's answer was lost: the change may or may not be saved. Send it again with the
       /// same event ids; a `Duplicate` then says that it was saved.
       #[error("the change may or may not have been saved; check before sending it again")]
       CommitUnknown,
   ```
2. In `impl From<CommandBusError> for <Type>ResourceError`, replace the line
   ```rust
   CommandBusError::PublishFailed { .. } => Self::CommittedDeliveryFailed,
   ```
   with these three lines:
   ```rust
   CommandBusError::AppendFailed { source: EventStoreError::DuplicateEvent { .. }, .. } => Self::Duplicate,
   CommandBusError::AppendFailed { source: EventStoreError::CommitUnknown { .. }, .. } => Self::CommitUnknown,
   CommandBusError::PublishFailed { .. } | CommandBusError::CommittedDeliveryFailed { .. } => Self::CommittedDeliveryFailed,
   ```
   Keep the final `_ => Self::Storage,` arm: both Arc enums are non-exhaustive, so it is required.

UniFFI exports the two variants to Kotlin as two new subclasses of the resource's exception class,
`<Type>ResourceException.Duplicate` and `<Type>ResourceException.CommitUnknown`. Find Kotlin code that
lists the exception's cases:

```bash
grep -rnE --include='*.kt' 'ResourceException\.' .
```

Each `when` that lists every case (and has no `else ->` branch) needs a branch for each of the two.
`Duplicate` means that the change was saved before; `CommitUnknown` means "check before sending it
again". Code that catches `Exception`, as the generated view models do, needs no change.

## Step 8: add the forgettable payloads migration (SQLite)

No compiler error. On SQLite, the tables `event_personal_data` and `event_personal_erasures` now come
from a Diesel migration, `create_forgettable_payloads`; a start no longer creates them. Without them,
the application runs as before while `ARC_FORGETTABLE_PAYLOADS` is off, and a start with it on stops
with:

```
Database error: ARC_FORGETTABLE_PAYLOADS=true, but the tables event_personal_data and event_personal_erasures are missing. The tables of personal fields come from the Arc migration create_forgettable_payloads: run the migrations (`make migrate`), see docs/forgettable-payloads.md
```

Skip this step for a PostgreSQL application: it still creates the tables at start. Find out which one
you have; a SQLite web application prints a line here, an Android application is always SQLite:

```bash
grep -n 'DatabaseDriver::Sqlite' src/main.rs
```

Skip it too when the application already has the tables in a migration (one created with `arc new`
0.14 has them in `00000000000000_arc_base`). This prints a file name when it has them:

```bash
grep -l 'event_personal_data' migrations/*/up.sql rust/migrations/*/up.sql 2>/dev/null
```

Otherwise create the folder `migrations/2026-12-28-000001_create_forgettable_payloads/` (Android:
`rust/migrations/2026-12-28-000001_create_forgettable_payloads/`) with these two files.

`up.sql`:

```sql
CREATE TABLE IF NOT EXISTS event_personal_data (
    event_id TEXT NOT NULL PRIMARY KEY,
    subject_id TEXT NOT NULL,
    fields TEXT NOT NULL,
    salt TEXT NOT NULL,
    created_at_us BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_event_personal_data_subject ON event_personal_data(subject_id);
CREATE TABLE IF NOT EXISTS event_personal_erasures (
    event_id TEXT NOT NULL PRIMARY KEY,
    erased_at_us BIGINT NOT NULL
);
```

`down.sql`:

```sql
DROP TABLE IF EXISTS event_personal_erasures;
DROP INDEX IF EXISTS idx_event_personal_data_subject;
DROP TABLE IF EXISTS event_personal_data;
```

Then apply it:

- **Web application:** run `make migrate`. Diesel runs every migration not applied yet, whatever its
  date.
- **Android application:** in `rust/src/schema.rs`, insert this line right before the line
  `// arc:schema-migrations`. The migration runs when the app next opens its database.
  ```rust
      ("2026-12-28-000001_create_forgettable_payloads", include_str!("../migrations/2026-12-28-000001_create_forgettable_payloads/up.sql")),
  ```

`IF NOT EXISTS` makes it safe on a database that already has the tables.

## Step 9: replace code that removed the append-only trigger with `false`

No compiler error. Only for code or settings written against a pre-release build of 0.14 (0.13 had no
append-only setting); the searches below print nothing otherwise. `ARC_EVENTS_APPEND_ONLY` only
tightens: `false` and "not set" never remove the trigger, they only log that it is on. In code,
`SqliteEventStore::apply_append_only(false)` and `PostgresEventStore::with_append_only(false)` (with
`initialize_schema()`) removed it in those builds, and now leave it in place.

Find them:

```bash
grep -rnE --include='*.rs' --exclude-dir=target \
  'apply_append_only\((Some\()?false|with_append_only\((Some\()?false' .
```

Fix: replace each call with the explicit removal, on the same store value (`store` here):

| Before | After |
|---|---|
| `store.apply_append_only(false).await?` (SQLite) | `store.remove_append_only().await?;` |
| `PostgresEventStore::new(url).await?.with_append_only(false)` followed by `store.initialize_schema().await?` | keep `initialize_schema()`, drop `.with_append_only(false)`, and add `store.remove_append_only().await?;` after `initialize_schema()` |

`remove_append_only()` returns `Ok(true)` when it removed the trigger and `Ok(false)` when there was
none. On PostgreSQL only the owner of `events` may call it.

Find settings and scripts that set the variable to `false` to remove the trigger:

```bash
grep -rnE --exclude-dir=target --exclude-dir=node_modules 'ARC_EVENTS_APPEND_ONLY=(false|0)' .
```

They now leave the trigger on. Where the trigger must go away, run the app's command once per
database, as in step 10:

```bash
cargo run -- events append-only off
```

## Step 10: add the `events` command to `src/main.rs`

No compiler error. Applications created with `arc new` before 0.14 have no `events` command, which is
now the only way (besides SQL) to remove the append-only trigger. Skip this step for an Android
application, which has no `src/main.rs` commands.

Check: this prints a line when the command is already there:

```bash
grep -n '"events" =>' src/main.rs
```

Otherwise, in `src/main.rs`, inside `match command.as_str() {` of `main`, insert these lines right
before the line that starts with `other => bail!(`:

```rust
        // `events append-only off`: ARC_EVENTS_APPEND_ONLY only ever installs the trigger.
        "events" => {
            let args: Vec<String> = env::args().skip(2).collect();
            Ok(arc_web::commands::events::run(&args, &database()?).await?)
        }
```

and in that `other => bail!(..)` line, replace `expected setup, migrate, or serve` with
`expected setup, migrate, serve, or events`. Check it:

```bash
cargo run -- events
```

must fail with an error that ends with `usage: events append-only off`. See [Turn it off](append-only-events.md#turn-it-off).

## Step 11: `arc-auth-db`: check its setting and run `make setup`

No compiler error. Only for applications with `arc-auth-db` (check with
`grep -n 'arc-auth-db' Cargo.toml`). A start now fails, before it opens anything, in two cases:

- `AUTH_BLOCK_OWN_ROLE_CHANGE` is set to anything other than `true`, `false`, `1`, `0` or empty (case
  and spaces do not matter). The message:
  ``plugin auth-db cannot start: invalid AUTH_BLOCK_OWN_ROLE_CHANGE `ture`; expected true or false``.
  Find every value:
  ```bash
  grep -rn --exclude-dir=target --exclude-dir=node_modules 'AUTH_BLOCK_OWN_ROLE_CHANGE' .
  ```
  Replace each value that is not one of those with `true`.
- The `role_changes` table is missing. The message:
  ``plugin auth-db cannot start: the role_changes table is missing; run `make setup` to create it``.
  Run `make setup` once on each database (see [Role history](upgrading.md#role-history)).

A plugin of your own keeps compiling: the new `ArcPlugin::check` hook has a default. See
[Checks before a start](auth-plugins.md#checks-before-a-start-for-plugin-authors).

## Step 12: `arc-laravel`: a lost commit is `CommitUnknown`

No compiler error. Only for Laravel for Rust applications with `arc-laravel`. An append whose commit
lost its answer (no answer, an I/O error, a lost connection, `40003`, SQLite `SQLITE_IOERR`) now returns
`EventStoreError::CommitUnknown`, as the other stores do; before, it was a `DatabaseError`. The bus
never retries it, and `is_commit_unknown()` is `true`.

Find code that sends a command again after a `DatabaseError`:

```bash
grep -rnE --include='*.rs' --exclude-dir=target 'DatabaseError' .
```

Where such code resends, add a `CommitUnknown` case before it that does not resend, and read the
stream (or rely on fixed event ids and `DuplicateEvent`) first:

```rust
Err(error) if error.is_commit_unknown() => maybe_saved(),   // new: do not send it again blindly
Err(CommandBusError::AppendFailed { source: EventStoreError::DatabaseError { .. }, .. }) => retry(),
```

See [Safe retries](command-bus.md#safe-retries). Arc's `CommandBus::transaction` still does not work
on `arc-laravel`'s store (`EventStoreError::Unsupported`); use `arc_laravel::transaction`.

## Step 13: verify

1. Build everything; this must print no error:
   ```bash
   cargo build --all-targets --all-features
   ```
2. Run the tests:
   ```bash
   make test
   ```
   In an Android application, run the `cargo build` in `rust/` and `make test` from the application root.
3. Check that no old form is left; each command must print nothing:
   ```bash
   grep -rnE --include='*.rs' --exclude-dir=target 'AppendRequest *\{[^}]*\}' . | grep -v '\.\. *}'
   grep -rnE --include='*.rs' --exclude-dir=target 'BatchAppendError *\{' .
   grep -rL 'Duplicate,' rust/src/domain/*/ffi.rs 2>/dev/null   # Android only
   grep -rnE --include='*.rs' --exclude-dir=target 'apply_append_only\((Some\()?false|with_append_only\((Some\()?false' .
   ```
4. Check that these print a line (skip the ones whose step you skipped):
   ```bash
   grep -l 'event_personal_data' migrations/*/up.sql rust/migrations/*/up.sql 2>/dev/null   # step 8
   grep -n '"events" =>' src/main.rs                                                      # step 10
   ```
   The first command finds only one-line forms: also read every result of the search in step 3.

## Compiler errors and their fixes

| Error you see | What it means | Fix |
|---|---|---|
| `E0004`: non-exhaustive patterns: `_` not covered, on `EventStoreError`, `CommandBusError`, `IntegrityError`, `AccessLogError`, `EventBusError` or `AuthError` | The enum is `#[non_exhaustive]`; a later release may add variants | [Step 2](#step-2-add-a-_-arm-to-every-match-on-an-arc-error): add `_ =>` |
| `E0639`: cannot create non-exhaustive struct using struct expression, on `AppendRequest` | `AppendRequest` is `#[non_exhaustive]` | [Step 3](#step-3-build-appendrequest-with-its-constructor): `AppendRequest::new(..)` and `with_*` setters |
| `E0638`: `..` required with struct marked as non-exhaustive, on `AppendRequest` | A pattern lists every field | [Step 3](#step-3-build-appendrequest-with-its-constructor): add `..` |
| `E0639` on `BatchAppendError` | `BatchAppendError` is `#[non_exhaustive]` | [Step 4](#step-4-build-batchappenderror-with-its-constructors-and-read-index-as-an-option): `BatchAppendError::at(i, e)` or `::whole(e)` |
| `E0308`: expected `Option<usize>`, found integer, on `.index` | `BatchAppendError::index` is `Option<usize>` | [Step 4](#step-4-build-batchappenderror-with-its-constructors-and-read-index-as-an-option): `Some(i)` |
| `E0277`: cannot add `Option<usize>` to `usize` | The same | [Step 4](#step-4-build-batchappenderror-with-its-constructors-and-read-index-as-an-option): `error.index.unwrap_or(0)` |
| `E0046`: not all trait items implemented, missing: `create_user_as`, `role_history` | Both `IdentityStore` methods are required | [Step 5](#step-5-implement-create_user_as-and-role_history-in-your-identitystore) |
| `E0639` on `RoleChange`, `PersonalRecord`, `ErasureReport` or `AccessLogPage` | These types new in 0.14 are `#[non_exhaustive]` | Build them with `::new(..)` ([Step 5](#step-5-implement-create_user_as-and-role_history-in-your-identitystore) for `RoleChange`) |
| `E0004` on `RoleActor`, `RequestMatch` or `PersonalLookup` | These enums new in 0.14 are `#[non_exhaustive]` | Add `_ =>`; for `RoleActor`, `kind()` and `user_id()` need no `match` |
| `E0061`: this method takes 3 arguments but 2 arguments were supplied, on `set_roles` | `set_roles` names who changes the roles | [Role history](upgrading.md#role-history): add `&RoleActor::System` or `&RoleActor::User(id)` |
| `E0050` or `E0046` on `set_roles` in `impl IdentityStore` | The trait method has a third parameter | Add `actor: &RoleActor` as the third parameter |
| `E0063`: missing fields `integrity_sign_actor` and `event_integrity_sign_actor`, on `ArcConfig` | `arc-laravel`'s `ArcConfig` has two new fields | [Signing the actor](upgrading.md#signing-the-actor): set both to `None` |
| No error, but `PublishFailed` after `transaction` no longer matches | A saved transaction whose delivery failed is `CommittedDeliveryFailed` | [Step 6](#step-6-treat-committeddeliveryfailed-as-saved-after-commandbustransaction) |
| No error, Android | `Duplicate` and `CommitUnknown` were `Storage` | [Step 7](#step-7-android-resources) |
| No error; a start with `ARC_FORGETTABLE_PAYLOADS=true` stops: the tables `event_personal_data` and `event_personal_erasures` are missing | SQLite tables come from a migration now | [Step 8](#step-8-add-the-forgettable-payloads-migration-sqlite) |
| No error; the append-only trigger stays on with `false` | The setting only tightens | [Step 9](#step-9-replace-code-that-removed-the-append-only-trigger-with-false) and [step 10](#step-10-add-the-events-command-to-srcmainrs) |
| No error; ``unknown command `events` `` | The app predates the `events` command | [Step 10](#step-10-add-the-events-command-to-srcmainrs) |
| No error; `plugin auth-db cannot start: ...` | An invalid `AUTH_BLOCK_OWN_ROLE_CHANGE`, or no `role_changes` table | [Step 11](#step-11-arc-auth-db-check-its-setting-and-run-make-setup) |
| No error; `arc-laravel` returns `CommitUnknown` where it returned `DatabaseError` | A lost commit is reported as such | [Step 12](#step-12-arc-laravel-a-lost-commit-is-commitunknown) |

The wording of the messages can vary a little between Rust versions; the error codes do not.
