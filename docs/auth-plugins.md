# Authentication Plugins

Arc authentication is optional and composable. Generated applications install capabilities with
`arc plugin add`; `arc-web` supplies shared middleware and extension contracts but does not choose
an identity provider or authorization policy.

## Install authentication

Run plugin commands from a generated application root:

```bash
arc plugin add auth-db-session
arc plugin add auth-db-jwt
make setup
```

The bundles are idempotent and may be combined:

| Bundle | Installed capabilities |
|---|---|
| `auth-db-session` | `auth-db`, `auth-session`, `auth-admin`, `auth-rbac` |
| `auth-db-jwt` | `auth-db`, `auth-jwt`, `auth-rbac` |

Individual capability names also work with `arc plugin add`.

`arc plugin add` writes the plugin versions your CLI was tested with. Your application's `arc-*`
crates must be on the same release line (for example `0.13`) as the ones the CLI installs; otherwise
the command stops without changing files. Upgrade the application first if it is older, or the CLI
if that is older. To keep the application's version, install an older CLI with
`cargo install arc-web-cli --version X.Y.Z --locked`. Up to 0.13.1 the CLI has the same version as
the crates it installs; later releases list them in `arc-versions.toml`, shown at
`https://docs.rs/crate/arc-web-cli/X.Y.Z/source/arc-versions.toml`.

On an empty identity database, interactive `make setup` prompts for the first administrator's name,
email, and password. For noninteractive setup, provide `ARC_SETUP_ADMIN_NAME`,
`ARC_SETUP_ADMIN_EMAIL`, and `ARC_SETUP_ADMIN_PASSWORD`.

## Protect a generated resource

Install authentication before generating the resource:

```bash
arc generate resource Product --api --ui \
  --api-auth jwt --ui-auth session --roles viewer,editor --write-roles editor
make migrate
```

- `--api` generates JSON CRUD endpoints.
- `--api-auth jwt` requires a valid bearer token.
- `--ui` generates browser collection, detail, create, and edit pages.
- `--ui-auth session` requires a signed-in browser session.
- `--roles viewer,editor` accepts an active identity with either role.
- `--write-roles editor` (optional) lets only `editor` create, change or delete. Without it,
  `--roles` applies to every request. A role that may do both belongs in both lists.

`--roles` needs `--api-auth jwt` or `--ui-auth session` in the same command, also when
`arc-auth-session` is installed. A role list guards only what has a login:

| Generated | Guarded when | Otherwise, `--roles` alone | Otherwise, with `--write-roles` |
|---|---|---|---|
| `--api` | you pass `--api-auth jwt` | generates, and warns that the API routes are open | refused |
| `--ui` | `arc-auth-session` is installed | generates, and warns that the browser pages are open | refused |

Open means that anyone can read, create, change and delete there. Role names are separated by
commas. A name with a space (also inside it, as in `my role`), a quote or a backslash is refused,
and so is an empty one; the error shows the list corrected: `--roles "admin, viewer"` suggests
`--roles admin,viewer`.

A role must exist in the `roles` table and be assigned to a user. A new database has only
`admin` and `user`; see [Create a role](#create-a-role). When `--roles` or `--write-roles` names
another role, the command reminds you to create it first.

When `arc-auth-session` is installed, generated browser resources are session-protected
automatically. API authentication remains explicit: installing `arc-auth-jwt` does not wrap every
`/api` route.

## `arc-auth-core`

Provider-neutral contracts with no routes, schema, or UI:

- `Identity` stores ID, name, email, active state, and role names.
- `IdentityStore` authenticates and manages identities.
- `AuthorizationPolicy` decides whether an identity is authorized.
- `RoleActor` says who changes a user's roles, and `RoleChange` is one entry of the history.
- `AuthError` supplies stable authentication/store failure categories.

Implement these contracts for custom identity providers or authorization policies.

## `arc-auth-db`

The database identity provider owns conventional `users`, `roles`, `user_roles`,
`browser_sessions`, and `role_changes` tables, created idempotently by `make setup`. This plugin-owned schema is
separate from event-sourced application aggregates.

The tables live in the application's one database, SQLite or PostgreSQL, whichever the
application was created with (`arc new --database`, see
[ADR 0005](architecture-decisions/0005-single-database-backend-per-app.md)).
`DbIdentityPlugin::new(url)` and `DbIdentityStore::new(url)` choose the backend from the URL:
`postgres://` or `postgresql://` (any case) is PostgreSQL, a path or `file:` URL is
SQLite, and any other scheme is rejected. Generated applications register the plugin with the
application's resolved URL, `DbIdentityPlugin::new(arc_web::helpers::config::database_url())`.

PostgreSQL needs the crate's `postgres` cargo feature (off by default; it uses Diesel's libpq
driver, so the libpq client library must be installed to build). `arc plugin add auth-db` and the
bundles enable it automatically in an application created with `--database postgres`; by hand:

```toml
arc-auth-db = { version = "0.13.1", features = ["postgres"] }
arc-web = { version = "0.13.1", features = ["postgres"] }
```

Without the feature, a PostgreSQL URL is never opened as a SQLite file: setup fails with an
`Unsupported` error naming the `postgres` cargo feature.

Setup checks `DATABASE_DRIVER` with Arc's shared resolver before connecting: when set and
non-empty it must be `sqlite`, `postgres`, `postgresql` or `pg` and name the same backend as the
URL, otherwise setup fails (`DATABASE_DRIVER=postgres does not match DATABASE_URL, which names a
sqlite database; set both to the same backend`). Concurrent first-time runs create exactly one
first administrator: setup reads the administrator values (environment or prompt) first, then
checks for users and inserts the administrator in one serialized write (SQLite `BEGIN IMMEDIATE`,
PostgreSQL an advisory transaction lock). Every SQLite connection sets `PRAGMA busy_timeout =
5000`, and a browser login checks the password before it takes the write lock, so overlapping
logins and setups wait for each other instead of failing with `database is locked`.

The PostgreSQL DDL is exported for applications that manage their schema themselves:

| Constant | Creates |
|---|---|
| `arc_auth_db::POSTGRES_IDENTITY_ROLES_MIGRATION` | `users`, `roles`, `user_roles`, and the seeded `admin` and `user` roles |
| `arc_auth_db::POSTGRES_BROWSER_SESSIONS_MIGRATION` | `browser_sessions` |
| `arc_auth_db::POSTGRES_ROLE_CHANGES_MIGRATION` | `role_changes` |

All are idempotent (`IF NOT EXISTS`); `DbIdentityPlugin` setup applies them for you.

| Variable | Purpose |
|---|---|
| `DATABASE_DRIVER` | Optional; when set, `sqlite` or `postgres`, matching `DATABASE_URL`. |
| `DATABASE_URL` | SQLite identity database path, or a PostgreSQL URL with the `postgres` feature. |
| `AUTH_BLOCK_OWN_ROLE_CHANGE` | `true` refuses a user's change to their own roles. Default `false`. |
| `ARC_SETUP_ADMIN_NAME` | Noninteractive first-admin name. |
| `ARC_SETUP_ADMIN_EMAIL` | Noninteractive first-admin email. |
| `ARC_SETUP_ADMIN_PASSWORD` | Noninteractive password. |

Passwords use Argon2. Arc does not impose a length rule, so local development bootstrap and CLI
registration can use a deliberately simple password; choose a strong unique password for any
deployed application. Emails are normalized and unique. The final active administrator cannot be
deactivated or stripped of the `admin` role, also when two administrators act on each other at the
same moment: role changes and deactivations run one at a time.

### Create a role

A role must exist before you assign it. Add it in a migration of your application, or with SQL:

```sql
INSERT INTO roles (id, name) VALUES ('approver', 'approver');
```

Assigning a role that does not exist fails with `AuthError::UnknownRoles`, which names every missing
role (`roles do not exist: approver, auditor`), and changes nothing.

### Role history

Every change of a user's roles adds a row to `role_changes`, in the same database transaction: who
made it, whose roles changed, the old roles, the new roles and the time. Say who makes the change:

```rust
use arc_auth_core::{IdentityStore, RoleActor};

// In a request handler: the signed-in user, never a value from the form.
let actor = RoleActor::User(signed_in.id.clone());
store.set_roles(&user_id, &["user".into(), "approver".into()], &actor).await?;

// In setup, seed or console code: no user is signed in.
store.set_roles(&user_id, &["user".into()], &RoleActor::System).await?;

// The last 50 changes, newest first.
let changes = store.role_history(&user_id, 50).await?;
```

- `create_user` records the first roles as given by the system; `create_user_as` takes the actor. A
  user created without roles gets no entry.
- Setting the roles a user already has adds no entry and keeps their browser sessions.
- The history keeps user ids and role names, and no password or session data. It stays when the user
  or the role is deleted, and Arc never deletes it. `changed_by_name` is the name that user has today.
- **Changes made directly in the database are not recorded**, and neither are changes made before
  the table existed. Someone who can write to the database can also change the history.

### Stop administrators from changing their own roles

Set `AUTH_BLOCK_OWN_ROLE_CHANGE=true`. A change where the actor is the user themself, adding or
removing a role, then fails with `AuthError::OwnRoleChange` ("you cannot change your own roles; ask
another administrator"). It is off by default and is read once at start. Case and spaces are ignored; an empty value is off.
Any value other than `true`, `1`, `false` or `0` stops the start:

```
plugin auth-db cannot start: invalid AUTH_BLOCK_OWN_ROLE_CHANGE `ture`; expected true or false
```

A `DbIdentityStore` used without `DbIdentityPlugin` cannot stop a start: with such a value it refuses
every change to one's own roles, and logs `invalid AUTH_BLOCK_OWN_ROLE_CHANGE `ture`; expected true or false. Changes to one's own roles are refused`
at each one (with `arc_auth=info` in `RUST_LOG`: see [Logs](upgrading.md#logs)). `RoleActor::System`
is never refused.

With one administrator, nobody can change that administrator's roles in the admin pages while it is
on. An administrator can still create a second account and use it to change the first; the history
shows both steps.

Known limitation (follow-up): the identity store opens a new database connection for every call,
with no connection pool, and runs its queries and the Argon2 check synchronously on the Actix
worker thread that handles the request. This is adequate for admin and login traffic; heavy
authentication load would need a pooled, off-worker store.

## `arc-auth-session`

The browser protocol caches the role-bearing identity and Arc's standard `SessionUser`.
`RequireSession` redirects unauthenticated requests to `/signin`. Configure inactivity with
`SESSION_IDLE_TIMEOUT_SECS` (default `900`); optional cookie settings include `SESSION_DOMAIN` and
`SESSION_SAME_SITE`.

The session plugin owns protocol and middleware, not pages. `arc-auth-admin` supplies the UI.

## `arc-auth-admin`

This plugin contributes sign-in, profile, password, and user-management pages to the application's
UI host.

| Route | Access |
|---|---|
| `GET/POST /signin` | Public; POST requires CSRF. |
| `POST /signout` | CSRF-protected. |
| `GET/POST /admin/profile` | Session plus idle timeout. |
| `POST /admin/profile/password` | Session, idle timeout, and CSRF. |
| `/admin/users/*` | Session, idle timeout, and `admin` role. |

It also contributes Profile and Users navigation and the Sign out action. The generated application
owns the surrounding layout and assets. Successful profile, password, and user-management changes
redirect to their destination with a one-time accessible success notice; invalid submissions render
an inline error instead. A user's page shows the last 50 changes of their roles: when, who, before
and after. A refused role change shows the reason beside the field and keeps what you typed; reloading
that address (`GET /admin/users/{id}/roles`) goes to the user's page. Admin pages supply a breadcrumb trail to the application-owned layout:
the dashboard is the root, while Profile begins `Home → Profile` and user pages begin `Home → Users`.
Each trail has linked ancestors and one `aria-current="page"` item.

## `arc-auth-jwt`

`POST /api/session` accepts JSON credentials and returns a revocable bearer token:

```json
{"email":"admin@example.com","password":"your-password"}
```

Send the result as `Authorization: Bearer <token>`.

| Variable | Purpose |
|---|---|
| `JWT_SECRET` | Required signing secret; setup initializes it. |
| `JWT_EXPIRY_HOURS` | Token lifetime; generated default is `24`. |
| `JWT_GRANDFATHER_LEGACY` | Opt-in acceptance of legacy tokens without session records. |

Issued token IDs are recorded in the configured `SessionStore`; middleware rejects revoked records.

## `arc-auth-rbac`

`SimpleRbac` permits an active identity when any required role matches exactly. `RequireRoles`
resolves the identity from the browser session or the actor ID installed by JWT middleware. A
refused request gets `403 Forbidden` and never reaches your handler.

### Separate roles for reading and changing

```rust
RequireRoles::new(&["viewer", "editor"])                                 // every request
RequireRoles::new(&["viewer", "editor"]).with_write_roles(&["editor"])   // reading / changing
RequireRoles::new(&["viewer", "editor"]).with_write_roles(&[])           // read-only for everyone
```

| Request | Without `with_write_roles` | With `with_write_roles` |
|---|---|---|
| `GET`, `HEAD`, `OPTIONS`, `TRACE` | first list | first list |
| `POST`, `PUT`, `PATCH`, `DELETE` and any other method | first list | write list |

- The lists are independent. A role that is only in the write list may change data but not read it.
- **An empty write list means nobody may change data**, not even an administrator. An empty first
  list still means any active user. The difference is deliberate: a write list left empty by mistake
  closes writes instead of opening them.
- **The HTTP method decides. A `GET` route that changes data counts as reading**, so anyone in the
  first list can use it. Change data only in `POST`, `PUT`, `PATCH` or `DELETE` routes. The messages
  sent over a WebSocket are not checked either; its opening request is a `GET`.
- Arc ignores method override headers and `_method` form fields, so a `POST` cannot pass as a `GET`.
  If you add middleware that rewrites the method, routing and `RequireRoles` both use the new one.
- In a generated browser resource, opening the "new" and "edit" forms is reading; saving is changing.

Rules about one record, such as "only this patient's doctor" or "not the person who created the
payment", stay in your application.

### What a refusal looks like

| Request | Answer (status 403) |
|---|---|
| Authenticated by JWT, or `Accept` does not include `text/html` | `{"error":"Forbidden","message":"You do not have access to this operation."}` |
| Browser | A page in your public layout, with a link home. See [change the page](ui.md#the-access-denied-page). |

Neither names the roles required. Both send `Cache-Control: no-store`.

Every refusal also writes one `WARN` line to the log:

```text
WARN arc_web::roles: request refused user_id="42" method="POST" route="/admin/products/{id}/edit" required_roles=["editor"] reason="missing_role"
```

| Field | Value |
|---|---|
| `user_id` | The user's id, or `none` if the request carries no user. |
| `method` | The HTTP method. |
| `route` | The route pattern, never the real path, which can hold record ids. `unmatched` if no route matches. |
| `required_roles` | The list that applied to this request. |
| `reason` | `missing_role`; `read_only` (the write list is empty); `inactive`; `unknown_user`; `store_unavailable` (users could not be read, or no identity store is installed). |

The line holds no path, query, header or body. The target is `arc_web::roles`, so the
`arc_web=info` in a generated `.env` already shows it. If you set your own `RUST_LOG`, keep
`arc_web` at `warn` or lower.

`ADMIN` and `USER` are convenience names, not a complete role catalog.

## Current policy limitations

Roles are currently database rows assigned to identities. Route requirements are generated into
Rust configuration, with one list for reading and an optional one for changing data. Arc does **not yet** load role definitions, permissions, or action policies from
JSON/YAML manifests, and it does not expose commands for managing such policy manifests. The
built-in user-management pages currently require the literal `admin` role.

Authentication plugins therefore provide identity, transport authentication, and the current role
guard; they do not yet make every application action dynamically configurable.

## Checks before a start (for plugin authors)

`ArcPlugin` has a hook `async fn check(&self) -> std::io::Result<()>`. `ArcAppBuilder::serve` calls it
for every registered plugin, in order, after it resolved the database and before it opens a store or a
listener. An error stops the start with `plugin <name> cannot start: <message>`. Use it for a setting
that does not parse, or for schema that the plugin's setup has not created yet, and say in the message
what to do. The default returns `Ok(())`, so existing plugins compile unchanged. `DbIdentityPlugin`
uses it for `AUTH_BLOCK_OWN_ROLE_CHANGE` and the `role_changes` table (`DbIdentityStore::check()`).

## Browser session invalidation

`arc-auth-session` requires durable browser-session support from its `IdentityStore`.
`arc-auth-db` installs the identity tables first, then the idempotent
`90000000000001_browser_sessions` and `90000000000002_role_changes` migrations during setup. Existing databases must
run setup before serving the updated plugins. A server whose database has no `role_changes` table does
not start:

```
plugin auth-db cannot start: the role_changes table is missing; run `make setup` to create it
```

Pre-migration cookies require a new sign-in.
Custom stores must implement `authenticate_browser`, `browser_identity`, and
`revoke_browser_session`; the default implementations deny access.

Each successful login creates a random server-side handle. `RequireSession` checks
that handle and the current active identity on every protected request, then supplies
the validated identity to RBAC. Generated admin and resource routes already use
this guard. Role changes, disable/enable operations and password changes delete all
of the account's browser handles atomically with the identity write. Restoring a
role or re-enabling an account never restores old cookies. Logout revokes only the
current handle before clearing the cookie; other sessions remain valid. It remains
a CSRF-protected POST. Re-authentication rotates the previous handle.

`ARC_BROWSER_SESSION_TTL_SECONDS` configures both the runtime cookie lifetime and
the server-side absolute deadline (positive integer; default 86400 seconds, matching
the existing 24-hour cookie lifetime). Cookie refresh cannot extend the server-side
absolute deadline. `SESSION_IDLE_TIMEOUT_SECS` remains a separate inactivity limit:
activity refreshes it; detected idle expiry revokes the handle before purging the
cookie. A previously saved cookie cannot resurrect that revoked session. A request
already authorized before revocation may finish; subsequent checks deny access.

Store outages fail closed with HTTP 503, including logout and idle revocation;
logout does not claim success before persistence succeeds. Diagnostic events log
only the operation and a fixed message, never credentials, cookies or raw store
errors. Recovery permits still-valid handles to work again. JWT token issuance and
revocation remain separate; JWT RBAC resolves its own actor even when a browser
cookie accompanies the request.

Session rows contain only the random handle, identity ID and expiry. Revocation
deletes rows; login removes expired rows. This is operational authentication state,
not an audit retention policy. Operators still choose deployment timeouts, HTTPS,
cookie scope, database availability/backups and any independent audit retention.
Direct SQL identity mutations must also invalidate affected handles; use the
identity-store methods to preserve the transactional contract. Object/tenant and
WebSocket-room authorization remain application responsibilities. The built-in
projection-backed `arc-app` auth path is separate from these optional plugins.
