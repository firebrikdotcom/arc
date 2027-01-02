# Access logging

`AccessLogger` is an explicit read-audit interface, separate from write-side
[Audit Metadata](audit-metadata.md). **The default runtime discards access-log
records unless configured with `ACCESS_LOG_DRIVER=sqlite` or
`ACCESS_LOG_DRIVER=postgres`.** Both shipped drivers acknowledge committed inserts.
Using Postgres as the application database, NATS, or Benthos does not by itself
enable read-audit persistence. These primitives and
classification names do not establish regulatory compliance.

See the [production review and operator runbook](access-logging-production-review.md)
for evidence, deployment gates, and unresolved decisions.

## Choose a driver

| `ACCESS_LOG_DRIVER` | Where entries go | Search |
|---|---|---|
| `noop` (default) | Nowhere | No |
| `sqlite` | A file on each server (`ACCESS_LOG_SQLITE_PATH`) | No |
| `postgres` | One `access_log` table in the application's database, shared by every server | Yes |

## Save entries in Postgres

The application must use Postgres (a `postgres://` `DATABASE_URL`, and arc-web's
`postgres` feature, which `arc new --database postgres` enables):

```dotenv
ACCESS_LOG_DRIVER=postgres
ACCESS_LOG_REQUIRED=true
ACCESS_LOG_BUSY_TIMEOUT_MS=1000
ACCESS_LOG_INCLUDE_SOURCE_IP=false
ACCESS_LOG_INCLUDE_USER_AGENT=false
```

The server creates the `access_log` table and its indexes when it starts, then checks that it can
write an entry and read it back. If any of this fails, the server does not start; it never falls
back to `noop`. The error says why, for example `connection refused`, `host name not found`, `TLS
failed` or `authentication failed`, without the URL or the password. The database role needs the
right to create tables in its schema, or, when the table and its indexes already exist, `SELECT`
and `INSERT` on the table and `USAGE` on its sequence. [Deleting old entries](#delete-old-entries)
also needs `DELETE` on the table. Entries of an existing SQLite journal are not copied.

The other settings work as with SQLite. `ACCESS_LOG_BUSY_TIMEOUT_MS` (1 to 30000) limits the wait
for a connection and the time of each statement; a logged read or a search never takes longer than
twice this value, also when the network stops answering. The logger has its own pool of at most
four connections per server, so it cannot use up the application's connections; count them when
you size Postgres. Searches use at most two of the four, so slow searches cannot hold up writes; a
search that finds both busy waits, and fails after `ACCESS_LOG_BUSY_TIMEOUT_MS`.

Know the limits before you turn it on:

- **Every logged read adds a database write**, and the response waits for it.
- **The table grows quickly**: one row for each logged read, and nothing is deleted
  automatically. Plan how long to keep entries and [delete old ones](#delete-old-entries).
- **Handlers that do not call the logger are not recorded.** Turning on the driver does not
  add logging to any handler; see [Controller integration](#controller-integration).
- The table is in the application's database, so anyone who can change that database can
  change or delete entries. Entries are not signed.
- When an entry cannot be saved, PHI and PCI reads fail with 503 and other reads continue with
  a warning, as in the table [below](#read-lifecycle-and-failure-behavior).
- The actor id, and the resource kind and identifier together, can have at most 2048 bytes each.
  A longer one is a logging error, and so is a NUL character in any text of the entry.

### Search the entries

`AccessLogger::search` finds entries by record, by person and by date, newest first. It works on
the logger that handlers already receive. Filters that you set must all match.

```rust
use actix_web::{web, HttpResponse};
use arc_core::access_log::{AccessLogError, AccessLogQuery, AccessLogger};

/// Who opened this patient's record? Check first that the user may see the access log.
async fn patient_access(
    logger: web::Data<dyn AccessLogger>,
    patient_id: web::Path<String>,
    page: web::Query<std::collections::HashMap<String, String>>,
) -> Result<HttpResponse, actix_web::Error> {
    let failed = |error: AccessLogError| match error {
        AccessLogError::Validation(message) => actix_web::error::ErrorBadRequest(message),
        _ => actix_web::error::ErrorServiceUnavailable("access log unavailable"),
    };
    let after = page.get("after").map(|text| text.parse()).transpose().map_err(failed)?;
    let found = logger
        .search(&AccessLogQuery {
            resource: Some(("Patient".into(), patient_id.into_inner())),
            limit: 50,
            after,
            ..AccessLogQuery::default()
        })
        .await
        .map_err(failed)?;
    Ok(HttpResponse::Ok().json(serde_json::json!({
        "entries": found.entries,
        "next": found.next.map(|cursor| cursor.to_string()),
    })))
}
```

| Field | Meaning |
|---|---|
| `resource` | Resource kind and identifier, exactly as logged |
| `actor_id` | The person, exactly as logged |
| `from_us`, `to_us` | UTC microseconds; the start is included, the end is not |
| `limit` | Entries per page, 1 to 200 (default 50) |
| `after` | `next` of the previous page |

`next` is `None` on the last page. Entries that arrive while someone pages do not repeat or move
the older ones. A bad limit, date range or cursor is `AccessLogError::Validation`. The `noop` and
`sqlite` drivers return `AccessLogError::Unsupported`.

Search results say who read what, so they are sensitive too: protect the route, and record the
reading of them with `PurposeOfUse::AuditReview` if your policy asks for it.

### Delete old entries

Run this from your own maintenance command, with the period your organization approved. The
database role needs the `DELETE` right on the `access_log` table:

```rust
use arc_core::access_log::AccessLogPrivacy;
use arc_es_postgres::PostgresAccessLogger;
use std::time::Duration;

let log = PostgresAccessLogger::open(&url, AccessLogPrivacy::default(), Duration::from_secs(10)).await?;
let deleted = log.purge_before(cutoff_utc_microseconds).await?;
```

It deletes in batches of 1000, each committed on its own. After an error, run it again to
continue. Backups keep their copies.

## Read lifecycle and failure behavior

The sample `GET /api/profile` resolves the JWT actor, reads `users_view`, selects
`id`, `name`, and `email`, then awaits `record_read` before constructing its JSON
response. Missing identity returns 401, a missing row returns 404, and a store
failure returns 500 before access logging. This hook describes a planned data
release, not proof that the client received or viewed the response.

`Sensitive<T>` holds the payload without exposing serialization, response, or
public extraction APIs. `record_read` returns `AccessLogged<T>` after applying
failure policy. Its constructor is private and it cannot be deserialized.
Both wrappers redact the payload in `Debug` output. This is an opt-in discipline:
controllers can still return raw values without using either wrapper.

| Wrapped classification | Logger returns an error | Logger returns success |
|---|---|---|
| PHI / PCI | Error diagnostic and HTTP 503; payload withheld | Payload released |
| PII / Confidential / Internal / Public | Warning diagnostic; payload released | Payload released |

The **wrapper's** classification overrides `AccessedResource.sensitivity`. Both
validation and sink errors follow this table. There is no automatic fallback,
retry, or durable buffer. Async calls are awaited and can stall a read; the shipped
drivers limit the wait with `ACCESS_LOG_BUSY_TIMEOUT_MS`, custom loggers must set their own.
These are framework defaults; assess them against the application's requirements.
A successful no-op call releases even PHI/PCI without persisting a record.

## Controller integration

After authenticating, authorizing, and resolving the resource, return the helper's
result directly. For example, inside an async controller returning
`Result<AccessLogged<serde_json::Value>, AppError>`:

```rust
use arc_core::access_log::{AccessedResource, PurposeOfUse, Sensitivity};
use arc_web::helpers::access_log::{record_read, AccessLogged, Sensitive};

let resource = AccessedResource::new("UserProfile", actor_id.clone(), Sensitivity::Pii)
    .with_fields(["id", "name", "email"]);
record_read(
    access_logger.as_ref(),
    &req,
    actor_id,
    resource,
    PurposeOfUse::UserInitiated,
    Sensitive::pii(response_data),
).await
```

Describe fields by name, never by their values. Derive the actor from authenticated
server state, not a caller-supplied identity header. Inventory every disclosure
path, including HTML rendering, exports, lists, cached reads, and WebSockets;
authentication alone does not install this hook. Multi-resource responses need
an explicitly designed audit representation and failure behavior.

The `AccessLogged` responder returns HTTP 200 with the inner JSON unchanged.
Serializing the wrapper directly instead produces its struct representation
(`{"data": ...}`); use the responder or `into_inner()` when the inner shape is needed.
Cloning an already logged wrapper does not log a second access.

## Record contents and privacy

`AccessLogEntry::new` stamps a random UUID and process-clock UTC microseconds.
It validates only nonblank actor ID, resource kind, and resource identifier.
The record contains:

- Actor ID, optional session ID, source address, and User-Agent.
- Resource kind, identifier, field names, and classification.
- Purpose, timestamp, access UUID, and optional correlation UUID.

The web helper leaves session ID absent, reads the address via Actix
`realip_remote_addr()`, copies User-Agent, and accepts a parseable client
`X-Correlation-Id`. Invalid/missing correlation IDs become `None`. This helper
has no trusted-proxy allowlist or metadata length limits. Treat forwarded
addresses and client correlation IDs as untrusted context, never authentication.
Configure ingress to strip/replace forwarded headers and prevent direct access
if their attribution is relied upon.

Payload values are not supplied to the logger, but identifiers, field names,
addresses, and arbitrary strings can themselves disclose sensitive information.
On failure the helper logs `error_kind` (`validation`, `sink` or `unsupported`) and `reason`. The
reason is a fixed text such as `could not save the entry (timed out)` or `(SQLSTATE 42501)` when the
logger returns `AccessLogError::Database`, as the `postgres` driver does, and `not given` otherwise.
Sink error strings, identities, and payloads are never logged. Custom sinks must apply their own
safe logging.
`Identity`, `AccessedResource`, and `AccessLogEntry` remain serializable and
Debug-printable; do not dump them into general diagnostics.

## Runtime integration

`arc-web/src/commands/serve.rs` selects the logger at startup. For Postgres see
[above](#save-entries-in-postgres). For SQLite set `ACCESS_LOG_DRIVER=sqlite`, `ACCESS_LOG_REQUIRED=true` and
`ACCESS_LOG_SQLITE_PATH` to a dedicated persistent disk file. Invalid or unavailable
configured sinks abort startup. See the [operations guide](access-logging-production-review.md)
for migration, acknowledgement, metadata flags, lock bounds and retention hooks.
A server in [standby](server-hooks.md#hand-over-without-stopping-reads) logs its reads too. With
`postgres`, it needs the `access_log` table, which a normal start creates. With `sqlite`, the file must
not be the application's database.
An application can supply its own implementation through the existing builder
state registration seam, using the **trait-object type**:

```rust
let logger: std::sync::Arc<dyn arc_core::access_log::AccessLogger> =
    std::sync::Arc::new(my_durable_logger);
let app = arc_web::ArcApp::builder().register_data(logger);
// Register application aggregates/routes/capabilities, then run the builder.
```

`register_data` wraps the Arc in Actix `web::Data`. Registered data is applied
after the default logger, replacing the same type at application scope. Registering
only `Arc<MyLogger>` does not satisfy `web::Data<dyn AccessLogger>`. A nearer route
scope can override application state; verify the actual served route. The required
flag guards built-in startup selection, not application or plugin overrides.

`NoOpAccessLogger` validates then discards. `RecordingAccessLogger`, available with
`arc-core/test-utils`, keeps records in an unbounded in-memory vector for tests;
it is not an operational store. Event-store integrity signatures and Benthos
write-event delivery do not cover these records.

## Verification and API change

This review makes `Sensitive::into_parts` and `AccessLogged::new` private and removes
`AccessLogged` deserialization. Callers using those bypasses must move to
`record_read`. Compile-fail doctests protect these boundaries and the lack of
`Sensitive` serialization. Unit tests cover the six classification defaults,
metadata capture, response shape, and diagnostic redaction. Existing sample
profile tests cover logged success, missing records, and failure behavior.

For sink implementations, add crash/restart, outage, slow-sink, cancellation,
duplicate retry, and backup/restore tests before asserting persistence guarantees.
