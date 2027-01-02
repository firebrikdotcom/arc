# Server Hooks

`ArcAppBuilder::serve` runs the whole server: it checks the settings, opens the database, syncs the
projections, opens the port and stops. Hooks run your own code at fixed points of that, for example to
allow only one writer, or to hand over from an old copy to a new one during a deploy.

Everything here is optional. An application that uses none of it behaves as before. Arc has no writer
lock of its own: which lock to use depends on your platform, so it belongs to your application. The
reasons are in [ADR 0011](architecture-decisions/0011-server-hooks.md).

| Builder method | What it does |
|---|---|
| `on_startup` | Runs your code before Arc opens the database or the port |
| `on_ready` | Runs your code once, when the server answers requests |
| `on_shutdown` | Runs your code after Arc's own work has stopped |
| `server_handle` | Gives you a handle to stop the server, or to activate it |
| `refuse_writes_when` | Refuses commands while your check says so; reads go on |
| `register_aggregate_with_stores` | Uses event and read-model stores that you build |
| `start_in_standby` | Opens the port for reads, and refuses writes until you activate the server |

## What happens when

| Step | What runs | If it fails |
|---|---|---|
| 1 | Every check that needs no connection: the settings, the registrations | `serve` returns the error. No hook runs |
| 2 | The startup hooks, in registration order | `on_shutdown` runs if an earlier startup hook succeeded |
| 3 | The plugin checks, and whether the SQLite file exists | `on_shutdown` runs |
| 4 | Stores, projection sync, NATS, access log, JWT sessions | `on_shutdown` runs |
| 5 | The port opens; the relay and the projection catch-up start | `on_shutdown` runs |
| 6 | The ready hooks, in registration order, while the server answers requests | The server stops as with SIGTERM |
| 7 | **Stopping:** requests in progress finish (up to 30 seconds), then the relay and the catch-up, then the deliveries, then the publication acknowledgements are saved | It is in the report |
| 8 | The shutdown hooks, in **reverse** registration order, all of them | `serve` returns the error, if there was none before |

A hook is an `async` function that returns `std::io::Result<()>`. A panic in it counts as an error.

- Hooks run in the same task as the server. Never block the thread in one (`std::thread::sleep`, a
  blocking lock): the server could not even see a signal then.
- Plugins can add hooks in `ArcPlugin::register`.

## Stop the server

```rust
let app = ArcApp::builder() /* aggregates, routes */;
let server = app.server_handle();
tokio::spawn(async move {
    writer_lock_lost().await;
    server.stop();
});
app.serve(host, port).await
```

`stop()` does what SIGTERM does, and `serve` returns `Ok(())`. It only asks and returns at once, so a
request handler can call it. You can call it more than once. Before the port is open, it cancels the
start: a startup hook that is waiting is dropped.

Requests in progress can still write for up to 30 seconds after `stop()`. See
[Only one writer, for certain](#only-one-writer-for-certain).

**Signals.** With a hook, a handle or standby, Arc listens for the signals from the first step on.
Before the port is open, any of them cancels the start. After that SIGTERM stops as above, and SIGINT
and SIGQUIT cut off the requests in progress. Without any of these, Actix handles the signals as
before, and a signal during the start ends the process at once.

## Hold a lock while the server runs

This application takes a PostgreSQL advisory lock before Arc opens anything, stops when it loses the
lock, and gives it back at the very end. The examples in this guide need `tokio` in the `[dependencies]` of
your own `Cargo.toml` (a generated application has it only under `[dev-dependencies]`), and the PostgreSQL
ones also `sqlx` 0.9 and the `postgres` feature of `arc-web`:

```toml
sqlx = { version = "0.9", features = ["postgres", "runtime-tokio"] }
tokio = { version = "1", features = ["macros", "rt", "sync", "time"] }
```

They also use `actix-web`, `arc-core`, `async-trait` and `tracing`, which a generated application has.

```rust
use arc_web::{ArcApp, ServerHandle};
use sqlx::{Connection, PgConnection};
use std::time::Duration;
use tokio::sync::oneshot;

/// How long the database may take to answer.
const ANSWER: Duration = Duration::from_secs(5);

/// PostgreSQL ends the session, and with it the lock, 25 seconds after it last heard from a lost host.
const KEEPALIVE: &str = "SET tcp_keepalives_idle = 10; SET tcp_keepalives_interval = 5; \
    SET tcp_keepalives_count = 3; SET tcp_user_timeout = 25000";

/// Waits until no other copy has the lock. The lock lives as long as its session in PostgreSQL.
async fn take_lock(url: &str) -> PgConnection {
    loop {
        match tokio::time::timeout(ANSWER, try_lock(url)).await {
            Ok(Ok(Some(lock))) => return lock,
            Ok(Ok(None)) => {} // Another copy has it.
            Ok(Err(error)) => tracing::warn!(%error, "cannot ask for the writer lock"),
            Err(_) => tracing::warn!("no answer about the writer lock"),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Asks once, on a new connection.
async fn try_lock(url: &str) -> Result<Option<PgConnection>, sqlx::Error> {
    let mut connection = PgConnection::connect(url).await?;
    sqlx::raw_sql(KEEPALIVE).execute(&mut connection).await?;
    let taken: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(4217)")
        .fetch_one(&mut connection)
        .await?;
    if taken {
        return Ok(Some(connection));
    }
    connection.close().await?;
    Ok(None)
}

/// Stops the server when the connection, and with it the lock, is lost. A connection that does not
/// answer counts as lost: PostgreSQL may have ended it already, and another copy has the lock.
async fn hold(mut lock: PgConnection, server: ServerHandle, mut release: oneshot::Receiver<()>) {
    loop {
        tokio::select! {
            _ = &mut release => break,
            () = tokio::time::sleep(ANSWER) => {
                let alive = sqlx::query("SELECT 1").execute(&mut lock);
                let answer = tokio::time::timeout(ANSWER, alive).await;
                if !matches!(answer, Ok(Ok(_))) {
                    server.stop();
                    return;
                }
            }
        }
    }
    let _ = lock.close().await;
}

let app = ArcApp::builder() /* aggregates, routes */;
let server = app.server_handle();
let (release, released) = oneshot::channel();
app.on_startup(move || async move {
    let lock = take_lock(&lock_url).await;
    // With a write guard: take the next epoch here.
    tokio::spawn(hold(lock, server, released));
    Ok(())
})
.on_shutdown(move |report| async move {
    if !report.is_clean() {
        tracing::warn!(?report, "some work had not ended");
    }
    let _ = release.send(());
    Ok(())
})
.serve(host, port)
.await
```

**Ask again and again; do not wait in `SELECT pg_advisory_lock`.** PostgreSQL's `CREATE INDEX
CONCURRENTLY` waits for every older open statement, and a session that waits for the lock is one. When
the copy that has the lock builds such an index, which Arc's own schema setup can do, each waits for the
other. A new connection for every attempt, with a time limit, also gets past a connection that died
without an error.

**When the host of the writer is lost.** A process that ends closes its connection, and the lock is free
at once. A host that dies or is cut off closes nothing: PostgreSQL keeps the session, and so the lock,
until TCP gives the connection up. With the defaults of Linux that takes over two hours. With `KEEPALIVE`
it takes about 25 seconds, and the waiting copy asks every second, so it has the lock within about half a
minute. `tcp_user_timeout` (PostgreSQL 12 or later, on Linux) is for an answer that was on its way to the
lost host: keepalive does not run then, and TCP would send it again for about 15 minutes. Keep the time
longer than the 10 seconds in which `hold` notices a dead connection, so that the old copy stops first.

Set the same for the connections of `DATABASE_URL`. One that was lost in the middle of a write keeps its
row locks, and with a [write guard](#only-one-writer-for-certain) the next writer waits for them. Either
for every connection of the role, from its next connection on:

```sql
ALTER ROLE app SET tcp_keepalives_idle = 10;
ALTER ROLE app SET tcp_keepalives_interval = 5;
ALTER ROLE app SET tcp_keepalives_count = 3;
ALTER ROLE app SET tcp_user_timeout = 25000;
```

or in `postgresql.conf` for the whole server, or in the URL:

```text
DATABASE_URL=postgres://.../app?options=-c%20tcp_keepalives_idle%3D10%20-c%20tcp_keepalives_interval%3D5%20-c%20tcp_keepalives_count%3D3%20-c%20tcp_user_timeout%3D25000
```

**No pooler in transaction mode.** `lock_url` must lead directly to PostgreSQL, or to a pooler in session
mode. In transaction mode, PgBouncer and others give one server connection to several clients in turn.
The lock belongs to that connection, so two copies can both get `true`. Behind any pooler, PostgreSQL
sees only the pooler's host: set the keepalive of the pooler too (`tcp_keepidle`, `tcp_keepintvl`,
`tcp_keepcnt` and `tcp_user_timeout` in PgBouncer).

**Restart after a lost lock.** After `stop()`, `serve` returns `Ok(())`, so the process ends with exit
code 0, and a restart policy "on failure" does not start it again. Use "always" (`Restart=always` in
systemd, `restart: always` in Docker Compose; the pods of a Kubernetes Deployment always restart), or
return an error from `main`. Set a flag before each `server.stop()` of your own, here `failed`, an
`Arc<AtomicBool>`:

```rust
app.serve(host, port).await?;
if failed.load(Ordering::SeqCst) {
    return Err(std::io::Error::other("this copy is not the writer any more"));
}
Ok(())
```

The same applies to a failed activation in [standby](#hand-over-without-stopping-reads).

**Deploy order.** A copy that waits in `on_startup` does not open its port. Stop the old copy first. If
your platform waits for the new copy to be ready before it stops the old one, both wait for ever: use
[standby](#hand-over-without-stopping-reads) then.

**The first deploy with the lock, and a rollback.** A version from before the lock does not take it, so a
new copy gets the lock at once while the old one still writes. Such a version has no write guard either, so
the database does not refuse its writes. Stop **every** old copy before you start the first version with the
lock or the [write guard](#only-one-writer-for-certain), also with standby. Do the same the other way round
when you go back to a version without them.

### When `on_shutdown` runs

It runs on every return of `serve` after at least one startup hook succeeded, or after step 1 when
there is no startup hook: after a signal, `stop()`, a server error, a start that failed or was
cancelled, and a panic.

- With two startup hooks of which the second failed, **all** shutdown hooks run. A shutdown hook must
  accept that its counterpart did not run.
- A startup hook that fails or is cancelled cleans up by itself what it took.
- It does not run when the process is killed or exits, or when you drop the future of `serve` (that
  closes the port and cuts off the requests). Use a lock that ends with its
  session, with [keepalive](#hold-a-lock-while-the-server-runs) for a lost host, or after a time.
- Arc sets no time limit for it. If your platform kills the process after some time, put
  `tokio::time::timeout` around slow work in the hook. Saving the acknowledgements before it takes at
  most 10 seconds for each aggregate.

The `ShutdownReport` says what did not end in time:

| Field | Meaning |
|---|---|
| `deliveries_timed_out` | Aggregate types whose after-response deliveries still ran after 10 seconds |
| `flush_failures` | Aggregate types whose last save of publication acknowledgements failed, or did not end within 10 seconds, with the error. Their events may be delivered again |
| `background_timed_out` | The relay or the catch-up did not end within 10 seconds and was aborted |
| `work_cut_off` | The start or an activation was cancelled half way, or requests were cut off: after 30 seconds, or by SIGINT or SIGQUIT |

`is_clean()` is `true` when all of them are empty or `false`. When it is not clean, a write can still
be running, and then a lock that you release does not protect the database.

## Say that the server is ready

```rust
app.on_ready(|ready| async move {
    register_with_load_balancer(ready.addresses()).await
})
```

The hook can call the server itself over HTTP. It gets:

- `addresses()`: where the server listens, with the real port when you started it with port 0;
- `projection_failures()`: projections that the start could not bring up to date. Arc logs them and
  starts anyway; return an error when your application must not run like that;
- `handle()`, the server handle, and `state()`.

It never runs when the start fails. An error stops the server, and `serve` returns it. A hook that is
still running when the server stops is dropped. Start a task of your own for work that goes on as long
as the server runs.

## Refuse writes

```rust
let read_only = Arc::new(AtomicBool::new(false));
let check = read_only.clone();
app.refuse_writes_when(move || check.load(Ordering::SeqCst))
```

While the check returns `true`, every command fails with `CommandBusError::WritesRefused` before its
aggregate is loaded, and `erase_subject` with `EventStoreError::WritesRefused`. Nothing is saved and
nothing is retried. Reads go on. `arc-web`'s `AppError` answers with 503:

```json
{"error":"WritesRefused","message":"This server accepts no changes at the moment. Nothing was saved."}
```

- The check runs for each attempt of a command, so let it read a flag and do no slow work in it.
- It stops commands. The relay, the projection catch-up, JWT sessions, `arc-auth-db` and your own
  database connections go on.
- An aggregate of `register_aggregate_with_stack` has its command bus already. Give that bus the same
  check with `CommandBus::with_write_refusal`, or `serve` refuses to start.
- A handler that turns every command error into 400 needs a line for this:
  see [Upgrading](upgrading.md#server-hooks-and-refused-writes).

## Only one writer, for certain

Neither a lock nor `refuse_writes_when` is enough to be certain. A copy can lose the lock after the
check and before it saves. Only the database can refuse that write.

On PostgreSQL, give the event store a **write guard**. It runs in the transaction of every write. Here
the number of the current writer is in a table of your own with one row:

```sql
CREATE TABLE writer (epoch BIGINT NOT NULL);
INSERT INTO writer VALUES (0);
```

```rust
use arc_core::event_store::{EventStoreError, EventStoreResult};
use arc_web::{build_stores_with, helpers::config::DatabaseDriver, StoreOptions, WriteGuard};
use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
};

/// The number that this copy got when it became the writer, and -1 before that.
struct Epoch(Arc<AtomicI64>);

#[async_trait::async_trait]
impl WriteGuard for Epoch {
    async fn check(&self, conn: &mut sqlx::PgConnection) -> EventStoreResult<()> {
        let current: i64 = sqlx::query_scalar("SELECT epoch FROM writer FOR SHARE")
            .fetch_one(conn)
            .await
            .map_err(|error| EventStoreError::database(error.to_string()))?;
        if current == self.0.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(EventStoreError::WritesRefused)
        }
    }
}

// Not 0: that is the number in a new table, so a copy without the lock would pass the guard.
let epoch = Arc::new(AtomicI64::new(-1));
let guard: Arc<dyn WriteGuard> = Arc::new(Epoch(epoch.clone()));
app.register_aggregate_with_stores::<Order>(move |schema| {
    let (url, guard) = (database_url.clone(), guard.clone());
    Box::pin(async move {
        let options = StoreOptions::new().with_schema(schema).with_write_guard(guard);
        build_stores_with(DatabaseDriver::Postgres, &url, options).await
    })
})
```

A copy that got the lock takes the next number, before it writes anything:

```rust
/// Makes this copy the writer. On the connection of the lock: without the lock, it fails.
async fn next_epoch(lock: &mut PgConnection, epoch: &AtomicI64) -> std::io::Result<()> {
    let next = sqlx::query_scalar("UPDATE writer SET epoch = epoch + 1 RETURNING epoch").fetch_one(lock);
    let mine: i64 = tokio::time::timeout(Duration::from_secs(30), next)
        .await?
        .map_err(std::io::Error::other)?;
    epoch.store(mine, Ordering::SeqCst);
    Ok(())
}
```

Call it with the `epoch` of the guard, right after `take_lock`. In the startup hook that is
`next_epoch(&mut lock, &epoch).await?;`, with `let mut lock`. Use the lock's connection, not a pool: a
copy that has lost the lock in the meantime would otherwise take the number from the new writer.

`FOR SHARE` holds the row until the write has committed. The `UPDATE` waits for those writes, and every
later one of the old writer is refused, with a 503.

- The guard covers events, snapshots and publication acknowledgements. It does **not** cover read
  models, JWT sessions, the access log, `arc-auth-db` or your own connections.
- The guard of a copy that is no longer the writer also refuses its acknowledgements. Its last report
  then has `flush_failures`, and the new writer may publish those events again. Its relay pauses while the
  guard answers `WritesRefused`.
- SQLite has no write guard. `build_stores_with` refuses one.

**Supplied stores.** `register_aggregate_with_stores` keeps projectors, the snapshot policy and
`EVENT_BUS=nats`. Pass `schema` on to `build_stores_with`. It also applies the event signing,
append-only and forgettable settings. Use the database of `DATABASE_URL`, because the JWT sessions are
there. Give every aggregate the same `Arc` of the guard, or a
[transaction over several aggregates](command-bus.md#several-aggregates-in-one-transaction) is refused.
With `EVENT_BUS=nats`, a store without durable publication stops the start.

## Hand over without stopping reads

With `start_in_standby`, a new copy answers reads next to the old one, and becomes the writer when the
old one is gone:

```rust
app.start_in_standby()
    .on_ready(move |ready| async move {
        let server = ready.handle();
        tokio::spawn(async move {
            // Waits until the old copy has released it, or this server stops.
            let mut lock = tokio::select! {
                lock = take_lock(&lock_url) => lock,
                _ = &mut released => return,
            };
            // Only with a write guard.
            if let Err(error) = next_epoch(&mut lock, &epoch).await {
                tracing::error!(%error, "not the writer");
                return server.stop();
            }
            // From before the activation, which can take long: a lost lock ends it.
            tokio::spawn(hold(lock, server.clone(), released));
            if let Err(error) = server.activate().await {
                tracing::error!(%error, "not activated");
                server.stop();
            }
        });
        Ok(())
    })
    .on_shutdown(move |_| async move {
        let _ = release.send(());
        Ok(())
    })
```

Here `release` and `released` are the channel of the first example, with `let (release, mut released)`,
and `take_lock`, `hold` and `next_epoch` are the functions above.

The deploy order is now the other way round: start the new copy, wait until it is ready, then stop the
old one. Between the two, commands are refused for a moment, and reads are not.

This works only when the old copy takes the lock too. For the first deploy with the lock or the guard, and
for a rollback to a version without them, stop every old copy first: see
[Deploy order](#hold-a-lock-while-the-server-runs).

### What standby does not do

| In standby | |
|---|---|
| Database schema | Only checked. A missing table or column, or a view that cannot be read, stops the start; see [Troubleshooting](troubleshooting.md#the-database-schema-does-not-fit-this-version-of-arc) |
| Projections | Not synced and not caught up. What the old copy writes is visible as usual |
| Publication relay | Does not run |
| Commands and erasures | Refused with 503 |
| JWT login and logout (`arc-auth-jwt`, sample API) | Refused with 503. Tokens that exist still work |
| Projection endpoint for Benthos, and every method of `ProjectionEngine` that changes a read model | Refused. The endpoint answers 503, and Benthos tries again. Only `sync_while_refusing` is not refused: the activation uses it, so do not call it yourself |
| Access log | Written as usual. Reads are logged in standby too |

**A view that its projector creates** in `Projector::init` must exist before the first start in standby:
standby does not call `init`. Create the table in a migration, or start one server of the new version
without standby first.

Plugins and handlers that write with their own connection are **not** stopped. `arc-auth-db` is one:
changing users or roles writes at once. Ask `state()` in such handlers.

Two things are created in standby, neither of them in the application's database: missing NATS streams,
and the file of `ACCESS_LOG_DRIVER=sqlite`. That file must not be the application's database.

### `activate()`

It sets up the schema, syncs the projections, starts the relay and the catch-up, and only then accepts
writes. It returns when all of that is done.

- **When it fails**, the server stays in standby and goes on answering reads. You can call it again.
- One projection that could not be brought up to date is no failure: see
  `Activation::projection_failures`.
- When the server stops first, the error is `ErrorKind::Interrupted`. A task that waits for it ends
  then.
- It goes on when you drop its future. `stop()` ends it.
- Do not await it in `on_startup`: the port opens only after that hook.

A supplied stack (`register_aggregate_with_stack`) cannot start in standby, because its schema is set up
before `serve`.

### A readiness route

`state()` is `Starting`, `Standby`, `Activating`, `Active`, `Stopping` or `Stopped`. What counts as ready
depends on the traffic that you send:

```rust
let server = app.server_handle();
app.register_routes(move |cfg| {
    let server = server.clone();
    cfg.route("/ready/writes", web::get().to(move || {
        let active = server.state() == ServerState::Active;
        async move {
            if active { HttpResponse::Ok() } else { HttpResponse::ServiceUnavailable() }
        }
    }));
})
```

For a deploy that waits for the new copy, a route that answers 200 in `Standby` too is right.

## Limits

- **Reads in standby can be slightly out of date.** The copy reads what the old one has projected so far.
  After the old copy stopped, nothing is projected until the activation.
- **The old and the new version share the database during a handover.** Both must work with the schema
  as it is, and the activation upgrades it only after the old writer has stopped.
- **Migrations and plugin setup** (`make migrate`, `make setup`) run outside `serve`. No hook covers them.
- **A cancelled start or activation** can leave a database statement running for a moment. The report
  says `work_cut_off`.
