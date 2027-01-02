# ADR 0011: Server hooks

- Status: **Proposed** (2027-01-02)
- Date: 2027-01-02
- Deciders: Arc framework architecture, owner (pending)
- Related: [Server hooks guide](../server-hooks.md), [Command Bus](../command-bus.md), [ADR 0003: Shared Stack UI Adapters](0003-shared-stack-ui-adapters.md), [ADR 0006: Projection Checkpoints](0006-projection-checkpoints.md), [ADR 0007: Multi-aggregate Transactions](0007-multi-aggregate-transactions.md), [ADR 0009: Actor Signing and EventStore Errors](0009-actor-signing-and-event-store-errors.md), issues #55 to #62

## Context

`ArcAppBuilder::serve` owns the whole server: it checks settings, opens the database, syncs
projections, opens the port and stops. An application that needs a single active writer, a handover
during a rolling deploy, or its own shutdown steps had to copy that code.

Decided by the owner before this ADR: Arc ships hooks only, and the writer lock belongs to the
application; an application that uses no hook behaves as before; refusing writes is off by default.

## Decision

The builder gets `server_handle`, `on_startup`, `on_ready`, `on_shutdown`,
`register_aggregate_with_stores`, `refuse_writes_when` and `start_in_standby`. Each is optional.
The [guide](../server-hooks.md) shows how to use them.

### One task runs the lifecycle

Startup, serving, activation and shutdown all run in the `serve` future. `ServerHandle` only sends
requests to it. Stop and activation therefore never race: one of them is handled first, and a stop
wins when both are waiting.

`ServerHandle::stop()` records the request and returns at once. It works before `serve` is called, is
harmless when repeated, and cannot deadlock in a request handler, because it does not wait for the
server that waits for the handler.

### Signals

Without a hook, a server handle or standby, Actix keeps handling the signals, and a signal before the port
opens ends the process, as before.

With one, `serve` listens for signals itself from its first step until it returns, and turns
Actix's own handling off. There is no gap between the two in which a signal is lost. Before the port opens, any
signal cancels startup. While serving, SIGTERM drains (up to 30 seconds), and SIGINT and SIGQUIT stop
without draining, as with Actix. A startup that was cancelled by a signal or `stop()` returns `Ok(())`.

### Order of startup

1. Every check that needs no connection: settings, registrations, event bus, retries, access log.
2. The startup hooks, one after another, in registration order.
3. The plugin checks, which can open the database.
4. Stores, projection sync, NATS, access log, JWT sessions.
5. The port, then the catch-up and the relay, then the ready hook.

An invalid setting therefore fails before a hook takes a lock. When two things are wrong, another
one than before can be reported first. The missing-database-file check stays after the startup hooks,
so a hook can restore the file.

### When the shutdown hooks run

They run on every return of `serve` after at least one startup hook succeeded, or after step 1 when
there is no startup hook. This covers a signal, `stop()`, a server error, a failed or cancelled
startup, and a panic in Arc or in a hook. When the second of two startup hooks fails, the first may
hold a lock, so **all** shutdown hooks run; a hook must accept that its counterpart did not run.

They run in reverse registration order, each one even when another failed. `serve` returns the first
error: the one that stopped the server, else the one of a shutdown hook. A panic in a hook is
reported as an error. A panic while an aggregate is drained, for example in a supplied store, is a flush
failure in the report, and the hooks still run.

A hook that is cancelled or fails cleans up what it holds itself, by dropping it. Dropping the `serve`
future (for example with `JoinHandle::abort`) runs no shutdown hook: there is nobody left to await it. It
does close the port, in a task of its own: Actix would go on serving on its threads otherwise. The state
is `Stopped` when that is done.

A stop by a signal also stops the Actix system at the end, whether it came during the start or later, as
Actix does. A process that spawned `serve` and waits in `System::run` ends then.

### What has stopped when they run

After the server stopped, Arc asks the publication relay and the catch-up loops to end, and **waits**
for them. They finish the pass that they are in, up to ten seconds, and are then aborted. Aborting
alone would not do: a SQLite statement runs on a blocking thread and outlives its cancelled future.
Then Arc waits for deliveries, flushes the acknowledgements and calls the hooks with a
`ShutdownReport` of what did not end in time.

Flushes of one process take turns. A flush whose caller was cancelled keeps its turn until its SQLite
statement has ended, so the last flush never overlaps one of the relay. SQLite bounds such a statement
with its busy timeout. A PostgreSQL connection can die without an error, so there a flush gives its turn
back after 30 seconds. The last flush gets ten seconds for each aggregate. When it fails or takes longer,
the report says so.

On PostgreSQL the last flush can save the acknowledgements and still not move the cursor, because another
session has locked `events`. That is no failure: nothing is delivered again. A background flush that comes
later does not move it either, so nothing is written after a clean report.

Requests that did not end within 30 seconds, or were cut off by SIGINT or SIGQUIT, are in the report too
(`work_cut_off`).

This order applies to every application. Before, the relay still ran during the flush.

### Supplied stores

`register_aggregate_with_stores::<A>(factory)` takes a function that returns `EsStores`, and keeps
projectors, snapshot policy and NATS. The factory is told whether to set up the schema or only
to check it (`SchemaSetup`). `arc_web::build_stores_with` builds Arc's own stores with a PostgreSQL
write guard, so that an application does not have to repeat the signing and append-only settings.

Stores without durable publication are refused with `EVENT_BUS=nats` before anything is synced.

### Refusing writes

`CommandBus::with_write_refusal` holds the check. It is asked before each attempt of a command, at
the start of a transaction, for each of its commands and before its commit, and before a subject
erasure. The error is the new `CommandBusError::WritesRefused` or `EventStoreError::WritesRefused`. It
is not transient, so it is never retried. `AppError` answers it with 503. A write guard that returns
`EventStoreError::WritesRefused` gets the same answer. The relay publishes nothing while the guard
refuses its acknowledgements that way: it would publish the same events in every pass, and they are the new
writer's to publish.

Both enums are non-exhaustive since 0.14, so this breaks no application.

The bus of a supplied stack (`register_aggregate_with_stack`) is already shared, so the builder cannot
add the check. `serve` refuses to start unless that bus has one.

### Standby

`start_in_standby()` opens the port with stores whose schema was only checked. Commands are refused.
`ServerHandle::activate()` then does, in this order: schema setup, projection sync, catch-up and
relay, and only then accepts writes.

- **Same objects.** Handlers keep the same command buses, engines and stores. For the schema setup, the
  store factory runs a second time with `SchemaSetup::Run`, and its stores are dropped. The code
  that sets up a schema is then the same as in a normal start.
- **One switch.** Commands, deliveries from outside and JWT sessions are released together, at the end
  of the activation. They stay released while the server stops, so requests in progress can finish.
- **Failure.** When schema setup or sync fails, writes stay refused, no loop was started, reads go on
  and `activate()` returns the error. Every step can be repeated, so the application can call it
  again. A single projection that cannot sync does not fail the activation, as it does not fail a
  start; it is in the result.
- **Who waits.** Activation runs in `serve`, so it goes on when its caller is dropped. A call before the
  port is open waits for it. A startup hook must not await it, because the port opens only after the hook.
- **Schema check.** Missing tables or columns fail the start and are named, and so does another type of
  `events.payload` or `snapshots.state` on PostgreSQL. Other types are not compared. A
  missing index or append-only trigger does not fail it: reads work without them, and activation adds them. A table that a projector creates in `init` is missing until a server without standby ran.
- **Read models.** The engine refuses every method that changes one, not only the endpoint: handlers hold
  the same engine. The activation syncs with a method of its own, `sync_while_refusing`.
- **Supplied stacks** cannot start in standby: their schema was set up before `serve`.

The four open points of #62:

| Question | Decision | Reason |
|---|---|---|
| JWT login and logout | **Refused** in standby: the handlers of `arc-auth-jwt` and `arc-app` answer 503. Existing tokens are still checked. | They write to the database of the active writer. A logout that is refused is visible to the client; one that is lost is not. |
| Durable access log | **Allowed** in standby. | Entries are only added, by any number of servers. Without it, reads of regulated data would fail, and standby exists to serve reads. |
| Projection endpoint called by Benthos | **Refused** in standby, in `ProjectionEngine` itself: the endpoint answers 503 and Benthos tries again. | It writes read models. Existing handlers need no change. |
| Ready hook | **Once, when the port is open**: in standby for a standby start. `Ready::state()` says which. | The copy can take reads then. The result of `activate()` already tells the application that it became the writer. |

`ServerHandle::state()` tells standby and active apart at any time.

## Consequences

- An application without hooks notices this:
  - At shutdown, the relay stops before the last flush.
  - The relay and the catch-up start after the port is bound, not while later aggregates are still being
    built. It is kept for every application for two reasons. A start that fails, for example because the
    port is taken, then publishes nothing and leaves no loop to end. And a normal start and an
    activation use the same step, which starts the loops and accepts writes at once. No request is
    missed: the server answers only after that step.
  - Flushes of one process take turns (see above), so one can wait for another.
  - Invalid settings of the stores are `InvalidInput` instead of `Other`, and other store errors keep the
    kind of their cause. When two things are wrong, another one can be reported first.
  - A last flush that hangs is given up after ten seconds.
  - On PostgreSQL with `EVENT_BUS=nats`, a flush that takes longer than 30 seconds is given up and
    tried again, with `the publication flush got no answer within 30s` in the log.
  - Dropping the `serve` future closes the port.
- A stop can take up to ten seconds longer when a relay or catch-up pass hangs.
- With hooks, a process that ignores cancellation (blocking code in an async hook) also delays signals.
- The API only grows: two error variants, new builder methods and new types, `#[non_exhaustive]` with
  constructors or getters.
- Generated resource handlers answered every command error with 400, and generated admin pages with 422. New
  ones answer a refused write with 503; existing applications change their handlers by hand.

### Limits

- **The check is not a fence.** The lock can be lost between the check and the write. Only a write guard
  on PostgreSQL closes that gap. SQLite has no equivalent.
- **Writes can continue after `stop()`**, while requests in progress finish (30 seconds by default).
- **The shutdown hook does not prove that writes have stopped.** Work that timed out can still be
  running, and so can a database statement that a cancelled startup or activation had started. The
  report says so (`ShutdownReport::is_clean`).
- **The guard covers the event store only**: not read models, JWT sessions, the access log,
  `arc-auth-db` or the application's own connections. `refuse_writes_when` does not cover
  those either, and it does not stop the relay or the catch-up.
- **Migrations and plugin setup** run outside `serve`, so no hook covers them. Standby
  does not stop plugins such as `arc-auth-db` from writing in their own handlers.
- **Reads in standby can be slightly out of date**, and the old and the new version must both work
  with the current schema during a handover.
- **Two things are still created in standby**, neither in the application's database: the NATS
  streams when they are missing, and the file of `ACCESS_LOG_DRIVER=sqlite`.
- **A PostgreSQL flush is cut off after 30 seconds.** A cursor move that always needs longer, for example
  over very many events, is tried again and again and never ends. Each try locks `events`, so
  writes wait for it. The acknowledgements are saved before, so nothing is lost; the cursor stays behind.
- **Without standby, a deploy must stop the old copy first.** A new copy that waits for the lock in
  a startup hook never becomes ready.

## Not chosen

- **A writer lock in Arc.** Owner decision: it depends on the platform.
- **A database connection that can be swapped at activation.** Handlers hold `web::Data` of the
  concrete buses, so every one would need another indirection.
- **Running the ready hook again at activation.** A hook that registers the copy with a load balancer
  would do it twice.
- **Refusing writes in a request filter.** It would have to guess which requests write, and would miss
  commands from other places.
- **A new `SessionStoreError` variant for standby.** That enum is exhaustive, so it would break
  applications. Handlers already answer its `Sink` error with 503.
