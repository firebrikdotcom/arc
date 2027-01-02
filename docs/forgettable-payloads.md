# Forgettable payloads

Rules such as GDPR Article 17 can require you to erase a person's data. Events are kept for ever, and
with `EVENT_INTEGRITY_KEY` a changed or deleted event breaks its signature. So personal data inside an
event cannot be erased.

With forgettable payloads, the fields that you choose are saved in a separate table. The event holds a
marker in their place. Erasing a person deletes their rows from that table; the events and their
signatures stay valid.

**It is off by default**, and an app that does not use it does not change.

This is a tool, not legal advice. Which data you must erase, and when, is for you to decide.

## What is saved

The aggregate returns this payload:

```json
{ "customer_id": "c-1", "plan": "basic", "name": "Ada Lovelace" }
```

The event holds this. So do snapshots, NATS messages and everything else that is made from the event:

```json
{
  "customer_id": "c-1",
  "plan": "basic",
  "name": { "$arc_personal": "stored" },
  "$arc_personal": { "v": 1, "hash": "5f0c..." }
}
```

`{"name":"Ada Lovelace"}` goes to the table `event_personal_data`, with the person's id and a random
salt, in the same database transaction as the event: both are saved, or neither.

The hash covers the fields, the person's id and the salt, and the event's signature covers the hash.
So Arc notices when somebody changes the fields. The salt is deleted with the fields. After that,
nobody can use the hash to try out names until one fits.

## Turn it on

1. Upgrade **every** process that uses the database first, with the setting still off. An older Arc
   version does not know the markers, and hands them to your projectors as if they were values.
2. Set this for every process, and restart them:

   ```dotenv
   ARC_FORGETTABLE_PAYLOADS=true    # default: false
   ```

   The fields are saved in two tables, `event_personal_data` and `event_personal_erasures`:

   - **SQLite:** they come from the Arc migration `create_forgettable_payloads`, and a start only checks
     that they exist. An application created with `arc new` 0.14 or later has them in its base
     migration (`00000000000000_arc_base`), and `make setup` or `make migrate` creates them, also with
     the setting off. An application created earlier must add the migration
     `migrations/2026-12-28-000001_create_forgettable_payloads/` itself, then run `make migrate`: see
     [step 8 of Migrating to 0.14](migrating-to-0.14.md#step-8-add-the-forgettable-payloads-migration-sqlite). This repository's sample application (`arc-app`)
     includes it. Without the tables, a start with the setting on stops with:

     ```
     Database error: ARC_FORGETTABLE_PAYLOADS=true, but the tables event_personal_data and event_personal_erasures are missing. The tables of personal fields come from the Arc migration create_forgettable_payloads: run the migrations (`make migrate`), see docs/forgettable-payloads.md
     ```

   - **PostgreSQL:** the first start with the setting on creates them, so that start needs a role that
     may create tables. In this repository's sample application (`arc-app`), `migrate` on PostgreSQL
     with the setting on creates them too; the `migrate` of an application made with `arc new` does not.

   A value other than `true`, `false`, `1` or `0` stops startup.
3. Choose the fields, in the aggregate. The person's id must be in the event:

   ```rust
   use arc_core::personal::{Forgettable, Personal};

   fn forgettable(event: &Event) -> Option<Forgettable> {
       match event.event_type.as_str() {
           "CustomerRegistered" => {
               let person = event.payload["customer_id"].as_str().unwrap_or_default();
               Some(Forgettable::new(person, ["name"]))
           }
           _ => None,
       }
   }
   ```

4. Read these fields as `Personal<T>`, in the aggregate and in projectors:

   ```rust
   #[derive(Deserialize)]
   struct CustomerRegistered {
       plan: String,
       name: Personal<String>,
   }
   ```

   `Personal` is `Value`, `Stored` (kept apart), `Erased` or `Missing` (lost, but nobody was erased).
   It also reads events from before you turned this on. A projector that reads a plain `String` works
   until the first person is erased, and then stops. The error names the event and the field.

   A projector must show that a value is gone. Do not turn it into an empty text:

   ```rust
   let name = match customer.name {
       Personal::Value(name) => name,
       Personal::Erased => "[erased]".to_string(),
       _ => "[missing]".to_string(),
   };
   ```

   A resource made with `arc generate resource` needs less. See [A generated app](#a-generated-app).
5. Delete the old snapshots of this aggregate type, because they can hold values:
   `DELETE FROM snapshots WHERE aggregate_type = 'Customer';`. The next commands create new ones.

If an aggregate chooses fields and the setting is off, the command fails and nothing is saved. Arc
never puts the values into the event instead.

### Choosing fields

- **Only top-level fields.** To keep `address.street` apart, choose `address`.
- **Every chosen field must be in the payload**, or the command fails. A misspelled name would
  otherwise leave the value in the event for ever. Put `null` when there is no value.
- **One person per event.** For an event about two people, write two events.
- **Use ids that say nothing**, such as a random UUID, for the person, the aggregate and the actor
  (`actor_id`). They stay in the event for ever. An e-mail address as an id cannot be erased.
- **Look at the other fields.** Arc keeps only the chosen ones apart. A free text such as "called Ada
  about her order", a file name or a link can hold personal data too. So can `source_ip` and
  `user_agent` in the [audit metadata](audit-metadata.md).
- The key `$arc_personal` belongs to Arc. A payload that uses it is refused. With the setting off, only
  a payload that uses it as Arc does is refused.

### A generated app

This makes the name of a customer forgettable in an app with `arc generate resource Customer --api`.
Here the customer is the person, so the id of the aggregate is the person's id. Two changes are enough
after `ARC_FORGETTABLE_PAYLOADS=true`.

1. Choose the field in `src/domain/customer/aggregate.rs`, inside `impl Aggregate for CustomerAggregate`:

   ```rust
   // src/domain/customer/aggregate.rs
   fn forgettable(event: &Event) -> Option<arc_core::personal::Forgettable> {
       match event.event_type.as_str() {
           CREATED | RENAMED => Some(arc_core::personal::Forgettable::new(
               event.aggregate_id.clone(),
               ["name"],
           )),
           _ => None,
       }
   }
   ```

   From then on, `name` in the state of the aggregate is `None`. The generated commands do not use it.
2. Add a route that erases a customer. This is the new file `src/domain/customer/erase.rs`:

   ```rust
   // src/domain/customer/erase.rs
   use super::aggregate::CustomerAggregate;
   use actix_web::{delete, web, HttpResponse, Responder};
   use arc_core::command_bus::CommandBus;
   use arc_core::event_store::EventStoreError;
   use arc_web::ProjectionEngines;
   use serde_json::json;

   /// Every projection, of any aggregate, whose rows show personal fields of a customer.
   const WITH_PERSONAL_FIELDS: &[&str] = &["CustomerProjector"];

   /// DELETE /api/customers/{id}/personal-data
   #[delete("/{id}/personal-data")]
   pub async fn erase_customer(
       id: web::Path<String>,
       bus: web::Data<CommandBus<CustomerAggregate>>,
       projections: web::Data<ProjectionEngines>,
   ) -> impl Responder {
       let report = match bus.erase_subject(&id).await {
           Ok(report) => report,
           // This server accepts no changes at the moment. Nothing was erased.
           Err(error @ EventStoreError::WritesRefused) => {
               return HttpResponse::ServiceUnavailable()
                   .json(json!({ "error": error.to_string() }))
           }
           Err(error) => {
               return HttpResponse::InternalServerError()
                   .json(json!({ "error": error.to_string() }))
           }
       };
       for name in WITH_PERSONAL_FIELDS {
           if let Err(error) = projections.rebuild_projection(name).await {
               // The fields are erased, but copies are left: this must be called again.
               return HttpResponse::InternalServerError()
                   .json(json!({ "error": error.to_string(), "events": report.events }));
           }
       }
       HttpResponse::Ok().json(json!({ "events": report.events }))
   }
   ```

   Add `pub mod erase;` to `src/domain/customer/mod.rs`. In `config` of `src/domain/customer/api.rs`,
   add `.service(super::erase::erase_customer)` after `.service(delete_customer)`. There the route has
   the same protection as the others of this resource. Without `--api-auth` that is **none**: add it
   before you use this. If the function has `web::scope("")`, it is from Arc 0.13 or earlier: first see
   [Upgrading](upgrading.md#several-resources-with-an-api).

   A rebuild that runs while the app saves events can put older rows back for a short time: a customer
   who was just created can be missing from the read model until the next catch-up pass (every 60
   seconds, unless you changed or turned off `ARC_PROJECTIONS_CATCH_UP_SECS`). No event is lost, and no
   erased value comes back. To avoid it, rebuild while the app does not accept writes. After several
   erasures, rebuild once at the end, not after each one.

   A rebuild reads all events of its projection. With very many events, rebuild later in a job, and
   say so in the answer.

The generated projector then writes `[erased]` or `[missing]` when a name is gone, and needs no change.
A projector generated by Arc 0.13 or earlier stops at the first erased name. Replace its `payload_name`
in `src/domain/customer/projector.rs`, and add `use arc_core::personal::Personal;`:

```rust
fn payload_name(event: &Event) -> ProjectionResult<String> {
    match serde_json::from_value(event.payload["name"].clone()) {
        Ok(Personal::Value(name)) => Ok(name),
        Ok(Personal::Erased) => Ok("[erased]".to_string()),
        Ok(Personal::Missing) => Ok("[missing]".to_string()),
        _ => Err(ProjectionError::other(
            "event payload missing string field 'name'",
        )),
    }
}
```

The `UserProjector` that older versions of `arc new` generated has the same problem in its function
`field`, in `src/domain/user/projector.rs`. Its `users_view` allows an e-mail address only once, so the
text must differ for each user. Add `use arc_core::personal::Personal;` there too:

```rust
fn field(event: &Event, name: &str) -> ProjectionResult<String> {
    match serde_json::from_value(event.payload[name].clone()) {
        Ok(Personal::Value(value)) => Ok(value),
        Ok(Personal::Erased) => Ok(format!("[erased {}]", event.aggregate_id)),
        Ok(Personal::Missing) => Ok(format!("[missing {}]", event.aggregate_id)),
        _ => Err(ProjectionError::other(format!(
            "event payload missing '{name}'"
        ))),
    }
}
```

## Who sees the values

| Reader | Sees |
|---|---|
| A projector: the event, and the events that it loads in `apply_authoritative` | the values, or `Erased` / `Missing` |
| The aggregate: `handle`, `apply`, its state and snapshots | `Stored` |
| `dispatch`'s result, event handlers, NATS and Benthos | the marker |
| `load_stream` and other reads of the event store | the marker |

- **The aggregate never has the value.** If a rule needs it, send it with the command. To compare
  later, keep something that is not personal in another field.
- **Your own code asks for the values:**

  ```rust
  let mut events = store.load_stream("Customer", "c-1").await?;
  arc_core::personal::load(store, &mut events).await?;
  ```

  After this, the events hold personal data. Do not save, publish or log them. A second call changes
  nothing, so a projector may call it, but does not need to.
- **A projector that keeps an event store of its own**, instead of using the one that
  `apply_authoritative` gets, sees markers in what it loads from it.
- **A consumer of NATS messages must ask your app**, for example through an endpoint that checks who
  is asking, loads the event and calls `personal::load`. That endpoint answers "erased" after an
  erasure. A consumer that saves the answer has a copy that you must clean too.

**What it costs.** Saving costs one more `INSERT` for each event with such fields. Reading costs one
more query for each batch:

- live delivery: one for each event and each projector that handles it, and one more each time the
  projector loads events itself. The generated projectors load their stream once for each event;
- a rebuild: one for every 1,000 events, and as many again to see whether anybody was erased meanwhile.

**A changed row** is reported as `EventStoreError::PersonalDataMismatch` with the event's id, and a
rebuild that reads it fails. Restore the row from a backup, or erase the person. If the changed part is
`subject_id`, `erase_subject` does not find the row and answers `0`. Then erase it by the event's id:

```sql
BEGIN;
INSERT INTO event_personal_erasures (event_id, erased_at_us)
VALUES ('EVENT-ID', (extract(epoch FROM now()) * 1000000)::bigint)  -- PostgreSQL
-- SQLite: VALUES ('EVENT-ID', unixepoch() * 1000000)
ON CONFLICT DO NOTHING;
DELETE FROM event_personal_data WHERE event_id = 'EVENT-ID';
COMMIT;
```

**A lost row** reads as `Missing`, and Arc logs an error with the event's id (with
`arc_core=info` in `RUST_LOG`: see [Logs](upgrading.md#logs)). **A changed marker** in
the event itself is an error too, also without `EVENT_INTEGRITY_KEY`.

**Errors and logs.** Arc's own errors, logs and `Debug` texts never hold a value or the person's id.
When a projector, or the database that refuses its row, fails with a message that repeats a value or a
word of it, Arc leaves the message out. It knows the values of the events that the projector was given or
loaded, but not a value that the projector read back from its own table. The errors that
`handle` returns, and what your own code logs, are up to you.

## Erase a person

Arc can erase its own table. It does not know which copies your app made. Work through all the steps.

1. **Stop new data about the person.** Close the account, and wait until requests and jobs that are
   running have finished. A command that runs during the erasure can save a new row after it.
2. **Erase.** One call covers all events of the person, of every aggregate type in this database:

   ```rust
   let report = bus.erase_subject("c-1").await?;
   ```

   `report.events` says how many events lost their fields. If the person has several ids, call it for
   each one. Arc does not check who may do this: allow it only for the right people, and record it.

   **If the first answer is `0`, check the id.** Nothing is stored for exactly this text: the person
   was erased before, or the id is wrong. `" c-1"` and `"c-1"` are different ids. A blank id is an
   error.

   Check: call it again. It must answer `0`. If it does not, step 1 was not finished. The other way
   round it proves nothing: a command that is still open saves its row later. Call it once more after
   all of these steps.
3. **Clean the read models.** They hold copies of the values. Rebuild every projection that shows
   personal fields, also those of other aggregates. In a handler:

   ```rust
   // projections: web::Data<arc_web::ProjectionEngines>
   projections.rebuild_projection("CustomerProjector").await?;
   ```

   The name is what `Projector::name()` returns, not the name of the table. In a generated resource it
   is `CustomerProjector`. Do not use `web::Data<ProjectionEngine>` here: every aggregate has an engine
   of its own, and that is only the one of the aggregate that was registered last. Code with a stack
   of its own calls `stack.projection_engine.rebuild_projection(...)`.

   Or restart once with this. A name that does not exist stops the start, and the error lists the
   names:

   ```dotenv
   ARC_PROJECTIONS_REBUILD=CustomerProjector    # for one start only
   ```

   [A generated app](#a-generated-app) has a handler that does steps 2 and 3.

   The rebuilt rows hold what your projector writes for `Erased`. Do this **after** step 2. If a
   person is erased while a rebuild runs, Arc rebuilds again. Tables that no projector rebuilds,
   search indexes and caches need a delete of your own.

   Check: search these tables for the person's name or e-mail address.
4. **Snapshots** hold only markers for events that were saved after you chose the fields. If you
   skipped step 5 of [Turn it on](#turn-it-on), do it now.

   This is not enough for an aggregate that also has **older events**. Those hold the value in plain
   text, and the state is made from them, so a new snapshot holds it again. Do not keep the field in
   the aggregate's state, and delete the snapshots once after that change. The old event itself still
   has the value: see [Limits](#limits).
5. **NATS** messages, the dead-letter stream included, hold markers only. The exception is messages
   from before you chose the fields. They stay in the stream until its limits remove them, or until
   you purge them:

   ```bash
   nats stream purge EVENTS --subject 'events.customer.customer_registered'
   ```

   This deletes **all** messages with that subject. First make sure that every consumer has read them.
   Tell the systems that asked your app for the values to delete their copies.
6. **Free space in the database.** A database keeps deleted bytes in its files for a while. To remove
   them now:

   ```sql
   -- PostgreSQL: locks each table while it runs. Do this for each of your read-model tables too.
   VACUUM (FULL, ANALYZE) event_personal_data;
   VACUUM (FULL, ANALYZE) customers_view;
   -- PostgreSQL, only for a read-model table that is empty now:
   ALTER TABLE customers_view ALTER COLUMN data TYPE jsonb;
   -- SQLite: locks the database while it runs.
   VACUUM;
   PRAGMA wal_checkpoint(TRUNCATE);
   ```

   PostgreSQL also keeps samples of the values of each table for its query planner (`pg_stats`). `ANALYZE`
   replaces them, but not in a table without rows: there, only the `ALTER TABLE` line removes them. Arc
   turns these samples off for the personal fields and the person's id in `event_personal_data`. Do not
   add an index on an expression to that table, because it has samples of its own.

   PostgreSQL also has the bytes in its write-ahead log until it reuses those files, and in WAL
   archives.
7. **Backups** keep the person's data, the salt included, until they expire. Give backups an end date,
   and tell the person when that is, if your rules ask for it. Keep a list of erased ids and dates
   **outside** this database. After you restore a backup, repeat steps 2 and 3 for everyone who was
   erased after it was made, before users can reach the app.
8. **Logs and other copies**: your application logs, exports, e-mails, files, the
   [queue on a device](offline-queue.md), and the database server's log. PostgreSQL can log the values
   of slow or failed statements: set `log_parameter_max_length = 0`, and leave
   `log_parameter_max_length_on_error` at `0`. These settings do not cover the text of an error
   itself, such as `invalid input syntax for type integer: "..."`, which repeats the value.

   Arc has tables with copies of its own, which `erase_subject` does not change either:
   - `access_log`, if you use the [access log](access-logging.md): the id of the reader and of the
     record, and the IP address and `User-Agent` if you turned those on. With the `sqlite` driver, it is
     in a file of its own.
   - `users` of [`arc-auth-db`](auth-plugins.md#arc-auth-db): name, e-mail address and password hash.
     `role_changes` keeps the user's id, also after you delete the user.

Every step is safe to repeat.

**After an erasure**, signatures still verify, aggregates load, commands work, and read models rebuild.
The erased fields read as `Erased`. The table `event_personal_erasures` keeps the event's id and the
time, but not who the person was. If a row comes back later, from a partly restored backup for example,
Arc still answers `Erased`, and `erase_subject` deletes it again.

### Database rights (PostgreSQL)

Saving, reading and erasing never need `UPDATE` or `DELETE` on `events`, so all of this works with
[`ARC_EVENTS_APPEND_ONLY`](append-only-events.md).

| Work | `event_personal_data` | `event_personal_erasures` |
|---|---|---|
| Save and read events | `SELECT`, `INSERT` | `SELECT` |
| Erase a person | `SELECT`, `DELETE` | `SELECT`, `INSERT` |

If your servers use
[a role that does not own `events`](append-only-events.md#a-role-that-does-not-own-events-postgresql),
its steps make `arc_app` the owner of both tables, and it can save, read and erase. There is nothing
more to do. If you turn the setting on later, `arc_app` creates the tables itself (PostgreSQL creates
them at start).

You can also let only a third role erase, so that the password of the app is not enough for it. Run
this as a database admin after the other steps, and again each time you repeat them:

```sql
CREATE ROLE arc_privacy LOGIN PASSWORD 'change-me';   -- the first time only
GRANT USAGE ON SCHEMA public TO arc_privacy;
ALTER TABLE event_personal_data OWNER TO arc_owner;
ALTER TABLE event_personal_erasures OWNER TO arc_owner;
REVOKE ALL ON event_personal_data, event_personal_erasures FROM arc_app;
GRANT SELECT, INSERT ON event_personal_data TO arc_app;
GRANT SELECT ON event_personal_erasures TO arc_app;
GRANT SELECT, DELETE ON event_personal_data TO arc_privacy;
GRANT SELECT, INSERT ON event_personal_erasures TO arc_privacy;
```

`arc_privacy` has no rights on `events`, so do not start a server with it. Erase with a small program
that calls `PostgresEventStore::new(url).await?.erase_subject("c-1").await?`. The rebuild in step 3
still runs with `arc_app`. Such a program goes past the command bus, so it also erases while the server
[refuses writes](server-hooks.md#refuse-writes) or is in standby.

## Limits

- **Old events do not change.** Personal data in events from before you chose the fields stays there,
  and in every state and snapshot made from them.
- **Backups** hold erased data until they expire.
- **Read models and other copies** are not cleaned by `erase_subject`.
- **A projection that is just running** can read a value before the erasure and save it after. The
  rebuild in step 3 removes it.
- **Something remains**: that the event happened, when, by whom, the ids, the fields that you did not
  choose, and the *names* of the ones that you did.
- **Anyone who can read the database can read the values.** They are not encrypted.
- **The record of an erasure is not signed.** Somebody who can write to `event_personal_erasures` can
  make a value read as `Erased` while its row still exists. Nothing reports that. This finds such
  rows: `SELECT event_id FROM event_personal_data JOIN event_personal_erasures USING (event_id);`. A
  partly restored backup gives them too.
- **Code that appends events without a command bus** (`append`, `append_to`) saves payloads as they
  are. Call `arc_core::personal::split` first, and pass both results to `append_request`.
- **[`arc-laravel`](laravel.md) does not support it.** A command with chosen fields is refused there.
  It cannot read them either: on a database that a Laravel app shares with an Arc process, a
  `ProjectionEngine` over `LaravelEventStore` stops at the first event with such fields, with "operation
  is not supported by this store". Run those projections in the Arc process.

## Turn it off

First remove `forgettable` from your aggregates, or their commands fail. Then set
`ARC_FORGETTABLE_PAYLOADS=false`. The tables stay, and reading and erasing what they hold keeps
working. Do not drop them: the fields would read as an error.

An older Arc version does not know the markers, so do not go back to one after the first such event.

## Possible later: crypto-shredding

Another way is to encrypt the personal fields with one key for each person, and to delete the key to
erase them. The big advantage is that it also covers old backups and copies, as long as the keys are
kept somewhere else. It needs a safe place for the keys, with backups and rotation of its own, and a
lost key loses the data. Arc does not have this. It could be added later beside forgettable payloads:
the marker in the event has a version number for that.

## In Rust code

- `arc-stack` reads the setting: `arc-web` apps, `arc-ffi`, and code that calls `build_stores` or
  `build`.
- Code that creates a store itself calls `PostgresEventStore::with_forgettable_payloads(true)` before
  `initialize_schema()`, or `SqliteEventStore::with_forgettable_payloads(true).await?`. Tests can use
  `InMemoryEventStore::new().with_forgettable_payloads(true)`.
- A store of your own implements `supports_personal_data`, `personal_data` and `erase_subject`, and
  saves `AppendRequest::personal`. Without them it refuses such fields. `erase_subject` should start
  with `personal::validate_subject`.
- A store that **wraps** another one must forward `supports_personal_data`, `personal_data` and
  `erase_subject`, and pass `append_request` and `append_batch` on whole. If it leaves one out, the
  compiler does not notice. Commands are then refused, and reads fail with "operation is not
  supported by this store".
- `web::Data<arc_web::ProjectionEngines>` reaches the projections of every aggregate in a handler.
- To answer a repeated request, compare with `arc_core::personal::compare_request`. See
  [Safe retries](command-bus.md#safe-retries).

The reasons behind this design are in
[ADR 0008](architecture-decisions/0008-forgettable-payloads.md).
