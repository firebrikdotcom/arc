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

   The first start creates the tables `event_personal_data` and `event_personal_erasures`. On
   PostgreSQL, that start needs a role that may create tables. A value other than `true`, `false`, `1`
   or `0` stops startup.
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
   It also reads events from before you turned this on.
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
- The key `$arc_personal` belongs to Arc. A payload that uses it is refused.

## Who sees the values

| Reader | Sees |
|---|---|
| A projector's `apply` | the values, or `Erased` / `Missing` |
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

  After this, the events hold personal data. Do not save, publish or log them.
- **A projector with its own `apply_authoritative`** gets the event with its values, but the events
  that it loads itself have markers. Call `personal::load` on them. The `UserProjector` of a generated
  app is such a projector.
- **A consumer of NATS messages must ask your app**, for example through an endpoint that checks who
  is asking, loads the event and calls `personal::load`. That endpoint answers "erased" after an
  erasure. A consumer that saves the answer has a copy that you must clean too.

Reading costs one more query for each batch of events with such fields, and saving costs one more
`INSERT` for each event.

**A changed row** is reported as `EventStoreError::PersonalDataMismatch` with the event's id, and a
rebuild that reads it fails. Restore the row from a backup, or erase the person. **A lost row** reads
as `Missing`, and Arc logs an error with the event's id.

**Errors and logs.** Arc's own errors, logs and `Debug` texts never hold a value or the person's id.
When a projector fails with a message that repeats a value, Arc leaves the message out. The errors that
`handle` returns, and what your own code logs, are up to you.

## Erase a person

Arc can erase its own table. It does not know which copies your app made. Work through all the steps.

1. **Stop new data about the person.** Close the account, and wait until requests and jobs that are
   running have finished. A command that runs during the erasure can save a new row after it.
2. **Erase.** One call covers all events of the person, of every aggregate type in this database:

   ```rust
   let report = bus.erase_subject("c-1").await?;   // or erase_subject on the event store
   ```

   `report.events` says how many events lost their fields. If the person has several ids, call it for
   each one. Arc does not check who may do this: allow it only for the right people, and record it.

   Check: call it again. It must answer `0`. If it does not, step 1 was not finished.
3. **Clean the read models.** They hold copies of the values. Rebuild every one that shows personal
   fields, with `ProjectionEngine::rebuild_projection("customers")`, or with one restart:

   ```dotenv
   ARC_PROJECTIONS_REBUILD=customers    # for one start only
   ```

   The rebuilt rows hold what your projector writes for `Erased`. Do this **after** step 2. If a
   person is erased while a rebuild runs, Arc rebuilds again. Tables that no projector rebuilds,
   search indexes and caches need a delete of your own.

   Check: search these tables for the person's name or e-mail address.
4. **Snapshots** hold markers only, so there is nothing to do. The exception is a snapshot from before
   you chose the fields. If you skipped step 5 of [Turn it on](#turn-it-on), do it now.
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
   -- PostgreSQL: locks each table while it runs. Add your read-model tables.
   VACUUM FULL event_personal_data;
   -- SQLite: locks the database while it runs.
   VACUUM;
   PRAGMA wal_checkpoint(TRUNCATE);
   ```

   PostgreSQL also has them in its write-ahead log until it reuses those files, and in WAL archives.
7. **Backups** keep the person's data, the salt included, until they expire. Give backups an end date,
   and tell the person when that is, if your rules ask for it. Keep a list of erased ids and dates
   **outside** this database. After you restore a backup, repeat steps 2 and 3 for everyone who was
   erased after it was made, before users can reach the app.
8. **Logs and other copies**: your application logs, exports, e-mails, files, the
   [queue on a device](offline-queue.md), and the database server's log. PostgreSQL can log the values
   of slow or failed statements: set `log_parameter_max_length = 0`, and leave
   `log_parameter_max_length_on_error` at `0`.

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
more to do. If you turn the setting on later, `arc_app` creates the tables itself.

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
still runs with `arc_app`.

## Limits

- **Old events do not change.** Personal data in events from before you chose the fields stays there.
- **Backups** hold erased data until they expire.
- **Read models and other copies** are not cleaned by `erase_subject`.
- **A projection that is just running** can read a value before the erasure and save it after. The
  rebuild in step 3 removes it.
- **Something remains**: that the event happened, when, by whom, the ids, the fields that you did not
  choose, and the *names* of the ones that you did.
- **Anyone who can read the database can read the values.** They are not encrypted.
- **Code that appends events without a command bus** (`append`, `append_to`) saves payloads as they
  are. Call `arc_core::personal::split` first, and pass both results to `append_request`.
- **[`arc-laravel`](laravel.md) does not support it.** A command with chosen fields is refused there.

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
  saves `AppendRequest::personal`. Without them it refuses such fields.
- To answer a repeated request, compare with `arc_core::personal::compare_request`. See
  [Safe retries](command-bus.md#safe-retries).

The reasons behind this design are in
[ADR 0008](architecture-decisions/0008-forgettable-payloads.md).
