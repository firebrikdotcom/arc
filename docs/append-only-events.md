# Append-only events table

Arc only adds rows to the `events` table. It never changes or deletes a saved event. The database
itself does not know that: by default, anyone with write access can run an `UPDATE` or a `DELETE`.

With one setting, the database refuses those statements:

```dotenv
ARC_EVENTS_APPEND_ONLY=true    # default: false
```

## What it does

When an Arc process starts, it makes the database match the setting.

| | PostgreSQL | SQLite |
|---|---|---|
| Refused on `events` | `UPDATE`, `DELETE`, `TRUNCATE`, a `MERGE` that updates or deletes, and `INSERT ... ON CONFLICT DO UPDATE` | `UPDATE`, `DELETE` and `INSERT ... ON CONFLICT DO UPDATE` that touch a row |
| How | the trigger `arc_events_append_only` | the triggers `arc_events_no_update` and `arc_events_no_delete` |

A refused statement changes nothing and fails with this error (SQLSTATE `23000` on PostgreSQL):

```
arc: events is append-only (ARC_EVENTS_APPEND_ONLY); see docs/append-only-events.md
```

The same goes for a delete that reaches `events` through a foreign key of your own.

Everything Arc does keeps working: saving events, `bus.transaction`, refusing duplicate events,
snapshots, publishing, rebuilding read models, [erasing a person](forgettable-payloads.md), and Arc's
own schema upgrades.

**It is off by default**, for new and existing apps.

## Turn it on

1. Set `ARC_EVENTS_APPEND_ONLY=true` in the environment (or `.env`) of **every** Arc process that uses
   the database: servers, seeders, `migrate` jobs and the [console](console.md).
2. On SQLite, run the migrations if you have not yet. Arc does not start with the setting on when the
   `events` table is missing or from an older version.
3. Restart them. Each start that changes something logs one line:

   ```
   INFO ARC_EVENTS_APPEND_ONLY is on: installed the trigger that refuses UPDATE, DELETE and TRUNCATE on events
   ```

   The line comes from `arc_es_sqlite` or `arc_es_postgres`. If your `RUST_LOG` lists targets, add
   `arc_es=info` to see it. Apps created with an earlier version do not have that yet.

4. Check it. This statement must fail with the error above:

   ```sql
   -- PostgreSQL
   UPDATE events SET actor_id = actor_id WHERE false;
   -- SQLite (needs at least one event)
   UPDATE events SET actor_id = actor_id;
   ```

A value other than `true`, `false`, `1` or `0` stops startup.

**Database rights (PostgreSQL).** To install the trigger, the role needs the `TRIGGER` right on
`events` and `CREATE` on its schema. Only the owner of `events` can remove or repair it. A role
without the rights stops at startup with an error that says so. It starts normally when the trigger
already matches the setting, so you can install it once with the owner's role.

**Locks.** A start that has nothing to change only reads, and waits for nobody. Installing or removing
the trigger on PostgreSQL needs a short lock on `events`. The start tries for one second at a time
until open transactions on the table finish, so new events wait one second at most.
[`ARC_SCHEMA_LOCK_TIMEOUT_SECS`](configuration.md#schema-setup-lock-wait-postgresql) limits the total
wait.

### Several servers

**The last process that starts decides.** A process without the setting counts as off, and removes the
trigger. It logs a warning when it does:

```
WARN ARC_EVENTS_APPEND_ONLY is off: removed the trigger that refused UPDATE, DELETE and TRUNCATE on events. If other servers have it on, give every server the same value
```

During a rolling restart this is harmless, because events are saved with and without the trigger. Give
all processes the same value, and check the trigger (step 4) after the last one started. An Arc
version without this setting leaves the trigger as it is.

## Change events on purpose

Use these steps to fill in a new column (backfill), to delete old events, or to empty the table of a
test database.

1. **Make a backup.**
2. **Turn it off**: set `ARC_EVENTS_APPEND_ONLY=false` for every process.
3. **Restart them all.** The first start removes the trigger.
4. **Make the change** in one transaction, for example:

   ```sql
   BEGIN;
   UPDATE events SET source_ip = '0.0.0.0' WHERE source_ip IS NULL;  -- backfill
   DELETE FROM events WHERE aggregate_type = 'Cart' AND aggregate_id = 'cart-1';  -- a whole old stream
   COMMIT;
   ```

   To empty a **test** database, delete the snapshots, read models and publication records too:

   ```sql
   -- PostgreSQL
   TRUNCATE events, snapshots, event_publications, event_publication_cursors,
            event_publication_acks, projection_checkpoints RESTART IDENTITY;
   -- SQLite
   DELETE FROM event_publications; DELETE FROM event_publication_cursors;
   DELETE FROM event_publication_acks; DELETE FROM projection_checkpoints;
   DELETE FROM snapshots; DELETE FROM events;
   ```

   Then empty your read-model tables (`users_view`, for example), and `event_personal_data` and
   `event_personal_erasures` if you use [forgettable payloads](forgettable-payloads.md).
5. **Turn it on**: set `ARC_EVENTS_APPEND_ONLY=true` again for every process.
6. **Restart them all**, and [check it](#turn-it-on).

After the change:

- Read models and snapshots keep what they had. Delete the snapshots of the streams you changed
  (`DELETE FROM snapshots WHERE aggregate_type = 'Cart' AND aggregate_id = 'cart-1'`), then
  [rebuild the read models](configuration.md#force-a-projection-rebuild): add
  `ARC_PROJECTIONS_REBUILD=all` to the next start only.
- Delete a whole stream, never only its first events. Arc needs all events of a stream from number 1.
- With `EVENT_INTEGRITY_KEY` set, a changed event **still breaks its chain**, whatever this setting
  says. Only fields that the signature does not cover can change, such as `source_ip` above. See
  [Integrity chain](integrity-chain.md#algorithm).

On PostgreSQL, the owner of `events` can also make a short change without a restart. New events wait
until this transaction ends:

```sql
BEGIN;
ALTER TABLE events DISABLE TRIGGER arc_events_append_only;
UPDATE events SET source_ip = '0.0.0.0' WHERE source_ip IS NULL;
ALTER TABLE events ENABLE TRIGGER arc_events_append_only;
COMMIT;
```

## What it does not protect against

It stops mistakes, and code or people that only have normal write access. It does not stop:

- **A database admin or the owner of the table.** They can disable or drop the trigger, or drop the
  table. If your app connects as the owner of `events`, so can anyone with the app's password. For
  real protection on PostgreSQL, let the app use a role that does not own `events`.
- **Anyone who can write the SQLite file.** They can drop the triggers or replace the file.
- **`REPLACE INTO events` and `INSERT OR REPLACE` on SQLite.** With an id that is already stored, they
  replace the row, and SQLite runs no delete trigger for it unless that connection has set
  `PRAGMA recursive_triggers = ON`. The integrity signature detects such a change.
- **Statements on a partition or a child table** of `events` on PostgreSQL, if you created one, and
  sessions with `session_replication_role = replica`.
- **Other tables.** Read models, snapshots and `users` can still be changed.
- **False new events.** Anyone who can insert can add events.

## This setting or `integrity_signature`?

They do different things, and work together:

| | `ARC_EVENTS_APPEND_ONLY` | [`integrity_signature`](integrity-chain.md) |
|---|---|---|
| Does | **prevents** changes: the statement fails | **detects** changes: reading the event fails |
| Works against | normal write access | everyone without the key, also a database admin |
| Misses | someone who may disable the trigger | deleted newest events, and most audit fields |
| Turn on with | this setting | `EVENT_INTEGRITY_KEY` |

Use both when you must be able to show that events were not changed.

## Rust code and Laravel apps

- Every start through `arc-stack` follows the setting: `arc-web` apps, `arc-ffi` and code that calls
  `build_stores` or `build`.
- Code that creates a store itself decides for itself: `PostgresEventStore::with_append_only(true)`
  before `initialize_schema()`, or `SqliteEventStore::apply_append_only(true)`. Without the call the
  database stays as it is.
- [`arc-laravel`](laravel.md) does not read the setting, and works with the trigger in place. If no
  other Arc process uses the database, create the trigger in a migration of your app:

  ```sql
  -- PostgreSQL
  CREATE FUNCTION arc_events_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    RAISE EXCEPTION 'arc: events is append-only (ARC_EVENTS_APPEND_ONLY); see docs/append-only-events.md'
      USING ERRCODE = 'integrity_constraint_violation';
  END
  $$;
  CREATE TRIGGER arc_events_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON events
    FOR EACH STATEMENT EXECUTE FUNCTION arc_events_append_only();
  ```

  ```sql
  -- SQLite
  CREATE TRIGGER arc_events_no_update BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT, 'arc: events is append-only (ARC_EVENTS_APPEND_ONLY); see docs/append-only-events.md'); END;
  CREATE TRIGGER arc_events_no_delete BEFORE DELETE ON events BEGIN SELECT RAISE(ABORT, 'arc: events is append-only (ARC_EVENTS_APPEND_ONLY); see docs/append-only-events.md'); END;
  ```

- A migration of your own that runs `UPDATE events` or `DELETE FROM events` must first drop the SQLite
  triggers (`DROP TRIGGER IF EXISTS arc_events_no_update; DROP TRIGGER IF EXISTS arc_events_no_delete;`)
  or disable the PostgreSQL trigger as above. The next start puts them back.
