# Append-only events table

Arc only adds rows to the `events` table. It never changes or deletes a saved event. The database
itself does not know that: by default, anyone with write access can run an `UPDATE` or a `DELETE`.

With one setting, the database refuses those statements:

```dotenv
ARC_EVENTS_APPEND_ONLY=true    # not set by default
```

## What it does

An Arc process reads the setting when it starts. The setting **only tightens**: it can install the
trigger, never remove it.

| `ARC_EVENTS_APPEND_ONLY` | At start |
|---|---|
| `true` (or `1`) | Installs the trigger, or repairs it when somebody disabled or changed it |
| not set, or empty | Changes nothing; logs an `INFO` line once when the trigger is on |
| `false` (or `0`) | Changes nothing; logs a `WARN` line once when the trigger is on |
| anything else | Stops startup: ``invalid ARC_EVENTS_APPEND_ONLY `yes`; expected true or false`` |

**No setting turns it off.** Once the trigger is in the database it stays there until you run the app's
one-shot command [`events append-only off`](#turn-it-off). So a laptop, a test run or a `migrate` job
with `false` cannot remove it for every server.

This is what the trigger does:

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

**It is off by default**, for new and existing apps: without the setting, Arc never installs the trigger.

## Turn it on

1. Set `ARC_EVENTS_APPEND_ONLY=true` in the environment (or `.env`) of **every** Arc process that uses
   the database: servers, seeders, `migrate` jobs and the [console](console.md).
2. On SQLite, run the migrations if you have not yet. Arc does not start with the setting on when the
   `events` table is missing or from an older version.
3. Restart them. Each start that changes something logs one line:

   ```
   INFO ARC_EVENTS_APPEND_ONLY is true: installed the trigger that refuses UPDATE, DELETE and TRUNCATE on events
   ```

   The line comes from `arc_es_sqlite` or `arc_es_postgres`. If your `RUST_LOG` lists targets, it
   needs `arc_es=info` to show it. Apps created with an earlier version do not have that yet: see
   [Logs](upgrading.md#logs).

4. Check it. This statement must fail with the error above:

   ```sql
   -- PostgreSQL
   UPDATE events SET actor_id = actor_id WHERE false;
   -- SQLite (needs at least one event)
   UPDATE events SET actor_id = actor_id;
   ```

**Database rights (PostgreSQL).** To install the trigger, the role needs the `TRIGGER` right on
`events` and `CREATE` on its schema. Only the owner of `events` can remove or repair it. A role
without the rights stops at startup with an error that says so. It starts normally when the trigger
already matches the setting, or when the setting is not set, so you can install the trigger once with
the owner's role. See [A role that does not own `events`](#a-role-that-does-not-own-events-postgresql).

**Locks (PostgreSQL).** A start that has nothing to change only reads, and waits for nobody.
Installing, repairing or removing the trigger needs a short lock on `events`:

- Installing waits for open transactions that write to `events`, and for maintenance such as `VACUUM`.
  Removing or repairing also waits for transactions that only read it, such as a long report or
  `pg_dump`.
- The start waits in attempts, with a pause of the same length between them. One attempt lasts half a
  second longer than the server's `deadlock_timeout`: 1.5 seconds with PostgreSQL's default. During an
  attempt new events wait. While it removes or repairs the trigger, reads of `events` wait too.
- An autovacuum on `events` does not hold the start up: PostgreSQL cancels it after `deadlock_timeout`,
  and runs it again later. It does not cancel a `VACUUM` that somebody started, or an autovacuum "to
  prevent wraparound": the start waits for those.
- An attempt never lasts longer than 10 seconds. If `deadlock_timeout` is 10 seconds or more, the start
  also waits for an ordinary autovacuum.
- While it waits, the start logs a warning that names the session in the way.
  [`ARC_SCHEMA_LOCK_TIMEOUT_SECS`](configuration.md#schema-setup-lock-wait-postgresql) limits the total
  wait. Other servers that start meanwhile wait for this one.

### Several servers

Only `true` changes the database, so one process with `true` is enough, in any order. A process without
the setting, or with `false`, leaves the trigger on and says so once in its log (SQLite says "the
triggers ... are", PostgreSQL "the trigger ... is"):

```
INFO ARC_EVENTS_APPEND_ONLY is not set, and the trigger that refuses UPDATE, DELETE and TRUNCATE on events is still on. To remove it, run the app's `events append-only off` command once (docs/append-only-events.md)
WARN ARC_EVENTS_APPEND_ONLY is false, and the trigger that refuses UPDATE, DELETE and TRUNCATE on events is still on: the setting never removes it. To remove it, run the app's `events append-only off` command once (docs/append-only-events.md)
```

When somebody disabled or changed the trigger and the setting is not set, the start logs:

```
WARN ARC_EVENTS_APPEND_ONLY is not set, and the append-only trigger on events is there but disabled or changed. Start with ARC_EVENTS_APPEND_ONLY=true to repair it, or run the app's `events append-only off` command to remove it
```

Give all processes the same value anyway, and check the trigger (step 4) after the last one started. An
Arc version without this setting leaves the trigger as it is.

## Turn it off

Removing the trigger is one command, run once, not a setting:

1. Set `ARC_EVENTS_APPEND_ONLY=false`, or remove the line, for **every** process. A process that starts
   with `true` installs the trigger again.
2. Run the command once, from the application's folder, with the `DATABASE_URL` (and
   `DATABASE_DRIVER`) of the database:

   ```bash
   cargo run -- events append-only off        # or the built binary: <app> events append-only off
   ```

   It logs one of these lines at `INFO` (target `arc_web`, shown with the default `RUST_LOG`):

   ```
   Removed the append-only trigger on events. A process that starts with ARC_EVENTS_APPEND_ONLY=true installs it again: set it to false or remove it everywhere first.
   No append-only trigger on events: nothing to remove.
   ```

   and logs a `WARN` line `events append-only off: removed the trigger(s) ...`. Any other words fail
   with ``unknown events command `...`; usage: events append-only off``.

- **PostgreSQL:** only the owner of `events` can remove the trigger. Another role fails with
  `events append-only off: could not remove the append-only trigger on events: ... Only the owner of events can remove the trigger: run the command with that role, or remove it by hand. See docs/append-only-events.md`.
  The command waits for the same lock as a start, within
  [`ARC_SCHEMA_LOCK_TIMEOUT_SECS`](configuration.md#schema-setup-lock-wait-postgresql).
- **An application generated before 0.14** has no `events` command. Add it (see
  [Migrating to 0.14](migrating-to-0.14.md#step-10-add-the-events-command-to-srcmainrs)), or remove the
  trigger by hand:

  ```sql
  -- PostgreSQL, as the owner of events
  DROP TRIGGER IF EXISTS arc_events_append_only ON events;
  DROP FUNCTION IF EXISTS arc_events_append_only();
  -- SQLite
  DROP TRIGGER IF EXISTS arc_events_no_update;
  DROP TRIGGER IF EXISTS arc_events_no_delete;
  ```

## Change events on purpose

Use these steps to fill in a new column (backfill), to delete old events, or to empty the table of a
test database.

1. **Make a backup.**
2. **Turn it off**: set `ARC_EVENTS_APPEND_ONLY=false` (or remove the line) for every process.
3. **Remove the trigger** once: [`events append-only off`](#turn-it-off). Restart the processes so that
   they read the new value.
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
  table. `ALTER TABLE events ALTER COLUMN ... TYPE ... USING ...` rewrites every event, and no trigger
  sees it. If your app connects as the owner of `events`, so can anyone with the app's password. For
  real protection on PostgreSQL, let the app use
  [a role that does not own `events`](#a-role-that-does-not-own-events-postgresql).
- **Anyone who can write the SQLite file.** They can drop the triggers or replace the file.
- **`REPLACE INTO events` and `INSERT OR REPLACE` on SQLite.** When the `event_id`, or the
  aggregate type, aggregate id and sequence together, are already stored, they replace that row, and
  SQLite runs no delete trigger for it unless that connection has set
  `PRAGMA recursive_triggers = ON`. The integrity signature detects such a change.
- **Statements on a partition or a child table** of `events` on PostgreSQL, if you created one, and
  sessions with `session_replication_role = replica`.
- **Other tables.** Read models, snapshots and `users` can still be changed.
- **False new events.** Anyone who can insert can add events.

## A role that does not own `events` (PostgreSQL)

With two roles, someone with the app's password cannot remove the trigger:

- `arc_owner` owns `events`. Use it only for upgrades and planned changes. If your app already runs, this
  is the role it uses now.
- `arc_app` is the role of the servers. It owns Arc's other tables, because Arc checks and creates their
  tables and indexes at every start, but not `events`.

The examples use the schema `public`.

1. **Create the role**, as a database admin. Let `arc_owner` use what `arc_app` owns:

   ```sql
   CREATE ROLE arc_app LOGIN PASSWORD 'change-me';
   GRANT arc_app TO arc_owner;
   GRANT USAGE, CREATE ON SCHEMA public TO arc_owner, arc_app;
   ```

2. **Create or upgrade the tables, and install the trigger.** Stop the servers. With `arc_owner` in
   `DATABASE_URL` and `ARC_EVENTS_APPEND_ONLY=true`, run `migrate`, start one server, and stop it when
   it is ready.
3. **Hand over every table except `events`**, as `arc_owner`:

   ```sql
   DO $$
   DECLARE
     t regclass;
   BEGIN
     FOR t IN SELECT oid FROM pg_class
              WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'p')
                AND relname <> 'events' AND pg_get_userbyid(relowner) = current_user
     LOOP
       EXECUTE format('ALTER TABLE %s OWNER TO arc_app', t);
     END LOOP;
   END $$;
   GRANT SELECT, INSERT, UPDATE ON events TO arc_app;
   GRANT USAGE ON SEQUENCE events_id_seq TO arc_app;
   ```

   The `UPDATE` right does not let the app change events: the trigger refuses it. Arc needs it for a
   `LOCK TABLE` when it moves the publication cursor. From PostgreSQL 17 on, replace it with
   `MAINTAIN`, so that the app cannot change events while the trigger is off either:

   ```sql
   REVOKE UPDATE ON events FROM arc_app;
   GRANT MAINTAIN ON events TO arc_app;
   ```

4. **Start the servers with `arc_app`** in `DATABASE_URL`. Keep `ARC_EVENTS_APPEND_ONLY=true`: a start
   then fails if the trigger is gone, because `arc_app` cannot install it. Without the setting, or with
   `false`, they start too and leave the trigger in place.
5. **Check it**, as `arc_app`. Both statements must fail:

   ```sql
   UPDATE events SET actor_id = actor_id WHERE false;
   ALTER TABLE events DISABLE TRIGGER arc_events_append_only;
   ```

Repeat steps 2 and 3 for every Arc upgrade: only the owner can change `events`, and new tables must be
handed over. For a planned change, use the SQL with `DISABLE TRIGGER` [above](#change-events-on-purpose)
as `arc_owner`.

**What `arc_app` must not do or have.** Most of these are ways to remove the trigger:

- be a superuser, or a member of `arc_owner` (`GRANT arc_owner TO arc_app`). On PostgreSQL 15 and older,
  also no `CREATEROLE`;
- own `events`, the function `arc_events_append_only`, the schema, or the database. The owner of a schema
  can drop every table in it, and the owner of the database owns the schema `public` from PostgreSQL 15
  on;
- the rights `DELETE`, `TRUNCATE`, `TRIGGER` or `ALL` on `events`. Arc needs none of them, and
  the first two work again while the trigger is off.

It can still add false events, and change the tables that it owns.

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

- Every start through `arc-stack` reads the setting: `arc-web` apps, `arc-ffi` and code that calls
  `build_stores` or `build`.
- Code that creates a store itself decides for itself: `PostgresEventStore::with_append_only(true)`
  before `initialize_schema()`, or `SqliteEventStore::apply_append_only(true)`. `false`, `None`, or no
  call leave the trigger as it is: no value removes it. To follow the environment, pass
  `arc_stack::config::events_append_only()?`, an `Option<bool>`.
- To remove the trigger in code (a test that edits `events` by hand, for example), call
  `SqliteEventStore::remove_append_only()` or `PostgresEventStore::remove_append_only()`. Both return
  `Ok(true)` when they removed it and `Ok(false)` when there was none.
  `arc_stack::es_stack::remove_events_append_only(driver, url)` (also
  `arc_web::helpers::es_stack::remove_events_append_only`) does it from a database URL, and
  `arc_web::commands::events::run` is the command itself.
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
  or disable the PostgreSQL trigger as above. The next start with `ARC_EVENTS_APPEND_ONLY=true` puts
  them back.
