# ADR 0010: Event retention

- Status: **Proposed** (2027-01-01)
- Date: 2027-01-01
- Deciders: Arc framework architecture, owner
- Related: [Append-only events table](../append-only-events.md), [Integrity Chain](../integrity-chain.md), [Forgettable payloads](../forgettable-payloads.md), [ADR 0006: Projection Checkpoints](0006-projection-checkpoints.md), [ADR 0008: Forgettable Payloads](0008-forgettable-payloads.md), issue #46 (retention periods and holds), issue #50 (backups and archives)

The number 0009 is used by the open pull request #54.

## Context

Arc keeps every event for ever. Some applications must remove old records after a fixed time, and all
of them pay for an `events` table that only grows. Three features stand in the way of removing an event:

1. **The append-only trigger** (`ARC_EVENTS_APPEND_ONLY`) refuses every `UPDATE`, `DELETE` and
   `TRUNCATE` on `events`. Today the ways around it are to turn it off, restart every process, make the
   change and turn it on again, or, on PostgreSQL, that the owner of `events` disables it inside one
   transaction. Both open the whole table.
2. **The integrity chain.** Each signature covers the signature before it, and a stream is verified from
   its event number 1. Without the first events, the rest cannot be verified. The guide says: "Delete a
   whole stream, never only its first events."
3. **Snapshots** would be the only record of what was removed. But a snapshot is a cache today: there is
   one for each stream, it is overwritten, and it is ignored and written again when its MAC or its
   revision does not fit. A projection rebuild does not use it at all; it reads the events from number
   1.

In this ADR a **stream** is all events of one aggregate instance (`aggregate_type`, `aggregate_id`).

## Decision

Retention is opt-in, with `ARC_EVENT_RETENTION`. It has two steps, and an optional one between them. All
work on **one whole, closed stream**:

1. **Archive**: move the stream's events from `events` to `event_archive`, with a signed checkpoint.
2. **Move to a colder tier** (optional): copy the archived stream to a storage driver, for example S3,
   verify the copy, and only then delete it from `event_archive`.
3. **Expire**: delete the archived events, in whichever tier they are, when their retention period has
   ended and no hold applies. The checkpoint stays.

### The rule belongs to the aggregate type, the unit is the stream

An aggregate declares its rule next to `Aggregate::forgettable`:
`Aggregate::retention() -> Option<&'static str>` returns a category name and nothing else, and `None`
unless it is written. A category name has only `a-z`, `0-9` and `_`; another name stops startup. The
deployment gives each category its periods. So the answer to "per aggregate or per stream" is: the rule
is written once for an aggregate type, and it is applied to one stream at a time, always to all of its
events.

Arc never removes the first part of a stream that is still in use:

- a live aggregate would depend on a snapshot that Arc cannot build again after a change of its
  revision;
- every projection rebuild of that stream would start from a state that the projector never saw;
- "events 1 to 400 of this order are gone" is hard to explain in an audit; "this order was closed and
  its record ended on this day" is not.

The checkpoint has a first and a last sequence number, so a later ADR can allow such a cut without a new
format.

### Closed

An aggregate says when it is closed: `Aggregate::is_closed(&self) -> bool`, `false` unless it is
written. Closed is final. The command bus refuses every command for a closed stream itself, before
`handle`, with `StreamClosed`, so no aggregate has to remember it. The time of the last event is the
stream's `closed_at`.

This changes one promise of [safe retries](../command-bus.md#safe-retries): a resend of the command that
closed the stream gets `StreamClosed`, and later `StreamArchived`, not `DuplicateEvent`. The application
then looks the event up by its id, also in the archive.

A stream that never closes is never archived and never expires. An application that must remove the
records of "a customer who left" closes that customer's streams with a command.

### Archive first, delete only from the archive

Events leave `events` in one way only: a move to `event_archive` in one transaction, in the same
database (ADR 0005). The archive has the same columns and keeps the `id`, so the order over all streams
is still known. Deleting happens later, and never in `events`. The final state of each stream is in
`event_archive_states`.

Archiving and expiring answer two different needs. "Keep it for seven years" needs the events, but not
in the table that every command reads. "Do not keep it longer" needs a real delete. An event that was
removed in one step could not be checked before it is gone, and a wrong rule would lose data at once.

Before it archives a stream, Arc checks that:

- the stream is closed, and `closed_at` is older than the category's `archive_after`;
- all its events are published;
- every checkpointed projection that handles an event type of this stream has a checkpoint at or past
  the stream's last event of those types. A projection without checkpoints does not block: it is built
  again from `events` and `event_archive`;
- with `EVENT_INTEGRITY_KEY`: the whole chain verifies from number 1. An unsigned event is an error;
- the aggregate gives a final state. If `to_snapshot` returns `None`, the stream is not archived, and
  the command reports it.

Only the application knows its projections. So the command checks them with the application's engines
before the store's transaction, and gives the store their names; the store checks those checkpoints
again inside the transaction.

Then, in one transaction, the store writes the final state, copies the events, writes the checkpoint,
and deletes the events, their rows in `event_publication_acks` and the row in `snapshots`.

An append must never start an archived stream again: after the move, the unique keys of `events` no
longer stop a second event number 1. So, with retention on, every append takes a lock for its stream
(on PostgreSQL an advisory lock for the transaction; SQLite has one writer already) and fails with
`StreamArchived` when the log has an `archived` row for the stream. The archive takes the same lock. An
append at the same moment comes first, and the archive then fails and changes nothing, or it comes
second and is refused.

This holds only when every writer follows it:

- every process that writes to the database has the same `ARC_EVENT_RETENTION` value, as for
  `ARC_EVENTS_APPEND_ONLY`;
- a writer that does not know retention (`arc-laravel`, a custom store, an older Arc) must not share a
  database where it is on.

After that:

- `append`, `load` and a command for this stream fail with `StreamArchived`.
- `load_archived` returns the events and the final state, verified. After it expires it fails with
  `StreamExpired`.
- A projection rebuild reads `events` and `event_archive` together, in the order of `id`. So archiving
  changes no read model. A projection can leave the archive out (`includes_archive`), which makes its
  rebuild faster.
- The fields of [forgettable payloads](../forgettable-payloads.md) stay in `event_personal_data`.
  `erase_subject` works on archived events as before: the archive holds only markers.

### Colder tiers are drivers

The database is always the hot tier, and it always holds the log. `event_archive` is the first archive
tier, and it is built in, because the move out of `events` must be one transaction. Every colder tier is
an `ArchiveDriver` that the application registers by name:

- `put(key, bytes)`, `get(key)` and `delete(key)`, and nothing else. A driver does not know events,
  periods or holds. `delete` of a key that is not there succeeds, so it can be repeated.
- One stream is one object. It holds the rows of `event_archive`, with every column, and the final
  state. The format has a version number. The key is a random id, so it reveals no aggregate id.

A move must not need a transaction over two systems. So the order makes it safe:

1. Write a `moving` row with the driver's name and the key. A stream has at most one. A repeated move
   uses the same driver and key, also when the settings have changed or are gone since.
2. `put` the object.
3. `get` it again, and check it against the `archived` row: the count, the hash, the last signature and
   the MAC of the final state. With a key, also verify the whole chain.
4. In one database transaction, with the lock for the stream: check that the newest row of the stream is
   `moving`, write a `moved` row, and delete the stream from `event_archive` and `event_archive_states`.
   The `moved` row holds a SHA-256 hash of the object's bytes, which also covers the audit fields that
   no signature covers.

A crash before step 4 leaves the stream in the database. Its object, if there is one, is known from the
`moving` row: the next move writes it again, or the purge deletes it. Until the stream expires, there is
always a verified copy.

Only one retention command that changes data runs on a database at a time; a second one stops at once.
So a move cannot meet an expire or another move. If step 4 still finds an `expired` row, because the
command lost its lock, it deletes the object.

- `load_archived` reads the log, gets the object from its driver, checks it and returns the same result,
  only slower. It reads the log and the rows in one statement, so it sees a move whole or not at all.
  `append`, `load` and commands need only the log, so they never wait for a driver.
- A rebuild reads the cold streams first, one after the other, then the database in the order of `id`.
  So across tiers it does not follow `id`; within a stream it always follows the sequence. A projection
  that needs the order of several streams keeps their categories in the database. A driver that cannot
  be reached stops the rebuild; a stream is never left out silently.
- A projection without checkpoints is built again at every start, and must not fetch the cold tier each
  time. So the command refuses to move a stream when such a projection handles one of its event types,
  unless the projection leaves the archive out. For the same reason a start refuses such a projection
  when a stream that it would read has moved and not expired. `includes_archive` covers all tiers.
- Forgettable fields stay in `event_personal_data`, in the database. An object holds only markers, so
  `erase_subject` never has to change one.
- A stored object is encrypted by the driver or its service. Arc adds no encryption of its own.

### The final state is a record, not a cache

`event_archive_states` keeps one sealed state for each stream, built from the verified events when the
stream is archived. It uses the existing snapshot MAC (`arc.snapshot.v1`), which covers the signature of
the last event. It is not in `snapshots`, where it could be overwritten. It is deleted with the events,
because it can hold what the period says must go. With forgettable payloads it holds markers, like every
state.

### The checkpoint keeps the chain verifiable

`event_retention_log` gets one row for each step. It is never changed. A row holds:

- its number, its kind (`archived`, `moving`, `moved`, `expired` or `purged`) and the time;
- the stream, its first and last sequence number, the number of events and `closed_at`;
- the stored signature text of the last event, and the MAC of the final state;
- a SHA-256 hash over the events: for each event in order, the fields that the `v2` signature covers and
  its stored signature text (empty when it has none), each with its length. It is the same for unsigned,
  `v1` and `v2` events, and it is there also when no key is set;
- the category and the period that were applied, and the key id;
- from the `moving` row on: the driver's name and the object's key, and from `moved` on its hash;
- the MAC of the row before it, and its own MAC:
  `HMAC-SHA256(key, "arc.retention.v1" || 0x00 || MAC of the row before || fields)`, each field with
  its length.

The log is one chain over all streams. Adding a row takes one lock for the log, and its number is
unique, so two runs at the same time cannot both follow the same row.

The last signature already depends on every event of the stream, so the checkpoint fixes the whole
stream with one value. What can be verified:

| State | Check |
|---|---|
| Archived | The events verify from number 1 as before; the last signature, the count and the hash are those of the checkpoint; the final state fits its MAC; the log verifies from its first row. |
| Moved | The object fits the hash in the `moved` row, and then everything as for an archived stream. |
| Expired | The log verifies. It shows that a stream with this many events, this last signature and this final state existed, and which rule removed it and when. |

The integrity chain cannot see a deleted stream. The log can: an archived stream without its events, or
a moved one without its object, and without an `expired` row is `Missing`, and that is an error. As in
ADR 0008, removed is recorded, not guessed. The log has the limits of the chain itself: its newest rows
can be deleted unseen, and someone who has the key can sign anything.

Without a key, the log has hashes and no MACs. It then finds damage, not tampering.

### The trigger stays on

There is no switch and no bypass for the command. The trigger changes its rule: a `DELETE` on `events`
is allowed for a row only when `event_archive` holds the same row, and the log holds an `archived` row
for its stream that includes its sequence number. `UPDATE` and `TRUNCATE` are refused as before. An
`INSERT` passes no trigger, as today.

On PostgreSQL this needs two triggers in place of one: the check of a delete runs for each row, and
`TRUNCATE` can only be refused for each statement. The check at startup, which today expects one trigger
of one form, learns both forms. SQLite gets the same condition in `arc_events_no_delete`.

With `ARC_EVENTS_APPEND_ONLY` on, the new tables are protected too:

| Table | `UPDATE` | `DELETE` |
|---|---|---|
| `events` | refused | only a row that is in the archive |
| `event_archive`, `event_archive_states` | refused | only when the log has a `moved` or `expired` row for the stream |
| `event_retention_log` | refused | refused |

So the database allows "delete what was archived" and "delete what has moved or expired", and nothing
else. A session flag that the trigger trusts, or `DISABLE TRIGGER` inside the command, would open the
whole table to everyone who can write to it. That is the thing the setting exists to stop.

What this does not stop: someone with write access can insert a false log row and then delete. Without
the key that row has no valid MAC, so the next verification reports it. They can remove it again only
if they own the log. The trigger prevents mistakes; the signatures show tampering. Both guides say this
already.

**With two roles** ([a role that does not own `events`](../append-only-events.md#a-role-that-does-not-own-events-postgresql)):

- `arc_owner` turns retention on. Only the owner of `events` can replace its trigger. It also owns the
  three new tables, so the guide's step that hands Arc's tables to `arc_app` leaves them out.
- `arc_app` gets `SELECT` and `INSERT` on the three tables, and `DELETE` on `events`, `event_archive`
  and `event_archive_states`.
- The guide says today that `arc_app` must not have `DELETE` on `events`. With retention on it has, and
  the trigger is then the only thing between the app's password and a delete. While the trigger is off,
  that role can delete events. An application that does not accept this runs the retention command as
  `arc_owner` and gives `arc_app` no new right on `events`.

### Periods and holds (issue #46)

This ADR gives issue #46 the mechanism. It sets no period.

- **Category**: the name that `Aggregate::retention()` returns. Issue #46 lists the categories; for
  events, the aggregate type decides the category.
- **Periods** come from the deployment, for each category, in days: `archive_after`
  (`ARC_EVENT_RETENTION_ARCHIVE_AFTER_<CATEGORY>`, 0 when not set) and `delete_after`
  (`ARC_EVENT_RETENTION_DELETE_AFTER_<CATEGORY>`), with the category in upper case. Without
  `delete_after` nothing expires. A value that cannot be read stops the command.
- **A colder tier** is chosen for each category too: `ARC_EVENT_RETENTION_COLD_AFTER_<CATEGORY>` in days
  from `closed_at`, and `ARC_EVENT_RETENTION_COLD_DRIVER_<CATEGORY>` with the driver's name. Without
  them the stream stays in the database. One without the other, or an unknown name, stops the command.
  Only an archived stream can move, and one that is due to expire is not moved.
- **The clock starts** at `closed_at`, not at the time of the archive. A job that runs late does not
  make the period longer. `delete_after` counts from `closed_at` too.
- **A hold** is a row in `event_retention_holds` for one stream, one category or everything, with a
  reference to its reason. Expiring checks the holds in its own transaction. A hold stops expiring only:
  archiving and moving lose nothing. A hold does not stop the clock. When it is released, what is past
  its period expires at the next run. Placing and releasing are recorded.
- **Expiring** writes the `expired` row first, because the trigger asks for it, and then deletes the
  archived events, the final state and the stream's rows in `event_personal_data`, in one transaction.
  From then on the stream is `StreamExpired`. If it has a `moving` row, the driver then deletes the
  object, and a `purged` row records it. Each run repeats this for every `expired` stream that has a
  `moving` row and no `purged` one. `verify` lists those streams, and checks that the objects of
  `purged` rows are gone. A hold that is placed after the `expired` row has no effect.
- **Write-once storage**, such as S3 Object Lock, is the driver's setting. Its lock must end before
  `delete_after`; otherwise the delete is refused until it ends, and the stream stays on that list.

Left to issue #46: whether a hold also stops `erase_subject` (today it does not), holds for a person
instead of a stream, and the audit and access records, which are not events. They should use the same
holds table and the same job.

### The command

The command needs the aggregate types and the projections, so it belongs to the application's binary,
not to the `arc` tool: `cargo run -- retention archive`, and later `move`, `expire`, `verify` and
`hold`, each with `--dry-run` where it changes data. `arc-web` provides it, and it is registered like
`serve`. A new app has it; an existing app adds one arm to its `main.rs`, as the upgrade guide will say.
The same steps are methods on the store.

To find its work, the command takes the streams of each aggregate type with a rule whose last event is
older than `archive_after`, loads each one and asks `is_closed`.

Arc starts nothing by itself: the application's scheduler runs the command. One stream is one
step at a time, so a run that stops half-way leaves every stream whole.

## Consequences

- Off, nothing changes: no tables, and the trigger keeps its form. On, the stores create the tables
  and replace the trigger, as the owner of `events`.
- A process with retention off and `ARC_EVENTS_APPEND_ONLY=true` puts the old trigger back at its
  start, and archiving then fails until a process with retention on starts. This is one more reason
  for the same value everywhere.
- These guides change with the code: `append-only-events.md` (the two triggers, the rights of `arc_app`,
  no `arc-laravel` on such a database), `integrity-chain.md`, `command-bus.md` (safe retries),
  `forgettable-payloads.md`, `configuration.md` and `upgrading.md`.
- The trigger has a new form. An older Arc process that starts with `ARC_EVENTS_APPEND_ONLY=true` would
  put the old one back. So: upgrade every process first, then turn retention on, as with
  `EVENT_INTEGRITY_SIGN_ACTOR`.
- `Aggregate` gets two methods with defaults, `EventStore` gets new methods and `EventStoreError` new
  variants. Custom stores and `arc-laravel` keep compiling and refuse the feature.
- Code that reads `events` with SQL of its own no longer sees archived streams.
- The log keeps the aggregate id for ever. Use an opaque id, as for a signed actor.
- Events in the archive cannot be signed again. A key rotation that signs events again must wait for
  verification with several keys; until then, keep the old key for the archive.
- Backups, copies in a broker and read models of an expired stream stay the application's work (issue
  #50). A projection is told that a stream expired, so it can remove its rows; a later rebuild no longer
  sees the stream.
- Versions, replicas and backups that a storage service keeps of an object are outside Arc. A `purged`
  row says only that the driver's delete succeeded (issue #50).
- The doctor command of issue #65 should also check the archive and the log.

## Not chosen

- **Deleting by age** (`DELETE FROM events WHERE timestamp < ...`): it cuts streams at any point, and
  breaks each of the three features.
- **Cutting a live stream at a snapshot**: see above. The format leaves room for it.
- **Deleting without an archive**: one step, but nothing can be checked after it, and "keep it, but not
  here" has no answer.
- **A bypass for the trigger**: a session setting, `DISABLE TRIGGER`, or off and on again.
- **Signing the rest of the chain again after a cut**: it changes signed history, and old signatures in
  backups stay valid.
- **Replacing old payloads by their hash in place**: an `UPDATE` of signed events.
- **Partitions by date that are dropped**: a stream lies in many partitions, and the trigger does not
  see statements on a partition.
- **Moving events from `events` straight to a driver**: the trigger could not check that the copy
  exists, because it sees only the database.
- **Tiering below Arc**, where the store reads old data from S3 by itself: it needs a storage engine of
  its own, and works by age, not by stream.
- **Opening an archived stream again**: closed is final. A later log kind could allow it.

## Open for the owner

1. Is "closed streams only" enough for the first version, or is there an aggregate that never closes and
   must still lose old events?
2. Should a rebuild read the archive by default (chosen here), or leave it out by default?
3. May the log keep the aggregate id after the events are gone, or only a hash of it (issue #48)?

## First code task

Archive closed streams:

- `ARC_EVENT_RETENTION`, `Aggregate::retention()` and `archive_after`;
- `Aggregate::is_closed` and the refusal in the command bus;
- `event_archive`, `event_archive_states` and the `archived` log row with its MAC and the lock for the
  log;
- the lock for a stream and `StreamArchived` in `append` and `load`;
- the new trigger rule on both backends, and the rights for two roles;
- `load_archived`, and rebuilds that read the archive;
- `retention archive` with `--dry-run` in the application's binary.

Its tests run with the trigger on. An `archived` row records the `delete_after` of that moment, empty
when none is set; the `expired` row records the one that was applied. The log's format has the fields
for drivers from the start. `ArchiveDriver` and the move follow as the second code task. Expiring,
`delete_after` and holds follow after issue #46 has its answers.
