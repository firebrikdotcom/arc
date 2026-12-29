# ADR 0008: Forgettable payloads

- Status: **Accepted** (2026-12-28; accepted by the owner)
- Date: 2026-12-23
- Deciders: Arc framework architecture, owner (accepted 2026-12-28)
- Related: [Forgettable payloads](../forgettable-payloads.md), [Integrity Chain](../integrity-chain.md), [Append-only events table](../append-only-events.md), [ADR 0006: Projection Checkpoints](0006-projection-checkpoints.md), [ADR 0007: Multi-aggregate Transactions](0007-multi-aggregate-transactions.md)

## Context

Rules such as GDPR Article 17 can require erasing a person's data. Arc kept all of it in
`events.payload`, for ever. With signing on, changing or deleting such an event breaks its signature
and those of the later events in its stream.

## Decision

An aggregate can choose top-level payload fields and the person they belong to
(`Aggregate::forgettable`). Arc saves them in `event_personal_data`, and the event holds a marker for
each field and one salted hash. `EventStore::erase_subject` deletes a person's rows. It is opt-in, with
`ARC_FORGETTABLE_PAYLOADS`.

### The fields leave the event as early as possible

The command bus takes them out right after `handle`, before the audit stamp, `apply`, the snapshot, the
append and the delivery. Everything after that point works with markers, so no later code has to
remember to remove a value. New features on the write path are safe without doing anything.

The price: an aggregate never sees the value in its own state, not even right after the command. If it
did, snapshots would hold it, and the state would differ between a new event and a loaded one.

### Fail closed

A value that slips into an event cannot be erased. So these commands are refused, and save nothing:

- fields are chosen, but the store does not keep them apart (setting off, `arc-laravel`, custom store);
- a chosen field is not in the payload (a misspelled name would otherwise go unnoticed);
- the person's id is blank, or no field is named;
- the payload already uses the key `$arc_personal`. With the setting off, only a payload that a reader
  would take for one of Arc's is refused.

Reading and erasing fail closed too: an event with markers whose hash cannot be read is an error, and so
is erasing a blank id.

### The hash

`SHA-256("arc.personal.v1\0" + salt + person's id + fields)`, each part with its length before it. The
salt has 244 random bits, one salt for each event.

- It is part of the payload, so both signature formats cover it without a change.
- The salt is deleted with the fields. What stays behind cannot be used to test guesses, which matters
  because names and dates are easy to guess.
- The person's id is included, because a changed id would make an erasure miss the row.
- The hash covers the stored text, so the column is `TEXT` and is never rewritten as JSON.

### Erased is recorded, not guessed

An erasure writes the event's id to `event_personal_erasures` in the same transaction. A row that is
gone without that record is `Missing` and is logged as an error. The record wins over a row that exists:
after a partial restore, erased data is never shown again. It holds no person's id.

A lookup reads both tables in one statement, so an erasure at the same moment is seen whole or not at
all.

### Projectors get the values

Read models exist to show data, so the projection engine puts the values in just before `apply`. Event
handlers, NATS and Benthos get markers: a broker keeps copies that Arc cannot erase.

`apply_authoritative` gets an event store too, and most such projectors load their own stream from it.
The engine passes a store that puts the values into what it loads. With the plain store, live delivery
would show markers and a rebuild (which uses `apply`) values, so a projector could write blanks that its
rebuild tests never show. Everything else goes to the real store unchanged; events to publish keep their
markers. `personal::load` on such events does nothing.

A projector that reads a plain type works until the first erasure. The engine cannot know that before,
so it adds the event, the field and `Personal<T>` to the error. Generated projectors write `[erased]`.

A rebuild reads the values first and commits later. After the commit it checks whether anyone was erased
meanwhile, and runs again if so (three attempts, then an error). The live path has the same gap, for
milliseconds. Closing it would need a lock shared by the event store and the read-model store, which
can be different databases. Instead the guide puts the rebuild after the erasure, and the rebuild wins
over a late write through the checkpoint.

Error messages of projectors often repeat a value (serde's `invalid type: string "Ada"`), and they end
in logs and HTTP answers. So do those of a database that refuses a row, and checkpointed projections
write their rows only at the commit. The engine leaves out a message that repeats a personal value, a
key inside one, or a word of it, from any event that the projector was given. This also hides some
harmless messages. That is the safer mistake.

### Rebuild from a handler

Each aggregate has a projection engine of its own, and Actix keeps one value for each type, so
`web::Data<ProjectionEngine>` is the last one. `arc_web::ProjectionEngines` holds all of them and finds
the engine by the projection's name, which is unique in an app. The old value stays as it is.

### PostgreSQL's statistics

`ANALYZE` copies samples of a column into `pg_statistic`. They outlive the row, and `VACUUM FULL` does
not remove them. The columns with the person's id, the fields and the salt have a statistics target of
0, set in the transaction that creates the table. A later start only checks that the tables exist, and
takes no lock on them.

### Repeated requests

`DuplicateEvent` tells the app to compare the stored event with the request. With markers `==` is always
false, so `personal::compare_request` compares the real values. After an erasure the answer is
`PersonalDataGone`: everything that is left is the same. A resend never saves the fields again, because
the event's id is taken and the rows are inserted after the events.

## Consequences

- SQLite applications get the two tables from Diesel migrations, like every other table of
  `arc-es-sqlite` (owner decision, 2026-12-28; [ADR 0002](0002-framework-upgrade-contract.md)):
  `make migrate` creates them, also while the setting is off, and they stay empty. PostgreSQL creates
  them at the first start with the setting on, as before. Off, the payloads are byte for byte the same as
  before.
- `AppendRequest` has a new field and `EventStoreError` a new variant; both break some code at compile
  time. Custom stores keep compiling and refuse the feature.
- `bus.transaction` saves the fields with the events. Two buses with different settings cannot share a
  transaction.
- Reading events with such fields costs one more query for each batch.
- There is no foreign key to `events`, so test and maintenance scripts can empty the tables in any
  order.
- Read models, backups, logs and copies in other systems stay the app's work. The guide lists them.

## Not chosen

- **Crypto-shredding** (one key for each person, deleted to erase). It would also cover backups, but
  needs key storage, rotation and backups of its own. It may be added later; the marker has a version
  number for it.
- **Removing the payload from the signature**, so that events could be edited: any change to the
  history would then go unnoticed.
- **A foreign key with `ON DELETE CASCADE`**: events are never deleted, and an erasure must not depend
  on them.
- **Nested field paths and several people in one event**: more ways to choose the wrong thing. Choosing
  the parent field, or writing two events, covers both.
- **Moving data out of old events**: it would change signed history.
