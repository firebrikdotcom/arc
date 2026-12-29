# Integrity Chain (Step 5)

Each event in the store can carry an HMAC-SHA256 signature over its content
plus the previous event's signature. Tampering with any historical row
invalidates every downstream signature — the chain is tamper-evident.

§164.312(c)(1) Integrity Controls.

The signature **detects** a change when the event is read. It does not stop the
change. To make the database refuse it, turn on `ARC_EVENTS_APPEND_ONLY`: see
[Append-only events table](append-only-events.md), which also
[compares the two](append-only-events.md#this-setting-or-integrity_signature).

To be able to erase personal data without breaking the chain, keep it out of the event: see
[Forgettable payloads](forgettable-payloads.md). The signature then covers a salted hash of it.

## Algorithm

```
sig(0)   = ""                                                  -- genesis
sig(n)   = hex( HMAC-SHA256(key, sig(n-1) || canonical(event_n)) )
```

`canonical(event)` is JSON of the tuple
`(event_id, aggregate_type, aggregate_id, sequence, event_type, payload, timestamp)`
that is, the immutable parts of the event. The `audit` fields are **not** covered: a
change of `actor_id`, `actor_session_id`, `source_ip`, `user_agent`,
`timestamp_utc_us`, `causation_id` or `correlation_id` in the database goes
unnoticed. `actor_id` can be covered with a setting, see
[Sign the actor](#sign-the-actor); the others cannot. The `integrity_key_id`
column is not covered either.

## What it does not detect

- **Deleted newest events.** If the last events of a stream, or the whole stream,
  are deleted, the rest still verifies.
- **A change that nobody reads.** An event is checked when it is read. A command
  that starts from a snapshot reads the snapshot and the events after it, so a
  change to an older event is reported only by a read of the whole stream.
- **Someone who has the key** can sign anything.

## API

```rust
trait IntegrityChain {
    fn sign_event(&self, prev: &EventSignature, event: &Event)
        -> Result<EventSignature, IntegrityError>;

    fn verify_chain(&self, events: &[(Event, EventSignature)])
        -> IntegrityResult;
}

let chain = HmacSha256Chain::new(thirty_two_byte_key)?;
let sig1 = chain.sign_event(&EventSignature::genesis(), &event1)?;
let sig2 = chain.sign_event(&sig1, &event2)?;

assert_eq!(
    chain.verify_chain(&[(event1, sig1), (event2, sig2)]),
    IntegrityResult::Valid
);
```

`verify_chain` reports the first failure as `IntegrityResult::Broken`:

- `BrokenAt { sequence, aggregate_id }` — signature mismatch (tamper)
- `OutOfOrder { expected, sequence, aggregate_id }` — gap or reordering

`verify_chain` accepts both formats described below. To check one stored event
yourself, call `integrity::verify_event`: it reads the format from the stored
signature. Do not compare a stored signature with the result of `sign_event`.

## Sign the actor

By default the signature says *what* happened, not *who* did it. With

```dotenv
EVENT_INTEGRITY_KEY=...            # required
EVENT_INTEGRITY_SIGN_ACTOR=true    # default: false
```

the signatures of **new** events also cover `actor_id`. Changing it directly in
the `events` table then breaks the chain, like any other change, and is reported
when that event is read (see [what it does not detect](#what-it-does-not-detect)).
The setting works on SQLite, PostgreSQL and in [Laravel apps](laravel.md). It
needs no database change. A value other than `true`, `false`, `1` or `0`, or
`true` without a key, stops startup. In code, call `with_actor_signing(true)` on
the event store.

Read this before you turn it on:

- **A signed `actor_id` can never be anonymized or corrected.** Any change
  breaks the chain, also one you want to make, such as erasing a person's data
  or fixing a wrong value. Use an opaque id as the actor (the user's UUID),
  never an email address or a name, and erase the record that the id points to.
- **Upgrade every server first**, see [below](#turn-it-on-with-several-servers).
  An older Arc version rejects the new signatures.
- **You cannot go back to an older Arc version** once one event is signed this
  way. Turning the setting off again is safe.
- **The database then holds two formats.** Events saved before keep their
  signature and still verify, but their actor stays uncovered.
- The setting only decides how new events are signed. Every signature is checked
  in its own format, also by a server that has the setting off.

### The two formats

The format is part of the stored `integrity_signature`:

| Stored text | Covers |
|---|---|
| `<64 hex digits>` | the event, without its actor |
| `v2:<64 hex digits>` | the event and its `actor_id` |

```
sig(n) = "v2:" || hex( HMAC-SHA256(key, "arc.event.v2" || 0x00 || sig(n-1) || canonical_v2(event_n)) )
```

`canonical_v2(event)` is the JSON tuple above with `actor_id` as its last
element. `sig(n-1)` is the stored text of the previous signature, with its `v2:`
if it has one, so one stream can mix both formats.

Removing, adding or changing `v2:` does not help an attacker: the two formats
sign different bytes, so the event fails to verify. Without the key nobody can
produce a valid signature in either format.

### Turn it on with several servers

1. Upgrade **every** process that reads the database (servers, workers, command
   line jobs, Laravel apps) to a version that has this setting. Leave the
   setting off. From now on each of them can verify both formats.
2. Set `EVENT_INTEGRITY_SIGN_ACTOR=true` everywhere and restart them all. While
   some still run without it, both formats are written, and both verify.

In the wrong order, one new event is enough to stop an older process from working.
It fails with `Integrity validation failed: event 5 signature mismatch (aggregate_id: ...)`:

- it cannot load a stream with such an event in it;
- it stops updating read models and publishing pending events, also those of other
  streams;
- it may not start again.

Nothing is damaged: upgrade that process and it reads the events.

[`bus.transaction`](command-bus.md#several-aggregates-in-one-transaction) needs
the same setting on every bus that takes part. Otherwise it is refused and saves
nothing.

### Custom chains

An `IntegrityChain` of your own keeps working. To support this setting, also
implement `sign_event_with_actor`; its result must start with `v2:`. Until then,
turning the setting on fails with `IntegrityError::ActorSigningUnsupported`, and
so does reading an event signed this way. The result of `sign_event` must not
start with `v2:`.

## Why HMAC, not a public-key signature

Per-event ECDSA/Ed25519 is overkill for a single-tenant audit chain. The
threat model is *internal* tampering by someone with DB write access, not
*external* impersonation of the framework. A symmetric HMAC keyed by a
secret only the application owns is enough evidence of tampering — and
~50× faster on the write path.

A later release may add a public-verifiable mode for cross-organization audit
hand-off; the trait surface accommodates it without breaking changes.

## Runtime enforcement

Event integrity is opt-in. When `EVENT_INTEGRITY_KEY` is configured,
`SqliteEventStore` and `PostgresEventStore` sign newly appended events and
store both `integrity_signature` and `integrity_key_id` with the row. `load`,
`load_from`, and `stream_all` recompute the chain and return
`EventStoreError::Integrity` when a signature is missing or does not match.

Without `EVENT_INTEGRITY_KEY`, the stores keep the compatibility behavior:
events append and load without signature enforcement.

Existing databases need a backfill before enabling enforcement. The signature
columns are nullable so the migration can land without rewriting historical
events, but an enabled store intentionally rejects unsigned historical rows.
If `ARC_EVENTS_APPEND_ONLY` is on, the database refuses the backfill: follow
[Change events on purpose](append-only-events.md#change-events-on-purpose).
A backfill that signs them with the actor covers the `actor_id` that the row has
at that moment, such as `legacy-pre-hipaa`.

Postgres uses the same row fields and verification behavior as SQLite.

## Key management

Out of scope here. Real deployments:

- Load `EVENT_INTEGRITY_KEY` from a KMS / Vault / sealed-secret at startup.
- Keep `EVENT_INTEGRITY_KEY_ID` stable for a key and change it only as part of
  a documented rotation/backfill procedure.
- Rotate by versioning: store `key_id` alongside the signature; verification
  can pick the right key per event once multi-key lookup is added.
- Both signature formats use the same key, and `integrity_key_id` does not say
  which format a row has. When you sign existing events again, do it with a new
  key. With the same key, an old signature from a backup stays valid.
- A snapshot covers the stored signature text of its event, so signing events
  again makes their snapshots invalid. They are ignored and written again.
- Never log the key. The `Debug` impl on `EventSignature` already truncates
  output to avoid leaking full hashes into telemetry.

## Pinned test vector

```
key:    "thirty-two-byte-known-test-key!!"
prev:   "" (genesis)
event:  Event {
    event_id: 00000000-0000-0000-0000-000000000000,
    aggregate_type: "Vector",
    aggregate_id: "vec-1",
    sequence: 1,
    event_type: "VectorEvent",
    payload: { "n": 1 },
    timestamp: 1700000000000,
}
sig:    7f519ff1222f551b490282cd220dda12f707a3979300b05d6f89f7a564749a9f
```

The same event with `actor_id: "user-1"`, signed with its actor:

```
sig:    v2:124f3c6439af36a2ae1bf825b8779b2da5b7db03054207d701fc42d22c1e5963
```

`canonical_bytes` changes will break these test vectors, and that is intentional.
Updating a canonical layout is a deliberate breaking change to the chain
format.
