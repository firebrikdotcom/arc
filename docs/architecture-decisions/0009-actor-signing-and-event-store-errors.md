# ADR 0009: Actor signing and the EventStore error contract

- Status: **Accepted** (2026-12-28; accepted by the owner)
- Date: 2026-12-28
- Deciders: Arc framework architecture, owner (accepted 2026-12-28)
- Related: [Integrity Chain](../integrity-chain.md), [Command Bus](../command-bus.md#safe-retries), [Upgrading](../upgrading.md), [ADR 0002: Framework Upgrade Contract](0002-framework-upgrade-contract.md), [ADR 0007: Multi-aggregate Transactions](0007-multi-aggregate-transactions.md), [ADR 0008: Forgettable Payloads](0008-forgettable-payloads.md), [Laravel for Rust](../laravel.md)

## Context

The integrity chain signs each event, but not its `actor_id`. Someone with write access to the
database could change who did something, and every signature would still verify. Audit rules ask
for evidence of who acted, not only of what happened.

At the same time the stores answered two situations in ways that callers could not tell apart:

- an append that repeats an `event_id` came back as a `DatabaseError`, a `ConcurrencyConflict` or an
  `InvalidSequence`, depending on the store and on the stream's version;
- a commit whose connection was lost came back as a `DatabaseError`, which callers take to mean that
  nothing was stored. A second try could then store everything twice.

Every new variant of a public error enum, and every new field of `AppendRequest`, broke applications
with an exhaustive `match` or a struct literal. This release adds several.

## Decision

### Actor signing (signature format v2)

`EVENT_INTEGRITY_SIGN_ACTOR=true` signs new events in a second format that also covers
`event.audit.actor_id`. It is off by default. The code is in `crates/arc-core/src/integrity.rs`.

- **Prefix.** A v2 signature is stored as `v2:<64 hex digits>`; a v1 signature is the hex alone.
  `EventSignature::format` reads the prefix. A prefix that this version does not know reads as v1
  and does not verify.
- **Domain-separated bytes.** v2 signs `"arc.event.v2" || 0x00 || sig(n-1) || canonical_v2(event)`,
  where `canonical_v2` is the v1 JSON tuple with `actor_id` as its last element. The domain prefix
  and the different tuple make the two formats sign different bytes for every event, so adding,
  removing or changing `v2:` makes the event fail to verify.
- **Mixed chains.** `sig(n-1)` is the stored text of the previous signature, with its prefix. One
  stream can hold both formats. `verify_event` and `verify_chain` check each signature in the format
  it names, whatever the setting of the process that reads it.
- **Custom chains.** `IntegrityChain::sign_event_with_actor` is new, with a default that returns
  `IntegrityError::ActorSigningUnsupported`. A chain without it cannot turn the setting on, and
  refuses to read v2 events.
- **Irreversible.** An older Arc version cannot read a v2 event. After the first one, the
  application cannot go back to such a version, and turning the setting off does not change that.
  A signed `actor_id` can never be anonymized or corrected without breaking the chain.

### The EventStore error contract

The contract is written in the module documentation of `arc_core::event_store`, and every built-in
store follows it.

- **`DuplicateEvent` takes precedence over `ConcurrencyConflict`.** An append that repeats a stored
  `event_id`, or repeats one inside its batch, stores nothing and returns
  `EventStoreError::DuplicateEvent` with the first repeated id in batch order. It does so also when
  the append would be a version conflict, so a resent command is recognised as such.
  `arc_core::event_store::first_repeated_id` finds a repeat inside one batch.
- **`CommitUnknown` is required when the outcome of a commit is unknown.** Callers take every other
  error to mean that nothing was stored. A store that sent the commit and lost the answer must return
  `EventStoreError::CommitUnknown`; the command bus never retries it, and
  `CommandBusError::is_commit_unknown()` tells callers. The rules per database are in
  [ADR 0007](0007-multi-aggregate-transactions.md#a-lost-answer-to-the-commit).
- **Every built-in store follows it, `arc-laravel` included.** An append of `arc-laravel` (its own
  transaction, not a savepoint in the application's `db::transaction`) returns `CommitUnknown` when the
  commit lost its answer, by the same rules as `arc-es-postgres`; inside the application's own
  transaction the outcome belongs to that transaction's commit. See the
  [Laravel guide](../laravel.md).

### Non-exhaustive public types (owner decision)

The owner decided to break the public API once, in this release, so that later additions stop
breaking applications:

- the error enums `EventStoreError`, `CommandBusError`, `AuthError`, `IntegrityError`,
  `AccessLogError` and `EventBusError` are `#[non_exhaustive]`. Their variants are not, so
  applications can still build them and match their fields;
- `AppendRequest` is `#[non_exhaustive]`: code outside `arc-core` builds one with
  `AppendRequest::new` and `with_*` setters, and destructures it with `..`;
- `BatchAppendError` is `#[non_exhaustive]`, built with `BatchAppendError::at` or `::whole`, and its
  `index` is an `Option<usize>`: `None` when the transaction failed as a whole;
- the types new in this release that applications match or build are `#[non_exhaustive]` from the
  start: the enums `RoleActor`, `RequestMatch` and `PersonalLookup`, and the structs `RoleChange`,
  `PersonalRecord`, `ErasureReport` and `AccessLogPage`, each built with `new`. `RoleActor` also has
  `kind()` and `user_id()`, so a store can save it without a `match`. `AccessLogQuery` stays open
  to struct expressions with `..AccessLogQuery::default()`, so a new field with a default does not
  break them;
- `IdentityStore::create_user_as` and `IdentityStore::role_history` are required, instead of defaults
  that failed at run time;
- `CommandBus::transaction` reports a saved transaction whose delivery failed as the new
  `CommandBusError::CommittedDeliveryFailed`, not `PublishFailed`
  ([ADR 0007](0007-multi-aggregate-transactions.md#after-the-commit)).

`VersionCheck` and `ProjectionRead` stay exhaustive: they are closed sets that every store must
handle, so a new variant there should break the build. So does `SignatureFormat`: a new signature
format is a change of the stored protocol. [Migrating to 0.14](../migrating-to-0.14.md)
gives the steps to move an existing application.

A new variant or field in a later release is then a compatible change under
[ADR 0002](0002-framework-upgrade-contract.md), not a breaking one.

## Consequences

- Actor signing costs nothing until it is turned on, and needs no database change. Turning it on
  needs every process upgraded first; the [Integrity Chain](../integrity-chain.md#sign-the-actor)
  guide gives the order.
- Clients can send a command again safely when its events have fixed ids: a repeat answers
  `DuplicateEvent`, and an unknown commit answers `CommitUnknown` instead of a plain database error.
- Every `match` on these enums needs a `_` arm, and every `AppendRequest` or `BatchAppendError` struct
  literal outside `arc-core` must change. This breaks applications once, in this release.
- A custom `EventStore` must follow the contract: return `DuplicateEvent` before any other error of a
  repeated id, and `CommitUnknown` when it cannot tell whether a commit happened.

## Not chosen

- **A separate column for the format.** It would need a migration on every database and could
  disagree with the signature it describes. The prefix travels with the signature.
- **Signing the whole audit metadata.** Its timestamps can drift on replay, which would break
  verification. Only the actor is part of the fact.
- **Adding variants without `#[non_exhaustive]`.** Each later release would break the same
  applications again.
