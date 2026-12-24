# arc-core

Headless event-sourcing primitives for Arc.

`arc-core` contains the framework contracts and in-memory helpers used by Arc applications and
storage adapters. It has no web framework or database dependency.

## What It Provides

- `Event`: immutable domain event envelope with audit metadata.
- `EventStore`: append/load/stream/snapshot persistence trait. An append with an `event_id` that is
  already stored fails with `EventStoreError::DuplicateEvent`, so a client can resend safely.
- `EventBus`: publish/subscribe trait plus in-process implementations.
- `Aggregate`: command handling and state reconstruction contract.
- `CommandBus`: load aggregate, handle command, append events, publish events.
  `CommandBus::transaction` saves the commands of several aggregates together or not at all. See
  ADR 0007.
- `personal`: payload fields that can be erased later (`Aggregate::forgettable`,
  `EventStore::erase_subject`), while the events and their signatures stay valid. See ADR 0008.
- `ReadModelStore`: backend-neutral read-model persistence trait.
- `Projector` and `ProjectionEngine`: rebuildable projections with per-aggregate checkpoints.
  `ProjectionEngine::sync_all()` is the startup entry point: it rebuilds a projection only when
  it was never built (no marker row) or its `Projector::version()` changed, then catches up from each
  aggregate's checkpoint. `catch_up_all()` is the catch-up step alone (no rebuilds), which
  `arc serve` runs periodically to apply events live delivery missed. `process()` skips
  redeliveries and fills sequence gaps. Each projector's `init()` runs once per engine before
  the projection's first use. Each
  read-model change commits with its checkpoint through the staged `ReadModelTransaction` and
  `ReadModelStore::commit_batch`, so readers never see an empty or half-built table. A custom
  `Projection`, or a store without checkpoint support, keeps clear-and-replay. See ADR 0006.
- Audit, access-log, session, snapshot, and integrity-chain primitives. `AccessLogger::search`
  finds access log entries by record, person and date where the logger supports it.

## Minimal Example

```rust
use arc_core::audit::AuditMetadata;
use arc_core::event::{Event, NewEvent};
use serde_json::json;

let event = Event::new(NewEvent {
    aggregate_type: "User",
    aggregate_id: "user-123",
    sequence: 1,
    event_type: "UserRegistered",
    payload: json!({ "email": "ada@example.test" }),
})
.with_audit(AuditMetadata::system());

assert_eq!(event.aggregate_type, "User");
assert_eq!(event.event_type, "UserRegistered");
```

## Feature Flags

- `test-utils`: exposes in-memory/test helpers for downstream integration tests.

## Stability

This crate is pre-1.0. Public traits are intended to be stable within a compatible `0.2.x` line,
but breaking API changes may ship in minor versions until `1.0`.

## License

Arc is licensed under either of the MIT license ([LICENSE-MIT](LICENSE-MIT)) or the Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)), at your option. Unless you state otherwise, any contribution you submit for inclusion is dual licensed as above, without any additional terms or conditions.
