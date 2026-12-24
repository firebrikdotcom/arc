# arc-ffi

`arc-ffi` is Arc's native adapter infrastructure, built over `arc-stack` and
without web dependencies. It provides an owned async Tokio runtime, a shared
core registry keyed by aggregate and database identity, safe infrastructure
errors, and a thin stack-construction helper for UniFFI-backed native apps.

The application owns domain types, schema and projection initialization, and
its UniFFI objects. A cancelled caller does not cancel or retry an already
submitted operation; re-read authoritative state before resubmitting a write.

With SQLite, events are stored only in a database file on the device. Arc does not sync
them with a server or another device, and `arc-ffi` has nothing to export, import or
replicate events. To send offline work to a server, see
[Sending offline work](https://github.com/firebrikdotcom/arc/blob/master/docs/offline-queue.md).

See [Native Adapters](../../docs/ffi.md) and [ADR 0003](../../docs/architecture-decisions/0003-shared-stack-ui-adapters.md).
The package was first released in 0.9.0, published to crates.io.
