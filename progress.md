# Arc + Laravel Rust design

- **New crate:** `arc-laravel`, added to Arc without changing Arc's core.
- **Storage:** Arc events are saved through Laravel's SQLite connection, in the same file as Laravel's models. That file stays readable by Arc's existing SQLite store.
- **Developer choice:** each operation is either CRUD (a Laravel model) or event sourcing (`bus.dispatch(...)`). Both can share one `db::transaction` and commit or roll back together.
- **Business rules:** they run in the aggregate's `handle` before saving, so invalid commands never become events.
- **Event delivery:** after the commit, `ArcLaravelEventBus` sends each saved Arc event to both Arc handlers and Laravel `#[listener]`s. After a rollback, nothing is delivered.
- **One direction only:** Laravel events are not saved in Arc and reach only Laravel listeners. Each reaction lives in one kind of listener, or it runs twice.
- **Setup:** `ArcServiceProvider` registers the store, the bus and the migrations, and checks the configuration at startup.
- **Out of scope for now:** audit middleware, read-model queries, Postgres and MySQL.
