//! Arc's event store tables.
//!
//! On SQLite, in the final shape Arc's Diesel migrations leave them (`migrations/` at the Arc
//! repository root, up to `2026-12-05-000001`), so one SQLite file is readable by both
//! `LaravelEventStore` and `arc_es_sqlite::SqliteEventStore`. The
//! `schema_matches_arc_diesel_migrations` test compares the two schemas.
//!
//! On PostgreSQL, in the final shape `arc_es_postgres::PostgresEventStore::initialize_schema`
//! leaves them, so one database is readable by both stores; the `postgres_schema_matches_arc`
//! test compares them. Every statement is `IF NOT EXISTS`, so the migration also runs on a
//! database Arc's own store already initialized. On such a database with a large `events`
//! table, `idx_events_type_id` is built inside the migration's transaction and blocks appends
//! while it builds: create it first with `CREATE INDEX CONCURRENTLY` (as Arc's store does).
//!
//! The migration runs outside the migrator's transaction so that, on PostgreSQL, it can take
//! the schema advisory lock `initialize_schema` holds (see `crate::schema_lock`) before its
//! own transaction begins, and release it after that commits: a Laravel app and an Arc
//! process setting up one database at once take turns instead of deadlocking. The wait has
//! no limit unless `ARC_SCHEMA_LOCK_TIMEOUT_SECS` sets one, as for `initialize_schema`. Its statements
//! still run in one transaction. The migrator records the migration in a transaction of its
//! own afterwards. Every statement, on both databases, is `IF NOT EXISTS` (SQLite stores the
//! text without that clause, so the schema is unchanged), and the statements commit together:
//! after a crash between the two commits, the next `migrate` runs them again and changes
//! nothing.
use laravel::db::{AnyConnection, Driver};

const SQLITE: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    payload TEXT NOT NULL,
    timestamp BIGINT NOT NULL,
    actor_id TEXT NOT NULL,
    actor_session_id TEXT,
    source_ip TEXT,
    user_agent TEXT,
    timestamp_utc_us BIGINT NOT NULL,
    causation_id TEXT,
    correlation_id TEXT NOT NULL,
    integrity_signature TEXT,
    integrity_key_id TEXT,
    UNIQUE(aggregate_type, aggregate_id, sequence)
)",
    "CREATE INDEX IF NOT EXISTS idx_events_aggregate ON events(aggregate_type, aggregate_id, sequence)",
    "CREATE INDEX IF NOT EXISTS idx_events_type ON events(event_type)",
    "CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events(timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_events_id ON events(id)",
    "CREATE INDEX IF NOT EXISTS idx_events_actor_id ON events(actor_id)",
    "CREATE INDEX IF NOT EXISTS idx_events_correlation_id ON events(correlation_id)",
    "CREATE INDEX IF NOT EXISTS idx_events_integrity_key_id ON events(integrity_key_id)",
    "CREATE TABLE IF NOT EXISTS snapshots (
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    state TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id)
)",
    "CREATE TABLE IF NOT EXISTS event_publications (
    event_id TEXT NOT NULL PRIMARY KEY REFERENCES events(event_id)
)",
    "CREATE TABLE IF NOT EXISTS event_publication_cursors (
    aggregate_type TEXT PRIMARY KEY,
    last_event_id INTEGER NOT NULL
)",
    "CREATE INDEX IF NOT EXISTS idx_events_type_id ON events(aggregate_type, id)",
    "CREATE TABLE IF NOT EXISTS event_publication_acks (
    id INTEGER PRIMARY KEY
)",
];

#[cfg(feature = "postgres")]
const POSTGRES: &[&str] = &[
    r#"CREATE TABLE IF NOT EXISTS events (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSON NOT NULL,
    "timestamp" BIGINT NOT NULL,
    actor_id TEXT NOT NULL DEFAULT 'legacy-pre-hipaa',
    actor_session_id TEXT,
    source_ip TEXT,
    user_agent TEXT,
    timestamp_utc_us BIGINT NOT NULL DEFAULT 0,
    causation_id TEXT,
    correlation_id TEXT NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    integrity_signature TEXT,
    integrity_key_id TEXT,
    UNIQUE(aggregate_type, aggregate_id, sequence)
)"#,
    // An `events` table from before Arc scoped streams by aggregate type (2026-07-30), on a
    // database no later `initialize_schema` upgraded, keeps the old (aggregate_id, sequence)
    // key; appends' `ON CONFLICT (aggregate_type, aggregate_id, sequence)` needs the new one.
    // The same upgrade `arc_es_postgres` runs; a no-op on a current table.
    r#"DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'events_aggregate_id_sequence_key'
          AND conrelid = 'events'::regclass
    ) THEN
        ALTER TABLE events
            DROP CONSTRAINT events_aggregate_id_sequence_key;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'events_aggregate_type_aggregate_id_sequence_key'
          AND conrelid = 'events'::regclass
    ) THEN
        ALTER TABLE events
            ADD CONSTRAINT events_aggregate_type_aggregate_id_sequence_key
            UNIQUE (aggregate_type, aggregate_id, sequence);
    END IF;
END $$"#,
    "CREATE INDEX IF NOT EXISTS idx_events_aggregate ON events(aggregate_type, aggregate_id, sequence)",
    "CREATE INDEX IF NOT EXISTS idx_events_type ON events(event_type)",
    r#"CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events("timestamp")"#,
    "CREATE INDEX IF NOT EXISTS idx_events_actor_id ON events(actor_id)",
    "CREATE INDEX IF NOT EXISTS idx_events_correlation_id ON events(correlation_id)",
    "CREATE TABLE IF NOT EXISTS snapshots (
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    state JSONB NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id)
)",
    "CREATE TABLE IF NOT EXISTS event_publications (
    event_id TEXT PRIMARY KEY REFERENCES events(event_id)
)",
    "CREATE TABLE IF NOT EXISTS event_publication_cursors (
    aggregate_type TEXT PRIMARY KEY,
    last_event_id BIGINT NOT NULL
)",
    "CREATE TABLE IF NOT EXISTS event_publication_acks (id BIGINT PRIMARY KEY)",
    "CREATE INDEX IF NOT EXISTS idx_events_type_id ON events(aggregate_type, id)",
];

pub async fn migrate(connection: &AnyConnection) -> laravel::Result<()> {
    match connection.driver() {
        Driver::Sqlite => run(connection, SQLITE).await,
        #[cfg(feature = "postgres")]
        Driver::Postgres => {
            let timeout = crate::provider::schema_lock_timeout()?;
            crate::schema_lock::with_lock(connection, timeout, async || {
                run(connection, POSTGRES).await
            })
            .await
        }
        other => Err(laravel::Error::msg(format!(
            "Arc's event store tables support SQLite and PostgreSQL, not {other}"
        ))),
    }
}

/// Run `statements` in one transaction.
async fn run(
    connection: &AnyConnection,
    statements: &'static [&'static str],
) -> laravel::Result<()> {
    connection
        .transaction(async |tx| {
            for statement in statements {
                tx.query(*statement).statement().await?;
            }
            Ok(())
        })
        .await
}
