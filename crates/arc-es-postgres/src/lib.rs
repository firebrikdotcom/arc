use crate::schema_check::columns;
use arc_core::audit::AuditMetadata;
use arc_core::event::Event;
#[cfg(test)]
use arc_core::event::NewEvent;
use arc_core::event_store::{
    first_repeated_id, validate_audit_batch, validate_batch, AppendRequest, BatchAppendError,
    EventStore, EventStoreError, EventStoreResult, ProjectionRead, TransactionScope, VersionCheck,
};
use arc_core::integrity::{
    open_sealed_snapshot, seal_snapshot, sign_next_event, signing_fingerprint, verify_event,
    EventSignature, HmacSha256Chain, IntegrityChain, IntegrityError,
};
use arc_core::personal::{not_enabled, validate_records, ErasureReport, PersonalLookup};
use arc_core::publication::{
    FlushOutcome, FlushTurn, PublicationLedger, DEFAULT_ACK_FLUSH_INTERVAL,
    DEFAULT_PUBLICATION_GRACE,
};
use arc_core::snapshot::Snapshot;
use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::AssertSqlSafe;
use sqlx::Row;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::OnceCell;
use uuid::Uuid;

// Re-export for convenience, matching arc-es-sqlite.
pub use arc_core::{Deserialize, Serialize};

pub mod access_log;
mod append_only;
mod personal;
pub mod read_model_store;
mod schema_check;
mod schema_lock;
pub mod session;
mod sqlx;
pub use access_log::PostgresAccessLogger;
pub use read_model_store::PostgresReadModelStore;
pub use schema_lock::{
    SchemaLockPolicy, DEFAULT_SCHEMA_LOCK_POLL_INTERVAL, DEFAULT_SCHEMA_LOCK_WARN_INTERVAL,
    SCHEMA_LOCK_TIMEOUT_ENV,
};
pub use session::PostgresSessionStore;

/// Cursor-based durable publication (see `arc_core::publication`): one cursor row per
/// aggregate type, delivered ids above it in `event_publication_acks`. Markers left in the
/// retired `event_publications` table are converted on every start that finds some (an old
/// node of a rolling upgrade can still write them), by the same rule as the SQLite migration
/// `2026-12-06-000001_convert_publication_markers`: for each marked type the cursor becomes
/// the lower of its existing cursor (if any) and its oldest marked event minus one, so no
/// marked event is left below it; the unmarked events between that cursor and the old one (or
/// every unmarked event above it, when the type had no cursor) are recorded as delivered, and
/// events above an existing cursor keep their state. Every marker is then deleted, so later
/// starts skip the conversion and its lock. Idempotent; a marked event that was in fact
/// delivered is delivered once more. The whole script is one READ COMMITTED transaction (so
/// the reads after its `LOCK TABLE` see every append the lock waited for, whatever
/// `default_transaction_isolation` says), and a conversion is atomic.
const PUBLICATION_SCHEMA: &str = r#"
BEGIN ISOLATION LEVEL READ COMMITTED;
CREATE TABLE IF NOT EXISTS event_publications (event_id TEXT PRIMARY KEY REFERENCES events(event_id));
CREATE TABLE IF NOT EXISTS event_publication_cursors (
    aggregate_type TEXT PRIMARY KEY,
    last_event_id BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS event_publication_acks (id BIGINT PRIMARY KEY);
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM event_publications) THEN
        LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE;
        CREATE TEMP TABLE arc_marked_types ON COMMIT DROP AS
            SELECT m.aggregate_type, m.cursor, c.last_event_id AS old_cursor
            FROM (
                SELECT e.aggregate_type, MIN(e.id) - 1 AS cursor
                FROM event_publications p JOIN events e ON e.event_id = p.event_id
                GROUP BY e.aggregate_type
            ) m
            LEFT JOIN event_publication_cursors c ON c.aggregate_type = m.aggregate_type;
        INSERT INTO event_publication_acks (id)
            SELECT e.id FROM events e JOIN arc_marked_types t ON t.aggregate_type = e.aggregate_type
            WHERE e.id > t.cursor
              AND (t.old_cursor IS NULL OR e.id <= t.old_cursor)
              AND NOT EXISTS (SELECT 1 FROM event_publications p WHERE p.event_id = e.event_id)
            ON CONFLICT DO NOTHING;
        INSERT INTO event_publication_cursors (aggregate_type, last_event_id)
            SELECT aggregate_type, cursor FROM arc_marked_types
            ON CONFLICT (aggregate_type) DO UPDATE
                SET last_event_id = LEAST(event_publication_cursors.last_event_id, EXCLUDED.last_event_id);
        DELETE FROM event_publications;
    END IF;
END $$;
COMMIT;
"#;

/// The relay's `(aggregate_type, id)` index, built without blocking appends. It runs on its
/// own, outside any transaction (`CONCURRENTLY` requires that).
const PUBLICATION_INDEX: &str =
    "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_events_type_id ON events(aggregate_type, id)";

/// Whether `idx_events_type_id` exists but is INVALID (an interrupted concurrent build).
const PUBLICATION_INDEX_INVALID: &str = "SELECT NOT indisvalid FROM pg_index \
     WHERE indexrelid = to_regclass('idx_events_type_id')";

/// Whether `idx_events_type_id` exists and is valid: no row when it is absent.
const PUBLICATION_INDEX_VALID: &str = "SELECT indisvalid FROM pg_index \
     WHERE indexrelid = to_regclass('idx_events_type_id')";

/// DDL for the append-only event log. Idempotent.
const EVENTS_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS events (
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
);
DO $$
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
END $$;
-- `CREATE INDEX IF NOT EXISTS` takes a SHARE lock on `events` before it checks
-- whether the index exists, so it would wait for (and queue new appends behind)
-- any open write transaction on every start. Look the index up first instead.
DO $$
DECLARE
    events_ns oid := (SELECT relnamespace FROM pg_class WHERE oid = 'events'::regclass);
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_class
                   WHERE relname = 'idx_events_type' AND relnamespace = events_ns) THEN
        CREATE INDEX idx_events_type ON events(event_type);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class
                   WHERE relname = 'idx_events_timestamp' AND relnamespace = events_ns) THEN
        CREATE INDEX idx_events_timestamp ON events("timestamp");
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class
                   WHERE relname = 'idx_events_actor_id' AND relnamespace = events_ns) THEN
        CREATE INDEX idx_events_actor_id ON events(actor_id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class
                   WHERE relname = 'idx_events_correlation_id' AND relnamespace = events_ns) THEN
        CREATE INDEX idx_events_correlation_id ON events(correlation_id);
    END IF;
END $$;
"#;

/// The stream index `idx_events_aggregate` must cover exactly these columns, in
/// this order. Databases created before aggregate types were part of a stream's
/// identity have it on `(aggregate_id, sequence)`.
const AGGREGATE_INDEX: &str = "idx_events_aggregate";

/// The name `idx_events_aggregate` is rebuilt under before it replaces the old
/// one (see [`ensure_aggregate_index`]).
const AGGREGATE_INDEX_BUILD: &str = "idx_events_aggregate_build";

/// One row: the quoted schema of the `events` table `search_path` resolves to,
/// and whether its `idx_events_aggregate` (`usable`) and
/// `idx_events_aggregate_build` (`build_usable`) are usable as they are: NULL
/// when there is none, false when it has another shape or is INVALID (an
/// interrupted `CREATE INDEX CONCURRENTLY`), true when it is a valid plain
/// b-tree on `events (aggregate_type, aggregate_id, sequence)`. Catalog reads
/// only: no lock on `events`.
const AGGREGATE_INDEX_STATE: &str = r#"
SELECT quote_ident(n.nspname) AS events_schema,
       bool_or(ix.usable) FILTER (WHERE ix.relname = 'idx_events_aggregate') AS usable,
       bool_or(ix.usable) FILTER (WHERE ix.relname = 'idx_events_aggregate_build')
           AS build_usable
FROM pg_class t
JOIN pg_namespace n ON n.oid = t.relnamespace
LEFT JOIN LATERAL (
    SELECT ic.relname,
           i.indisvalid
               AND i.indrelid = t.oid
               AND i.indpred IS NULL
               AND i.indexprs IS NULL
               AND am.amname = 'btree'
               AND ARRAY(SELECT a.attname::text
                         FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
                         JOIN pg_attribute a
                           ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                         ORDER BY k.ord)
                   = ARRAY['aggregate_type', 'aggregate_id', 'sequence'] AS usable
    FROM pg_class ic
    JOIN pg_index i ON i.indexrelid = ic.oid
    JOIN pg_am am ON am.oid = ic.relam
    WHERE ic.relname IN ('idx_events_aggregate', 'idx_events_aggregate_build')
      AND ic.relnamespace = t.relnamespace
) ix ON true
WHERE t.oid = 'events'::regclass
GROUP BY n.nspname
"#;

/// Session advisory lock that serializes [`PostgresEventStore::initialize_schema`]
/// (schema DDL and the concurrent index builds) across processes starting at once,
/// several replicas running `migrate` and arc-laravel's migration included.
/// `CREATE INDEX CONCURRENTLY` waits for every transaction with an older snapshot, so
/// another process's schema DDL, which needs a lock on `events` that the build holds,
/// would deadlock with it; under this lock they take turns.
const EVENTS_SCHEMA_LOCK: i64 = 0x4172_6349_6478_0001;

fn db_error(error: impl std::fmt::Display) -> EventStoreError {
    EventStoreError::database(error.to_string())
}

/// SQLSTATEs of a transaction that lost a race and wrote nothing: `serialization_failure`,
/// `deadlock_detected` and `lock_not_available` (a `lock_timeout` or `NOWAIT`).
const TRANSIENT_SQLSTATES: [&str; 3] = ["40001", "40P01", "55P03"];

/// The store error for a sqlx error: [`EventStoreError::Transient`] for a serialization
/// failure (40001), deadlock (40P01) or lock timeout (55P03), so the command bus retries the
/// command; otherwise [`EventStoreError::DatabaseError`].
fn sqlx_error(error: sqlx::Error) -> EventStoreError {
    let transient = error.as_database_error().is_some_and(|db| {
        db.code()
            .is_some_and(|code| TRANSIENT_SQLSTATES.contains(&code.as_ref()))
    });
    if transient {
        EventStoreError::transient(error.to_string())
    } else {
        EventStoreError::database(error.to_string())
    }
}

/// The store error for a failed `COMMIT` of an append. An error answer that ends the transaction
/// means that nothing was stored, as in [`sqlx_error`]. Without an answer, or with one that is
/// about the connection, the server may have committed: [`EventStoreError::CommitUnknown`].
fn commit_error(error: sqlx::Error) -> EventStoreError {
    let rolled_back = error
        .as_database_error()
        .and_then(|db| db.try_downcast_ref::<sqlx::PgDatabaseError>())
        // PostgreSQL never answers a commit that took effect with an `ERROR`. `FATAL` and
        // `PANIC` end the session, at any moment, also right after the commit. Connection
        // poolers report a lost server with class 08; 40003 is "completion unknown".
        .is_some_and(|db| {
            matches!(db.severity(), sqlx::PgSeverity::Error)
                && !db.code().starts_with("08")
                && db.code() != "40003"
        });
    if rolled_back {
        sqlx_error(error)
    } else {
        EventStoreError::commit_unknown(error.to_string())
    }
}

/// Build `idx_events_type_id`, dropping an INVALID one first. The caller holds
/// [`EVENTS_SCHEMA_LOCK`].
async fn rebuild_publication_index(conn: &mut sqlx::PgConnection) -> EventStoreResult<()> {
    let invalid = sqlx::query_scalar::<_, bool>(PUBLICATION_INDEX_INVALID)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_error)?;
    if invalid == Some(true) {
        tracing::warn!("rebuilding the invalid idx_events_type_id index");
        sqlx::query("DROP INDEX CONCURRENTLY IF EXISTS idx_events_type_id")
            .execute(&mut *conn)
            .await
            .map_err(db_error)?;
    }
    sqlx::query(PUBLICATION_INDEX)
        .execute(&mut *conn)
        .await
        .map_err(db_error)
        .map(drop)
}

/// Release [`EVENTS_SCHEMA_LOCK`] and close `conn`. When the unlock fails, dropping the
/// connection closes its session, which releases the lock.
async fn release_schema_lock(mut conn: sqlx::PgConnection) {
    let unlocked = sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(EVENTS_SCHEMA_LOCK)
        .execute(&mut conn)
        .await;
    if unlocked.is_ok() {
        let _ = sqlx::Connection::close(conn).await;
    }
}

/// Run one statement on its own, outside any transaction (`CONCURRENTLY`
/// requires that).
async fn execute_alone(conn: &mut sqlx::PgConnection, statement: String) -> EventStoreResult<()> {
    sqlx::raw_sql(AssertSqlSafe(statement))
        .execute(&mut *conn)
        .await
        .map_err(db_error)
        .map(drop)
}

/// Make `idx_events_aggregate` a valid index on
/// `(aggregate_type, aggregate_id, sequence)`. The caller holds
/// [`EVENTS_SCHEMA_LOCK`] on `conn`, outside a transaction.
///
/// A correct index is left alone: the check reads the catalog only, so a start
/// against an up-to-date database takes no lock on `events`. Otherwise (missing,
/// old `(aggregate_id, sequence)` shape, or INVALID) the index is rebuilt
/// without blocking appends: `CREATE INDEX CONCURRENTLY` under a temporary
/// name, then `DROP INDEX CONCURRENTLY` of the old one and a rename. Building
/// first keeps the old index serving reads for the whole build; the drop and
/// rename that follow are short.
///
/// A run cut off mid-way leaves a build index behind, next to the old index or
/// alone. When the client goes away during the build, the server usually
/// finishes the in-flight `CREATE INDEX CONCURRENTLY` before it ends the
/// session (and only then releases the lock), so the build index is often
/// complete and VALID. The next run reuses a valid build index of the right
/// shape and goes straight to the drop and rename, so a large table never has
/// to be indexed twice; it drops and rebuilds a build index that is INVALID or
/// has another shape.
async fn ensure_aggregate_index(conn: &mut sqlx::PgConnection) -> EventStoreResult<()> {
    let state = sqlx::query(AGGREGATE_INDEX_STATE)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_error)?;
    let schema: String = state.try_get("events_schema").map_err(db_error)?;
    let usable: Option<bool> = state.try_get("usable").map_err(db_error)?;
    let build_usable: Option<bool> = state.try_get("build_usable").map_err(db_error)?;
    if usable == Some(true) {
        return Ok(());
    }
    let build = format!("{schema}.{AGGREGATE_INDEX_BUILD}");
    if build_usable == Some(true) {
        tracing::info!(
            index = AGGREGATE_INDEX,
            build_index = AGGREGATE_INDEX_BUILD,
            "finishing an earlier events stream index build: reusing its valid build index"
        );
    } else {
        if usable.is_none() {
            tracing::info!(
                index = AGGREGATE_INDEX,
                "creating the events stream index concurrently"
            );
        } else {
            tracing::warn!(
                index = AGGREGATE_INDEX,
                "rebuilding the outdated or invalid events stream index concurrently; \
                 appends continue meanwhile"
            );
        }
        if build_usable.is_some() {
            tracing::warn!(
                build_index = AGGREGATE_INDEX_BUILD,
                "dropping a leftover events stream build index that is INVALID or has \
                 another shape"
            );
            execute_alone(conn, format!("DROP INDEX CONCURRENTLY IF EXISTS {build}")).await?;
        }
        execute_alone(
            conn,
            format!(
                "CREATE INDEX CONCURRENTLY {AGGREGATE_INDEX_BUILD} \
                 ON {schema}.events (aggregate_type, aggregate_id, sequence)"
            ),
        )
        .await?;
    }
    if usable.is_some() {
        execute_alone(
            conn,
            format!("DROP INDEX CONCURRENTLY IF EXISTS {schema}.{AGGREGATE_INDEX}"),
        )
        .await?;
    }
    execute_alone(
        conn,
        format!("ALTER INDEX {build} RENAME TO {AGGREGATE_INDEX}"),
    )
    .await
}

/// The DDL of [`PostgresEventStore::initialize_schema`], under [`EVENTS_SCHEMA_LOCK`].
/// `append_only` goes last: everything before it is DDL on `events` or touches other tables, which
/// a trigger from an earlier start does not refuse.
async fn initialize_locked(
    conn: &mut sqlx::PgConnection,
    append_only: Option<bool>,
    forgettable: bool,
    policy: SchemaLockPolicy,
) -> EventStoreResult<()> {
    sqlx::raw_sql(EVENTS_SCHEMA)
        .execute(&mut *conn)
        .await
        .map_err(sqlx_error)?;
    sqlx::raw_sql(EVENTS_PAYLOAD_JSON_MIGRATION)
        .execute(&mut *conn)
        .await
        .map_err(sqlx_error)?;
    // One transaction (BEGIN ... COMMIT in the script), so a marker conversion is atomic.
    sqlx::raw_sql(PUBLICATION_SCHEMA)
        .execute(&mut *conn)
        .await
        .map_err(sqlx_error)?;
    // Every table before the index builds, which can take minutes on a large `events` table:
    // a process that starts meanwhile (an arc-laravel app, whose boot only warns while this
    // lock is held) finds every table and lacks at most an index.
    sqlx::raw_sql(SNAPSHOTS_SCHEMA)
        .execute(&mut *conn)
        .await
        .map_err(sqlx_error)?;
    if forgettable {
        personal::create_tables(conn).await?;
    }
    ensure_aggregate_index(conn).await?;
    let valid = sqlx::query_scalar::<_, bool>(PUBLICATION_INDEX_VALID)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_error)?;
    if valid != Some(true) {
        rebuild_publication_index(conn).await?;
    }
    append_only::apply(conn, append_only, policy).await
}

/// How long (50 ms) a flush waits for its `LOCK TABLE events` before giving up. A constant
/// statement, so sqlx 0.9 accepts it without an `AssertSqlSafe` wrapper.
const FLUSH_LOCK_TIMEOUT: &str = "SET LOCAL lock_timeout = '50ms'";

/// How long a flush may hold its turn. Long, because a flush that is only slow (many
/// acknowledgements after an outage) would otherwise never end.
const FLUSH_LIMIT: Duration = Duration::from_secs(30);

/// What [`PostgresEventStore::check_schema`] looks for.
const REQUIRED: [schema_check::Table; 4] = [
    (
        "events",
        columns![
            "id",
            "event_id",
            "aggregate_type",
            "aggregate_id",
            "sequence",
            "event_type",
            "payload": "json",
            "timestamp",
            "actor_id",
            "actor_session_id",
            "source_ip",
            "user_agent",
            "timestamp_utc_us",
            "causation_id",
            "correlation_id",
            "integrity_signature",
            "integrity_key_id",
        ],
    ),
    (
        "snapshots",
        columns![
            "aggregate_type",
            "aggregate_id",
            "version",
            "state": "jsonb",
            "created_at",
        ],
    ),
    (
        "event_publication_cursors",
        columns!["aggregate_type", "last_event_id"],
    ),
    ("event_publication_acks", columns!["id"]),
];

/// The first half of a cursor flush for one type (see [`PublicationLedger`]): persist its
/// buffered acknowledgements above the cursor, in a short transaction that takes no table
/// lock. Returns the type's cursor (`None` when it has none).
async fn persist_acks(
    tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
    ledger: &PublicationLedger,
    aggregate_type: &str,
    outcome: &mut FlushOutcome,
) -> EventStoreResult<Option<i64>> {
    let Some(cursor) = read_cursor(tx, aggregate_type).await? else {
        // No cursor: nothing of the type is pending, so nothing to acknowledge.
        ledger.discard(aggregate_type);
        return Ok(None);
    };
    let acked = ledger.take_above(aggregate_type, cursor);
    if !acked.is_empty() {
        // One batched statement per type.
        sqlx::query(
            "INSERT INTO event_publication_acks (id) SELECT unnest($1::BIGINT[]) \
             ON CONFLICT DO NOTHING",
        )
        .bind(&acked)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        outcome
            .persisted
            .extend(acked.iter().map(|id| (aggregate_type.to_owned(), *id)));
    }
    Ok(Some(cursor))
}

/// The type's cursor, read in `tx`.
async fn read_cursor(
    tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
    aggregate_type: &str,
) -> EventStoreResult<Option<i64>> {
    sqlx::query_scalar::<_, i64>(
        "SELECT last_event_id FROM event_publication_cursors WHERE aggregate_type = $1",
    )
    .bind(aggregate_type)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)
}

/// The second half of a cursor flush for one type, inside the transaction that holds the
/// `events` table lock: move the cursor to the last event before the first one nobody
/// acknowledged, and delete the acknowledgements at or below it. Returns the type's cursor
/// afterwards (`None` when it has none).
async fn advance_cursor(
    tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
    aggregate_type: &str,
) -> EventStoreResult<Option<i64>> {
    let Some(cursor) = read_cursor(tx, aggregate_type).await? else {
        return Ok(None);
    };
    let first_unacked = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT MIN(e.id) FROM events e WHERE e.aggregate_type = $1 AND e.id > $2 \
         AND NOT EXISTS (SELECT 1 FROM event_publication_acks a WHERE a.id = e.id)",
    )
    .bind(aggregate_type)
    .bind(cursor)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    let advanced = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT MAX(id) FROM events WHERE aggregate_type = $1 AND id > $2 AND id < $3",
    )
    .bind(aggregate_type)
    .bind(cursor)
    .bind(first_unacked.unwrap_or(i64::MAX))
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    let cursor = match advanced {
        Some(advanced) => {
            sqlx::query(
                "UPDATE event_publication_cursors SET last_event_id = $1 \
                 WHERE aggregate_type = $2",
            )
            .bind(advanced)
            .bind(aggregate_type)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
            advanced
        }
        None => cursor,
    };
    // Every acknowledgement of the type at or below the cursor, also one a concurrent flush
    // persisted after this cursor had already passed it.
    sqlx::query(
        "DELETE FROM event_publication_acks a USING events e \
         WHERE a.id = e.id AND e.aggregate_type = $1 AND a.id <= $2",
    )
    .bind(aggregate_type)
    .bind(cursor)
    .execute(&mut **tx)
    .await
    .map_err(db_error)?;
    Ok(Some(cursor))
}

/// Whether `error` is PostgreSQL's `lock_not_available` (55P03): a `lock_timeout` expired.
fn is_lock_unavailable(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .is_some_and(|db| db.code().as_deref() == Some("55P03"))
}

/// Unique key on one stream's sequence, named by [`EVENTS_SCHEMA`]. A violation
/// means a concurrent append won the race for that sequence.
const EVENTS_STREAM_SEQUENCE_KEY: &str = "events_aggregate_type_aggregate_id_sequence_key";

/// Whether `error` is a unique violation (SQLSTATE 23505) of
/// [`EVENTS_STREAM_SEQUENCE_KEY`]. Other unique violations (for example a
/// [duplicate `event_id`](is_duplicate_event_id)) are not concurrency conflicts.
fn is_stream_sequence_conflict(error: &sqlx::Error) -> bool {
    error.as_database_error().is_some_and(|db| {
        db.code().as_deref() == Some("23505") && db.constraint() == Some(EVENTS_STREAM_SEQUENCE_KEY)
    })
}

/// The name PostgreSQL gives the `event_id` column's inline `UNIQUE` in [`EVENTS_SCHEMA`].
const EVENTS_EVENT_ID_KEY: &str = "events_event_id_key";

/// Whether `error` is a unique violation (SQLSTATE 23505) of [`EVENTS_EVENT_ID_KEY`]: the
/// inserted event's id is already stored.
fn is_duplicate_event_id(error: &sqlx::Error) -> bool {
    error.as_database_error().is_some_and(|db| {
        db.code().as_deref() == Some("23505") && db.constraint() == Some(EVENTS_EVENT_ID_KEY)
    })
}

/// Take a transaction-level advisory lock for every stream of `requests`, in the order of the
/// lock keys. The keys are hashed by PostgreSQL, so every process of any version agrees on them;
/// two streams with one key only wait for each other more than they need to.
async fn lock_streams(
    tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
    requests: &[AppendRequest<'_>],
) -> EventStoreResult<()> {
    let (types, ids): (Vec<&str>, Vec<&str>) = requests
        .iter()
        .map(|request| (request.aggregate_type, request.aggregate_id))
        .unzip();
    sqlx::query(
        "SELECT pg_advisory_xact_lock(key) FROM ( \
             SELECT DISTINCT hashtextextended(s.id, hashtextextended(s.type, \
                 'events'::regclass::oid::bigint)) AS key \
             FROM unnest($1::text[], $2::text[]) AS s(type, id) ORDER BY key \
         ) AS streams",
    )
    .bind(types)
    .bind(ids)
    .execute(&mut **tx)
    .await
    .map(drop)
    .map_err(sqlx_error)
}

/// The identifier PostgreSQL gave the cluster when it was created.
const CLUSTER_ID: &str = "SELECT system_identifier::text FROM pg_control_system()";

/// Whether this role may ask for [`CLUSTER_ID`] (some hosted services do not allow it).
const CLUSTER_ID_ALLOWED: &str = "SELECT COALESCE(has_function_privilege( \
     to_regprocedure('pg_control_system()'), 'EXECUTE'), false)";

/// The database and the `events` table that `search_path` finds, on the server that answers.
const EVENTS_IDENTITY: &str = "SELECT concat_ws('|', current_database(), \
     to_regclass('events')::oid::text, COALESCE(host(inet_server_addr()), ''), \
     current_setting('port'))";

/// Why [`PostgresEventStore::append_in`] did not append. The transaction must be rolled back
/// (see [`PostgresEventStore::refused`]).
enum Refusal {
    Failed(EventStoreError),
    /// The stream is not where the request expects it. The transaction is still usable.
    Stale(EventStoreError),
    /// Another writer committed the sequence after this one `read` the stream's version.
    LostRace {
        read: i64,
    },
}

impl From<EventStoreError> for Refusal {
    fn from(error: EventStoreError) -> Self {
        Self::Failed(error)
    }
}

/// [`EventStoreError::DuplicateEvent`] for the first event of `requests` whose id is stored,
/// with its request's position, else `error` for the first request: a duplicate wins over a
/// version conflict, because a client that resends a request usually resends its old expected
/// version too. When the lookup itself fails, its error is returned: nobody can tell then
/// whether the events are stored.
async fn duplicate_or(
    executor: impl sqlx::PgExecutor<'_>,
    requests: &[AppendRequest<'_>],
    error: EventStoreError,
) -> BatchAppendError {
    let events = || {
        requests
            .iter()
            .enumerate()
            .flat_map(|(index, request)| request.events.iter().map(move |e| (index, e.event_id)))
    };
    let ids: Vec<String> = events().map(|(_, id)| id.to_string()).collect();
    let stored =
        sqlx::query_scalar::<_, String>("SELECT event_id FROM events WHERE event_id = ANY($1)")
            .bind(&ids)
            .fetch_all(executor)
            .await;
    match stored {
        Ok(stored) => {
            let stored: HashSet<String> = stored.into_iter().collect();
            events()
                .find(|(_, id)| stored.contains(&id.to_string()))
                .map_or(BatchAppendError::at(0, error), |(index, event_id)| {
                    BatchAppendError::at(index, EventStoreError::DuplicateEvent { event_id })
                })
        }
        Err(lookup) => sqlx_error(lookup).into(),
    }
}

/// Forward migration for databases created before event payloads retained JSON
/// text. The type check makes this safe to run on both fresh and upgraded DBs.
const EVENTS_PAYLOAD_JSON_MIGRATION: &str =
    include_str!("../migrations/20261024_000001_event_payload_json.sql");

/// DDL for the snapshot table. Idempotent.
const SNAPSHOTS_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS snapshots (
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    state JSONB NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id)
);
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'snapshots'::regclass
          AND contype = 'p'
          AND pg_get_constraintdef(oid) = 'PRIMARY KEY (aggregate_id)'
    ) THEN
        ALTER TABLE snapshots DROP CONSTRAINT snapshots_pkey;
        ALTER TABLE snapshots
            ADD CONSTRAINT snapshots_pkey
            PRIMARY KEY (aggregate_type, aggregate_id);
    END IF;
END $$;
"#;

/// Plain, DB-free representation of an event row. Splitting conversion out from
/// the query layer lets the row<->`Event` mapping be unit-tested without a live
/// Postgres server.
#[derive(Debug, Clone, PartialEq)]
struct EventRow {
    event_id: String,
    aggregate_type: String,
    aggregate_id: String,
    sequence: i64,
    event_type: String,
    payload: serde_json::Value,
    timestamp: i64,
    actor_id: String,
    actor_session_id: Option<String>,
    source_ip: Option<String>,
    user_agent: Option<String>,
    timestamp_utc_us: i64,
    causation_id: Option<String>,
    correlation_id: String,
    integrity_signature: Option<String>,
    integrity_key_id: Option<String>,
}

impl EventRow {
    fn from_event(
        event: &Event,
        integrity_signature: Option<String>,
        integrity_key_id: Option<String>,
    ) -> EventRow {
        // Stored in seconds to match the SQLite store's `timestamp` column unit.
        let timestamp_seconds: i64 = (event.timestamp / 1000) as i64;
        EventRow {
            event_id: event.event_id.to_string(),
            aggregate_type: event.aggregate_type.clone(),
            aggregate_id: event.aggregate_id.clone(),
            sequence: event.sequence,
            event_type: event.event_type.clone(),
            payload: event.payload.clone(),
            timestamp: timestamp_seconds,
            actor_id: event.audit.actor_id.clone(),
            actor_session_id: event.audit.actor_session_id.clone(),
            source_ip: event.audit.source_ip.clone(),
            user_agent: event.audit.user_agent.clone(),
            timestamp_utc_us: event.audit.timestamp_utc_us,
            causation_id: event.audit.causation_id.map(|u| u.to_string()),
            correlation_id: event.audit.correlation_id.to_string(),
            integrity_signature,
            integrity_key_id,
        }
    }

    fn to_event(&self) -> EventStoreResult<Event> {
        let event_id = Uuid::parse_str(&self.event_id)
            .map_err(|e| EventStoreError::serialization(format!("Invalid UUID: {}", e)))?;

        let causation_id = match self.causation_id.as_deref() {
            Some(s) => Some(Uuid::parse_str(s).map_err(|e| {
                EventStoreError::serialization(format!("Invalid causation UUID: {}", e))
            })?),
            None => None,
        };

        let correlation_id = Uuid::parse_str(&self.correlation_id).map_err(|e| {
            EventStoreError::serialization(format!("Invalid correlation UUID: {}", e))
        })?;

        let audit = AuditMetadata {
            actor_id: self.actor_id.clone(),
            actor_session_id: self.actor_session_id.clone(),
            source_ip: self.source_ip.clone(),
            user_agent: self.user_agent.clone(),
            timestamp_utc_us: self.timestamp_utc_us,
            causation_id,
            correlation_id,
        };

        Ok(Event {
            event_id,
            aggregate_type: self.aggregate_type.clone(),
            aggregate_id: self.aggregate_id.clone(),
            sequence: self.sequence,
            event_type: self.event_type.clone(),
            payload: self.payload.clone(),
            audit,
            timestamp: (self.timestamp as u64) * 1000,
        })
    }

    fn from_pg_row(row: &sqlx::postgres::PgRow) -> EventStoreResult<EventRow> {
        let map = sqlx_error;
        Ok(EventRow {
            event_id: row.try_get("event_id").map_err(map)?,
            aggregate_type: row.try_get("aggregate_type").map_err(map)?,
            aggregate_id: row.try_get("aggregate_id").map_err(map)?,
            sequence: row.try_get("sequence").map_err(map)?,
            event_type: row.try_get("event_type").map_err(map)?,
            payload: serde_json::from_str(&row.try_get::<String, _>("payload_text").map_err(map)?)
                .map_err(|e| EventStoreError::serialization(e.to_string()))?,
            timestamp: row.try_get("timestamp").map_err(map)?,
            actor_id: row.try_get("actor_id").map_err(map)?,
            actor_session_id: row.try_get("actor_session_id").map_err(map)?,
            source_ip: row.try_get("source_ip").map_err(map)?,
            user_agent: row.try_get("user_agent").map_err(map)?,
            timestamp_utc_us: row.try_get("timestamp_utc_us").map_err(map)?,
            causation_id: row.try_get("causation_id").map_err(map)?,
            correlation_id: row.try_get("correlation_id").map_err(map)?,
            integrity_signature: row.try_get("integrity_signature").map_err(map)?,
            integrity_key_id: row.try_get("integrity_key_id").map_err(map)?,
        })
    }
}

/// A check that runs inside every write transaction of a
/// [`PostgresEventStore`], installed with
/// [`PostgresEventStore::with_write_guard`].
///
/// A guard lets an application make each event-store write conditional on
/// database state that Arc does not own, atomically with the write itself. A
/// typical use is a fencing check: the guard reads an application-owned epoch
/// row `FOR SHARE` and refuses the write when this process is no longer the
/// current writer, while the row lock keeps the epoch from advancing until the
/// write has committed.
///
/// # When it runs
///
/// The guard runs exactly once per write transaction:
///
/// - once per `append`, `append_to` or `append_to_with_publication` call,
///   regardless of how many events the batch holds;
/// - once for each of a publication flush's two transactions: the one that persists
///   buffered acknowledgements (skipped when none are buffered) and the one that moves
///   the cursors (acknowledgements are buffered in memory and persisted by a background
///   flush or `flush_publication_cursor`);
/// - once per `save_snapshot` call.
///
/// It is **not** called for an empty append batch, for a batch rejected by
/// audit-metadata validation or because it has one `event_id` twice (these return
/// before any transaction is opened),
/// for any read (`load*`, `stream_all`, `get_*version`, `pending_publications`,
/// `load_snapshot*`), or for `initialize_schema`.
///
/// # Transaction semantics
///
/// `check` receives the connection of the write transaction, which is READ
/// COMMITTED, and runs right after `BEGIN` and `SET TRANSACTION ISOLATION LEVEL
/// READ COMMITTED`, before Arc reads the stream version. Therefore:
///
/// - locks the guard takes are held until Arc commits or rolls back the write;
/// - anything the guard writes commits or rolls back together with the write;
/// - a guard failure takes precedence over
///   [`EventStoreError::ConcurrencyConflict`],
///   [`EventStoreError::InvalidSequence`] and the
///   [`EventStoreError::DuplicateEvent`] of a stored id, which are detected later.
///
/// When `check` returns `Err`, Arc rolls the transaction back, persists
/// nothing, and returns the guard's error to the caller unchanged.
///
/// With a guard installed, `save_snapshot` runs in an explicit transaction
/// (guard, statement, commit) instead of a single auto-commit statement.
/// Without a guard it is unchanged.
///
/// # Rules for implementations
///
/// - Do not commit or roll back the transaction, and do not issue
///   `SET TRANSACTION`.
/// - Do not leave session state changed (for example `SET` without `LOCAL`,
///   session advisory locks, or temporary objects): the connection returns to
///   the pool afterwards.
/// - Avoid returning [`EventStoreError::ConcurrencyConflict`]; callers may
///   treat it as a retryable optimistic-concurrency failure.
/// - The guard runs under the pooled connection's own timeouts
///   (`statement_timeout`, `lock_timeout`, ...); Arc adds none. A guard that
///   blocks holds a pooled connection and delays the write.
///
/// # Scope
///
/// This is a PostgreSQL-only extension. The `arc-core` `EventStore` trait and
/// `arc-es-sqlite` are unchanged, and `PostgresReadModelStore` is not guarded.
#[async_trait]
pub trait WriteGuard: Send + Sync + 'static {
    /// Decide whether the write transaction on `conn` may proceed.
    ///
    /// `conn` is the type the `sqlx` 0.9 facade re-exports as `sqlx::PgConnection`,
    /// so implementations may keep spelling it that way.
    async fn check(&self, conn: &mut sqlx::PgConnection) -> EventStoreResult<()>;
}

/// Postgres implementation of [`EventStore`].
///
/// ## Durable publication
///
/// Cursor-based (see [`arc_core::publication`]): the append transaction writes no
/// publication rows, except that a type's first durable append in a process seeds its cursor
/// (`ON CONFLICT .. LEAST`); acknowledgements are buffered in memory and persisted in batches
/// by a background flush every [ack flush interval](Self::with_ack_flush_interval). The flush
/// takes `LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE` (50 ms `lock_timeout`) for its few
/// statements, so no append with a lower id can commit after the cursor passed it. Clones
/// share the buffer.
#[derive(Clone)]
pub struct PostgresEventStore {
    pool: PgPool,
    integrity: Option<Arc<IntegrityConfig>>,
    write_guard: Option<Arc<dyn WriteGuard>>,
    publication: Arc<PublicationLedger>,
    /// [`CLUSTER_ID`], empty when it may not be asked.
    cluster_id: Arc<OnceCell<String>>,
    /// Types whose acknowledgements were persisted but whose cursor move was skipped
    /// because the `events` lock was not available; the next flush moves them.
    unmoved: Arc<Mutex<BTreeSet<String>>>,
    grace: Duration,
    ack_flush: Duration,
    /// [`FLUSH_LIMIT`].
    flush_limit: Duration,
    /// How [`Self::initialize_schema`] waits for the schema lock; `None` reads
    /// [`SCHEMA_LOCK_TIMEOUT_ENV`] when setup starts.
    schema_lock: Option<SchemaLockPolicy>,
    /// Whether [`Self::initialize_schema`] installs or removes the append-only trigger; `None`
    /// leaves the database as it is.
    append_only: Option<bool>,
    /// Whether new events may have forgettable fields (see `personal.rs`).
    forgettable: bool,
}

#[derive(Clone)]
struct IntegrityConfig {
    chain: Arc<dyn IntegrityChain>,
    key_id: String,
    /// New signatures cover `actor_id` too. Reading does not depend on it: every stored
    /// signature names its own format.
    sign_actor: bool,
}

impl IntegrityConfig {
    fn sign(&self, previous: &EventSignature, event: &Event) -> EventStoreResult<EventSignature> {
        Ok(sign_next_event(
            self.chain.as_ref(),
            self.sign_actor,
            previous,
            event,
        )?)
    }

    fn verify(
        &self,
        previous: &EventSignature,
        event: &Event,
        claimed: &EventSignature,
    ) -> EventStoreResult<()> {
        Ok(verify_event(self.chain.as_ref(), previous, event, claimed)?)
    }
}

impl PostgresEventStore {
    /// Install a [`WriteGuard`] that runs first inside every write transaction
    /// (appends, publication acknowledgements, snapshot saves and erasures). Chains after
    /// any constructor; calling it again replaces the previous guard. Clones of
    /// the store share the same guard.
    pub fn with_write_guard(mut self, guard: Arc<dyn WriteGuard>) -> Self {
        self.write_guard = Some(guard);
        self
    }

    /// Begin a READ COMMITTED write transaction and run the write guard, if any, as its
    /// first query. A guard error rolls the transaction back and is returned unchanged.
    ///
    /// READ COMMITTED whatever `default_transaction_isolation` says, set before the guard's
    /// first query: under REPEATABLE READ or SERIALIZABLE an append's `ON CONFLICT DO NOTHING`
    /// that meets a row committed after the transaction's snapshot fails with `40001` (and
    /// logs an ERROR) instead of reporting the lost race as a concurrency conflict, and an
    /// acknowledgement upsert can fail the same way. Every later statement sees what
    /// committed before it ran.
    async fn begin_write(&self) -> EventStoreResult<sqlx::Transaction<'static, sqlx::Postgres>> {
        let mut tx = self.pool.begin().await.map_err(sqlx_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await
            .map_err(sqlx_error)?;
        self.guard_write(tx).await
    }

    /// Run the write guard first in `tx`.
    async fn guard_write(
        &self,
        mut tx: sqlx::Transaction<'static, sqlx::Postgres>,
    ) -> EventStoreResult<sqlx::Transaction<'static, sqlx::Postgres>> {
        if let Some(guard) = self.write_guard.as_ref() {
            if let Err(error) = guard.check(&mut tx).await {
                let _ = tx.rollback().await;
                return Err(error);
            }
        }
        Ok(tx)
    }

    /// Append one request; its snapshot is left to the caller.
    async fn append_internal(&self, request: &AppendRequest<'_>) -> EventStoreResult<()> {
        if request.events.is_empty() {
            return Ok(());
        }

        // Defense-in-depth: reject any event with invalid audit before touching the DB.
        validate_audit_batch(request.aggregate_id, &request.events)?;
        if let Some(event_id) = first_repeated_id(&request.events) {
            return Err(EventStoreError::DuplicateEvent { event_id });
        }
        validate_records(&request.events, &request.personal)?;

        let inserted = self
            .write_appends(std::slice::from_ref(request), false)
            .await
            .map_err(|error| error.source)?;
        if request.queue_publication {
            for inserted in &inserted {
                self.publication.appended(request.aggregate_type, inserted);
            }
        }
        Ok(())
    }

    /// Append `requests` in order in one write transaction (the write guard runs once), and
    /// make sure in it that each type appended durably has a publication cursor. Returns each
    /// request's inserted events, as ids and `events.id` positions.
    ///
    /// The ledger knows which cursors this process made sure of. `check_cursors` also looks for
    /// them in the database: only the relay of a type's own command bus notices a missing one,
    /// and it tells that bus's store, not this one.
    ///
    /// No two of these transactions can wait for each other in a circle over streams and
    /// cursors:
    ///
    /// - one with several requests first takes an advisory lock per stream, in one order for
    ///   every process, so it meets another such transaction there and not in the middle;
    /// - a single request takes none, holds only its own stream, and after that waits for
    ///   nothing but a cursor;
    /// - cursors come last, in sorted order, so whoever holds one waits only for a later one.
    ///
    /// What is left (the same event ids sent in two orders, a write guard's own locks) ends
    /// with PostgreSQL's 40P01, which stores nothing and is transient.
    async fn write_appends(
        &self,
        requests: &[AppendRequest<'_>],
        check_cursors: bool,
    ) -> Result<Vec<Vec<(Uuid, i64)>>, BatchAppendError> {
        if !self.forgettable && requests.iter().any(|request| !request.personal.is_empty()) {
            return Err(not_enabled().into());
        }
        let mut tx = self.begin_write().await?;
        if requests.len() > 1 {
            if let Err(error) = lock_streams(&mut tx, requests).await {
                let _ = tx.rollback().await;
                return Err(error.into());
            }
        }

        let mut inserted = Vec::with_capacity(requests.len());
        // The lowest new id of each type appended durably.
        let mut first_ids: BTreeMap<&str, i64> = BTreeMap::new();
        for (index, request) in requests.iter().enumerate() {
            if request.events.is_empty() {
                inserted.push(Vec::new());
                continue;
            }
            let ids = match self.append_in(&mut tx, request).await {
                Ok(ids) => ids,
                Err(refusal) => {
                    let error = self.refused(tx, &requests[index..], refusal).await;
                    // Every error here comes from `requests[index]` or a later one.
                    let at = index + error.index.unwrap_or(0);
                    return Err(BatchAppendError::at(at, error.source));
                }
            };
            if let (true, Some((_, first))) = (request.queue_publication, ids.first()) {
                first_ids.entry(request.aggregate_type).or_insert(*first);
            }
            inserted.push(ids);
        }

        if let Err(error) = self
            .seed_cursors(&mut tx, &mut first_ids, check_cursors)
            .await
        {
            let _ = tx.rollback().await;
            return Err(error.into());
        }

        tx.commit().await.map_err(commit_error)?;
        for aggregate_type in first_ids.keys() {
            self.publication.seeded(aggregate_type);
        }
        Ok(inserted)
    }

    /// Make sure the publication cursors of `first_ids` (each type's lowest new id) exist, in
    /// the append transaction, so a crash right after the commit cannot leave an event
    /// unpublished. Writes one once per process and type, or when `check` finds it missing, and
    /// keeps only the types it wrote in `first_ids`.
    async fn seed_cursors(
        &self,
        tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
        first_ids: &mut BTreeMap<&str, i64>,
        check: bool,
    ) -> EventStoreResult<()> {
        let mut existing = HashSet::new();
        if check && !first_ids.is_empty() {
            let types: Vec<&str> = first_ids.keys().copied().collect();
            let found: Vec<String> = sqlx::query_scalar(
                "SELECT aggregate_type FROM event_publication_cursors WHERE aggregate_type = ANY($1)",
            )
            .bind(types)
            .fetch_all(&mut **tx)
            .await
            .map_err(sqlx_error)?;
            existing.extend(found);
        }
        first_ids.retain(|aggregate_type, _| {
            self.publication.needs_seed(aggregate_type)
                || (check && !existing.contains(*aggregate_type))
        });
        for (aggregate_type, first) in first_ids.iter() {
            // `LEAST` keeps the cursor below an uncommitted lower id of another process (that
            // process's own seed moves it down too; the conflicting row lock orders the two).
            sqlx::query(
                "INSERT INTO event_publication_cursors (aggregate_type, last_event_id) \
                 VALUES ($1, $2) ON CONFLICT (aggregate_type) DO UPDATE \
                 SET last_event_id = LEAST(event_publication_cursors.last_event_id, \
                 EXCLUDED.last_event_id)",
            )
            .bind(aggregate_type)
            .bind(first - 1)
            .execute(&mut **tx)
            .await
            .map_err(sqlx_error)?;
        }
        Ok(())
    }

    /// Append `request` inside `tx`, without committing. Returns the inserted events' ids and
    /// `events.id` positions.
    async fn append_in(
        &self,
        tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
        request: &AppendRequest<'_>,
    ) -> Result<Vec<(Uuid, i64)>, Refusal> {
        let AppendRequest {
            aggregate_type,
            aggregate_id,
            version_check,
            events: new_events,
            personal,
            ..
        } = request;
        let mut inserted_ids: Vec<(Uuid, i64)> = Vec::with_capacity(new_events.len());

        let current_version: i64 = sqlx::query(
            "SELECT COALESCE(MAX(sequence), 0) AS v FROM events
             WHERE aggregate_type = $1 AND aggregate_id = $2",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(sqlx_error)?
        .try_get("v")
        .map_err(sqlx_error)?;

        if let Some(expected) = version_check.version() {
            if current_version != expected {
                return Err(Refusal::Stale(EventStoreError::ConcurrencyConflict {
                    aggregate_id: aggregate_id.to_string(),
                    expected,
                    actual: current_version,
                }));
            }
        }

        for (expected_sequence, event) in (current_version + 1..).zip(new_events.iter()) {
            if event.sequence != expected_sequence {
                return Err(Refusal::Stale(EventStoreError::InvalidSequence {
                    aggregate_id: aggregate_id.to_string(),
                    expected: expected_sequence,
                    actual: event.sequence,
                }));
            }
        }

        let mut previous_signature = if self.integrity.is_some() {
            self.previous_signature_for_aggregate(
                tx,
                Some(aggregate_type),
                aggregate_id,
                current_version + 1,
            )
            .await?
        } else {
            EventSignature::genesis()
        };

        for event in new_events {
            let mut signature_str = None;
            let mut key_id_str = None;

            if let Some(integrity) = self.integrity.as_ref() {
                // Sign based on row-seconds timestamp parity with SQLite.
                let timestamp_seconds = (event.timestamp / 1000) as i64;
                let mut persisted_event = event.clone();
                persisted_event.timestamp = (timestamp_seconds as u64) * 1000;

                let signature = integrity.sign(&previous_signature, &persisted_event)?;
                previous_signature = signature.clone();
                signature_str = Some(signature.0);
                key_id_str = Some(integrity.key_id.clone());
            }

            let row = EventRow::from_event(event, signature_str, key_id_str);
            let inserted = sqlx::query(
                r#"INSERT INTO events
                    (event_id, aggregate_type, aggregate_id, sequence, event_type, payload,
                     "timestamp", actor_id, actor_session_id, source_ip, user_agent,
                     timestamp_utc_us, causation_id, correlation_id,
                     integrity_signature, integrity_key_id)
                   VALUES ($1, $2, $3, $4, $5, $6::text::json, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
                   ON CONFLICT (aggregate_type, aggregate_id, sequence) DO NOTHING
                   RETURNING id"#,
            )
            .bind(&row.event_id)
            .bind(&row.aggregate_type)
            .bind(&row.aggregate_id)
            .bind(row.sequence)
            .bind(&row.event_type)
            .bind(serde_json::to_string(&row.payload).map_err(|e| {
                EventStoreError::serialization(format!("Failed to serialize event payload: {e}"))
            })?)
            .bind(row.timestamp)
            .bind(&row.actor_id)
            .bind(&row.actor_session_id)
            .bind(&row.source_ip)
            .bind(&row.user_agent)
            .bind(row.timestamp_utc_us)
            .bind(&row.causation_id)
            .bind(&row.correlation_id)
            .bind(&row.integrity_signature)
            .bind(&row.integrity_key_id)
            .fetch_optional(&mut **tx)
            .await;
            // A concurrent writer committed the same sequence after our version read: `ON
            // CONFLICT DO NOTHING` returns no row, without the ERROR (and DETAIL and
            // STATEMENT) a unique violation writes to the server log, which at high
            // contention fills the log pipe and stalls every backend. The unique-violation
            // branch is a fallback. Either way the caller rolls the transaction back (see
            // `refused`), so none of its events persist.
            let won = match inserted {
                Ok(Some(row)) => Some(row),
                Ok(None) => None,
                Err(error) if is_stream_sequence_conflict(&error) => None,
                Err(error) if is_duplicate_event_id(&error) => {
                    return Err(Refusal::Failed(EventStoreError::DuplicateEvent {
                        event_id: event.event_id,
                    }));
                }
                Err(error) => return Err(sqlx_error(error).into()),
            };
            let Some(row) = won else {
                return Err(Refusal::LostRace {
                    read: current_version,
                });
            };
            // A durable event is pending because it sits after its type's cursor; nothing is
            // written for publication here.
            inserted_ids.push((event.event_id, row.try_get("id").map_err(sqlx_error)?));
        }
        // After the events: a resent request is then a `DuplicateEvent`, also when the person was
        // erased since the first one.
        personal::insert(tx, personal).await?;
        Ok(inserted_ids)
    }

    /// Roll `tx` back after `requests[index]`, the first of `requests`, was refused, and return
    /// the error to report with the position in `requests` it belongs to. A stored id wins over
    /// a version conflict. It is looked up only in the refused request and the ones after it:
    /// every request before them was inserted, so none of its ids was stored.
    async fn refused(
        &self,
        mut tx: sqlx::Transaction<'static, sqlx::Postgres>,
        requests: &[AppendRequest<'_>],
        refusal: Refusal,
    ) -> BatchAppendError {
        match refusal {
            Refusal::Failed(error) => {
                let _ = tx.rollback().await;
                error.into()
            }
            Refusal::Stale(error) => {
                let answer = duplicate_or(&mut *tx, requests, error).await;
                let _ = tx.rollback().await;
                answer
            }
            Refusal::LostRace { read } => {
                let _ = tx.rollback().await;
                let request = &requests[0];
                let actual = self
                    .get_stream_version(request.aggregate_type, request.aggregate_id)
                    .await
                    // Best effort: the conflicting row proves the head is at least one
                    // past the version this writer read.
                    .unwrap_or(read + 1);
                let conflict = EventStoreError::ConcurrencyConflict {
                    aggregate_id: request.aggregate_id.to_string(),
                    expected: request.version_check.version().unwrap_or(read),
                    actual,
                };
                // The winner may be the same request, sent twice. Asked after the rollback:
                // inside it, this append's own earlier rows would look stored.
                duplicate_or(self.pool(), requests, conflict).await
            }
        }
    }

    fn from_parts(pool: PgPool, integrity: Option<Arc<IntegrityConfig>>) -> Self {
        PostgresEventStore {
            pool,
            integrity,
            write_guard: None,
            publication: Arc::default(),
            cluster_id: Arc::default(),
            unmoved: Arc::default(),
            grace: DEFAULT_PUBLICATION_GRACE,
            ack_flush: DEFAULT_ACK_FLUSH_INTERVAL,
            flush_limit: FLUSH_LIMIT,
            schema_lock: None,
            append_only: None,
            forgettable: false,
        }
    }

    /// How [`Self::initialize_schema`] waits for another process's schema setup. Without
    /// this, setup reads the limit from [`SCHEMA_LOCK_TIMEOUT_ENV`]
    /// (`ARC_SCHEMA_LOCK_TIMEOUT_SECS`) when it starts: unset, empty or `0` waits with no
    /// limit, warning every 30 s with the session that holds the lock.
    pub fn with_schema_lock_policy(mut self, policy: SchemaLockPolicy) -> Self {
        self.schema_lock = Some(policy);
        self
    }

    /// Whether [`Self::initialize_schema`] installs or repairs (`true`) the trigger that refuses
    /// `UPDATE`, `DELETE` and `TRUNCATE` on `events`. With `false`, `None`, or without this call,
    /// it leaves the database as it is and logs a trigger that is there: the setting only
    /// tightens, so a process started with another value cannot turn it off for every server.
    /// [`Self::remove_append_only`] removes it. `arc-stack` calls it with
    /// `ARC_EVENTS_APPEND_ONLY`, `None` when that is not set. Appends, acknowledgements and
    /// snapshots work either way. Guide: `docs/append-only-events.md`.
    ///
    /// Only a change needs a lock on `events`. It waits for open transactions on the table in short
    /// attempts (a little longer than the server's `deadlock_timeout`, at most 10 s), so appends go
    /// on in between, up to the limit of the
    /// [schema lock policy](Self::with_schema_lock_policy). The role needs the `TRIGGER` right on
    /// `events` to install it; otherwise setup fails.
    pub fn with_append_only(mut self, on: impl Into<Option<bool>>) -> Self {
        self.append_only = on.into();
        self
    }

    /// How long a freshly appended event stays out of `pending_publications`
    /// ([`DEFAULT_PUBLICATION_GRACE`] by default), so a relay does not redeliver an event
    /// whose delivery is still running. Zero returns every pending event.
    pub fn with_publication_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// How long acknowledgements may stay only in memory before a background flush persists
    /// them in one transaction ([`DEFAULT_ACK_FLUSH_INTERVAL`] by default). Keep it below the
    /// publication grace, or other processes' relays redeliver acknowledged events.
    pub fn with_ack_flush_interval(mut self, interval: Duration) -> Self {
        self.ack_flush = interval;
        self
    }

    /// Persist buffered acknowledgements and advance their publication cursors now, in two
    /// short write transactions, each with the write guard first. Commands never call it; a
    /// background flush does. Call it before a process stops so nothing acknowledged is lost
    /// (acknowledgements lost in a crash are only redelivered, never skipped).
    ///
    /// The first transaction writes the acknowledgements, without a table lock (it is skipped
    /// when none are buffered). The second moves the cursors: READ COMMITTED, it locks
    /// `events` before it reads, waiting at most 50 ms for the lock. When the lock is not
    /// available (autovacuum, `CREATE INDEX CONCURRENTLY`, a long transaction that appended)
    /// the move is skipped and the next flush retries it; the acknowledgements are already
    /// committed, so delivered events are never pending again. `pending_publications` leaves
    /// acknowledged events out either way, so the cursor only compacts.
    ///
    /// Flushes of one process take turns. One that gets no answer from the database for 30 seconds
    /// fails, and keeps its acknowledgements for the next.
    pub async fn flush_publication_cursor(&self) -> EventStoreResult<()> {
        self.flush_cursors(None).await.map(drop)
    }

    fn unmoved(&self) -> std::sync::MutexGuard<'_, BTreeSet<String>> {
        self.unmoved.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The background flush after an acknowledgement. Without one left to persist it does nothing,
    /// also not for a cursor whose move was skipped: after the last flush of a server, which
    /// persisted them all, this must not write any more. The relay's next pass, or the flush of the
    /// next acknowledgement, moves that cursor.
    async fn flush_in_background(&self) -> EventStoreResult<()> {
        let turn = self.publication.flush_turn().await;
        if self.publication.flush_types(None).is_empty() {
            return Ok(());
        }
        self.flush_in_turn(turn, None).await.map(drop)
    }

    /// Flush (`only` one type, or every type with work) and return `only`'s cursor.
    async fn flush_cursors(&self, only: Option<&str>) -> EventStoreResult<Option<i64>> {
        let turn = self.publication.flush_turn().await;
        self.flush_in_turn(turn, only).await
    }

    /// [`Self::flush_cursors`] with the turn, for at most [`FLUSH_LIMIT`]: a connection that is
    /// dead without an error never answers, and every other flush waits for the turn. What was cut
    /// off stays in memory for the next flush.
    async fn flush_in_turn(
        &self,
        _turn: FlushTurn,
        only: Option<&str>,
    ) -> EventStoreResult<Option<i64>> {
        tokio::time::timeout(self.flush_limit, self.flush_now(only))
            .await
            .unwrap_or_else(|_| {
                Err(EventStoreError::database(format!(
                    "the publication flush got no answer within {:?}",
                    self.flush_limit
                )))
            })
    }

    async fn flush_now(&self, only: Option<&str>) -> EventStoreResult<Option<i64>> {
        let plans = self.publication.flush_types(only);
        // Also the types whose earlier cursor move was skipped. They stay in `unmoved` until the
        // move has committed, also when this future is dropped.
        let mut types: BTreeSet<String> = {
            let unmoved = self.unmoved();
            match only {
                Some(aggregate_type) => unmoved.get(aggregate_type).cloned().into_iter().collect(),
                None => unmoved.clone(),
            }
        };
        if plans.is_empty() && types.is_empty() {
            // Nothing to write: no lock, no transaction.
            return match only {
                Some(aggregate_type) => self.stored_cursor(aggregate_type).await,
                None => Ok(None),
            };
        }
        let mut only_cursor = None;
        if !plans.is_empty() {
            only_cursor = self.persist_buffered_acks(&plans, only).await?;
        }
        types.extend(plans.iter().cloned());
        self.unmoved().extend(plans);
        match self.advance_cursors(&types, only).await? {
            Some(cursor) => {
                self.unmoved().retain(|unmoved| !types.contains(unmoved));
                Ok(cursor)
            }
            // The lock was not available: the acknowledgements are persisted, only the cursor move
            // waits for the next flush.
            None => match (only, only_cursor) {
                (Some(aggregate_type), None) => self.stored_cursor(aggregate_type).await,
                (_, cursor) => Ok(cursor),
            },
        }
    }

    /// Persist the buffered acknowledgements of `plans` in one short write transaction that
    /// takes no table lock, then forget them in memory. Returns `only`'s cursor.
    async fn persist_buffered_acks(
        &self,
        plans: &[String],
        only: Option<&str>,
    ) -> EventStoreResult<Option<i64>> {
        let mut tx = self.begin_write().await?;
        let mut outcome = FlushOutcome::default();
        let mut only_cursor = None;
        for aggregate_type in plans {
            let cursor =
                persist_acks(&mut tx, &self.publication, aggregate_type, &mut outcome).await?;
            if only == Some(aggregate_type.as_str()) {
                only_cursor = cursor;
            }
        }
        tx.commit().await.map_err(db_error)?;
        self.publication.flushed(&outcome);
        Ok(only_cursor)
    }

    /// Move the cursors of `types` in a write transaction of their own that locks `events`
    /// before it reads anything. Returns `only`'s cursor after the move, or `None` when the
    /// lock was not available within the timeout.
    ///
    /// The transaction is READ COMMITTED whatever `default_transaction_isolation` says: the
    /// lock waits for every in-flight append, and only a snapshot taken after it sees them.
    /// Under REPEATABLE READ or SERIALIZABLE the snapshot would date from the first query (the
    /// write guard's, say), an append committing while the lock waited would stay invisible,
    /// and the cursor would move past it for good.
    async fn advance_cursors(
        &self,
        types: &BTreeSet<String>,
        only: Option<&str>,
    ) -> EventStoreResult<Option<Option<i64>>> {
        let mut tx = self.begin_write().await?;
        // Appends wait for these few statements, so none with a lower id commits after the
        // cursor passed it (BIGSERIAL ids commit out of order otherwise). The lock wait is
        // bounded: queued behind autovacuum, VACUUM/ANALYZE or CREATE INDEX CONCURRENTLY, the
        // move gives up (appends queued behind it go on) and the next flush retries it.
        sqlx::query(FLUSH_LOCK_TIMEOUT)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        if let Err(error) = sqlx::query("LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE")
            .execute(&mut *tx)
            .await
        {
            let _ = tx.rollback().await;
            if is_lock_unavailable(&error) {
                tracing::warn!(
                    %error,
                    "publication cursor move skipped: `events` is locked; acknowledgements are persisted and the next flush moves the cursor"
                );
                return Ok(None);
            }
            return Err(db_error(error));
        }
        let mut only_cursor = None;
        for aggregate_type in types {
            let cursor = advance_cursor(&mut tx, aggregate_type).await?;
            if only == Some(aggregate_type.as_str()) {
                only_cursor = cursor;
            }
        }
        tx.commit().await.map_err(db_error)?;
        Ok(Some(only_cursor))
    }

    /// The type's committed cursor, read without a lock. A missing row lets the next durable
    /// append reseed it.
    async fn stored_cursor(&self, aggregate_type: &str) -> EventStoreResult<Option<i64>> {
        let cursor = sqlx::query_scalar::<_, i64>(
            "SELECT last_event_id FROM event_publication_cursors WHERE aggregate_type = $1",
        )
        .bind(aggregate_type)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?;
        if cursor.is_none() {
            self.publication.unseed(aggregate_type);
        }
        Ok(cursor)
    }

    /// Build a store from a Postgres connection URL, creating a small pool.
    pub async fn new(database_url: &str) -> EventStoreResult<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(database_url)
            .await
            .map_err(|e| EventStoreError::database(format!("Failed to create pool: {}", e)))?;
        Ok(PostgresEventStore::from_parts(pool, None))
    }

    /// Build a store from a Postgres connection URL with an integrity key.
    pub async fn new_with_integrity_key(
        database_url: &str,
        key: impl Into<Vec<u8>>,
        key_id: impl Into<String>,
    ) -> EventStoreResult<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(database_url)
            .await
            .map_err(|e| EventStoreError::database(format!("Failed to create pool: {}", e)))?;
        Ok(PostgresEventStore::from_parts(
            pool,
            Some(Arc::new(IntegrityConfig {
                chain: Arc::new(HmacSha256Chain::new(key).map_err(EventStoreError::from)?),
                key_id: key_id.into(),
                sign_actor: false,
            })),
        ))
    }

    /// Build a store from an existing pool. Lets tests share one pool with the
    /// read-model store against the same database. The pool is the type the `sqlx`
    /// 0.9 facade re-exports as `sqlx::PgPool`, so a pool built by an application
    /// on `sqlx` 0.9 can be passed straight in.
    pub fn with_pool(pool: PgPool) -> Self {
        PostgresEventStore::from_parts(pool, None)
    }

    /// Build a store from an existing pool and an integrity key.
    pub fn with_pool_and_integrity_key(
        pool: PgPool,
        key: impl Into<Vec<u8>>,
        key_id: impl Into<String>,
    ) -> EventStoreResult<Self> {
        Ok(PostgresEventStore::from_parts(
            pool,
            Some(Arc::new(IntegrityConfig {
                chain: Arc::new(HmacSha256Chain::new(key).map_err(EventStoreError::from)?),
                key_id: key_id.into(),
                sign_actor: false,
            })),
        ))
    }

    /// Whether the signatures of new events also cover their `actor_id` (off by default), so
    /// that changing it in the database is reported as a broken chain. Call it after the
    /// integrity key is set. Events stored before keep the signature they have and still
    /// verify; a store reads both formats whatever this says. An Arc version without this method
    /// rejects events signed this way: upgrade every process that reads the database first.
    ///
    /// # Errors
    ///
    /// When it is turned on without an integrity key.
    pub fn with_actor_signing(mut self, sign_actor: bool) -> EventStoreResult<Self> {
        let Some(integrity) = &self.integrity else {
            return if sign_actor {
                Err(EventStoreError::other(
                    "signing the actor needs an integrity key",
                ))
            } else {
                Ok(self)
            };
        };
        let integrity = IntegrityConfig {
            sign_actor,
            ..IntegrityConfig::clone(integrity)
        };
        self.integrity = Some(Arc::new(integrity));
        Ok(self)
    }

    /// Borrow the underlying pool (e.g. to construct a read-model store that
    /// shares the same connections).
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Create the `events` and `snapshots` tables and their indexes if absent.
    /// Idempotent; safe to call on every startup, and from several processes at
    /// once: they take turns under a session advisory lock ([`EVENTS_SCHEMA_LOCK`]), on a
    /// connection that never returns to the pool, so a setup cut off by a startup timeout
    /// releases the lock with its session.
    ///
    /// Against an up-to-date schema it reads the catalog and changes nothing,
    /// so it does not block appends. When `idx_events_aggregate` is missing,
    /// has the `(aggregate_id, sequence)` shape of databases created before 0.6, or
    /// is INVALID, it is rebuilt with `CREATE INDEX CONCURRENTLY`: appends
    /// continue, but the build waits for transactions already open on the
    /// database to finish. The relay's `idx_events_type_id` is built the same way
    /// when it is missing or INVALID. A database from before 0.6 also has its old
    /// unique constraint `events_aggregate_id_sequence_key` replaced, which takes an
    /// ACCESS EXCLUSIVE lock on `events` and blocks reads and writes while the
    /// new unique index builds; that happens once.
    ///
    /// While another process holds that lock, setup waits under the
    /// [schema lock policy](Self::with_schema_lock_policy): by default with no limit, logging
    /// a warning every 30 s that names the holder (pid, `application_name`, state, how long,
    /// its query). With a limit (`ARC_SCHEMA_LOCK_TIMEOUT_SECS`), a longer wait is an error
    /// naming the holder.
    ///
    /// # Errors
    ///
    /// A database error, an invalid `ARC_SCHEMA_LOCK_TIMEOUT_SECS` (when no policy was set),
    /// a wait past the limit, or an append-only trigger that this role may not change
    /// ([`Self::with_append_only`]).
    pub async fn initialize_schema(&self) -> EventStoreResult<()> {
        let policy = match self.schema_lock {
            Some(policy) => policy,
            None => SchemaLockPolicy::from_env()?,
        };
        // A connection of its own, outside the pool: the advisory lock belongs to
        // its session, and `CONCURRENTLY` needs statements run outside a
        // transaction. If this future is dropped mid-way, the connection closes;
        // the server releases the lock when it ends the session, which can be
        // only after the statement in flight (such as a concurrent index build)
        // has finished.
        let mut conn = self.pool.acquire().await.map_err(db_error)?.detach();
        let initialized = async {
            schema_lock::acquire(&mut conn, EVENTS_SCHEMA_LOCK, policy).await?;
            initialize_locked(&mut conn, self.append_only, self.forgettable, policy).await
        }
        .await;
        release_schema_lock(conn).await;
        initialized
    }

    /// Check that the tables this store uses are there, without changing anything or taking a lock:
    /// for a server in standby (`SchemaSetup::CheckOnly` in `arc-stack`).
    ///
    /// # Errors
    ///
    /// A table or column is missing, or `events.payload` or `snapshots.state` has another type (other
    /// types are not compared); the message names all of them. Also a database error.
    pub async fn check_schema(&self) -> EventStoreResult<()> {
        let mut required = REQUIRED.to_vec();
        if self.forgettable {
            required.extend(personal::REQUIRED);
        }
        match schema_check::misfit(&self.pool, &required).await {
            Ok(None) => Ok(()),
            Ok(Some(misfit)) => Err(EventStoreError::database(misfit)),
            Err(error) => Err(db_error(error)),
        }
    }

    /// Remove Arc's append-only trigger from `events` (and its function, unless another trigger
    /// uses it), once, as an operator decision: the app's `events append-only off` command calls
    /// it. Returns whether there was a trigger. A server that starts with
    /// `ARC_EVENTS_APPEND_ONLY=true` installs it again. It waits for the schema lock and for a lock
    /// on `events` like [`Self::initialize_schema`]. Guide: `docs/append-only-events.md`.
    ///
    /// # Errors
    ///
    /// A database error (only the owner of `events` may remove the trigger), an invalid
    /// `ARC_SCHEMA_LOCK_TIMEOUT_SECS` (when no policy was set), or a wait past the limit.
    pub async fn remove_append_only(&self) -> EventStoreResult<bool> {
        let policy = match self.schema_lock {
            Some(policy) => policy,
            None => SchemaLockPolicy::from_env()?,
        };
        let mut conn = self.pool.acquire().await.map_err(db_error)?.detach();
        let removed = async {
            schema_lock::acquire(&mut conn, EVENTS_SCHEMA_LOCK, policy).await?;
            append_only::remove(&mut conn, policy).await
        }
        .await;
        release_schema_lock(conn).await;
        removed
    }

    async fn required_signature(
        &self,
        row: &EventRow,
        aggregate_id: &str,
        sequence: i64,
    ) -> EventStoreResult<EventSignature> {
        let _key_id = row.integrity_key_id.as_ref().ok_or_else(|| {
            EventStoreError::from(IntegrityError::BrokenAt {
                aggregate_id: aggregate_id.to_string(),
                sequence,
            })
        })?;

        row.integrity_signature
            .as_ref()
            .map(|s| EventSignature(s.clone()))
            .ok_or_else(|| {
                EventStoreError::from(IntegrityError::BrokenAt {
                    aggregate_id: aggregate_id.to_string(),
                    sequence,
                })
            })
    }

    async fn previous_signature_for_aggregate(
        &self,
        executor: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        aggregate_type: Option<&str>,
        aggregate_id: &str,
        before_sequence: i64,
    ) -> EventStoreResult<EventSignature> {
        if before_sequence <= 1 {
            return Ok(EventSignature::genesis());
        }

        let row = sqlx::query(
            "SELECT *, payload::text AS payload_text FROM events
             WHERE ($1::text IS NULL OR aggregate_type = $1)
               AND aggregate_id = $2 AND sequence < $3
             ORDER BY sequence DESC LIMIT 1",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(before_sequence)
        .fetch_optional(&mut **executor)
        .await
        .map_err(sqlx_error)?;

        match row {
            Some(r) => {
                let event_row = EventRow::from_pg_row(&r)?;
                self.required_signature(&event_row, aggregate_id, event_row.sequence)
                    .await
            }
            None => Ok(EventSignature::genesis()),
        }
    }

    async fn verify_integrity_rows(
        &self,
        integrity: &IntegrityConfig,
        rows: &[EventRow],
        previous_signature: EventSignature,
    ) -> EventStoreResult<Vec<Event>> {
        let mut previous = previous_signature;
        let mut events = Vec::with_capacity(rows.len());

        for row in rows {
            let event = row.to_event()?;
            let claimed = self
                .required_signature(row, &event.aggregate_id, event.sequence)
                .await?;
            integrity.verify(&previous, &event, &claimed)?;

            previous = claimed;
            events.push(event);
        }

        Ok(events)
    }

    async fn verify_stream_integrity_rows(
        &self,
        integrity: &IntegrityConfig,
        rows: &[EventRow],
    ) -> EventStoreResult<Vec<Event>> {
        use std::collections::HashMap;

        let mut previous_by_aggregate: HashMap<(String, String), EventSignature> = HashMap::new();
        let mut events = Vec::with_capacity(rows.len());

        for row in rows {
            let event = row.to_event()?;
            let stream = (event.aggregate_type.clone(), event.aggregate_id.clone());
            let previous = match previous_by_aggregate.get(&stream) {
                Some(sig) => sig.clone(),
                None => {
                    self.previous_signature_no_tx(
                        Some(&event.aggregate_type),
                        &event.aggregate_id,
                        event.sequence,
                    )
                    .await?
                }
            };

            let claimed = self
                .required_signature(row, &event.aggregate_id, event.sequence)
                .await?;
            integrity.verify(&previous, &event, &claimed)?;

            previous_by_aggregate.insert(stream, claimed);
            events.push(event);
        }

        Ok(events)
    }

    /// Like [`Self::verify_stream_integrity_rows`], for a read that may skip
    /// sequences within an aggregate (events of other types filtered out).
    /// Every event is checked against its immediate predecessor, and so is
    /// every stored event the read skipped between the aggregate's floor (its
    /// checkpoint for `projection`, else 0) and the last event returned: a
    /// handled event retyped to an unhandled type fails the read.
    async fn verify_filtered_stream_integrity_rows(
        &self,
        integrity: &IntegrityConfig,
        rows: &[EventRow],
        projection: Option<&str>,
    ) -> EventStoreResult<Vec<Event>> {
        use std::collections::HashMap;

        let mut last_by_aggregate: HashMap<(String, String), (i64, EventSignature)> =
            HashMap::new();
        let mut events = Vec::with_capacity(rows.len());

        for row in rows {
            let event = row.to_event()?;
            let stream = (event.aggregate_type.clone(), event.aggregate_id.clone());
            let (after, signature) = match last_by_aggregate.get(&stream) {
                Some((sequence, signature)) => (*sequence, Some(signature.clone())),
                None => match projection {
                    Some(projection) => (self.checkpoint_floor(projection, &stream).await?, None),
                    None => (0, None),
                },
            };
            let previous = match signature {
                Some(signature) if after + 1 == event.sequence => signature,
                _ if after + 1 < event.sequence => {
                    self.verify_skipped_rows(integrity, &stream, after + 1, event.sequence - 1)
                        .await?
                }
                _ => {
                    self.previous_signature_no_tx(
                        Some(&event.aggregate_type),
                        &event.aggregate_id,
                        event.sequence,
                    )
                    .await?
                }
            };

            let claimed = self
                .required_signature(row, &event.aggregate_id, event.sequence)
                .await?;
            integrity.verify(&previous, &event, &claimed)?;

            last_by_aggregate.insert(stream, (event.sequence, claimed));
            events.push(event);
        }

        Ok(events)
    }

    /// `last_sequence` of the projection's checkpoint for one aggregate, 0
    /// when it has none.
    async fn checkpoint_floor(
        &self,
        projection: &str,
        (aggregate_type, aggregate_id): &(String, String),
    ) -> EventStoreResult<i64> {
        let row = sqlx::query(
            "SELECT last_sequence FROM projection_checkpoints \
             WHERE projection = $1 AND aggregate_type = $2 AND aggregate_id = $3",
        )
        .bind(projection)
        .bind(aggregate_type)
        .bind(aggregate_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| EventStoreError::database(e.to_string()))?;
        row.map_or(Ok(0), |row| {
            row.try_get("last_sequence")
                .map_err(|e| EventStoreError::database(e.to_string()))
        })
    }

    /// Chain-verify the stored events of one aggregate with sequences
    /// `from..=to` (events a type-filtered read skipped) and return the last
    /// one's signature, the predecessor of the event at `to + 1`.
    async fn verify_skipped_rows(
        &self,
        integrity: &IntegrityConfig,
        (aggregate_type, aggregate_id): &(String, String),
        from: i64,
        to: i64,
    ) -> EventStoreResult<EventSignature> {
        let rows = sqlx::query(
            "SELECT e.*, e.payload::text AS payload_text FROM events e
             WHERE e.aggregate_type = $1 AND e.aggregate_id = $2
               AND e.sequence BETWEEN $3 AND $4
             ORDER BY e.sequence ASC",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| EventStoreError::database(e.to_string()))?;
        let mut previous = self
            .previous_signature_no_tx(Some(aggregate_type), aggregate_id, from)
            .await?;
        for row in &rows {
            let row = EventRow::from_pg_row(row)?;
            let event = row.to_event()?;
            let claimed = self
                .required_signature(&row, aggregate_id, event.sequence)
                .await?;
            integrity.verify(&previous, &event, &claimed)?;
            previous = claimed;
        }
        Ok(previous)
    }

    async fn previous_signature_no_tx(
        &self,
        aggregate_type: Option<&str>,
        aggregate_id: &str,
        before_sequence: i64,
    ) -> EventStoreResult<EventSignature> {
        if before_sequence <= 1 {
            return Ok(EventSignature::genesis());
        }

        let row = sqlx::query(
            "SELECT *, payload::text AS payload_text FROM events
             WHERE ($1::text IS NULL OR aggregate_type = $1)
               AND aggregate_id = $2 AND sequence < $3
             ORDER BY sequence DESC LIMIT 1",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(before_sequence)
        .fetch_optional(&self.pool)
        .await
        .map_err(sqlx_error)?;

        match row {
            Some(r) => {
                let event_row = EventRow::from_pg_row(&r)?;
                self.required_signature(&event_row, aggregate_id, event_row.sequence)
                    .await
            }
            None => Ok(EventSignature::genesis()),
        }
    }
}

#[async_trait]
impl EventStore for PostgresEventStore {
    async fn append(
        &self,
        aggregate_id: &str,
        version_check: VersionCheck,
        new_events: Vec<Event>,
    ) -> EventStoreResult<()> {
        let aggregate_type = new_events
            .first()
            .map(|event| event.aggregate_type.clone())
            .unwrap_or_default();
        self.append_to(&aggregate_type, aggregate_id, version_check, new_events)
            .await
    }

    fn supports_durable_publication(&self) -> bool {
        true
    }

    async fn append_to(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version_check: VersionCheck,
        new_events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.append_internal(
            &AppendRequest::new(aggregate_type, aggregate_id, version_check, new_events)
                .with_queue_publication(false),
        )
        .await
    }

    async fn append_to_with_publication(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version_check: VersionCheck,
        new_events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.append_internal(
            &AppendRequest::new(aggregate_type, aggregate_id, version_check, new_events)
                .with_queue_publication(true),
        )
        .await
    }

    /// Events and their personal fields commit in one transaction. The snapshot is saved after it;
    /// a failure there is only logged, because the event log stays authoritative.
    async fn append_request(&self, request: AppendRequest<'_>) -> EventStoreResult<()> {
        self.append_internal(&request).await?;
        if let Some(snapshot) = &request.snapshot {
            if let Err(error) = self.save_snapshot(snapshot).await {
                tracing::warn!(%error, aggregate_type = request.aggregate_type, aggregate_id = request.aggregate_id, "snapshot write failed; next load replays");
            }
        }
        Ok(())
    }

    /// Every request in one transaction: the write guard runs once, and so does the commit. As
    /// for a single append, snapshots are saved after the commit and a failure there is only
    /// logged; only the newest one of each stream is.
    async fn append_batch(&self, requests: Vec<AppendRequest<'_>>) -> Result<(), BatchAppendError> {
        validate_batch(&requests)?;
        if requests.iter().all(|request| request.events.is_empty()) {
            return Ok(());
        }
        // The ids are not remembered in this store's ledger: each type's own command bus
        // acknowledges them, through its own store, which finds them in `events`.
        self.write_appends(&requests, true).await?;

        let mut saved = HashSet::new();
        for request in requests.iter().rev() {
            let Some(snapshot) = &request.snapshot else {
                continue;
            };
            if !saved.insert((request.aggregate_type, request.aggregate_id)) {
                continue;
            }
            if let Err(error) = self.save_snapshot(snapshot).await {
                tracing::warn!(%error, aggregate_type = request.aggregate_type, aggregate_id = request.aggregate_id, "snapshot write failed; next load replays");
            }
        }
        Ok(())
    }

    fn supports_personal_data(&self) -> bool {
        self.forgettable
    }

    async fn personal_data(&self, event_ids: &[Uuid]) -> EventStoreResult<Vec<PersonalLookup>> {
        self.look_up_personal(event_ids).await
    }

    async fn erase_subject(&self, subject_id: &str) -> EventStoreResult<ErasureReport> {
        self.erase_personal(subject_id).await
    }

    async fn transaction_scope(&self) -> EventStoreResult<Option<TransactionScope>> {
        let cluster = self
            .cluster_id
            .get_or_try_init(|| async {
                let allowed: bool = sqlx::query_scalar(CLUSTER_ID_ALLOWED)
                    .fetch_one(&self.pool)
                    .await?;
                if !allowed {
                    return Ok(String::new());
                }
                sqlx::query_scalar(CLUSTER_ID).fetch_one(&self.pool).await
            })
            .await
            .map_err(sqlx_error)?;
        // Asked every time: after a failover the same store is on another server.
        let events: String = sqlx::query_scalar(EVENTS_IDENTITY)
            .fetch_one(&self.pool)
            .await
            .map_err(sqlx_error)?;
        let signing = match &self.integrity {
            Some(integrity) => signing_fingerprint(
                integrity.chain.as_ref(),
                &integrity.key_id,
                integrity.sign_actor,
            )?,
            None => String::new(),
        };
        // The transaction runs one store's guard, so it must be every store's guard.
        let guard = match &self.write_guard {
            Some(guard) => format!("{:p}", Arc::as_ptr(guard)),
            None => String::new(),
        };
        Ok(Some(TransactionScope::new(format!(
            "postgres|{cluster}|{events}|{signing}|{guard}{}",
            if self.forgettable { "|personal" } else { "" }
        ))))
    }

    /// Events of the type after its cursor without an acknowledgement, in append order,
    /// stopping at the first one inside the grace window. Flushes this process's buffered
    /// acknowledgements of the type first. None while the write guard answers that flush with
    /// [`EventStoreError::WritesRefused`].
    async fn pending_publications(
        &self,
        aggregate_type: &str,
        limit: usize,
    ) -> EventStoreResult<Vec<Event>> {
        // A failed flush (its lock timed out) must not stop the relay: read the committed
        // cursor instead. Acknowledgements still buffered only mean some events are
        // delivered again (at least once).
        let cursor = match self.flush_cursors(Some(aggregate_type)).await {
            Ok(cursor) => cursor,
            // This process is not the writer. It can never store what it acknowledges, so it would
            // publish the same events again in every pass. They are the writer's to publish.
            Err(EventStoreError::WritesRefused) => {
                tracing::debug!(%aggregate_type, "the write guard refuses writes; nothing is relayed");
                return Ok(Vec::new());
            }
            Err(error) => {
                tracing::warn!(%error, %aggregate_type, "publication flush failed; relaying from the stored cursor");
                self.stored_cursor(aggregate_type).await?
            }
        };
        let Some(cursor) = cursor else {
            return Ok(Vec::new());
        };
        let rows = sqlx::query(
            "SELECT e.aggregate_id, e.sequence, e.timestamp_utc_us FROM events e \
             WHERE e.aggregate_type = $1 AND e.id > $2 AND NOT EXISTS \
             (SELECT 1 FROM event_publication_acks a WHERE a.id = e.id) \
             ORDER BY e.id LIMIT $3",
        )
        .bind(aggregate_type)
        .bind(cursor)
        .bind(limit.min(1000) as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(db_error)?;
        let mut pending = Vec::with_capacity(rows.len());
        for row in rows {
            let aggregate_id: String = row.try_get("aggregate_id").map_err(db_error)?;
            let sequence: i64 = row.try_get("sequence").map_err(db_error)?;
            let stamped: i64 = row.try_get("timestamp_utc_us").map_err(db_error)?;
            if arc_core::publication::in_grace_window(stamped, self.grace) {
                break;
            }
            let event = self
                .load_event(aggregate_type, &aggregate_id, sequence)
                .await?
                .ok_or_else(|| {
                    EventStoreError::other("queued event is missing from authoritative store")
                })?;
            pending.push(event);
        }
        Ok(pending)
    }

    async fn acknowledge_publication(&self, event_id: Uuid) -> EventStoreResult<()> {
        self.acknowledge_publications(&[event_id]).await
    }

    /// Buffers the acknowledgements in memory and schedules a batched background flush.
    /// Writes nothing on the caller's path.
    async fn acknowledge_publications(&self, event_ids: &[Uuid]) -> EventStoreResult<()> {
        let unknown: Vec<String> = event_ids
            .iter()
            .filter(|id| !self.publication.acknowledge_stashed(**id))
            .map(Uuid::to_string)
            .collect();
        if !unknown.is_empty() {
            // Appended by another process (or before a restart): look up type and id.
            let rows =
                sqlx::query("SELECT aggregate_type, id FROM events WHERE event_id = ANY($1)")
                    .bind(&unknown)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(db_error)?;
            for row in rows {
                self.publication.acknowledge(
                    row.try_get("aggregate_type").map_err(db_error)?,
                    row.try_get("id").map_err(db_error)?,
                );
            }
        }
        let store = self.clone();
        arc_core::publication::schedule_ack_flush(&self.publication, self.ack_flush, move || {
            let store = store.clone();
            async move { store.flush_in_background().await }
        })
        .await;
        Ok(())
    }

    async fn flush_publications(&self) -> EventStoreResult<()> {
        self.flush_publication_cursor().await
    }

    async fn load(&self, aggregate_id: &str) -> EventStoreResult<Vec<Event>> {
        self.load_from(aggregate_id, 1).await
    }

    async fn load_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<Vec<Event>> {
        self.load_stream_from(aggregate_type, aggregate_id, 1).await
    }

    async fn load_event(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        sequence: i64,
    ) -> EventStoreResult<Option<Event>> {
        // The target event and the predecessor signature must come from one
        // database snapshot so integrity verification cannot mix revisions.
        let mut tx = self.pool.begin().await.map_err(sqlx_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *tx)
            .await
            .map_err(sqlx_error)?;

        let row = sqlx::query(
            "SELECT *, payload::text AS payload_text FROM events
             WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence = $3",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(sequence)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sqlx_error)?;

        let event = match row {
            Some(row) => {
                let event_row = EventRow::from_pg_row(&row)?;
                match self.integrity.as_ref() {
                    Some(integrity) => {
                        let previous = self
                            .previous_signature_for_aggregate(
                                &mut tx,
                                Some(aggregate_type),
                                aggregate_id,
                                sequence,
                            )
                            .await?;
                        self.verify_integrity_rows(integrity, &[event_row], previous)
                            .await?
                            .pop()
                    }
                    None => Some(event_row.to_event()?),
                }
            }
            None => None,
        };

        tx.commit().await.map_err(sqlx_error)?;
        Ok(event)
    }

    async fn load_from(
        &self,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> EventStoreResult<Vec<Event>> {
        let rows = sqlx::query(
            "SELECT *, payload::text AS payload_text FROM events WHERE aggregate_id = $1 AND sequence >= $2 ORDER BY sequence ASC",
        )
        .bind(aggregate_id)
        .bind(from_sequence)
        .fetch_all(&self.pool)
        .await
        .map_err(sqlx_error)?;

        let event_rows: Vec<EventRow> = rows
            .iter()
            .map(EventRow::from_pg_row)
            .collect::<EventStoreResult<_>>()?;

        match self.integrity.as_ref() {
            Some(integrity) => {
                let mut tx = self.pool.begin().await.map_err(sqlx_error)?;
                let previous = self
                    .previous_signature_for_aggregate(&mut tx, None, aggregate_id, from_sequence)
                    .await?;
                self.verify_integrity_rows(integrity, &event_rows, previous)
                    .await
            }
            None => event_rows
                .iter()
                .map(|r| r.to_event())
                .collect::<EventStoreResult<_>>(),
        }
    }

    async fn load_stream_from(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> EventStoreResult<Vec<Event>> {
        let rows = sqlx::query(
            "SELECT *, payload::text AS payload_text FROM events
             WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence >= $3
             ORDER BY sequence ASC",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(from_sequence)
        .fetch_all(&self.pool)
        .await
        .map_err(sqlx_error)?;

        let event_rows: Vec<EventRow> = rows
            .iter()
            .map(EventRow::from_pg_row)
            .collect::<EventStoreResult<_>>()?;

        match self.integrity.as_ref() {
            Some(integrity) => {
                let mut tx = self.pool.begin().await.map_err(sqlx_error)?;
                let previous = self
                    .previous_signature_for_aggregate(
                        &mut tx,
                        Some(aggregate_type),
                        aggregate_id,
                        from_sequence,
                    )
                    .await?;
                self.verify_integrity_rows(integrity, &event_rows, previous)
                    .await
            }
            None => event_rows
                .iter()
                .map(|row| row.to_event())
                .collect::<EventStoreResult<_>>(),
        }
    }

    async fn stream_all(&self, from_position: i64) -> EventStoreResult<Vec<Event>> {
        let rows = sqlx::query(
            "SELECT *, payload::text AS payload_text FROM events WHERE id >= $1 ORDER BY id ASC",
        )
        .bind(from_position)
        .fetch_all(&self.pool)
        .await
        .map_err(sqlx_error)?;

        let event_rows: Vec<EventRow> = rows
            .iter()
            .map(EventRow::from_pg_row)
            .collect::<EventStoreResult<_>>()?;

        match self.integrity.as_ref() {
            Some(integrity) => {
                self.verify_stream_integrity_rows(integrity, &event_rows)
                    .await
            }
            None => event_rows
                .iter()
                .map(|r| r.to_event())
                .collect::<EventStoreResult<_>>(),
        }
    }

    async fn stream_for_projection(
        &self,
        event_types: &[String],
        read: ProjectionRead<'_>,
    ) -> EventStoreResult<Vec<Event>> {
        if event_types.is_empty() {
            return Ok(Vec::new());
        }
        let projection = match read {
            ProjectionRead::All => None,
            ProjectionRead::AfterCheckpoints { projection } => Some(projection),
        };
        let query = match read {
            ProjectionRead::All => sqlx::query(
                "SELECT e.*, e.payload::text AS payload_text FROM events e
                 WHERE e.event_type = ANY($1)
                 ORDER BY e.id ASC",
            )
            .bind(event_types),
            ProjectionRead::AfterCheckpoints { projection } => sqlx::query(
                "SELECT e.*, e.payload::text AS payload_text FROM events e
                 LEFT JOIN projection_checkpoints c
                        ON c.projection = $2 AND c.aggregate_type = e.aggregate_type
                       AND c.aggregate_id = e.aggregate_id AND c.aggregate_type <> ''
                 WHERE e.event_type = ANY($1)
                   AND (c.last_sequence IS NULL OR e.sequence > c.last_sequence)
                 ORDER BY e.id ASC",
            )
            .bind(event_types)
            .bind(projection),
        };
        let rows = query
            .fetch_all(&self.pool)
            .await
            .map_err(|e| EventStoreError::database(e.to_string()))?;

        let event_rows: Vec<EventRow> = rows
            .iter()
            .map(EventRow::from_pg_row)
            .collect::<EventStoreResult<_>>()?;

        match self.integrity.as_ref() {
            Some(integrity) => {
                self.verify_filtered_stream_integrity_rows(integrity, &event_rows, projection)
                    .await
            }
            None => event_rows
                .iter()
                .map(|r| r.to_event())
                .collect::<EventStoreResult<_>>(),
        }
    }

    async fn get_version(&self, aggregate_id: &str) -> EventStoreResult<i64> {
        let version: i64 = sqlx::query(
            "SELECT COALESCE(MAX(sequence), 0) AS v FROM events WHERE aggregate_id = $1",
        )
        .bind(aggregate_id)
        .fetch_one(&self.pool)
        .await
        .map_err(sqlx_error)?
        .try_get("v")
        .map_err(sqlx_error)?;
        Ok(version)
    }

    async fn get_stream_version(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<i64> {
        let version: i64 = sqlx::query(
            "SELECT COALESCE(MAX(sequence), 0) AS v FROM events
             WHERE aggregate_type = $1 AND aggregate_id = $2",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .fetch_one(&self.pool)
        .await
        .map_err(sqlx_error)?
        .try_get("v")
        .map_err(sqlx_error)?;
        Ok(version)
    }

    /// With an integrity key the stored state carries a MAC bound to the event
    /// signature at `snapshot.version` (see `arc_core::integrity::seal_snapshot`).
    async fn save_snapshot(&self, snapshot: &Snapshot) -> EventStoreResult<()> {
        let sealed;
        let snapshot = match self.integrity.as_ref() {
            Some(integrity) => {
                let signature = self
                    .event_signature_at(
                        &snapshot.aggregate_type,
                        &snapshot.aggregate_id,
                        snapshot.version,
                    )
                    .await?
                    .ok_or_else(|| {
                        EventStoreError::from(IntegrityError::BrokenAt {
                            aggregate_id: snapshot.aggregate_id.clone(),
                            sequence: snapshot.version,
                        })
                    })?;
                sealed = seal_snapshot(
                    integrity.chain.as_ref(),
                    &integrity.key_id,
                    snapshot,
                    &signature,
                )?;
                &sealed
            }
            None => snapshot,
        };
        // One snapshot per aggregate: replace in place rather than accumulating
        // stale versions.
        let query = sqlx::query(
            r#"INSERT INTO snapshots (aggregate_id, aggregate_type, version, state, created_at)
               VALUES ($1, $2, $3, $4, $5)
               ON CONFLICT (aggregate_type, aggregate_id) DO UPDATE
                 SET version = EXCLUDED.version,
                     state = EXCLUDED.state,
                     created_at = EXCLUDED.created_at
                 WHERE snapshots.version <= EXCLUDED.version"#,
        )
        .bind(&snapshot.aggregate_id)
        .bind(&snapshot.aggregate_type)
        .bind(snapshot.version)
        .bind(&snapshot.state)
        .bind(snapshot.created_at as i64);
        if self.write_guard.is_none() {
            query.execute(&self.pool).await.map_err(sqlx_error)?;
            return Ok(());
        }
        let mut tx = self.begin_write().await?;
        query.execute(&mut *tx).await.map_err(sqlx_error)?;
        tx.commit().await.map_err(sqlx_error)?;
        Ok(())
    }

    async fn load_snapshot(&self, aggregate_id: &str) -> EventStoreResult<Option<Snapshot>> {
        self.read_snapshot(None, aggregate_id).await
    }

    async fn load_snapshot_for(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<Option<Snapshot>> {
        self.read_snapshot(Some(aggregate_type), aggregate_id).await
    }
}

impl PostgresEventStore {
    /// Stored integrity signature of the event at exactly `sequence`.
    async fn event_signature_at(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        sequence: i64,
    ) -> EventStoreResult<Option<EventSignature>> {
        let row = sqlx::query(
            "SELECT integrity_signature, integrity_key_id FROM events
             WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence = $3",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(sequence)
        .fetch_optional(&self.pool)
        .await
        .map_err(sqlx_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let signature: Option<String> = row.try_get("integrity_signature").map_err(sqlx_error)?;
        let key_id: Option<String> = row.try_get("integrity_key_id").map_err(sqlx_error)?;
        match (signature, key_id) {
            (Some(signature), Some(_)) => Ok(Some(EventSignature(signature))),
            _ => Err(EventStoreError::from(IntegrityError::BrokenAt {
                aggregate_id: aggregate_id.to_string(),
                sequence,
            })),
        }
    }

    /// Load one snapshot row. With an integrity key, a snapshot whose MAC does
    /// not verify against the event chain is treated as absent (→ replay).
    async fn read_snapshot(
        &self,
        aggregate_type: Option<&str>,
        aggregate_id: &str,
    ) -> EventStoreResult<Option<Snapshot>> {
        let row = sqlx::query(
            "SELECT aggregate_id, aggregate_type, version, state, created_at
             FROM snapshots
             WHERE ($1::text IS NULL OR aggregate_type = $1) AND aggregate_id = $2
             LIMIT 1",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(sqlx_error)?;

        let Some(row) = row else {
            return Ok(None);
        };
        let map = sqlx_error;
        let created_at: i64 = row.try_get("created_at").map_err(map)?;
        let snapshot = Snapshot {
            aggregate_id: row.try_get("aggregate_id").map_err(map)?,
            aggregate_type: row.try_get("aggregate_type").map_err(map)?,
            version: row.try_get("version").map_err(map)?,
            state: row.try_get("state").map_err(map)?,
            created_at: created_at as u64,
        };
        let Some(integrity) = self.integrity.as_ref() else {
            return Ok(Some(snapshot));
        };
        let signature = match self
            .event_signature_at(
                &snapshot.aggregate_type,
                &snapshot.aggregate_id,
                snapshot.version,
            )
            .await
        {
            Ok(Some(signature)) => signature,
            Ok(None) | Err(EventStoreError::Integrity { .. }) => return Ok(None),
            Err(error) => return Err(error),
        };
        let opened = open_sealed_snapshot(integrity.chain.as_ref(), snapshot, &signature);
        if opened.is_none() {
            tracing::warn!("snapshot failed integrity verification; replaying events");
        }
        Ok(opened)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arc_core::aggregate::{Aggregate, Command};
    use arc_core::audit::AuditMetadata;
    use arc_core::command_bus::{CommandBus, CommandContext};
    use arc_core::event_bus::{EventBus, EventHandler, InProcessEventBus};
    use arc_core::projection::{Projection, ProjectionEngine, ProjectionResult};
    use serde_json::json;
    use sqlx::postgres::PgConnectOptions;
    use std::env;
    use std::str::FromStr;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn setup_test_store() -> Option<PostgresEventStore> {
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
        let store = PostgresEventStore::new(&url)
            .await
            .unwrap()
            .with_publication_grace(std::time::Duration::ZERO);
        store.initialize_schema().await.unwrap();

        // Clean start for each test
        sqlx::query(
            "TRUNCATE event_publications, event_publication_cursors, event_publication_acks, \
             events RESTART IDENTITY",
        )
        .execute(store.pool())
        .await
        .unwrap();
        sqlx::query("TRUNCATE snapshots")
            .execute(store.pool())
            .await
            .unwrap();

        Some(store)
    }

    async fn setup_integrity_test_store() -> Option<PostgresEventStore> {
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
        let store = PostgresEventStore::new_with_integrity_key(&url, integrity_key(), "test-key")
            .await
            .unwrap();
        store.initialize_schema().await.unwrap();

        sqlx::query(
            "TRUNCATE event_publications, event_publication_cursors, event_publication_acks, \
             events RESTART IDENTITY",
        )
        .execute(store.pool())
        .await
        .unwrap();
        sqlx::query("TRUNCATE snapshots")
            .execute(store.pool())
            .await
            .unwrap();

        Some(store)
    }

    fn integrity_key() -> Vec<u8> {
        b"012345678901234567890123456789AB".to_vec()
    }

    fn stamped_event(
        agg_type: &str,
        agg_id: &str,
        sequence: i64,
        event_type: &str,
        payload: serde_json::Value,
    ) -> Event {
        Event::new(NewEvent {
            aggregate_type: agg_type,
            aggregate_id: agg_id,
            sequence,
            event_type,
            payload,
        })
        .with_audit(AuditMetadata::test_default())
    }

    #[derive(Debug, Clone)]
    struct NumericCommand {
        aggregate_id: String,
        payload: serde_json::Value,
    }

    impl Command for NumericCommand {
        fn aggregate_id(&self) -> &str {
            &self.aggregate_id
        }
    }

    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct NumericAggregate {
        version: i64,
    }

    #[derive(Debug, thiserror::Error)]
    #[error("numeric aggregate error")]
    struct NumericAggregateError;

    #[async_trait]
    impl Aggregate for NumericAggregate {
        type Command = NumericCommand;
        type Event = ();
        type Error = NumericAggregateError;

        fn aggregate_type() -> &'static str {
            "Numeric"
        }

        fn version(&self) -> i64 {
            self.version
        }

        async fn handle(&self, command: Self::Command) -> Result<Vec<Event>, Self::Error> {
            Ok(vec![Event::new(NewEvent {
                aggregate_type: "Numeric",
                aggregate_id: &command.aggregate_id,
                sequence: self.version + 1,
                event_type: "NumericCommanded",
                payload: command.payload,
            })])
        }

        fn apply(&mut self, event: &Event) {
            self.version = event.sequence;
        }
    }

    struct ApplyCounter(Arc<AtomicUsize>);

    #[async_trait]
    impl Projection for ApplyCounter {
        fn name(&self) -> &str {
            "numeric-apply-counter"
        }

        fn handles(&self) -> Vec<String> {
            vec!["NumericCommanded".to_string()]
        }

        async fn handle(&self, _event: &Event) -> ProjectionResult<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn clear(&self) -> ProjectionResult<()> {
            self.0.store(0, Ordering::SeqCst);
            Ok(())
        }
    }

    struct ExternalProjectionHandler(Arc<ProjectionEngine>);

    #[async_trait]
    impl EventHandler for ExternalProjectionHandler {
        fn handles(&self) -> Vec<String> {
            vec!["NumericCommanded".to_string()]
        }

        async fn handle(
            &self,
            event: &Event,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.0.process_external_delivery(event).await?;
            Ok(())
        }
    }

    #[derive(Default)]
    struct PublicationBus {
        fail_ack: std::sync::atomic::AtomicBool,
        delivered: std::sync::Mutex<Vec<Event>>,
    }
    #[async_trait]
    impl EventBus for PublicationBus {
        async fn publish(&self, events: Vec<Event>) -> arc_core::event_bus::EventBusResult<()> {
            self.delivered.lock().unwrap().extend(events);
            if self.fail_ack.load(Ordering::SeqCst) {
                Err(arc_core::event_bus::EventBusError::other(
                    "injected lost broker ack",
                ))
            } else {
                Ok(())
            }
        }
        async fn subscribe(
            &mut self,
            _: Box<dyn EventHandler>,
        ) -> arc_core::event_bus::EventBusResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn durable_publication_reopens_retains_failed_ack_and_filters_aggregate_type() {
        use arc_core::publication::relay_pending_publications;
        let Some(store) = setup_test_store().await else {
            return;
        };
        let event = stamped_event("User", "recover", 1, "UserCreated", json!({"n":1.0}))
            .with_stored_timestamp_precision();
        store
            .append_to_with_publication("User", "recover", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        let other = stamped_event("Product", "recover", 1, "ProductCreated", json!({}));
        store
            .append_to_with_publication("Product", "recover", VersionCheck::New, vec![other])
            .await
            .unwrap();
        // The append transactions seeded the cursors. The process stops right after the
        // commit, before any flush or publication attempt (the crash window).
        store.pool().close().await;
        drop(store);
        let reopened =
            PostgresEventStore::new(&env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap())
                .await
                .unwrap()
                .with_publication_grace(std::time::Duration::ZERO);
        assert!(reopened
            .pending_publications("User", 0)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            reopened.pending_publications("User", 1).await.unwrap(),
            vec![event.clone()]
        );
        let bus = PublicationBus::default();
        bus.fail_ack.store(true, Ordering::SeqCst);
        assert!(relay_pending_publications(&reopened, &bus, "User", 100)
            .await
            .is_err());
        assert_eq!(
            reopened.pending_publications("User", 100).await.unwrap(),
            vec![event.clone()]
        );
        bus.fail_ack.store(false, Ordering::SeqCst);
        assert_eq!(
            relay_pending_publications(&reopened, &bus, "User", 100)
                .await
                .unwrap(),
            1
        );
        assert!(reopened
            .pending_publications("User", 100)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            reopened
                .pending_publications("Product", 100)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(*bus.delivered.lock().unwrap(), vec![event.clone(), event]);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_older_snapshot_never_replaces_newer() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        store
            .save_snapshot(&Snapshot::new("ordered", "User", 9, json!({ "v": 9 })))
            .await
            .unwrap();
        store
            .save_snapshot(&Snapshot::new("ordered", "User", 4, json!({ "v": 4 })))
            .await
            .unwrap();
        let loaded = store
            .load_snapshot_for("User", "ordered")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.version, 9);
        assert_eq!(loaded.state, json!({ "v": 9 }));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_integrity_snapshot_is_sealed_and_tamper_is_ignored() {
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        let event = stamped_event("User", "sealed", 1, "Created", json!({}));
        store
            .append_request(
                arc_core::event_store::AppendRequest::new(
                    "User",
                    "sealed",
                    VersionCheck::New,
                    vec![event],
                )
                .with_snapshot(Some(Snapshot::new(
                    "sealed",
                    "User",
                    1,
                    json!({ "revision": 1, "state": { "b": 1.5, "a": [1, 2] } }),
                ))),
            )
            .await
            .unwrap();
        let loaded = store
            .load_snapshot_for("User", "sealed")
            .await
            .unwrap()
            .expect("sealed snapshot verifies after a JSONB round trip");
        assert_eq!(
            loaded.state,
            json!({ "revision": 1, "state": { "b": 1.5, "a": [1, 2] } })
        );
        sqlx::query(
            "UPDATE snapshots SET state = jsonb_set(state, '{state,b}', '99') WHERE aggregate_id = 'sealed'",
        )
        .execute(store.pool())
        .await
        .unwrap();
        assert_eq!(
            store.load_snapshot_for("User", "sealed").await.unwrap(),
            None
        );
        assert!(store
            .save_snapshot(&Snapshot::new(
                "sealed",
                "User",
                9,
                json!({ "revision": 1, "state": {} })
            ))
            .await
            .is_err());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_append_and_load() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let event = stamped_event("User", "u1", 1, "Created", json!({}));
        store
            .append("u1", VersionCheck::New, vec![event])
            .await
            .unwrap();
        let loaded = store.load("u1").await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].sequence, 1);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_load_event_uses_exact_stream_identity() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let event = stamped_event("User", "shared-id", 1, "UserCreated", json!({"v": 1}));
        store
            .append_to("User", "shared-id", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        store
            .append_to(
                "Product",
                "shared-id",
                VersionCheck::New,
                vec![stamped_event(
                    "Product",
                    "shared-id",
                    1,
                    "ProductCreated",
                    json!({}),
                )],
            )
            .await
            .unwrap();

        let loaded = store.load_event("User", "shared-id", 1).await.unwrap();
        assert_eq!(
            loaded.as_ref().map(|loaded| loaded.event_id),
            Some(event.event_id)
        );
        assert!(store
            .load_event("Order", "shared-id", 1)
            .await
            .unwrap()
            .is_none());
        assert!(store
            .load_event("User", "shared-id", 2)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_load_event_verifies_integrity_signature() {
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        let mut first = stamped_event("User", "integrity-user", 1, "UserCreated", json!({"v": 1}));
        first.timestamp = 1_700_000_000_000;
        let mut second = stamped_event("User", "integrity-user", 2, "UserUpdated", json!({"v": 2}));
        second.timestamp = 1_700_000_001_000;
        store
            .append_to(
                "User",
                "integrity-user",
                VersionCheck::New,
                vec![first, second.clone()],
            )
            .await
            .unwrap();

        let loaded = store.load_event("User", "integrity-user", 2).await.unwrap();
        assert_eq!(loaded, Some(second));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_json_payload_round_trips_numeric_forms_without_integrity() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let payload: serde_json::Value = serde_json::from_str(
            r#"{"nested":{"numbers":[1e18,1,1.0,0.125,1e-18,-0.0,-9223372036854775808,18446744073709551615]}}"#,
        )
        .unwrap();
        let mut event = stamped_event("Numeric", "json-precision", 1, "NumericEvent", payload);
        event.timestamp = 1_700_000_000_000;
        store
            .append_to(
                "Numeric",
                "json-precision",
                VersionCheck::New,
                vec![event.clone()],
            )
            .await
            .unwrap();

        assert_eq!(
            store
                .load_event("Numeric", "json-precision", 1)
                .await
                .unwrap(),
            Some(event)
        );
        let payload_type: String = sqlx::query_scalar(
            "SELECT t.typname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_type t ON t.oid = a.atttypid WHERE c.relname = 'events' AND a.attname = 'payload' AND NOT a.attisdropped",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(payload_type, "json");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_json_payload_round_trips_numeric_forms_with_integrity() {
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        let payload: serde_json::Value = serde_json::from_str(
            r#"{"nested":{"numbers":[1e18,1,1.0,0.125,1e-18,-0.0,-9223372036854775808,18446744073709551615]}}"#,
        )
        .unwrap();
        let mut event = stamped_event("Numeric", "signed-precision", 1, "NumericEvent", payload);
        event.timestamp = 1_700_000_000_000;
        store
            .append_to(
                "Numeric",
                "signed-precision",
                VersionCheck::New,
                vec![event.clone()],
            )
            .await
            .unwrap();

        assert_eq!(
            store
                .load_event("Numeric", "signed-precision", 1)
                .await
                .unwrap(),
            Some(event)
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_numeric_command_publish_and_external_projection_round_trip() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let applied = Arc::new(AtomicUsize::new(0));
        let mut engine = ProjectionEngine::new(Box::new(store.clone()));
        engine.register(Box::new(ApplyCounter(applied.clone())));
        let engine = Arc::new(engine);

        let mut event_bus = InProcessEventBus::new();
        event_bus
            .subscribe(Box::new(ExternalProjectionHandler(engine)))
            .await
            .unwrap();
        let command_bus =
            CommandBus::<NumericAggregate>::new(Box::new(store.clone()), Box::new(event_bus));
        let payload: serde_json::Value = serde_json::from_str(
            r#"{"nested":{"numbers":[1e18,1,1.0,0.125,1e-18,-0.0,-9223372036854775808,18446744073709551615]}}"#,
        )
        .unwrap();
        let events = command_bus
            .dispatch(
                NumericCommand {
                    aggregate_id: "numeric-command-publish".into(),
                    payload: payload.clone(),
                },
                CommandContext::for_actor("numeric-test"),
            )
            .await
            .unwrap();

        assert_eq!(events[0].payload, payload);
        assert_eq!(events[0].timestamp % 1_000, 0);
        assert_eq!(
            store
                .load_event("Numeric", "numeric-command-publish", 1)
                .await
                .unwrap(),
            Some(events[0].clone())
        );
        assert_eq!(applied.load(Ordering::SeqCst), 1);
    }

    struct PgCounting(Arc<AtomicUsize>);

    #[async_trait]
    impl arc_core::projection::Projector for PgCounting {
        fn name(&self) -> &str {
            "PgCounting"
        }
        fn handles(&self) -> Vec<String> {
            vec!["Created".into(), "Renamed".into()]
        }
        async fn apply(
            &self,
            event: &Event,
            store: &dyn arc_core::read_model_store::ReadModelStore,
        ) -> ProjectionResult<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            store
                .upsert(arc_core::read_model_store::Upsert::new(
                    "pg_counting_view",
                    &event.aggregate_id,
                    json!({"id": event.aggregate_id, "version": event.sequence}),
                ))
                .await
                .map_err(|e| arc_core::projection::ProjectionError::other(e.to_string()))
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_checkpointed_sync_catches_up_and_skips_redeliveries() {
        use arc_core::read_model_store::{Checkpoint, CheckpointKey, ReadModelStore};
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        let read_models = PostgresReadModelStore::with_pool(store.pool().clone());
        let second = PostgresReadModelStore::with_pool(store.pool().clone());
        let (left, right) =
            tokio::join!(read_models.initialize_schema(), second.initialize_schema());
        left.unwrap();
        right.unwrap();
        sqlx::raw_sql(
            "DROP TABLE IF EXISTS pg_counting_view;
             CREATE TABLE pg_counting_view (id TEXT PRIMARY KEY, version BIGINT NOT NULL, data JSONB NOT NULL);
             DELETE FROM projection_checkpoints WHERE projection = 'PgCounting';",
        )
        .execute(store.pool())
        .await
        .unwrap();
        let append = |id: &'static str, events: Vec<(i64, &'static str)>, check: VersionCheck| {
            let store = store.clone();
            async move {
                let events = events
                    .into_iter()
                    .map(|(sequence, ty)| stamped_event("Item", id, sequence, ty, json!({})))
                    .collect();
                store.append_to("Item", id, check, events).await.unwrap();
            }
        };
        append(
            "a",
            vec![(1, "Created"), (2, "Ignored"), (3, "Renamed")],
            VersionCheck::New,
        )
        .await;
        append("b", vec![(1, "Created")], VersionCheck::New).await;

        let applied = Arc::new(AtomicUsize::new(0));
        let read_models: Arc<dyn ReadModelStore> = Arc::new(read_models);
        let mut engine = ProjectionEngine::new(Box::new(store.clone()));
        engine.register_projector(
            Box::new(PgCounting(applied.clone())),
            read_models.clone(),
            "pg_counting_view",
        );
        let report = engine.sync_all().await.unwrap();
        assert_eq!(report.rebuilt, ["PgCounting"]);
        assert_eq!(applied.load(Ordering::SeqCst), 3);
        let key = |id: &str| CheckpointKey::new("PgCounting", "Item", id);
        assert_eq!(
            read_models.checkpoint(&key("a")).await.unwrap(),
            Some(Checkpoint {
                version: 1,
                last_sequence: 3
            })
        );

        let handles = vec!["Created".to_string(), "Renamed".to_string()];
        let after = ProjectionRead::AfterCheckpoints {
            projection: "PgCounting",
        };
        assert!(store
            .stream_for_projection(&handles, after)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            store
                .stream_for_projection(&handles, ProjectionRead::All)
                .await
                .unwrap()
                .len(),
            3
        );
        let report = engine.sync_all().await.unwrap();
        assert!(report.rebuilt.is_empty());
        assert_eq!(applied.load(Ordering::SeqCst), 3);

        append("a", vec![(4, "Renamed")], VersionCheck::Expected(3)).await;
        let report = engine.sync_all().await.unwrap();
        assert_eq!(report.caught_up_events, 1);
        let a4 = store.load_event("Item", "a", 4).await.unwrap().unwrap();
        engine.process(&a4).await.unwrap();
        assert_eq!(applied.load(Ordering::SeqCst), 4, "a redelivery is skipped");

        append(
            "b",
            vec![(2, "Ignored"), (3, "Renamed")],
            VersionCheck::Expected(1),
        )
        .await;
        let b3 = store.load_event("Item", "b", 3).await.unwrap().unwrap();
        engine.process(&b3).await.unwrap();
        assert_eq!(applied.load(Ordering::SeqCst), 5);
        assert_eq!(
            read_models.checkpoint(&key("b")).await.unwrap(),
            Some(Checkpoint {
                version: 1,
                last_sequence: 3
            })
        );

        engine.rebuild_all().await.unwrap();
        assert_eq!(applied.load(Ordering::SeqCst), 10);
        assert_eq!(
            read_models.checkpoint_versions("PgCounting").await.unwrap(),
            Some((1, 1))
        );
        sqlx::raw_sql(
            "DROP TABLE pg_counting_view; DELETE FROM projection_checkpoints WHERE projection = 'PgCounting';",
        )
        .execute(store.pool())
        .await
        .unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn lock_timeout_is_transient_and_the_command_bus_retries_it() {
        use sqlx::Connection;
        use std::time::Duration;

        let Some(_base) = setup_test_store().await else {
            return;
        };
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap();
        // Every store connection gives up on a lock after 50 ms (55P03).
        let options = PgConnectOptions::from_str(&url)
            .unwrap()
            .options([("lock_timeout", "50ms")]);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await
            .unwrap();
        let store = PostgresEventStore::with_pool(pool);

        // Another session holds a lock that blocks inserts (reads still run).
        let mut holder = sqlx::PgConnection::connect(&url).await.unwrap();
        for statement in ["BEGIN", "LOCK TABLE events IN SHARE MODE"] {
            sqlx::query(statement).execute(&mut holder).await.unwrap();
        }
        let error = store
            .append_to(
                "Numeric",
                "lock-timeout",
                VersionCheck::New,
                vec![stamped_event(
                    "Numeric",
                    "lock-timeout",
                    1,
                    "Created",
                    json!({}),
                )],
            )
            .await
            .unwrap_err();
        assert!(error.is_transient(), "{error:?}");
        assert!(error.to_string().contains("lock"), "{error}");

        // The bus retries until the lock is released.
        let release = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            sqlx::query("ROLLBACK").execute(&mut holder).await.unwrap();
            holder.close().await.unwrap();
        });
        let bus = CommandBus::<NumericAggregate>::new(
            Box::new(store.clone()),
            Box::new(InProcessEventBus::new()),
        );
        let events = bus
            .dispatch(
                NumericCommand {
                    aggregate_id: "lock-timeout".into(),
                    payload: json!({"n": 1}),
                },
                CommandContext::system(),
            )
            .await
            .unwrap();
        release.await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(
            store
                .get_stream_version("Numeric", "lock-timeout")
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_jsonb_upgrade_preserves_signature_and_migration_is_repeatable() {
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        let mut original = stamped_event(
            "Upgrade",
            "signed-jsonb-upgrade",
            1,
            "Created",
            json!({"safe": 7}),
        );
        original.timestamp = 1_700_000_000_000;
        store
            .append_to(
                "Upgrade",
                "signed-jsonb-upgrade",
                VersionCheck::New,
                vec![original.clone()],
            )
            .await
            .unwrap();
        let signature_before: String = sqlx::query_scalar(
            "SELECT integrity_signature FROM events WHERE aggregate_id = 'signed-jsonb-upgrade'",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();

        sqlx::query("ALTER TABLE events ALTER COLUMN payload TYPE JSONB USING payload::jsonb")
            .execute(store.pool())
            .await
            .unwrap();
        store.initialize_schema().await.unwrap();
        let signature_after: String = sqlx::query_scalar(
            "SELECT integrity_signature FROM events WHERE aggregate_id = 'signed-jsonb-upgrade'",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(
            signature_after, signature_before,
            "migration must not reseal history"
        );
        assert_eq!(
            store
                .load_event("Upgrade", "signed-jsonb-upgrade", 1)
                .await
                .unwrap(),
            Some(original)
        );

        // Once applied, the startup check is a catalog lookup: the table keeps
        // its storage file, so no rewrite and no long ACCESS EXCLUSIVE lock.
        let relfilenode = "SELECT relfilenode::text FROM pg_class WHERE oid = 'events'::regclass";
        let storage_before: String = sqlx::query_scalar(relfilenode)
            .fetch_one(store.pool())
            .await
            .unwrap();
        store.initialize_schema().await.unwrap();
        let storage_after: String = sqlx::query_scalar(relfilenode)
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(
            storage_after, storage_before,
            "an applied payload migration must not rewrite the events table"
        );
        let mut precise = stamped_event(
            "Upgrade",
            "signed-jsonb-upgrade",
            2,
            "Updated",
            serde_json::from_str(r#"{"n":1e18,"f":1.0,"u":18446744073709551615}"#).unwrap(),
        );
        precise.timestamp = 1_700_000_001_000;
        store
            .append_to(
                "Upgrade",
                "signed-jsonb-upgrade",
                VersionCheck::Expected(1),
                vec![precise.clone()],
            )
            .await
            .unwrap();
        assert_eq!(
            store
                .load_event("Upgrade", "signed-jsonb-upgrade", 2)
                .await
                .unwrap(),
            Some(precise)
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_jsonb_normalized_signature_fails_closed_without_resealing() {
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        let mut original = stamped_event(
            "Upgrade",
            "normalized-jsonb-signature",
            1,
            "NumericCreated",
            serde_json::from_str(r#"{"value":1e18}"#).unwrap(),
        );
        original.timestamp = 1_700_000_000_000;
        store
            .append_to(
                "Upgrade",
                "normalized-jsonb-signature",
                VersionCheck::New,
                vec![original],
            )
            .await
            .unwrap();
        let signature_before: String = sqlx::query_scalar(
            "SELECT integrity_signature FROM events WHERE aggregate_id = 'normalized-jsonb-signature'",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();

        sqlx::query("ALTER TABLE events ALTER COLUMN payload TYPE JSONB USING payload::jsonb")
            .execute(store.pool())
            .await
            .unwrap();
        store.initialize_schema().await.unwrap();
        let signature_after: String = sqlx::query_scalar(
            "SELECT integrity_signature FROM events WHERE aggregate_id = 'normalized-jsonb-signature'",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();

        assert_eq!(
            signature_after, signature_before,
            "migration must never reseal history"
        );
        assert!(matches!(
            store
                .load_event("Upgrade", "normalized-jsonb-signature", 1)
                .await,
            Err(EventStoreError::Integrity { .. })
        ));
    }

    // The unique-key upgrade looks up constraints on this search path's `events` only: with a
    // current `events` in one schema and a pre-stream-scoping one in another, each ends with the
    // stream key alone (by name, one schema's constraint used to hide or break the other's).
    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_unique_key_upgrade_scopes_events_by_search_path() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap();
        let legacy = format!("arc_old_key_{}", std::process::id());
        let current = format!("arc_new_key_{}", std::process::id());
        let mut stores = Vec::new();
        for schema in [&legacy, &current] {
            sqlx::query(AssertSqlSafe(format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE"
            )))
            .execute(store.pool())
            .await
            .unwrap();
            sqlx::query(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
                .execute(store.pool())
                .await
                .unwrap();
            let options = PgConnectOptions::from_str(&url)
                .unwrap()
                .options([("search_path", schema.as_str())]);
            let pool = PgPoolOptions::new()
                .max_connections(2)
                .connect_with(options)
                .await
                .unwrap();
            let schema_store = PostgresEventStore::with_pool(pool);
            schema_store.initialize_schema().await.unwrap();
            stores.push(schema_store);
        }
        for statement in [
            "ALTER TABLE events DROP CONSTRAINT events_aggregate_type_aggregate_id_sequence_key",
            "ALTER TABLE events ADD CONSTRAINT events_aggregate_id_sequence_key \
             UNIQUE (aggregate_id, sequence)",
        ] {
            sqlx::query(statement)
                .execute(stores[0].pool())
                .await
                .unwrap();
        }

        // The current schema first: it must not try to drop the legacy schema's key.
        stores[1].initialize_schema().await.unwrap();
        stores[0].initialize_schema().await.unwrap();
        for (schema, schema_store) in [&legacy, &current].into_iter().zip(&stores) {
            let keys: String = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint \
                 WHERE conrelid = '{schema}.events'::regclass AND contype = 'u'"
            )))
            .fetch_one(store.pool())
            .await
            .unwrap();
            assert_eq!(
                keys, "events_aggregate_type_aggregate_id_sequence_key,events_event_id_key",
                "{schema}"
            );
            schema_store.pool().close().await;
        }
        for schema in [&legacy, &current] {
            sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
                .execute(store.pool())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_payload_migration_scopes_same_named_tables_by_search_path() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap();
        let other_schema = format!("arc_jsonb_events_{}", std::process::id());
        sqlx::query(AssertSqlSafe(format!("CREATE SCHEMA {other_schema}")))
            .execute(store.pool())
            .await
            .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TABLE {other_schema}.events (payload JSONB NOT NULL)"
        )))
        .execute(store.pool())
        .await
        .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {other_schema}.events (payload) VALUES ('{{\"large\": 1000000000000000000}}'::jsonb)"
        )))
        .execute(store.pool())
        .await
        .unwrap();

        let search_path = format!("public,{other_schema}");
        let options = PgConnectOptions::from_str(&url).unwrap().options([
            ("search_path", search_path.as_str()),
            ("lock_timeout", "250ms"),
        ]);
        let target_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        let target_store = PostgresEventStore::with_pool(target_pool);
        target_store.initialize_schema().await.unwrap();
        target_store.initialize_schema().await.unwrap();

        let lock_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        let mut lock_tx = lock_pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE public.events IN ACCESS SHARE MODE")
            .execute(&mut *lock_tx)
            .await
            .unwrap();
        // Run the migration on its own, so this checks its guard rather than the
        // rest of the initializer.
        for _ in 0..2 {
            sqlx::raw_sql(EVENTS_PAYLOAD_JSON_MIGRATION)
                .execute(target_store.pool())
                .await
                .unwrap();
        }
        lock_tx.rollback().await.unwrap();

        let target_type: String = sqlx::query_scalar(
            "SELECT t.typname FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid WHERE a.attrelid = 'public.events'::regclass AND a.attname = 'payload' AND NOT a.attisdropped",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        let other_type: String = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT t.typname FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid WHERE a.attrelid = '{other_schema}.events'::regclass AND a.attname = 'payload' AND NOT a.attisdropped"
        )))
        .fetch_one(store.pool())
        .await
        .unwrap();
        let other_payload: serde_json::Value = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT payload FROM {other_schema}.events"
        )))
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(target_type, "json");
        assert_eq!(
            other_type, "jsonb",
            "migration must not alter a same-named table outside its search path target"
        );
        assert_eq!(
            other_payload,
            json!({"large": 1_000_000_000_000_000_000_u64})
        );

        target_store.pool().close().await;
        lock_pool.close().await;
        sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {other_schema} CASCADE")))
            .execute(store.pool())
            .await
            .unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_numeric_payload_mutation_changes_authoritative_event() {
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        let mut event = stamped_event(
            "Numeric",
            "numeric-tamper",
            1,
            "NumericEvent",
            serde_json::from_str(r#"{"value":1e18}"#).unwrap(),
        );
        event.timestamp = 1_700_000_000_000;
        store
            .append_to(
                "Numeric",
                "numeric-tamper",
                VersionCheck::New,
                vec![event.clone()],
            )
            .await
            .unwrap();
        sqlx::query(
            "UPDATE events SET payload = '{\"value\":1.0}' WHERE aggregate_id = 'numeric-tamper'",
        )
        .execute(store.pool())
        .await
        .unwrap();

        assert!(matches!(
            store.load_event("Numeric", "numeric-tamper", 1).await,
            Err(EventStoreError::Integrity { .. })
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_numeric_envelope_mismatch_rejects_without_projection_mutation() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let event = stamped_event(
            "Numeric",
            "numeric-envelope-tamper",
            1,
            "NumericCommanded",
            serde_json::from_str(r#"{"value":1e18}"#).unwrap(),
        );
        store
            .append_to(
                "Numeric",
                "numeric-envelope-tamper",
                VersionCheck::New,
                vec![event.clone()],
            )
            .await
            .unwrap();
        let applied = Arc::new(AtomicUsize::new(0));
        let mut engine = ProjectionEngine::new(Box::new(store));
        engine.register(Box::new(ApplyCounter(applied.clone())));
        let mut modified = event;
        modified.payload = serde_json::from_str(r#"{"value":1.0}"#).unwrap();

        let result = engine.process_external_delivery(&modified).await;
        assert!(matches!(
            result,
            Err(arc_core::projection::ExternalProjectionError::EventMismatch)
        ));
        assert_eq!(applied.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_same_id_is_isolated_by_aggregate_type() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        store
            .append_to(
                "Product",
                "shared-id",
                VersionCheck::New,
                vec![stamped_event(
                    "Product",
                    "shared-id",
                    1,
                    "ProductCreated",
                    json!({}),
                )],
            )
            .await
            .unwrap();
        store
            .append_to(
                "Order",
                "shared-id",
                VersionCheck::New,
                vec![stamped_event(
                    "Order",
                    "shared-id",
                    1,
                    "OrderPlaced",
                    json!({}),
                )],
            )
            .await
            .unwrap();

        assert_eq!(
            store.load_stream("Product", "shared-id").await.unwrap()[0].event_type,
            "ProductCreated"
        );
        assert_eq!(
            store.load_stream("Order", "shared-id").await.unwrap()[0].event_type,
            "OrderPlaced"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_integrity_append_persists_signatures() {
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        store
            .append(
                "signed-1",
                VersionCheck::New,
                vec![
                    stamped_event("User", "signed-1", 1, "Created", json!({})),
                    stamped_event("User", "signed-1", 2, "Updated", json!({})),
                ],
            )
            .await
            .unwrap();

        let rows = sqlx::query(
            "SELECT integrity_signature, integrity_key_id FROM events ORDER BY sequence",
        )
        .fetch_all(store.pool())
        .await
        .unwrap();

        assert_eq!(rows.len(), 2);
        for row in rows {
            let sig: String = row.get("integrity_signature");
            let kid: String = row.get("integrity_key_id");
            assert_eq!(sig.len(), 64);
            assert_eq!(kid, "test-key");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_integrity_load_rejects_tampered_payload() {
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        store
            .append(
                "tamper-1",
                VersionCheck::New,
                vec![stamped_event(
                    "User",
                    "tamper-1",
                    1,
                    "Created",
                    json!({"ok": true}),
                )],
            )
            .await
            .unwrap();

        sqlx::query(
            "UPDATE events SET payload = '{\"ok\": false}' WHERE aggregate_id = 'tamper-1'",
        )
        .execute(store.pool())
        .await
        .unwrap();

        let err = store.load("tamper-1").await.unwrap_err();
        assert!(matches!(err, EventStoreError::Integrity { .. }));
        assert!(matches!(
            store.load_event("User", "tamper-1", 1).await,
            Err(EventStoreError::Integrity { .. })
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_integrity_load_rejects_missing_signature() {
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        store
            .append(
                "missing-sig",
                VersionCheck::New,
                vec![stamped_event(
                    "User",
                    "missing-sig",
                    1,
                    "Created",
                    json!({}),
                )],
            )
            .await
            .unwrap();

        sqlx::query(
            "UPDATE events SET integrity_signature = NULL WHERE aggregate_id = 'missing-sig'",
        )
        .execute(store.pool())
        .await
        .unwrap();

        let err = store.load("missing-sig").await.unwrap_err();
        assert!(matches!(err, EventStoreError::Integrity { .. }));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_integrity_stream_all_verifies_per_aggregate() {
        let Some(store) = setup_integrity_test_store().await else {
            return;
        };
        store
            .append(
                "a",
                VersionCheck::New,
                vec![stamped_event("U", "a", 1, "X", json!({}))],
            )
            .await
            .unwrap();
        store
            .append(
                "b",
                VersionCheck::New,
                vec![stamped_event("U", "b", 1, "X", json!({}))],
            )
            .await
            .unwrap();
        store
            .append(
                "a",
                VersionCheck::Expected(1),
                vec![stamped_event("U", "a", 2, "Y", json!({}))],
            )
            .await
            .unwrap();

        let loaded = store.stream_all(0).await.unwrap();
        assert_eq!(loaded.len(), 3);
    }

    // ---- Write guard -------------------------------------------------------

    const GUARD_SCRATCH: &str = "arc_write_guard_scratch";

    struct CountingGuard(Arc<AtomicUsize>);

    #[async_trait]
    impl WriteGuard for CountingGuard {
        async fn check(&self, _conn: &mut sqlx::PgConnection) -> EventStoreResult<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// Refuses while `refuse` is set; counts every invocation.
    struct SwitchGuard {
        refuse: std::sync::atomic::AtomicBool,
        calls: AtomicUsize,
    }

    impl SwitchGuard {
        fn new(refuse: bool) -> Arc<Self> {
            Arc::new(Self {
                refuse: std::sync::atomic::AtomicBool::new(refuse),
                calls: AtomicUsize::new(0),
            })
        }
    }

    #[async_trait]
    impl WriteGuard for SwitchGuard {
        async fn check(&self, _conn: &mut sqlx::PgConnection) -> EventStoreResult<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.refuse.load(Ordering::SeqCst) {
                Err(EventStoreError::other("guard refused"))
            } else {
                Ok(())
            }
        }
    }

    /// Records the guard's transaction id and optionally writes a marker row.
    struct TxidGuard {
        txids: std::sync::Mutex<Vec<i64>>,
        insert_marker: bool,
    }

    #[async_trait]
    impl WriteGuard for TxidGuard {
        async fn check(&self, conn: &mut sqlx::PgConnection) -> EventStoreResult<()> {
            let txid: i64 = sqlx::query_scalar("SELECT txid_current()")
                .fetch_one(&mut *conn)
                .await
                .map_err(sqlx_error)?;
            self.txids.lock().unwrap().push(txid);
            if self.insert_marker {
                sqlx::query(AssertSqlSafe(format!(
                    "INSERT INTO {GUARD_SCRATCH} (id, epoch) VALUES (99, 0)"
                )))
                .execute(&mut *conn)
                .await
                .map_err(sqlx_error)?;
            }
            Ok(())
        }
    }

    /// Share-locks the scratch row, signals, then waits to be released.
    struct LockingGuard {
        locked: tokio::sync::mpsc::UnboundedSender<()>,
        release: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<()>>,
    }

    #[async_trait]
    impl WriteGuard for LockingGuard {
        async fn check(&self, conn: &mut sqlx::PgConnection) -> EventStoreResult<()> {
            sqlx::query(AssertSqlSafe(format!(
                "SELECT epoch FROM {GUARD_SCRATCH} WHERE id = 1 FOR SHARE"
            )))
            .fetch_one(&mut *conn)
            .await
            .map_err(sqlx_error)?;
            self.locked.send(()).unwrap();
            self.release.lock().await.recv().await;
            Ok(())
        }
    }

    fn assert_guard_refused(result: EventStoreResult<()>) {
        match result {
            Err(EventStoreError::Other { message }) => assert_eq!(message, "guard refused"),
            other => panic!("expected the guard's own error, got {other:?}"),
        }
    }

    fn lazy_pool() -> PgPool {
        PgPoolOptions::new()
            .connect_lazy("postgres://arc:arc@127.0.0.1:1/arc_unreachable")
            .unwrap()
    }

    async fn create_guard_scratch(pool: &PgPool) {
        sqlx::raw_sql(AssertSqlSafe(format!(
            "DROP TABLE IF EXISTS {GUARD_SCRATCH};
             CREATE TABLE {GUARD_SCRATCH} (id INT PRIMARY KEY, epoch BIGINT NOT NULL);
             INSERT INTO {GUARD_SCRATCH} (id, epoch) VALUES (1, 1);"
        )))
        .execute(pool)
        .await
        .unwrap();
    }

    async fn drop_guard_scratch(pool: &PgPool) {
        sqlx::raw_sql(AssertSqlSafe(format!(
            "DROP TABLE IF EXISTS {GUARD_SCRATCH}"
        )))
        .execute(pool)
        .await
        .unwrap();
    }

    async fn count_rows(pool: &PgPool, table: &str) -> i64 {
        sqlx::query_scalar(AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_durable_appends_write_no_publication_rows_and_acks_are_batched() {
        let Some(base) = setup_test_store().await else {
            return;
        };
        let writes = Arc::new(AtomicUsize::new(0));
        let store = base
            .clone()
            .with_write_guard(Arc::new(CountingGuard(writes.clone())))
            .with_ack_flush_interval(std::time::Duration::from_secs(3600));
        let first = stamped_event("User", "batch", 1, "Created", json!({}));
        store
            .append_to_with_publication("User", "batch", VersionCheck::New, vec![first.clone()])
            .await
            .unwrap();
        // The append seeded the cursor in its own transaction.
        assert_eq!(writes.load(Ordering::SeqCst), 1);
        let cursor = || async {
            sqlx::query_scalar::<_, i64>("SELECT last_event_id FROM event_publication_cursors")
                .fetch_one(base.pool())
                .await
                .unwrap()
        };
        assert_eq!(cursor().await, 0);

        let mut ids = vec![first.event_id];
        for sequence in 2..=6 {
            let event = stamped_event("User", "batch", sequence, "Changed", json!({}));
            ids.push(event.event_id);
            store
                .append_to_with_publication(
                    "User",
                    "batch",
                    VersionCheck::Expected(sequence - 1),
                    vec![event],
                )
                .await
                .unwrap();
            store
                .acknowledge_publication(*ids.last().unwrap())
                .await
                .unwrap();
        }
        store.acknowledge_publication(first.event_id).await.unwrap();
        // One write transaction per append, nothing else; no publication rows yet.
        assert_eq!(writes.load(Ordering::SeqCst), 6);
        assert_eq!(count_rows(base.pool(), "event_publication_acks").await, 0);
        assert_eq!(count_rows(base.pool(), "event_publications").await, 0);
        assert_eq!(cursor().await, 0);

        // One flush persists all six and moves the cursor past them: two write
        // transactions (the acknowledgements, then the cursor move).
        store.flush_publication_cursor().await.unwrap();
        assert_eq!(writes.load(Ordering::SeqCst), 8);
        assert_eq!(cursor().await, 6);
        assert_eq!(count_rows(base.pool(), "event_publication_acks").await, 0);
        assert!(store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_crash_after_first_commit_still_relays_from_another_process() {
        use arc_core::publication::relay_pending_publications;
        let Some(a) = setup_test_store().await else {
            return;
        };
        let event =
            stamped_event("Order", "o1", 1, "Placed", json!({})).with_stored_timestamp_precision();
        a.append_to_with_publication("Order", "o1", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        // The process dies right after the commit: no flush, no publication.
        a.pool().close().await;
        drop(a);
        let b = PostgresEventStore::new(&env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap())
            .await
            .unwrap()
            .with_publication_grace(std::time::Duration::ZERO);
        let bus = PublicationBus::default();
        assert_eq!(
            relay_pending_publications(&b, &bus, "Order", 10)
                .await
                .unwrap(),
            1
        );
        assert_eq!(*bus.delivered.lock().unwrap(), vec![event]);
        b.pool().close().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_seeds_from_two_processes_keep_the_lowest_cursor() {
        let Some(a) = setup_test_store().await else {
            return;
        };
        let b = PostgresEventStore::new(&env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap())
            .await
            .unwrap()
            .with_publication_grace(std::time::Duration::ZERO);
        // B's first durable append (higher id) commits after A's; the cursor stays below A's.
        a.append_to_with_publication(
            "Order",
            "o1",
            VersionCheck::New,
            vec![stamped_event("Order", "o1", 1, "Placed", json!({}))],
        )
        .await
        .unwrap();
        b.append_to_with_publication(
            "Order",
            "o2",
            VersionCheck::New,
            vec![stamped_event("Order", "o2", 1, "Placed", json!({}))],
        )
        .await
        .unwrap();
        let cursor: i64 = sqlx::query_scalar("SELECT last_event_id FROM event_publication_cursors")
            .fetch_one(a.pool())
            .await
            .unwrap();
        assert_eq!(cursor, 0);
        assert_eq!(b.pending_publications("Order", 10).await.unwrap().len(), 2);
        b.pool().close().await;
    }

    /// A connection that is dead without an error: the first write never gets an answer.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_flush_without_an_answer_gives_its_turn_back() {
        struct HangsOnce(std::sync::atomic::AtomicBool);
        #[async_trait]
        impl WriteGuard for HangsOnce {
            async fn check(&self, _: &mut sqlx::PgConnection) -> EventStoreResult<()> {
                if self.0.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    std::future::pending::<()>().await;
                }
                Ok(())
            }
        }
        let Some(base) = setup_test_store().await else {
            return;
        };
        let event = stamped_event("User", "dead", 1, "Created", json!({}));
        base.append_to_with_publication("User", "dead", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        let mut store = base
            .with_write_guard(Arc::new(HangsOnce(true.into())))
            .with_ack_flush_interval(Duration::from_secs(3600));
        store.flush_limit = Duration::from_millis(300);
        store.acknowledge_publication(event.event_id).await.unwrap();

        let (first, second) = tokio::join!(
            store.flush_publication_cursor(),
            store.flush_publication_cursor()
        );
        let error = first.unwrap_err().to_string();
        assert!(error.contains("no answer within 300ms"), "{error}");
        second.unwrap();
        assert!(!store.publication.has_unpersisted());
        assert!(store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .is_empty());
    }

    /// The last flush of a server can skip a cursor. A background flush that waited for its turn
    /// must not move it later, when the server has reported that it writes no more.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_background_flush_writes_nothing_after_the_last_one() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let store = store.with_ack_flush_interval(Duration::from_secs(3600));
        let event = stamped_event("User", "last", 1, "Created", json!({}));
        store
            .append_to_with_publication("User", "last", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        store.acknowledge_publication(event.event_id).await.unwrap();
        let before = store.stored_cursor("User").await.unwrap();
        let mut vacuum = store.pool().begin().await.unwrap();
        sqlx::query("LOCK TABLE events IN SHARE UPDATE EXCLUSIVE MODE")
            .execute(&mut *vacuum)
            .await
            .unwrap();
        store.flush_publication_cursor().await.unwrap();
        vacuum.rollback().await.unwrap();

        store.flush_in_background().await.unwrap();
        assert_eq!(store.stored_cursor("User").await.unwrap(), before);
        // The relay does move it.
        store.pending_publications("User", 10).await.unwrap();
        assert!(store.stored_cursor("User").await.unwrap() > before);
    }

    /// A copy that is no longer the writer cannot store its acknowledgements: it stops relaying
    /// instead of publishing the same events in every pass.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_refused_flush_pauses_the_relay() {
        struct Fence(std::sync::atomic::AtomicBool);
        #[async_trait]
        impl WriteGuard for Fence {
            async fn check(&self, _: &mut sqlx::PgConnection) -> EventStoreResult<()> {
                if self.0.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(EventStoreError::WritesRefused);
                }
                Ok(())
            }
        }
        struct Published(Mutex<Vec<String>>);
        #[async_trait]
        impl arc_core::event_bus::EventBus for Published {
            async fn publish(&self, events: Vec<Event>) -> arc_core::event_bus::EventBusResult<()> {
                let ids = events.into_iter().map(|event| event.aggregate_id);
                self.0.lock().unwrap().extend(ids);
                Ok(())
            }
            async fn subscribe(
                &mut self,
                _: Box<dyn arc_core::event_bus::EventHandler>,
            ) -> arc_core::event_bus::EventBusResult<()> {
                Ok(())
            }
        }
        let Some(base) = setup_test_store().await else {
            return;
        };
        for id in ["p1", "p2", "p3"] {
            let event = stamped_event("User", id, 1, "Created", json!({}));
            base.append_to_with_publication("User", id, VersionCheck::New, vec![event])
                .await
                .unwrap();
        }
        let fence = Arc::new(Fence(true.into()));
        let store = base
            .with_write_guard(fence.clone())
            .with_ack_flush_interval(Duration::from_secs(3600));
        let bus = Published(Mutex::default());
        let relay = || arc_core::publication::relay_pending_publications(&store, &bus, "User", 2);
        // The first pass has nothing to store yet, so it does not know.
        assert_eq!(relay().await.unwrap(), 2);
        assert_eq!(relay().await.unwrap(), 0);
        assert_eq!(relay().await.unwrap(), 0);
        fence.0.store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(relay().await.unwrap(), 1);
        assert_eq!(*bus.0.lock().unwrap(), ["p1", "p2", "p3"]);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_flush_persists_acks_under_a_held_lock_and_moves_the_cursor_later() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let event = stamped_event("User", "lock", 1, "Created", json!({}));
        store
            .append_to_with_publication("User", "lock", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        let store = store.with_ack_flush_interval(std::time::Duration::from_secs(3600));
        store.acknowledge_publication(event.event_id).await.unwrap();
        let cursor_before = store.stored_cursor("User").await.unwrap();

        // What autovacuum or CREATE INDEX CONCURRENTLY holds: it conflicts with the flush's
        // lock, not with appends.
        let mut vacuum = store.pool().begin().await.unwrap();
        sqlx::query("LOCK TABLE events IN SHARE UPDATE EXCLUSIVE MODE")
            .execute(&mut *vacuum)
            .await
            .unwrap();
        let started = std::time::Instant::now();
        // The acknowledgement is persisted without the lock; only the cursor move is skipped.
        store.flush_publication_cursor().await.unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert!(!store.publication.has_unpersisted());
        assert_eq!(count_rows(store.pool(), "event_publication_acks").await, 1);
        assert_eq!(store.stored_cursor("User").await.unwrap(), cursor_before);
        // Appends are not blocked meanwhile.
        store
            .append_to(
                "User",
                "other",
                VersionCheck::New,
                vec![stamped_event("User", "other", 1, "Created", json!({}))],
            )
            .await
            .unwrap();
        vacuum.rollback().await.unwrap();

        // The next flush moves the skipped cursor and prunes the acknowledgement it passed.
        store.flush_publication_cursor().await.unwrap();
        assert!(store.stored_cursor("User").await.unwrap() > cursor_before);
        assert_eq!(count_rows(store.pool(), "event_publication_acks").await, 0);
        let pending = store.pending_publications("User", 10).await.unwrap();
        assert_eq!(
            pending.len(),
            1,
            "only the non-durable append after the cursor"
        );
        assert_eq!(pending[0].aggregate_id, "other");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_repeatable_read_default_does_not_move_the_cursor_past_an_uncommitted_append()
    {
        let Some(base) = setup_test_store().await else {
            return;
        };
        // Every transaction of this store's connections defaults to REPEATABLE READ, as a
        // database or role setting can make it.
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap();
        let pool = PgPoolOptions::new()
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query("SET default_transaction_isolation = 'repeatable read'")
                        .execute(conn)
                        .await
                        .map(drop)
                })
            })
            .connect(&url)
            .await
            .unwrap();
        let store = PostgresEventStore::with_pool(pool)
            .with_publication_grace(std::time::Duration::ZERO)
            .with_ack_flush_interval(std::time::Duration::from_secs(3600));

        let first = stamped_event("User", "first", 1, "Created", json!({}));
        store
            .append_to_with_publication("User", "first", VersionCheck::New, vec![first.clone()])
            .await
            .unwrap();
        store.acknowledge_publication(first.event_id).await.unwrap();

        // An append that has its id but has not committed yet.
        let held_pool = separate_pool().await;
        let mut held = held_pool.begin().await.unwrap();
        let held_id: i64 = sqlx::query_scalar(
            "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, \
             payload, \"timestamp\", actor_id, actor_session_id, source_ip, user_agent, \
             timestamp_utc_us, causation_id, correlation_id) \
             SELECT $1, aggregate_type, 'held', 1, event_type, payload, \"timestamp\", \
             actor_id, actor_session_id, source_ip, user_agent, timestamp_utc_us, causation_id, \
             correlation_id FROM events WHERE event_id = $2 RETURNING id",
        )
        .bind(Uuid::new_v4().to_string())
        .bind(first.event_id.to_string())
        .fetch_one(&mut *held)
        .await
        .unwrap();

        let later = stamped_event("User", "later", 1, "Created", json!({}));
        store
            .append_to_with_publication("User", "later", VersionCheck::New, vec![later.clone()])
            .await
            .unwrap();
        store.acknowledge_publication(later.event_id).await.unwrap();

        // The flush waits for the held append's lock; commit it while the flush waits.
        let flusher = store.clone();
        let flush = tokio::spawn(async move { flusher.flush_publication_cursor().await });
        let watcher = separate_pool().await;
        let started = std::time::Instant::now();
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' \
                 AND query LIKE 'LOCK TABLE events%')",
            )
            .fetch_one(&watcher)
            .await
            .unwrap();
            if waiting {
                break;
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(5),
                "the flush never waited for the lock"
            );
        }
        held.commit().await.unwrap();
        flush.await.unwrap().unwrap();
        // Also when that move timed out instead, the next one runs with the append visible.
        store.flush_publication_cursor().await.unwrap();

        let cursor = base.stored_cursor("User").await.unwrap().unwrap();
        assert!(
            cursor < held_id,
            "cursor {cursor} passed the uncommitted event {held_id}"
        );
        assert_eq!(
            cursor,
            held_id - 1,
            "the cursor moved over the acknowledged first event"
        );
        let pending = store.pending_publications("User", 10).await.unwrap();
        assert_eq!(
            pending
                .iter()
                .map(|e| e.aggregate_id.as_str())
                .collect::<Vec<_>>(),
            vec!["held"]
        );
        watcher.close().await;
        held_pool.close().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_relay_does_not_republish_acknowledged_events_while_events_is_locked() {
        use arc_core::publication::relay_pending_publications;
        let Some(store) = setup_test_store().await else {
            return;
        };
        // Zero grace window (setup_test_store), and no background flush in the test's time.
        let store = store.with_ack_flush_interval(std::time::Duration::from_secs(3600));
        let event = stamped_event("User", "acked", 1, "Created", json!({}));
        store
            .append_to_with_publication("User", "acked", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();

        let mut vacuum = store.pool().begin().await.unwrap();
        sqlx::query("LOCK TABLE events IN SHARE UPDATE EXCLUSIVE MODE")
            .execute(&mut *vacuum)
            .await
            .unwrap();
        store.acknowledge_publication(event.event_id).await.unwrap();
        let bus = PublicationBus::default();
        for _ in 0..2 {
            assert_eq!(
                relay_pending_publications(&store, &bus, "User", 10)
                    .await
                    .unwrap(),
                0
            );
        }
        assert!(bus.delivered.lock().unwrap().is_empty());
        let acked: Vec<i64> = sqlx::query_scalar("SELECT id FROM event_publication_acks")
            .fetch_all(store.pool())
            .await
            .unwrap();
        let id: i64 = sqlx::query_scalar("SELECT id FROM events WHERE event_id = $1")
            .bind(event.event_id.to_string())
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(acked, vec![id]);
        vacuum.rollback().await.unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_relay_still_reads_pending_events_while_the_flush_lock_times_out() {
        use arc_core::publication::relay_pending_publications;
        let Some(store) = setup_test_store().await else {
            return;
        };
        let store = store.with_ack_flush_interval(std::time::Duration::from_secs(3600));
        let delivered = stamped_event("User", "held", 1, "Created", json!({}));
        let waiting = stamped_event("User", "held", 2, "Changed", json!({}))
            .with_stored_timestamp_precision();
        store
            .append_to_with_publication("User", "held", VersionCheck::New, vec![delivered.clone()])
            .await
            .unwrap();
        store
            .append_to_with_publication(
                "User",
                "held",
                VersionCheck::Expected(1),
                vec![waiting.clone()],
            )
            .await
            .unwrap();
        store
            .acknowledge_publication(delivered.event_id)
            .await
            .unwrap();

        let mut vacuum = store.pool().begin().await.unwrap();
        sqlx::query("LOCK TABLE events IN SHARE UPDATE EXCLUSIVE MODE")
            .execute(&mut *vacuum)
            .await
            .unwrap();
        // The cursor move inside pending_publications times out; the acknowledgement is
        // persisted anyway, so the relay goes on from the stored cursor with only the
        // unacknowledged event.
        let bus = PublicationBus::default();
        assert_eq!(
            relay_pending_publications(&store, &bus, "User", 10)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            bus.delivered.lock().unwrap().as_slice(),
            std::slice::from_ref(&waiting)
        );
        vacuum.rollback().await.unwrap();
        store.flush_publication_cursor().await.unwrap();
        assert!(store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_schema_rebuilds_an_invalid_publication_index() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        // What an interrupted CREATE INDEX CONCURRENTLY leaves behind.
        sqlx::query(
            "UPDATE pg_index SET indisvalid = false \
             WHERE indexrelid = to_regclass('idx_events_type_id')",
        )
        .execute(store.pool())
        .await
        .unwrap();
        // Two replicas starting at once take turns.
        let other = store.clone();
        let (a, b) = tokio::join!(store.initialize_schema(), other.initialize_schema());
        a.unwrap();
        b.unwrap();
        let valid: bool = sqlx::query_scalar(
            "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('idx_events_type_id')",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert!(valid);
    }

    /// A pool of its own, so no connection of the store's pool can answer for it.
    async fn separate_pool() -> PgPool {
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap();
        PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap()
    }

    async fn publication_index_is_valid(pool: &PgPool) -> bool {
        sqlx::query_scalar::<_, bool>(PUBLICATION_INDEX_VALID)
            .fetch_optional(pool)
            .await
            .unwrap()
            .unwrap_or(false)
    }

    /// Every table exists while the concurrent index build still runs, so a process starting
    /// meanwhile lacks only `idx_events_type_id`.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_every_table_exists_before_the_concurrent_index_build() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        sqlx::query("DROP INDEX IF EXISTS idx_events_type_id")
            .execute(store.pool())
            .await
            .unwrap();
        sqlx::query("DROP TABLE snapshots")
            .execute(store.pool())
            .await
            .unwrap();
        // An open snapshot, taking no lock on `events`: CREATE INDEX CONCURRENTLY waits for
        // it, and nothing before the build does.
        let other = separate_pool().await;
        let mut blocker = other.begin().await.unwrap();
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *blocker)
            .await
            .unwrap();
        sqlx::query("SELECT 1")
            .execute(&mut *blocker)
            .await
            .unwrap();

        let setup = tokio::spawn({
            let store = store.clone();
            async move { store.initialize_schema().await }
        });
        let watcher = separate_pool().await;
        let started = std::time::Instant::now();
        loop {
            let building: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_progress_create_index \
                 WHERE datname = current_database() AND command = 'CREATE INDEX CONCURRENTLY'",
            )
            .fetch_one(&watcher)
            .await
            .unwrap();
            if building > 0 {
                break;
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(20),
                "the concurrent build did not start"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let missing: Vec<String> = sqlx::query_scalar(
            "SELECT t FROM unnest(ARRAY['events', 'snapshots', 'event_publications', \
             'event_publication_cursors', 'event_publication_acks']) AS t \
             WHERE to_regclass(t) IS NULL",
        )
        .fetch_all(&watcher)
        .await
        .unwrap();
        blocker.rollback().await.unwrap();
        other.close().await;
        tokio::time::timeout(std::time::Duration::from_secs(30), setup)
            .await
            .expect("setup finishes once the snapshot closes")
            .unwrap()
            .unwrap();
        watcher.close().await;
        assert!(missing.is_empty(), "missing during the build: {missing:?}");
        assert!(publication_index_is_valid(store.pool()).await);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_a_cancelled_index_build_does_not_keep_the_advisory_lock() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        sqlx::query("DROP INDEX IF EXISTS idx_events_type_id")
            .execute(store.pool())
            .await
            .unwrap();
        // Blocks CREATE INDEX CONCURRENTLY, so the build is cut off holding the lock.
        let mut blocker = store.pool().begin().await.unwrap();
        sqlx::query("LOCK TABLE events IN SHARE UPDATE EXCLUSIVE MODE")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let cancelled = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            store.initialize_schema(),
        )
        .await;
        assert!(cancelled.is_err(), "the build waited for the blocker");
        blocker.rollback().await.unwrap();

        let other = separate_pool().await;
        let started = std::time::Instant::now();
        loop {
            let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
                .bind(EVENTS_SCHEMA_LOCK)
                .fetch_one(&other)
                .await
                .unwrap();
            if locked {
                sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(EVENTS_SCHEMA_LOCK)
                    .execute(&other)
                    .await
                    .unwrap();
                break;
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "the cancelled build still holds the advisory lock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        other.close().await;
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            store.initialize_schema(),
        )
        .await
        .expect("initialize_schema does not wait for a lock nobody holds")
        .unwrap();
        assert!(publication_index_is_valid(store.pool()).await);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_concurrent_initializers_rebuilding_the_index_do_not_deadlock() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        // One initializer rebuilds the index concurrently while the others run their DDL: the
        // build waits for their transactions and their DDL for its lock unless they take turns.
        for _ in 0..5 {
            sqlx::query(
                "UPDATE pg_index SET indisvalid = false \
                 WHERE indexrelid = to_regclass('idx_events_type_id')",
            )
            .execute(store.pool())
            .await
            .unwrap();
            let (a, b, c) = tokio::join!(
                store.initialize_schema(),
                store.initialize_schema(),
                store.initialize_schema()
            );
            a.unwrap();
            b.unwrap();
            c.unwrap();
            assert!(publication_index_is_valid(store.pool()).await);
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_a_missing_cursor_row_is_reseeded_by_the_next_append() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        store
            .append_to_with_publication(
                "User",
                "reset",
                VersionCheck::New,
                vec![stamped_event("User", "reset", 1, "Created", json!({}))],
            )
            .await
            .unwrap();
        // A database reset under the running process.
        sqlx::query("DELETE FROM event_publication_cursors")
            .execute(store.pool())
            .await
            .unwrap();
        assert!(store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .is_empty());
        let next = stamped_event("User", "reset", 2, "Changed", json!({}))
            .with_stored_timestamp_precision();
        store
            .append_to_with_publication(
                "User",
                "reset",
                VersionCheck::Expected(1),
                vec![next.clone()],
            )
            .await
            .unwrap();
        assert_eq!(
            store.pending_publications("User", 10).await.unwrap(),
            vec![next]
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_failed_background_flush_is_retried() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let event = stamped_event("User", "retry", 1, "Created", json!({}));
        store
            .append_to_with_publication("User", "retry", VersionCheck::New, vec![event.clone()])
            .await
            .unwrap();
        // A refused write (a fenced node, the database down) fails the background flush.
        let guard = SwitchGuard::new(true);
        let store = store
            .with_write_guard(guard.clone())
            .with_ack_flush_interval(std::time::Duration::from_millis(20));
        store.acknowledge_publication(event.event_id).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(store.publication.has_unpersisted(), "flushes fail");
        assert!(guard.calls.load(Ordering::SeqCst) >= 2, "and are retried");
        guard.refuse.store(false, Ordering::SeqCst);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while store.publication.has_unpersisted() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a later tick persists the acknowledgement");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_processes_sharing_a_database_keep_one_cursor() {
        use arc_core::publication::relay_pending_publications;
        let Some(a) = setup_test_store().await else {
            return;
        };
        // A second process: its own pool and in-memory ledger.
        let b = PostgresEventStore::new(&env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap())
            .await
            .unwrap()
            .with_publication_grace(std::time::Duration::ZERO);
        let first =
            stamped_event("User", "a", 1, "Created", json!({})).with_stored_timestamp_precision();
        let second =
            stamped_event("User", "b", 1, "Created", json!({})).with_stored_timestamp_precision();
        let third =
            stamped_event("User", "a", 2, "Changed", json!({})).with_stored_timestamp_precision();
        a.append_to_with_publication("User", "a", VersionCheck::New, vec![first.clone()])
            .await
            .unwrap();
        b.append_to_with_publication("User", "b", VersionCheck::New, vec![second.clone()])
            .await
            .unwrap();
        a.append_to_with_publication("User", "a", VersionCheck::Expected(1), vec![third.clone()])
            .await
            .unwrap();

        // A delivers its own events; B's (B "crashed") stays pending.
        a.acknowledge_publications(&[first.event_id, third.event_id])
            .await
            .unwrap();
        a.flush_publication_cursor().await.unwrap();
        assert_eq!(
            a.pending_publications("User", 10).await.unwrap(),
            vec![second.clone()]
        );
        let bus = PublicationBus::default();
        assert_eq!(
            relay_pending_publications(&a, &bus, "User", 10)
                .await
                .unwrap(),
            1
        );
        assert_eq!(*bus.delivered.lock().unwrap(), vec![second]);
        a.flush_publication_cursor().await.unwrap();
        assert!(b.pending_publications("User", 10).await.unwrap().is_empty());
        let cursor: i64 = sqlx::query_scalar("SELECT last_event_id FROM event_publication_cursors")
            .fetch_one(a.pool())
            .await
            .unwrap();
        assert_eq!(cursor, 3);
        b.pool().close().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_schema_converts_retired_markers() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let delivered = stamped_event("User", "m", 1, "Created", json!({}));
        let pending =
            stamped_event("User", "m", 2, "Changed", json!({})).with_stored_timestamp_precision();
        store
            .append_to("User", "m", VersionCheck::New, vec![delivered])
            .await
            .unwrap();
        store
            .append_to(
                "User",
                "m",
                VersionCheck::Expected(1),
                vec![pending.clone()],
            )
            .await
            .unwrap();
        // A database written by the marker-based store: one marker still pending.
        sqlx::query("INSERT INTO event_publications (event_id) VALUES ($1)")
            .bind(pending.event_id.to_string())
            .execute(store.pool())
            .await
            .unwrap();
        store.initialize_schema().await.unwrap();
        assert_eq!(count_rows(store.pool(), "event_publications").await, 0);
        assert_eq!(
            store.pending_publications("User", 10).await.unwrap(),
            vec![pending]
        );
        store.initialize_schema().await.unwrap();
        assert_eq!(
            count_rows(store.pool(), "event_publication_cursors").await,
            1
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_schema_conversion_lowers_a_cursor_above_a_marker() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        // Events ids 1 to 4; a cursor at 3 written by a new node; a marker on event 2 written
        // by an old node of a rolling upgrade.
        for n in 1..=4 {
            let id = format!("u{n}");
            store
                .append_to(
                    "User",
                    &id,
                    VersionCheck::New,
                    vec![stamped_event("User", &id, 1, "Created", json!({}))],
                )
                .await
                .unwrap();
        }
        sqlx::query("INSERT INTO event_publication_cursors VALUES ('User', 3)")
            .execute(store.pool())
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO event_publications (event_id) SELECT event_id FROM events WHERE id = 2",
        )
        .execute(store.pool())
        .await
        .unwrap();

        let state = async || {
            let cursor: i64 = sqlx::query_scalar(
                "SELECT last_event_id FROM event_publication_cursors \
                 WHERE aggregate_type = 'User'",
            )
            .fetch_one(store.pool())
            .await
            .unwrap();
            let acks: Vec<i64> =
                sqlx::query_scalar("SELECT id FROM event_publication_acks ORDER BY id")
                    .fetch_all(store.pool())
                    .await
                    .unwrap();
            let markers = count_rows(store.pool(), "event_publications").await;
            (cursor, acks, markers)
        };
        store.initialize_schema().await.unwrap();
        assert_eq!(state().await, (1, vec![3], 0));
        let pending: Vec<String> = store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .into_iter()
            .map(|event| event.aggregate_id)
            .collect();
        assert_eq!(pending, ["u2", "u4"]);

        let before = state().await;
        store.initialize_schema().await.unwrap();
        assert_eq!(state().await, before);
    }

    #[tokio::test]
    async fn write_guard_builder_composes_after_constructors_and_clone_shares_guard() {
        let plain = PostgresEventStore::with_pool(lazy_pool());
        assert!(plain.write_guard.is_none());

        let first: Arc<dyn WriteGuard> = Arc::new(CountingGuard(Arc::new(AtomicUsize::new(0))));
        let second: Arc<dyn WriteGuard> = Arc::new(CountingGuard(Arc::new(AtomicUsize::new(0))));

        let store = plain.with_write_guard(first.clone());
        assert!(Arc::ptr_eq(store.write_guard.as_ref().unwrap(), &first));
        assert!(store.integrity.is_none());
        let cloned = store.clone();
        assert!(Arc::ptr_eq(cloned.write_guard.as_ref().unwrap(), &first));

        // A second call replaces the guard.
        let replaced = store.with_write_guard(second.clone());
        assert!(Arc::ptr_eq(replaced.write_guard.as_ref().unwrap(), &second));

        let signed =
            PostgresEventStore::with_pool_and_integrity_key(lazy_pool(), integrity_key(), "k")
                .unwrap();
        assert!(signed.write_guard.is_none());
        let signed = signed.with_write_guard(first.clone());
        assert!(signed.integrity.is_some());
        assert!(Arc::ptr_eq(signed.write_guard.as_ref().unwrap(), &first));
    }

    #[tokio::test]
    async fn write_guard_not_invoked_for_empty_batch_or_invalid_audit() {
        let count = Arc::new(AtomicUsize::new(0));
        let store = PostgresEventStore::with_pool(lazy_pool())
            .with_write_guard(Arc::new(CountingGuard(count.clone())));

        store
            .append("empty", VersionCheck::New, Vec::new())
            .await
            .unwrap();
        store
            .append_to("User", "empty", VersionCheck::New, Vec::new())
            .await
            .unwrap();
        store
            .append_to_with_publication("User", "empty", VersionCheck::New, Vec::new())
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 0);

        // Built without with_audit: audit stays pending and is rejected before
        // any transaction (the lazy pool is unreachable).
        let unaudited = Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "bad",
            sequence: 1,
            event_type: "Created",
            payload: json!({}),
        });
        let err = store
            .append("bad", VersionCheck::New, vec![unaudited])
            .await
            .unwrap_err();
        assert!(matches!(err, EventStoreError::InvalidAudit { .. }));
        assert_eq!(count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_write_guard_runs_once_per_write_and_never_for_reads() {
        let Some(base) = setup_test_store().await else {
            return;
        };
        let count = Arc::new(AtomicUsize::new(0));
        let store = base
            .clone()
            .with_write_guard(Arc::new(CountingGuard(count.clone())))
            .with_ack_flush_interval(std::time::Duration::from_secs(3600));

        store
            .append(
                "g1",
                VersionCheck::New,
                vec![
                    stamped_event("User", "g1", 1, "Created", json!({})),
                    stamped_event("User", "g1", 2, "Renamed", json!({})),
                ],
            )
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 1);

        let published = stamped_event("User", "g1", 3, "Published", json!({}));
        store
            .append_to_with_publication(
                "User",
                "g1",
                VersionCheck::Expected(2),
                vec![published.clone()],
            )
            .await
            .unwrap();
        // The type's first durable append in this process seeds its cursor inside the same
        // transaction; no other publication write and no extra transaction.
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert_eq!(count_rows(base.pool(), "event_publications").await, 0);
        assert_eq!(
            count_rows(base.pool(), "event_publication_cursors").await,
            1
        );

        // Acknowledging is buffered; the flush writes, in two transactions (the
        // acknowledgements, then the cursor move).
        store
            .acknowledge_publication(published.event_id)
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 2);
        store.flush_publication_cursor().await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 4);

        store
            .save_snapshot(&Snapshot::new("g1", "User", 3, json!({"n": 3})))
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 5);

        // Everything persisted.
        assert_eq!(count_rows(base.pool(), "events").await, 3);
        assert_eq!(count_rows(base.pool(), "event_publication_acks").await, 0);
        assert_eq!(count_rows(base.pool(), "snapshots").await, 1);

        // Reads never invoke the guard.
        assert_eq!(store.load("g1").await.unwrap().len(), 3);
        assert_eq!(store.load_stream("User", "g1").await.unwrap().len(), 3);
        assert!(store.load_event("User", "g1", 2).await.unwrap().is_some());
        assert_eq!(store.load_from("g1", 2).await.unwrap().len(), 2);
        assert_eq!(
            store.load_stream_from("User", "g1", 3).await.unwrap().len(),
            1
        );
        assert_eq!(store.stream_all(0).await.unwrap().len(), 3);
        assert_eq!(store.get_version("g1").await.unwrap(), 3);
        assert_eq!(store.get_stream_version("User", "g1").await.unwrap(), 3);
        assert!(store
            .pending_publications("User", 10)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(store.load_snapshot("g1").await.unwrap().unwrap().version, 3);
        assert_eq!(
            store
                .load_snapshot_for("User", "g1")
                .await
                .unwrap()
                .unwrap()
                .version,
            3
        );
        assert_eq!(count.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_write_guard_rejection_persists_nothing_and_returns_guard_error() {
        let Some(base) = setup_test_store().await else {
            return;
        };
        let pool = base.pool().clone();

        // Seed through an unguarded store on the same pool.
        let seeded = stamped_event("User", "r1", 1, "Created", json!({}));
        base.append_to_with_publication("User", "r1", VersionCheck::New, vec![seeded.clone()])
            .await
            .unwrap();
        base.save_snapshot(&Snapshot::new("r1", "User", 1, json!({"v": 1})))
            .await
            .unwrap();

        async fn assert_unchanged(base: &PostgresEventStore, seeded: &Event) {
            assert_eq!(count_rows(base.pool(), "events").await, 1);
            assert_eq!(count_rows(base.pool(), "event_publication_acks").await, 0);
            let pending = base.pending_publications("User", 10).await.unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].event_id, seeded.event_id);
            let snapshot = base.load_snapshot_for("User", "r1").await.unwrap().unwrap();
            assert_eq!(snapshot.version, 1);
            assert_eq!(snapshot.state, json!({"v": 1}));
        }

        let guard = SwitchGuard::new(true);
        let store = PostgresEventStore::with_pool(pool.clone())
            .with_write_guard(guard.clone())
            .with_ack_flush_interval(std::time::Duration::from_secs(3600));

        assert_guard_refused(
            store
                .append(
                    "r1",
                    VersionCheck::Expected(1),
                    vec![stamped_event("User", "r1", 2, "Renamed", json!({}))],
                )
                .await,
        );
        assert_unchanged(&base, &seeded).await;

        assert_guard_refused(
            store
                .append_to(
                    "User",
                    "r2",
                    VersionCheck::New,
                    vec![stamped_event("User", "r2", 1, "Created", json!({}))],
                )
                .await,
        );
        assert_unchanged(&base, &seeded).await;

        assert_guard_refused(
            store
                .append_to_with_publication(
                    "User",
                    "r3",
                    VersionCheck::New,
                    vec![stamped_event("User", "r3", 1, "Created", json!({}))],
                )
                .await,
        );
        assert_unchanged(&base, &seeded).await;

        // Acknowledging is buffered; its flush is the guarded write.
        store
            .acknowledge_publication(seeded.event_id)
            .await
            .unwrap();
        assert_guard_refused(store.flush_publication_cursor().await);
        assert_unchanged(&base, &seeded).await;

        assert_guard_refused(
            store
                .save_snapshot(&Snapshot::new("r1", "User", 2, json!({"v": 2})))
                .await,
        );
        assert_unchanged(&base, &seeded).await;
        assert_eq!(guard.calls.load(Ordering::SeqCst), 5);

        // Guard failure wins over the later concurrency check.
        assert_guard_refused(
            store
                .append(
                    "r1",
                    VersionCheck::Expected(7),
                    vec![stamped_event("User", "r1", 8, "Renamed", json!({}))],
                )
                .await,
        );
        assert_unchanged(&base, &seeded).await;

        // Same for the integrity-enabled store.
        let signed_guard = SwitchGuard::new(true);
        let signed = PostgresEventStore::with_pool_and_integrity_key(pool, integrity_key(), "k")
            .unwrap()
            .with_write_guard(signed_guard.clone());
        assert_guard_refused(
            signed
                .append(
                    "r4",
                    VersionCheck::New,
                    vec![stamped_event("User", "r4", 1, "Created", json!({}))],
                )
                .await,
        );
        assert_eq!(signed_guard.calls.load(Ordering::SeqCst), 1);
        assert_unchanged(&base, &seeded).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_write_guard_shares_the_write_transaction() {
        let Some(base) = setup_test_store().await else {
            return;
        };
        let pool = base.pool().clone();
        create_guard_scratch(&pool).await;

        let guard = Arc::new(TxidGuard {
            txids: std::sync::Mutex::new(Vec::new()),
            insert_marker: false,
        });
        let store = base.clone().with_write_guard(guard.clone());

        store
            .append(
                "t1",
                VersionCheck::New,
                vec![stamped_event("User", "t1", 1, "Created", json!({}))],
            )
            .await
            .unwrap();
        let event_xmin: i64 =
            sqlx::query_scalar("SELECT xmin::text::bigint FROM events WHERE aggregate_id = 't1'")
                .fetch_one(&pool)
                .await
                .unwrap();

        store
            .save_snapshot(&Snapshot::new("t1", "User", 1, json!({})))
            .await
            .unwrap();
        // Upsert path: the replaced row version is written by the guard's tx too.
        store
            .save_snapshot(&Snapshot::new("t1", "User", 1, json!({"again": true})))
            .await
            .unwrap();
        let snapshot_xmin: i64 = sqlx::query_scalar(
            "SELECT xmin::text::bigint FROM snapshots WHERE aggregate_id = 't1'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        let txids = guard.txids.lock().unwrap().clone();
        assert_eq!(txids.len(), 3);
        // xmin is the 32-bit xid; txid_current() carries the epoch in the high bits.
        assert_eq!(event_xmin, txids[0] & 0xFFFF_FFFF);
        assert_eq!(snapshot_xmin, txids[2] & 0xFFFF_FFFF);
        assert_ne!(txids[0], txids[1]);
        assert_ne!(txids[1], txids[2]);

        // What the guard writes rolls back with a failed write.
        let marking = Arc::new(TxidGuard {
            txids: std::sync::Mutex::new(Vec::new()),
            insert_marker: true,
        });
        let marking_store = base.clone().with_write_guard(marking.clone());
        let err = marking_store
            .append(
                "t1",
                VersionCheck::Expected(5),
                vec![stamped_event("User", "t1", 6, "Renamed", json!({}))],
            )
            .await
            .unwrap_err();
        assert!(matches!(err, EventStoreError::ConcurrencyConflict { .. }));
        assert_eq!(marking.txids.lock().unwrap().len(), 1);
        let markers: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {GUARD_SCRATCH} WHERE id = 99"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(markers, 0);

        // ...and commits with a successful one.
        marking_store
            .append(
                "t1",
                VersionCheck::Expected(1),
                vec![stamped_event("User", "t1", 2, "Renamed", json!({}))],
            )
            .await
            .unwrap();
        let markers: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {GUARD_SCRATCH} WHERE id = 99"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(markers, 1);

        drop_guard_scratch(&pool).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_write_guard_lock_is_held_until_commit() {
        use sqlx::Connection;
        use std::time::Duration;

        let Some(base) = setup_test_store().await else {
            return;
        };
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap();
        let pool = base.pool().clone();
        create_guard_scratch(&pool).await;

        let (locked_tx, mut locked_rx) = tokio::sync::mpsc::unbounded_channel();
        let (release_tx, release_rx) = tokio::sync::mpsc::unbounded_channel();
        let store = base.clone().with_write_guard(Arc::new(LockingGuard {
            locked: locked_tx,
            release: tokio::sync::Mutex::new(release_rx),
        }));

        let append = tokio::spawn(async move {
            store
                .append(
                    "l1",
                    VersionCheck::New,
                    vec![stamped_event("User", "l1", 1, "Created", json!({}))],
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), locked_rx.recv())
            .await
            .expect("guard never took its lock")
            .unwrap();

        // While the guard's transaction is open, a writer of the row is blocked.
        let mut impatient = sqlx::PgConnection::connect(&url).await.unwrap();
        sqlx::query("SET lock_timeout = '200ms'")
            .execute(&mut impatient)
            .await
            .unwrap();
        let blocked = sqlx::query(AssertSqlSafe(format!(
            "UPDATE {GUARD_SCRATCH} SET epoch = epoch + 1 WHERE id = 1"
        )))
        .execute(&mut impatient)
        .await
        .unwrap_err();
        assert_eq!(
            blocked
                .as_database_error()
                .and_then(|e| e.code())
                .as_deref(),
            Some("55P03")
        );
        impatient.close().await.unwrap();
        assert!(!append.is_finished());

        // A patient updater queues behind the guard's lock.
        let mut patient = sqlx::PgConnection::connect(&url).await.unwrap();
        let updater = tokio::spawn(async move {
            let mut tx = patient.begin().await.unwrap();
            sqlx::query(AssertSqlSafe(format!(
                "UPDATE {GUARD_SCRATCH} SET epoch = epoch + 1 WHERE id = 1"
            )))
            .execute(&mut *tx)
            .await
            .unwrap();
            let visible: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE aggregate_id = 'l1'")
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
            tx.commit().await.unwrap();
            patient.close().await.unwrap();
            visible
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !updater.is_finished(),
            "updater was not blocked by the guard"
        );
        assert_eq!(count_rows(&pool, "events").await, 0);

        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), append)
            .await
            .expect("append did not finish")
            .unwrap()
            .unwrap();
        // The updater could only proceed after the append committed, so it
        // sees the event.
        let visible = tokio::time::timeout(Duration::from_secs(10), updater)
            .await
            .expect("updater did not finish")
            .unwrap();
        assert_eq!(visible, 1);
        let epoch: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT epoch FROM {GUARD_SCRATCH} WHERE id = 1"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(epoch, 2);

        drop_guard_scratch(&pool).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_write_guard_failure_leaves_the_connection_clean() {
        use std::time::Duration;

        let Some(base) = setup_test_store().await else {
            return;
        };
        base.pool().close().await;
        drop(base);

        // One connection: a leaked transaction or lock would stall the next write.
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect(&env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        create_guard_scratch(&pool).await;

        // The refusing guard takes a row lock before failing.
        struct LockThenSwitch(Arc<SwitchGuard>);
        #[async_trait]
        impl WriteGuard for LockThenSwitch {
            async fn check(&self, conn: &mut sqlx::PgConnection) -> EventStoreResult<()> {
                sqlx::query(AssertSqlSafe(format!(
                    "SELECT epoch FROM {GUARD_SCRATCH} WHERE id = 1 FOR UPDATE"
                )))
                .fetch_one(&mut *conn)
                .await
                .map_err(sqlx_error)?;
                self.0.check(conn).await
            }
        }

        let switch = SwitchGuard::new(true);
        let unguarded = PostgresEventStore::with_pool(pool.clone());
        let guarded = unguarded
            .clone()
            .with_write_guard(Arc::new(LockThenSwitch(switch.clone())))
            .with_ack_flush_interval(Duration::from_secs(3600));
        let delivered = stamped_event("User", "h0", 1, "Created", json!({}));
        unguarded
            .append_to_with_publication("User", "h0", VersionCheck::New, vec![delivered.clone()])
            .await
            .unwrap();

        assert_guard_refused(
            guarded
                .append(
                    "h1",
                    VersionCheck::New,
                    vec![stamped_event("User", "h1", 1, "Created", json!({}))],
                )
                .await,
        );
        guarded
            .acknowledge_publication(delivered.event_id)
            .await
            .unwrap();
        assert_guard_refused(guarded.flush_publication_cursor().await);
        assert_guard_refused(
            guarded
                .save_snapshot(&Snapshot::new("h1", "User", 1, json!({})))
                .await,
        );

        // The single connection is back, idle and outside any transaction.
        let in_tx: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'transactionid'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(in_tx, 0);

        unguarded
            .append(
                "h1",
                VersionCheck::New,
                vec![stamped_event("User", "h1", 1, "Created", json!({}))],
            )
            .await
            .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {GUARD_SCRATCH} SET epoch = epoch + 1 WHERE id = 1"
        )))
        .execute(&pool)
        .await
        .unwrap();

        switch.refuse.store(false, Ordering::SeqCst);
        guarded
            .append(
                "h1",
                VersionCheck::Expected(1),
                vec![stamped_event("User", "h1", 2, "Renamed", json!({}))],
            )
            .await
            .unwrap();
        guarded
            .save_snapshot(&Snapshot::new("h1", "User", 2, json!({})))
            .await
            .unwrap();
        assert_eq!(unguarded.load("h1").await.unwrap().len(), 2);
        assert_eq!(switch.calls.load(Ordering::SeqCst), 5);

        drop_guard_scratch(&pool).await;
        pool.close().await;
    }

    fn is_conflict(error: &EventStoreError, expected: i64, actual: i64) -> bool {
        matches!(
            error,
            EventStoreError::ConcurrencyConflict { expected: e, actual: a, .. }
                if *e == expected && *a == actual
        )
    }

    // Many writers race the same expected version: one wins, every loser gets a
    // retryable ConcurrencyConflict, never Database. Timing decides whether a
    // loser fails the version check or the stream sequence unique key, so this
    // test does not guarantee the unique-key path;
    // test_live_a_competitor_committing_after_the_head_read_is_a_concurrency_conflict covers it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[serial_test::serial]
    async fn test_live_concurrent_appends_same_version_one_wins_rest_conflict() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        store
            .append(
                "race",
                VersionCheck::New,
                vec![stamped_event("User", "race", 1, "Created", json!({}))],
            )
            .await
            .unwrap();

        const WRITERS: usize = 32;
        let barrier = Arc::new(tokio::sync::Barrier::new(WRITERS));
        let tasks: Vec<_> = (0..WRITERS)
            .map(|i| {
                let store = store.clone();
                let barrier = barrier.clone();
                tokio::spawn(async move {
                    barrier.wait().await;
                    store
                        .append(
                            "race",
                            VersionCheck::Expected(1),
                            vec![stamped_event(
                                "User",
                                "race",
                                2,
                                "Renamed",
                                json!({ "i": i }),
                            )],
                        )
                        .await
                })
            })
            .collect();

        let mut won = 0;
        for task in tasks {
            match task.await.unwrap() {
                Ok(()) => won += 1,
                Err(error) => assert!(is_conflict(&error, 1, 2), "unexpected error: {error:?}"),
            }
        }
        assert_eq!(won, 1);
        assert_eq!(store.get_stream_version("User", "race").await.unwrap(), 2);
    }

    // Deterministic form of the race: the competing row is inserted but not yet
    // committed when the append reads the head, so the append passes the version
    // check and then finds the key taken once the competitor commits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn test_live_a_competitor_committing_after_the_head_read_is_a_concurrency_conflict() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let pool = store.pool().clone();
        store
            .append(
                "late",
                VersionCheck::New,
                vec![stamped_event("User", "late", 1, "Created", json!({}))],
            )
            .await
            .unwrap();

        let mut competitor = pool.begin().await.unwrap();
        let competitor_pid = backend_pid(&mut competitor).await;
        sqlx::query(
            "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, payload, \"timestamp\")
             VALUES ($1, 'User', 'late', 2, 'Renamed', '{}', 0)",
        )
        .bind(Uuid::new_v4().to_string())
        .execute(&mut *competitor)
        .await
        .unwrap();

        let writer = store.clone();
        let append = tokio::spawn(async move {
            writer
                .append(
                    "late",
                    VersionCheck::Expected(1),
                    vec![stamped_event("User", "late", 2, "Renamed", json!({}))],
                )
                .await
        });
        // Wait until the append is blocked on the competitor's uncommitted key
        // (or has already finished, which the assertions below then report).
        wait_until_blocked(&pool, competitor_pid, &append).await;
        competitor.commit().await.unwrap();

        let error = append.await.unwrap().unwrap_err();
        assert!(is_conflict(&error, 1, 2), "unexpected error: {error:?}");
        assert_eq!(store.load_stream("User", "late").await.unwrap().len(), 2);
    }

    // Under `default_transaction_isolation = repeatable read` a competitor that commits after
    // the append read the head is still a concurrency conflict: the append transaction is READ
    // COMMITTED, so its `ON CONFLICT DO NOTHING` reports the lost race instead of failing with
    // 40001 (which would come back as a transient error).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn test_live_a_lost_race_under_repeatable_read_default_is_a_concurrency_conflict() {
        let Some(plain) = setup_test_store().await else {
            return;
        };
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap();
        let options = PgConnectOptions::from_str(&url)
            .unwrap()
            .options([("default_transaction_isolation", "repeatable read")]);
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await
            .unwrap();
        let isolation: String = sqlx::query_scalar("SHOW default_transaction_isolation")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(isolation, "repeatable read");
        let store = PostgresEventStore::with_pool(pool);
        store
            .append(
                "rr",
                VersionCheck::New,
                vec![stamped_event("User", "rr", 1, "Created", json!({}))],
            )
            .await
            .unwrap();

        let mut competitor = plain.pool().begin().await.unwrap();
        let competitor_pid = backend_pid(&mut competitor).await;
        sqlx::query(
            "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, payload, \"timestamp\")
             VALUES ($1, 'User', 'rr', 2, 'Renamed', '{}', 0)",
        )
        .bind(Uuid::new_v4().to_string())
        .execute(&mut *competitor)
        .await
        .unwrap();
        let writer = store.clone();
        let append = tokio::spawn(async move {
            writer
                .append(
                    "rr",
                    VersionCheck::Expected(1),
                    vec![stamped_event("User", "rr", 2, "Renamed", json!({}))],
                )
                .await
        });
        // The append read head 1 and waits on the competitor's uncommitted sequence 2.
        wait_until_blocked(plain.pool(), competitor_pid, &append).await;
        competitor.commit().await.unwrap();

        let error = append.await.unwrap().unwrap_err();
        assert!(
            is_conflict(&error, 1, 2),
            "a conflict, not a serialization failure: {error:?}"
        );
        assert!(!error.is_transient(), "{error:?}");
    }

    async fn backend_pid(conn: &mut sqlx::PgConnection) -> i32 {
        sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(conn)
            .await
            .unwrap()
    }

    /// Wait until `append` waits for a lock of the session `holder`, or has finished, which the
    /// caller's assertions then report. Not for any lock wait in the database: other tests have
    /// theirs, and then the holder would commit before the append got to its insert.
    async fn wait_until_blocked<T>(
        pool: &PgPool,
        holder: i32,
        append: &tokio::task::JoinHandle<T>,
    ) {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let blocked: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                     WHERE wait_event_type = 'Lock' AND $1 = ANY(pg_blocking_pids(pid)))",
                )
                .bind(holder)
                .fetch_one(pool)
                .await
                .unwrap();
                if blocked || append.is_finished() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the append never waited for the competitor");
    }

    /// Heap line pointers in `events`: one per row ever inserted, committed or not. An insert
    /// that fails on the unique index leaves one behind for its dead tuple; `ON CONFLICT DO
    /// NOTHING` finds the conflict first and leaves none.
    async fn events_heap_items(pool: &PgPool) -> Option<i64> {
        let counted = async {
            sqlx::query("CREATE EXTENSION IF NOT EXISTS pageinspect")
                .execute(pool)
                .await?;
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM generate_series(0, \
                 (pg_relation_size('events') / current_setting('block_size')::int)::int - 1) AS b, \
                 heap_page_items(get_raw_page('events', b))",
            )
            .fetch_one(pool)
            .await
        }
        .await;
        match counted {
            Ok(items) => Some(items),
            // pageinspect needs a superuser (insufficient_privilege otherwise).
            Err(error)
                if error
                    .as_database_error()
                    .and_then(|db| db.code())
                    .is_some_and(|code| code == "42501") =>
            {
                tracing::warn!(%error, "pageinspect needs a superuser: skipping the dead-tuple check");
                None
            }
            Err(error) => panic!("{error}"),
        }
    }

    // A batch whose later event loses the race: the conflict comes back without a unique
    // violation (whose ERROR lines, hundreds a second under contention, stall the server on
    // its log), and none of the batch persists.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn test_live_a_lost_race_raises_no_unique_violation_and_persists_nothing() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let pool = store.pool().clone();
        store
            .append(
                "lost",
                VersionCheck::New,
                vec![stamped_event("User", "lost", 1, "Created", json!({}))],
            )
            .await
            .unwrap();
        let before = events_heap_items(&pool).await;

        let mut competitor = pool.begin().await.unwrap();
        let competitor_pid = backend_pid(&mut competitor).await;
        sqlx::query(
            "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, payload, \"timestamp\")
             VALUES ($1, 'User', 'lost', 3, 'Renamed', '{}', 0)",
        )
        .bind(Uuid::new_v4().to_string())
        .execute(&mut *competitor)
        .await
        .unwrap();

        let writer = store.clone();
        let append = tokio::spawn(async move {
            writer
                .append(
                    "lost",
                    VersionCheck::Expected(1),
                    vec![
                        stamped_event("User", "lost", 2, "Renamed", json!({})),
                        stamped_event("User", "lost", 3, "Renamed", json!({})),
                    ],
                )
                .await
        });
        wait_until_blocked(&pool, competitor_pid, &append).await;
        competitor.commit().await.unwrap();

        let error = append.await.unwrap().unwrap_err();
        assert!(is_conflict(&error, 1, 3), "unexpected error: {error:?}");
        let sequences: Vec<i64> = sqlx::query_scalar(
            "SELECT sequence FROM events WHERE aggregate_id = 'lost' ORDER BY sequence",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(sequences, vec![1, 3], "nothing of the batch persists");
        // The competitor's row and the batch's rolled-back 2; no dead tuple for its 3.
        if let Some(before) = before {
            assert_eq!(events_heap_items(&pool).await, Some(before + 2));
        }
    }

    fn user_event(id: &str, sequence: i64) -> Event {
        stamped_event("User", id, sequence, "Changed", json!({}))
    }

    fn with_id(mut event: Event, event_id: Uuid) -> Event {
        event.event_id = event_id;
        event
    }

    fn is_duplicate(result: &EventStoreResult<()>, id: Uuid) -> bool {
        matches!(result, Err(EventStoreError::DuplicateEvent { event_id }) if *event_id == id)
    }

    // The `event_id` column is unique across streams.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_duplicate_event_id_reports_duplicate_event() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let first = user_event("dup-a", 1);
        let taken = first.event_id;
        store
            .append("dup-a", VersionCheck::New, vec![first])
            .await
            .unwrap();

        let copy = with_id(user_event("dup-b", 1), taken);
        let other_stream = store.append("dup-b", VersionCheck::New, vec![copy]).await;
        let copy = with_id(user_event("dup-a", 2), taken);
        let same_stream = store
            .append("dup-a", VersionCheck::Expected(1), vec![copy])
            .await;
        for result in [other_stream, same_stream] {
            assert!(is_duplicate(&result, taken), "{result:?}");
        }
        assert_eq!(count_rows(store.pool(), "events").await, 1);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_duplicate_in_batch_stores_nothing() {
        use arc_core::event_store::AppendRequest;
        let Some(store) = setup_test_store().await else {
            return;
        };
        let request = |sequence: i64, events: Vec<Event>| {
            let version = sequence + events.len() as i64;
            AppendRequest::new("User", "batch", VersionCheck::Expected(sequence), events)
                .with_snapshot(Some(Snapshot::new("batch", "User", version, json!({}))))
                .with_queue_publication(true)
        };
        let first = user_event("batch", 1);
        let taken = first.event_id;
        store.append_request(request(0, vec![first])).await.unwrap();
        let cursor =
            sqlx::query_scalar::<_, i64>("SELECT last_event_id FROM event_publication_cursors")
                .fetch_all(store.pool())
                .await
                .unwrap();

        // New event first, stored id second; and one new id twice.
        let copy = with_id(user_event("batch", 3), taken);
        let stored = store
            .append_request(request(1, vec![user_event("batch", 2), copy]))
            .await;
        assert!(is_duplicate(&stored, taken), "{stored:?}");
        let twice = user_event("batch", 2);
        let copy = with_id(user_event("batch", 3), twice.event_id);
        let id = twice.event_id;
        let repeated = store.append_request(request(1, vec![twice, copy])).await;
        assert!(is_duplicate(&repeated, id), "{repeated:?}");

        assert_eq!(count_rows(store.pool(), "events").await, 1);
        let cursor_after =
            sqlx::query_scalar::<_, i64>("SELECT last_event_id FROM event_publication_cursors")
                .fetch_all(store.pool())
                .await
                .unwrap();
        assert_eq!(cursor_after, cursor);
        assert_eq!(
            store.pending_publications("User", 10).await.unwrap().len(),
            1
        );
        let snapshot = store.load_snapshot_for("User", "batch").await.unwrap();
        assert_eq!(snapshot.unwrap().version, 1);

        // The stream goes on from where it was.
        store
            .append_request(request(1, vec![user_event("batch", 2)]))
            .await
            .unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_resend_with_stale_version_reports_duplicate() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let sent = vec![user_event("resend", 1), user_event("resend", 2)];
        let (first, second) = (sent[0].event_id, sent[1].event_id);
        store
            .append("resend", VersionCheck::New, sent.clone())
            .await
            .unwrap();

        // The same request again (a conflict), and with `Auto` (an invalid sequence).
        for check in [VersionCheck::New, VersionCheck::Auto] {
            let result = store.append("resend", check, sent.clone()).await;
            assert!(is_duplicate(&result, first), "{check:?}: {result:?}");
        }
        // The first stored id in batch order, not in stored order.
        let batch = vec![
            user_event("resend", 1),
            with_id(user_event("resend", 2), second),
            with_id(user_event("resend", 3), first),
        ];
        let result = store.append("resend", VersionCheck::New, batch).await;
        assert!(is_duplicate(&result, second), "{result:?}");
        assert_eq!(count_rows(store.pool(), "events").await, 2);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_stale_version_with_new_ids_stays_conflict() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        store
            .append("stale", VersionCheck::New, vec![user_event("stale", 1)])
            .await
            .unwrap();
        let stale = store
            .append("stale", VersionCheck::New, vec![user_event("stale", 1)])
            .await;
        assert!(
            matches!(
                stale,
                Err(EventStoreError::ConcurrencyConflict {
                    expected: 0,
                    actual: 1,
                    ..
                })
            ),
            "{stale:?}"
        );
        let gap = store
            .append(
                "stale",
                VersionCheck::Expected(1),
                vec![user_event("stale", 3)],
            )
            .await;
        assert!(
            matches!(
                gap,
                Err(EventStoreError::InvalidSequence {
                    expected: 2,
                    actual: 3,
                    ..
                })
            ),
            "{gap:?}"
        );
    }

    // The same request sent twice at once: one is stored, the other hears that it is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn test_live_simultaneous_duplicate_requests_store_one() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        for round in 0..20 {
            let id = format!("twice-{round}");
            let event = user_event(&id, 1);
            let send = || {
                let (store, id, event) = (store.clone(), id.clone(), event.clone());
                tokio::spawn(async move { store.append(&id, VersionCheck::New, vec![event]).await })
            };
            let (one, two) = (send(), send());
            let results = [one.await.unwrap(), two.await.unwrap()];
            assert_eq!(
                results.iter().filter(|r| r.is_ok()).count(),
                1,
                "{results:?}"
            );
            assert!(
                results.iter().any(|r| is_duplicate(r, event.event_id)),
                "{results:?}"
            );
        }
    }

    // Only the `event_id` constraint is a duplicate event.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_other_unique_violations_are_not_duplicate_events() {
        let Some((store, schema)) = isolated_store("other_unique").await else {
            return;
        };
        store.initialize_schema().await.unwrap();
        sqlx::query("CREATE UNIQUE INDEX one_per_type ON events (event_type)")
            .execute(store.pool())
            .await
            .unwrap();
        store
            .append("a", VersionCheck::New, vec![user_event("a", 1)])
            .await
            .unwrap();
        let result = store
            .append("b", VersionCheck::New, vec![user_event("b", 1)])
            .await;
        drop_isolated_schema(&store, &schema).await;
        assert!(
            matches!(result, Err(EventStoreError::DatabaseError { .. })),
            "{result:?}"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_closed_pool_stays_database_error() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        store.pool().close().await;
        let result = store
            .append("closed", VersionCheck::New, vec![user_event("closed", 1)])
            .await;
        assert!(
            matches!(result, Err(EventStoreError::DatabaseError { .. })),
            "{result:?}"
        );
    }

    // CommandBus callers retry ConcurrencyConflict; with the mapping fixed, every
    // contended dispatch to one aggregate eventually succeeds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[serial_test::serial]
    async fn test_live_command_bus_retry_loop_succeeds_under_contention() {
        let Some(store) = setup_test_store().await else {
            return;
        };
        let bus = Arc::new(CommandBus::<NumericAggregate>::new(
            Box::new(store.clone()),
            Box::new(InProcessEventBus::new()),
        ));

        const WRITERS: usize = 8;
        const COMMANDS_PER_WRITER: usize = 10;
        let barrier = Arc::new(tokio::sync::Barrier::new(WRITERS));
        let conflicts = Arc::new(AtomicUsize::new(0));
        let tasks: Vec<_> = (0..WRITERS)
            .map(|_| {
                let bus = bus.clone();
                let barrier = barrier.clone();
                let conflicts = conflicts.clone();
                tokio::spawn(async move {
                    barrier.wait().await;
                    for _ in 0..COMMANDS_PER_WRITER {
                        loop {
                            let result = bus
                                .dispatch(
                                    NumericCommand {
                                        aggregate_id: "contended".into(),
                                        payload: json!({}),
                                    },
                                    CommandContext::for_actor("retry-test"),
                                )
                                .await;
                            match result {
                                Ok(_) => break,
                                Err(arc_core::command_bus::CommandBusError::AppendFailed {
                                    source: EventStoreError::ConcurrencyConflict { .. },
                                    ..
                                }) => {
                                    conflicts.fetch_add(1, Ordering::SeqCst);
                                }
                                Err(error) => panic!("non-retryable dispatch error: {error:?}"),
                            }
                        }
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }

        assert_eq!(
            store
                .get_stream_version("Numeric", "contended")
                .await
                .unwrap(),
            (WRITERS * COMMANDS_PER_WRITER) as i64
        );
        // Contention is timing-dependent; record it rather than assert on it.
        tracing::info!(
            "command bus retry test: {} conflicts retried",
            conflicts.load(Ordering::SeqCst)
        );
    }

    /// A store whose `search_path` is a schema of its own, recreated for the test, so
    /// it can reshape `events` and its indexes without touching other tests' tables.
    /// `lock_timeout` turns a wait for a lock on `events` into an error instead of a hang.
    async fn isolated_store(name: &str) -> Option<(PostgresEventStore, String)> {
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
        let schema = format!("arc_idx_{name}_{}", std::process::id());
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        sqlx::raw_sql(AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}"
        )))
        .execute(&admin)
        .await
        .unwrap();
        admin.close().await;
        Some((isolated_store_in(&url, &schema).await, schema))
    }

    async fn isolated_store_in(url: &str, schema: &str) -> PostgresEventStore {
        let options = PgConnectOptions::from_str(url)
            .unwrap()
            .options([("search_path", schema), ("lock_timeout", "2s")]);
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await
            .unwrap();
        PostgresEventStore::with_pool(pool)
    }

    async fn drop_isolated_schema(store: &PostgresEventStore, schema: &str) {
        sqlx::raw_sql(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(store.pool())
            .await
            .unwrap();
    }

    /// `idx_events_aggregate` as the catalog has it: its oid, relfilenode, whether it
    /// is valid, and its definition. `None` when it does not exist.
    async fn aggregate_index(store: &PostgresEventStore) -> Option<(i64, i64, bool, String)> {
        let row = sqlx::query(
            "SELECT c.oid::int8 AS oid, c.relfilenode::int8 AS filenode, i.indisvalid, \
                    pg_get_indexdef(c.oid) AS def \
             FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid \
             WHERE c.oid = to_regclass('idx_events_aggregate')",
        )
        .fetch_optional(store.pool())
        .await
        .unwrap()?;
        Some((
            row.get("oid"),
            row.get("filenode"),
            row.get("indisvalid"),
            row.get("def"),
        ))
    }

    /// Assert `idx_events_aggregate` is the one valid index on the stream columns and
    /// no build index is left over; returns its oid.
    async fn assert_correct_aggregate_index(store: &PostgresEventStore) -> i64 {
        let (oid, _, valid, def) = aggregate_index(store).await.expect("index exists");
        assert!(valid, "idx_events_aggregate is valid");
        assert!(
            def.ends_with("USING btree (aggregate_type, aggregate_id, sequence)"),
            "unexpected definition: {def}"
        );
        let leftover: bool =
            sqlx::query_scalar("SELECT to_regclass('idx_events_aggregate_build') IS NOT NULL")
                .fetch_one(store.pool())
                .await
                .unwrap();
        assert!(!leftover, "the build index was left behind");
        oid
    }

    async fn insert_raw_event(executor: impl sqlx::PgExecutor<'_>, sequence: i64) {
        sqlx::query(
            "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, \
                                 payload, \"timestamp\") \
             VALUES (gen_random_uuid()::text, 'Idx', 'idx-1', $1, 'Seen', '{}', 0)",
        )
        .bind(sequence)
        .execute(executor)
        .await
        .unwrap();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_initialize_schema_leaves_a_correct_aggregate_index_untouched() {
        let Some((store, schema)) = isolated_store("untouched").await else {
            return;
        };
        store.initialize_schema().await.unwrap();
        let first = aggregate_index(&store).await.expect("index exists");
        assert_correct_aggregate_index(&store).await;

        store.initialize_schema().await.unwrap();
        store.initialize_schema().await.unwrap();

        let after = aggregate_index(&store).await.expect("index exists");
        assert_eq!(
            (first.0, first.1),
            (after.0, after.1),
            "a correct index must be neither dropped nor rebuilt"
        );
        drop_isolated_schema(&store, &schema).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_initialize_schema_replaces_the_old_aggregate_index_shape() {
        let Some((store, schema)) = isolated_store("old_shape").await else {
            return;
        };
        store.initialize_schema().await.unwrap();
        for sequence in 1..=3 {
            insert_raw_event(store.pool(), sequence).await;
        }
        // The index of databases from before 0.6, when aggregate types were not yet
        // part of a stream's identity.
        sqlx::raw_sql(
            "DROP INDEX idx_events_aggregate; \
             CREATE INDEX idx_events_aggregate ON events(aggregate_id, sequence)",
        )
        .execute(store.pool())
        .await
        .unwrap();
        let (old_oid, ..) = aggregate_index(&store).await.expect("old index exists");

        store.initialize_schema().await.unwrap();

        let new_oid = assert_correct_aggregate_index(&store).await;
        assert_ne!(old_oid, new_oid, "the old-shape index was replaced");
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(count, 3);
        drop_isolated_schema(&store, &schema).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_initialize_schema_rebuilds_an_invalid_aggregate_index() {
        let Some((store, schema)) = isolated_store("invalid").await else {
            return;
        };
        store.initialize_schema().await.unwrap();
        insert_raw_event(store.pool(), 1).await;
        // What an interrupted CREATE INDEX CONCURRENTLY leaves behind, both for the
        // index itself and for an earlier rebuild cut off before its rename.
        sqlx::raw_sql(
            "CREATE INDEX idx_events_aggregate_build ON events(aggregate_id); \
             UPDATE pg_index SET indisvalid = false \
             WHERE indexrelid IN (to_regclass('idx_events_aggregate'), \
                                  to_regclass('idx_events_aggregate_build'))",
        )
        .execute(store.pool())
        .await
        .unwrap();
        let (invalid_oid, _, valid, _) = aggregate_index(&store).await.expect("index exists");
        assert!(!valid, "the setup marked the index INVALID");

        store.initialize_schema().await.unwrap();

        let rebuilt_oid = assert_correct_aggregate_index(&store).await;
        assert_ne!(invalid_oid, rebuilt_oid, "the INVALID index was rebuilt");

        // A run cut off between dropping the old index and the rename: only the
        // build index is left.
        sqlx::raw_sql("ALTER INDEX idx_events_aggregate RENAME TO idx_events_aggregate_build")
            .execute(store.pool())
            .await
            .unwrap();
        assert!(aggregate_index(&store).await.is_none());
        store.initialize_schema().await.unwrap();
        assert_correct_aggregate_index(&store).await;
        drop_isolated_schema(&store, &schema).await;
    }

    /// The oid of the index called `name`, or `None` when there is none.
    async fn index_oid(store: &PostgresEventStore, name: &str) -> Option<i64> {
        sqlx::query_scalar("SELECT to_regclass($1)::oid::int8")
            .bind(name)
            .fetch_one(store.pool())
            .await
            .unwrap()
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_initialize_schema_reuses_a_valid_build_index() {
        let Some((store, schema)) = isolated_store("reuse_build").await else {
            return;
        };
        store.initialize_schema().await.unwrap();
        for sequence in 1..=3 {
            insert_raw_event(store.pool(), sequence).await;
        }
        // What a run cut off after its concurrent build completed leaves behind:
        // the server finishes the in-flight build after the client is gone, so
        // a complete, VALID build index sits next to the old-shape index.
        sqlx::raw_sql(
            "DROP INDEX idx_events_aggregate; \
             CREATE INDEX idx_events_aggregate ON events(aggregate_id, sequence); \
             CREATE INDEX idx_events_aggregate_build \
                 ON events(aggregate_type, aggregate_id, sequence)",
        )
        .execute(store.pool())
        .await
        .unwrap();
        let build_oid = index_oid(&store, "idx_events_aggregate_build")
            .await
            .expect("build index exists");

        store.initialize_schema().await.unwrap();

        let final_oid = assert_correct_aggregate_index(&store).await;
        assert_eq!(
            final_oid, build_oid,
            "the valid build index must be renamed into place, not rebuilt"
        );

        // A valid build index of another shape is not reused: it is dropped and
        // the index built again.
        sqlx::raw_sql(
            "ALTER INDEX idx_events_aggregate RENAME TO idx_events_aggregate_build; \
             DROP INDEX idx_events_aggregate_build; \
             CREATE INDEX idx_events_aggregate_build ON events(aggregate_id, sequence)",
        )
        .execute(store.pool())
        .await
        .unwrap();
        let wrong_oid = index_oid(&store, "idx_events_aggregate_build")
            .await
            .expect("build index exists");
        assert!(aggregate_index(&store).await.is_none());

        store.initialize_schema().await.unwrap();

        let rebuilt_oid = assert_correct_aggregate_index(&store).await;
        assert_ne!(
            rebuilt_oid, wrong_oid,
            "the wrong-shape build index was dropped"
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(count, 3);
        drop_isolated_schema(&store, &schema).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_live_initialize_schema_does_not_block_appends_on_an_up_to_date_schema() {
        let Some((store, schema)) = isolated_store("no_block").await else {
            return;
        };
        store.initialize_schema().await.unwrap();
        let before = aggregate_index(&store).await.expect("index exists");

        // An append in flight: its transaction holds ROW EXCLUSIVE on `events`. Every
        // lock that would block an append conflicts with that lock, so an initializer
        // that needs one waits here until `lock_timeout` (2 s) fails it.
        let mut writer = store.pool().begin().await.unwrap();
        insert_raw_event(&mut *writer, 1).await;

        let initialized =
            tokio::time::timeout(Duration::from_secs(10), store.initialize_schema()).await;
        assert!(
            matches!(initialized, Ok(Ok(()))),
            "initialize_schema waited on the open append: {initialized:?}"
        );
        // Another append goes through while the first is still open.
        insert_raw_event(store.pool(), 2).await;
        writer.commit().await.unwrap();

        let after = aggregate_index(&store).await.expect("index exists");
        assert_eq!((before.0, before.1), (after.0, after.1));
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(count, 2);
        drop_isolated_schema(&store, &schema).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn test_live_concurrent_initialize_schema_calls_end_with_one_valid_index() {
        let Some((first, schema)) = isolated_store("concurrent").await else {
            return;
        };
        let url = env::var("ARC_POSTGRES_TEST_DATABASE_URL").unwrap();
        let second = isolated_store_in(&url, &schema).await;
        let third = isolated_store_in(&url, &schema).await;

        // A fresh schema: every caller races to create the tables and the index.
        let (a, b, c) = tokio::join!(
            first.initialize_schema(),
            second.initialize_schema(),
            third.initialize_schema()
        );
        a.unwrap();
        b.unwrap();
        c.unwrap();
        assert_correct_aggregate_index(&first).await;

        // An old-shape index: every caller finds it outdated and races to rebuild.
        insert_raw_event(first.pool(), 1).await;
        sqlx::raw_sql(
            "DROP INDEX idx_events_aggregate; \
             CREATE INDEX idx_events_aggregate ON events(aggregate_id, sequence)",
        )
        .execute(first.pool())
        .await
        .unwrap();
        let (a, b, c) = tokio::join!(
            first.initialize_schema(),
            second.initialize_schema(),
            third.initialize_schema()
        );
        a.unwrap();
        b.unwrap();
        c.unwrap();
        assert_correct_aggregate_index(&first).await;
        let stream_indexes: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_index \
             WHERE indrelid = 'events'::regclass AND NOT indisunique \
               AND pg_get_indexdef(indexrelid) LIKE '%(aggregate_type, aggregate_id, sequence)'",
        )
        .fetch_one(first.pool())
        .await
        .unwrap();
        assert_eq!(stream_indexes, 1, "exactly one non-unique stream index");

        // Every session let go of the advisory lock. Take and release it on one
        // connection: a session lock belongs to the session that took it.
        let mut session = first.pool().acquire().await.unwrap();
        let free: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(EVENTS_SCHEMA_LOCK)
            .fetch_one(&mut *session)
            .await
            .unwrap();
        assert!(free, "an initializer kept the schema lock");
        let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(EVENTS_SCHEMA_LOCK)
            .fetch_one(&mut *session)
            .await
            .unwrap();
        assert!(unlocked, "the check released the schema lock it took");
        drop(session);
        drop_isolated_schema(&first, &schema).await;
    }
}
