//! The rows of forgettable payload fields (`arc_core::personal`), beside the append-only events.
//! Guide: `docs/forgettable-payloads.md`.
use crate::schema_check::{columns, Table};
use crate::{sqlx, sqlx_error, PostgresEventStore};
use arc_core::event_store::{EventStoreError, EventStoreResult};
use arc_core::personal::{
    validate_subject, ErasureReport, PersonalLookup, PersonalRecord, FORGETTABLE_PAYLOADS_ENV,
};
use sqlx::Row as _;
use uuid::Uuid;

/// Whether both tables exist; the index is created with its table, in one transaction.
const EXISTS: &str = "SELECT to_regclass('event_personal_data') IS NOT NULL \
     AND to_regclass('event_personal_erasures') IS NOT NULL";

/// The erasures name no person: only events, and when.
///
/// Without `SET STATISTICS 0`, `ANALYZE` copies samples of a column to `pg_statistic`, where erased
/// values and ids stay readable (`pg_stats`) until a later `ANALYZE` finds other rows. The plain index
/// has no statistics of its own. Without them, the lookup by `subject_id` still uses the index.
const SCHEMA: &str = "
BEGIN;
CREATE TABLE IF NOT EXISTS event_personal_data (
    event_id TEXT PRIMARY KEY,
    subject_id TEXT NOT NULL,
    fields TEXT NOT NULL,
    salt TEXT NOT NULL,
    created_at_us BIGINT NOT NULL
);
ALTER TABLE event_personal_data
    ALTER COLUMN subject_id SET STATISTICS 0,
    ALTER COLUMN fields SET STATISTICS 0,
    ALTER COLUMN salt SET STATISTICS 0;
CREATE INDEX IF NOT EXISTS idx_event_personal_data_subject ON event_personal_data(subject_id);
CREATE TABLE IF NOT EXISTS event_personal_erasures (
    event_id TEXT PRIMARY KEY,
    erased_at_us BIGINT NOT NULL
);
COMMIT;";

/// What [`PostgresEventStore::check_schema`](crate::PostgresEventStore::check_schema) looks for.
pub(crate) const REQUIRED: [Table; 2] = [
    (
        "event_personal_data",
        columns!["event_id", "subject_id", "fields", "salt", "created_at_us"],
    ),
    (
        "event_personal_erasures",
        columns!["event_id", "erased_at_us"],
    ),
];

const NOW_US: &str = "(extract(epoch FROM clock_timestamp()) * 1000000)::bigint";

/// The message of a sqlx error has no value in it: PostgreSQL puts those in the DETAIL, which
/// `Display` leaves out.
fn failure(error: sqlx::Error) -> EventStoreError {
    let code = error.as_database_error().and_then(|db| db.code());
    let hint = match code.as_deref() {
        Some("42P01") => format!(
            "start once with {FORGETTABLE_PAYLOADS_ENV}=true to create the tables of personal fields"
        ),
        Some("42501") => "the database role needs SELECT, INSERT and DELETE on event_personal_data, \
             and SELECT and INSERT on event_personal_erasures"
            .to_string(),
        _ => return sqlx_error(error),
    };
    EventStoreError::database(format!(
        "{error}: {hint} (see docs/forgettable-payloads.md)"
    ))
}

/// Create the tables when they are not there. The caller holds the schema lock.
pub(crate) async fn create_tables(conn: &mut sqlx::PgConnection) -> EventStoreResult<()> {
    let exist: bool = sqlx::query_scalar(EXISTS)
        .fetch_one(&mut *conn)
        .await
        .map_err(sqlx_error)?;
    if !exist {
        sqlx::raw_sql(SCHEMA)
            .execute(&mut *conn)
            .await
            .map_err(sqlx_error)?;
    }
    Ok(())
}

/// Save `records` inside the transaction that appends their events.
pub(crate) async fn insert(
    tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
    records: &[PersonalRecord],
) -> EventStoreResult<()> {
    for record in records {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO event_personal_data (event_id, subject_id, fields, salt, created_at_us) \
             VALUES ($1, $2, $3, $4, {NOW_US})"
        )))
        .bind(record.event_id.to_string())
        .bind(&record.subject_id)
        .bind(&record.fields)
        .bind(&record.salt)
        .execute(&mut **tx)
        .await
        .map_err(failure)?;
    }
    Ok(())
}

impl PostgresEventStore {
    /// Whether new events may have forgettable fields (`arc_core::personal`); off by default. With
    /// `true`, [`initialize_schema`](Self::initialize_schema) creates the two tables for them.
    /// `arc-stack` calls it with `ARC_FORGETTABLE_PAYLOADS`. Reading and erasing fields that are
    /// already stored works either way. Guide: `docs/forgettable-payloads.md`.
    pub fn with_forgettable_payloads(mut self, on: bool) -> Self {
        self.forgettable = on;
        self
    }

    pub(crate) async fn look_up_personal(
        &self,
        ids: &[Uuid],
    ) -> EventStoreResult<Vec<PersonalLookup>> {
        let texts: Vec<String> = ids.iter().map(Uuid::to_string).collect();
        // One statement reads one state of the database: an erasure is seen whole or not at all.
        let rows = sqlx::query(
            "SELECT d.subject_id, d.fields, d.salt, e.event_id IS NOT NULL AS erased \
             FROM unnest($1::text[]) WITH ORDINALITY AS wanted(event_id, position) \
             LEFT JOIN event_personal_data d ON d.event_id = wanted.event_id \
             LEFT JOIN event_personal_erasures e ON e.event_id = wanted.event_id \
             ORDER BY wanted.position",
        )
        .bind(&texts)
        .fetch_all(self.pool())
        .await
        .map_err(failure)?;
        ids.iter()
            .zip(rows)
            .map(|(id, row)| {
                // An erasure wins over a row that somebody put back.
                if row.try_get("erased").map_err(sqlx_error)? {
                    return Ok(PersonalLookup::Erased);
                }
                let subject_id: Option<String> = row.try_get("subject_id").map_err(sqlx_error)?;
                let Some(subject_id) = subject_id else {
                    return Ok(PersonalLookup::Missing);
                };
                Ok(PersonalLookup::Stored(PersonalRecord::new(
                    *id,
                    subject_id,
                    row.try_get::<String, _>("fields").map_err(sqlx_error)?,
                    row.try_get::<String, _>("salt").map_err(sqlx_error)?,
                )))
            })
            .collect()
    }

    pub(crate) async fn erase_personal(&self, subject_id: &str) -> EventStoreResult<ErasureReport> {
        validate_subject(subject_id)?;
        let mut tx = self.begin_write().await?;
        // The erasures come from the rows that this statement deleted, so another process's row
        // is never deleted without its erasure, or recorded as erased while it stays.
        let erased = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "WITH gone AS (DELETE FROM event_personal_data WHERE subject_id = $1 RETURNING event_id), \
             noted AS (INSERT INTO event_personal_erasures (event_id, erased_at_us) \
                 SELECT event_id, {NOW_US} FROM gone ON CONFLICT DO NOTHING) \
             SELECT count(*) FROM gone"
        )))
        .bind(subject_id)
        .fetch_one(&mut *tx)
        .await;
        let events = match erased {
            Ok(events) => events,
            Err(error) => {
                let _ = tx.rollback().await;
                return Err(failure(error));
            }
        };
        tx.commit().await.map_err(|error| {
            EventStoreError::database(format!(
                "the erasure may not be saved, call it again: {error}"
            ))
        })?;
        Ok(ErasureReport::new(events as u64))
    }
}
