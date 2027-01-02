//! The rows of forgettable payload fields (`arc_core::personal`), beside the append-only events.
//! Guide: `docs/forgettable-payloads.md`.
use crate::schema_check::{self, Table};
use crate::{connection, database_error, SqliteEventStore};
use arc_core::event_store::{EventStoreError, EventStoreResult};
use arc_core::personal::{
    validate_subject, ErasureReport, PersonalLookup, PersonalRecord, FORGETTABLE_PAYLOADS_ENV,
};
use diesel::prelude::*;
use diesel::sql_types::{BigInt, Nullable, Text};
use diesel::SqliteConnection;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// What [`SqliteEventStore::check_schema`] looks for.
const REQUIRED: [Table; 4] = [
    (
        "events",
        &[
            "id",
            "event_id",
            "aggregate_type",
            "aggregate_id",
            "sequence",
            "event_type",
            "payload",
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
        &[
            "aggregate_type",
            "aggregate_id",
            "version",
            "state",
            "created_at",
        ],
    ),
    (
        "event_publication_cursors",
        &["aggregate_type", "last_event_id"],
    ),
    ("event_publication_acks", &["id"]),
];
const REQUIRED_FOR_FORGETTABLE: [Table; 2] = [
    (
        "event_personal_data",
        &["event_id", "subject_id", "fields", "salt", "created_at_us"],
    ),
    ("event_personal_erasures", &["event_id", "erased_at_us"]),
];

/// The tables and index that the Diesel migration `create_forgettable_payloads` creates.
const SCHEMA_OBJECTS: &str = "'event_personal_data', 'idx_event_personal_data_subject', \
     'event_personal_erasures'";

/// What to do when the tables are missing.
const RUN_MIGRATIONS: &str = "The tables of personal fields come from the Arc migration \
     create_forgettable_payloads: run the migrations (`make migrate`), see \
     docs/forgettable-payloads.md";

/// SQLite limits the bound values of one statement, and each id is bound twice.
const LOOKUP_CHUNK: usize = 400;

#[derive(QueryableByName)]
struct Row {
    #[diesel(sql_type = Text)]
    event_id: String,
    #[diesel(sql_type = Nullable<Text>)]
    subject_id: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    fields: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    salt: Option<String>,
}

#[derive(QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_micros() as i64)
}

/// SQLite's messages name tables and columns, never a value.
fn failure(error: impl std::fmt::Display) -> EventStoreError {
    let message = error.to_string();
    if message.contains("no such table: event_personal_") {
        return database_error(format!(
            "{message} ({FORGETTABLE_PAYLOADS_ENV}). {RUN_MIGRATIONS}"
        ));
    }
    database_error(message)
}

/// Save `records` inside the transaction that appends their events.
pub(crate) fn insert(
    conn: &mut SqliteConnection,
    records: &[PersonalRecord],
) -> EventStoreResult<()> {
    for record in records {
        diesel::sql_query(
            "INSERT INTO event_personal_data (event_id, subject_id, fields, salt, created_at_us) \
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind::<Text, _>(record.event_id.to_string())
        .bind::<Text, _>(&record.subject_id)
        .bind::<Text, _>(&record.fields)
        .bind::<Text, _>(&record.salt)
        .bind::<BigInt, _>(now_us())
        .execute(conn)
        .map_err(failure)?;
    }
    Ok(())
}

fn look_up(conn: &mut SqliteConnection, ids: &[Uuid]) -> EventStoreResult<Vec<PersonalLookup>> {
    let mut found = HashMap::with_capacity(ids.len());
    for chunk in ids.chunks(LOOKUP_CHUNK) {
        let marks = vec!["?"; chunk.len()].join(", ");
        // One statement reads one state of the database: an erasure is seen whole or not at all.
        let mut query = diesel::sql_query(format!(
            "SELECT event_id, subject_id, fields, salt FROM event_personal_data \
             WHERE event_id IN ({marks}) \
             UNION ALL SELECT event_id, NULL, NULL, NULL FROM event_personal_erasures \
             WHERE event_id IN ({marks})"
        ))
        .into_boxed();
        for id in chunk.iter().chain(chunk) {
            query = query.bind::<Text, _>(id.to_string());
        }
        for row in query.load::<Row>(conn).map_err(failure)? {
            let Ok(event_id) = Uuid::parse_str(&row.event_id) else {
                continue;
            };
            match (row.subject_id, row.fields, row.salt) {
                (Some(subject_id), Some(fields), Some(salt)) => {
                    found
                        .entry(event_id)
                        .or_insert(PersonalLookup::Stored(PersonalRecord::new(
                            event_id, subject_id, fields, salt,
                        )));
                }
                // An erasure wins over a row that somebody put back.
                _ => {
                    found.insert(event_id, PersonalLookup::Erased);
                }
            }
        }
    }
    Ok(ids
        .iter()
        .map(|id| found.get(id).cloned().unwrap_or(PersonalLookup::Missing))
        .collect())
}

fn erase(conn: &mut SqliteConnection, subject_id: &str) -> EventStoreResult<u64> {
    diesel::sql_query(
        "INSERT OR IGNORE INTO event_personal_erasures (event_id, erased_at_us) \
         SELECT event_id, ? FROM event_personal_data WHERE subject_id = ?",
    )
    .bind::<BigInt, _>(now_us())
    .bind::<Text, _>(subject_id)
    .execute(conn)
    .map_err(failure)?;
    diesel::sql_query("DELETE FROM event_personal_data WHERE subject_id = ?")
        .bind::<Text, _>(subject_id)
        .execute(conn)
        .map(|rows| rows as u64)
        .map_err(failure)
}

impl SqliteEventStore {
    /// Whether new events may have forgettable fields (`arc_core::personal`); off by default.
    /// `true` checks that the tables for them exist: the Diesel migration
    /// `create_forgettable_payloads` creates them, this never does. `arc-stack` calls it with
    /// `ARC_FORGETTABLE_PAYLOADS`. Reading and erasing fields that are already stored works either
    /// way. Guide: `docs/forgettable-payloads.md`.
    ///
    /// # Errors
    ///
    /// `true` when the tables are missing (the message names the migration and `make migrate`), or
    /// a database error while looking them up.
    pub async fn with_forgettable_payloads(mut self, on: bool) -> EventStoreResult<Self> {
        self.forgettable = on;
        if on && !self.has_personal_tables().await? {
            return Err(database_error(format!(
                "{FORGETTABLE_PAYLOADS_ENV}=true, but the tables event_personal_data and \
                 event_personal_erasures are missing. {RUN_MIGRATIONS}"
            )));
        }
        Ok(self)
    }

    /// Check that the tables this store uses are there, without changing anything or taking a lock:
    /// for a server in standby (`SchemaSetup::CheckOnly` in `arc-stack`).
    ///
    /// # Errors
    ///
    /// A table or column is missing; the message names all of them. Also a database error.
    pub async fn check_schema(&self) -> EventStoreResult<()> {
        let forgettable = self.forgettable;
        let misfit = self
            .read_personal(move |conn| {
                let mut required = REQUIRED.to_vec();
                if forgettable {
                    required.extend(REQUIRED_FOR_FORGETTABLE);
                }
                schema_check::misfit(conn, &required).map_err(failure)
            })
            .await?;
        misfit.map_or(Ok(()), |misfit| Err(EventStoreError::database(misfit)))
    }

    async fn has_personal_tables(&self) -> EventStoreResult<bool> {
        self.read_personal(|conn| {
            diesel::sql_query(format!(
                "SELECT COUNT(*) AS n FROM sqlite_master WHERE name IN ({SCHEMA_OBJECTS})"
            ))
            .get_result::<Count>(conn)
            .map(|count| count.n == 3)
            .map_err(failure)
        })
        .await
    }

    pub(crate) async fn look_up_personal(
        &self,
        ids: &[Uuid],
    ) -> EventStoreResult<Vec<PersonalLookup>> {
        let ids = ids.to_vec();
        self.read_personal(move |conn| look_up(conn, &ids)).await
    }

    pub(crate) async fn erase_personal(&self, subject_id: &str) -> EventStoreResult<ErasureReport> {
        validate_subject(subject_id)?;
        let subject_id = subject_id.to_string();
        let events = self
            .write_personal(move |conn| erase(conn, &subject_id))
            .await?;
        Ok(ErasureReport::new(events))
    }

    async fn read_personal<T: Send + 'static>(
        &self,
        read: impl FnOnce(&mut SqliteConnection) -> EventStoreResult<T> + Send + 'static,
    ) -> EventStoreResult<T> {
        let (pool, gate) = (self.pool.clone(), self.gate.clone());
        tokio::task::spawn_blocking(move || {
            let mut conn = pool.get().map_err(failure)?;
            let _reading = gate.read(&mut conn);
            read(&mut conn)
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {e}")))?
    }

    async fn write_personal<T: Send + 'static>(
        &self,
        write: impl FnOnce(&mut SqliteConnection) -> EventStoreResult<T> + Send + 'static,
    ) -> EventStoreResult<T> {
        let (pool, gate) = (self.pool.clone(), self.gate.clone());
        tokio::task::spawn_blocking(move || {
            let permit = gate.write(&pool);
            let mut conn = pool.get().map_err(failure)?;
            let result = connection::write_transaction(&mut conn, &permit, failure, write);
            permit.finish(&result);
            result
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {e}")))?
    }
}
