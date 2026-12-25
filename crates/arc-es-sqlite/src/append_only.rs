//! The optional triggers that refuse `UPDATE` and `DELETE` on `events`
//! ([`SqliteEventStore::apply_append_only`]). Guide: `docs/append-only-events.md`.
use crate::{connection, database_error, SqliteEventStore};
use arc_core::event_store::{EventStoreError, EventStoreResult};
use diesel::prelude::*;
use diesel::sql_types::{Nullable, Text};
use diesel::SqliteConnection;
use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

/// Each trigger's name and the statement that creates it, exactly as `sqlite_master.sql` keeps it.
const TRIGGERS: [(&str, &str); 2] = [
    (
        "arc_events_no_update",
        "CREATE TRIGGER arc_events_no_update BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT, \
         'arc: events is append-only (ARC_EVENTS_APPEND_ONLY); see docs/append-only-events.md'); \
         END",
    ),
    (
        "arc_events_no_delete",
        "CREATE TRIGGER arc_events_no_delete BEFORE DELETE ON events BEGIN SELECT RAISE(ABORT, \
         'arc: events is append-only (ARC_EVENTS_APPEND_ONLY); see docs/append-only-events.md'); \
         END",
    ),
];

#[derive(QueryableByName)]
struct Trigger {
    #[diesel(sql_type = Text)]
    name: String,
    #[diesel(sql_type = Text)]
    tbl_name: String,
    #[diesel(sql_type = Nullable<Text>)]
    sql: Option<String>,
}

#[derive(QueryableByName)]
struct Column {
    #[diesel(sql_type = Text)]
    name: String,
}

/// The statements that make the triggers match `on`; none when they already do.
fn changes(conn: &mut SqliteConnection, on: bool) -> QueryResult<Vec<String>> {
    let stored = diesel::sql_query(
        "SELECT name, tbl_name, sql FROM sqlite_master WHERE type = 'trigger' \
         AND name IN ('arc_events_no_update', 'arc_events_no_delete')",
    )
    .load::<Trigger>(conn)?;
    let mut statements = Vec::new();
    for (name, create) in TRIGGERS {
        let stored = stored.iter().find(|trigger| trigger.name == name);
        let current = stored.is_some_and(|trigger| {
            trigger.tbl_name == "events" && trigger.sql.as_deref() == Some(create)
        });
        if stored.is_some() && !(on && current) {
            statements.push(format!("DROP TRIGGER {name}"));
        }
        if on && !current {
            statements.push(create.to_string());
        }
    }
    Ok(statements)
}

/// Whether `events` exists with the columns of this Arc version. A migration of an older schema
/// may still have to update its rows.
fn is_migrated(conn: &mut SqliteConnection) -> QueryResult<bool> {
    diesel::sql_query(
        "SELECT name FROM pragma_table_info('events') WHERE name = 'integrity_signature'",
    )
    .load::<Column>(conn)
    .map(|columns| !columns.is_empty())
}

/// Whether this process has not logged the triggers of this database yet: a server builds its
/// stores once for every aggregate type.
fn first_time(conn: &mut SqliteConnection) -> QueryResult<bool> {
    static LOGGED: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
    let file = diesel::sql_query("SELECT file AS name FROM pragma_database_list WHERE seq = 0")
        .get_result::<Column>(conn)?
        .name;
    let mut logged = LOGGED.lock().unwrap_or_else(PoisonError::into_inner);
    Ok(logged.insert(file))
}

fn failure(setting: Option<bool>, message: impl std::fmt::Display) -> EventStoreError {
    let (value, action) = match setting {
        Some(true) => ("ARC_EVENTS_APPEND_ONLY=true", "install"),
        Some(false) => ("ARC_EVENTS_APPEND_ONLY=false", "remove"),
        None => ("ARC_EVENTS_APPEND_ONLY is not set", "look up"),
    };
    database_error(format!(
        "{value}: could not {action} the append-only triggers on events: {message}. See \
         docs/append-only-events.md"
    ))
}

impl SqliteEventStore {
    /// Install or repair (`true`) or remove (`false`) the triggers that refuse `UPDATE` and
    /// `DELETE` on `events`. With `None` the database stays as it is, and triggers that are there
    /// are logged. `arc-stack` calls it at every start with `ARC_EVENTS_APPEND_ONLY`, `None` when
    /// that is not set. Appends, acknowledgements and snapshots work either way.
    /// Guide: `docs/append-only-events.md`.
    ///
    /// When the triggers already match, it only reads. Otherwise it changes them in one write
    /// transaction, so processes that start together take turns and the later ones find nothing
    /// to do.
    ///
    /// # Errors
    ///
    /// A database error, or `true` on a database whose migrations did not run yet.
    pub async fn apply_append_only(&self, on: impl Into<Option<bool>>) -> EventStoreResult<()> {
        match on.into() {
            Some(on) => self.set_append_only(on).await,
            None => self.log_append_only().await,
        }
    }

    /// The setting is not set: only say what is there.
    async fn log_append_only(&self) -> EventStoreResult<()> {
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let (present, intact) = tokio::task::spawn_blocking(move || {
            let mut conn = pool.get().map_err(|e| failure(None, e))?;
            let _reading = gate.read(&mut conn);
            let read = |conn: &mut SqliteConnection| -> QueryResult<(bool, bool)> {
                let present = !changes(conn, false)?.is_empty() && first_time(conn)?;
                Ok((present, present && changes(conn, true)?.is_empty()))
            };
            read(&mut conn).map_err(|e| failure(None, e))
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {e}")))??;
        if intact {
            tracing::info!(
                "ARC_EVENTS_APPEND_ONLY is not set, and the triggers that refuse UPDATE and \
                 DELETE on events are still on. To turn them off, set \
                 ARC_EVENTS_APPEND_ONLY=false and start again"
            );
        } else if present {
            tracing::warn!(
                "ARC_EVENTS_APPEND_ONLY is not set, and the append-only triggers on events are \
                 incomplete or changed. Start with ARC_EVENTS_APPEND_ONLY=true to repair them, or \
                 with false to remove them"
            );
        }
        Ok(())
    }

    async fn set_append_only(&self, on: bool) -> EventStoreResult<()> {
        let pool = self.pool.clone();
        let gate = self.gate.clone();
        let changed = tokio::task::spawn_blocking(move || -> EventStoreResult<bool> {
            {
                let mut conn = pool.get().map_err(|e| failure(Some(on), e))?;
                let _reading = gate.read(&mut conn);
                let unchanged = changes(&mut conn, on)
                    .map_err(|e| failure(Some(on), e))?
                    .is_empty();
                if unchanged {
                    return Ok(false);
                }
                if on && !is_migrated(&mut conn).map_err(|e| failure(Some(on), e))? {
                    return Err(failure(
                        Some(on),
                        "the events table is missing or from an older Arc version; run the \
                         migrations first",
                    ));
                }
            }
            let permit = gate.write(&pool);
            let mut conn = pool.get().map_err(|e| failure(Some(on), e))?;
            let result = connection::write_transaction(
                &mut conn,
                &permit,
                |message| failure(Some(on), message),
                |conn| {
                    // Another process may have done it since the read above.
                    let statements = changes(conn, on).map_err(|e| failure(Some(on), e))?;
                    for statement in &statements {
                        diesel::sql_query(statement)
                            .execute(conn)
                            .map_err(|e| failure(Some(on), e))?;
                    }
                    Ok(!statements.is_empty())
                },
            );
            permit.finish(&result);
            result
        })
        .await
        .map_err(|e| EventStoreError::other(format!("Task join error: {e}")))??;
        if changed && on {
            tracing::info!(
                "ARC_EVENTS_APPEND_ONLY is true: installed the triggers that refuse UPDATE and \
                 DELETE on events"
            );
        } else if changed {
            tracing::warn!(
                "ARC_EVENTS_APPEND_ONLY is false: removed the triggers that refused UPDATE and \
                 DELETE on events. If other processes have it on, give every process the same value"
            );
        }
        Ok(())
    }
}
