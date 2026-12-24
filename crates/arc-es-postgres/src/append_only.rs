//! The optional trigger that refuses `UPDATE`, `DELETE` and `TRUNCATE` on `events`
//! ([`PostgresEventStore::with_append_only`](crate::PostgresEventStore::with_append_only)).
//! Guide: `docs/append-only-events.md`.
use crate::schema_lock::{SchemaLockPolicy, SCHEMA_LOCK_TIMEOUT_ENV};
use crate::sqlx;
use arc_core::event_store::{EventStoreError, EventStoreResult};
use sqlx::{AssertSqlSafe, Connection as _, Row as _};
use std::time::{Duration, Instant};

/// The body of the trigger function, as `pg_proc.prosrc` returns it.
const FUNCTION_BODY: &str = "
BEGIN
  RAISE EXCEPTION 'arc: events is append-only (ARC_EVENTS_APPEND_ONLY); see docs/append-only-events.md'
    USING ERRCODE = 'integrity_constraint_violation';
END
";

/// One row for the `events` table that `search_path` resolves to: its quoted schema, whether
/// Arc's trigger exists on it and works as created (`installed` is NULL when there is none, false
/// when it is disabled or has another shape), and the body of Arc's function in that schema.
/// Catalog reads only: no lock on `events`. `tgtype` 58 is BEFORE (2), DELETE (8), UPDATE (16)
/// and TRUNCATE (32), per statement.
const STATE: &str = "
SELECT quote_ident(n.nspname) AS events_schema,
       (SELECT g.tgenabled IN ('O', 'A') AND g.tgtype = 58 AND g.tgqual IS NULL
               AND g.tgattr::text = '' AND g.tgfoid = f.oid
        FROM pg_trigger g
        WHERE g.tgrelid = t.oid AND g.tgname = 'arc_events_append_only') AS installed,
       EXISTS (SELECT 1 FROM pg_trigger g
               WHERE g.tgrelid = t.oid AND g.tgname = 'arc_events_append_only') AS present,
       f.prosrc AS body,
       EXISTS (SELECT 1 FROM pg_trigger g
               WHERE g.tgfoid = f.oid
                 AND NOT (g.tgrelid = t.oid AND g.tgname = 'arc_events_append_only')) AS shared
FROM pg_class t
JOIN pg_namespace n ON n.oid = t.relnamespace
LEFT JOIN pg_proc f ON f.pronamespace = t.relnamespace
     AND f.proname = 'arc_events_append_only' AND f.pronargs = 0
WHERE t.oid = 'events'::regclass";

/// How long one attempt waits for its lock on `events`. New appends queue behind that wait, so it
/// is short, and appends get [`PAUSE`] between two attempts.
const ATTEMPT_LOCK_TIMEOUT: &str = "SET LOCAL lock_timeout = '1s'";
const PAUSE: Duration = Duration::from_secs(1);
const WARN_INTERVAL: Duration = Duration::from_secs(30);

/// Make the trigger on `events` match `on`. The caller holds the schema lock on `conn`, outside a
/// transaction. When it already matches, this changes nothing and takes no lock on `events`.
pub(crate) async fn apply(
    conn: &mut sqlx::PgConnection,
    on: bool,
    policy: SchemaLockPolicy,
) -> EventStoreResult<()> {
    let failed = |error| failure(on, &error);
    let state = sqlx::query(STATE)
        .fetch_one(&mut *conn)
        .await
        .map_err(failed)?;
    let schema: String = state.try_get("events_schema").map_err(failed)?;
    let installed: Option<bool> = state.try_get("installed").map_err(failed)?;
    let present: bool = state.try_get("present").map_err(failed)?;
    let body: Option<String> = state.try_get("body").map_err(failed)?;
    let shared: bool = state.try_get("shared").map_err(failed)?;

    let mut statements = Vec::new();
    if on {
        // Written by hand from the guide, it can be indented in another way.
        let same = |body: &str| body.split_whitespace().eq(FUNCTION_BODY.split_whitespace());
        if !body.as_deref().is_some_and(same) {
            statements.push(format!(
                "CREATE OR REPLACE FUNCTION {schema}.arc_events_append_only() RETURNS trigger \
                 LANGUAGE plpgsql AS $arc${FUNCTION_BODY}$arc$"
            ));
        }
        if installed != Some(true) {
            if present {
                statements.push(format!(
                    "DROP TRIGGER arc_events_append_only ON {schema}.events"
                ));
            }
            statements.push(format!(
                "CREATE TRIGGER arc_events_append_only BEFORE UPDATE OR DELETE OR TRUNCATE \
                 ON {schema}.events FOR EACH STATEMENT \
                 EXECUTE FUNCTION {schema}.arc_events_append_only()"
            ));
        }
    } else if present {
        statements.push(format!(
            "DROP TRIGGER arc_events_append_only ON {schema}.events"
        ));
        // An application may use the function for a table of its own.
        if body.is_some() && !shared {
            statements.push(format!("DROP FUNCTION {schema}.arc_events_append_only()"));
        }
    }
    if statements.is_empty() {
        return Ok(());
    }

    change(conn, on, &statements.join(";\n"), policy).await?;
    if on {
        tracing::info!(
            schema,
            "ARC_EVENTS_APPEND_ONLY is on: installed the trigger that refuses UPDATE, DELETE and \
             TRUNCATE on events"
        );
    } else {
        tracing::warn!(
            schema,
            "ARC_EVENTS_APPEND_ONLY is off: removed the trigger that refused UPDATE, DELETE and \
             TRUNCATE on events. If other servers have it on, give every server the same value"
        );
    }
    Ok(())
}

/// Run `statements` in one transaction. They need a lock on `events`, so an open write
/// transaction holds them up: try again with short waits, within the schema lock policy's limit.
async fn change(
    conn: &mut sqlx::PgConnection,
    on: bool,
    statements: &str,
    policy: SchemaLockPolicy,
) -> EventStoreResult<()> {
    let started = Instant::now();
    let mut next_warning = Duration::ZERO;
    loop {
        let error = match attempt(conn, statements).await {
            Ok(()) => return Ok(()),
            Err(error) => error,
        };
        let locked = error
            .as_database_error()
            .is_some_and(|db| db.code().as_deref() == Some("55P03"));
        if !locked {
            return Err(failure(on, &error));
        }
        let waited = started.elapsed();
        if policy.timeout().is_some_and(|limit| waited >= limit) {
            return Err(EventStoreError::database(format!(
                "gave up after {}s waiting for a lock on events to change its append-only trigger \
                 (ARC_EVENTS_APPEND_ONLY={on}, {SCHEMA_LOCK_TIMEOUT_ENV}): another transaction \
                 that uses events stays open. Let it finish or end it, then start again",
                waited.as_secs(),
            )));
        }
        if waited >= next_warning {
            next_warning = waited + WARN_INTERVAL;
            tracing::warn!(
                waited_secs = waited.as_secs(),
                "waiting for open transactions on events to finish, to change its append-only \
                 trigger (ARC_EVENTS_APPEND_ONLY={on})"
            );
        }
        tokio::time::sleep(PAUSE).await;
    }
}

async fn attempt(conn: &mut sqlx::PgConnection, statements: &str) -> Result<(), sqlx::Error> {
    let mut tx = conn.begin().await?;
    sqlx::query(ATTEMPT_LOCK_TIMEOUT).execute(&mut *tx).await?;
    sqlx::raw_sql(AssertSqlSafe(statements.to_string()))
        .execute(&mut *tx)
        .await?;
    tx.commit().await
}

/// A startup error that names the setting and, for a missing right (42501), which one.
fn failure(on: bool, error: &sqlx::Error) -> EventStoreError {
    let denied = error
        .as_database_error()
        .is_some_and(|db| db.code().as_deref() == Some("42501"));
    let hint = match (denied, on) {
        (false, _) => "",
        (true, true) => {
            ". The database role needs the TRIGGER right on events and CREATE on its schema, and \
             must own events to replace a trigger that was changed or disabled"
        }
        (true, false) => {
            ". Only the owner of events can remove the trigger: start once with that role, or \
             remove it by hand"
        }
    };
    EventStoreError::database(format!(
        "ARC_EVENTS_APPEND_ONLY={on}: could not {} the append-only trigger on events: \
         {error}{hint}. See docs/append-only-events.md",
        if on { "install" } else { "remove" }
    ))
}
