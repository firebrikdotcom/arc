//! The optional trigger that refuses `UPDATE`, `DELETE` and `TRUNCATE` on `events`
//! ([`PostgresEventStore::with_append_only`](crate::PostgresEventStore::with_append_only)).
//! Guide: `docs/append-only-events.md`.
use crate::schema_lock::{describe_events_lock, SchemaLockPolicy, SCHEMA_LOCK_TIMEOUT_ENV};
use crate::sqlx;
use arc_core::event_store::{EventStoreError, EventStoreResult};
use sqlx::{AssertSqlSafe, Connection as _, Row as _};
use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};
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
SELECT quote_ident(n.nspname) AS events_schema, current_database()::text AS database,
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

/// This session's `deadlock_timeout`, in milliseconds. Every role may read it.
const DEADLOCK_TIMEOUT: &str =
    "SELECT setting::bigint FROM pg_settings WHERE name = 'deadlock_timeout'";
const MIN_ATTEMPT: Duration = Duration::from_secs(1);
const MAX_ATTEMPT: Duration = Duration::from_secs(10);
const WARN_INTERVAL: Duration = Duration::from_secs(30);

/// How long one attempt waits for its lock on `events`, and how long appends get between two
/// attempts: new appends queue behind that wait.
///
/// Postgres cancels an autovacuum that is in the way only when the waiting session has waited for
/// its `deadlock_timeout`, so a shorter attempt would lose to it again and again. The limit is for
/// a server with an unusually large value: there appends matter more, and the start waits for the
/// autovacuum to end.
fn attempt_time(deadlock_timeout: Duration) -> Duration {
    (deadlock_timeout + Duration::from_millis(500)).clamp(MIN_ATTEMPT, MAX_ATTEMPT)
}

/// Make the trigger on `events` match `setting`; `None` changes nothing, and logs a trigger that
/// is there. The caller holds the schema lock on `conn`, outside a transaction. When nothing has
/// to change, this takes no lock on `events`.
pub(crate) async fn apply(
    conn: &mut sqlx::PgConnection,
    setting: Option<bool>,
    policy: SchemaLockPolicy,
) -> EventStoreResult<()> {
    let failed = |error| failure(setting, &error);
    let state = sqlx::query(STATE)
        .fetch_one(&mut *conn)
        .await
        .map_err(failed)?;
    let schema: String = state.try_get("events_schema").map_err(failed)?;
    let installed: Option<bool> = state.try_get("installed").map_err(failed)?;
    let present: bool = state.try_get("present").map_err(failed)?;
    let body: Option<String> = state.try_get("body").map_err(failed)?;
    let shared: bool = state.try_get("shared").map_err(failed)?;

    // Written by hand from the guide, it can be indented in another way.
    let same = |body: &str| body.split_whitespace().eq(FUNCTION_BODY.split_whitespace());
    let same_function = body.as_deref().is_some_and(same);
    let Some(on) = setting else {
        let database: String = state.try_get("database").map_err(failed)?;
        if present && !first_time(format!("{database}.{schema}")) {
            return Ok(());
        }
        if installed == Some(true) && same_function {
            tracing::info!(
                schema,
                "ARC_EVENTS_APPEND_ONLY is not set, and the trigger that refuses UPDATE, DELETE \
                 and TRUNCATE on events is still on. To turn it off, set \
                 ARC_EVENTS_APPEND_ONLY=false and start again"
            );
        } else if present {
            tracing::warn!(
                schema,
                "ARC_EVENTS_APPEND_ONLY is not set, and the append-only trigger on events is \
                 there but disabled or changed. Start with ARC_EVENTS_APPEND_ONLY=true to repair \
                 it, or with false to remove it"
            );
        }
        return Ok(());
    };

    let mut statements = Vec::new();
    if on {
        if !same_function {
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

    // Removing a trigger waits for readers too, creating one only for writers.
    let needs_exclusive = present;
    change(conn, on, needs_exclusive, &statements.join(";\n"), policy).await?;
    if on {
        tracing::info!(
            schema,
            "ARC_EVENTS_APPEND_ONLY is true: installed the trigger that refuses UPDATE, DELETE and \
             TRUNCATE on events"
        );
    } else {
        tracing::warn!(
            schema,
            "ARC_EVENTS_APPEND_ONLY is false: removed the trigger that refused UPDATE, DELETE and \
             TRUNCATE on events. If other servers have it on, give every server the same value"
        );
    }
    Ok(())
}

/// Whether this process has not logged the trigger of this `events` table yet: a server sets its
/// stores up once for every aggregate type.
fn first_time(events: String) -> bool {
    static LOGGED: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
    let mut logged = LOGGED.lock().unwrap_or_else(PoisonError::into_inner);
    logged.insert(events)
}

/// Run `statements` in one transaction. They need a lock on `events`, so an open write
/// transaction holds them up: try again with short waits, within the schema lock policy's limit.
async fn change(
    conn: &mut sqlx::PgConnection,
    on: bool,
    needs_exclusive: bool,
    statements: &str,
    policy: SchemaLockPolicy,
) -> EventStoreResult<()> {
    let deadlock_timeout: i64 = sqlx::query_scalar(DEADLOCK_TIMEOUT)
        .fetch_one(&mut *conn)
        .await
        .map_err(|error| failure(Some(on), &error))?;
    let deadlock_timeout = Duration::from_millis(deadlock_timeout.unsigned_abs());
    let wait = attempt_time(deadlock_timeout);
    let hint = if wait <= deadlock_timeout {
        ". Postgres does not cancel an autovacuum for this start, because deadlock_timeout is \
         very long: end it with pg_cancel_backend if you cannot wait"
    } else {
        ""
    };
    let started = Instant::now();
    let mut next_warning = Duration::ZERO;
    loop {
        let error = match attempt(conn, wait, statements).await {
            Ok(()) => return Ok(()),
            Err(error) => error,
        };
        let locked = error
            .as_database_error()
            .is_some_and(|db| db.code().as_deref() == Some("55P03"));
        if !locked {
            return Err(failure(Some(on), &error));
        }
        let waited = started.elapsed();
        let give_up = policy.timeout().is_some_and(|limit| waited >= limit);
        if !give_up && waited < next_warning {
            tokio::time::sleep(wait).await;
            continue;
        }
        let holder = describe_events_lock(conn, needs_exclusive).await;
        if give_up {
            return Err(EventStoreError::database(format!(
                "gave up after {}s waiting for a lock on events to change its append-only trigger \
                 (ARC_EVENTS_APPEND_ONLY={on}, {SCHEMA_LOCK_TIMEOUT_ENV}), held by {holder}. Let that \
                 transaction or maintenance (such as VACUUM) finish or end it, then start \
                 again{hint}",
                waited.as_secs(),
            )));
        }
        next_warning = waited + WARN_INTERVAL;
        tracing::warn!(
            waited_secs = waited.as_secs(),
            holder = %holder,
            "waiting for a lock on events to change its append-only trigger \
             (ARC_EVENTS_APPEND_ONLY={on}), held by {holder}{hint}"
        );
        tokio::time::sleep(wait).await;
    }
}

async fn attempt(
    conn: &mut sqlx::PgConnection,
    wait: Duration,
    statements: &str,
) -> Result<(), sqlx::Error> {
    let mut tx = conn.begin().await?;
    sqlx::query("SELECT set_config('lock_timeout', $1, true)")
        .bind(format!("{}ms", wait.as_millis()))
        .execute(&mut *tx)
        .await?;
    sqlx::raw_sql(AssertSqlSafe(statements.to_string()))
        .execute(&mut *tx)
        .await?;
    tx.commit().await
}

/// A startup error that names the setting and, where the cause is known, what to do.
fn failure(setting: Option<bool>, error: &sqlx::Error) -> EventStoreError {
    let code = error.as_database_error().and_then(|db| db.code());
    let hint = match (code.as_deref(), setting) {
        (Some("42501"), Some(true)) => {
            ". The database role needs the TRIGGER right on events and CREATE on its schema, and \
             must own events (and the function arc_events_append_only) to replace a trigger that \
             was changed or disabled"
        }
        (Some("42501"), Some(false)) => {
            ". Only the owner of events can remove the trigger: start once with that role, or \
             remove it by hand"
        }
        // Another return type, or a procedure or an aggregate.
        (Some("42P13" | "42809"), Some(true)) => {
            ". The schema of events already has a function arc_events_append_only() that is not \
             Arc's: rename it (ALTER ROUTINE arc_events_append_only() RENAME TO ...) or drop it, \
             then start again"
        }
        _ => "",
    };
    let (value, action) = match setting {
        Some(true) => ("ARC_EVENTS_APPEND_ONLY=true", "install"),
        Some(false) => ("ARC_EVENTS_APPEND_ONLY=false", "remove"),
        None => ("ARC_EVENTS_APPEND_ONLY is not set", "look up"),
    };
    EventStoreError::database(format!(
        "{value}: could not {action} the append-only trigger on events: {error}{hint}. See \
         docs/append-only-events.md"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_attempt_outlasts_deadlock_timeout_up_to_a_limit() {
        for (deadlock_timeout, attempt) in [
            (1, 1_000),
            (1_000, 1_500),
            (5_000, 5_500),
            (9_500, 10_000),
            (3_600_000, 10_000),
        ] {
            let time = attempt_time(Duration::from_millis(deadlock_timeout));
            assert_eq!(time, Duration::from_millis(attempt), "{deadlock_timeout}");
        }
    }
}
