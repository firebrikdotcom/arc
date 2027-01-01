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

/// What a start or the removal command does.
#[derive(Clone, Copy)]
enum Action {
    Install,
    Remove,
    /// Only reading, with this setting (`false` or not set).
    Read(Option<bool>),
}

/// The catalog state of the trigger on the `events` table of `search_path`.
struct State {
    schema: String,
    database: String,
    installed: Option<bool>,
    present: bool,
    body: Option<String>,
    shared: bool,
}

impl State {
    async fn read(conn: &mut sqlx::PgConnection, action: Action) -> EventStoreResult<Self> {
        let failed = |error| failure(action, &error);
        let state = sqlx::query(STATE)
            .fetch_one(&mut *conn)
            .await
            .map_err(failed)?;
        Ok(Self {
            schema: state.try_get("events_schema").map_err(failed)?,
            database: state.try_get("database").map_err(failed)?,
            installed: state.try_get("installed").map_err(failed)?,
            present: state.try_get("present").map_err(failed)?,
            body: state.try_get("body").map_err(failed)?,
            shared: state.try_get("shared").map_err(failed)?,
        })
    }

    /// Written by hand from the guide, it can be indented in another way.
    fn same_function(&self) -> bool {
        self.body
            .as_deref()
            .is_some_and(|body| body.split_whitespace().eq(FUNCTION_BODY.split_whitespace()))
    }
}

/// Install or repair the trigger on `events` for `Some(true)`; `false` and `None` change nothing,
/// and log a trigger that is there (the setting only tightens). The caller holds the schema lock
/// on `conn`, outside a transaction. When nothing has to change, this takes no lock on `events`.
pub(crate) async fn apply(
    conn: &mut sqlx::PgConnection,
    setting: Option<bool>,
    policy: SchemaLockPolicy,
) -> EventStoreResult<()> {
    if setting != Some(true) {
        return log(conn, setting).await;
    }
    let state = State::read(conn, Action::Install).await?;
    let schema = &state.schema;
    let mut statements = Vec::new();
    if !state.same_function() {
        statements.push(format!(
            "CREATE OR REPLACE FUNCTION {schema}.arc_events_append_only() RETURNS trigger \
             LANGUAGE plpgsql AS $arc${FUNCTION_BODY}$arc$"
        ));
    }
    if state.installed != Some(true) {
        if state.present {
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
    if statements.is_empty() {
        return Ok(());
    }
    // Replacing a trigger waits for readers too, creating one only for writers.
    let action = Action::Install;
    change(conn, action, state.present, &statements.join(";\n"), policy).await?;
    tracing::info!(
        schema,
        "ARC_EVENTS_APPEND_ONLY is true: installed the trigger that refuses UPDATE, DELETE and \
         TRUNCATE on events"
    );
    Ok(())
}

/// The setting is `false` or not set: only say what is there, once per `events` table.
async fn log(conn: &mut sqlx::PgConnection, setting: Option<bool>) -> EventStoreResult<()> {
    let state = State::read(conn, Action::Read(setting)).await?;
    let schema = &state.schema;
    if !state.present || !first_time(format!("{}.{schema}", state.database)) {
        return Ok(());
    }
    let value = match setting {
        Some(_) => "ARC_EVENTS_APPEND_ONLY is false",
        None => "ARC_EVENTS_APPEND_ONLY is not set",
    };
    if state.installed == Some(true) && state.same_function() {
        if setting.is_some() {
            tracing::warn!(
                schema,
                "{value}, and the trigger that refuses UPDATE, DELETE and TRUNCATE on events is \
                 still on: the setting never removes it. To remove it, run the app's `events \
                 append-only off` command once (docs/append-only-events.md)"
            );
        } else {
            tracing::info!(
                schema,
                "{value}, and the trigger that refuses UPDATE, DELETE and TRUNCATE on events is \
                 still on. To remove it, run the app's `events append-only off` command once \
                 (docs/append-only-events.md)"
            );
        }
    } else {
        tracing::warn!(
            schema,
            "{value}, and the append-only trigger on events is there but disabled or changed. \
             Start with ARC_EVENTS_APPEND_ONLY=true to repair it, or run the app's `events \
             append-only off` command to remove it"
        );
    }
    Ok(())
}

/// Remove Arc's trigger (and its function, unless another trigger uses it); whether there was a
/// trigger. The caller holds the schema lock on `conn`, outside a transaction.
pub(crate) async fn remove(
    conn: &mut sqlx::PgConnection,
    policy: SchemaLockPolicy,
) -> EventStoreResult<bool> {
    let state = State::read(conn, Action::Remove).await?;
    let schema = &state.schema;
    if !state.present {
        return Ok(false);
    }
    let mut statements = vec![format!(
        "DROP TRIGGER arc_events_append_only ON {schema}.events"
    )];
    // An application may use the function for a table of its own.
    if state.body.is_some() && !state.shared {
        statements.push(format!("DROP FUNCTION {schema}.arc_events_append_only()"));
    }
    change(conn, Action::Remove, true, &statements.join(";\n"), policy).await?;
    tracing::warn!(
        schema,
        "events append-only off: removed the trigger that refused UPDATE, DELETE and TRUNCATE on \
         events. A server that starts with ARC_EVENTS_APPEND_ONLY=true installs it again"
    );
    Ok(true)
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
    action: Action,
    needs_exclusive: bool,
    statements: &str,
    policy: SchemaLockPolicy,
) -> EventStoreResult<()> {
    let deadlock_timeout: i64 = sqlx::query_scalar(DEADLOCK_TIMEOUT)
        .fetch_one(&mut *conn)
        .await
        .map_err(|error| failure(action, &error))?;
    let deadlock_timeout = Duration::from_millis(deadlock_timeout.unsigned_abs());
    let wait = attempt_time(deadlock_timeout);
    let hint = if wait <= deadlock_timeout {
        ". Postgres does not cancel an autovacuum for this start, because deadlock_timeout is \
         very long: end it with pg_cancel_backend if you cannot wait"
    } else {
        ""
    };
    let what = match action {
        Action::Install => "ARC_EVENTS_APPEND_ONLY=true",
        _ => "events append-only off",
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
            return Err(failure(action, &error));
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
                 ({what}, {SCHEMA_LOCK_TIMEOUT_ENV}), held by {holder}. Let that transaction or \
                 maintenance (such as VACUUM) finish or end it, then try again{hint}",
                waited.as_secs(),
            )));
        }
        next_warning = waited + WARN_INTERVAL;
        tracing::warn!(
            waited_secs = waited.as_secs(),
            holder = %holder,
            "waiting for a lock on events to change its append-only trigger \
             ({what}), held by {holder}{hint}"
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

/// A startup error that names the setting (or the command) and, where the cause is known, what
/// to do.
fn failure(action: Action, error: &sqlx::Error) -> EventStoreError {
    let code = error.as_database_error().and_then(|db| db.code());
    let hint = match (code.as_deref(), action) {
        (Some("42501"), Action::Install) => {
            ". The database role needs the TRIGGER right on events and CREATE on its schema, and \
             must own events (and the function arc_events_append_only) to replace a trigger that \
             was changed or disabled"
        }
        (Some("42501"), Action::Remove) => {
            ". Only the owner of events can remove the trigger: run the command with that role, \
             or remove it by hand"
        }
        // Another return type, or a procedure or an aggregate.
        (Some("42P13" | "42809"), Action::Install) => {
            ". The schema of events already has a function arc_events_append_only() that is not \
             Arc's: rename it (ALTER ROUTINE arc_events_append_only() RENAME TO ...) or drop it, \
             then start again"
        }
        _ => "",
    };
    let (value, action) = match action {
        Action::Install => ("ARC_EVENTS_APPEND_ONLY=true", "install"),
        Action::Remove => ("events append-only off", "remove"),
        Action::Read(Some(_)) => ("ARC_EVENTS_APPEND_ONLY=false", "look up"),
        Action::Read(None) => ("ARC_EVENTS_APPEND_ONLY is not set", "look up"),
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
