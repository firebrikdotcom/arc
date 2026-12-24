//! The append-only trigger on `events`, on a live Postgres (`ARC_POSTGRES_TEST_DATABASE_URL`);
//! the tests skip when it is not set. Serial: the schema lock is one for the whole database, so
//! starts of tests side by side would wait for each other.
use arc_core::audit::AuditMetadata;
use arc_core::event::{Event, NewEvent};
use arc_core::event_store::{AppendRequest, EventStore, EventStoreError, VersionCheck};
use arc_core::snapshot::Snapshot;
use arc_es_postgres::{PostgresEventStore, SchemaLockPolicy};
use serial_test::serial;
use sqlx_core::{query_scalar::query_scalar, raw_sql::raw_sql, sql_str::AssertSqlSafe};
use sqlx_postgres::PgPool;
use std::cell::RefCell;
use std::time::{Duration, Instant};

const REFUSED: &str =
    "arc: events is append-only (ARC_EVENTS_APPEND_ONLY); see docs/append-only-events.md";

/// A schema of its own, dropped at the end. Its name needs quoting.
struct Pg {
    base: String,
    schema: String,
    admin: PgPool,
}

impl Pg {
    async fn new() -> Option<Self> {
        let Ok(base) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
            eprintln!("skipped: no live database configured");
            return None;
        };
        let schema = format!("Arc_append_only_{}", uuid::Uuid::new_v4().simple());
        let setup = PostgresEventStore::new(&base).await.unwrap();
        run(setup.pool(), &format!("CREATE SCHEMA \"{schema}\"")).await;
        let mut db = Self {
            base,
            schema,
            admin: setup.pool().clone(),
        };
        db.admin = db.store().await.pool().clone();
        Some(db)
    }

    fn url(&self, options: &str) -> String {
        let separator = if self.base.contains('?') { '&' } else { '?' };
        let (base, schema) = (&self.base, &self.schema);
        format!("{base}{separator}options=-csearch_path%3D%22{schema}%22{options}")
    }

    /// A new store with its own connections, as another server has.
    async fn store(&self) -> PostgresEventStore {
        let store = PostgresEventStore::new(&self.url("")).await.unwrap();
        store.with_publication_grace(Duration::ZERO)
    }

    /// What a server does at its start with the setting on or off.
    async fn start(&self, on: bool) -> PostgresEventStore {
        let store = self.store().await.with_append_only(on);
        store.initialize_schema().await.unwrap();
        store
    }

    async fn exec(&self, sql: &str) {
        run(&self.admin, sql).await;
    }

    async fn refused(&self, sql: &str) {
        let error = raw_sql(AssertSqlSafe(sql.to_string()))
            .execute(&self.admin)
            .await
            .expect_err(sql);
        let error = error.as_database_error().unwrap();
        assert_eq!(error.message(), REFUSED, "{sql}");
        assert_eq!(error.code().as_deref(), Some("23000"), "{sql}");
    }

    async fn count(&self, sql: &str) -> i64 {
        query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM {sql}")))
            .fetch_one(&self.admin)
            .await
            .unwrap()
    }

    /// Arc's enabled triggers on this schema's `events`.
    async fn triggers(&self) -> i64 {
        self.count(
            "pg_trigger WHERE tgrelid = 'events'::regclass \
             AND tgname = 'arc_events_append_only' AND tgenabled = 'O'",
        )
        .await
    }

    async fn functions(&self) -> i64 {
        self.count(
            "pg_proc WHERE proname = 'arc_events_append_only' \
             AND pronamespace = quote_ident(current_schema())::regnamespace",
        )
        .await
    }
}

impl Drop for Pg {
    fn drop(&mut self) {
        let (base, schema) = (self.base.clone(), self.schema.clone());
        // Its own runtime: the test's cannot block here.
        let _ = std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let admin = PostgresEventStore::new(&base).await.unwrap();
                // A failed test can leave a transaction open.
                let sql =
                    format!("SET lock_timeout = '5s'; DROP SCHEMA IF EXISTS \"{schema}\" CASCADE");
                let _ = raw_sql(AssertSqlSafe(sql)).execute(admin.pool()).await;
            });
        })
        .join();
    }
}

async fn run(pool: &PgPool, sql: &str) {
    raw_sql(AssertSqlSafe(sql.to_string()))
        .execute(pool)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn event(id: &str, sequence: i64) -> Event {
    Event::new(NewEvent {
        aggregate_type: "Account",
        aggregate_id: id,
        sequence,
        event_type: "Deposited",
        payload: serde_json::json!({ "n": sequence }),
    })
    .with_audit(AuditMetadata::system())
}

fn request(id: &str, sequence: i64, snapshot: bool) -> AppendRequest<'_> {
    AppendRequest {
        aggregate_type: "Account",
        aggregate_id: id,
        version_check: match sequence {
            1 => VersionCheck::New,
            n => VersionCheck::Expected(n - 1),
        },
        events: vec![event(id, sequence)],
        snapshot: snapshot.then(|| Snapshot {
            aggregate_type: "Account".into(),
            aggregate_id: id.into(),
            version: sequence,
            state: serde_json::json!({ "n": sequence }),
            created_at: 0,
        }),
        queue_publication: true,
        personal: Vec::new(),
    }
}

async fn append(store: &PostgresEventStore, id: &str, sequence: i64) {
    store
        .append_request(request(id, sequence, false))
        .await
        .unwrap();
}

#[tokio::test]
#[serial]
async fn append_only_is_off_by_default() {
    let Some(db) = Pg::new().await else { return };
    let store = db.store().await;
    store.initialize_schema().await.unwrap();
    append(&store, "a", 1).await;
    assert_eq!((db.triggers().await, db.functions().await), (0, 0));
    db.exec("UPDATE events SET actor_id = 'x'; DELETE FROM events; TRUNCATE events CASCADE")
        .await;

    // A store that was not told leaves the database as another process set it.
    db.start(true).await;
    store.initialize_schema().await.unwrap();
    assert_eq!(db.triggers().await, 1);
}

#[tokio::test]
#[serial]
async fn append_only_refuses_update_delete_truncate() {
    let Some(db) = Pg::new().await else { return };
    let store = db.start(true).await;
    append(&store, "a", 1).await;
    // Other tables that would change `events` through a foreign key.
    db.exec(
        "ALTER TABLE events ADD COLUMN tenant INT; CREATE TABLE tenants (id INT PRIMARY KEY); \
         ALTER TABLE events ADD FOREIGN KEY (tenant) REFERENCES tenants ON DELETE CASCADE; \
         INSERT INTO tenants VALUES (1), (2)",
    )
    .await;
    let copy = "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, \
                payload, \"timestamp\", tenant) \
                SELECT event_id, 'Copy', aggregate_id, sequence, event_type, payload, 0, 1 FROM events";
    for sql in [
        "UPDATE events SET actor_id = 'x'",
        "UPDATE events SET actor_id = 'x' WHERE false",
        "DELETE FROM events",
        "TRUNCATE events CASCADE",
        "TRUNCATE tenants CASCADE",
        "DELETE FROM tenants WHERE id = 1",
        &format!("{copy} ON CONFLICT (event_id) DO UPDATE SET actor_id = 'x'"),
        "MERGE INTO events USING tenants ON events.id = tenants.id \
         WHEN MATCHED THEN UPDATE SET actor_id = 'x'",
    ] {
        db.refused(sql).await;
    }
    db.exec(&format!("{copy} ON CONFLICT (event_id) DO NOTHING"))
        .await;
    db.exec("SELECT * FROM events FOR UPDATE").await;
    assert_eq!(store.load("a").await.unwrap().len(), 1);
    assert_eq!(db.count("tenants").await, 2);
}

#[tokio::test]
#[serial]
async fn append_only_allows_appends_acks_snapshots() {
    let Some(db) = Pg::new().await else { return };
    let store = db.start(true).await;
    store.append_request(request("a", 1, true)).await.unwrap();
    store
        .append_batch(vec![request("a", 2, true), request("b", 1, true)])
        .await
        .unwrap();
    assert_eq!(db.count("events").await, 3);
    let snapshot = store.load_snapshot_for("Account", "a").await.unwrap();
    assert_eq!(snapshot.unwrap().version, 2);

    // Refused appends keep their own errors.
    let mut again = request("c", 1, false);
    again.events = store.load("b").await.unwrap();
    again.events[0].aggregate_id = "c".into();
    let error = store.append_request(again).await.unwrap_err();
    assert!(
        matches!(error, EventStoreError::DuplicateEvent { .. }),
        "{error:?}"
    );
    let error = store
        .append_request(request("a", 1, false))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            EventStoreError::ConcurrencyConflict { .. } | EventStoreError::InvalidSequence { .. }
        ),
        "{error:?}"
    );

    // The publication bookkeeping moves, also from another process.
    let relay = db.store().await;
    let pending = relay.pending_publications("Account", 10).await.unwrap();
    assert_eq!(pending.len(), 3);
    let ids: Vec<_> = pending.iter().map(|event| event.event_id).collect();
    relay.acknowledge_publications(&ids).await.unwrap();
    relay.flush_publication_cursor().await.unwrap();
    let pending = db.store().await.pending_publications("Account", 10).await;
    assert!(pending.unwrap().is_empty());
}

#[tokio::test]
#[serial]
async fn turning_off_removes_only_arcs_trigger_at_next_start() {
    let Some(db) = Pg::new().await else { return };
    let store = db.start(true).await;
    append(&store, "a", 1).await;
    db.exec(
        "CREATE TABLE audit (n INT); \
         CREATE FUNCTION app_note() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN INSERT INTO audit VALUES (1); RETURN NULL; END $$; \
         CREATE TRIGGER app_note AFTER UPDATE ON events \
         FOR EACH STATEMENT EXECUTE FUNCTION app_note(); \
         CREATE TABLE ledger (n INT); INSERT INTO ledger VALUES (1); \
         CREATE TRIGGER arc_events_append_only BEFORE DELETE ON ledger \
         FOR EACH STATEMENT EXECUTE FUNCTION arc_events_append_only()",
    )
    .await;

    // The application used Arc's function for its own table: that keeps working.
    db.start(false).await;
    assert_eq!((db.triggers().await, db.functions().await), (0, 1));
    db.exec("UPDATE events SET actor_id = 'x'").await;
    assert_eq!(db.count("audit").await, 1);
    db.refused("DELETE FROM ledger").await;

    db.start(true).await;
    db.refused("UPDATE events SET actor_id = 'x'").await;
    db.exec("DROP TABLE ledger").await;
    db.start(false).await;
    assert_eq!((db.triggers().await, db.functions().await), (0, 0));
    db.exec("DELETE FROM events").await;
}

/// A trigger that somebody disabled, or whose function they emptied, works again after a start.
#[tokio::test]
#[serial]
async fn a_start_repairs_a_changed_trigger() {
    let Some(db) = Pg::new().await else { return };
    append(&db.start(true).await, "a", 1).await;
    for sabotage in [
        "ALTER TABLE events DISABLE TRIGGER arc_events_append_only",
        "CREATE OR REPLACE FUNCTION arc_events_append_only() RETURNS trigger LANGUAGE plpgsql \
         AS $$ BEGIN RETURN NULL; END $$",
        "DROP TRIGGER arc_events_append_only ON events; \
         CREATE TRIGGER arc_events_append_only BEFORE UPDATE OF payload ON events \
         FOR EACH STATEMENT EXECUTE FUNCTION arc_events_append_only()",
    ] {
        db.exec(sabotage).await;
        db.exec("UPDATE events SET actor_id = 'x'").await;
        db.start(true).await;
        db.refused("UPDATE events SET actor_id = 'x'").await;
        db.refused("TRUNCATE events CASCADE").await;
    }
}

/// `events` as Arc created it before 0.6, with the trigger already there: JSONB payload, the old
/// unique key and stream index, and publication markers.
#[tokio::test]
#[serial]
async fn append_only_survives_schema_upgrade() {
    let Some(db) = Pg::new().await else { return };
    append(&db.start(true).await, "a", 1).await;
    db.exec(
        "ALTER TABLE events ALTER COLUMN payload TYPE JSONB USING payload::jsonb; \
         ALTER TABLE events DROP CONSTRAINT events_aggregate_type_aggregate_id_sequence_key; \
         ALTER TABLE events ADD CONSTRAINT events_aggregate_id_sequence_key \
         UNIQUE (aggregate_id, sequence); \
         DROP INDEX idx_events_aggregate, idx_events_type_id, idx_events_type; \
         CREATE INDEX idx_events_aggregate ON events (aggregate_id, sequence); \
         DELETE FROM event_publication_cursors; \
         INSERT INTO event_publications SELECT event_id FROM events; DROP TABLE snapshots",
    )
    .await;
    assert_eq!(db.triggers().await, 1);

    let store = db.start(true).await;
    db.refused("DELETE FROM events").await;
    assert_eq!(db.count("event_publications").await, 0);
    let json = "information_schema.columns WHERE table_schema = current_schema() \
                AND table_name = 'events' AND column_name = 'payload' AND data_type = 'json'";
    assert_eq!(db.count(json).await, 1);
    let key = "pg_constraint WHERE conrelid = 'events'::regclass \
               AND conname = 'events_aggregate_type_aggregate_id_sequence_key'";
    assert_eq!(db.count(key).await, 1);
    append(&store, "a", 2).await;
    let pending = store.pending_publications("Account", 10).await.unwrap();
    assert_eq!(pending.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn concurrent_starts_install_one_trigger() {
    let Some(db) = Pg::new().await else { return };
    // An empty database, then different settings, then the same again.
    for settings in [
        [true; 8],
        [true, false, true, false, true, false, true, false],
        [true; 8],
    ] {
        let mut starts = tokio::task::JoinSet::new();
        for on in settings {
            let store = db.store().await.with_append_only(on);
            starts.spawn(async move { store.initialize_schema().await });
        }
        while let Some(start) = starts.join_next().await {
            start.unwrap().unwrap();
        }
        // The last one decides, and never leaves half of it.
        let state = (db.triggers().await, db.functions().await);
        assert!(state == (1, 1) || state == (0, 0), "{state:?}");
        if settings == [true; 8] {
            assert_eq!(state, (1, 1));
        }
    }
    db.start(false).await;
    assert_eq!(db.triggers().await, 0);
}

#[tokio::test]
#[serial]
async fn matching_state_takes_no_table_lock() {
    let Some(db) = Pg::new().await else { return };
    for on in [false, true] {
        append(&db.start(on).await, if on { "b" } else { "a" }, 1).await;
        // The strongest lock that an append takes, and one stronger than any reader's.
        for lock in ["ROW EXCLUSIVE", "SHARE ROW EXCLUSIVE"] {
            let mut writer = db.admin.begin().await.unwrap();
            let sql = format!("LOCK TABLE events IN {lock} MODE");
            raw_sql(AssertSqlSafe(sql))
                .execute(&mut *writer)
                .await
                .unwrap();
            let start = tokio::time::timeout(Duration::from_secs(5), db.start(on)).await;
            writer.rollback().await.unwrap();
            assert!(start.is_ok(), "on={on}: the start waited behind {lock}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn a_change_waits_for_open_writers_and_lets_appends_through() {
    let Some(db) = Pg::new().await else { return };
    let app = db.start(false).await;
    let mut writer = db.admin.begin().await.unwrap();
    raw_sql("LOCK TABLE events IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await
        .unwrap();

    let limit = SchemaLockPolicy::default().with_timeout(Some(Duration::from_secs(1)));
    let limited = db.store().await.with_append_only(true);
    let error = limited
        .with_schema_lock_policy(limit)
        .initialize_schema()
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("ARC_EVENTS_APPEND_ONLY=true"), "{error}");
    assert!(error.contains("lock on events"), "{error}");

    let store = db.store().await.with_append_only(true);
    let start = tokio::spawn(async move { store.initialize_schema().await });
    let started = Instant::now();
    for sequence in 1..=6 {
        append(&app, "a", sequence).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // Each append waited for at most one attempt.
    assert!(started.elapsed() < Duration::from_secs(12));
    assert!(!start.is_finished());
    writer.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), start)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    db.refused("DELETE FROM events").await;
}

/// A role that may use the tables but not change them: starting fails and says why.
#[tokio::test]
#[serial]
async fn a_role_without_rights_gets_a_clear_error() {
    let Some(db) = Pg::new().await else { return };
    db.start(false).await;
    let role = format!("arc_app_{}", uuid::Uuid::new_v4().simple());
    let schema = &db.schema;
    db.exec(&format!(
        "CREATE ROLE {role}; GRANT USAGE, CREATE ON SCHEMA \"{schema}\" TO {role}; \
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA \"{schema}\" TO {role}; \
         GRANT USAGE ON ALL SEQUENCES IN SCHEMA \"{schema}\" TO {role}"
    ))
    .await;
    let start = async |on: bool| {
        let store = PostgresEventStore::new(&db.url(&format!("%20-crole%3D{role}")))
            .await
            .unwrap()
            .with_append_only(on);
        let result = store.initialize_schema().await;
        store.pool().close().await;
        result.map_err(|error| error.to_string())
    };
    let install = start(true).await;
    let nothing_to_remove = start(false).await;
    db.start(true).await;
    let already_there = start(true).await;
    let remove = start(false).await;
    let left = db.triggers().await;
    db.exec(&format!("DROP OWNED BY {role}; DROP ROLE {role}"))
        .await;

    let install = install.unwrap_err();
    assert!(install.contains("ARC_EVENTS_APPEND_ONLY=true"), "{install}");
    assert!(install.contains("permission denied"), "{install}");
    assert!(install.contains("needs the TRIGGER right"), "{install}");
    let remove = remove.unwrap_err();
    assert!(remove.contains("ARC_EVENTS_APPEND_ONLY=false"), "{remove}");
    assert!(remove.contains("Only the owner"), "{remove}");
    nothing_to_remove.unwrap();
    already_there.unwrap();
    assert_eq!(left, 1);
}

/// The first schema of the search path that exists, like `"$user", public`. Another `events` in
/// the same database stays as it is.
#[tokio::test]
#[serial]
async fn trigger_goes_to_the_resolved_schema() {
    let (Some(events), Some(other)) = (Pg::new().await, Pg::new().await) else {
        return;
    };
    events.start(false).await;
    other.start(false).await;
    let url = other.url("").replace(
        &format!("%22{}%22", other.schema),
        &format!(
            "no_such_schema,%22{}%22,%22{}%22",
            events.schema, other.schema
        ),
    );
    for on in [true, false] {
        let store = PostgresEventStore::new(&url).await.unwrap();
        let store = store.with_append_only(on);
        store.initialize_schema().await.unwrap();
        let present = i64::from(on);
        let state = (events.triggers().await, events.functions().await);
        assert_eq!(state, (present, present));
        assert_eq!((other.triggers().await, other.functions().await), (0, 0));
    }
}

thread_local! {
    /// This thread's log lines about the setting, with their level.
    static LINES: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

struct Log;

impl tracing::Subscriber for Log {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::INFO
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Line(String);
        impl tracing::field::Visit for Line {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut line = Line(String::new());
        event.record(&mut line);
        if line.0.contains("ARC_EVENTS_APPEND_ONLY") {
            let line = format!("{} {}", event.metadata().level(), line.0);
            LINES.with_borrow_mut(|lines| lines.push(line));
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
#[serial]
async fn only_a_change_is_logged() {
    let Some(db) = Pg::new().await else { return };
    // For the whole process: the tests beside this one would switch off a local one.
    tracing::subscriber::set_global_default(Log).unwrap();
    for (on, expected) in [
        (false, None),
        (true, Some("INFO ARC_EVENTS_APPEND_ONLY is on: installed")),
        (true, None),
        (false, Some("WARN ARC_EVENTS_APPEND_ONLY is off: removed")),
        (false, None),
    ] {
        db.start(on).await;
        let lines = LINES.take();
        assert_eq!(lines.len(), usize::from(expected.is_some()), "{lines:?}");
        assert!(
            expected.is_none_or(|text| lines[0].starts_with(text)),
            "{lines:?}"
        );
    }
}

/// The SQL that the guide gives to apps without another Arc process is what Arc installs.
#[tokio::test]
#[serial]
async fn the_documented_sql_matches() {
    let guide = include_str!("../../../docs/append-only-events.md");
    let sql = guide
        .split("```sql")
        .filter_map(|block| block.split("```").next())
        .find(|block| block.contains("CREATE FUNCTION arc_events_append_only"))
        .unwrap();
    let Some(db) = Pg::new().await else { return };
    db.start(false).await;
    db.exec(sql).await;
    let versions = "pg_proc p JOIN pg_trigger t ON t.tgfoid = p.oid \
                    WHERE t.tgrelid = 'events'::regclass \
                    AND p.xmin::text || '/' || t.xmin::text = ";
    let state: String = query_scalar(
        "SELECT p.xmin::text || '/' || t.xmin::text FROM pg_proc p \
         JOIN pg_trigger t ON t.tgfoid = p.oid WHERE t.tgrelid = 'events'::regclass",
    )
    .fetch_one(&db.admin)
    .await
    .unwrap();
    db.start(true).await;
    assert_eq!(db.count(&format!("{versions}'{state}'")).await, 1);
    db.refused("DELETE FROM events").await;
}
