//! The append-only triggers on `events`, on real SQLite files.
use arc_core::audit::AuditMetadata;
use arc_core::event::{Event, NewEvent};
use arc_core::event_store::{AppendRequest, EventStore, EventStoreError, VersionCheck};
use arc_core::snapshot::Snapshot;
use arc_es_sqlite::SqliteEventStore;
use diesel::{connection::SimpleConnection, prelude::*, sql_types};
use std::cell::RefCell;
use std::time::Duration;

const REFUSED: &str =
    "arc: events is append-only (ARC_EVENTS_APPEND_ONLY); see docs/append-only-events.md";

struct Db(std::path::PathBuf);

impl Db {
    /// A file without any table.
    fn empty() -> Self {
        let name = format!("arc-append-only-{}.db", uuid::Uuid::new_v4());
        Self(std::env::temp_dir().join(name))
    }
    fn new() -> Self {
        let db = Self::empty();
        db.exec(include_str!("fixtures/schema.sql"));
        db
    }
    fn url(&self) -> &str {
        self.0.to_str().unwrap()
    }
    /// A connection outside the stores, as another process has.
    fn connect(&self) -> SqliteConnection {
        let mut conn = SqliteConnection::establish(self.url()).unwrap();
        conn.batch_execute("PRAGMA busy_timeout = 5000").unwrap();
        conn
    }
    fn exec(&self, sql: &str) {
        self.connect()
            .batch_execute(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    fn refused(&self, sql: &str) {
        let error = self.connect().batch_execute(sql).expect_err(sql);
        assert_eq!(error.to_string(), REFUSED, "{sql}");
    }
    async fn store(&self) -> SqliteEventStore {
        let store = SqliteEventStore::new(self.url()).await.unwrap();
        store.with_publication_grace(Duration::ZERO)
    }
    /// What a process does at its start with the setting on, off or (`None`) not set.
    async fn start(&self, on: impl Into<Option<bool>>) -> SqliteEventStore {
        let store = self.store().await;
        store.apply_append_only(on).await.unwrap();
        store
    }
    fn number(&self, sql: &str) -> i64 {
        #[derive(QueryableByName)]
        struct Number {
            #[diesel(sql_type = sql_types::BigInt)]
            n: i64,
        }
        diesel::sql_query(sql)
            .get_result::<Number>(&mut self.connect())
            .unwrap()
            .n
    }
    fn triggers(&self) -> i64 {
        self.number(
            "SELECT count(*) AS n FROM sqlite_master WHERE type = 'trigger' \
             AND tbl_name = 'events' AND name LIKE 'arc\\_events\\_no\\_%' ESCAPE '\\'",
        )
    }
    fn events(&self) -> i64 {
        self.number("SELECT count(*) AS n FROM events")
    }
    /// Goes up with every schema change.
    fn schema_version(&self) -> i64 {
        self.number("SELECT schema_version AS n FROM pragma_schema_version")
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.url()));
        }
    }
}

fn request(id: &str, sequence: i64) -> AppendRequest<'_> {
    let event = Event::new(NewEvent {
        aggregate_type: "Account",
        aggregate_id: id,
        sequence,
        event_type: "Deposited",
        payload: serde_json::json!({ "n": sequence }),
    })
    .with_audit(AuditMetadata::system());
    AppendRequest::new(
        "Account",
        id,
        match sequence {
            1 => VersionCheck::New,
            n => VersionCheck::Expected(n - 1),
        },
        vec![event],
    )
    .with_snapshot(Some(Snapshot::new(
        id,
        "Account",
        sequence,
        serde_json::json!({ "n": sequence }),
    )))
    .with_queue_publication(true)
}

/// A row that has the `event_id` of a stored one.
fn duplicate(verb: &str) -> String {
    format!(
        "{verb} INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, \
         payload, timestamp, actor_id, timestamp_utc_us, correlation_id) \
         SELECT event_id, aggregate_type, aggregate_id, sequence, 'Replaced', payload, timestamp, \
         actor_id, timestamp_utc_us, correlation_id FROM events WHERE true"
    )
}

#[tokio::test]
async fn append_only_is_off_by_default() {
    let db = Db::new();
    let store = db.store().await;
    store.append_request(request("a", 1)).await.unwrap();
    assert_eq!(db.triggers(), 0);
    db.exec("UPDATE events SET actor_id = 'x'; DELETE FROM events");
}

/// Not set and `false` mean: never install, never remove. So one process that has it on is
/// enough, whatever the order of the starts, and only the command removes the triggers.
#[tokio::test]
async fn only_true_changes_the_triggers() {
    let db = Db::new();
    for (setting, triggers) in [
        (None, 0),
        (Some(false), 0),
        (Some(true), 2),
        (None, 2),
        (Some(false), 2),
        (Some(true), 2),
    ] {
        db.start(setting).await;
        assert_eq!(db.triggers(), triggers, "{setting:?}");
    }
    assert!(db.store().await.remove_append_only().await.unwrap());
    assert_eq!(db.triggers(), 0);
    assert!(!db.store().await.remove_append_only().await.unwrap());
    for setting in [None, Some(false)] {
        db.start(setting).await;
        assert_eq!(db.triggers(), 0, "{setting:?}");
    }
    // It repairs nothing either, and needs no `events` table.
    db.start(true).await;
    db.exec("DROP TRIGGER arc_events_no_delete");
    db.start(None).await;
    assert_eq!(db.triggers(), 1);
    Db::empty().start(None).await;
}

#[tokio::test]
async fn append_only_refuses_update_and_delete() {
    let db = Db::new();
    db.start(true).await;
    assert_eq!(db.triggers(), 2);
    let store = db.store().await;
    store.append_request(request("a", 1)).await.unwrap();
    // A table that would delete events through a foreign key.
    db.exec(
        "CREATE TABLE tenants (id INTEGER PRIMARY KEY); INSERT INTO tenants VALUES (1); \
         ALTER TABLE events ADD COLUMN tenant INTEGER REFERENCES tenants ON DELETE CASCADE",
    );
    db.exec(
        "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, event_type, \
         payload, timestamp, actor_id, timestamp_utc_us, correlation_id, tenant) \
         VALUES ('t', 'Tenant', 't', 1, 'Created', '{}', 0, 'x', 0, 'x', 1)",
    );
    for sql in [
        "UPDATE events SET actor_id = 'x'",
        "UPDATE OR REPLACE events SET actor_id = 'x'",
        "DELETE FROM events",
        "DELETE FROM events WHERE sequence = 1",
        "PRAGMA foreign_keys = ON; DELETE FROM tenants",
        &format!(
            "{} ON CONFLICT (event_id) DO UPDATE SET actor_id = 'x'",
            duplicate("INSERT")
        ),
        &format!("PRAGMA recursive_triggers = ON; {}", duplicate("REPLACE")),
    ] {
        db.refused(sql);
    }
    db.exec(&duplicate("INSERT OR IGNORE"));
    assert_eq!(db.events(), 2);
    assert_eq!(store.load("a").await.unwrap()[0].event_type, "Deposited");
}

/// The documented limit: SQLite runs no delete trigger for a replaced row by default.
#[tokio::test]
async fn replace_into_is_not_refused_without_recursive_triggers() {
    let db = Db::new();
    let store = db.start(true).await;
    store.append_request(request("a", 1)).await.unwrap();
    db.exec(&duplicate("REPLACE"));
    assert_eq!(store.load("a").await.unwrap()[0].event_type, "Replaced");
    // Also with a new id, for the same place in the stream.
    db.exec(
        &duplicate("REPLACE")
            .replace("SELECT event_id", "SELECT 'new-' || event_id")
            .replace("'Replaced'", "'Again'"),
    );
    let types = "SELECT count(*) AS n FROM events WHERE event_type = 'Again'";
    assert_eq!((db.events(), db.number(types)), (1, 1));
}

#[tokio::test]
async fn append_only_allows_appends_acks_snapshots() {
    let db = Db::new();
    let store = db.start(true).await;
    store.append_request(request("a", 1)).await.unwrap();
    store
        .append_batch(vec![request("a", 2), request("b", 1)])
        .await
        .unwrap();
    assert_eq!(db.events(), 3);
    let snapshot = store.load_snapshot_for("Account", "a").await.unwrap();
    assert_eq!(snapshot.unwrap().version, 2);

    // Refused appends keep their own errors.
    let mut again = request("c", 1);
    again.events[0].event_id = store.load("b").await.unwrap()[0].event_id;
    let error = store.append_request(again).await.unwrap_err();
    assert!(
        matches!(error, EventStoreError::DuplicateEvent { .. }),
        "{error:?}"
    );
    let error = store.append_request(request("a", 1)).await.unwrap_err();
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
async fn the_command_removes_only_arcs_triggers() {
    let db = Db::new();
    let store = db.start(true).await;
    store.append_request(request("a", 1)).await.unwrap();
    db.exec(
        "CREATE TABLE audit (n INTEGER); CREATE TRIGGER app_note AFTER UPDATE ON events \
         BEGIN INSERT INTO audit VALUES (1); END; \
         CREATE TRIGGER arc_events_no_updates AFTER UPDATE ON events \
         BEGIN INSERT INTO audit VALUES (2); END",
    );
    db.start(false).await;
    db.refused("UPDATE events SET actor_id = 'x'");
    store.remove_append_only().await.unwrap();
    db.exec("UPDATE events SET actor_id = 'x'");
    assert_eq!(db.number("SELECT count(*) AS n FROM audit"), 2);
    db.start(true).await;
    db.refused("UPDATE events SET actor_id = 'y'");
    store.remove_append_only().await.unwrap();
    db.exec("DELETE FROM events");
}

/// A second start writes nothing, and does not wait for a writer.
#[tokio::test]
async fn matching_state_only_reads() {
    for on in [Some(false), Some(true), None] {
        let db = Db::new();
        db.start(on.unwrap_or(true)).await;
        let version = db.schema_version();
        let mut writer = db.connect();
        writer.batch_execute("BEGIN IMMEDIATE").unwrap();
        db.start(on).await;
        writer.batch_execute("ROLLBACK").unwrap();
        assert_eq!(db.schema_version(), version);
    }
}

/// A trigger that somebody replaced works again after a start.
#[tokio::test]
async fn a_start_repairs_a_changed_trigger() {
    let db = Db::new();
    let store = db.start(true).await;
    store.append_request(request("a", 1)).await.unwrap();
    db.exec(
        "DROP TRIGGER arc_events_no_delete; DROP TRIGGER arc_events_no_update; \
         CREATE TRIGGER arc_events_no_update BEFORE UPDATE ON events BEGIN SELECT 1; END; \
         UPDATE events SET actor_id = 'x'",
    );
    db.start(true).await;
    db.refused("UPDATE events SET actor_id = 'x'");
    db.refused("DELETE FROM events");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_starts_install_once() {
    let db = Db::new();
    for on in [true, false, true] {
        let mut starts = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let store = db.store().await;
            starts.spawn(async move {
                match on {
                    true => store.apply_append_only(true).await,
                    false => store.remove_append_only().await.map(drop),
                }
            });
        }
        while let Some(start) = starts.join_next().await {
            start.unwrap().unwrap();
        }
        assert_eq!(db.triggers(), if on { 2 } else { 0 });
    }
}

/// Another process installs the triggers while this one waits for the write lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_that_lost_the_race_finds_nothing_to_do() {
    #[derive(QueryableByName)]
    struct Sql {
        #[diesel(sql_type = sql_types::Text)]
        sql: String,
    }
    let done = Db::new();
    done.start(true).await;
    let creates = diesel::sql_query("SELECT sql FROM sqlite_master WHERE type = 'trigger'")
        .load::<Sql>(&mut done.connect())
        .unwrap();

    let db = Db::new();
    let mut other = db.connect();
    other.batch_execute("BEGIN IMMEDIATE").unwrap();
    for create in creates {
        other.batch_execute(&create.sql).unwrap();
    }
    let store = db.store().await;
    let start = tokio::spawn(async move { store.apply_append_only(true).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!start.is_finished());
    other.batch_execute("COMMIT").unwrap();
    start.await.unwrap().unwrap();
    assert_eq!(db.triggers(), 2);
}

#[tokio::test]
async fn failures_name_the_setting() {
    let db = Db::empty();
    let error = db.store().await.apply_append_only(true).await.unwrap_err();
    let error = error.to_string();
    assert!(error.contains("ARC_EVENTS_APPEND_ONLY=true"), "{error}");
    assert!(error.contains("run the migrations first"), "{error}");
    db.start(false).await;

    // A process that may only read starts when the setting is not set.
    let db = Db::new();
    let read_only = format!("file:{}?mode=ro", db.url());
    let store = SqliteEventStore::new(&read_only).await.unwrap();
    store.apply_append_only(None).await.unwrap();
    store.apply_append_only(false).await.unwrap();
    assert!(!store.remove_append_only().await.unwrap());
    let error = store.apply_append_only(true).await.unwrap_err().to_string();
    assert!(error.contains("ARC_EVENTS_APPEND_ONLY=true"), "{error}");
    assert!(error.contains("readonly database"), "{error}");
    db.start(true).await;
    let error = store.remove_append_only().await.unwrap_err().to_string();
    assert!(error.contains("events append-only off"), "{error}");
    assert!(error.contains("readonly database"), "{error}");
}

/// Every migration of the repository, up, all the way down and up again, with the triggers put
/// back after each one, as a start between two upgrades does.
#[tokio::test]
async fn migrations_run_with_the_triggers_present() {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../../migrations");
    let mut migrations: Vec<_> = std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.join("up.sql").exists())
        .collect();
    migrations.sort();
    let mut steps: Vec<_> = migrations.iter().map(|path| path.join("up.sql")).collect();
    steps.extend(migrations.iter().rev().map(|path| path.join("down.sql")));
    steps.extend(migrations.iter().map(|path| path.join("up.sql")));

    let db = Db::empty();
    let store = db.store().await;
    let mut with_triggers = 0;
    for step in steps {
        if db.number("SELECT count(*) AS n FROM sqlite_master WHERE name = 'events'") == 1 {
            let audited = "SELECT count(*) AS n FROM pragma_table_info('events') \
                           WHERE name = 'actor_id'";
            let (columns, values) = match db.number(audited) {
                1 => (
                    ", actor_id, timestamp_utc_us, correlation_id",
                    ", 'x', 0, 'x'",
                ),
                _ => ("", ""),
            };
            db.exec(&format!(
                "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, \
                 event_type, payload, timestamp{columns}) SELECT hex(randomblob(16)), 'T', \
                 hex(randomblob(16)), 1, 'E', '{{}}', 0{values}"
            ));
        }
        with_triggers += i64::from(db.triggers() == 2);
        let sql = std::fs::read_to_string(&step).unwrap();
        db.connect()
            .transaction(|conn| conn.batch_execute(&sql))
            .unwrap_or_else(|error| panic!("{}: {error}", step.display()));
        if let Err(error) = store.apply_append_only(true).await {
            let error = error.to_string();
            assert!(error.contains("run the migrations first"), "{error}");
        }
    }
    assert!(with_triggers > 20, "{with_triggers}");
    db.refused("UPDATE events SET actor_id = 'x'");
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
async fn changes_and_triggers_that_stay_are_logged() {
    tracing::subscriber::set_global_default(Log).unwrap();
    let db = Db::new();
    for (on, expected) in [
        (None, None),
        (
            Some(true),
            Some("INFO ARC_EVENTS_APPEND_ONLY is true: installed"),
        ),
        (Some(true), None),
        (
            None,
            Some("INFO ARC_EVENTS_APPEND_ONLY is not set, and the triggers"),
        ),
        // Once in a process: a server builds its stores for every aggregate type.
        (None, None),
        (Some(false), None),
    ] {
        db.start(on).await;
        let lines = LINES.take();
        assert_eq!(lines.len(), usize::from(expected.is_some()), "{lines:?}");
        assert!(
            expected.is_none_or(|text| lines[0].starts_with(text)),
            "{lines:?}"
        );
    }
    // `false` keeps them, and says how to remove them.
    let db = Db::new();
    db.start(true).await;
    LINES.take();
    db.start(false).await;
    let lines = LINES.take();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].starts_with("WARN ARC_EVENTS_APPEND_ONLY is false, and the triggers")
            && lines[0].contains("`events append-only off`"),
        "{lines:?}"
    );
    db.store().await.remove_append_only().await.unwrap();
    let lines = LINES.take();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].starts_with("WARN events append-only off: removed"),
        "{lines:?}"
    );
}

/// The SQL that the guide gives to apps without another Arc process is what Arc installs.
#[tokio::test]
async fn the_documented_sql_matches() {
    let guide = include_str!("guides/append-only-events.md");
    let sql = guide
        .split("```sql")
        .filter_map(|block| block.split("```").next())
        .find(|block| block.contains("CREATE TRIGGER arc_events_no_update"))
        .unwrap();
    let db = Db::new();
    db.exec(sql);
    let version = db.schema_version();
    db.start(true).await;
    assert_eq!((db.schema_version(), db.triggers()), (version, 2));
}
