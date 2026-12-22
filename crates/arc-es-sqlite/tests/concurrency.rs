//! Real rollback-journal files, independent connections and coordinated starts.
use arc_core::{
    command_bus::CommandContext,
    event::{Event, NewEvent},
    event_store::{EventStore, EventStoreError, VersionCheck},
    read_model_store::{ReadModelStore, Upsert},
};
use arc_es_sqlite::{SqliteEventStore, SqliteReadModelStore};
use diesel::{connection::SimpleConnection, prelude::*};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Barrier;

struct Database(std::path::PathBuf);
impl Database {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("arc-sqlite-{}.db", uuid::Uuid::new_v4()));
        let db = Self(path);
        db.connect()
            .batch_execute(include_str!("fixtures/schema.sql"))
            .unwrap();
        db
    }
    fn url(&self) -> &str {
        self.0.to_str().unwrap()
    }
    fn connect(&self) -> SqliteConnection {
        SqliteConnection::establish(self.url()).unwrap()
    }
}
impl Drop for Database {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
fn event(id: &str, sequence: i64) -> Event {
    let mut event = Event::new(NewEvent {
        aggregate_type: "Counter",
        aggregate_id: id,
        sequence,
        event_type: "Incremented",
        payload: serde_json::json!({"value": sequence}),
    });
    event.audit = CommandContext::system().to_audit().unwrap();
    event
}
fn row(id: &str, version: i64) -> Upsert {
    Upsert::new(
        "users_view",
        id,
        serde_json::json!({"id": id, "version": version}),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_distinct_streams_and_projection_writes_succeed() {
    let db = Database::new();
    let events = SqliteEventStore::new_with_integrity_key(db.url(), vec![7; 32], "test")
        .await
        .unwrap();
    let views = SqliteReadModelStore::new(db.url()).await.unwrap();
    let start = Arc::new(Barrier::new(8));
    let mut workers = Vec::new();
    for worker in 0..8 {
        let (events, views, start) = (events.clone(), views.clone(), start.clone());
        workers.push(tokio::spawn(async move {
            start.wait().await;
            for n in 0..20 {
                let id = format!("{worker}-{n}");
                events
                    .append(&id, VersionCheck::New, vec![event(&id, 1)])
                    .await
                    .unwrap();
                views.upsert(row(&id, 1)).await.unwrap();
                assert_eq!(events.load(&id).await.unwrap().len(), 1);
                assert_eq!(
                    views.get("users_view", &id).await.unwrap().unwrap()["version"],
                    1
                );
            }
        }));
    }
    for worker in workers {
        worker.await.unwrap();
    }
    assert_eq!(views.list("users_view").await.unwrap().len(), 160);
    #[derive(QueryableByName)]
    struct Mode {
        #[diesel(sql_type = diesel::sql_types::Text)]
        journal_mode: String,
    }
    assert_eq!(
        diesel::sql_query("PRAGMA journal_mode")
            .get_result::<Mode>(&mut db.connect())
            .unwrap()
            .journal_mode,
        "delete"
    );
}

/// The stores of one process queue for the file instead of racing SQLite's busy
/// retry, which is not fair: before the queue, sustained contention longer than
/// the busy timeout starved some caller into `database is locked`. The commits
/// are slowed here, so the outcome does not depend on disk speed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_process_contention_longer_than_the_busy_timeout_never_reports_locked() {
    use diesel::connection::InstrumentationEvent;
    use diesel::r2d2::{ConnectionManager, CustomizeConnection, Error, Pool};
    use std::sync::atomic::{AtomicUsize, Ordering};
    const BUSY_TIMEOUT: Duration = Duration::from_millis(100);
    const COMMIT_DELAY: Duration = Duration::from_millis(20);
    const WORKERS: u32 = 10;
    const ROUNDS: u32 = 4;
    const COMMITS: u32 = WORKERS * ROUNDS * 2;
    /// Short busy timeout, slow commits, and a count of the store reads that
    /// ran inside SQLite while another connection was committing.
    #[derive(Debug, Clone, Default)]
    struct Probe {
        commits: Arc<AtomicUsize>,
        reads: Arc<AtomicUsize>,
        reads_during_commit: Arc<AtomicUsize>,
    }
    impl CustomizeConnection<SqliteConnection, Error> for Probe {
        fn on_acquire(&self, conn: &mut SqliteConnection) -> Result<(), Error> {
            conn.batch_execute(&format!(
                "PRAGMA busy_timeout = {}",
                BUSY_TIMEOUT.as_millis()
            ))
            .map_err(Error::QueryError)?;
            let probe = self.clone();
            let (mut committing, mut reading) = (false, false);
            // A store read; the pool's liveness check (`SELECT 1`) and the
            // version read inside an append are not.
            let is_read = |query: &dyn std::fmt::Display| {
                let query = query.to_string();
                query.starts_with("SELECT ") && query.contains(" FROM ") && !query.contains("max(")
            };
            conn.set_instrumentation(move |event: InstrumentationEvent<'_>| match event {
                InstrumentationEvent::CommitTransaction { .. } => {
                    committing = true;
                    probe.commits.fetch_add(1, Ordering::SeqCst);
                    if probe.reads.load(Ordering::SeqCst) > 0 {
                        probe.reads_during_commit.fetch_add(1, Ordering::SeqCst);
                    }
                    // Every write keeps SQLite's write lock at least this long.
                    std::thread::sleep(COMMIT_DELAY);
                }
                InstrumentationEvent::FinishQuery { .. } if committing => {
                    committing = false;
                    probe.commits.fetch_sub(1, Ordering::SeqCst);
                }
                InstrumentationEvent::StartQuery { query, .. } if is_read(query) => {
                    reading = true;
                    probe.reads.fetch_add(1, Ordering::SeqCst);
                    if probe.commits.load(Ordering::SeqCst) > 0 {
                        probe.reads_during_commit.fetch_add(1, Ordering::SeqCst);
                    }
                }
                InstrumentationEvent::FinishQuery { .. } if reading => {
                    reading = false;
                    probe.reads.fetch_sub(1, Ordering::SeqCst);
                }
                _ => {}
            });
            Ok(())
        }
    }
    let db = Database::new();
    let probe = Probe::default();
    // Separate pools, as `new` builds them: the queue belongs to the file.
    let pool = || {
        Pool::builder()
            .max_size(WORKERS)
            .connection_customizer(Box::new(probe.clone()))
            .build(ConnectionManager::<SqliteConnection>::new(db.url()))
            .unwrap()
    };
    let events = SqliteEventStore::with_pool(pool());
    let views = SqliteReadModelStore::with_pool(pool());
    let start = Arc::new(Barrier::new(WORKERS as usize));
    let began = Instant::now();
    let mut workers = Vec::new();
    for worker in 0..WORKERS {
        let (events, views, start) = (events.clone(), views.clone(), start.clone());
        workers.push(tokio::spawn(async move {
            start.wait().await;
            for n in 0..ROUNDS {
                let id = format!("{worker}-{n}");
                events
                    .append(&id, VersionCheck::New, vec![event(&id, 1)])
                    .await
                    .unwrap();
                views.upsert(row(&id, 1)).await.unwrap();
                assert_eq!(events.load(&id).await.unwrap().len(), 1);
                assert!(views.get("users_view", &id).await.unwrap().is_some());
            }
        }));
    }
    for worker in workers {
        worker.await.unwrap();
    }
    let contended = began.elapsed();
    assert!(
        contended >= COMMIT_DELAY * COMMITS && contended > BUSY_TIMEOUT * 10,
        "contention did not outlast the busy timeout: {contended:?}"
    );
    // Readers queue too: one that met a commit inside SQLite would be back
    // to polling for the file, against one commit after another.
    assert_eq!(probe.reads_during_commit.load(Ordering::SeqCst), 0);
    assert_eq!(probe.commits.load(Ordering::SeqCst), 0);
    assert_eq!(probe.reads.load(Ordering::SeqCst), 0);
    assert_eq!(
        views.list("users_view").await.unwrap().len(),
        (WORKERS * ROUNDS) as usize
    );
    assert_eq!(
        events.stream_all(0).await.unwrap().len(),
        (WORKERS * ROUNDS) as usize
    );
}

/// A reader must not be counted as running while it still waits for a pooled
/// connection: with one connection, the writer holding it would wait for that
/// reader before committing, and the reader for the writer's connection, until
/// the pool gave up on the reader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_connection_pool_serves_readers_and_writers_without_stalling() {
    use diesel::r2d2::{ConnectionManager, Pool};
    let db = Database::new();
    let pool = Pool::builder()
        .max_size(1)
        .build(ConnectionManager::<SqliteConnection>::new(db.url()))
        .unwrap();
    let events = SqliteEventStore::with_pool(pool.clone());
    let views = SqliteReadModelStore::with_pool(pool);
    let start = Arc::new(Barrier::new(8));
    let mut workers = Vec::new();
    for worker in 0..8 {
        let (events, views, start) = (events.clone(), views.clone(), start.clone());
        workers.push(tokio::spawn(async move {
            start.wait().await;
            for n in 0..5 {
                let id = format!("{worker}-{n}");
                events
                    .append(&id, VersionCheck::New, vec![event(&id, 1)])
                    .await
                    .unwrap();
                views.upsert(row(&id, 1)).await.unwrap();
                assert_eq!(events.load(&id).await.unwrap().len(), 1);
                assert!(views.get("users_view", &id).await.unwrap().is_some());
            }
        }));
    }
    for worker in workers {
        worker.await.unwrap();
    }
    assert_eq!(views.list("users_view").await.unwrap().len(), 40);
}

/// A transaction that outgrows SQLite's page cache takes the exclusive lock
/// before it commits, so readers already admitted wait for it inside SQLite.
/// The writer must not wait for those readers in turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transaction_larger_than_the_page_cache_does_not_stall_on_its_own_readers() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let db = Database::new();
    let events = SqliteEventStore::new(db.url()).await.unwrap();
    let (done, reads, failed) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    let mut readers = Vec::new();
    for _ in 0..4 {
        let (events, done, reads, failed) =
            (events.clone(), done.clone(), reads.clone(), failed.clone());
        readers.push(tokio::spawn(async move {
            while !done.load(Ordering::SeqCst) {
                if events.get_version("large").await.is_err() {
                    failed.fetch_add(1, Ordering::SeqCst);
                }
                reads.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }
    // Eight megabytes against a default page cache of two.
    let megabyte = "x".repeat(1 << 20);
    let batch = (1..=8)
        .map(|sequence| {
            let mut event = event("large", sequence);
            event.payload = serde_json::json!({ "value": megabyte });
            event
        })
        .collect();
    let began = Instant::now();
    events
        .append("large", VersionCheck::New, batch)
        .await
        .unwrap();
    let appended = began.elapsed();
    done.store(true, Ordering::SeqCst);
    for reader in readers {
        reader.await.unwrap();
    }
    assert_eq!(failed.load(Ordering::SeqCst), 0, "readers reported errors");
    assert!(reads.load(Ordering::SeqCst) > 0);
    // Stalled, it would last the readers' whole busy timeout of 5 seconds.
    assert!(
        appended < Duration::from_millis(2_500),
        "append waited for readers that were waiting for it: {appended:?}"
    );
    assert_eq!(events.get_version("large").await.unwrap(), 8);
}

/// In WAL mode readers and writers do not block each other in SQLite, so the
/// stores must not make them wait for each other either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_write_does_not_wait_for_a_running_read() {
    use diesel::connection::InstrumentationEvent;
    use diesel::r2d2::{ConnectionManager, Pool};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    let db = Database::new();
    db.connect()
        .batch_execute("PRAGMA journal_mode = WAL")
        .unwrap();
    let pool = || {
        Pool::builder()
            .max_size(1)
            .build(ConnectionManager::<SqliteConnection>::new(db.url()))
            .unwrap()
    };
    // One store's only connection stops inside its read until released.
    let reading = pool();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let released = Arc::new(AtomicBool::new(false));
    {
        let released = released.clone();
        let mut conn = reading.get().unwrap();
        conn.batch_execute("PRAGMA busy_timeout = 5000").unwrap();
        conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
            if let InstrumentationEvent::StartQuery { query, .. } = event {
                if query.to_string().contains("FROM `events`") {
                    started_tx.send(()).unwrap();
                    let outcome = release_rx.recv_timeout(Duration::from_secs(10));
                    released.store(outcome.is_ok(), Ordering::SeqCst);
                }
            }
        });
    }
    let reader = SqliteEventStore::with_pool(reading);
    let writing = pool();
    writing
        .get()
        .unwrap()
        .batch_execute("PRAGMA busy_timeout = 5000")
        .unwrap();
    let writer = SqliteEventStore::with_pool(writing.clone());
    let views = SqliteReadModelStore::with_pool(writing);

    let read = tokio::spawn(async move { reader.stream_all(0).await });
    tokio::task::spawn_blocking(move || started_rx.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .expect("the read started");
    // Both kinds of write finish while the read is still running.
    writer
        .append("wal", VersionCheck::New, vec![event("wal", 1)])
        .await
        .unwrap();
    views.upsert(row("wal", 1)).await.unwrap();
    release_tx.send(()).unwrap();
    assert_eq!(read.await.unwrap().unwrap().len(), 1);
    assert!(
        released.load(Ordering::SeqCst),
        "the writes waited for the read to give up"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_projection_writes_succeed() {
    let db = Database::new();
    let views = SqliteReadModelStore::new(db.url()).await.unwrap();
    let start = Arc::new(Barrier::new(8));
    let mut workers = Vec::new();
    for worker in 0..8 {
        let (views, start) = (views.clone(), start.clone());
        workers.push(tokio::spawn(async move {
            start.wait().await;
            for version in 1..=20 {
                views
                    .upsert(row(&worker.to_string(), version))
                    .await
                    .unwrap();
            }
        }));
    }
    for worker in workers {
        worker.await.unwrap();
    }
    let rows = views.list("users_view").await.unwrap();
    assert_eq!(rows.len(), 8);
    assert!(rows.iter().all(|row| row["version"] == 20));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_stream_contenders_return_typed_conflicts() {
    let db = Database::new();
    let store = SqliteEventStore::new(db.url()).await.unwrap();
    store
        .append("same", VersionCheck::New, vec![event("same", 1)])
        .await
        .unwrap();
    let start = Arc::new(Barrier::new(8));
    let mut workers = Vec::new();
    for _ in 0..8 {
        let (store, start) = (store.clone(), start.clone());
        workers.push(tokio::spawn(async move {
            start.wait().await;
            store
                .append("same", VersionCheck::Expected(1), vec![event("same", 2)])
                .await
        }));
    }
    let mut commits = 0;
    for worker in workers {
        match worker.await.unwrap() {
            Ok(()) => commits += 1,
            Err(EventStoreError::ConcurrencyConflict {
                expected: 1,
                actual: 2,
                aggregate_id,
            }) => assert_eq!(aggregate_id, "same"),
            other => panic!("expected typed conflict or commit, got {other:?}"),
        }
    }
    assert_eq!(commits, 1);
    assert_eq!(store.load("same").await.unwrap().len(), 2);
}

#[tokio::test]
async fn failed_second_insert_rolls_back_entire_signed_batch_and_pool_recovers() {
    let db = Database::new();
    db.connect().batch_execute("CREATE TRIGGER reject_second BEFORE INSERT ON events WHEN NEW.sequence = 2 BEGIN SELECT RAISE(ABORT, 'injected batch failure'); END").unwrap();
    let store = SqliteEventStore::new_with_integrity_key(db.url(), vec![7; 32], "test")
        .await
        .unwrap();
    let error = store
        .append(
            "batch",
            VersionCheck::New,
            vec![event("batch", 1), event("batch", 2)],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, EventStoreError::DatabaseError { ref message } if message.contains("injected batch failure")),
        "{error:?}"
    );
    assert!(store.load("batch").await.unwrap().is_empty());
    db.connect()
        .batch_execute("DROP TRIGGER reject_second")
        .unwrap();
    store
        .append(
            "batch",
            VersionCheck::New,
            vec![event("batch", 1), event("batch", 2)],
        )
        .await
        .unwrap();
    assert_eq!(store.load("batch").await.unwrap().len(), 2);
}

#[tokio::test]
async fn external_writer_exhausts_bounded_timeout_and_pools_recover() {
    let db = Database::new();
    let store = SqliteEventStore::new(db.url()).await.unwrap();
    let views = SqliteReadModelStore::new(db.url()).await.unwrap();
    let mut external = db.connect();
    external.batch_execute("BEGIN IMMEDIATE").unwrap();
    let start = Instant::now();
    let (append, projection) = tokio::join!(
        store.append("locked", VersionCheck::New, vec![event("locked", 1)]),
        views.upsert(row("locked", 1)),
    );
    let elapsed = start.elapsed();
    assert!(
        matches!(append, Err(EventStoreError::Transient { ref message }) if message.contains("locked")),
        "{append:?}"
    );
    assert!(
        matches!(projection, Err(arc_core::read_model_store::ReadModelError::WriteFailed { ref message }) if message.contains("locked")),
        "{projection:?}"
    );
    assert!(
        elapsed >= Duration::from_millis(4_800),
        "timeout missing: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(9),
        "unbounded wait: {elapsed:?}"
    );
    external.batch_execute("ROLLBACK").unwrap();
    assert!(store.load("locked").await.unwrap().is_empty());
    store
        .append("locked", VersionCheck::New, vec![event("locked", 1)])
        .await
        .unwrap();
    views.upsert(row("locked", 1)).await.unwrap();
}

#[tokio::test]
async fn commit_failure_rolls_back_and_reuses_clean_connection_without_masking_error() {
    use diesel::connection::{AnsiTransactionManager, InstrumentationEvent, TransactionManager};
    use diesel::r2d2::{ConnectionManager, Pool};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    };
    let db = Database::new();
    // A one-connection injected pool proves cleanup of the exact failed connection.
    // Its caller-selected short timeout also verifies with_pool preserves policy.
    let pool = Pool::builder()
        .max_size(1)
        .build(ConnectionManager::<SqliteConnection>::new(db.url()))
        .unwrap();
    let (request_tx, request_rx) = mpsc::channel();
    let (locked_tx, locked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let path = db.0.clone();
    let reader = std::thread::spawn(move || {
        let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        request_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        conn.batch_execute("BEGIN; SELECT * FROM events;").unwrap();
        locked_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        conn.batch_execute("ROLLBACK").unwrap();
    });
    {
        let mut conn = pool.get().unwrap();
        conn.batch_execute(
            "PRAGMA busy_timeout=100; CREATE TEMP TABLE original_connection (id INTEGER);",
        )
        .unwrap();
        let once = AtomicBool::new(false);
        conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
            // The writer has already inserted its event, but has not committed.
            // A rollback-journal reader can still take SHARED and block COMMIT.
            if matches!(event, InstrumentationEvent::CommitTransaction { .. })
                && !once.swap(true, Ordering::SeqCst)
            {
                request_tx.send(()).unwrap();
                locked_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }
        });
    }
    let store = SqliteEventStore::with_pool(pool.clone());
    let outcome = store
        .append("commit", VersionCheck::New, vec![event("commit", 1)])
        .await;
    release_tx.send(()).unwrap();
    reader.join().unwrap();
    assert!(
        matches!(outcome, Err(EventStoreError::Transient { ref message }) if message.contains("locked")),
        "original commit error lost: {outcome:?}"
    );
    {
        let mut conn = pool.get().unwrap();
        assert!(
            AnsiTransactionManager::transaction_manager_status_mut(&mut *conn)
                .transaction_depth()
                .unwrap()
                .is_none()
        );
        conn.batch_execute("INSERT INTO original_connection VALUES (1)")
            .unwrap();
    }
    assert!(store.load("commit").await.unwrap().is_empty());
    store
        .append("commit", VersionCheck::New, vec![event("commit", 1)])
        .await
        .unwrap();
}

#[tokio::test]
async fn automatic_sqlite_rollback_preserves_body_error_and_pool_recovers() {
    use diesel::connection::{AnsiTransactionManager, TransactionManager};
    use diesel::r2d2::{ConnectionManager, Pool};
    let db = Database::new();
    db.connect().batch_execute("CREATE TRIGGER abort_transaction BEFORE INSERT ON events WHEN NEW.sequence = 2 BEGIN SELECT RAISE(ROLLBACK, 'original body failure'); END").unwrap();
    let pool = Pool::builder()
        .max_size(1)
        .build(ConnectionManager::<SqliteConnection>::new(db.url()))
        .unwrap();
    let store = SqliteEventStore::with_pool(pool.clone());
    let error = store
        .append(
            "auto",
            VersionCheck::New,
            vec![event("auto", 1), event("auto", 2)],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, EventStoreError::DatabaseError { ref message } if message.contains("original body failure")),
        "{error:?}"
    );
    {
        let mut conn = pool.get().unwrap();
        assert!(
            AnsiTransactionManager::transaction_manager_status_mut(&mut *conn)
                .transaction_depth()
                .unwrap()
                .is_none()
        );
    }
    assert!(store.load("auto").await.unwrap().is_empty());
    db.connect()
        .batch_execute("DROP TRIGGER abort_transaction")
        .unwrap();
    store
        .append("auto", VersionCheck::New, vec![event("auto", 1)])
        .await
        .unwrap();
}

#[tokio::test]
async fn writer_reservation_is_held_before_version_query() {
    use diesel::connection::InstrumentationEvent;
    use diesel::r2d2::{ConnectionManager, Pool};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let db = Database::new();
    let pool = Pool::builder()
        .max_size(1)
        .build(ConnectionManager::<SqliteConnection>::new(db.url()))
        .unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let reservations = Arc::new(AtomicUsize::new(0));
    {
        let mut conn = pool.get().unwrap();
        let mut contender = db.connect();
        let (attempts, reservations) = (attempts.clone(), reservations.clone());
        conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
            if let InstrumentationEvent::StartQuery { query, .. } = event {
                if query.to_string().contains("max(") {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    // Probe at the exact version-read boundary. A deferred
                    // transaction would still let this independent writer in.
                    match contender.batch_execute("BEGIN IMMEDIATE") {
                        Err(error) => {
                            assert!(error.to_string().contains("locked"), "{error:?}");
                            reservations.fetch_add(1, Ordering::SeqCst);
                        }
                        Ok(()) => contender.batch_execute("ROLLBACK").unwrap(),
                    }
                }
            }
        });
    }
    let store = SqliteEventStore::with_pool(pool);
    store
        .append("reserved", VersionCheck::New, vec![event("reserved", 1)])
        .await
        .unwrap();
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "version read was instrumented"
    );
    assert_eq!(
        reservations.load(Ordering::SeqCst),
        1,
        "writer must be reserved before version read"
    );
}

/// One counter aggregate for the command bus retry test.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct Tally {
    version: i64,
}

#[derive(Debug, Clone)]
struct Bump(String);

impl arc_core::aggregate::Command for Bump {
    fn aggregate_id(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, thiserror::Error)]
#[error("never")]
struct Never;

#[async_trait::async_trait]
impl arc_core::aggregate::Aggregate for Tally {
    type Command = Bump;
    type Event = ();
    type Error = Never;

    fn aggregate_type() -> &'static str {
        "Counter"
    }

    fn version(&self) -> i64 {
        self.version
    }

    async fn handle(&self, command: Bump) -> Result<Vec<Event>, Never> {
        let mut event = event(&command.0, self.version + 1);
        event.audit = arc_core::audit::AuditMetadata::pending();
        Ok(vec![event])
    }

    fn apply(&mut self, event: &Event) {
        self.version = event.sequence;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn command_bus_retries_a_write_lock_held_past_the_busy_timeout() {
    use arc_core::command_bus::CommandBus;
    use arc_core::event_bus::InProcessEventBus;
    use diesel::r2d2::{ConnectionManager, CustomizeConnection, Pool};

    #[derive(Debug)]
    struct ShortBusyTimeout;
    impl CustomizeConnection<SqliteConnection, diesel::r2d2::Error> for ShortBusyTimeout {
        fn on_acquire(&self, conn: &mut SqliteConnection) -> Result<(), diesel::r2d2::Error> {
            conn.batch_execute("PRAGMA busy_timeout = 50")
                .map_err(diesel::r2d2::Error::QueryError)
        }
    }

    let db = Database::new();
    let pool = Pool::builder()
        .max_size(2)
        .connection_customizer(Box::new(ShortBusyTimeout))
        .build(ConnectionManager::<SqliteConnection>::new(db.url()))
        .unwrap();
    let store = SqliteEventStore::with_pool(pool);

    // Without the bus, the held lock surfaces as a transient error.
    let mut external = db.connect();
    external.batch_execute("BEGIN IMMEDIATE").unwrap();
    let error = store
        .append("held", VersionCheck::New, vec![event("held", 1)])
        .await
        .unwrap_err();
    assert!(error.is_transient(), "{error:?}");

    // The bus waits it out: the lock is released after a few busy timeouts.
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        external.batch_execute("ROLLBACK").unwrap();
    });
    let bus = CommandBus::<Tally>::new(Box::new(store.clone()), Box::new(InProcessEventBus::new()));
    let events = bus
        .dispatch(Bump("held".into()), CommandContext::system())
        .await
        .unwrap();
    release.join().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(store.load("held").await.unwrap().len(), 1);
}
