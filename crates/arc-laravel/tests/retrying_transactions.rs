//! `arc_laravel::transaction`: the caller's transaction (model rows and commands) runs again,
//! whole, when the database was busy, and only then.
//!
//! The SQLite tests lock the database from another connection with a deterministic hand-off
//! (the lock is held before the helper starts, and released when told to, or never). The
//! PostgreSQL ones are in `postgres.rs`.
#![cfg(feature = "sqlite")]
#[macro_use]
mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use arc_core::command_bus::CommandContext;
use arc_core::event_store::{EventStore, EventStoreError, VersionCheck};
use arc_core::retry::RetryPolicy;
use arc_laravel::{
    ArcLaravelEventBus, LaravelCommandBus, LaravelEventStore, command_bus, is_retryable,
};
use common::*;
use diesel::connection::SimpleConnection;
use diesel::{Connection, SqliteConnection};
use laravel::db::{self, DatabaseManager};
use laravel::testing::prelude::*;
use serde_json::json;

fn ctx() -> CommandContext {
    CommandContext::for_actor("tester")
}

fn open(id: &str) -> AccountCommand {
    AccountCommand::Open { id: id.into() }
}

/// A policy that retries quickly and often enough for a busy window of a few hundred ms.
fn quick() -> RetryPolicy {
    RetryPolicy {
        max_retries: 20,
        base: Duration::from_millis(1),
        max_delay: Duration::from_millis(5),
        budget: Duration::from_secs(60),
    }
}

/// Another connection holding SQLite's write lock until `release` is called (or dropped).
///
/// The connection itself stays open until the drop. Laravel closes the connection of a refused
/// BEGIN in the background, and SQLite's last close of a WAL database checkpoints it under an
/// exclusive lock: a slow disk sync there outlasts the short busy timeout of the next query.
struct Holder {
    release: Option<mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<SqliteConnection>>,
    connection: Option<SqliteConnection>,
}

impl Holder {
    /// Takes the lock before it returns.
    fn lock(db: &TestDb) -> Self {
        let mut holder = SqliteConnection::establish(&db.file()).unwrap();
        holder.batch_execute("BEGIN IMMEDIATE").unwrap();
        let (release, wait) = mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            // A message or a dropped sender both end the wait.
            let _ = wait.recv_timeout(Duration::from_secs(120));
            holder.batch_execute("ROLLBACK").unwrap();
            holder
        });
        Self {
            release: Some(release),
            thread: Some(thread),
            connection: None,
        }
    }

    fn release(&mut self) {
        drop(self.release.take());
        if let Some(thread) = self.thread.take() {
            self.connection = Some(thread.join().unwrap());
        }
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        self.release();
    }
}

/// Counts the root transactions that begin (one per attempt of the helper), each taking the
/// write lock first with Laravel's `BEGIN IMMEDIATE`.
async fn count_attempts(app: &Application) -> Arc<AtomicUsize> {
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    app.resolve::<DatabaseManager>()
        .await
        .before_starting_transaction(move |_, depth| {
            if depth == 0 {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        });
    attempts
}

/// Releases `holder` once `attempts` shows a second attempt began (the first one found the
/// database busy).
fn release_after_second_attempt(
    attempts: &Arc<AtomicUsize>,
    mut holder: Holder,
) -> std::thread::JoinHandle<()> {
    let attempts = Arc::clone(attempts);
    std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(60);
        while attempts.load(Ordering::SeqCst) < 2 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        holder.release();
    })
}

/// An app on a SQLite file with a short busy timeout, so a held lock fails an attempt fast.
async fn busy_app(db: &TestDb, extra: &[(&str, &str)]) -> Application {
    let mut builder = configure(&format!("{}&busy_timeout=50", db.url()));
    for (key, value) in extra {
        builder = builder.with_env(*key, *value);
    }
    let app = builder.create();
    migrate(&app).await;
    app
}

/// A statement on the default connection, joining the open transaction; its error is returned.
async fn run_sql(sql: &str) -> laravel::Result<()> {
    db::default_connection()?.query(q(sql)).statement().await?;
    Ok(())
}

async fn commands_of(app: &Application) -> LaravelCommandBus<Account> {
    let store = (*app.resolve::<LaravelEventStore>().await).clone();
    command_bus(&store, &ArcLaravelEventBus::default()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_busy_database_is_waited_out_and_the_model_and_command_commit_once() {
    let db = TestDb::sqlite();
    let app = busy_app(&db, &[]).await;
    let commands = commands_of(&app).await;
    let attempts = count_attempts(&app).await;
    let release = release_after_second_attempt(&attempts, Holder::lock(&db));

    app.scope(async || {
        let runs = AtomicUsize::new(0);
        let widget = arc_laravel::transaction(async |_| {
            runs.fetch_add(1, Ordering::SeqCst);
            let widget = create_widget("busy").await?;
            commands.dispatch(open("busy-once"), ctx()).await?;
            Ok(widget)
        })
        .await
        .unwrap();
        assert_eq!(widget.name, "busy");
        assert!(attempts.load(Ordering::SeqCst) >= 2);
        // The closure only starts once the lock is held, so it ran once.
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(count("widgets", "").await, 1);
        assert_eq!(count("events", "").await, 1);
        assert_eq!(handled("busy-once"), 1);
    })
    .await;
    release.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transient_failure_reruns_the_closure_from_scratch_in_a_new_transaction() {
    let db = TestDb::sqlite();
    let app = busy_app(&db, &[]).await;
    let commands = commands_of(&app).await;

    app.scope(async || {
        let runs = AtomicUsize::new(0);
        let result = commands
            .transaction(async |_| {
                let run = runs.fetch_add(1, Ordering::SeqCst) + 1;
                // Everything the failed run did is rolled back before the next one starts.
                assert_eq!(count("widgets", "").await, 0, "run {run} starts clean");
                assert_eq!(count("events", "").await, 0, "run {run} starts clean");
                create_widget("again").await?;
                commands.dispatch(open("rerun"), ctx()).await?;
                if run < 3 {
                    return Err(EventStoreError::transient("injected busy").into());
                }
                Ok(run)
            })
            .await
            .unwrap();
        assert_eq!(result, 3);
        assert_eq!(runs.load(Ordering::SeqCst), 3);
        assert_eq!(count("widgets", "").await, 1);
        assert_eq!(count("events", "").await, 1);
        assert_eq!(count("event_publications", "").await, 0);
        // `handle` ran for every run, but only the last run's events exist.
        assert_eq!(handled("rerun"), 3);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_raw_sql_write_that_meets_a_lock_is_retried_too() {
    let db = TestDb::sqlite();
    let app = busy_app(&db, &[]).await;
    let attempts = count_attempts(&app).await;

    app.scope(async || {
        // The raw error of a plain write is recognised without any Arc type around it.
        let mut holder = Holder::lock(&db);
        let error =
            db::transaction(async |_| run_sql("INSERT INTO widgets (name) VALUES ('raw')").await)
                .await
                .unwrap_err();
        assert!(error.downcast_ref::<EventStoreError>().is_none());
        assert!(is_retryable(&error), "{error:?}");
        assert!(!is_retryable(&laravel::Error::msg("other")));
        holder.release();
        assert_eq!(count("widgets", "").await, 0);

        attempts.store(0, Ordering::SeqCst);
        let release = release_after_second_attempt(&attempts, Holder::lock(&db));
        arc_laravel::transaction(async |_| {
            run_sql("INSERT INTO widgets (name) VALUES ('raw')").await
        })
        .await
        .unwrap();
        assert!(attempts.load(Ordering::SeqCst) >= 2);
        assert_eq!(count("widgets", "").await, 1);
        release.join().unwrap();
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_concurrency_conflict_is_never_retried() {
    let db = TestDb::sqlite();
    let app = busy_app(&db, &[]).await;
    let store = (*app.resolve::<LaravelEventStore>().await).clone();

    app.scope(async || {
        let first = stamped_event("Account", "taken", 1, "AccountOpened", json!({}));
        store
            .append_to("Account", "taken", VersionCheck::New, vec![first])
            .await
            .unwrap();

        let runs = AtomicUsize::new(0);
        let error = arc_laravel::transaction(async |_| {
            runs.fetch_add(1, Ordering::SeqCst);
            let again = stamped_event("Account", "taken", 1, "AccountOpened", json!({}));
            store
                .append_to("Account", "taken", VersionCheck::New, vec![again])
                .await?;
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<EventStoreError>(),
                Some(EventStoreError::ConcurrencyConflict { .. })
            ),
            "{error:?}"
        );
        assert!(!is_retryable(&error));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_failures_run_the_closure_once() {
    let db = TestDb::sqlite();
    let app = busy_app(&db, &[]).await;
    let commands = commands_of(&app).await;

    app.scope(async || {
        exec("CREATE TABLE singles (k TEXT PRIMARY KEY)").await;
        commands.dispatch(open("rejected"), ctx()).await.unwrap();

        // A domain rejection.
        let runs = AtomicUsize::new(0);
        let error = commands
            .transaction(async |_| {
                runs.fetch_add(1, Ordering::SeqCst);
                create_widget("rolled back").await?;
                commands.dispatch(open("rejected"), ctx()).await?;
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(!is_retryable(&error), "{error:?}");
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(count("widgets", "").await, 0);

        // The closure's own error.
        let runs = AtomicUsize::new(0);
        let error = arc_laravel::transaction(async |_| -> laravel::Result<()> {
            runs.fetch_add(1, Ordering::SeqCst);
            Err(laravel::Error::msg("nope"))
        })
        .await
        .unwrap_err();
        assert!(!is_retryable(&error));
        assert_eq!(runs.load(Ordering::SeqCst), 1);

        // A constraint violation.
        let runs = AtomicUsize::new(0);
        let error = arc_laravel::transaction(async |_| {
            runs.fetch_add(1, Ordering::SeqCst);
            exec("INSERT INTO singles (k) VALUES ('a')").await;
            db::default_connection()?
                .query(q("INSERT INTO singles (k) VALUES ('a')"))
                .statement()
                .await?;
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(!is_retryable(&error), "{error:?}");
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(count("singles", "").await, 0);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_attempt_cap_and_the_budget_bound_a_persistent_busy_database() {
    let db = TestDb::sqlite();
    let app = busy_app(&db, &[]).await;
    let attempts = count_attempts(&app).await;
    let mut holder = Holder::lock(&db);

    app.scope(async || {
        // Retries: 1 + max_retries attempts, then the transient error.
        let policy = RetryPolicy {
            max_retries: 2,
            ..quick()
        };
        let runs = AtomicUsize::new(0);
        let started = Instant::now();
        let error = arc_laravel::transaction_with_policy(policy, async |_| {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(is_retryable(&error), "{error:?}");
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        assert_eq!(runs.load(Ordering::SeqCst), 0, "never got the lock");
        assert!(started.elapsed() < Duration::from_secs(30));

        // The budget stops the retries early, however many are allowed.
        attempts.store(0, Ordering::SeqCst);
        let policy = RetryPolicy {
            max_retries: 20,
            budget: Duration::from_millis(400),
            ..quick()
        };
        let error = arc_laravel::transaction_with_policy(policy, async |_| Ok(()))
            .await
            .unwrap_err();
        assert!(is_retryable(&error));
        let tried = attempts.swap(0, Ordering::SeqCst);
        assert!((2..21).contains(&tried), "{tried}");

        // A disabled policy is one attempt.
        let error = arc_laravel::transaction_with_policy(RetryPolicy::disabled(), async |_| Ok(()))
            .await
            .unwrap_err();
        assert!(is_retryable(&error));
        assert_eq!(attempts.swap(0, Ordering::SeqCst), 1);
    })
    .await;
    holder.release();

    // ARC_BUSY_RETRY_ATTEMPTS=0 disables it for the configured policy too.
    let db = TestDb::sqlite();
    let app = busy_app(&db, &[("ARC_BUSY_RETRY_ATTEMPTS", "0")]).await;
    let attempts = count_attempts(&app).await;
    let mut holder = Holder::lock(&db);
    app.scope(async || {
        let error = arc_laravel::transaction(async |_| Ok(()))
            .await
            .unwrap_err();
        assert!(is_retryable(&error));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    })
    .await;
    holder.release();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inside_an_open_transaction_the_helper_runs_once_and_leaves_the_retry_to_the_outer_one() {
    let db = TestDb::sqlite();
    let app = busy_app(&db, &[]).await;

    app.scope(async || {
        let inner_runs = AtomicUsize::new(0);
        let outer_runs = AtomicUsize::new(0);
        let result = arc_laravel::transaction(async |_| {
            let outer = outer_runs.fetch_add(1, Ordering::SeqCst) + 1;
            create_widget("outer").await?;
            // A savepoint: one run, its error reaches the outer closure.
            let inner = arc_laravel::transaction(async |_| {
                inner_runs.fetch_add(1, Ordering::SeqCst);
                create_widget("inner").await?;
                if outer < 2 {
                    return Err(EventStoreError::transient("injected busy").into());
                }
                Ok(())
            })
            .await;
            if outer < 2 {
                let error = inner.unwrap_err();
                assert!(is_retryable(&error));
                // The savepoint rolled back its widget only; the outer one is retried.
                assert_eq!(inner_runs.load(Ordering::SeqCst), 1);
                return Err(error);
            }
            inner
        })
        .await;
        result.unwrap();
        assert_eq!(outer_runs.load(Ordering::SeqCst), 2);
        assert_eq!(inner_runs.load(Ordering::SeqCst), 2);
        assert_eq!(count("widgets", "").await, 2);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn after_the_commit_nothing_is_run_again() {
    let db = TestDb::sqlite();
    let app = busy_app(&db, &[]).await;

    app.scope(async || {
        let runs = AtomicUsize::new(0);
        let error = arc_laravel::transaction(async |_| {
            runs.fetch_add(1, Ordering::SeqCst);
            create_widget("committed").await?;
            // The after-commit work fails with a transient-looking error, after the commit.
            db::after_commit(async || Err(EventStoreError::transient("injected busy").into()))
                .await?;
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(
            error.downcast_ref::<db::AfterCommitError>().is_some(),
            "{error:?}"
        );
        assert!(!is_retryable(&error));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(count("widgets", "").await, 1);
    })
    .await;
}

/// A callback that reads before it writes, while another connection tries to write in
/// between. A deferred transaction would lose in WAL mode: the other writer commits and the
/// first one's write is refused at once (`SQLITE_BUSY_SNAPSHOT`). Laravel (since 0.4) begins
/// with `BEGIN IMMEDIATE`, so a plain `db::transaction` and the helper both hold the write
/// lock from the start: the other writer waits (and here gives up) and the write succeeds.
async fn read_then_write(mode: &str) {
    let db = TestDb::sqlite();
    let app = configure(&format!("{}&busy_timeout=50&journal_mode={mode}", db.url())).create();
    migrate(&app).await;
    let file = db.file();

    // A writer on another connection; whether its insert committed.
    let rival = move || -> bool {
        let mut other = SqliteConnection::establish(&file).unwrap();
        other.batch_execute("PRAGMA busy_timeout = 100").unwrap();
        other
            .batch_execute("INSERT INTO widgets (name) VALUES ('rival')")
            .is_ok()
    };

    app.scope(async || {
        assert_eq!(journal_mode().await, mode);
        let rival_won = db::transaction(async |_| {
            assert_eq!(count("widgets", "").await, 0);
            let rival_won = tokio::task::spawn_blocking(rival.clone()).await.unwrap();
            run_sql("INSERT INTO widgets (name) VALUES ('mine')").await?;
            Ok(rival_won)
        })
        .await
        .unwrap();
        assert!(
            !rival_won,
            "a plain transaction holds the write lock from the start"
        );
        assert_eq!(count("widgets", "WHERE name = 'mine'").await, 1);
        exec("DELETE FROM widgets").await;

        let runs = AtomicUsize::new(0);
        let rival_won = AtomicUsize::new(0);
        arc_laravel::transaction(async |_| {
            runs.fetch_add(1, Ordering::SeqCst);
            assert_eq!(count("widgets", "").await, 0);
            if tokio::task::spawn_blocking(rival.clone()).await.unwrap() {
                rival_won.fetch_add(1, Ordering::SeqCst);
            }
            run_sql("INSERT INTO widgets (name) VALUES ('mine')").await
        })
        .await
        .unwrap();
        assert_eq!(rival_won.load(Ordering::SeqCst), 0);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(count("widgets", "WHERE name = 'mine'").await, 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_then_write_callback_survives_a_concurrent_writer_in_wal_mode() {
    read_then_write("wal").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_then_write_callback_survives_a_concurrent_writer_in_delete_mode() {
    read_then_write("delete").await;
}
