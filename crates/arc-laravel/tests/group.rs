//! Opt-in group commit: concurrent standalone commands share one transaction and one COMMIT,
//! each in a savepoint of its own.
#[macro_use]
mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arc_core::command_bus::{CommandBusError, CommandContext};
use arc_core::event_store::{EventStore, EventStoreError};
use arc_laravel::{
    ArcEventCommitted, ArcLaravelEventBus, GroupCommit, LaravelCommandBus, LaravelEventStore,
    command_bus, wait_for_deliveries,
};
use common::*;
use laravel::container::Inject;
use laravel::db;
use laravel::event::Event;
use laravel::testing::prelude::*;

fn ctx() -> CommandContext {
    CommandContext::for_actor("tester")
}

fn open(id: &str) -> AccountCommand {
    AccountCommand::Open { id: id.into() }
}

fn deposit(id: &str, amount: i64) -> AccountCommand {
    AccountCommand::Deposit {
        id: id.into(),
        amount,
    }
}

/// Before the response: records each committed event.
async fn committed_listener(event: Event<ArcEventCommitted>, records: Inject<Records>) {
    records.push(format!(
        "committed {} {}",
        event.event.aggregate_id, event.event.sequence
    ));
}

/// A grouped application: up to `max` commands per batch, waiting `wait_ms` at most.
fn app(db: &TestDb, max: &str, wait_ms: &str) -> Application {
    db.configure()
        // No background acknowledgement flush while statements are counted.
        .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
        .with_env("ARC_GROUP_COMMIT_MAX_COMMANDS", max)
        .with_env("ARC_GROUP_COMMIT_MAX_WAIT_MS", wait_ms)
        .with_events(|events, _| {
            events.listen(committed_listener);
        })
        .create()
}

/// Every statement the application's connections run.
#[derive(Clone, Default)]
struct Statements(Arc<Mutex<Vec<String>>>);

impl Statements {
    fn listen(&self) {
        let captured = Arc::clone(&self.0);
        db::listen(move |query| captured.lock().unwrap().push(query.sql.clone()));
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.0.lock().unwrap())
    }

    fn commits(&self) -> usize {
        self.take()
            .iter()
            .filter(|sql| sql.trim().eq_ignore_ascii_case("COMMIT"))
            .count()
    }
}

/// A migrated grouped app, its command bus, and a statement recorder that has seen the
/// warm-up (the type's first command seeds its cursor in a flush of its own).
async fn setup(
    db: &TestDb,
    max: &str,
    wait_ms: &str,
) -> (Application, Arc<LaravelCommandBus<Account>>, Statements) {
    let app = app(db, max, wait_ms);
    migrate(&app).await;
    let store = (*app.resolve::<LaravelEventStore>().await).clone();
    assert!(store.group_commit().is_some());
    let bus = app.resolve::<ArcLaravelEventBus>().await;
    let commands = Arc::new(command_bus::<Account>(&store, &bus).unwrap());
    let statements = Statements::default();
    app.scope(async || {
        statements.listen();
        commands.dispatch(open("warm-up"), ctx()).await.unwrap();
        wait_for_deliveries().await;
        store.flush_publication_cursor().await.unwrap();
        statements.take();
    })
    .await;
    (app, commands, statements)
}

/// Dispatch every command at once from its own task; results in input order.
async fn concurrently(
    app: &Application,
    commands: &Arc<LaravelCommandBus<Account>>,
    batch: Vec<AccountCommand>,
) -> Vec<Result<Vec<arc_core::event::Event>, CommandBusError>> {
    let tasks: Vec<_> = batch
        .into_iter()
        .map(|command| {
            let app = app.clone();
            let commands = Arc::clone(commands);
            tokio::spawn(async move {
                app.scope(async || commands.dispatch(command, ctx()).await)
                    .await
            })
        })
        .collect();
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }
    results
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_standalone_commands_share_one_commit() {
        let db = TestDb::new();
        let (app, commands, statements) = setup(&db, "8", "500").await;

        let results = concurrently(
            &app,
            &commands,
            (0..8).map(|n| open(&format!("g-{n}"))).collect(),
        )
        .await;
        assert!(results.iter().all(Result::is_ok), "{results:?}");
        // Each caller returned after its own before-response delivery.
        let records = app.resolve::<Records>().await.all();
        for n in 0..8 {
            assert!(
                records.contains(&format!("committed g-{n} 1")),
                "{records:?}"
            );
        }
        let sql = statements.take();
        let commits = sql
            .iter()
            .filter(|s| s.trim().eq_ignore_ascii_case("COMMIT"))
            .count();
        assert_eq!(commits, 1, "{sql:#?}");
        assert!(
            sql.iter().filter(|s| s.contains("SAVEPOINT")).count() >= 8,
            "{sql:#?}"
        );
        app.scope(async || assert_eq!(count("events", "").await, 9))
            .await;
    }
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_failing_command_rolls_back_alone() {
        let db = TestDb::new();
        let (app, commands, statements) = setup(&db, "4", "500").await;

        let results = concurrently(
            &app,
            &commands,
            vec![open("a"), open("b"), deposit("never-opened", 5), open("c")],
        )
        .await;
        assert!(results[0].is_ok() && results[1].is_ok() && results[3].is_ok());
        assert!(
            matches!(results[2], Err(CommandBusError::HandleFailed { .. })),
            "{:?}",
            results[2]
        );
        assert_eq!(statements.commits(), 1);
        app.scope(async || {
            assert_eq!(count("events", "").await, 4);
            assert_eq!(
                count("events", "WHERE aggregate_id = 'never-opened'").await,
                0
            );
        })
        .await;
    }
}

backend_tests! {
    /// The caller of a grouped command gets the typed error, and the batch commits.
    #[tokio::test]
    async fn a_duplicate_event_in_a_group_reports_duplicate_event() {
        let db = TestDb::new();
        let (app, commands, statements) = setup(&db, "8", "100").await;
        let request_id = uuid::Uuid::new_v4();
        let once = || AccountCommand::DepositOnce {
            id: "warm-up".into(),
            amount: 5,
            request_id,
        };

        app.scope(async || {
            let (first, again, other) = tokio::join!(
                commands.dispatch(once(), ctx()),
                commands.dispatch(once(), ctx()),
                commands.dispatch(open("other"), ctx()),
            );
            assert_eq!(first.unwrap()[0].event_id, request_id);
            assert!(
                matches!(
                    again,
                    Err(CommandBusError::AppendFailed {
                        source: EventStoreError::DuplicateEvent { event_id },
                        ..
                    }) if event_id == request_id
                ),
                "{again:?}"
            );
            other.unwrap();
            assert_eq!(statements.commits(), 1);
            assert_eq!(count("events", "").await, 3);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn same_aggregate_commands_in_one_batch_see_each_others_writes() {
        let db = TestDb::new();
        let (app, commands, statements) = setup(&db, "8", "100").await;

        app.scope(async || {
            // Joined futures queue in order: one batch, run one after another.
            let (opened, first, second, again) = tokio::join!(
                commands.dispatch(open("s"), ctx()),
                commands.dispatch(deposit("s", 5), ctx()),
                commands.dispatch(deposit("s", 7), ctx()),
                commands.dispatch(open("s"), ctx()),
            );
            assert_eq!(opened.unwrap()[0].sequence, 1);
            assert_eq!(first.unwrap()[0].sequence, 2);
            assert_eq!(second.unwrap()[0].sequence, 3);
            // The aggregate is open by then: the rule sees the batch's earlier writes.
            assert!(matches!(again, Err(CommandBusError::HandleFailed { .. })));
            assert_eq!(statements.commits(), 1);
            let store = app.resolve::<LaravelEventStore>().await;
            let stream = store.load_stream("Account", "s").await.unwrap();
            assert_eq!(stream.len(), 3);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_lone_command_waits_at_most_the_max_wait() {
        let db = TestDb::new();
        let max_wait = Duration::from_millis(40);
        let (app, commands, _) = setup(&db, "8", "40").await;
        app.scope(async || {
            // The same work without grouping (a command inside an app transaction), so the
            // bound below scales with the machine's load instead of assuming an idle one.
            let started = Instant::now();
            db::transaction(async |_| {
                commands.dispatch(open("base"), ctx()).await?;
                Ok(())
            })
            .await
            .unwrap();
            let base = started.elapsed();
            // Let the warm-up's writer task finish its last wait and stop, so the lone
            // command starts a writer, and a full wait, of its own.
            tokio::time::sleep(max_wait * 10).await;

            let started = Instant::now();
            commands.dispatch(open("lone"), ctx()).await.unwrap();
            let elapsed = started.elapsed();
            // It waited for batch-mates up to the max wait...
            assert!(elapsed >= max_wait - Duration::from_millis(5), "{elapsed:?}");
            // ...and no longer: the max wait plus the command's own work.
            assert!(
                elapsed < max_wait + base * 3 + Duration::from_millis(250),
                "{elapsed:?} (ungrouped: {base:?})"
            );
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_failed_commit_fails_every_command_of_the_batch() {
        let db = TestDb::new();
        let (app, commands, _) = setup(&db, "3", "500").await;
        // A deferred foreign key that the 'boom' event breaks: only COMMIT checks it.
        app.scope(async || {
            let statements: &[&str] = if is_postgres() {
                &[
                    "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
                    "CREATE TABLE children (parent_id INTEGER REFERENCES parents(id) \
                     DEFERRABLE INITIALLY DEFERRED)",
                    "CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                     IF NEW.aggregate_id = 'boom' THEN \
                     INSERT INTO children (parent_id) VALUES (42); END IF; \
                     RETURN NEW; END $$",
                    "CREATE TRIGGER boom AFTER INSERT ON events \
                     FOR EACH ROW EXECUTE FUNCTION boom()",
                ]
            } else {
                &[
                    "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
                    "CREATE TABLE children (parent_id INTEGER REFERENCES parents(id) \
                     DEFERRABLE INITIALLY DEFERRED)",
                    "CREATE TRIGGER boom AFTER INSERT ON events WHEN NEW.aggregate_id = 'boom' \
                     BEGIN INSERT INTO children (parent_id) VALUES (42); END",
                ]
            };
            for sql in statements {
                exec(sql).await;
            }
        })
        .await;

        let results = concurrently(
            &app,
            &commands,
            vec![open("ok-1"), open("boom"), open("ok-2")],
        )
        .await;
        for result in &results {
            assert!(
                matches!(result, Err(CommandBusError::AppendFailed { .. })),
                "{result:?}"
            );
        }
        let records = app.resolve::<Records>().await.all();
        assert!(!records.iter().any(|r| r.contains("ok-1")), "{records:?}");
        app.scope(async || assert_eq!(count("events", "").await, 1))
            .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn commands_inside_an_app_transaction_are_not_grouped() {
        let db = TestDb::new();
        let (app, commands, statements) = setup(&db, "8", "300").await;
        app.scope(async || {
            db::transaction(async |_| {
                create_widget("w").await?;
                commands.dispatch(open("inside"), ctx()).await?;
                Ok(())
            })
            .await
            .unwrap();
            // No batch: the command ran in the app's transaction, whose COMMIT is the only
            // one (a batch commits in a writer transaction of its own).
            assert_eq!(statements.commits(), 1);

            let result: laravel::Result<()> = db::transaction(async |_| {
                commands.dispatch(open("doomed"), ctx()).await?;
                Err(laravel::Error::msg("roll back"))
            })
            .await;
            assert!(result.is_err());
            assert_eq!(count("events", "WHERE aggregate_id = 'doomed'").await, 0);
            assert_eq!(count("events", "WHERE aggregate_id = 'inside'").await, 1);
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test]
    async fn group_commit_is_off_by_default_and_boot_rejects_nonsense() {
        let db = TestDb::new();
        let app = db.app();
        let store = app.resolve::<LaravelEventStore>().await;
        assert_eq!(store.group_commit(), None);
        assert!(GroupCommit::new(0, Duration::ZERO).is_err());
        assert!(!GroupCommit::new(1, Duration::ZERO).unwrap().is_on());

        for (max, wait) in [("0", "2"), ("1001", "2"), ("8", "5000")] {
            let error = db
                .configure()
                .with_env("ARC_GROUP_COMMIT_MAX_COMMANDS", max)
                .with_env("ARC_GROUP_COMMIT_MAX_WAIT_MS", wait)
                .create()
                .boot()
                .await
                .expect_err("invalid group commit");
            assert!(
                format!("{error:?}").contains("ARC_GROUP_COMMIT"),
                "{error:?}"
            );
        }
    }
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_panicking_command_does_not_hang_later_grouped_commands() {
        let db = TestDb::new();
        let (app, commands, _) = setup(&db, "8", "5").await;
        let limit = Duration::from_secs(5);

        let panicked = tokio::time::timeout(
            limit,
            app.scope(async || {
                commands
                    .dispatch(AccountCommand::Panic { id: "p".into() }, ctx())
                    .await
            }),
        )
        .await
        .expect("the panicking command returns instead of hanging");
        assert!(panicked.is_err(), "{panicked:?}");

        // The writer task died with the panic; the next grouped command still commits.
        let next = tokio::time::timeout(
            limit,
            app.scope(async || commands.dispatch(open("after-panic"), ctx()).await),
        )
        .await
        .expect("a grouped command after the panic does not hang");
        assert_eq!(next.unwrap()[0].sequence, 1);
        app.scope(async || {
            assert_eq!(
                count("events", "WHERE aggregate_id = 'after-panic'").await,
                1
            );
            assert_eq!(count("events", "WHERE aggregate_id = 'p'").await, 0);
        })
        .await;
    }
}

/// Before the response: panics for the `boom` account and records every other event.
async fn panicking_committed_listener(event: Event<ArcEventCommitted>, records: Inject<Records>) {
    if event.event.aggregate_id == "boom" {
        panic!("injected panic in the ArcEventCommitted listener of boom");
    }
    records.push(format!("committed {}", event.event.aggregate_id));
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_after_commit_panic_does_not_skip_the_other_grouped_deliveries() {
        let db = TestDb::new();
        let app = db
            .configure()
            .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
            .with_env("ARC_GROUP_COMMIT_MAX_COMMANDS", "3")
            .with_env("ARC_GROUP_COMMIT_MAX_WAIT_MS", "500")
            .with_events(|events, _| {
                events.listen(panicking_committed_listener);
            })
            .create();
        migrate(&app).await;
        let store = (*app.resolve::<LaravelEventStore>().await).clone();
        assert!(store.group_commit().is_some());
        let bus = app.resolve::<ArcLaravelEventBus>().await;
        let commands = Arc::new(command_bus::<Account>(&store, &bus).unwrap());
        let limit = Duration::from_secs(5);

        app.scope(async || {
            // Joined futures queue in order: `boom` runs first in the batch, so its panicking
            // delivery comes before the others' in the batch's after-commit chain.
            let (boom, ok, ok_2) = tokio::time::timeout(limit, async {
                tokio::join!(
                    commands.dispatch(open("boom"), ctx()),
                    commands.dispatch(open("ok"), ctx()),
                    commands.dispatch(open("ok-2"), ctx()),
                )
            })
            .await
            .expect("the batch returns");
            // Every command is committed, and its caller is told so.
            let boom = boom.unwrap();
            let ok = ok.unwrap();
            ok_2.unwrap();
            wait_for_deliveries().await;

            // The panic of `boom`'s listener did not skip the other commands' deliveries.
            let records = app.resolve::<Records>().await.all();
            assert!(records.contains(&"committed ok".to_owned()), "{records:?}");
            assert!(
                records.contains(&"committed ok-2".to_owned()),
                "{records:?}"
            );

            // Only the panicked delivery stays pending for the relay.
            store.flush_publication_cursor().await.unwrap();
            let pending: Vec<_> = store
                .clone()
                .with_publication_grace(Duration::ZERO)
                .pending_publications("Account", 10)
                .await
                .unwrap()
                .into_iter()
                .map(|event| event.event_id)
                .collect();
            assert_eq!(pending, [boom[0].event_id], "{ok:?}");

            // The next grouped command still runs.
            let next = tokio::time::timeout(limit, commands.dispatch(open("after"), ctx()))
                .await
                .expect("a grouped command after the panic does not hang");
            assert_eq!(next.unwrap()[0].sequence, 1);
        })
        .await;
    }
}
