//! Listener timing: `ArcEventDispatched` (and the inner Arc bus) after the response,
//! `ArcEventCommitted` (and the before-response Arc bus) before it; and the command's
//! transaction free of acknowledgement and cursor writes.
#[macro_use]
mod common;

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arc_core::command_bus::CommandContext;
use arc_core::event::Event as ArcEvent;
use arc_core::event_bus::{EventBus, EventHandler, InProcessEventBus};
use arc_core::event_store::EventStore;
use arc_laravel::LaravelCommandBus;
use arc_laravel::{
    ArcEventCommitted, ArcEventDispatched, ArcLaravelEventBus, Delivery, LaravelEventStore,
    command_bus, wait_for_deliveries,
};
use async_trait::async_trait;
use common::*;
use laravel::container::Inject;
use laravel::db;
use laravel::event::Event;
use laravel::testing::prelude::*;

/// How long the after-response listener takes: long enough that a loaded machine still
/// returns the command, and reads the records, before it finishes.
const SLOW: Duration = Duration::from_secs(2);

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

/// After the response: takes a while.
async fn slow_listener(event: Event<ArcEventDispatched>, records: Inject<Records>) {
    tokio::time::sleep(SLOW).await;
    records.push(format!("slow {}", event.event.event_type));
}

/// Before the response: sees the committed widget.
async fn committed_listener(
    event: Event<ArcEventCommitted>,
    records: Inject<Records>,
) -> laravel::Result<()> {
    let widgets = count("widgets", "").await;
    records.push(format!(
        "committed {} (widgets {widgets})",
        event.event.event_type
    ));
    Ok(())
}

fn app(db: &TestDb, delivery: Option<&str>) -> Application {
    let mut builder = db.configure().with_events(|events, _| {
        events.listen(slow_listener);
        events.listen(committed_listener);
    });
    if let Some(delivery) = delivery {
        builder = builder.with_env("ARC_EVENT_DELIVERY", delivery);
    }
    builder.create()
}

async fn commands(app: &Application, bus: &ArcLaravelEventBus) -> LaravelCommandBus<Account> {
    let store = app.resolve::<LaravelEventStore>().await;
    command_bus(&store, bus).unwrap()
}

async fn records(app: &Application) -> Vec<String> {
    app.resolve::<Records>().await.all()
}

backend_tests! {
    #[tokio::test]
    async fn after_response_listeners_run_once_the_command_returned() {
        let db = TestDb::new();
        let app = app(&db, None);
        migrate(&app).await;
        let bus = app.resolve::<ArcLaravelEventBus>().await;
        assert_eq!(bus.delivery(), Delivery::AfterResponse);
        let commands = commands(&app, &bus).await;

        let started = Instant::now();
        app.scope(async || {
            db::transaction(async |_| {
                create_widget("w").await?;
                commands.dispatch(open("a"), ctx()).await?;
                Ok(())
            })
            .await
            .unwrap();
        })
        .await;
        assert!(started.elapsed() < SLOW, "{:?}", started.elapsed());
        // The before-response listener ran; the slow after-response one hasn't finished.
        let all = records(&app).await;
        assert_eq!(all[0], "committed AccountOpened (widgets 1)");
        assert!(!all.contains(&"slow AccountOpened".to_owned()), "{all:?}");

        wait_for_deliveries().await;
        let all = records(&app).await;
        assert!(all.contains(&"slow AccountOpened".to_owned()), "{all:?}");
        assert!(
            all.contains(&"laravel AccountOpened 1 (widgets 1)".to_owned()),
            "{all:?}"
        );
    }
}

backend_tests! {
    #[tokio::test]
    async fn before_response_listeners_and_handlers_ran_when_the_command_returns() {
        let db = TestDb::new();
        let app = app(&db, None);
        migrate(&app).await;
        let (before, before_recorder) = recording_bus().await;
        let (after, after_recorder) = recording_bus().await;
        let bus = ArcLaravelEventBus::new(Arc::clone(after.inner()))
            .with_before_response(Arc::clone(before.inner()));
        let commands = commands(&app, &bus).await;

        app.scope(async || {
            db::transaction(async |_| {
                create_widget("w").await?;
                commands.dispatch(open("b"), ctx()).await?;
                // Nothing runs before the commit.
                assert!(before_recorder.seen.lock().unwrap().is_empty());
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(
                *before_recorder.seen.lock().unwrap(),
                ["arc AccountOpened 1"]
            );
            // Outside a transaction too.
            commands.dispatch(deposit("b", 3), ctx()).await.unwrap();
            assert_eq!(
                *before_recorder.seen.lock().unwrap(),
                ["arc AccountOpened 1", "arc Deposited 2"]
            );
        })
        .await;
        // (`ArcEventDispatched` listeners may have run in between, in the background.)
        let committed: Vec<String> = records(&app)
            .await
            .into_iter()
            .filter(|record| record.starts_with("committed"))
            .collect();
        assert_eq!(
            committed,
            [
                "committed AccountOpened (widgets 1)",
                "committed Deposited (widgets 1)"
            ]
        );
        wait_for_deliveries().await;
        assert_eq!(
            *after_recorder.seen.lock().unwrap(),
            ["arc AccountOpened 1", "arc Deposited 2"]
        );
    }
}

backend_tests! {
    #[tokio::test]
    async fn before_response_delivery_runs_everything_before_the_command_returns() {
        let db = TestDb::new();
        let app = app(&db, Some("before_response"));
        migrate(&app).await;
        let bus = app.resolve::<ArcLaravelEventBus>().await;
        assert_eq!(bus.delivery(), Delivery::BeforeResponse);
        let commands = commands(&app, &bus).await;

        let started = Instant::now();
        app.scope(async || commands.dispatch(open("s"), ctx()).await.unwrap())
            .await;
        assert!(started.elapsed() >= SLOW);
        let all = records(&app).await;
        assert_eq!(all[0], "committed AccountOpened (widgets 0)");
        let mut after: Vec<String> = all[1..].to_vec();
        after.sort();
        assert_eq!(
            after,
            ["laravel AccountOpened 1 (widgets 0)", "slow AccountOpened"]
        );

        let error = db
            .configure()
            .with_env("ARC_EVENT_DELIVERY", "later")
            .create()
            .boot()
            .await
            .expect_err("an unknown delivery is rejected");
        assert!(
            format!("{error:?}").contains("ARC_EVENT_DELIVERY"),
            "{error:?}"
        );
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_rollback_delivers_nothing_in_either_mode() {
        for delivery in [Delivery::AfterResponse, Delivery::BeforeResponse] {
            let db = TestDb::new();
            let app = app(&db, None);
            migrate(&app).await;
            let (before, before_recorder) = recording_bus().await;
            let (after, after_recorder) = recording_bus().await;
            let bus = ArcLaravelEventBus::new(Arc::clone(after.inner()))
                .with_before_response(Arc::clone(before.inner()))
                .with_delivery(delivery);
            let commands = commands(&app, &bus).await;

            app.scope(async || {
                let result: laravel::Result<()> = db::transaction(async |_| {
                    create_widget("doomed").await?;
                    commands.dispatch(open("r"), ctx()).await?;
                    Err(laravel::Error::msg("roll back"))
                })
                .await;
                assert!(result.is_err());
                assert_eq!(count("events", "").await, 0);
            })
            .await;
            wait_for_deliveries().await;
            assert!(records(&app).await.is_empty(), "{delivery:?}");
            assert!(before_recorder.seen.lock().unwrap().is_empty());
            assert!(after_recorder.seen.lock().unwrap().is_empty());

            // The lane isn't blocked by the rolled-back batch.
            app.scope(async || commands.dispatch(open("next"), ctx()).await.unwrap())
                .await;
            wait_for_deliveries().await;
            assert_eq!(
                *after_recorder.seen.lock().unwrap(),
                ["arc AccountOpened 1"]
            );
        }
    }
}

/// An Arc handler that takes a while on an aggregate's first event.
#[derive(Clone, Default)]
struct SlowFirst {
    seen: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl EventHandler for SlowFirst {
    fn handles(&self) -> Vec<String> {
        vec!["AccountOpened".into(), "Deposited".into()]
    }

    async fn handle(
        &self,
        event: &ArcEvent,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if event.sequence == 1 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.seen
            .lock()
            .unwrap()
            .push(format!("{} {}", event.aggregate_id, event.sequence));
        Ok(())
    }
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn after_response_batches_are_delivered_in_commit_order() {
        let db = TestDb::new();
        let app = app(&db, None);
        migrate(&app).await;
        let handler = SlowFirst::default();
        let mut inner = InProcessEventBus::new();
        inner.subscribe(Box::new(handler.clone())).await.unwrap();
        let bus = ArcLaravelEventBus::new(Arc::new(inner));
        let commands = commands(&app, &bus).await;

        app.scope(async || {
            commands.dispatch(open("o"), ctx()).await.unwrap();
            for amount in 1..=3 {
                db::transaction(async |_| {
                    commands.dispatch(deposit("o", amount), ctx()).await?;
                    Ok(())
                })
                .await
                .unwrap();
            }
        })
        .await;
        wait_for_deliveries().await;
        assert_eq!(*handler.seen.lock().unwrap(), ["o 1", "o 2", "o 3", "o 4"]);
    }
}

/// Every statement the application's connections run, captured with `db::listen`.
#[derive(Clone, Default)]
struct Statements(Arc<Mutex<Vec<Statement>>>);

/// A statement's SQL and its visible bindings.
type Statement = (String, Vec<Option<String>>);

impl Statements {
    fn listen(&self) {
        let captured = Arc::clone(&self.0);
        db::listen(move |query| {
            captured.lock().unwrap().push((
                query.sql.clone(),
                query.bindings.iter().map(|b| b.value.clone()).collect(),
            ));
        });
    }

    fn take(&self) -> Vec<Statement> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

backend_tests! {
    #[tokio::test]
    async fn the_command_transaction_writes_no_cursor_or_acknowledgement() {
        let db = TestDb::new();
        // No background flush runs while the command's statements are captured.
        let app = db
            .configure()
            .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "3600000")
            .create();
        migrate(&app).await;
        let store = (*app.resolve::<LaravelEventStore>().await).clone();
        let bus = app.resolve::<ArcLaravelEventBus>().await;
        let commands = commands(&app, &bus).await;
        let statements = Statements::default();

        app.scope(async || {
            statements.listen();
            // The first published append of a type seeds its cursor after the commit.
            commands.dispatch(open("e"), ctx()).await.unwrap();
            wait_for_deliveries().await;
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(cursor("Account").await, Some(1));
            statements.take();

            db::transaction(async |_| {
                create_widget("w").await?;
                commands.dispatch(deposit("e", 5), ctx()).await?;
                Ok(())
            })
            .await
            .unwrap();
            let sql: Vec<String> = statements.take().into_iter().map(|(sql, _)| sql).collect();
            assert!(
                sql.iter().any(|s| s.starts_with("INSERT INTO events")),
                "{sql:#?}"
            );
            assert!(
                !sql.iter().any(|s| s.contains("event_publication")),
                "{sql:#?}"
            );

            // Delivered and acknowledged in memory; a flush of its own persists it.
            wait_for_deliveries().await;
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(cursor("Account").await, Some(2));
        })
        .await;
    }
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn acknowledgements_are_written_once_per_event_under_concurrency() {
        let db = TestDb::new();
        // Frequent background flushes, racing explicit ones.
        let app = db
            .configure_contended()
            .with_env("ARC_PUBLICATION_ACK_FLUSH_MS", "5")
            .create();
        migrate(&app).await;
        let store = (*app.resolve::<LaravelEventStore>().await).clone();
        let bus = app.resolve::<ArcLaravelEventBus>().await;
        let commands = Arc::new(commands(&app, &bus).await);
        let statements = Statements::default();
        app.scope(async || statements.listen()).await;

        let workers = 8;
        let per_worker = 6;
        let tasks: Vec<_> = (0..workers)
            .map(|worker| {
                let app = app.clone();
                let commands = Arc::clone(&commands);
                let store = store.clone();
                tokio::spawn(async move {
                    app.scope(async || {
                        let id = format!("c-{worker}");
                        commands.dispatch(open(&id), ctx()).await.unwrap();
                        for amount in 1..per_worker {
                            db::transaction(async |_| {
                                create_widget("w").await?;
                                commands.dispatch(deposit(&id, amount), ctx()).await?;
                                Ok(())
                            })
                            .await
                            .unwrap();
                            if amount % 2 == 0 {
                                store.flush_publication_cursor().await.unwrap();
                            }
                        }
                    })
                    .await;
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        wait_for_deliveries().await;
        app.scope(async || {
            store.flush_publication_cursor().await.unwrap();
            assert!(
                store
                    .pending_publications("Account", 100)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(cursor("Account").await, Some(workers * per_worker));
        })
        .await;

        let mut written = Vec::new();
        for (sql, bindings) in statements.take() {
            if sql.contains("INTO event_publication_acks (id) SELECT value") {
                // The bound JSON array, inside the `Debug` of the bound value.
                let raw = bindings[0].as_deref().expect("visible ids");
                let json = &raw[raw.find('[').expect(raw)..=raw.rfind(']').expect(raw)];
                let ids: Vec<i64> =
                    serde_json::from_str(json).unwrap_or_else(|error| panic!("{raw}: {error}"));
                written.extend(ids);
            }
        }
        let unique: HashSet<i64> = written.iter().copied().collect();
        assert_eq!(
            unique.len(),
            written.len(),
            "an ack was written twice: {written:?}"
        );
        assert_eq!(written.len() as i64, workers * per_worker);
    }
}

/// A before-response Arc bus that holds the batch of `("o", 1)` until released.
#[derive(Clone, Default)]
struct Gate {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl EventBus for Gate {
    async fn publish(&self, events: Vec<ArcEvent>) -> arc_core::event_bus::EventBusResult<()> {
        if events
            .iter()
            .any(|event| event.aggregate_id == "o" && event.sequence == 1)
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }

    async fn subscribe(
        &mut self,
        _: Box<dyn EventHandler>,
    ) -> arc_core::event_bus::EventBusResult<()> {
        Ok(())
    }
}

/// A command bus built by hand, with `gate` between the commit and the main bus's publish.
async fn gated_commands(app: &Application, gate: &Gate) -> Arc<LaravelCommandBus<Account>> {
    let store = (*app.resolve::<LaravelEventStore>().await).clone();
    let bus = (*app.resolve::<ArcLaravelEventBus>().await).clone();
    let inner =
        arc_core::command_bus::CommandBus::new(Box::new(store.clone()), Box::new(bus.clone()))
            .with_durable_publication()
            .unwrap()
            .with_before_response(Box::new(gate.clone()));
    Arc::new(LaravelCommandBus::new(inner, store).with_event_bus(&bus))
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn standalone_commands_are_delivered_in_commit_order() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let gate = Gate::default();
        let commands = gated_commands(&app, &gate).await;

        // A commits `o 1` and stops between its commit and its main bus's publish.
        let first = tokio::spawn({
            let (app, commands) = (app.clone(), Arc::clone(&commands));
            async move {
                app.scope(async || commands.dispatch(open("o"), ctx()).await)
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
            .await
            .expect("the first command reached the gate");
        // B loads the committed `o 1`, commits `o 2` and returns.
        app.scope(async || commands.dispatch(deposit("o", 1), ctx()).await)
            .await
            .unwrap();
        gate.release.notify_one();
        first.await.unwrap().unwrap();
        app.scope(async || wait_for_deliveries().await).await;

        let delivered: Vec<String> = records(&app)
            .await
            .into_iter()
            .filter(|record| record.starts_with("laravel "))
            .collect();
        assert_eq!(
            delivered,
            [
                "laravel AccountOpened 1 (widgets 0)",
                "laravel Deposited 2 (widgets 0)"
            ],
        );
    }
}

backend_tests! {
    #[tokio::test]
    async fn a_failed_append_does_not_block_later_deliveries() {
        let db = TestDb::new();
        let app = db.migrated().await;
        let commands = gated_commands(&app, &Gate::default()).await;
        let commands = Arc::into_inner(commands)
            .unwrap()
            .with_snapshot_policy(arc_core::command_bus::SnapshotPolicy::EveryNEvents(1));
        app.scope(async || {
            // The snapshot write fails after the events were inserted (and the ticket reserved):
            // the append rolls back.
            if is_postgres() {
                exec(
                    "CREATE FUNCTION reject_snapshot() RETURNS trigger LANGUAGE plpgsql AS \
                     $$ BEGIN RAISE EXCEPTION 'injected snapshot failure'; END $$",
                )
                .await;
                exec(
                    "CREATE TRIGGER reject_snapshot BEFORE INSERT ON snapshots \
                     FOR EACH ROW EXECUTE FUNCTION reject_snapshot()",
                )
                .await;
            } else {
                exec(
                    "CREATE TRIGGER reject_snapshot BEFORE INSERT ON snapshots \
                     BEGIN SELECT RAISE(ABORT, 'injected snapshot failure'); END",
                )
                .await;
            }
            assert!(commands.dispatch(open("failed"), ctx()).await.is_err());
            if is_postgres() {
                exec("DROP TRIGGER reject_snapshot ON snapshots").await;
            } else {
                exec("DROP TRIGGER reject_snapshot").await;
            }

            commands.dispatch(open("next"), ctx()).await.unwrap();
            // Hang detection, not a timing claim.
            tokio::time::timeout(Duration::from_secs(30), wait_for_deliveries())
                .await
                .expect("the lane was not blocked by the failed append");
        })
        .await;
        assert_eq!(
            records(&app).await,
            ["laravel AccountOpened 1 (widgets 0)"],
            "only the committed command was delivered"
        );
    }
}

/// Held by `gated_listener` until released.
static LISTENER_GATE: std::sync::LazyLock<(tokio::sync::Notify, tokio::sync::Notify)> =
    std::sync::LazyLock::new(Default::default);

/// The gate and `arc_core`'s process-wide wait are shared: the backends' runs take turns.
static GATED: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// After the response: waits for the test to release it.
async fn gated_listener(event: Event<ArcEventDispatched>, records: Inject<Records>) {
    LISTENER_GATE.0.notify_one();
    LISTENER_GATE.1.notified().await;
    records.push(format!("gated {}", event.event.event_type));
}

backend_tests! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_running_background_delivery_is_in_flight_for_core_and_awaited() {
        let _turn = GATED.lock().await;
        let db = TestDb::new();
        let app = db
            .configure()
            .with_events(|events, _| {
                events.listen(gated_listener);
            })
            .create();
        migrate(&app).await;
        let store = (*app.resolve::<LaravelEventStore>().await).clone();
        let bus = (*app.resolve::<ArcLaravelEventBus>().await).clone();
        let commands = Arc::new(command_bus::<Account>(&store, &bus).unwrap());
        // Hang detection, not a timing claim.
        let limit = Duration::from_secs(30);

        app.scope(async || {
            let events = commands.dispatch(open("held"), ctx()).await.unwrap();
            tokio::time::timeout(limit, LISTENER_GATE.0.notified())
                .await
                .expect("the background delivery reached the listener");
            let event_id = events[0].event_id;

            assert!(arc_core::delivery::is_in_flight(event_id));
            let relayed =
                arc_core::publication::relay_pending_publications(&store, &bus, "Account", 10).await;
            assert_eq!(
                relayed.unwrap(),
                0,
                "the relay stops at the running delivery"
            );

            let bus_wait = tokio::spawn({
                let commands = Arc::clone(&commands);
                async move { commands.wait_for_deliveries().await }
            });
            let core_wait = tokio::spawn(arc_core::delivery::wait_for_deliveries());
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                !bus_wait.is_finished(),
                "LaravelCommandBus::wait_for_deliveries waits"
            );
            assert!(
                !core_wait.is_finished(),
                "arc_core::delivery::wait_for_deliveries waits"
            );

            LISTENER_GATE.1.notify_one();
            tokio::time::timeout(limit, bus_wait)
                .await
                .unwrap()
                .unwrap();
            tokio::time::timeout(limit, core_wait)
                .await
                .unwrap()
                .unwrap();
            store.flush_publication_cursor().await.unwrap();
            assert!(
                store
                    .pending_publications("Account", 10)
                    .await
                    .unwrap()
                    .is_empty()
            );
        })
        .await;
        let records = records(&app).await;
        assert_eq!(
            records
                .iter()
                .filter(|r| r.as_str() == "gated AccountOpened")
                .count(),
            1,
            "{records:?}"
        );
    }
}
