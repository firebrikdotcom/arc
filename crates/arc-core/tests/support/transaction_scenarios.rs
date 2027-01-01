//! Backend-independent acceptance scenarios for ADR 0007 (`CommandBus::transaction`). Each
//! backend test file includes this module, implements [`Backend`] and expands
//! `all_transaction_tests!`. Every scenario gets a database of its own.
#![allow(dead_code, async_fn_in_trait)]

use arc_core::{
    aggregate::{Aggregate, Command},
    audit::AuditMetadata,
    command_bus::{CommandBus, CommandBusError, CommandContext, SnapshotPolicy},
    event::{Event, NewEvent},
    event_bus::{EventBus, EventHandler, InProcessEventBus},
    event_store::{
        AppendRequest, BatchAppendError, EventStore, EventStoreError, EventStoreResult,
        TransactionScope, VersionCheck,
    },
    projection::{
        ProjectionEngine, ProjectionEngineHandler, ProjectionError, ProjectionResult, Projector,
    },
    read_model_store::{ReadModelStore, Upsert},
    snapshot::Snapshot,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use uuid::Uuid;

/// One database under test. Every `store` call returns a store with connections of its own.
pub trait Backend: Sized + Send + Sync + 'static {
    type Events: EventStore + Clone + 'static;
    /// Durable publication and signatures.
    const SQL: bool;
    /// `None` skips the scenario (no live database configured).
    async fn new() -> Option<Self>;
    async fn store(&self) -> Self::Events;
    /// As `store`, signing events with a key made of `key` bytes.
    async fn signed_store(&self, key: u8) -> Self::Events;
    /// As `signed_store`, with signatures that cover the actor.
    async fn actor_signed_store(&self, key: u8) -> Self::Events;
    async fn read_models(&self) -> Arc<dyn ReadModelStore>;
    /// Create the `balances` view.
    async fn create_view(&self);
    /// The rows of `table`.
    async fn count(&self, table: &str) -> i64;
    async fn exec(&self, sql: &str);
}

// ---------------------------------------------------------------- aggregates

#[derive(Debug, Clone)]
pub enum AccountCommand {
    Deposit {
        id: String,
        amount: i64,
        note: Uuid,
    },
    Withdraw {
        id: String,
        amount: i64,
        note: Uuid,
    },
    /// Decides that nothing has to change.
    Touch {
        id: String,
    },
}

pub fn deposit(id: &str, amount: i64) -> AccountCommand {
    deposit_as(id, amount, Uuid::new_v4())
}

/// A deposit whose event has the id `note`.
pub fn deposit_as(id: &str, amount: i64, note: Uuid) -> AccountCommand {
    AccountCommand::Deposit {
        id: id.into(),
        amount,
        note,
    }
}

pub fn withdraw(id: &str, amount: i64) -> AccountCommand {
    AccountCommand::Withdraw {
        id: id.into(),
        amount,
        note: Uuid::new_v4(),
    }
}

impl Command for AccountCommand {
    fn aggregate_id(&self) -> &str {
        match self {
            Self::Deposit { id, .. } | Self::Withdraw { id, .. } | Self::Touch { id } => id,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("not enough money")]
pub struct NotEnough;

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Account {
    pub balance: i64,
    version: i64,
}

#[async_trait]
impl Aggregate for Account {
    type Command = AccountCommand;
    type Event = ();
    type Error = NotEnough;
    fn aggregate_type() -> &'static str {
        "Account"
    }
    fn version(&self) -> i64 {
        self.version
    }
    async fn handle(&self, command: AccountCommand) -> Result<Vec<Event>, NotEnough> {
        let (id, amount, note) = match command {
            AccountCommand::Deposit { id, amount, note } => (id, amount, note),
            AccountCommand::Withdraw { id, amount, note } if self.balance >= amount => {
                (id, -amount, note)
            }
            AccountCommand::Withdraw { .. } => return Err(NotEnough),
            AccountCommand::Touch { .. } => return Ok(vec![]),
        };
        let mut event = Event::new(NewEvent {
            aggregate_type: "Account",
            aggregate_id: &id,
            sequence: self.version + 1,
            event_type: "Moved",
            payload: json!({ "amount": amount }),
        });
        event.event_id = note;
        Ok(vec![event])
    }
    fn apply(&mut self, event: &Event) {
        self.balance += event.payload["amount"].as_i64().unwrap();
        self.version = event.sequence;
    }
}

/// Another aggregate type: one entry per transfer.
#[derive(Debug, Clone)]
pub struct Record(pub String);

impl Command for Record {
    fn aggregate_id(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Ledger {
    version: i64,
}

#[async_trait]
impl Aggregate for Ledger {
    type Command = Record;
    type Event = ();
    type Error = NotEnough;
    fn aggregate_type() -> &'static str {
        "Ledger"
    }
    fn version(&self) -> i64 {
        self.version
    }
    async fn handle(&self, command: Record) -> Result<Vec<Event>, NotEnough> {
        Ok(vec![Event::new(NewEvent {
            aggregate_type: "Ledger",
            aggregate_id: &command.0,
            sequence: self.version + 1,
            event_type: "Recorded",
            payload: json!({}),
        })])
    }
    fn apply(&mut self, event: &Event) {
        self.version = event.sequence;
    }
}

// ------------------------------------------------------------------- helpers

pub fn ctx() -> CommandContext {
    CommandContext::for_actor("tester")
}

/// Count one injected failure down; `false` when none is left.
fn take_one(failures: &Mutex<usize>) -> bool {
    let mut left = failures.lock().unwrap();
    let fail = *left > 0;
    *left = left.saturating_sub(1);
    fail
}

/// Keeps every published event; the first `failures` calls fail.
#[derive(Clone, Default)]
pub struct Published {
    pub events: Arc<Mutex<Vec<Event>>>,
    failures: Arc<Mutex<usize>>,
}

impl Published {
    pub fn failing(times: usize) -> Self {
        let published = Self::default();
        *published.failures.lock().unwrap() = times;
        published
    }
    pub fn len(&self) -> usize {
        self.events.lock().unwrap().len()
    }
}

#[async_trait]
impl EventBus for Published {
    async fn publish(&self, events: Vec<Event>) -> arc_core::event_bus::EventBusResult<()> {
        let fail = take_one(&self.failures);
        if fail {
            return Err(arc_core::event_bus::EventBusError::other("injected outage"));
        }
        self.events.lock().unwrap().extend(events);
        Ok(())
    }
    async fn subscribe(
        &mut self,
        _: Box<dyn EventHandler>,
    ) -> arc_core::event_bus::EventBusResult<()> {
        Ok(())
    }
}

pub fn bus<A: Aggregate>(store: impl EventStore + 'static, published: &Published) -> CommandBus<A> {
    CommandBus::new(Box::new(store), Box::new(published.clone()))
}

pub async fn balance<S: EventStore>(store: &S, id: &str) -> i64 {
    Account::from_events(store.load_stream("Account", id).await.unwrap()).balance
}

fn append_error(error: CommandBusError) -> (String, EventStoreError) {
    match error {
        CommandBusError::AppendFailed {
            aggregate_id,
            source,
        } => (aggregate_id, source),
        other => panic!("expected AppendFailed, got {other:?}"),
    }
}

/// `inner`, whose first `failures` commits lose a race.
#[derive(Clone)]
pub struct Flaky<S> {
    inner: S,
    failures: Arc<Mutex<usize>>,
}

#[async_trait]
impl<S: EventStore> EventStore for Flaky<S> {
    async fn append(
        &self,
        id: &str,
        check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.inner.append(id, check, events).await
    }
    async fn append_batch(&self, requests: Vec<AppendRequest<'_>>) -> Result<(), BatchAppendError> {
        let fail = take_one(&self.failures);
        if fail {
            return Err(EventStoreError::transient("injected deadlock").into());
        }
        self.inner.append_batch(requests).await
    }
    async fn transaction_scope(&self) -> EventStoreResult<Option<TransactionScope>> {
        self.inner.transaction_scope().await
    }
    async fn load(&self, id: &str) -> EventStoreResult<Vec<Event>> {
        self.inner.load(id).await
    }
    async fn load_from(&self, id: &str, from: i64) -> EventStoreResult<Vec<Event>> {
        self.inner.load_from(id, from).await
    }
    async fn stream_all(&self, from: i64) -> EventStoreResult<Vec<Event>> {
        self.inner.stream_all(from).await
    }
    async fn get_version(&self, id: &str) -> EventStoreResult<i64> {
        self.inner.get_version(id).await
    }
    async fn load_snapshot_for(&self, kind: &str, id: &str) -> EventStoreResult<Option<Snapshot>> {
        self.inner.load_snapshot_for(kind, id).await
    }
}

struct Balances;

#[async_trait]
impl Projector for Balances {
    fn name(&self) -> &str {
        "balances"
    }
    fn handles(&self) -> Vec<String> {
        vec!["Moved".into()]
    }
    async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        let error =
            |e: arc_core::read_model_store::ReadModelError| ProjectionError::other(e.to_string());
        let id = &event.aggregate_id;
        let before = store
            .get("balances", id)
            .await
            .map_err(error)?
            .map_or(0, |row| row["balance"].as_i64().unwrap());
        let balance = before + event.payload["amount"].as_i64().unwrap();
        store
            .upsert(Upsert::new(
                "balances",
                id,
                json!({"id": id, "version": event.sequence, "balance": balance}),
            ))
            .await
            .map_err(error)
    }
}

/// A before-response bus that keeps the `balances` view current.
async fn projections<B: Backend>(db: &B) -> (Box<InProcessEventBus>, Arc<dyn ReadModelStore>) {
    db.create_view().await;
    let read_models = db.read_models().await;
    let mut engine = ProjectionEngine::new(Box::new(db.store().await));
    engine.register_projector(Box::new(Balances), read_models.clone(), "balances");
    let engine = Arc::new(engine);
    let report = engine.sync_all().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
    let mut bus = InProcessEventBus::new();
    bus.subscribe(Box::new(ProjectionEngineHandler::new(engine)))
        .await
        .unwrap();
    (Box::new(bus), read_models)
}

fn request<'a>(kind: &'a str, id: &'a str, events: Vec<Event>, durable: bool) -> AppendRequest<'a> {
    AppendRequest::new(kind, id, VersionCheck::New, events).with_queue_publication(durable)
}

pub fn moved(kind: &str, id: &str, sequence: i64, event_id: Uuid) -> Event {
    let mut event = Event::new(NewEvent {
        aggregate_type: kind,
        aggregate_id: id,
        sequence,
        event_type: "Moved",
        payload: json!({ "amount": 1 }),
    })
    .with_audit(AuditMetadata::system());
    event.event_id = event_id;
    event
}

// ----------------------------------------------------------------- scenarios

pub async fn transaction_saves_two_aggregates<B: Backend>(db: B) {
    let store = db.store().await;
    let published = Published::default();
    // Each bus has a store of its own, as two stacks of one application do.
    let accounts = Arc::new(bus::<Account>(store.clone(), &published));
    let ledger = Arc::new(bus::<Ledger>(db.store().await, &published));
    accounts.dispatch(deposit("a", 100), ctx()).await.unwrap();

    // Spawned: the transaction's future is `Send`.
    let (accounts2, ledger2) = (accounts.clone(), ledger.clone());
    let answer = tokio::spawn(async move {
        let (accounts, ledger) = (&accounts2, &ledger2);
        accounts
            .transaction(|tx| async move {
                tx.dispatch(accounts, withdraw("a", 30), ctx()).await?;
                tx.dispatch(accounts, deposit("b", 30), ctx()).await?;
                tx.dispatch(ledger, Record("a".into()), ctx()).await?;
                Ok::<_, CommandBusError>("moved")
            })
            .await
    })
    .await
    .unwrap()
    .unwrap();

    assert_eq!(answer, "moved");
    assert_eq!(balance(&store, "a").await, 70);
    assert_eq!(balance(&store, "b").await, 30);
    // The same id in another aggregate type is another stream.
    assert_eq!(store.load_stream("Ledger", "a").await.unwrap().len(), 1);
    let stored: Vec<_> = store.stream_all(0).await.unwrap()[1..].to_vec();
    assert_eq!(
        stored
            .iter()
            .map(|e| (e.aggregate_type.as_str(), e.aggregate_id.as_str()))
            .collect::<Vec<_>>(),
        [("Account", "a"), ("Account", "b"), ("Ledger", "a")],
        "stored in dispatch order"
    );
    assert_eq!(
        published.events.lock().unwrap()[1..],
        stored,
        "published in dispatch order, as stored"
    );
}

/// The second command sees the first one's events; signatures and snapshots continue too.
pub async fn two_commands_on_one_aggregate_chain<B: Backend>(db: B) {
    let store = db.signed_store(7).await;
    let published = Published::default();
    let accounts = bus::<Account>(store.clone(), &published)
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(2));
    let accounts = &accounts;
    accounts
        .transaction(|tx| async move {
            tx.dispatch(accounts, deposit("a", 10), ctx()).await?;
            tx.dispatch(accounts, withdraw("a", 4), ctx()).await?;
            let third = tx.dispatch(accounts, withdraw("a", 5), ctx()).await?;
            assert_eq!(third[0].sequence, 3);
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap();
    // Loading verifies the signatures.
    assert_eq!(balance(&store, "a").await, 1);
    let snapshot = store
        .load_snapshot_for("Account", "a")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.version, 2, "one snapshot every two events");
    // The next commands resume from that snapshot.
    let error = accounts
        .dispatch(withdraw("a", 2), ctx())
        .await
        .unwrap_err();
    assert!(matches!(error, CommandBusError::HandleFailed { .. }));
    accounts.dispatch(withdraw("a", 1), ctx()).await.unwrap();
    assert_eq!(balance(&store, "a").await, 0);
}

/// The last command is refused: no event, publication row, snapshot or read model of any
/// aggregate is left. The same commands without the refusal write all of them.
pub async fn a_failing_last_command_leaves_nothing<B: Backend>(db: B) {
    let store = db.store().await;
    let published = Published::default();
    let (projections, read_models) = projections(&db).await;
    let mut accounts = bus::<Account>(store.clone(), &published)
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(1))
        .with_before_response(projections);
    let mut ledger = bus::<Ledger>(db.store().await, &published)
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(1));
    if B::SQL {
        accounts = accounts.with_durable_publication().unwrap();
        ledger = ledger.with_durable_publication().unwrap();
    }
    let (accounts, ledger) = (&accounts, &ledger);
    let run = |last: i64| {
        accounts.transaction(move |tx| async move {
            tx.dispatch(accounts, deposit("a", 10), ctx()).await?;
            tx.dispatch(ledger, Record("l".into()), ctx()).await?;
            tx.dispatch(accounts, withdraw("a", last), ctx()).await?;
            Ok::<_, CommandBusError>(())
        })
    };
    let checkpoints = db.count("projection_checkpoints").await;

    let error = run(11).await.unwrap_err();
    assert!(
        matches!(error, CommandBusError::HandleFailed { .. }),
        "{error:?}"
    );
    for table in ["events", "snapshots", "balances"] {
        assert_eq!(db.count(table).await, 0, "{table}");
    }
    if B::SQL {
        assert_eq!(db.count("event_publication_cursors").await, 0);
        assert_eq!(db.count("event_publication_acks").await, 0);
    }
    assert_eq!(db.count("projection_checkpoints").await, checkpoints);
    assert_eq!(published.len(), 0);

    run(4).await.unwrap();
    assert_eq!(db.count("events").await, 3);
    assert_eq!(db.count("snapshots").await, 2);
    let row = read_models.get("balances", "a").await.unwrap().unwrap();
    assert_eq!(row["balance"], 6, "the read model is current on return");
    if B::SQL {
        assert_eq!(db.count("event_publication_cursors").await, 2);
    }
    assert_eq!(published.len(), 3);
}

/// The closure ignores a refused command and returns `Ok`.
pub async fn swallowed_error_still_saves_nothing<B: Backend>(db: B) {
    let store = db.store().await;
    let published = Published::default();
    let accounts = &bus::<Account>(store.clone(), &published);
    let error = accounts
        .transaction(|tx| async move {
            tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            let refused = tx.dispatch(accounts, withdraw("b", 1), ctx()).await;
            assert!(refused.is_err());
            let after = tx.dispatch(accounts, deposit("c", 1), ctx()).await;
            assert!(matches!(after, Err(CommandBusError::HandleFailed { .. })));
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CommandBusError::HandleFailed { aggregate_id, .. } if aggregate_id == "b"),
        "{error:?}"
    );
    assert_eq!(db.count("events").await, 0);
    assert_eq!(published.len(), 0);
}

pub async fn closure_error_saves_nothing<B: Backend>(db: B) {
    #[derive(Debug, PartialEq)]
    enum AppError {
        ChangedMyMind,
        Bus(String),
    }
    impl From<CommandBusError> for AppError {
        fn from(error: CommandBusError) -> Self {
            Self::Bus(error.to_string())
        }
    }
    let store = db.store().await;
    let published = Published::default();
    let accounts = &bus::<Account>(store.clone(), &published);
    let error = accounts
        .transaction(|tx| async move {
            tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            Err::<(), _>(AppError::ChangedMyMind)
        })
        .await
        .unwrap_err();
    assert_eq!(error, AppError::ChangedMyMind);
    assert_eq!(db.count("events").await, 0);
    assert_eq!(published.len(), 0);
}

/// Handlers run after the commit: each one already finds every aggregate's events stored.
pub async fn events_are_published_after_commit<B: Backend>(db: B) {
    struct Reads<S> {
        store: S,
        seen: Arc<Mutex<Vec<(usize, usize)>>>,
    }
    #[async_trait]
    impl<S: EventStore> EventHandler for Reads<S> {
        fn handles(&self) -> Vec<String> {
            vec!["Moved".into(), "Recorded".into()]
        }
        async fn handle(&self, _: &Event) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            let accounts = self.store.load_stream("Account", "a").await?.len();
            let ledger = self.store.load_stream("Ledger", "l").await?.len();
            self.seen.lock().unwrap().push((accounts, ledger));
            Ok(())
        }
    }
    let seen = Arc::default();
    let handlers = |store| {
        let seen = Arc::clone(&seen);
        async move {
            let mut bus = InProcessEventBus::new();
            bus.subscribe(Box::new(Reads { store, seen }))
                .await
                .unwrap();
            Box::new(bus)
        }
    };
    let store = db.store().await;
    let other = db.store().await;
    let accounts =
        &CommandBus::<Account>::new(Box::new(store.clone()), handlers(other.clone()).await);
    let ledger = &CommandBus::<Ledger>::new(Box::new(store), handlers(other).await);
    let during = &seen;
    accounts
        .transaction(|tx| async move {
            tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            tx.dispatch(ledger, Record("l".into()), ctx()).await?;
            assert!(
                during.lock().unwrap().is_empty(),
                "nothing is published yet"
            );
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), [(1, 1), (1, 1)]);
}

/// Another writer moves the second aggregate while the closure runs.
pub async fn conflict_on_second_aggregate_rolls_back_first<B: Backend>(db: B) {
    let store = db.store().await;
    let published = Published::default();
    let accounts = bus::<Account>(store.clone(), &published)
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(1));
    let accounts = &if B::SQL {
        accounts.with_durable_publication().unwrap()
    } else {
        accounts
    };
    let other = &bus::<Account>(db.store().await, &Published::default())
        .with_snapshot_policy(SnapshotPolicy::Disabled);
    accounts.dispatch(deposit("a", 10), ctx()).await.unwrap();
    accounts.dispatch(deposit("b", 10), ctx()).await.unwrap();
    let runs = &AtomicUsize::new(0);

    let error = accounts
        .transaction(|tx| async move {
            runs.fetch_add(1, Ordering::SeqCst);
            tx.dispatch(accounts, withdraw("a", 5), ctx()).await?;
            tx.dispatch(accounts, deposit("b", 5), ctx()).await?;
            other.dispatch(deposit("b", 1), ctx()).await?;
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap_err();

    let (aggregate_id, source) = append_error(error);
    assert_eq!(aggregate_id, "b");
    assert!(
        matches!(
            source,
            EventStoreError::ConcurrencyConflict {
                expected: 1,
                actual: 2,
                ..
            }
        ),
        "{source:?}"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1, "a conflict is not retried");
    assert_eq!(balance(&store, "a").await, 10);
    assert_eq!(balance(&store, "b").await, 11, "only the other writer's");
    for id in ["a", "b"] {
        let snapshot = store.load_snapshot_for("Account", id).await.unwrap();
        assert_eq!(snapshot.unwrap().version, 1);
    }
    assert_eq!(published.len(), 2);
}

/// A stored id, or one used twice in the transaction, saves nothing. A stored id is reported
/// even when another command is a version conflict.
pub async fn duplicate_event_ids_save_nothing<B: Backend>(db: B) {
    let store = db.store().await;
    let published = Published::default();
    let accounts = &bus::<Account>(store.clone(), &published);
    let other = &bus::<Account>(db.store().await, &Published::default());
    let (stored, twice) = (Uuid::new_v4(), Uuid::new_v4());
    accounts
        .dispatch(deposit_as("old", 1, stored), ctx())
        .await
        .unwrap();
    accounts.dispatch(deposit("a", 1), ctx()).await.unwrap();

    let run = |second: Uuid, third: Uuid, conflict: bool| {
        accounts.transaction(move |tx| async move {
            tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            tx.dispatch(accounts, deposit_as("b", 1, second), ctx())
                .await?;
            tx.dispatch(accounts, deposit_as("c", 1, third), ctx())
                .await?;
            if conflict {
                other.dispatch(deposit("a", 1), ctx()).await?;
            }
            Ok::<_, CommandBusError>(())
        })
    };
    let before = db.count("events").await;
    for (second, third, expected, at) in [
        (stored, Uuid::new_v4(), stored, "b"),
        (twice, twice, twice, "c"),
    ] {
        let (aggregate_id, source) = append_error(run(second, third, false).await.unwrap_err());
        assert_eq!(aggregate_id, at);
        assert!(
            matches!(source, EventStoreError::DuplicateEvent { event_id } if event_id == expected),
            "{source:?}"
        );
        assert_eq!(db.count("events").await, before);
    }
    let (aggregate_id, source) = append_error(run(Uuid::new_v4(), stored, true).await.unwrap_err());
    assert_eq!(aggregate_id, "c");
    assert!(matches!(source, EventStoreError::DuplicateEvent { event_id } if event_id == stored));
    assert_eq!(db.count("events").await, before + 1, "the other writer's");
    assert_eq!(published.len(), 2);
}

pub async fn transient_failure_reruns_whole_closure<B: Backend>(db: B) {
    let store = db.store().await;
    let published = Published::default();
    let flaky = Flaky {
        inner: store.clone(),
        failures: Arc::new(Mutex::new(2)),
    };
    let accounts = &bus::<Account>(flaky, &published);
    let other = &bus::<Account>(store.clone(), &Published::default());
    let runs = &AtomicUsize::new(0);
    let seen = accounts
        .transaction(|tx| async move {
            // Every run loads again, so it sees what was saved since the last one.
            if runs.fetch_add(1, Ordering::SeqCst) == 0 {
                other.dispatch(deposit("a", 100), ctx()).await?;
            }
            let event = tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            tx.dispatch(accounts, deposit("b", 1), ctx()).await?;
            Ok::<_, CommandBusError>(event[0].sequence)
        })
        .await
        .unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 3);
    assert_eq!(seen, 2);
    assert_eq!(balance(&store, "a").await, 101);
    assert_eq!(balance(&store, "b").await, 1);
    assert_eq!(published.len(), 2, "delivered once");
}

/// A handler fails after the commit: everything stays saved, later deliveries still run, and
/// the caller learns of the first failure.
pub async fn a_delivery_failure_after_commit_keeps_the_data<B: Backend>(db: B) {
    let store = db.store().await;
    let failing = Published::failing(1);
    let published = Published::default();
    let accounts = &bus::<Account>(store.clone(), &failing);
    let ledger = &bus::<Ledger>(store.clone(), &published);
    let runs = &AtomicUsize::new(0);
    let error = accounts
        .transaction(|tx| async move {
            runs.fetch_add(1, Ordering::SeqCst);
            tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            tx.dispatch(ledger, Record("l".into()), ctx()).await?;
            tx.dispatch(accounts, deposit("b", 1), ctx()).await?;
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CommandBusError::CommittedDeliveryFailed { aggregate_id, .. } if aggregate_id == "a"),
        "{error:?}"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(db.count("events").await, 3);
    assert_eq!((failing.len(), published.len()), (1, 1));
}

/// `work` calls the bus's own `dispatch`, which saves on its own and then fails to deliver, and
/// passes that `PublishFailed` on with `?`. The caller gets the `PublishFailed` back, not
/// `CommittedDeliveryFailed`: the transaction's own command is not saved.
pub async fn a_forwarded_inner_publish_failure_is_not_a_commit<B: Backend>(db: B) {
    let store = db.store().await;
    let failing = Published::failing(1);
    let published = Published::default();
    let accounts = &bus::<Account>(store.clone(), &failing);
    let ledger = &bus::<Ledger>(store.clone(), &published);
    let error = accounts
        .transaction(|tx| async move {
            tx.dispatch(ledger, Record("l".into()), ctx()).await?;
            accounts.dispatch(deposit("a", 1), ctx()).await?;
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CommandBusError::PublishFailed { aggregate_id, .. } if aggregate_id == "a"),
        "{error:?}"
    );
    assert!(!matches!(
        error,
        CommandBusError::CommittedDeliveryFailed { .. }
    ));
    // Only the plain dispatch is saved; the transaction's ledger command is not.
    assert_eq!(db.count("events").await, 1);
    assert_eq!(published.len(), 0);
}

/// With durable publication a failed delivery stays pending, and the relay delivers it.
pub async fn a_failed_durable_delivery_is_relayed<B: Backend>(db: B) {
    if !B::SQL {
        return;
    }
    let failing = Published::failing(1);
    let accounts = &bus::<Account>(db.store().await, &failing)
        .with_durable_publication()
        .unwrap();
    accounts
        .transaction(|tx| async move {
            tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            tx.dispatch(accounts, deposit("b", 1), ctx()).await?;
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap();
    assert_eq!(failing.len(), 1);
    accounts.flush_publications().await.unwrap();
    assert_eq!(accounts.relay_pending_publications(10).await.unwrap(), 1);
    let ids: Vec<_> = failing
        .events
        .lock()
        .unwrap()
        .iter()
        .map(|e| e.aggregate_id.clone())
        .collect();
    assert_eq!(ids, ["b", "a"]);
}

/// The other bus's store has its own memory of what it appended, and still acknowledges.
pub async fn batch_events_are_acknowledged_by_their_own_bus<B: Backend>(db: B) {
    if !B::SQL {
        return;
    }
    let published = Published::default();
    let accounts = &bus::<Account>(db.store().await, &published)
        .with_durable_publication()
        .unwrap();
    let ledger = &bus::<Ledger>(db.store().await, &published)
        .with_durable_publication()
        .unwrap();
    accounts
        .transaction(|tx| async move {
            tx.dispatch(ledger, Record("l".into()), ctx()).await?;
            tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap();
    accounts.flush_publications().await.unwrap();
    ledger.flush_publications().await.unwrap();
    let relay = db.store().await;
    for kind in ["Account", "Ledger"] {
        let pending = relay.pending_publications(kind, 10).await.unwrap();
        assert!(pending.is_empty(), "{kind}: {pending:?}");
    }
    assert_eq!(published.len(), 2);
}

/// The process stops between the commit and the deliveries. Also when a cursor this process
/// made sure of has gone since.
pub async fn crash_before_delivery_is_relayed<B: Backend>(db: B) {
    if !B::SQL {
        return;
    }
    let store = db.store().await;
    for round in 1..=2 {
        let ids = [Uuid::new_v4(), Uuid::new_v4()];
        let mut requests = vec![
            request(
                "Ledger",
                "l",
                vec![moved("Ledger", "l", round, ids[0])],
                true,
            ),
            request(
                "Account",
                "a",
                vec![moved("Account", "a", round, ids[1])],
                true,
            ),
        ];
        for request in &mut requests {
            request.version_check = VersionCheck::Expected(round - 1);
        }
        store.append_batch(requests).await.unwrap();
        let relay = db.store().await;
        for (kind, id) in [("Ledger", ids[0]), ("Account", ids[1])] {
            let pending = relay.pending_publications(kind, 10).await.unwrap();
            assert_eq!(
                pending.iter().map(|e| e.event_id).collect::<Vec<_>>(),
                [id],
                "{kind} in round {round}"
            );
        }
        db.exec("DELETE FROM event_publication_cursors").await;
    }
}

/// The second request is refused after the first one was written inside the transaction: its
/// events, snapshot and new publication cursor go with it, and the store does not remember a
/// cursor that was never saved.
pub async fn a_refused_batch_leaves_no_rows<B: Backend>(db: B) {
    if !B::SQL {
        return;
    }
    let store = db.store().await;
    let first = |id| {
        let events = vec![moved("Ledger", "l", 1, id)];
        let mut request = request("Ledger", "l", events, true);
        request.snapshot = Some(Snapshot::new("l", "Ledger", 1, json!({"revision": 1})));
        request
    };
    let mut stale = request(
        "Account",
        "a",
        vec![moved("Account", "a", 6, Uuid::new_v4())],
        true,
    );
    stale.version_check = VersionCheck::Expected(5);
    let error = store
        .append_batch(vec![first(Uuid::new_v4()), stale])
        .await
        .unwrap_err();
    assert_eq!(error.index, Some(1));
    assert!(
        matches!(error.source, EventStoreError::ConcurrencyConflict { .. }),
        "{error:?}"
    );
    for table in ["events", "snapshots", "event_publication_cursors"] {
        assert_eq!(db.count(table).await, 0, "{table}");
    }
    let id = Uuid::new_v4();
    store.append_request(first(id)).await.unwrap();
    let pending = store.pending_publications("Ledger", 10).await.unwrap();
    assert_eq!(pending.iter().map(|e| e.event_id).collect::<Vec<_>>(), [id]);
}

pub async fn another_database_or_key_is_refused<B: Backend>(db: B) {
    let elsewhere = B::new().await.unwrap();
    let store = db.signed_store(1).await;
    let published = Published::default();
    let accounts = &bus::<Account>(store.clone(), &published);
    let mut others = vec![bus::<Ledger>(elsewhere.signed_store(1).await, &published)];
    if B::SQL {
        others.push(bus::<Ledger>(db.signed_store(2).await, &published));
        others.push(bus::<Ledger>(db.store().await, &published));
        // The same key, but its signatures cover the actor.
        others.push(bus::<Ledger>(db.actor_signed_store(1).await, &published));
    }
    for ledger in &others {
        let error = accounts
            .transaction(|tx| async move {
                tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
                tx.dispatch(ledger, Record("l".into()), ctx()).await?;
                Ok::<_, CommandBusError>(())
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("same database"), "{error}");
    }
    assert_eq!(db.count("events").await, 0);
    assert_eq!(elsewhere.count("events").await, 0);
    assert_eq!(published.len(), 0);

    // Another store with the same key on the same database is welcome.
    let ledger = &bus::<Ledger>(db.signed_store(1).await, &published);
    accounts
        .transaction(|tx| async move {
            tx.dispatch(ledger, Record("l".into()), ctx()).await?;
            tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap();
    assert_eq!(db.count("events").await, 2);
}

/// Two buses with stores of their own that both sign the actor, in one batch.
pub async fn a_transaction_signs_the_actor<B: Backend>(db: B) {
    if !B::SQL {
        return;
    }
    let published = Published::default();
    let store = db.actor_signed_store(1).await;
    let accounts = &bus::<Account>(store.clone(), &published);
    let ledger = &bus::<Ledger>(db.actor_signed_store(1).await, &published);
    accounts
        .transaction(|tx| async move {
            tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            tx.dispatch(ledger, Record("l".into()), ctx()).await?;
            tx.dispatch(accounts, deposit("a", 2), ctx()).await?;
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap();
    assert_eq!(store.stream_all(0).await.unwrap().len(), 3);
    for (kind, id, sequence) in [("Account", "a", 1), ("Account", "a", 2), ("Ledger", "l", 1)] {
        let row = format!("aggregate_type = '{kind}' AND sequence = {sequence}");
        let actor = &store.load_event(kind, id, sequence).await.unwrap().unwrap();
        db.exec(&format!("UPDATE events SET actor_id = 'x' WHERE {row}"))
            .await;
        assert!(
            matches!(
                store.load_stream(kind, id).await,
                Err(EventStoreError::Integrity { .. })
            ),
            "{row}"
        );
        let actor = &actor.audit.actor_id;
        db.exec(&format!(
            "UPDATE events SET actor_id = '{actor}' WHERE {row}"
        ))
        .await;
        assert!(store.load_stream(kind, id).await.is_ok(), "{row}");
    }
}

pub async fn a_transaction_without_events_writes_nothing<B: Backend>(db: B) {
    let published = Published::default();
    let accounts = &bus::<Account>(db.store().await, &published);
    accounts
        .transaction(|_tx| async { Ok::<_, CommandBusError>(()) })
        .await
        .unwrap();
    accounts
        .transaction(|tx| async move {
            tx.dispatch(accounts, AccountCommand::Touch { id: "a".into() }, ctx())
                .await
        })
        .await
        .unwrap();
    assert_eq!(db.count("events").await, 0);
    assert_eq!(published.len(), 0);
}

/// Transfers in both directions between two accounts, next to single commands on them. Every
/// one ends, in success or in a conflict that the caller answers by trying again, and no
/// transfer is ever half there.
pub async fn opposite_order_transactions_all_finish<B: Backend>(db: B) {
    const WORKERS: usize = 6;
    const EACH: usize = 5;
    let published = Published::default();
    let accounts = Arc::new(bus::<Account>(db.store().await, &published));
    accounts.dispatch(deposit("a", 1000), ctx()).await.unwrap();
    accounts.dispatch(deposit("b", 1000), ctx()).await.unwrap();

    let conflict = |error: CommandBusError| {
        let (_, source) = append_error(error);
        assert!(
            matches!(source, EventStoreError::ConcurrencyConflict { .. }),
            "{source:?}"
        );
    };
    let mut tasks = Vec::new();
    for worker in 0..WORKERS {
        // A store of its own, as in another process.
        let accounts = Arc::new(bus::<Account>(db.store().await, &published));
        tasks.push(tokio::spawn(async move {
            let (from, to) = [("a", "b"), ("b", "a")][worker % 2];
            let accounts = &accounts;
            for _ in 0..EACH {
                loop {
                    let moved = accounts
                        .transaction(|tx| async move {
                            tx.dispatch(accounts, withdraw(from, 7), ctx()).await?;
                            tx.dispatch(accounts, deposit(to, 7), ctx()).await?;
                            Ok::<_, CommandBusError>(())
                        })
                        .await;
                    match moved {
                        Ok(()) => break,
                        Err(error) => conflict(error),
                    }
                    tokio::time::sleep(Duration::from_millis(worker as u64)).await;
                }
                while let Err(error) = accounts.dispatch(deposit(to, 1), ctx()).await {
                    conflict(error);
                    tokio::time::sleep(Duration::from_millis(worker as u64)).await;
                }
            }
        }));
    }
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(60), task)
            .await
            .expect("no transaction hangs")
            .unwrap();
    }
    let store = db.store().await;
    let singles = (WORKERS * EACH) as i64;
    assert_eq!(db.count("events").await, 2 + 3 * singles);
    assert_eq!(
        balance(&store, "a").await + balance(&store, "b").await,
        2000 + singles
    );
    assert_eq!(
        published.len() as i64,
        2 + 3 * singles,
        "each delivered once"
    );
}

macro_rules! transaction_tests {
    ($backend:ty; $($scenario:ident),+ $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $scenario() {
                match <$backend as transaction_scenarios::Backend>::new().await {
                    Some(backend) => transaction_scenarios::$scenario(backend).await,
                    None => eprintln!("skipped: no live database configured"),
                }
            }
        )+
    };
}

macro_rules! all_transaction_tests {
    ($backend:ty) => {
        transaction_tests!($backend;
            transaction_saves_two_aggregates,
            two_commands_on_one_aggregate_chain,
            a_failing_last_command_leaves_nothing,
            swallowed_error_still_saves_nothing,
            closure_error_saves_nothing,
            events_are_published_after_commit,
            conflict_on_second_aggregate_rolls_back_first,
            duplicate_event_ids_save_nothing,
            transient_failure_reruns_whole_closure,
            a_delivery_failure_after_commit_keeps_the_data,
            a_forwarded_inner_publish_failure_is_not_a_commit,
            a_failed_durable_delivery_is_relayed,
            batch_events_are_acknowledged_by_their_own_bus,
            crash_before_delivery_is_relayed,
            a_refused_batch_leaves_no_rows,
            another_database_or_key_is_refused,
            a_transaction_signs_the_actor,
            a_transaction_without_events_writes_nothing,
            opposite_order_transactions_all_finish,
        );
    };
}
