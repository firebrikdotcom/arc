//! Backend-independent acceptance scenarios for ADR 0008 (forgettable payloads). Each backend
//! test file includes this module, implements [`Backend`] and expands `all_personal_tests!`.
//! Every scenario gets a database of its own.
#![allow(dead_code, async_fn_in_trait)]

use arc_core::{
    aggregate::{Aggregate, Command},
    audit::AuditMetadata,
    command_bus::{CommandBus, CommandBusError, CommandContext, SnapshotPolicy},
    event::{Event, NewEvent},
    event_bus::{EventBus, EventHandler, InProcessEventBus},
    event_store::{AppendRequest, EventStore, EventStoreError, ProjectionRead, VersionCheck},
    personal::{self, Forgettable, Personal, PersonalLookup, RequestMatch, PERSONAL_KEY},
    projection::{
        ExternalProjectionError, Projection, ProjectionEngine, ProjectionEngineHandler,
        ProjectionError, ProjectionResult, Projector,
    },
    read_model_store::{ReadModelStore, Upsert},
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::future::Future;
use std::pin::Pin;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, Once,
};
use uuid::Uuid;

/// How a store signs events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signing {
    None,
    V1,
    /// Covers the actor too.
    V2,
}

/// One database under test. Every `store` call returns a store with connections of its own.
pub trait Backend: Sized + Send + Sync + 'static {
    type Events: EventStore + Clone + 'static;
    /// Durable publication, signatures and SQL.
    const SQL: bool;
    /// `None` skips the scenario (no live database configured).
    async fn new() -> Option<Self>;
    /// What a server does at its start, with `ARC_FORGETTABLE_PAYLOADS` on or off.
    async fn store(&self, forgettable: bool, signing: Signing) -> Self::Events;
    async fn read_models(&self) -> Arc<dyn ReadModelStore>;
    /// The names of all tables.
    async fn tables(&self) -> Vec<String>;
    /// Every row of `table`, as text.
    async fn dump(&self, table: &str) -> String;
    async fn exec(&self, sql: &str);

    /// The tables whose text has `value`.
    async fn tables_with(&self, value: &str) -> Vec<String> {
        let mut found = Vec::new();
        for table in self.tables().await {
            if self.dump(&table).await.contains(value) {
                found.push(table);
            }
        }
        found.sort();
        found
    }
}

/// The view every backend creates in `new`.
pub const VIEW: &str = "customers";

// ----------------------------------------------------------------- aggregates

#[derive(Debug, Clone)]
pub enum CustomerCommand {
    Register {
        id: String,
        person: String,
        name: String,
        request: Uuid,
    },
    /// A note about any person.
    Note {
        id: String,
        person: String,
        text: String,
    },
    /// Saves this payload as it is, with these forgettable fields.
    Raw { id: String, payload: Value },
}

impl Command for CustomerCommand {
    fn aggregate_id(&self) -> &str {
        match self {
            Self::Register { id, .. } | Self::Note { id, .. } | Self::Raw { id, .. } => id,
        }
    }
}

pub fn register(id: &str, person: &str, name: &str) -> CustomerCommand {
    CustomerCommand::Register {
        id: id.into(),
        person: person.into(),
        name: name.into(),
        request: Uuid::new_v4(),
    }
}

pub fn note(id: &str, person: &str, text: &str) -> CustomerCommand {
    CustomerCommand::Note {
        id: id.into(),
        person: person.into(),
        text: text.into(),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("already registered")]
pub struct AlreadyRegistered;

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Customer {
    pub name: Personal<String>,
    pub notes: usize,
    version: i64,
}

#[derive(Deserialize)]
struct Registered {
    name: Personal<String>,
}

fn registered(person: &str, name: &str) -> Value {
    json!({ "person": person, "plan": "basic", "name": name, "address": { "street": name, "no": 5 } })
}

#[async_trait]
impl Aggregate for Customer {
    type Command = CustomerCommand;
    type Event = ();
    type Error = AlreadyRegistered;
    fn aggregate_type() -> &'static str {
        "Customer"
    }
    fn version(&self) -> i64 {
        self.version
    }
    async fn handle(&self, command: CustomerCommand) -> Result<Vec<Event>, AlreadyRegistered> {
        let id = command.aggregate_id().to_string();
        let (event_type, payload, event_id) = match command {
            CustomerCommand::Register {
                person,
                name,
                request,
                ..
            } => ("Registered", registered(&person, &name), request),
            CustomerCommand::Note { person, text, .. } => (
                "Noted",
                json!({ "person": person, "text": text }),
                Uuid::new_v4(),
            ),
            CustomerCommand::Raw { payload, .. } => ("Raw", payload, Uuid::new_v4()),
        };
        let mut event = Event::new(NewEvent {
            aggregate_type: "Customer",
            aggregate_id: &id,
            sequence: self.version + 1,
            event_type,
            payload,
        });
        event.event_id = event_id;
        Ok(vec![event])
    }
    fn apply(&mut self, event: &Event) {
        self.version = event.sequence;
        match event.event_type.as_str() {
            "Registered" => {
                let payload: Registered = serde_json::from_value(event.payload.clone()).unwrap();
                self.name = payload.name;
            }
            "Noted" => self.notes += 1,
            _ => {}
        }
    }
    fn forgettable(event: &Event) -> Option<Forgettable> {
        let person = event.payload["person"].as_str().unwrap_or_default();
        match event.event_type.as_str() {
            "Registered" => Some(Forgettable::new(person, ["name", "address"])),
            "Noted" => Some(Forgettable::new(person, ["text"])),
            "Raw" => {
                let fields: Vec<String> =
                    serde_json::from_value(event.payload["choose"].clone()).unwrap_or_default();
                Some(Forgettable::new(person, fields))
            }
            _ => None,
        }
    }
}

/// An aggregate that chooses nothing.
#[derive(Debug, Clone)]
pub struct Record(pub String, pub Value);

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
    type Error = AlreadyRegistered;
    fn aggregate_type() -> &'static str {
        "Ledger"
    }
    fn version(&self) -> i64 {
        self.version
    }
    async fn handle(&self, command: Record) -> Result<Vec<Event>, AlreadyRegistered> {
        Ok(vec![Event::new(NewEvent {
            aggregate_type: "Ledger",
            aggregate_id: &command.0,
            sequence: self.version + 1,
            event_type: "Recorded",
            payload: command.1,
        })])
    }
    fn apply(&mut self, event: &Event) {
        self.version = event.sequence;
    }
}

// ----------------------------------------------------------------- projection

type Hook = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The `customers` view: the name and the last note, as `Personal` writes them.
#[derive(Default)]
pub struct Customers {
    /// Runs once, inside the first `apply`, when the values are already filled in.
    hook: Mutex<Option<Hook>>,
    /// Fail as an ordinary projector does when a field has an unexpected type.
    fails: Arc<AtomicBool>,
}

impl Customers {
    pub fn with_hook(hook: impl Future<Output = ()> + Send + 'static) -> Self {
        Self {
            hook: Mutex::new(Some(Box::pin(hook))),
            fails: Arc::default(),
        }
    }
}

#[async_trait]
impl Projector for Customers {
    fn name(&self) -> &str {
        "customers"
    }
    fn handles(&self) -> Vec<String> {
        vec!["Registered".into(), "Noted".into()]
    }
    async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        let hook = self.hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook.await;
        }
        if self.fails.load(Ordering::SeqCst) {
            serde_json::from_value::<u64>(event.payload["name"].clone())
                .map_err(|error| ProjectionError::other(error.to_string()))?;
        }
        let failed =
            |e: arc_core::read_model_store::ReadModelError| ProjectionError::other(e.to_string());
        let id = &event.aggregate_id;
        let mut row = store
            .get(VIEW, id)
            .await
            .map_err(failed)?
            .unwrap_or_else(|| json!({ "id": id }));
        row["version"] = json!(event.sequence);
        for field in ["name", "text"] {
            if let Some(value) = event.payload.get(field) {
                let value: Personal<String> = serde_json::from_value(value.clone()).unwrap();
                row[field] = match value {
                    Personal::Value(value) => json!(value),
                    gone => json!(format!("{gone:?}")),
                };
            }
        }
        store
            .upsert(Upsert::new(VIEW, id, row))
            .await
            .map_err(failed)
    }
}

/// The same view without checkpoints: cleared and replayed as a whole.
struct Unchecked(Customers, Arc<dyn ReadModelStore>);

#[async_trait]
impl Projection for Unchecked {
    fn name(&self) -> &str {
        "unchecked"
    }
    fn handles(&self) -> Vec<String> {
        self.0.handles()
    }
    async fn handle(&self, event: &Event) -> ProjectionResult<()> {
        self.0.apply(event, self.1.as_ref()).await
    }
    async fn clear(&self) -> ProjectionResult<()> {
        self.1
            .truncate(VIEW)
            .await
            .map_err(|e| ProjectionError::other(e.to_string()))
    }
}

pub fn engine(
    store: impl EventStore + 'static,
    read_models: Arc<dyn ReadModelStore>,
    projector: Customers,
) -> ProjectionEngine {
    let mut engine = ProjectionEngine::new(Box::new(store));
    engine.register_projector(Box::new(projector), read_models, VIEW);
    engine
}

async fn row(read_models: &Arc<dyn ReadModelStore>, id: &str) -> Value {
    read_models.get(VIEW, id).await.unwrap().unwrap()
}

// ------------------------------------------------------------------- helpers

pub fn ctx() -> CommandContext {
    CommandContext::for_actor("tester")
}

/// Keeps every published event as the text a carrier would send, or fails.
#[derive(Clone, Default)]
pub struct Published {
    messages: Arc<Mutex<Vec<String>>>,
    down: Arc<AtomicBool>,
}

impl Published {
    pub fn text(&self) -> String {
        self.messages.lock().unwrap().join("\n")
    }
}

#[async_trait]
impl EventBus for Published {
    async fn publish(&self, events: Vec<Event>) -> arc_core::event_bus::EventBusResult<()> {
        if self.down.load(Ordering::SeqCst) {
            return Err(arc_core::event_bus::EventBusError::other(format!(
                "carrier down for {events:?}"
            )));
        }
        let texts = events.iter().map(|event| event.to_json().unwrap());
        self.messages.lock().unwrap().extend(texts);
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

fn append_error(error: CommandBusError) -> EventStoreError {
    match error {
        CommandBusError::AppendFailed { source, .. } => source,
        other => panic!("expected AppendFailed, got {other:?}"),
    }
}

/// The payloads of a stream as a reader with the values sees them.
async fn read(store: &impl EventStore, id: &str) -> Vec<Value> {
    let mut events = store.load_stream("Customer", id).await.unwrap();
    personal::load(store, &mut events).await.unwrap();
    events.into_iter().map(|event| event.payload).collect()
}

fn gone(state: &str) -> Value {
    json!({ PERSONAL_KEY: state })
}

async fn lookups(store: &impl EventStore, id: &str) -> Vec<PersonalLookup> {
    let events = store.load_stream("Customer", id).await.unwrap();
    let ids: Vec<Uuid> = events.iter().map(|event| event.event_id).collect();
    store.personal_data(&ids).await.unwrap()
}

/// Everything this process logged, at every level. Scenarios look for values of their own.
pub fn logs() -> String {
    LOGS.lock().unwrap().join("\n")
}

static LOGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

pub fn capture_logs() {
    struct Capture;
    struct Text(String);
    impl tracing::field::Visit for Text {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.push_str(&format!(" {field}={value:?}"));
        }
    }
    impl tracing::Subscriber for Capture {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            let mut text = Text(span.metadata().name().to_string());
            span.record(&mut text);
            LOGS.lock().unwrap().push(text.0);
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, values: &tracing::span::Record<'_>) {
            let mut text = Text(String::new());
            values.record(&mut text);
            LOGS.lock().unwrap().push(text.0);
        }
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut text = Text(event.metadata().target().to_string());
            event.record(&mut text);
            LOGS.lock().unwrap().push(text.0);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }
    static ONCE: Once = Once::new();
    ONCE.call_once(|| tracing::subscriber::set_global_default(Capture).unwrap());
}

// ----------------------------------------------------------------- scenarios

/// The events, the published messages, the aggregate and the caller see markers; the row holds the
/// values, and reading gives back exactly what the aggregate wrote.
pub async fn chosen_fields_become_markers<B: Backend>(db: B) {
    let store = db.store(true, Signing::None).await;
    let published = Published::default();
    let events = bus::<Customer>(store.clone(), &published)
        .dispatch(register("c1", "p1", "Ada Lovelace"), ctx())
        .await
        .unwrap();

    let stored = store.load_stream("Customer", "c1").await.unwrap();
    assert_eq!(events, stored);
    let payload = &stored[0].payload;
    assert_eq!(payload["name"], gone("stored"));
    assert_eq!(payload["address"], gone("stored"));
    assert_eq!(payload["plan"], "basic");
    assert_eq!(payload[PERSONAL_KEY]["v"], 1);
    let lookup = lookups(&store, "c1").await.remove(0);
    let PersonalLookup::Stored(record) = lookup else {
        panic!("{lookup:?}")
    };
    assert_eq!(payload[PERSONAL_KEY]["hash"], record.hash().as_str());
    assert_eq!(record.salt.len(), 64);
    assert_eq!(record.subject_id, "p1");

    assert_eq!(read(&store, "c1").await, [registered("p1", "Ada Lovelace")]);
    let customer = Customer::from_events(stored);
    assert!(matches!(customer.name, Personal::Stored), "{customer:?}");
    assert!(!published.text().contains("Ada"));
}

/// Two events with the same values have different hashes.
pub async fn every_event_has_its_own_salt<B: Backend>(db: B) {
    let store = db.store(true, Signing::None).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    for id in ["c1", "c2"] {
        customers
            .dispatch(register(id, "p1", "Ada"), ctx())
            .await
            .unwrap();
    }
    let all = store.stream_all(0).await.unwrap();
    assert_ne!(all[0].payload[PERSONAL_KEY], all[1].payload[PERSONAL_KEY]);
}

/// With the setting off, or on with an aggregate that chooses nothing, payloads are stored byte
/// for byte as before, and off creates no table.
pub async fn default_app_payload_is_byte_identical<B: Backend>(db: B) {
    let tables = db.tables().await;
    let payload = json!({ "z": 1.5, "a": "\u{e9}", "name": { "first": "Ada" } });
    let off = db.store(false, Signing::V1).await;
    let ledger = bus::<Ledger>(off, &Published::default());
    ledger
        .dispatch(Record("l1".into(), payload.clone()), ctx())
        .await
        .unwrap();
    if B::SQL {
        assert_eq!(db.tables().await, tables, "off creates nothing");
        assert!(!tables.iter().any(|table| table.contains("personal")));
        assert!(db.dump("events").await.contains(&payload.to_string()));
    }
    // An app that used the key itself goes on.
    let own = json!({ PERSONAL_KEY: { "mine": true } });
    ledger
        .dispatch(Record("l2".into(), own.clone()), ctx())
        .await
        .unwrap();

    let on = db.store(true, Signing::V1).await;
    bus::<Ledger>(on.clone(), &Published::default())
        .dispatch(Record("l1".into(), payload.clone()), ctx())
        .await
        .unwrap();
    let mut events = on.stream_all(0).await.unwrap();
    personal::load(&on, &mut events).await.unwrap();
    let payloads: Vec<_> = events.into_iter().map(|event| event.payload).collect();
    assert_eq!(payloads, [payload.clone(), own, payload]);
    if B::SQL {
        assert_eq!(db.dump("event_personal_data").await, "");
    }
}

/// Never saved in plain text: the command fails and names the setting.
pub async fn fields_without_setting_are_refused<B: Backend>(db: B) {
    let store = db.store(false, Signing::None).await;
    let published = Published::default();
    let customers = bus::<Customer>(store.clone(), &published);
    let error = append_error(
        customers
            .dispatch(register("c1", "p1", "Grace"), ctx())
            .await
            .unwrap_err(),
    )
    .to_string();
    assert!(error.contains("ARC_FORGETTABLE_PAYLOADS"), "{error}");
    let error = customers
        .transaction(|tx| {
            let customers = &customers;
            async move {
                tx.dispatch(customers, register("c1", "p1", "Grace"), ctx())
                    .await?;
                Ok::<_, CommandBusError>(())
            }
        })
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("ARC_FORGETTABLE_PAYLOADS"), "{error}");
    // The store refuses the rows too, whoever built the request.
    let (events, personal) = split_one("c1", "Grace");
    let error = store
        .append_request(append("c1", 0, events, personal))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("ARC_FORGETTABLE_PAYLOADS"), "{error}");
    assert!(store.stream_all(0).await.unwrap().is_empty());
    assert_eq!(published.text(), "");
}

fn append<'a>(
    id: &'a str,
    version: i64,
    events: Vec<Event>,
    personal: Vec<personal::PersonalRecord>,
) -> AppendRequest<'a> {
    AppendRequest {
        aggregate_type: "Customer",
        aggregate_id: id,
        version_check: VersionCheck::Expected(version),
        events,
        snapshot: None,
        queue_publication: false,
        personal,
    }
}

fn split_one(id: &str, name: &str) -> (Vec<Event>, Vec<personal::PersonalRecord>) {
    let event = Event::new(NewEvent {
        aggregate_type: "Customer",
        aggregate_id: id,
        sequence: 1,
        event_type: "Registered",
        payload: registered("p1", name),
    })
    .with_audit(AuditMetadata::system());
    personal::split::<Customer>(vec![event]).unwrap()
}

/// A mistake in the choice is refused: it would leave the value in the event for ever.
pub async fn a_wrong_choice_is_refused<B: Backend>(db: B) {
    let store = db.store(true, Signing::None).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    for (payload, reason) in [
        (
            json!({ "person": "p", "choose": ["emial"], "email": "x@y.example" }),
            "no top-level field 'emial'",
        ),
        (
            json!({ "person": " ", "choose": ["email"], "email": "x@y.example" }),
            "id is blank",
        ),
        (
            json!({ "person": "p", "email": "x@y.example" }),
            "no field is named",
        ),
        (
            json!({ "person": "p", "choose": ["email"], "email": gone("stored") }),
            "take the value from the command",
        ),
        (
            json!({ "person": "p", "choose": ["email"], "email": "x@y.example", "more": [{ PERSONAL_KEY: 1 }] }),
            "which is Arc's",
        ),
    ] {
        let id = "c1".to_string();
        let error = customers
            .dispatch(CustomerCommand::Raw { id, payload }, ctx())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(reason), "{error}");
        assert!(!error.contains("x@y.example"), "{error}");
    }
    assert!(store.stream_all(0).await.unwrap().is_empty());
    // Twice the same name, a null and a nested value are fine.
    let payload =
        json!({ "person": "p", "choose": ["a", "a", "b"], "a": null, "b": [1, { "c": 2.5 }] });
    customers
        .dispatch(
            CustomerCommand::Raw {
                id: "c1".into(),
                payload: payload.clone(),
            },
            ctx(),
        )
        .await
        .unwrap();
    assert_eq!(read(&store, "c1").await, [payload]);
    // Rows that do not belong to the events.
    let (events, mut personal) = split_one("c2", "Ada");
    personal[0].fields = "{}".into();
    assert!(store
        .append_request(append("c2", 0, events, personal))
        .await
        .is_err());
    assert_eq!(store.stream_all(0).await.unwrap().len(), 1);
}

/// Erasing one person keeps the other's fields, in the same stream and in others.
pub async fn two_people_in_one_stream<B: Backend>(db: B) {
    let store = db.store(true, Signing::V1).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    for command in [
        register("c1", "p1", "Ada"),
        note("c1", "p2", "Grace called"),
        note("c1", "p1", "Ada called"),
        register("c2", "p1", "Ada again"),
        register("c3", "p10", "Alan"),
    ] {
        customers.dispatch(command, ctx()).await.unwrap();
    }
    let report = customers.erase_subject("p1").await.unwrap();
    assert_eq!(report.events, 3);
    let c1 = read(&store, "c1").await;
    assert_eq!(c1[0]["name"], gone("erased"));
    assert_eq!(c1[0]["address"], gone("erased"));
    assert_eq!(c1[0]["plan"], "basic");
    assert_eq!(c1[1]["text"], "Grace called");
    assert_eq!(c1[2]["text"], gone("erased"));
    assert_eq!(read(&store, "c2").await[0]["name"], gone("erased"));
    assert_eq!(read(&store, "c3").await[0]["name"], "Alan");
}

/// The values, the salt and the person's id are gone; a second call finds nothing.
pub async fn erase_is_repeatable<B: Backend>(db: B) {
    let store = db.store(true, Signing::None).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    customers
        .dispatch(register("c1", "p-77", "Ada"), ctx())
        .await
        .unwrap();
    let PersonalLookup::Stored(record) = lookups(&store, "c1").await.remove(0) else {
        panic!()
    };
    assert_eq!(store.erase_subject("nobody").await.unwrap().events, 0);
    // No event is saved with a blank id, so this is a mistake and not "already erased".
    for blank in ["", " \t"] {
        for error in [
            store.erase_subject(blank).await.unwrap_err(),
            customers.erase_subject(blank).await.unwrap_err(),
        ] {
            assert!(error.to_string().contains("is blank"), "{error}");
        }
    }
    assert_eq!(store.erase_subject("p-77").await.unwrap().events, 1);
    assert_eq!(store.erase_subject("p-77").await.unwrap().events, 0);
    assert_eq!(lookups(&store, "c1").await, [PersonalLookup::Erased]);
    if B::SQL {
        assert!(db.tables_with(&record.salt).await.is_empty());
        assert_eq!(db.dump("event_personal_data").await, "");
        assert!(!db.dump("event_personal_erasures").await.contains("p-77"));
        // Put back by hand, or by a partly restored backup: never shown again.
        db.exec(&format!(
            "INSERT INTO event_personal_data VALUES ('{}', 'p-77', '{}', '{}', 0)",
            record.event_id, record.fields, record.salt
        ))
        .await;
        assert_eq!(lookups(&store, "c1").await, [PersonalLookup::Erased]);
        assert_eq!(store.erase_subject("p-77").await.unwrap().events, 1);
    }
    // Turning the setting off keeps reading and erasing.
    customers
        .dispatch(register("c2", "p-78", "Alan"), ctx())
        .await
        .unwrap();
    if B::SQL {
        let off = db.store(false, Signing::None).await;
        assert_eq!(read(&off, "c2").await[0]["name"], "Alan");
        assert_eq!(off.erase_subject("p-78").await.unwrap().events, 1);
    }
}

/// The event and its personal fields: both or neither.
pub async fn a_failed_append_leaves_no_personal_row<B: Backend>(db: B) {
    let store = db.store(true, Signing::None).await;
    let (events, personal) = split_one("c1", "Ada");
    let error = store
        .append_request(append("c1", 4, events, personal))
        .await
        .unwrap_err();
    assert!(
        matches!(error, EventStoreError::ConcurrencyConflict { .. }),
        "{error}"
    );
    assert_eq!(store.erase_subject("p1").await.unwrap().events, 0);
    if !B::SQL {
        return;
    }
    let customers = bus::<Customer>(store.clone(), &Published::default());
    db.exec("ALTER TABLE event_personal_data RENAME TO hidden")
        .await;
    let error = customers
        .dispatch(register("c1", "p1", "Ada"), ctx())
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("event_personal_data"), "{error}");
    assert!(
        store.stream_all(0).await.unwrap().is_empty(),
        "the event rolled back"
    );
    let error = store.erase_subject("p1").await.unwrap_err().to_string();
    assert!(error.contains("ARC_FORGETTABLE_PAYLOADS"), "{error}");
    db.exec("ALTER TABLE hidden RENAME TO event_personal_data")
        .await;
    customers
        .dispatch(register("c1", "p1", "Ada"), ctx())
        .await
        .unwrap();
    assert_eq!(read(&store, "c1").await[0]["name"], "Ada");
}

/// `bus.transaction` saves and rolls back the personal fields with the events.
pub async fn a_transaction_covers_personal_fields<B: Backend>(db: B) {
    let store = db.store(true, Signing::V1).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    let run = |fail: bool| {
        let customers = &customers;
        customers.transaction(move |tx| async move {
            tx.dispatch(customers, register("c1", "p1", "Ada"), ctx())
                .await?;
            tx.dispatch(customers, note("c1", "p2", "Grace called"), ctx())
                .await?;
            tx.dispatch(customers, register("c2", "p1", "Ada"), ctx())
                .await?;
            if fail {
                return Err(CommandBusError::other("changed my mind"));
            }
            Ok(())
        })
    };
    run(true).await.unwrap_err();
    // Another command first: the version check fails inside the database transaction, after the
    // rows of the first stream were written.
    let other = bus::<Customer>(store.clone(), &Published::default());
    let conflict = customers
        .transaction(|tx| {
            let (customers, other) = (&customers, &other);
            async move {
                tx.dispatch(customers, register("c8", "p1", "Ada"), ctx())
                    .await?;
                tx.dispatch(customers, register("c9", "p1", "Ada"), ctx())
                    .await?;
                other.dispatch(register("c9", "p9", "Eve"), ctx()).await?;
                Ok::<_, CommandBusError>(())
            }
        })
        .await
        .unwrap_err();
    assert!(
        matches!(
            append_error(conflict),
            EventStoreError::ConcurrencyConflict { .. }
        ),
        "a conflict"
    );
    assert_eq!(store.erase_subject("p1").await.unwrap().events, 0);
    run(false).await.unwrap();
    assert_eq!(read(&store, "c1").await[0]["name"], "Ada");
    assert_eq!(store.erase_subject("p1").await.unwrap().events, 2);
    assert_eq!(read(&store, "c1").await[1]["text"], "Grace called");

    // A bus that would write in another way is refused.
    let off = bus::<Customer>(db.store(false, Signing::V1).await, &Published::default());
    if B::SQL {
        customers
            .transaction(|tx| {
                let off = &off;
                async move {
                    tx.dispatch(off, note("c1", "p2", "x"), ctx()).await?;
                    Ok::<_, CommandBusError>(())
                }
            })
            .await
            .unwrap_err();
    }
}

/// "Safe retries": the id stays taken after an erasure, nothing is stored again, and the stored
/// event can be compared with the request.
pub async fn a_resent_request_after_an_erasure_is_a_duplicate<B: Backend>(db: B) {
    let store = db.store(true, Signing::V1).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    let command = register("c1", "p1", "Ada");
    customers.dispatch(command.clone(), ctx()).await.unwrap();
    let stored = store.load_stream("Customer", "c1").await.unwrap().remove(0);

    for (erased, expected) in [
        (false, RequestMatch::Same),
        (true, RequestMatch::PersonalDataGone),
    ] {
        if erased {
            assert_eq!(store.erase_subject("p1").await.unwrap().events, 1);
        }
        let error = append_error(
            customers
                .dispatch(command.clone(), ctx())
                .await
                .unwrap_err(),
        );
        assert!(
            matches!(error, EventStoreError::DuplicateEvent { event_id } if event_id == stored.event_id),
            "{error}"
        );
        let in_transaction = customers
            .transaction(|tx| {
                let (customers, command) = (&customers, command.clone());
                async move {
                    tx.dispatch(customers, command, ctx()).await?;
                    Ok::<_, CommandBusError>(())
                }
            })
            .await
            .unwrap_err();
        assert!(matches!(
            append_error(in_transaction),
            EventStoreError::DuplicateEvent { .. }
        ));
        assert_eq!(
            store.erase_subject("p1").await.unwrap().events,
            u64::from(!erased),
            "a resend stores nothing"
        );
        if !erased {
            // Put the row back for the next comparison: a new customer of the same person.
            let command = register("c2", "p1", "Ada");
            customers.dispatch(command, ctx()).await.unwrap();
            let stored = store.load_stream("Customer", "c2").await.unwrap().remove(0);
            for (request, expected) in [
                (registered("p1", "Ada"), expected),
                (registered("p1", "Eve"), RequestMatch::Different),
            ] {
                let found = personal::compare_request(&store, &stored, &request).await;
                assert_eq!(found.unwrap(), expected);
            }
        }
    }
    for (request, expected) in [
        (registered("p1", "Ada"), RequestMatch::PersonalDataGone),
        (registered("p2", "Ada"), RequestMatch::Different),
        (json!({}), RequestMatch::Different),
    ] {
        let found = personal::compare_request(&store, &stored, &request).await;
        assert_eq!(found.unwrap(), expected, "{request}");
    }
    // An event without forgettable fields is compared as with `==`.
    let ledger = bus::<Ledger>(store.clone(), &Published::default());
    let own = json!({ "n": 1 });
    let events = ledger
        .dispatch(Record("l1".into(), own.clone()), ctx())
        .await
        .unwrap();
    for (request, expected) in [
        (own, RequestMatch::Same),
        (json!({ "n": 2 }), RequestMatch::Different),
    ] {
        let found = personal::compare_request(&store, &events[0], &request).await;
        assert_eq!(found.unwrap(), expected);
    }
}

/// A changed value, person or salt is reported, in a read and in a rebuild; it is not "erased".
pub async fn changed_personal_value_is_detected<B: Backend>(db: B) {
    let store = db.store(true, Signing::V1).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    customers
        .dispatch(register("c1", "p1", "Ada"), ctx())
        .await
        .unwrap();
    for (change, undo) in [
        (
            "fields = replace(fields, 'Ada', 'Eve')",
            "fields = replace(fields, 'Eve', 'Ada')",
        ),
        ("subject_id = 'p2'", "subject_id = 'p1'"),
        ("salt = salt || '0'", "salt = substr(salt, 1, 64)"),
    ] {
        db.exec(&format!("UPDATE event_personal_data SET {change}"))
            .await;
        let mut events = store.load_stream("Customer", "c1").await.unwrap();
        let error = personal::load(&store, &mut events).await.unwrap_err();
        assert!(
            matches!(error, EventStoreError::PersonalDataMismatch { event_id } if event_id == events[0].event_id),
            "{change}: {error}"
        );
        let engine = engine(store.clone(), db.read_models().await, Customers::default());
        let error = engine.rebuild_all().await.unwrap_err().to_string();
        assert!(error.contains("were changed"), "{error}");
        assert!(!error.contains("Eve") && !error.contains("Ada"), "{error}");
        db.exec(&format!("UPDATE event_personal_data SET {undo}"))
            .await;
        assert_eq!(read(&store, "c1").await[0]["name"], "Ada");
    }
}

/// Both signature formats cover the hash and the markers.
pub async fn changed_hash_breaks_chain<B: Backend>(db: B) {
    for (id, signing) in [("c1", Signing::V1), ("c2", Signing::V2)] {
        let store = db.store(true, signing).await;
        let events = bus::<Customer>(store.clone(), &Published::default())
            .dispatch(register(id, "p1", "Ada"), ctx())
            .await
            .unwrap();
        let hash = events[0].payload[PERSONAL_KEY]["hash"].as_str().unwrap();
        for (from, to) in [(hash, "0".repeat(64).as_str()), ("stored", "erased")] {
            let set = |from: &str, to: &str| {
                format!(
                    "UPDATE events SET payload = CAST(replace(CAST(payload AS TEXT), '{from}', '{to}') AS {}) \
                     WHERE aggregate_id = '{id}'",
                    // JSON on PostgreSQL; SQLite gives a type with that name NUMERIC affinity.
                    if db_is_postgres::<B>() { "JSON" } else { "TEXT" }
                )
            };
            db.exec(&set(from, to)).await;
            let error = store.load_stream("Customer", id).await.unwrap_err();
            assert!(
                matches!(error, EventStoreError::Integrity { .. }),
                "{signing:?}: {error}"
            );
            db.exec(&set(to, from)).await;
            store.load_stream("Customer", id).await.unwrap();
        }
    }
}

fn db_is_postgres<B: Backend>() -> bool {
    std::any::type_name::<B::Events>().contains("Postgres")
}

/// After an erasure: signatures verify, the aggregate loads (with snapshots and without), new
/// commands work, and read models rebuild without the values.
pub async fn erased_stream_verifies_loads_and_rebuilds<B: Backend>(db: B) {
    let cases = [
        ("a", Signing::V1, SnapshotPolicy::EveryNEvents(1)),
        ("b", Signing::V1, SnapshotPolicy::Disabled),
        ("c", Signing::V2, SnapshotPolicy::EveryNEvents(2)),
        ("d", Signing::V2, SnapshotPolicy::Disabled),
    ];
    let read_models = db.read_models().await;
    for (id, signing, policy) in cases {
        let store = db.store(true, signing).await;
        let engine = Arc::new(engine(
            store.clone(),
            read_models.clone(),
            Customers::default(),
        ));
        engine.sync_all().await.unwrap();
        let mut live = InProcessEventBus::new();
        live.subscribe(Box::new(ProjectionEngineHandler::new(engine.clone())))
            .await
            .unwrap();
        let customers = CommandBus::<Customer>::new(Box::new(store.clone()), Box::new(live))
            .with_snapshot_policy(policy);
        let person = format!("person-{id}");
        customers
            .dispatch(register(id, &person, "Ada"), ctx())
            .await
            .unwrap();
        customers
            .dispatch(note(id, &person, "called"), ctx())
            .await
            .unwrap();
        assert_eq!(row(&read_models, id).await["name"], "Ada");
        assert_eq!(row(&read_models, id).await["text"], "called");

        assert_eq!(customers.erase_subject(&person).await.unwrap().events, 2);
        let events = store.load_stream("Customer", id).await.unwrap();
        assert_eq!(Customer::from_events(events).notes, 2 - 1);
        customers
            .dispatch(note(id, "someone", "still works"), ctx())
            .await
            .unwrap();
        engine.rebuild_all().await.unwrap();
        let row = row(&read_models, id).await;
        assert_eq!(row["name"], "Erased");
        assert_eq!(row["text"], "still works");
        assert_eq!(row["version"], 3);
        let report = engine.sync_all().await.unwrap();
        assert!(report.failures.is_empty(), "{report:?}");
    }
}

/// A row that disappeared without an erasure is reported as missing, and logged.
pub async fn row_deleted_by_hand_is_missing_not_erased<B: Backend>(db: B) {
    capture_logs();
    let store = db.store(true, Signing::V1).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    let events = customers
        .dispatch(register("c1", "p1", "Ada"), ctx())
        .await
        .unwrap();
    db.exec("DELETE FROM event_personal_data").await;
    assert_eq!(read(&store, "c1").await[0]["name"], gone("missing"));
    let log = logs();
    let line = log
        .lines()
        .find(|line| line.contains(&events[0].event_id.to_string()) && line.contains("missing"));
    assert!(line.is_some(), "an error log names the event");
    let read_models = db.read_models().await;
    engine(store.clone(), read_models.clone(), Customers::default())
        .rebuild_all()
        .await
        .unwrap();
    assert_eq!(row(&read_models, "c1").await["name"], "Missing");
    // Erasing now does not turn it into an erasure: nothing of the person was found.
    assert_eq!(store.erase_subject("p1").await.unwrap().events, 0);
    assert_eq!(read(&store, "c1").await[0]["name"], gone("missing"));
}

/// An event delivered from outside is compared in the form it was published in, and projected with
/// its values.
pub async fn process_external_delivery_accepts_marker_event<B: Backend>(db: B) {
    let store = db.store(true, Signing::V1).await;
    let published = Published::default();
    bus::<Customer>(store.clone(), &published)
        .dispatch(register("c1", "p1", "Ada"), ctx())
        .await
        .unwrap();
    let read_models = db.read_models().await;
    let engine = engine(store.clone(), read_models.clone(), Customers::default());
    engine.sync_all().await.unwrap();
    read_models.truncate(VIEW).await.unwrap();
    engine.rebuild_all().await.unwrap();
    let delivered = Event::from_json(&published.text()).unwrap();
    engine.process_external_delivery(&delivered).await.unwrap();
    assert_eq!(row(&read_models, "c1").await["name"], "Ada");

    let mut forged = delivered.clone();
    forged.payload["name"] = json!("Mallory");
    let error = engine.process_external_delivery(&forged).await.unwrap_err();
    assert!(
        matches!(error, ExternalProjectionError::EventMismatch),
        "{error}"
    );
    assert!(!format!("{error} {error:?}").contains("Mallory"));
}

/// A person erased while a rebuild runs does not come back when the rebuild commits.
pub async fn erase_during_a_rebuild_brings_nothing_back<B: Backend>(db: B) {
    let store = db.store(true, Signing::None).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    for command in [register("c1", "p1", "Ada"), register("c2", "p2", "Alan")] {
        customers.dispatch(command, ctx()).await.unwrap();
    }
    let read_models = db.read_models().await;
    let erase = |person: &'static str| {
        let store = store.clone();
        Customers::with_hook(async move {
            assert_eq!(store.erase_subject(person).await.unwrap().events, 1);
        })
    };
    // At a start (`sync_all` builds the view), and forced.
    let report = engine(store.clone(), read_models.clone(), erase("p1"))
        .sync_all()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
    assert_eq!(row(&read_models, "c1").await["name"], "Erased");
    assert_eq!(row(&read_models, "c2").await["name"], "Alan");

    let mut unchecked = ProjectionEngine::new(Box::new(store.clone()));
    unchecked.register(Box::new(Unchecked(erase("p2"), read_models.clone())));
    unchecked.rebuild_all().await.unwrap();
    assert_eq!(row(&read_models, "c2").await["name"], "Erased");
}

/// The order of the guide, erase and then rebuild, also wins over a projection that read the values
/// before the erasure and writes them after it.
pub async fn erase_and_rebuild_win_over_a_running_projection<B: Backend>(db: B) {
    let store = db.store(true, Signing::None).await;
    let read_models = db.read_models().await;
    engine(store.clone(), read_models.clone(), Customers::default())
        .sync_all()
        .await
        .unwrap();
    let event = bus::<Customer>(store.clone(), &Published::default())
        .dispatch(register("c1", "p1", "Ada"), ctx())
        .await
        .unwrap()
        .remove(0);
    let (other, views) = (store.clone(), read_models.clone());
    let late = Customers::with_hook(async move {
        assert_eq!(other.erase_subject("p1").await.unwrap().events, 1);
        engine(other, views, Customers::default())
            .rebuild_projection("customers")
            .await
            .unwrap();
    });
    engine(store, read_models.clone(), late)
        .process(&event)
        .await
        .unwrap();
    assert_eq!(row(&read_models, "c1").await["name"], "Erased");
}

/// Commands and erasures at the same time: no event loses its fields without an erasure, and once
/// the commands have stopped one more call leaves nothing.
pub async fn erase_during_appends<B: Backend>(db: B) {
    let store = db.store(true, Signing::V1).await;
    let writers: Vec<_> = (0..4)
        .map(|n| {
            let customers = bus::<Customer>(store.clone(), &Published::default());
            tokio::spawn(async move {
                let id = format!("c{n}");
                for _ in 0..15 {
                    customers
                        .dispatch(note(&id, "p1", "Ada called"), ctx())
                        .await
                        .unwrap();
                }
            })
        })
        .collect();
    let erasing = {
        let store = store.clone();
        tokio::spawn(async move {
            let mut erased = 0;
            for _ in 0..15 {
                erased += store.erase_subject("p1").await.unwrap().events;
                let mut events = store.stream_all(0).await.unwrap();
                personal::load(&store, &mut events).await.unwrap();
                for event in events {
                    let text = &event.payload["text"];
                    assert!(*text == gone("erased") || text == "Ada called", "{text}");
                }
            }
            erased
        })
    };
    for writer in writers {
        writer.await.unwrap();
    }
    let erased = erasing.await.unwrap() + store.erase_subject("p1").await.unwrap().events;
    assert_eq!(erased, 60);
    for n in 0..4 {
        let found = lookups(&store, &format!("c{n}")).await;
        assert_eq!(found, vec![PersonalLookup::Erased; 15]);
    }
}

/// A recognizable value is looked for in every table, every message, every error, every log line
/// and `Debug` text.
pub async fn no_personal_value_leaks<B: Backend>(db: B) {
    capture_logs();
    let secret = format!("Zyxgard{}", Uuid::new_v4().simple());
    let person = format!("person{}", Uuid::new_v4().simple());
    let store = db.store(true, Signing::V2).await;
    let read_models = db.read_models().await;
    let projector = Customers::default();
    let fails = projector.fails.clone();
    let engine = Arc::new(engine(store.clone(), read_models.clone(), projector));
    engine.sync_all().await.unwrap();
    let mut live = InProcessEventBus::new();
    live.subscribe(Box::new(ProjectionEngineHandler::new(engine.clone())))
        .await
        .unwrap();
    let published = Published::default();
    let mut customers = bus::<Customer>(store.clone(), &published)
        .with_before_response(Box::new(live))
        .with_snapshot_policy(SnapshotPolicy::EveryNEvents(1));
    if B::SQL {
        customers = customers.with_durable_publication().unwrap();
    }
    let mut said = Vec::new();

    // Saved; its delivery to the carrier fails (durable: logged, and relayed later).
    published.down.store(true, Ordering::SeqCst);
    let command = CustomerCommand::Register {
        id: "c1".into(),
        person: person.clone(),
        name: secret.clone(),
        request: Uuid::new_v4(),
    };
    said.push(format!(
        "{:?}",
        customers.dispatch(command.clone(), ctx()).await
    ));
    published.down.store(false, Ordering::SeqCst);
    if B::SQL {
        customers.relay_pending_publications(10).await.unwrap();
        assert!(published.text().contains(PERSONAL_KEY));
    }
    // Sent again: a duplicate.
    let error = customers.dispatch(command, ctx()).await.unwrap_err();
    said.push(format!("{error} {error:?}"));
    // A version conflict, on a request built by hand.
    let (events, records) = split_one("c1", &secret);
    let request = append("c1", 7, events, records);
    said.push(format!("{request:?}"));
    let error = store.append_request(request).await.unwrap_err();
    said.push(format!("{error} {error:?}"));
    // A projector that repeats the value in its error, live, from outside and in a rebuild.
    fails.store(true, Ordering::SeqCst);
    let result = customers
        .dispatch(register("c2", &person, &secret), ctx())
        .await;
    said.push(format!("{result:?}"));
    if let Err(error) = result {
        said.push(error.to_string());
    }
    let stored = store.load_stream("Customer", "c2").await.unwrap().remove(0);
    let error = engine.process_external_delivery(&stored).await.unwrap_err();
    assert!(error.to_string().contains("left out"), "{error}");
    said.push(format!("{error} {error:?}"));
    let error = engine.rebuild_all().await.unwrap_err();
    assert!(error.to_string().contains("left out"), "{error}");
    said.push(format!("{error} {error:?}"));
    let report = engine.catch_up_all().await.unwrap();
    assert!(!report.failures.is_empty());
    said.push(format!("{report:?}"));
    fails.store(false, Ordering::SeqCst);
    // The types that carry a value.
    said.push(format!("{:?}", lookups(&store, "c1").await));
    said.push(format!("{:?}", Personal::Value(secret.clone())));
    let error = serde_json::from_value::<Personal<u64>>(json!(secret)).unwrap_err();
    said.push(format!("{error} {error:?}"));
    // A changed row.
    if B::SQL {
        db.exec("UPDATE event_personal_data SET fields = fields || ' '")
            .await;
        let mut events = store.load_stream("Customer", "c1").await.unwrap();
        let error = personal::load(&store, &mut events).await.unwrap_err();
        said.push(format!("{error} {error:?} {events:?}"));
        db.exec("UPDATE event_personal_data SET fields = rtrim(fields)")
            .await;
    }
    // A saved row, so that the search is known to find something; and a last snapshot.
    engine.rebuild_all().await.unwrap();
    customers
        .dispatch(note("c1", &person, &secret), ctx())
        .await
        .unwrap();
    assert_eq!(row(&read_models, "c1").await["name"], secret.as_str());
    let snapshot = store.load_snapshot_for("Customer", "c1").await.unwrap();
    assert_eq!(snapshot.unwrap().version, 2);

    // Lower case: `redact` and the logs could have changed it.
    let has = |text: &str| text.to_lowercase().contains(&secret.to_lowercase());
    assert!(!has(&said.join("\n")), "{said:#?}");
    assert!(!has(&published.text()));
    assert!(!has(&logs()), "in the logs");
    assert!(logs().contains("Processing event"), "logs are captured");
    if !B::SQL {
        return;
    }
    assert_eq!(
        db.tables_with(&secret).await,
        [VIEW, "event_personal_data"],
        "only the read model that copied it, and the table made for it"
    );

    customers.erase_subject(&person).await.unwrap();
    engine.rebuild_all().await.unwrap();
    assert!(db.tables_with(&secret).await.is_empty());
    assert!(!has(&logs()));
}

/// What [`Folded`] does with the events of the stream that it loads itself.
#[derive(Clone, Copy, PartialEq)]
enum Reads {
    /// `Personal`, with a call of `personal::load` that is not needed.
    Personal,
    /// A plain `String`, which cannot read a marker.
    Plain,
    /// As `Plain`, and fails with a message that repeats every value.
    Repeats,
}

/// The `customers` view, folded from the whole stream at every delivery, as the projectors of
/// `arc new` and `arc generate resource` do it.
struct Folded(Reads);

impl Folded {
    async fn fold(&self, events: Vec<Event>, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        let mut row = json!({});
        for event in events {
            row["id"] = json!(event.aggregate_id);
            row["version"] = json!(event.sequence);
            for field in ["name", "text"] {
                let Some(value) = event.payload.get(field).cloned() else {
                    continue;
                };
                row[field] = match self.0 {
                    Reads::Personal => match serde_json::from_value(value).unwrap() {
                        Personal::Value(value) => Value::String(value),
                        gone => json!(format!("{gone:?}")),
                    },
                    _ => serde_json::from_value::<String>(value)
                        .map(Value::from)
                        .map_err(|error| ProjectionError::other(error.to_string()))?,
                };
            }
        }
        if self.0 == Reads::Repeats {
            return Err(ProjectionError::other(format!("bad row {row}")));
        }
        store
            .upsert(Upsert::new(VIEW, row["id"].as_str().unwrap(), row.clone()))
            .await
            .map_err(|e| ProjectionError::other(e.to_string()))
    }
}

#[async_trait]
impl Projector for Folded {
    fn name(&self) -> &str {
        "folded"
    }
    fn handles(&self) -> Vec<String> {
        vec!["Registered".into(), "Noted".into()]
    }
    async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        self.fold(vec![event.clone()], store).await
    }
    async fn apply_authoritative(
        &self,
        event: &Event,
        store: &dyn ReadModelStore,
        events: &dyn EventStore,
    ) -> ProjectionResult<()> {
        let (kind, id) = (&event.aggregate_type, &event.aggregate_id);
        let mut stream = events.load_stream(kind, id).await.unwrap();
        // Every way to read gives the same events.
        let one = events.load_event(kind, id, 1).await.unwrap().unwrap();
        assert_eq!(one, stream[0]);
        let of_this = |events: Vec<Event>| -> Vec<Event> {
            let these = events.into_iter().filter(|e| &e.aggregate_id == id);
            these.collect()
        };
        assert_eq!(of_this(events.load(id).await.unwrap()), stream);
        assert_eq!(of_this(events.stream_all(0).await.unwrap()), stream);
        assert_eq!(events.load_from(id, 1).await.unwrap(), stream);
        let from = events.load_stream_from(kind, id, 1).await.unwrap();
        assert_eq!(from, stream);
        let all = ProjectionRead::All;
        let handled = events.stream_for_projection(&self.handles(), all).await;
        assert_eq!(of_this(handled.unwrap()), stream);
        assert!(stream.contains(event), "as the delivered event");
        if self.0 == Reads::Personal {
            let before = stream.clone();
            personal::load(events, &mut stream).await.unwrap();
            assert_eq!(stream, before, "filling in again changes nothing");
        }
        self.fold(stream, store).await
    }
}

/// [`Folded`] in a projection without checkpoints.
struct UncheckedFolded(Folded, Arc<dyn ReadModelStore>);

#[async_trait]
impl Projection for UncheckedFolded {
    fn name(&self) -> &str {
        "unchecked_folded"
    }
    fn handles(&self) -> Vec<String> {
        self.0.handles()
    }
    async fn handle(&self, event: &Event) -> ProjectionResult<()> {
        self.0.apply(event, self.1.as_ref()).await
    }
    async fn handle_authoritative(
        &self,
        event: &Event,
        events: &dyn EventStore,
    ) -> ProjectionResult<()> {
        self.0
            .apply_authoritative(event, self.1.as_ref(), events)
            .await
    }
    async fn clear(&self) -> ProjectionResult<()> {
        self.1.truncate(VIEW).await.unwrap();
        Ok(())
    }
}

fn folding(
    store: &(impl EventStore + Clone + 'static),
    read_models: &Arc<dyn ReadModelStore>,
    reads: Reads,
    checkpoints: bool,
) -> ProjectionEngine {
    let mut engine = ProjectionEngine::new(Box::new(store.clone()));
    if checkpoints {
        engine.register_projector(Box::new(Folded(reads)), read_models.clone(), VIEW);
    } else {
        let projection = UncheckedFolded(Folded(reads), read_models.clone());
        engine.register(Box::new(projection));
    }
    engine
}

/// A projector that loads its own stream sees there what `apply` sees: the values, and after an
/// erasure that they are gone.
pub async fn a_projector_sees_the_values_in_events_it_loads<B: Backend>(db: B) {
    let store = db.store(true, Signing::V1).await;
    let read_models = db.read_models().await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    for (id, checkpoints) in [("c1", true), ("c2", false)] {
        let engine = folding(&store, &read_models, Reads::Personal, checkpoints);
        let send = async |command| {
            let events = customers.dispatch(command, ctx()).await.unwrap();
            engine.process_external_delivery(&events[0]).await.unwrap();
            row(&read_models, id).await
        };
        let person = format!("person-{id}");
        assert_eq!(send(register(id, &person, "Ada")).await["name"], "Ada");
        let saved = send(note(id, &person, "called")).await;
        assert_eq!(
            (&saved["name"], &saved["text"]),
            (&json!("Ada"), &json!("called"))
        );

        assert_eq!(customers.erase_subject(&person).await.unwrap().events, 2);
        let saved = send(note(id, "someone", "again")).await;
        assert_eq!(
            (&saved["name"], &saved["text"]),
            (&json!("Erased"), &json!("again"))
        );
    }
}

/// The error of a projector that loads its own stream does not repeat a value of an event that was
/// not the delivered one.
pub async fn an_error_about_a_loaded_event_repeats_no_value<B: Backend>(db: B) {
    let store = db.store(true, Signing::None).await;
    let read_models = db.read_models().await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    for (id, checkpoints) in [("c1", true), ("c2", false)] {
        customers
            .dispatch(register(id, "p1", "Zyxgard"), ctx())
            .await
            .unwrap();
        let events = customers
            .dispatch(note(id, "p1", "called"), ctx())
            .await
            .unwrap();
        let engine = folding(&store, &read_models, Reads::Repeats, checkpoints);
        let error = engine.process(&events[0]).await.unwrap_err().to_string();
        assert!(
            !error.contains("Zyxgard") && error.contains("left out"),
            "{error}"
        );
    }
}

/// A projector that reads a plain type works until somebody is erased. Its error then says what is
/// wrong: the event, the field and the type to use, and no personal value.
pub async fn a_plain_type_that_meets_a_marker_is_explained<B: Backend>(db: B) {
    let store = db.store(true, Signing::None).await;
    let read_models = db.read_models().await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    // The events with markers. A rebuild stops at the first one.
    let mut events = Vec::new();
    for (id, checkpoints) in [("c1", true), ("c2", false)] {
        let person = format!("person-{id}");
        let registered = customers
            .dispatch(register(id, &person, "Ada"), ctx())
            .await
            .unwrap();
        let engine = folding(&store, &read_models, Reads::Plain, checkpoints);
        engine.process(&registered[0]).await.unwrap();
        assert_eq!(row(&read_models, id).await["name"], "Ada");

        customers.erase_subject(&person).await.unwrap();
        // The marker is in an event that the projector loads, not in the delivered one.
        let noted = customers
            .dispatch(note(id, "someone", "Bob called"), ctx())
            .await
            .unwrap();
        let live = engine.process(&noted[0]).await.unwrap_err().to_string();
        let rebuild = engine.rebuild_all().await.unwrap_err().to_string();
        let report = engine.sync_all().await.unwrap();
        events.push(format!("in event Registered {}, '", registered[0].event_id));
        let hints = ["'name' is erased", "arc_core::personal::Personal<T>"];
        for error in [live, rebuild, report.failures[0].error.clone()] {
            assert!(events.iter().any(|event| error.contains(event)), "{error}");
            assert!(hints.iter().all(|hint| error.contains(hint)), "{error}");
            assert!(
                !error.contains(&person) && !error.contains("Bob"),
                "{error}"
            );
        }
        customers.erase_subject("someone").await.unwrap();
    }
}

/// With the setting off, no payload is saved that a reader would take for one with personal fields:
/// the tables are not there, and every projection would stop at it.
pub async fn a_payload_that_looks_like_arcs_is_refused_without_the_setting<B: Backend>(db: B) {
    let store = db.store(false, Signing::None).await;
    let ledger = bus::<Ledger>(store.clone(), &Published::default());
    let send = |key: Value| {
        let payload = json!({ PERSONAL_KEY: key, "name": gone("stored") });
        ledger.dispatch(Record("r1".into(), payload), ctx())
    };
    for key in [json!({ "v": 1, "hash": "0f".repeat(32) }), json!("damaged")] {
        let error = append_error(send(key).await.unwrap_err()).to_string();
        assert!(error.contains("as Arc does"), "{error}");
    }
    // The key alone is the application's own content, as it was before the feature.
    let own = json!({ PERSONAL_KEY: { "v": 1, "hash": "x" } });
    ledger
        .dispatch(Record("r1".into(), own.clone()), ctx())
        .await
        .unwrap();
    let mut events = store.load_stream("Ledger", "r1").await.unwrap();
    personal::load(&store, &mut events).await.unwrap();
    assert_eq!(events[0].payload, own);
}

/// An event whose hash or marker was changed is reported, not shown as "no personal fields". A
/// signature notices it too, but signing is optional.
pub async fn a_damaged_marker_is_an_error<B: Backend>(db: B) {
    let store = db.store(true, Signing::None).await;
    bus::<Customer>(store.clone(), &Published::default())
        .dispatch(register("c1", "p1", "Ada"), ctx())
        .await
        .unwrap();
    let events = store.load_stream("Customer", "c1").await.unwrap();
    for damaged in [json!({ "v": 1 }), json!("x"), json!(null)] {
        let mut events = events.clone();
        events[0].payload[PERSONAL_KEY] = damaged;
        let error = personal::load(&store, &mut events).await.unwrap_err();
        assert!(error.to_string().contains("cannot be read"), "{error}");
    }
    let mut events = events.clone();
    events[0].payload["name"] = json!("Mallory");
    let error = personal::load(&store, &mut events).await.unwrap_err();
    assert!(
        matches!(error, EventStoreError::PersonalDataMismatch { .. }),
        "{error}"
    );
}

macro_rules! personal_tests {
    ($backend:ty; $($scenario:ident),+ $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $scenario() {
                match <$backend as personal_scenarios::Backend>::new().await {
                    Some(backend) => personal_scenarios::$scenario(backend).await,
                    None => eprintln!("skipped: no live database configured"),
                }
            }
        )+
    };
}

macro_rules! all_personal_tests {
    ($backend:ty) => {
        personal_tests!($backend;
            chosen_fields_become_markers,
            every_event_has_its_own_salt,
            default_app_payload_is_byte_identical,
            fields_without_setting_are_refused,
            a_wrong_choice_is_refused,
            two_people_in_one_stream,
            erase_is_repeatable,
            a_failed_append_leaves_no_personal_row,
            a_transaction_covers_personal_fields,
            a_resent_request_after_an_erasure_is_a_duplicate,
            erased_stream_verifies_loads_and_rebuilds,
            process_external_delivery_accepts_marker_event,
            erase_during_a_rebuild_brings_nothing_back,
            erase_and_rebuild_win_over_a_running_projection,
            erase_during_appends,
            no_personal_value_leaks,
            a_projector_sees_the_values_in_events_it_loads,
            an_error_about_a_loaded_event_repeats_no_value,
            a_plain_type_that_meets_a_marker_is_explained,
            a_payload_that_looks_like_arcs_is_refused_without_the_setting,
            a_damaged_marker_is_an_error,
        );
    };
}

/// The scenarios that change stored rows by hand.
#[allow(unused_macros)]
macro_rules! sql_personal_tests {
    ($backend:ty) => {
        personal_tests!($backend;
            changed_personal_value_is_detected,
            changed_hash_breaks_chain,
            row_deleted_by_hand_is_missing_not_erased,
        );
    };
}
