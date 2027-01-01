//! Tests `docs/offline-queue.md`. The page shows the parts between `guide:start` and
//! `guide:end`, and the device side runs the page's own SQL on SQLite, so the page and the
//! tested code cannot differ.

use arc_core::aggregate::{Aggregate, Command};
use arc_core::command_bus::{CommandBus, CommandBusError, CommandContext};
use arc_core::event::{Event, NewEvent};
use arc_core::event_store::EventStoreError;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use uuid::Uuid;

const MAX_TEXT_BYTES: usize = 100_000;

/// One queued item, as the device sends it.
#[derive(Debug, Clone, Deserialize)]
struct EditNote {
    note_id: String,
    event_id: Uuid,
    /// The change that the user was looking at. `None` for a new note.
    seen_event_id: Option<Uuid>,
    text: String,
    written_at_device_ms: i64,
    /// Device clock minus server clock. The server sets it.
    #[serde(skip)]
    clock_offset_ms: i64,
}

impl EditNote {
    /// `Err` is a permanent error: sending the item again cannot help.
    fn parse(raw: &Value) -> Result<Self, String> {
        let item: Self = serde_json::from_value(raw.clone())
            .map_err(|error| format!("the server cannot read this change: {error}"))?;
        if Uuid::parse_str(&item.note_id).is_err() {
            return Err("the note id is not valid".to_string());
        }
        if item.text.len() > MAX_TEXT_BYTES {
            return Err("the text is too long".to_string());
        }
        Ok(item)
    }

    fn payload(&self) -> Value {
        json!({
            "text": self.text,
            "seen_event_id": self.seen_event_id,
            "written_at_device_ms": self.written_at_device_ms,
            "clock_offset_ms": self.clock_offset_ms,
        })
    }

    /// Whether `stored` is this item, sent before by this user. The clock offset is left
    /// out: it is different on every send.
    fn is_stored_as(&self, stored: &Event, actor_id: &str) -> bool {
        let sent = self.payload();
        stored.event_type == "NoteEdited"
            && stored.audit.actor_id == actor_id
            && ["text", "seen_event_id", "written_at_device_ms"]
                .iter()
                .all(|field| stored.payload[*field] == sent[*field])
    }
}

impl Command for EditNote {
    fn aggregate_id(&self) -> &str {
        &self.note_id
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Note {
    version: i64,
    last_event_id: Option<Uuid>,
    text: String,
}

#[derive(Debug, thiserror::Error)]
enum NoteError {
    #[error("the note is not the one you were looking at")]
    Changed,
}

#[async_trait]
impl Aggregate for Note {
    type Command = EditNote;
    type Event = ();
    type Error = NoteError;

    fn aggregate_type() -> &'static str {
        "Note"
    }

    fn version(&self) -> i64 {
        self.version
    }

    // guide:start
    async fn handle(&self, command: EditNote) -> Result<Vec<Event>, NoteError> {
        if command.seen_event_id != self.last_event_id {
            return Err(NoteError::Changed);
        }
        let mut event = Event::new(NewEvent {
            aggregate_type: "Note",
            aggregate_id: &command.note_id,
            sequence: self.version + 1,
            event_type: "NoteEdited",
            payload: command.payload(),
        });
        event.event_id = command.event_id;
        Ok(vec![event])
    }

    fn apply(&mut self, event: &Event) {
        self.version = event.sequence;
        self.last_event_id = Some(event.event_id);
        if let Some(text) = event.payload["text"].as_str() {
            self.text = text.to_string();
        }
    }
    // guide:end
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "result", rename_all = "lowercase")]
enum Answer {
    Accepted,
    Duplicate,
    Rejected { reason: String },
}

fn rejected(reason: impl Into<String>) -> Answer {
    Answer::Rejected {
        reason: reason.into(),
    }
}

#[derive(Debug, Serialize)]
struct ItemResult {
    /// As the device sent it, also when it is not a valid UUID.
    event_id: Value,
    #[serde(flatten)]
    answer: Answer,
}

/// The answer for an item whose id is already in this note's stream.
async fn find_saved(
    bus: &CommandBus<Note>,
    actor_id: &str,
    item: &EditNote,
) -> Result<Option<Answer>, CommandBusError> {
    let stream = bus
        .event_store()
        .load_stream("Note", &item.note_id)
        .await
        .map_err(|source| CommandBusError::LoadFailed {
            aggregate_id: item.note_id.clone(),
            source,
        })?;
    let stored = stream.iter().find(|event| event.event_id == item.event_id);
    Ok(stored.map(|event| {
        if item.is_stored_as(event, actor_id) {
            Answer::Duplicate
        } else {
            rejected("this event id is already used")
        }
    }))
}

// guide:start
/// Saves one item. `Err` means "no answer": the device sends the item again later.
async fn save_item(
    bus: &CommandBus<Note>,
    actor_id: &str,
    may_edit: impl Fn(&str) -> bool,
    item: EditNote,
) -> Result<Answer, CommandBusError> {
    // Before the permission check: the user may have lost the right after the first send.
    if let Some(answer) = find_saved(bus, actor_id, &item).await? {
        return Ok(answer);
    }
    if !may_edit(&item.note_id) {
        return Ok(rejected("you may not change this note"));
    }
    let context = CommandContext::for_actor(actor_id);
    let reason = match bus.dispatch(item.clone(), context).await {
        // `PublishFailed`: the event is saved, only a handler failed.
        Ok(_) | Err(CommandBusError::PublishFailed { .. }) => return Ok(Answer::Accepted),
        Err(CommandBusError::HandleFailed { message, .. }) => message,
        Err(CommandBusError::AppendFailed {
            source: EventStoreError::DuplicateEvent { .. },
            ..
        }) => "this event id is already used".to_string(),
        Err(error) => return Err(error),
    };
    // The same item, sent twice at the same moment, can be saved since the first look.
    let saved = find_saved(bus, actor_id, &item).await?;
    Ok(saved.unwrap_or_else(|| rejected(reason)))
}
// guide:end

/// Saves a batch in the order sent. An item without a result stays on the device.
async fn save_batch(
    bus: &CommandBus<Note>,
    actor_id: &str,
    may_edit: impl Fn(&str) -> bool,
    clock_offset_ms: i64,
    items: &[Value],
) -> Vec<ItemResult> {
    let mut results = Vec::new();
    let mut unanswered = HashSet::new();
    for raw in items {
        let answer = match EditNote::parse(raw) {
            Err(reason) => rejected(reason),
            // An earlier change to this note has no answer yet, so this one must wait.
            Ok(item) if unanswered.contains(&item.note_id) => continue,
            Ok(mut item) => {
                item.clock_offset_ms = clock_offset_ms;
                let note_id = item.note_id.clone();
                match save_item(bus, actor_id, &may_edit, item).await {
                    Ok(answer) => answer,
                    Err(error) => {
                        tracing::error!(%error, %note_id, "offline queue: item not answered");
                        unanswered.insert(note_id);
                        continue;
                    }
                }
            }
        };
        results.push(ItemResult {
            event_id: raw["event_id"].clone(),
            answer,
        });
    }
    results
}

use arc_core::event_bus::InProcessEventBus;
use arc_core::event_store::{EventStore, EventStoreResult, InMemoryEventStore, VersionCheck};
use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use diesel::sql_types::{BigInt, Nullable, Text};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

const NOTES: [&str; 2] = [
    "8d9c0f4e-1b55-4c2a-9a0e-3f6f1c2b7d10",
    "0b7f8a52-6c1d-4e0f-8a3b-5d2e9c4f7a61",
];

fn guide() -> &'static str {
    static PAGE: OnceLock<String> = OnceLock::new();
    PAGE.get_or_init(|| {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/guides/offline-queue.md");
        std::fs::read_to_string(path).unwrap()
    })
}

/// The page's code blocks of one language.
fn blocks(language: &str) -> Vec<String> {
    guide()
        .split(&format!("```{language}\n"))
        .skip(1)
        .map(|rest| rest.split("```").next().unwrap().to_string())
        .collect()
}

/// The page's SQL block that starts with the comment `-- title`.
fn sql(title: &str) -> String {
    static SQL: OnceLock<Vec<String>> = OnceLock::new();
    SQL.get_or_init(|| blocks("sql"))
        .iter()
        .find(|block| block.lines().next() == Some(&format!("-- {title}")))
        .unwrap_or_else(|| panic!("the guide has no SQL block `{title}`"))
        .clone()
}

#[test]
fn the_page_shows_the_tested_rust() {
    // Built in two parts, so that this line is not a marker itself.
    let start = concat!("// guide:", "start\n");
    let end = concat!("// guide:", "end\n");
    let source: Vec<String> = include_str!("offline_queue_guide.rs")
        .split(start)
        .skip(1)
        .map(|rest| rest.split(end).next().unwrap().to_string())
        .collect();
    // The page has no indentation around the methods of an `impl`.
    let lines = |parts: Vec<String>| -> Vec<String> {
        let all = parts.concat();
        all.lines()
            .map(|line| line.trim().to_string())
            .filter(|line| !line.is_empty())
            .collect()
    };
    assert_eq!(
        lines(blocks("rust")),
        lines(source),
        "copy the code between guide:start and guide:end to docs/offline-queue.md"
    );
}

// ── The server alone ─────────────────────────────────────────────────────────

fn bus() -> CommandBus<Note> {
    CommandBus::new(
        Box::new(InMemoryEventStore::new()),
        Box::new(InProcessEventBus::new()),
    )
}

fn item(note_id: &str, event_id: Uuid, seen: Option<Uuid>, text: &str) -> Value {
    json!({
        "note_id": note_id,
        "event_id": event_id,
        "seen_event_id": seen,
        "text": text,
        "written_at_device_ms": 1_799_999_940_000_i64,
    })
}

async fn send(bus: &CommandBus<Note>, actor: &str, items: &[Value]) -> Vec<Answer> {
    save_batch(bus, actor, |_: &str| true, 0, items)
        .await
        .into_iter()
        .map(|result| result.answer)
        .collect()
}

async fn stored(bus: &CommandBus<Note>, note_id: &str) -> Vec<Event> {
    bus.event_store()
        .load_stream("Note", note_id)
        .await
        .unwrap()
}

#[tokio::test]
async fn resend_is_reported_as_duplicate() {
    let bus = bus();
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    let items = [
        item(NOTES[0], a, None, "first"),
        item(NOTES[0], b, Some(a), "second"),
    ];
    assert_eq!(
        send(&bus, "ana", &items).await,
        [Answer::Accepted, Answer::Accepted]
    );
    // Sent again after the device's clock was corrected and the user lost the right to edit.
    let again = save_batch(&bus, "ana", |_: &str| false, 3_600_000, &items).await;
    assert!(again
        .iter()
        .all(|result| result.answer == Answer::Duplicate));
    assert_eq!(stored(&bus, NOTES[0]).await.len(), 2);

    let new = item(NOTES[0], Uuid::new_v4(), Some(b), "third");
    let refused = save_batch(&bus, "ana", |_: &str| false, 0, &[new]).await;
    assert_eq!(refused[0].answer, rejected("you may not change this note"));
}

#[tokio::test]
async fn same_id_with_other_content_is_rejected() {
    let bus = bus();
    let a = Uuid::new_v4();
    let first = item(NOTES[0], a, None, "first");
    send(&bus, "ana", std::slice::from_ref(&first)).await;
    let used = [rejected("this event id is already used")];
    let other_text = item(NOTES[0], a, None, "other");
    let other_note = item(NOTES[1], a, None, "first");
    assert_eq!(send(&bus, "ana", &[other_text]).await, used);
    assert_eq!(send(&bus, "ana", &[other_note]).await, used);
    assert_eq!(send(&bus, "ben", &[first]).await, used);
    assert_eq!(stored(&bus, NOTES[0]).await.len(), 1);
    assert!(stored(&bus, NOTES[1]).await.is_empty());
}

#[tokio::test]
async fn stale_edit_is_a_conflict_and_other_notes_are_saved() {
    let bus = bus();
    let (start, mine) = (Uuid::new_v4(), Uuid::new_v4());
    send(&bus, "ana", &[item(NOTES[0], start, None, "start")]).await;
    let tablet = item(NOTES[0], Uuid::new_v4(), Some(start), "from the tablet");
    send(&bus, "ana", &[tablet]).await;
    let answers = send(
        &bus,
        "ana",
        &[
            item(NOTES[0], mine, Some(start), "from the phone"),
            item(
                NOTES[0],
                Uuid::new_v4(),
                Some(mine),
                "built on a refused edit",
            ),
            item(NOTES[1], Uuid::new_v4(), None, "another note"),
        ],
    )
    .await;
    let changed = || rejected("the note is not the one you were looking at");
    assert_eq!(answers, [changed(), changed(), Answer::Accepted]);
    assert_eq!(stored(&bus, NOTES[0]).await.len(), 2);
}

#[tokio::test]
async fn bad_items_are_rejected_and_do_not_block_the_batch() {
    let bus = bus();
    let bad_event_id = json!({
        "note_id": NOTES[0], "event_id": "nope", "text": "x", "written_at_device_ms": 1
    });
    let items = [
        item(" ", Uuid::new_v4(), None, "blank note id"),
        bad_event_id,
        json!("not an object"),
        item(
            NOTES[0],
            Uuid::new_v4(),
            None,
            &"x".repeat(MAX_TEXT_BYTES + 1),
        ),
        item(NOTES[0], Uuid::new_v4(), None, "good"),
    ];
    let results = save_batch(&bus, "ana", |_: &str| true, 0, &items).await;
    assert_eq!(results.len(), items.len());
    assert_eq!(results[1].event_id, "nope");
    for result in &results[..4] {
        assert!(matches!(result.answer, Answer::Rejected { .. }));
    }
    assert_eq!(results[4].answer, Answer::Accepted);
}

/// The note that the server cannot read or change at the moment, shared with the test.
type Damaged = Arc<Mutex<Option<&'static str>>>;

/// Fails every access to the damaged note, like a damaged stream does.
struct BrokenNote {
    store: InMemoryEventStore,
    damaged: Damaged,
}

impl BrokenNote {
    fn check(&self, note_id: &str) -> EventStoreResult<()> {
        if *self.damaged.lock().unwrap() == Some(note_id) {
            return Err(EventStoreError::DatabaseError {
                message: "damaged".to_string(),
            });
        }
        Ok(())
    }
}

fn bus_with(damaged: Damaged) -> CommandBus<Note> {
    let store = InMemoryEventStore::new();
    CommandBus::new(
        Box::new(BrokenNote { store, damaged }),
        Box::new(InProcessEventBus::new()),
    )
}

#[async_trait]
impl EventStore for BrokenNote {
    async fn append(
        &self,
        id: &str,
        version: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.check(id)?;
        self.store.append(id, version, events).await
    }
    async fn load(&self, id: &str) -> EventStoreResult<Vec<Event>> {
        self.check(id)?;
        self.store.load(id).await
    }
    async fn load_from(&self, id: &str, from: i64) -> EventStoreResult<Vec<Event>> {
        self.check(id)?;
        self.store.load_from(id, from).await
    }
    async fn stream_all(&self, from: i64) -> EventStoreResult<Vec<Event>> {
        self.store.stream_all(from).await
    }
    async fn get_version(&self, id: &str) -> EventStoreResult<i64> {
        self.check(id)?;
        self.store.get_version(id).await
    }
}

#[tokio::test]
async fn a_server_failure_gives_no_answer_for_that_note_only() {
    let bus = bus_with(Arc::new(Mutex::new(Some(NOTES[0]))));
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    let items = [
        item(NOTES[0], a, None, "fails"),
        item(
            NOTES[0],
            Uuid::new_v4(),
            Some(a),
            "must wait, not be rejected",
        ),
        item(NOTES[1], b, None, "saved"),
    ];
    let results = save_batch(&bus, "ana", |_: &str| true, 0, &items).await;
    assert_eq!(
        serde_json::to_value(&results).unwrap(),
        json!([{ "event_id": b, "result": "accepted" }])
    );
}

#[tokio::test]
async fn the_page_request_and_answer_match_the_code() {
    let json_blocks = blocks("json");
    let request: Value = serde_json::from_str(&json_blocks[0]).unwrap();
    let answer: Value = serde_json::from_str(&json_blocks[1]).unwrap();
    let bus = bus();
    let items = request["items"].as_array().unwrap();
    let results = save_batch(&bus, "ana", |_: &str| true, 5_000, items).await;
    assert_eq!(json!({ "results": results }), answer);
    let event = &stored(&bus, items[0]["note_id"].as_str().unwrap()).await[0];
    assert_eq!(event.payload["clock_offset_ms"], 5_000);
}

// ── Devices and server together ──────────────────────────────────────────────

#[derive(Clone, Copy, PartialEq)]
enum Rule {
    /// The page: an edit names the change that the user was looking at.
    SeenChange,
    /// The rule that the page had before: an edit carries the last downloaded version plus
    /// the number of queued items, and removing a rejected item releases the later ones.
    CountedVersion,
}

#[derive(QueryableByName, Clone)]
struct Shown {
    #[diesel(sql_type = Text)]
    text: String,
    #[diesel(sql_type = Text)]
    event_id: String,
}

#[derive(QueryableByName)]
struct Queued {
    #[diesel(sql_type = Text)]
    event_id: String,
    #[diesel(sql_type = Text)]
    note_id: String,
    #[diesel(sql_type = Nullable<Text>)]
    seen_event_id: Option<String>,
    #[diesel(sql_type = Text)]
    text: String,
    #[diesel(sql_type = BigInt)]
    written_at_device_ms: i64,
}

#[derive(QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

#[derive(QueryableByName)]
struct NoteId {
    #[diesel(sql_type = Text)]
    note_id: String,
}

/// What went wrong while sending.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    /// The server stopped after this many items, and no answer came back.
    ServerStopped(usize),
    /// The server saved everything, and the answer was lost.
    AnswerLost,
    /// The app was killed while it wrote the results.
    KilledWritingResults,
    /// The server cannot read or change this note.
    NoteFails(usize),
}

struct World {
    rule: Rule,
    server: CommandBus<Note>,
    /// The note that the server cannot answer. Set only while it handles a request.
    damaged: Damaged,
    /// The text that the author of each text was looking at.
    shown_to_author: HashMap<String, Option<String>>,
    /// Texts that the user gave up after a rejection.
    given_up: HashSet<String>,
    /// `CountedVersion` only: the version that each edit claims.
    claimed: HashMap<String, usize>,
    /// Every request sent, so that a late copy can arrive.
    requests: Vec<(String, Vec<Value>)>,
    rejections: usize,
}

struct Device {
    db: SqliteConnection,
    user: &'static str,
    /// The open edit screen: a note and what it showed when it was opened.
    screen: Option<(usize, Option<Shown>)>,
}

impl Device {
    fn new(user: &'static str) -> Self {
        let mut db = SqliteConnection::establish(":memory:").unwrap();
        db.batch_execute(&sql("tables")).unwrap();
        Self {
            db,
            user,
            screen: None,
        }
    }

    fn open(&mut self, note: usize) {
        let shown = diesel::sql_query(sql("what the screen shows"))
            .bind::<Text, _>(self.user)
            .bind::<Text, _>(NOTES[note])
            .get_result::<Shown>(&mut self.db)
            .optional()
            .unwrap();
        self.screen = Some((note, shown));
    }

    fn count(&mut self, query: &str, arg: &str) -> i64 {
        diesel::sql_query(query)
            .bind::<Text, _>(arg)
            .get_result::<Count>(&mut self.db)
            .unwrap()
            .n
    }

    fn unsent(&mut self) -> i64 {
        self.count(
            "SELECT count(*) AS n FROM offline_queue WHERE user_id = ?1",
            self.user,
        )
    }

    fn insert(&mut self, note: usize, seen: Option<&str>, text: &str) -> String {
        let event_id = Uuid::new_v4().to_string();
        diesel::sql_query(sql("save"))
            .bind::<Text, _>(&event_id)
            .bind::<Text, _>(self.user)
            .bind::<Text, _>(NOTES[note])
            .bind::<Nullable<Text>, _>(seen)
            .bind::<Text, _>(text)
            .bind::<BigInt, _>(1)
            .execute(&mut self.db)
            .unwrap();
        event_id
    }

    fn next_items(&mut self, skip_notes: &HashSet<String>, limit: i64) -> Vec<Queued> {
        diesel::sql_query(sql("next items to send"))
            .bind::<Text, _>(self.user)
            .bind::<Text, _>(json!(skip_notes).to_string())
            .bind::<BigInt, _>(limit)
            .load(&mut self.db)
            .unwrap()
    }
}

impl World {
    fn new(rule: Rule) -> Self {
        let damaged = Damaged::default();
        Self {
            rule,
            server: bus_with(damaged.clone()),
            damaged,
            shown_to_author: HashMap::new(),
            given_up: HashSet::new(),
            claimed: HashMap::new(),
            requests: Vec::new(),
            rejections: 0,
        }
    }

    /// Saves the open edit screen and closes it.
    async fn save(&mut self, device: &mut Device, text: &str) {
        let (note, shown) = device.screen.take().unwrap();
        let mut version = 0;
        if self.rule == Rule::CountedVersion {
            let copy = device_copy(device, note);
            let stream = stored(&self.server, NOTES[note]).await;
            let downloaded = stream
                .iter()
                .position(|event| Some(event.event_id.to_string()) == copy)
                .map_or(0, |index| index + 1);
            let waiting = device.count(
                "SELECT count(*) AS n FROM offline_queue WHERE note_id = ?1",
                NOTES[note],
            );
            version = downloaded + usize::try_from(waiting).unwrap();
        }
        let seen = shown.as_ref().map(|shown| shown.event_id.as_str());
        let event_id = device.insert(note, seen, text);
        self.claimed.insert(event_id, version);
        self.shown_to_author
            .insert(text.to_string(), shown.map(|shown| shown.text));
    }

    async fn edit(&mut self, device: &mut Device, note: usize, text: &str) {
        device.open(note);
        self.save(device, text).await;
    }

    async fn download(&self, device: &mut Device) {
        for note_id in NOTES {
            if let Some(last) = stored(&self.server, note_id).await.last() {
                diesel::sql_query("INSERT OR REPLACE INTO server_notes VALUES (?1, ?2, ?3, ?4)")
                    .bind::<Text, _>(device.user)
                    .bind::<Text, _>(note_id)
                    .bind::<Text, _>(last.payload["text"].as_str().unwrap())
                    .bind::<Text, _>(last.event_id.to_string())
                    .execute(&mut device.db)
                    .unwrap();
            }
        }
    }

    /// One run of the page's sender, with a server that fails on one note. Returns the notes
    /// that got no result. `skip` is false for the sender that the page had before: it asked
    /// for the oldest rows again.
    async fn run(
        &mut self,
        device: &mut Device,
        limit: i64,
        failing: Option<usize>,
        skip: bool,
    ) -> HashSet<String> {
        let fault = failing.map_or(Fault::None, Fault::NoteFails);
        let mut skip_notes = HashSet::new();
        let mut requests = 0;
        while !device.next_items(&skip_notes, limit).is_empty() {
            requests += 1;
            assert!(requests <= 1000, "the sender repeats the same items");
            let unanswered = self.send(device, &skip_notes, limit, fault, true).await;
            if !skip && !unanswered.is_empty() {
                return unanswered; // `Result.retry()`
            }
            skip_notes.extend(unanswered);
        }
        skip_notes
    }

    /// Sends one batch and returns the notes that got no result. The old rule sends one item
    /// at a time, because the version it claims is turned into the id of the change with that
    /// version just before sending.
    async fn send(
        &mut self,
        device: &mut Device,
        skip_notes: &HashSet<String>,
        limit: i64,
        fault: Fault,
        may_edit: bool,
    ) -> HashSet<String> {
        let limit = if self.rule == Rule::CountedVersion {
            1
        } else {
            limit
        };
        let mut items = Vec::new();
        for row in device.next_items(skip_notes, limit) {
            let mut seen = row.seen_event_id;
            if self.rule == Rule::CountedVersion {
                let stream = stored(&self.server, &row.note_id).await;
                seen = self.claimed[&row.event_id].checked_sub(1).map(|index| {
                    let event = stream.get(index);
                    event
                        .map_or_else(Uuid::new_v4, |event| event.event_id)
                        .to_string()
                });
            }
            items.push(json!({
                "note_id": row.note_id,
                "event_id": row.event_id,
                "seen_event_id": seen,
                "text": row.text,
                "written_at_device_ms": row.written_at_device_ms,
            }));
        }
        self.requests.push((device.user.to_string(), items.clone()));
        if let Fault::ServerStopped(after) = fault {
            items.truncate(after);
        }
        if let Fault::NoteFails(note) = fault {
            *self.damaged.lock().unwrap() = Some(NOTES[note]);
        }
        let results = save_batch(&self.server, device.user, |_: &str| may_edit, 0, &items).await;
        *self.damaged.lock().unwrap() = None;
        if matches!(fault, Fault::ServerStopped(_) | Fault::AnswerLost) {
            return HashSet::new();
        }
        let answered: HashSet<_> = results.iter().map(|result| &result.event_id).collect();
        let unanswered = items
            .iter()
            .filter(|item| !answered.contains(&item["event_id"]))
            .map(|item| item["note_id"].as_str().unwrap().to_string())
            .collect();
        device.db.batch_execute("BEGIN IMMEDIATE").unwrap();
        for result in &results {
            let event_id = result.event_id.as_str().unwrap();
            if let Answer::Rejected { reason } = &result.answer {
                self.rejections += 1;
                diesel::sql_query(sql("rejected"))
                    .bind::<Text, _>(event_id)
                    .bind::<Text, _>(reason)
                    .execute(&mut device.db)
                    .unwrap();
                continue;
            }
            let block = sql("accepted or duplicate");
            let mut statements: Vec<_> = block.split_inclusive(';').collect();
            statements.retain(|statement| statement.contains(';'));
            assert_eq!(statements.len(), 2);
            if self.rule == Rule::CountedVersion {
                statements.remove(0); // it only deleted the row
            }
            for statement in statements {
                diesel::sql_query(statement)
                    .bind::<Text, _>(event_id)
                    .execute(&mut device.db)
                    .unwrap();
            }
        }
        let killed = fault == Fault::KilledWritingResults;
        let end = if killed { "ROLLBACK" } else { "COMMIT" };
        device.db.batch_execute(end).unwrap();
        unanswered
    }

    /// The user settles each rejected note: writes a new text after seeing the server's
    /// newest one, or gives the change up.
    async fn settle(&mut self, device: &mut Device, new_text: Option<&str>) {
        let rejected_notes = "SELECT DISTINCT note_id FROM offline_queue \
             WHERE user_id = ?1 AND state = 'rejected'";
        let notes: Vec<NoteId> = diesel::sql_query(rejected_notes)
            .bind::<Text, _>(device.user)
            .load(&mut device.db)
            .unwrap();
        self.download(device).await;
        for NoteId { note_id } in notes {
            let note = NOTES.iter().position(|id| *id == note_id).unwrap();
            let settled = match self.rule {
                Rule::SeenChange => {
                    sql("the user decided")
                        .trim_end()
                        .trim_end_matches(';')
                        .to_string()
                        + " RETURNING text"
                }
                Rule::CountedVersion => "DELETE FROM offline_queue WHERE user_id = ?1 \
                     AND note_id = ?2 AND state = 'rejected' RETURNING text"
                    .to_string(),
            };
            #[derive(QueryableByName)]
            struct Removed {
                #[diesel(sql_type = Text)]
                text: String,
            }
            let removed: Vec<Removed> = diesel::sql_query(settled)
                .bind::<Text, _>(device.user)
                .bind::<Text, _>(&note_id)
                .load(&mut device.db)
                .unwrap();
            self.given_up
                .extend(removed.into_iter().map(|row| row.text));
            if let Some(text) = new_text {
                self.edit(device, note, &format!("{text} {note}")).await;
            }
        }
    }

    /// Accepted edits that replaced a text their author never saw.
    async fn silent_overwrites(&self) -> usize {
        let mut found = 0;
        for note_id in NOTES {
            let mut before = None;
            for event in stored(&self.server, note_id).await {
                let text = event.payload["text"].as_str().unwrap().to_string();
                if self.shown_to_author[&text] != before {
                    found += 1;
                }
                before = Some(text);
            }
        }
        found
    }

    /// Edits that are not on the server and that nobody gave up.
    async fn missing(&self) -> usize {
        let mut saved = HashSet::new();
        for note_id in NOTES {
            for event in stored(&self.server, note_id).await {
                let text = event.payload["text"].as_str().unwrap().to_string();
                assert!(saved.insert(text), "an edit was saved twice");
            }
        }
        self.shown_to_author
            .keys()
            .filter(|text| !saved.contains(*text) && !self.given_up.contains(*text))
            .count()
    }
}

/// The id of the server's change that the device downloaded last.
fn device_copy(device: &mut Device, note: usize) -> Option<String> {
    diesel::sql_query(
        "SELECT text, last_event_id AS event_id FROM server_notes \
         WHERE user_id = ?1 AND note_id = ?2",
    )
    .bind::<Text, _>(device.user)
    .bind::<Text, _>(NOTES[note])
    .get_result::<Shown>(&mut device.db)
    .optional()
    .unwrap()
    .map(|copy| copy.event_id)
}

/// A small repeatable random number generator (xorshift).
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % limit).unwrap()
    }
}

#[derive(Debug, Default, PartialEq)]
struct Totals {
    overwrites: usize,
    missing: usize,
    unsent: i64,
    rejections: usize,
}

/// Random work with random faults. Then a good connection until every queue is empty, first
/// with a server that still fails on one note: that note must not hold up the other one.
async fn simulate(rule: Rule, seed: u64, device_count: usize) -> Totals {
    const USERS: [&str; 2] = ["ana", "ben"];
    let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut world = World::new(rule);
    let mut devices: Vec<_> = (0..device_count).map(|_| Device::new("ana")).collect();
    let alone = device_count == 1;
    for step in 0..80 {
        let device = &mut devices[random.below(device_count as u64)];
        match random.below(12) {
            0..=2 => device.open(random.below(2)),
            3..=5 if device.screen.is_some() => {
                world.save(device, &format!("text {step}")).await;
            }
            6 => world.download(device).await,
            7..=8 => {
                let fault = match random.below(6) {
                    0 => Fault::ServerStopped(random.below(3)),
                    1 => Fault::AnswerLost,
                    2 => Fault::KilledWritingResults,
                    3 => Fault::NoteFails(random.below(2)),
                    _ => Fault::None,
                };
                if fault == Fault::KilledWritingResults {
                    device.screen = None;
                }
                let limit = 1 + random.below(3) as i64;
                let may_edit = alone || random.below(8) != 0;
                let none = HashSet::new();
                world.send(device, &none, limit, fault, may_edit).await;
            }
            // The app is killed, or another user signs in on this device.
            9 => {
                device.screen = None;
                if !alone {
                    device.user = USERS[random.below(2)];
                }
            }
            10 => {
                let text = format!("settled {step}");
                let keep = random.below(2) == 0;
                world.settle(device, keep.then_some(text.as_str())).await;
            }
            // A late copy of an old request arrives.
            11 if !world.requests.is_empty() => {
                let index = random.below(world.requests.len() as u64);
                let (user, items) = world.requests[index].clone();
                send(&world.server, &user, &items).await;
            }
            _ => {}
        }
    }
    let mut totals = Totals::default();
    for device in &mut devices {
        for user in USERS {
            device.user = user;
            let failing = random.below(2);
            let unanswered = world
                .run(device, 1 + failing as i64, Some(failing), true)
                .await;
            assert!(unanswered.iter().all(|note_id| note_id == NOTES[failing]));
            assert!(device.next_items(&unanswered, 50).is_empty());
            for _ in 0..100 {
                if device.unsent() == 0 {
                    break;
                }
                world.settle(device, None).await;
                world.run(device, 50, None, true).await;
            }
            totals.unsent += device.unsent();
        }
    }
    totals.overwrites = world.silent_overwrites().await;
    totals.missing = world.missing().await;
    totals.rejections = world.rejections;
    totals
}

#[tokio::test]
async fn no_edit_is_lost_and_nothing_is_overwritten_unseen() {
    let mut rejections = 0;
    for seed in 1..=300 {
        let totals = simulate(Rule::SeenChange, seed, 3).await;
        let bad = (totals.overwrites, totals.missing, totals.unsent);
        assert_eq!(bad, (0, 0, 0), "seed {seed}: {totals:?}");
        rejections += totals.rejections;
    }
    assert!(rejections > 0, "the devices must disagree sometimes");
}

#[tokio::test]
async fn one_device_never_conflicts_with_itself() {
    for seed in 1..=300 {
        let totals = simulate(Rule::SeenChange, seed, 1).await;
        assert_eq!(totals, Totals::default(), "seed {seed}");
    }
}

/// The two tests above can find the faults of the rule that the page had before.
#[tokio::test]
async fn the_old_rule_fails_the_same_simulation() {
    let (mut overwrites, mut own_conflicts) = (0, 0);
    for seed in 1..=300 {
        overwrites += simulate(Rule::CountedVersion, seed, 3).await.overwrites;
        own_conflicts += simulate(Rule::CountedVersion, seed, 1).await.rejections;
    }
    println!("old rule: {overwrites} silent overwrites, {own_conflicts} conflicts with itself");
    assert!(overwrites > 0 && own_conflicts > 0);
}

/// A lost answer, a download, a second device, then one more edit on the first device.
async fn lost_answer(rule: Rule) -> usize {
    let mut world = World::new(rule);
    let (mut phone, mut tablet) = (Device::new("ana"), Device::new("ana"));
    world.edit(&mut phone, 0, "phone 1").await;
    world
        .send(&mut phone, &HashSet::new(), 50, Fault::AnswerLost, true)
        .await;
    world.download(&mut phone).await;
    world.edit(&mut phone, 0, "phone 2").await;
    world.download(&mut tablet).await;
    world.edit(&mut tablet, 0, "tablet").await;
    world.run(&mut tablet, 50, None, true).await;
    for _ in 0..2 {
        world.run(&mut phone, 50, None, true).await;
    }
    world.silent_overwrites().await
}

/// A rejection while a later edit waits; the user gives up the rejected edit.
async fn rejection_with_later_edit(rule: Rule) -> usize {
    let mut world = World::new(rule);
    let (mut phone, mut tablet) = (Device::new("ana"), Device::new("ana"));
    world.edit(&mut phone, 0, "start").await;
    world.run(&mut phone, 50, None, true).await;
    world.download(&mut phone).await;
    world.download(&mut tablet).await;
    world.edit(&mut tablet, 0, "tablet").await;
    world.run(&mut tablet, 50, None, true).await;
    world.edit(&mut phone, 0, "phone 1").await;
    world.edit(&mut phone, 0, "phone 2").await;
    world
        .send(&mut phone, &HashSet::new(), 1, Fault::None, true)
        .await;
    assert_eq!(
        phone.next_items(&HashSet::new(), 50).len(),
        0,
        "the later edit is held"
    );
    world.settle(&mut phone, None).await;
    world.run(&mut phone, 50, None, true).await;
    world.silent_overwrites().await
}

#[tokio::test]
async fn reported_cases_are_safe_now_and_were_not_before() {
    assert_eq!(lost_answer(Rule::SeenChange).await, 0);
    assert_eq!(lost_answer(Rule::CountedVersion).await, 1);
    assert_eq!(rejection_with_later_edit(Rule::SeenChange).await, 0);
    assert_eq!(rejection_with_later_edit(Rule::CountedVersion).await, 1);
}

#[test]
fn another_user_on_the_device_sees_and_sends_only_their_own_rows() {
    let mut device = Device::new("ana");
    device.insert(0, None, "ana's text");
    device.user = "ben";
    device.open(0);
    assert!(device.screen.take().unwrap().1.is_none());
    assert!(device.next_items(&HashSet::new(), 50).is_empty());
    device.user = "ana";
    assert_eq!(device.next_items(&HashSet::new(), 50).len(), 1);
}

/// 55 waiting edits of a note that the server cannot answer, then one edit of another note.
async fn healthy_note_is_sent(skip: bool) -> bool {
    let mut world = World::new(Rule::SeenChange);
    let mut phone = Device::new("ana");
    for step in 0..55 {
        world.edit(&mut phone, 0, &format!("bad {step}")).await;
    }
    world.edit(&mut phone, 1, "healthy").await;
    for _ in 0..10 {
        let unanswered = world.run(&mut phone, 50, Some(0), skip).await;
        assert_eq!(unanswered, HashSet::from([NOTES[0].to_string()]));
    }
    let sent = stored(&world.server, NOTES[1]).await.len() == 1;
    // The server is repaired: the next run sends the rest, in order and without a conflict.
    assert!(world.run(&mut phone, 50, None, skip).await.is_empty());
    assert_eq!((phone.unsent(), world.rejections), (0, 0));
    assert_eq!(stored(&world.server, NOTES[0]).await.len(), 55);
    sent
}

#[tokio::test]
async fn a_note_without_an_answer_does_not_hold_up_other_notes() {
    assert!(healthy_note_is_sent(true).await);
    assert!(!healthy_note_is_sent(false).await, "the old sender");
}

/// After `PublishFailed` a download can bring back a text that is older than the saved one.
#[tokio::test]
async fn an_edit_on_an_older_download_is_rejected_and_overwrites_nothing() {
    let mut world = World::new(Rule::SeenChange);
    let mut phone = Device::new("ana");
    world.edit(&mut phone, 0, "first").await;
    world.run(&mut phone, 50, None, true).await;
    let old = device_copy(&mut phone, 0).unwrap();
    world.edit(&mut phone, 0, "second").await;
    world.run(&mut phone, 50, None, true).await;
    diesel::sql_query("UPDATE server_notes SET text = 'first', last_event_id = ?1")
        .bind::<Text, _>(old)
        .execute(&mut phone.db)
        .unwrap();
    world.edit(&mut phone, 0, "on the older text").await;
    world.run(&mut phone, 50, None, true).await;
    assert_eq!((world.rejections, phone.unsent()), (1, 1));
    assert_eq!(world.silent_overwrites().await, 0);
    assert_eq!(stored(&world.server, NOTES[0]).await.len(), 2);
}
