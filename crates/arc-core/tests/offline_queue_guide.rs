//! The server code of `docs/offline-queue.md`. The guide copies the part between the
//! `guide:start` and `guide:end` lines: keep the two the same.

// guide:start
use arc_core::aggregate::{Aggregate, Command};
use arc_core::command_bus::{CommandBus, CommandBusError, CommandContext};
use arc_core::event::{Event, NewEvent};
use arc_core::event_store::EventStoreError;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use uuid::Uuid;

/// One queued item, as the device sends it.
#[derive(Debug, Clone, Deserialize)]
struct EditNote {
    note_id: String,
    /// Made once by the device, when the user saved.
    event_id: Uuid,
    /// The note's version that the user was looking at. 0 for a new note.
    seen_version: i64,
    text: String,
    device_id: String,
    device_seq: i64,
    /// The device's clock when the user saved. It can be wrong.
    written_at_device_ms: i64,
    /// Filled in by the server, never read from the request.
    #[serde(skip)]
    clock_offset_ms: i64,
}

impl Command for EditNote {
    fn aggregate_id(&self) -> &str {
        &self.note_id
    }
}

impl EditNote {
    fn payload(&self) -> Value {
        json!({
            "text": self.text,
            "device_id": self.device_id,
            "device_seq": self.device_seq,
            "written_at_device_ms": self.written_at_device_ms,
            "clock_offset_ms": self.clock_offset_ms,
        })
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Note {
    version: i64,
    text: String,
}

#[derive(Debug, thiserror::Error)]
enum NoteError {
    #[error("the note changed: you saw version {seen}, it is now version {current}")]
    Changed { seen: i64, current: i64 },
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

    async fn handle(&self, command: EditNote) -> Result<Vec<Event>, NoteError> {
        if command.seen_version != self.version {
            return Err(NoteError::Changed {
                seen: command.seen_version,
                current: self.version,
            });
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
        if let Some(text) = event.payload["text"].as_str() {
            self.text = text.to_string();
        }
    }
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "result", rename_all = "lowercase")]
enum Answer {
    Accepted,
    Duplicate,
    Rejected { reason: String },
}

#[derive(Debug, Serialize)]
struct ItemResult {
    event_id: Uuid,
    #[serde(flatten)]
    answer: Answer,
}

/// Whether the stored event is this item, sent before by this user. `clock_offset_ms`
/// is not compared: the server measures it again on every send.
fn same_item(stored: &Event, item: &EditNote, actor_id: &str) -> bool {
    let sent = item.payload();
    stored.event_type == "NoteEdited"
        && stored.audit.actor_id == actor_id
        && ["text", "device_id", "device_seq", "written_at_device_ms"]
            .iter()
            .all(|field| stored.payload[*field] == sent[*field])
}

/// Saves one item. `Err` means "no answer": the device keeps the item and sends it again.
async fn save_item(
    bus: &CommandBus<Note>,
    actor_id: &str,
    item: EditNote,
) -> Result<Answer, CommandBusError> {
    // Check here that this user may change this note. Return `Rejected` if not.
    let context = CommandContext::for_actor(actor_id);
    let error = match bus.dispatch(item.clone(), context).await {
        // `PublishFailed`: the event is saved, only a handler failed.
        Ok(_) | Err(CommandBusError::PublishFailed { .. }) => return Ok(Answer::Accepted),
        Err(error) => error,
    };
    let duplicate = matches!(
        error,
        CommandBusError::AppendFailed {
            source: EventStoreError::DuplicateEvent { .. },
            ..
        }
    );
    // On a resend, the version check usually refuses before anything is appended.
    let refused = matches!(error, CommandBusError::HandleFailed { .. });
    if !duplicate && !refused {
        return Err(error);
    }

    let stream = bus
        .event_store()
        .load_stream("Note", &item.note_id)
        .await
        .map_err(|source| CommandBusError::LoadFailed {
            aggregate_id: item.note_id.clone(),
            source,
        })?;
    match stream.iter().find(|event| event.event_id == item.event_id) {
        Some(stored) if same_item(stored, &item, actor_id) => Ok(Answer::Duplicate),
        None if !duplicate => Ok(Answer::Rejected {
            reason: match error {
                CommandBusError::HandleFailed { message, .. } => message,
                other => other.to_string(),
            },
        }),
        _ => Ok(Answer::Rejected {
            reason: "this event id is already used".to_string(),
        }),
    }
}

/// Saves a batch in the order sent. The list can be shorter than the batch: the items
/// without a result stay on the device.
async fn save_batch(
    bus: &CommandBus<Note>,
    actor_id: &str,
    device_now_ms: i64,
    server_now_ms: i64,
    items: Vec<EditNote>,
) -> Vec<ItemResult> {
    let mut results = Vec::new();
    let mut held: HashSet<String> = HashSet::new();
    for mut item in items {
        let event_id = item.event_id;
        let note_id = item.note_id.clone();
        item.clock_offset_ms = device_now_ms.saturating_sub(server_now_ms);
        let answer = if held.contains(&note_id) {
            Answer::Rejected {
                reason: "an earlier change to this note was rejected".to_string(),
            }
        } else {
            match save_item(bus, actor_id, item).await {
                Ok(answer) => answer,
                Err(error) => {
                    tracing::warn!(%error, %event_id, "offline queue: batch stopped");
                    break;
                }
            }
        };
        if matches!(answer, Answer::Rejected { .. }) {
            held.insert(note_id);
        }
        results.push(ItemResult { event_id, answer });
    }
    results
}
// guide:end

use arc_core::event_bus::InProcessEventBus;
use arc_core::event_store::InMemoryEventStore;

const SERVER_NOW: i64 = 1_800_000_000_000;

fn bus() -> CommandBus<Note> {
    CommandBus::new(
        Box::new(InMemoryEventStore::new()),
        Box::new(InProcessEventBus::new()),
    )
}

fn edit(note_id: &str, seen_version: i64, text: &str, device_seq: i64) -> EditNote {
    EditNote {
        note_id: note_id.to_string(),
        event_id: Uuid::new_v4(),
        seen_version,
        text: text.to_string(),
        device_id: "phone-a".to_string(),
        device_seq,
        written_at_device_ms: SERVER_NOW - 60_000,
        clock_offset_ms: 0,
    }
}

async fn send(bus: &CommandBus<Note>, items: &[EditNote]) -> Vec<Answer> {
    send_at(bus, SERVER_NOW, items).await
}

async fn send_at(bus: &CommandBus<Note>, device_now: i64, items: &[EditNote]) -> Vec<Answer> {
    save_batch(bus, "ana", device_now, SERVER_NOW, items.to_vec())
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

fn rejected(answer: &Answer) -> &str {
    match answer {
        Answer::Rejected { reason } => reason,
        other => panic!("expected a rejection, got {other:?}"),
    }
}

#[tokio::test]
async fn resend_is_reported_as_duplicate() {
    let bus = bus();
    let items = [edit("n1", 0, "first", 1), edit("n1", 1, "second", 2)];
    assert_eq!(
        send(&bus, &items).await,
        [Answer::Accepted, Answer::Accepted]
    );
    // Sent again, after the user fixed the device's clock.
    assert_eq!(
        send_at(&bus, SERVER_NOW + 3_600_000, &items).await,
        [Answer::Duplicate, Answer::Duplicate]
    );
    assert_eq!(stored(&bus, "n1").await.len(), 2);
}

#[tokio::test]
async fn a_duplicate_from_the_store_is_compared_too() {
    let bus = bus();
    let first = edit("n1", 0, "first", 1);
    send(&bus, std::slice::from_ref(&first)).await;
    // The version check passes, so the store is what refuses the id.
    let mut reused = edit("n2", 0, "other", 2);
    reused.event_id = first.event_id;
    let answers = send(&bus, &[reused]).await;
    assert_eq!(rejected(&answers[0]), "this event id is already used");
    assert!(stored(&bus, "n2").await.is_empty());
}

#[tokio::test]
async fn same_id_with_other_content_is_rejected() {
    let bus = bus();
    let first = edit("n1", 0, "first", 1);
    send(&bus, std::slice::from_ref(&first)).await;
    let mut changed = first.clone();
    changed.text = "not the first".to_string();
    let answers = send(&bus, &[changed]).await;
    assert_eq!(rejected(&answers[0]), "this event id is already used");

    let other_user = save_batch(&bus, "ben", SERVER_NOW, SERVER_NOW, vec![first]).await;
    assert_eq!(
        rejected(&other_user[0].answer),
        "this event id is already used"
    );
    assert_eq!(stored(&bus, "n1").await.len(), 1);
}

#[tokio::test]
async fn stale_version_is_a_conflict() {
    let bus = bus();
    send(&bus, &[edit("n1", 0, "start", 1)]).await;
    // Two devices saw version 1. The first one to send wins.
    send(&bus, &[edit("n1", 1, "from the tablet", 1)]).await;
    let answers = send(&bus, &[edit("n1", 1, "from the phone", 2)]).await;
    assert_eq!(
        rejected(&answers[0]),
        "the note changed: you saw version 1, it is now version 2"
    );
}

#[tokio::test]
async fn one_rejected_item_does_not_stop_others() {
    let bus = bus();
    send(&bus, &[edit("n1", 0, "start", 1)]).await;
    send(&bus, &[edit("n1", 1, "someone else", 1)]).await;
    // The second edit of n1 expects version 2, which is now someone else's.
    let answers = send(
        &bus,
        &[
            edit("n1", 1, "mine", 2),
            edit("n1", 2, "mine again", 3),
            edit("n2", 0, "another note", 4),
        ],
    )
    .await;
    rejected(&answers[0]);
    assert_eq!(
        rejected(&answers[1]),
        "an earlier change to this note was rejected"
    );
    assert_eq!(answers[2], Answer::Accepted);
    assert_eq!(stored(&bus, "n1").await.len(), 2);
}

#[tokio::test]
async fn a_server_failure_stops_the_batch() {
    let bus = bus();
    // The store refuses a blank id with an error that is not an answer about the item.
    let answers = send(
        &bus,
        &[
            edit("n1", 0, "saved", 1),
            edit(" ", 0, "fails", 2),
            edit("n2", 0, "not tried", 3),
        ],
    )
    .await;
    assert_eq!(answers, [Answer::Accepted]);
    assert!(stored(&bus, "n2").await.is_empty());
}

#[tokio::test]
async fn request_and_result_shapes() {
    let item: EditNote = serde_json::from_value(json!({
        "note_id": "n1",
        "event_id": "6f1d2c3a-9b7e-4f10-8a55-0c9d4e2b1a77",
        "seen_version": 0,
        "text": "hello",
        "device_id": "phone-a",
        "device_seq": 1,
        "written_at_device_ms": 1_800_000_000_000_i64,
        "clock_offset_ms": 999
    }))
    .unwrap();
    assert_eq!(item.clock_offset_ms, 0);

    let bus = bus();
    let results = save_batch(&bus, "ana", SERVER_NOW + 5_000, SERVER_NOW, vec![item]).await;
    assert_eq!(
        serde_json::to_value(&results).unwrap(),
        json!([{ "event_id": "6f1d2c3a-9b7e-4f10-8a55-0c9d4e2b1a77", "result": "accepted" }])
    );
    assert_eq!(
        stored(&bus, "n1").await[0].payload["clock_offset_ms"],
        5_000
    );
}
