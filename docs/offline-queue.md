# Sending offline work

**Arc on Android stores events only in a database on the device. Arc does not sync them
with a server or another device.** `arc-ffi` has no function to export, import or
replicate events.

This guide shows how your app can send work done offline to your own server. It is code
that your app owns, not an Arc feature.

## What you get from Arc, and what you write

| Arc gives | Your app writes |
|---|---|
| An `event_id` that is stored only once ([Safe retries](command-bus.md#safe-retries)) | The queue on the device |
| A `DuplicateEvent` error for a second append with that id | The sending, the network checks and the HTTP client |
| One ordered stream with version numbers for each record | The server route and its answers |
| | What happens when two devices disagree |

Arc has no queue, no background sender and no conflict resolution.

## 1. Queue commands, not events

Keep what the user asked for (the command). Do not send the events that the device
saved: the server decides again, with its own data and rules, and makes its own events.

The queue is a table in your app's own database on the device. Create it the same way you
create your other tables.

```sql
CREATE TABLE offline_queue (
    device_seq           INTEGER PRIMARY KEY AUTOINCREMENT, -- order on this device
    event_id             TEXT    NOT NULL UNIQUE,           -- random UUID, made once
    user_id              TEXT    NOT NULL,                  -- who did it
    record_id            TEXT    NOT NULL,                  -- for example the note id
    command_json         TEXT    NOT NULL,
    written_at_device_ms INTEGER NOT NULL,
    state                TEXT    NOT NULL DEFAULT 'waiting'
        CHECK (state IN ('waiting', 'sent', 'rejected')),
    reason               TEXT                               -- why it was rejected
);
```

- Write the row when the user saves, before you tell the user that it is saved.
- Make the `event_id` then, **once**. Every later send uses the same one.
- Make a random `device_id` when the app is installed, and keep it.
- A record created offline needs an id made on the device (a random UUID).
- Store the version of the record that the user was looking at (`seen_version`). It is
  the version that the **server** gave you, plus the number of items already in the queue
  for this record. It is not the version of a local Arc stream.

If your app also runs the command on the device with Arc, so that the screen shows the
change at once, write the queue row first and give the local event the same `event_id`.
Arc writes its events in its own database transaction, so after a crash, look for queued
items that have no local event and apply them.

## 2. Send when the connection returns

- One sender at a time.
- Oldest first (`device_seq`), in small batches.
- Send only the items of the signed-in user.
- Do not send a record that has a rejected item. Its later changes were made on top of
  the rejected one.

```sql
-- ?1 is the signed-in user.
SELECT device_seq, event_id, command_json, written_at_device_ms
FROM offline_queue
WHERE user_id = ?1
  AND state IN ('waiting', 'sent')
  AND record_id NOT IN (
      SELECT record_id FROM offline_queue WHERE user_id = ?1 AND state = 'rejected')
ORDER BY device_seq
LIMIT 50;
```

Mark the rows `sent` before the request. `sent` means "no answer yet": send these rows
again, for example after the app was killed.

Send the batch to one route on your server, for example `POST /api/queue`, with the
user's token. The server takes the user from the token, never from an item.

```json
{
  "device_now_ms": 1800000000000,
  "items": [
    {
      "note_id": "8d9c0f4e-1b55-4c2a-9a0e-3f6f1c2b7d10",
      "event_id": "6f1d2c3a-9b7e-4f10-8a55-0c9d4e2b1a77",
      "seen_version": 0,
      "text": "Call the supplier",
      "device_id": "2b7e1516-28ae-4d2a-abf7-158809cf4f3c",
      "device_seq": 1,
      "written_at_device_ms": 1799999940000
    }
  ]
}
```

## 3. Save on the server

The command carries the `event_id`, and `handle` puts it on the event. For each item the
server dispatches the command. If that fails because the id is taken, or because a rule
refused it, the server looks for the stored event and compares it with the item. This is
the pattern in [Safe retries](command-bus.md#safe-retries).

```rust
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
```

Your route reads the body, takes the user from the token, limits the number of items, and
calls `save_batch` with the server's clock. It answers HTTP 200 with the results in the
body, in order:

```json
{ "results": [ { "event_id": "6f1d2c3a-9b7e-4f10-8a55-0c9d4e2b1a77", "result": "accepted" } ] }
```

If one command makes several events, each one needs an id that is the same on every send.
Derive the others from the item's id, for example
`Uuid::new_v5(&item.event_id, b"1")` (the `v5` feature of `uuid`). An append saves all
events or none, so finding the first one is enough.

## 4. One result for each item

| Result | When | The device |
|---|---|---|
| `accepted` | The server saved it now | removes the row |
| `duplicate` | An earlier send saved it: same id, same content, same user | removes the row |
| `rejected` | A rule refused it, the version is old, the id is used by something else, or an earlier item of the same record was rejected | keeps the row as `rejected`, stores the reason and shows it to the user |

```sql
DELETE FROM offline_queue WHERE event_id = ?1;                                 -- accepted, duplicate
UPDATE offline_queue SET state = 'rejected', reason = ?2 WHERE event_id = ?1;  -- rejected
```

- Write all results of a batch to the queue in one transaction.
- **No result is not a rejection.** After a timeout, a lost connection or a 5xx answer, or
  for an item that has no result in the list, keep the row and send it again later, with
  the same `event_id`.
- One rejected item does not stop the other records.
- A server error stops the batch, so that a later change is never saved before an earlier
  one. An error that happens on every try blocks the queue: log it on the server and fix
  it.
- `DuplicateEvent` alone does not mean "saved": it means that the id is taken. Always
  compare.

## 5. Wrong device clocks

A device clock can be wrong by minutes or years. Do not use it to order or to decide.

- Order by `device_seq` (one device) and by the order in which the server saves.
- The time of the server event (`timestamp`, `audit.timestamp_utc_us`) is the server's time
  when it saved, not when the user did the work.
- If you need the time of the work, keep `written_at_device_ms` in the payload. The device
  also sends its time at sending, and the server stores the difference
  (`clock_offset_ms`). `written_at_device_ms - clock_offset_ms` is an estimate in server
  time. It is wrong if the clock was changed between saving and sending.

The offset changes from one send to the next, so the comparison in `same_item` leaves it
out.

## 6. Two devices disagree

A tablet and a phone both show a note at version 1. Both change it offline.

1. The tablet sends first: `accepted`. The note is now at version 2.
2. The phone sends `seen_version: 1`: `rejected`, "the note changed".

This check is in `handle`. The command bus cannot do it for you: it loads the newest
version before it calls `handle`, so it does not know what the user saw. Its own
`ConcurrencyConflict` happens only when another write lands while the command runs; in the
code above that item gets no result and is sent again.

What your app can do next:

| Choice | Meaning |
|---|---|
| Ask the user | Show both texts and let the user choose or edit |
| Last one wins | Send again on top of the new version; the other change is replaced |
| Merge fields | If the two changed different fields, apply both |
| Keep both | Save the second text as a new note or as an added line |

The new choice is a new item: new `event_id`, new `seen_version`. Remove the rejected item,
and handle the later items of that record in the same way.

## Decisions your app must make

- **How to resolve conflicts.** Arc does not decide this.
- What to do with the change on the screen after a rejection. Events are never deleted: if
  your app saved a local event for a rejected item, it corrects it with a new event.
- How long to keep items, and what to tell a user who has unsent work.
- What happens when a user signs out, or loses the right to act while offline. Check
  permissions on the server when the item arrives, also before answering `duplicate`.
- How to protect the queue on the device (it can hold personal data).
- The batch size and the largest item the server takes.
- How an updated server reads items written by an older version of your app.

## Test it

- [ ] Work in airplane mode, then reconnect.
- [ ] Kill the app during a send, then open it again.
- [ ] Send the same batch twice: the second time every saved item is `duplicate`.
- [ ] Set the device clock one day ahead, and one year behind.
- [ ] Change the same record on two devices while both are offline.
- [ ] Stop the server in the middle of a batch.

The server code above is compiled and tested in
[`crates/arc-core/tests/offline_queue_guide.rs`](https://github.com/firebrikdotcom/arc/blob/master/crates/arc-core/tests/offline_queue_guide.rs).
