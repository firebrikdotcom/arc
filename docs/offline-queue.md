# Sending offline work

**Arc on Android stores events only in a database on the device. Arc does not sync them
with a server or another device.** Arc has no queue, no background sender and no conflict
resolution, and `arc-ffi` has nothing to export, import or replicate events.

This guide shows how your app can send offline work to your own server, with note editing as the
example. Your app owns all of this code. Arc helps on the server only: it stores each `event_id`
once and returns `DuplicateEvent` for a second append ([Safe retries](command-bus.md#safe-retries)).

The device queues **commands** (what the user asked for), not events: the server decides again
with its own data and makes its own events.

## The rule that keeps edits safe

**Every text on the screen has the id of the change it came from. An edit carries that id
as `seen_event_id`, and the server saves the edit only if that is still the note's last
change.**

- Two offline edits in a row work: the second names the first.
- If another device's change came between them, or the first was rejected, the second is
  rejected too. It never replaces a text that its author did not see.
- Do not count queued items to guess a version number. After a lost answer an item is counted
  twice, and the next edit overwrites another device's change.

## 1. Store the queue on the device

```sql
-- tables
CREATE TABLE server_notes (             -- the last copy from the server
    user_id       TEXT NOT NULL,
    note_id       TEXT NOT NULL,
    text          TEXT NOT NULL,
    last_event_id TEXT NOT NULL,        -- the change this text came from
    PRIMARY KEY (user_id, note_id)
);
CREATE TABLE offline_queue (
    device_seq           INTEGER PRIMARY KEY AUTOINCREMENT, -- order on this device
    event_id             TEXT    NOT NULL UNIQUE,           -- random UUID, made once
    user_id              TEXT    NOT NULL,
    note_id              TEXT    NOT NULL,                  -- a random UUID for a new note
    seen_event_id        TEXT,                              -- NULL for a new note
    text                 TEXT    NOT NULL,
    written_at_device_ms INTEGER NOT NULL,
    state                TEXT    NOT NULL DEFAULT 'waiting'
        CHECK (state IN ('waiting', 'rejected')),
    reason               TEXT                               -- why it was rejected
);
```

In a generated app, save this as `rust/migrations/20260101000000_offline_queue/up.sql` and add
one line to `MIGRATIONS` in `rust/src/schema.rs`, above the `arc:schema-migrations` marker:

```rust,ignore
("20260101000000_offline_queue", include_str!("../migrations/20260101000000_offline_queue/up.sql")),
```

Call `schema::initialize(path)` before you use the tables. Write the queue functions in the
app's Rust code and export them in `rust/src/ffi.rs`.

The screen shows the newest queued text, or else the server's copy. Keep the `event_id` from
this query while the user edits. Do not read it again when the user saves.

```sql
-- what the screen shows
SELECT text, event_id FROM (
    SELECT text, event_id, device_seq FROM offline_queue
    WHERE user_id = ?1 AND note_id = ?2
    UNION ALL
    SELECT text, last_event_id, 0 FROM server_notes
    WHERE user_id = ?1 AND note_id = ?2
) ORDER BY device_seq DESC LIMIT 1;
```

When the user saves, make a new `event_id` and write the row before you say "saved". `?4` is
the id from the screen. If the screen stays open, the new `event_id` is now its id.

```sql
-- save
INSERT INTO offline_queue
    (event_id, user_id, note_id, seen_event_id, text, written_at_device_ms)
VALUES (?1, ?2, ?3, ?4, ?5, ?6);
```

If the app also saves a local Arc event for the edit, write the queue row first and give the
event the same `event_id`. The app can die between the two, so **before each send** look for
queued rows whose event is not in the local stream, and save those events. After the send it
is too late: the row is gone.

## 2. Send when the connection returns

A generated app has no network permission and no `Application` class. The sender needs both: it can
run when no screen is open. Change `app/src/main/AndroidManifest.xml`:

```xml
<uses-permission android:name="android.permission.INTERNET" />
<application android:name=".NotesApp" ...> <!-- add the name, keep the rest -->
```

Android blocks plain `http://`. For a development server, set `android:usesCleartextTraffic="true"`
on `<application>` in a new file, `app/src/debug/AndroidManifest.xml`, so that only debug builds
allow it.

Add `implementation("androidx.work:work-runtime:2.9.1")` to `app/build.gradle.kts`.
WorkManager starts the sender when there is a network, also after the app was closed. You write
`ArcNoteSync`, which calls your Rust functions and your HTTP client. It runs on a background
thread, so it may block; call `suspend` functions inside `runBlocking`.

```kotlin
import android.app.Application
import android.content.Context
import androidx.work.BackoffPolicy
import androidx.work.Constraints
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.Worker
import androidx.work.WorkerParameters
import java.io.IOException
import java.util.concurrent.TimeUnit

class NotesApp : Application() {
    val sync: NoteSync by lazy { ArcNoteSync(this) }
}

class Session(val userId: String, val token: String)
class QueuedItem(
    val eventId: String, val noteId: String, val seenEventId: String?,
    val text: String, val writtenAtDeviceMs: Long,
)
class Answer(val status: Int, val body: String)

interface NoteSync {
    /** The user id and the token, read together. Null: signed out. */
    fun currentSession(): Session?
    /** Runs "next items to send". */
    fun nextItems(userId: String, skipNotes: Set<String>, limit: Int): List<QueuedItem>
    /** Set a connect and a read timeout: without them one dead connection blocks the queue. */
    @Throws(IOException::class)
    fun sendQueue(token: String, items: List<QueuedItem>): Answer
    /** Section 4. Returns the event ids it wrote a result for. Null: the body is not our JSON. */
    fun saveResults(body: String): Set<String>?
    fun reject(eventId: String, reason: String)
    /** False: failed, try again later. */
    fun downloadNotes(session: Session): Boolean
    fun askToSignIn()
    fun reportSendProblem(status: Int, eventId: String)
}

fun sendQueueSoon(context: Context) {
    val request = OneTimeWorkRequestBuilder<SendQueueWorker>()
        .setConstraints(Constraints.Builder().setRequiredNetworkType(NetworkType.CONNECTED).build())
        .setBackoffCriteria(BackoffPolicy.LINEAR, 30, TimeUnit.SECONDS)
        .build()
    // REPLACE: a sender that waits for its next retry must not hold up this one.
    WorkManager.getInstance(context)
        .enqueueUniqueWork("send-queue", ExistingWorkPolicy.REPLACE, request)
}

class SendQueueWorker(context: Context, params: WorkerParameters) : Worker(context, params) {
    // One sender at a time: a replaced sender first finishes the request it is in.
    override fun doWork(): Result = synchronized(SendQueueWorker::class.java) { sendAll() }

    private fun sendAll(): Result {
        val sync = (applicationContext as NotesApp).sync
        val session = sync.currentSession() ?: return Result.success() // the rows wait
        val skipNotes = mutableSetOf<String>() // no result in this run
        var limit = 50
        while (true) {
            if (isStopped) return Result.retry() // replaced, or the network is gone
            val items = sync.nextItems(session.userId, skipNotes, limit)
            if (items.isEmpty()) break
            val answer = try {
                sync.sendQueue(session.token, items)
            } catch (e: IOException) {
                return Result.retry()
            }
            when (answer.status) {
                200 -> {
                    // Not our JSON, such as a Wi-Fi login page: every row stays.
                    val saved = sync.saveResults(answer.body) ?: return Result.retry()
                    items.filter { it.eventId !in saved }.forEach { skipNotes += it.noteId }
                }
                // Every row stays. Sign-in calls `sendQueueSoon`.
                401 -> { sync.askToSignIn(); return Result.success() }
                408, 429 -> return Result.retry()
                413 -> if (items.size > 1) limit = items.size / 2
                       else sync.reject(items[0].eventId, "too large to send")
                // Refused as a whole: go on one by one, to find the item that causes it.
                in 400..499 -> if (items.size > 1) limit = 1 else {
                    sync.reportSendProblem(answer.status, items[0].eventId)
                    skipNotes += items[0].noteId
                }
                else -> return Result.retry()
            }
        }
        // After sending, never during it: an older copy would hide what was just saved.
        val downloaded = sync.downloadNotes(session)
        return if (downloaded && skipNotes.isEmpty()) Result.success() else Result.retry()
    }
}
```

Call `sendQueueSoon` after each save, after sign-in and in `MainActivity.onStart`. Do not call it
in `Application.onCreate`: that also runs when Android starts the sender, and would replace it.

**The longest delay.** With a network, each of these calls sends at once, or as soon as the
request that is already running ends. If nobody opens the app, the wait between tries grows by
30 seconds each time: about 22 minutes after 8 hours of failures, and never more than 5 hours.
Android can add its own delay to background work (Doze, battery saver, an app that is rarely used).

`?1` is the user id of that session. Never send one user's rows with another user's token: the
server would save them under the wrong name. `?2` is a JSON array of the `skipNotes` ids: one
note that the server cannot answer must not hold up the others.

```sql
-- next items to send
SELECT event_id, note_id, seen_event_id, text, written_at_device_ms
FROM offline_queue
WHERE user_id = ?1
  AND note_id NOT IN (
      SELECT note_id FROM offline_queue WHERE user_id = ?1 AND state = 'rejected')
  AND note_id NOT IN (SELECT value FROM json_each(?2))
ORDER BY device_seq
LIMIT ?3;
```

Send them to one route, for example `POST /api/queue`:

```json
{
  "device_now_ms": 1800000005000,
  "items": [{
    "note_id": "8d9c0f4e-1b55-4c2a-9a0e-3f6f1c2b7d10",
    "event_id": "6f1d2c3a-9b7e-4f10-8a55-0c9d4e2b1a77",
    "seen_event_id": null,
    "text": "Call the supplier",
    "written_at_device_ms": 1799999940000
  }]
}
```

## 3. Save on the server

These are the parts that matter; the
[tested file](https://github.com/firebrikdotcom/arc/blob/master/crates/arc-core/tests/offline_queue_guide.rs)
has the rest. The aggregate compares the id and remembers its last event:

```rust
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
```

`find_saved` looks for the item's id in the note's stream. It answers `duplicate` if the stored
event has the same user, text, `seen_event_id` and time, and `rejected` if not.

```rust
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
```

`save_batch` calls it for each item, in order. Two things matter there:

- It reads each item from raw JSON. A bad id or a text that is too long is `rejected`, so that one
  bad item does not fail the request or block the queue.
- After an error it gives no result for that note's later items and goes on with other notes.

Your route takes the user from the token, never from the body. It limits the number of items
(413), loads the user's permissions (503 if that fails) and answers HTTP 200:

```json
{ "results": [ { "event_id": "6f1d2c3a-9b7e-4f10-8a55-0c9d4e2b1a77", "result": "accepted" } ] }
```

- Your read model must give the device each note's text and last `event_id` together.
- Every event of the note must set `last_event_id`, also events from your website. The website's
  edit form must send back the id it was opened with, as `seen_event_id`, and the server must
  check it too. If not, the website replaces offline edits that nobody saw.
- If you add `last_event_id` to an aggregate that already exists, raise its
  `SNAPSHOT_REVISION`.
- If one command makes several events, put the item's `event_id` on the **last** one and derive
  the others from it, for example `Uuid::new_v5(&item.event_id, b"1")` (feature `v5` of `uuid`).

## 4. Handle the answer

| Result | Meaning | The device |
|---|---|---|
| `accepted` | Saved now | updates its copy and removes the row |
| `duplicate` | An earlier send saved it: same id, content and user | the same |
| `rejected` | It can never be saved as it is | keeps the row and shows the reason |
| no result | The server failed on this note | keeps the row, sends other notes, tries again later |

Write all results of an answer in one transaction, in order. For `accepted` and `duplicate`
run both statements. The first one leaves the copy alone if a newer one was downloaded.

```sql
-- accepted or duplicate
INSERT INTO server_notes (user_id, note_id, text, last_event_id)
SELECT user_id, note_id, text, event_id FROM offline_queue WHERE event_id = ?1
ON CONFLICT (user_id, note_id) DO UPDATE
SET text = excluded.text, last_event_id = excluded.last_event_id
WHERE last_event_id = (SELECT seen_event_id FROM offline_queue WHERE event_id = ?1);
DELETE FROM offline_queue WHERE event_id = ?1;
```

```sql
-- rejected
UPDATE offline_queue SET state = 'rejected', reason = ?2 WHERE event_id = ?1;
```

If the whole request fails, **keep the rows and their `event_id`s**, as the sender above does. An
item that never gets a result is a server fault: watch for the `item not answered` log line.

One limit remains: if an item makes the server answer the **whole request** with 5xx, 408 or 429, or
not answer at all, the sender repeats the same batch and later items wait until the server is fixed.

A download replaces the note's row in `server_notes`. After `PublishFailed` the read model can
miss an accepted edit, so the download brings back an older text. Nothing is lost: an edit made on
that text is `rejected`, and the user decides (section 5). On the server, bring the read model up to
date with `projection_engine.sync_all()`, then let the app download again.

## 5. When two devices disagree

A tablet and a phone change the same note offline. The tablet sends first and is accepted. The
phone's edit is `rejected`, and the phone holds its later edits of that note.

Download the note, show the server's text and all queued texts, and let the user or your app's
rule decide: take one text, merge them if they touch different fields, or keep the phone's text
as a new note.

In one transaction, remove the note's queued rows, then save the chosen text (if any) as a new
item: a new `event_id`, and the `last_event_id` of the server text that was shown.

```sql
-- the user decided
DELETE FROM offline_queue WHERE user_id = ?1 AND note_id = ?2;
```

Do this only for a note with a rejected row. A row that is only waiting may already be saved on
the server.

## 6. Wrong device clocks

A device clock can be wrong by years. Never use it to order edits or to choose a winner: use
`device_seq` on the device and the order of saving on the server. The time of the server's event
is when the server saved it. For the time of the work, `written_at_device_ms - clock_offset_ms`
(`clock_offset_ms` is `device_now_ms` minus the server's clock) is an estimate. It is wrong if
the clock was changed in between.

## Decisions for your app

- **How to resolve conflicts.** Arc does not decide this.
- How to correct a local Arc event whose item was rejected. Events are never deleted, so save a
  new one.
- What to tell a user who signs out with unsent work, and how long to keep it.
- How to protect the queue on the device. It can hold personal data.
- How long the server accepts items written by old versions of the app.

## Test your app

- [ ] Kill the app during a send, and stop the server in the middle of a batch.
- [ ] Make the server fail on one note, and answer 200 with an HTML page.
- [ ] Lose an answer, download, edit again, and change the same note on a second device.
- [ ] Sign out with unsent work and sign in as another user.

The tested file runs this page's Rust and SQL together with random faults. Arc's tests do not run
the Kotlin.
