//! # Forgettable payloads
//!
//! An aggregate can keep chosen payload fields out of its events, in rows of their own that can
//! be deleted. The event holds a marker in the place of each field and one salted hash over all of
//! them. Erasing a person ([`EventStore::erase_subject`]) deletes the rows; the events, and their
//! signatures, stay as they are. Opt-in: see [`Aggregate::forgettable`], ADR 0008 and
//! `docs/forgettable-payloads.md`.
//!
//! ## What an event holds
//!
//! ```json
//! {
//!   "plan": "basic",
//!   "name": { "$arc_personal": "stored" },
//!   "$arc_personal": { "v": 1, "hash": "<hex>" }
//! }
//! ```
//!
//! `hash` is the SHA-256 of a format name, the salt, the person's id and the exact stored text of
//! the fields. The salt is stored with the fields and deleted with them, so the hash that stays
//! behind cannot be used to try out values.
//!
//! No error, log line or `Debug` output of this module contains a personal value or a person's id.

use crate::aggregate::Aggregate;
use crate::event::Event;
use crate::event_store::{EventStore, EventStoreError, EventStoreResult};
use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fmt;
use uuid::Uuid;

/// The key of every marker, and of the hash at the top of a payload.
pub const PERSONAL_KEY: &str = "$arc_personal";

/// The setting that turns the feature on in `arc-stack`, named by the errors.
pub const FORGETTABLE_PAYLOADS_ENV: &str = "ARC_FORGETTABLE_PAYLOADS";

const FORMAT: u64 = 1;
const HASH_DOMAIN: &[u8] = b"arc.personal.v1\0";

const STORED: &str = "stored";
const ERASED: &str = "erased";
const MISSING: &str = "missing";

/// How many events one lookup asks for.
const LOOKUP_CHUNK: usize = 1000;

fn marker(state: &str) -> Value {
    serde_json::json!({ PERSONAL_KEY: state })
}

/// The state of a marker, or `None` for any other value.
fn marker_state(value: &Value) -> Option<&str> {
    let object = value.as_object().filter(|object| object.len() == 1)?;
    object.get(PERSONAL_KEY)?.as_str()
}

/// Whether `value` holds [`PERSONAL_KEY`] at any depth.
fn has_reserved_key(value: &Value) -> bool {
    match value {
        Value::Object(object) => {
            object.contains_key(PERSONAL_KEY) || object.values().any(has_reserved_key)
        }
        Value::Array(items) => items.iter().any(has_reserved_key),
        _ => false,
    }
}

/// The hash in the payload of an event with forgettable fields; `None` for every other event.
fn stored_hash(payload: &Value) -> Option<(u64, &str)> {
    let envelope = payload.as_object()?.get(PERSONAL_KEY)?;
    Some((
        envelope.get("v")?.as_u64()?,
        envelope.get("hash")?.as_str()?,
    ))
}

// ------------------------------------------------------------------- choosing

/// Which fields of an event are forgettable, and which person they belong to.
#[derive(Clone, PartialEq, Eq)]
pub struct Forgettable {
    subject_id: String,
    fields: Vec<String>,
}

impl Forgettable {
    /// `subject_id` is the person: the id that [`EventStore::erase_subject`] is called with later.
    /// It is stored next to the values and deleted with them. `fields` are top-level keys of the
    /// payload. Every one of them must be in it, so that a misspelled name is refused and not
    /// saved in plain text; for a value that is not there, put `null` in the payload.
    pub fn new<F: Into<String>>(
        subject_id: impl Into<String>,
        fields: impl IntoIterator<Item = F>,
    ) -> Self {
        Self {
            subject_id: subject_id.into(),
            fields: fields.into_iter().map(Into::into).collect(),
        }
    }
}

/// Without the person's id.
impl fmt::Debug for Forgettable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Forgettable")
            .field("fields", &self.fields)
            .finish_non_exhaustive()
    }
}

/// One event's personal fields, as a store keeps them.
#[derive(Clone, PartialEq, Eq)]
pub struct PersonalRecord {
    pub event_id: Uuid,
    /// The person.
    pub subject_id: String,
    /// A JSON object with the fields. The hash covers this exact text: store it unchanged.
    pub fields: String,
    /// Hex of 32 bytes, 244 bits of them random.
    pub salt: String,
}

impl PersonalRecord {
    /// The hash that the event holds for these fields.
    #[must_use]
    pub fn hash(&self) -> String {
        personal_hash(&self.salt, &self.subject_id, &self.fields)
    }
}

/// Only the event's id.
impl fmt::Debug for PersonalRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PersonalRecord")
            .field("event_id", &self.event_id)
            .finish_non_exhaustive()
    }
}

fn personal_hash(salt: &str, subject_id: &str, fields: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(HASH_DOMAIN);
    // With their lengths, so that no two different inputs give the same bytes.
    for part in [salt, subject_id, fields] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hex(&hash.finalize())
}

fn hex(bytes: &[u8]) -> String {
    use fmt::Write as _;
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

fn new_salt() -> String {
    // Version 4 UUIDs come from the operating system's random source.
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    hex(&[a.into_bytes(), b.into_bytes()].concat())
}

fn refused(event: &Event, reason: impl fmt::Display) -> EventStoreError {
    EventStoreError::other(format!(
        "forgettable fields of event type '{}': {reason}; nothing was saved",
        event.event_type
    ))
}

/// Take the forgettable fields that `A` chose out of `events`. Returns the events as they must be
/// stored, and the rows to store with them in the same [`AppendRequest`].
///
/// The command bus does this for every command. Call it yourself only in code that appends events
/// without a bus, such as an importer: a direct [`EventStore::append`] stores a payload as it is.
///
/// # Errors
///
/// When a chosen field is not in the payload or holds a marker, when the person's id is blank, or
/// when a payload already uses the key `$arc_personal`.
///
/// [`AppendRequest`]: crate::event_store::AppendRequest
pub fn split<A: Aggregate>(
    mut events: Vec<Event>,
) -> EventStoreResult<(Vec<Event>, Vec<PersonalRecord>)> {
    let mut records = Vec::new();
    for event in &mut events {
        let chosen = A::forgettable(event);
        records.extend(split_event(event, chosen)?);
    }
    Ok((events, records))
}

/// [`split`] for the command bus. An aggregate that chooses nothing, on a store without the
/// feature, is left alone.
pub(crate) fn split_for<A: Aggregate>(
    store: &dyn EventStore,
    events: Vec<Event>,
) -> EventStoreResult<(Vec<Event>, Vec<PersonalRecord>)> {
    if store.supports_personal_data() {
        return split::<A>(events);
    }
    match events.iter().find(|event| A::forgettable(event).is_some()) {
        None => Ok((events, Vec::new())),
        Some(event) => Err(refused(
            event,
            format_args!(
                "the event store does not keep them apart. Set {FORGETTABLE_PAYLOADS_ENV}=true, or \
                 turn it on in the code that creates the store; arc-laravel's cannot do it (see \
                 docs/forgettable-payloads.md)"
            ),
        )),
    }
}

fn split_event(
    event: &mut Event,
    chosen: Option<Forgettable>,
) -> EventStoreResult<Option<PersonalRecord>> {
    if has_reserved_key(&event.payload) {
        return Err(refused(
            event,
            format_args!(
                "the payload uses the key '{PERSONAL_KEY}', which is Arc's. An aggregate's state \
                 holds a marker and not the value: take the value from the command"
            ),
        ));
    }
    let Some(Forgettable { subject_id, fields }) = chosen else {
        return Ok(None);
    };
    if subject_id.trim().is_empty() {
        return Err(refused(event, "the person's id is blank"));
    }
    if fields.is_empty() {
        return Err(refused(event, "no field is named"));
    }
    let mut taken = Map::new();
    for name in &fields {
        let Some(value) = event.payload.get_mut(name) else {
            return Err(refused(
                event,
                format_args!(
                    "the payload has no top-level field '{name}'. Correct the name, or put null in \
                     the payload when there is no value"
                ),
            ));
        };
        // Named twice, it is a marker already.
        if !taken.contains_key(name) {
            taken.insert(name.clone(), std::mem::replace(value, marker(STORED)));
        }
    }
    let record = PersonalRecord {
        event_id: event.event_id,
        subject_id,
        fields: Value::Object(taken).to_string(),
        salt: new_salt(),
    };
    event.payload[PERSONAL_KEY] = serde_json::json!({ "v": FORMAT, "hash": record.hash() });
    Ok(Some(record))
}

/// Helper for store implementations: every record belongs to an event of the same append, whose
/// hash it matches, and no event has two.
pub fn validate_records(events: &[Event], records: &[PersonalRecord]) -> EventStoreResult<()> {
    let mut seen = HashSet::new();
    for record in records {
        let event = events.iter().find(|e| e.event_id == record.event_id);
        let matches = event
            .and_then(|event| stored_hash(&event.payload))
            .is_some_and(|(version, hash)| version == FORMAT && hash == record.hash());
        if !matches || !seen.insert(record.event_id) {
            return Err(EventStoreError::other(format!(
                "the personal fields given for event {} do not belong to it; nothing was saved",
                record.event_id
            )));
        }
    }
    Ok(())
}

/// Helper for store implementations: the error for personal fields given to a store that does not
/// have the feature on.
#[must_use]
pub fn not_enabled() -> EventStoreError {
    EventStoreError::other(format!(
        "this event store does not keep personal fields; set {FORGETTABLE_PAYLOADS_ENV}=true (see \
         docs/forgettable-payloads.md). Nothing was saved"
    ))
}

// -------------------------------------------------------------------- reading

/// What a store has for one event ([`EventStore::personal_data`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersonalLookup {
    /// The fields are there.
    Stored(PersonalRecord),
    /// The person was erased. Also when a row exists beside the record of the erasure (a partly
    /// restored backup, for example): what was erased is never shown again.
    Erased,
    /// Neither the fields nor an erasure: the row was lost.
    Missing,
}

/// How many events lost their personal fields ([`EventStore::erase_subject`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErasureReport {
    /// `0` when nothing was stored for the person any more.
    pub events: u64,
}

/// Put the values of forgettable fields into `events`, for a handler or an export. The projection
/// engine does this for projectors.
///
/// Such an event then looks as its aggregate wrote it. A field whose value is gone holds the marker
/// `{"$arc_personal": "erased"}`, or `"missing"` when the row was lost without an erasure, which is
/// logged as an error. [`Personal`] reads all three. Events without forgettable fields do not
/// change and cost no lookup.
///
/// The filled events hold personal data: do not store, publish or log them.
///
/// # Errors
///
/// [`EventStoreError::PersonalDataMismatch`] when a stored value was changed, and database errors.
pub async fn load(store: &dyn EventStore, events: &mut [Event]) -> EventStoreResult<()> {
    fill(store, events.iter_mut()).await.map(drop)
}

/// The events that [`fill`] put values into, with the names of the fields.
#[derive(Default)]
pub(crate) struct Filled(HashMap<Uuid, Vec<String>>);

pub(crate) async fn fill<'a>(
    store: &dyn EventStore,
    events: impl Iterator<Item = &'a mut Event>,
) -> EventStoreResult<Filled> {
    let mut personal = Vec::new();
    for event in events {
        match stored_hash(&event.payload) {
            None => {}
            Some((FORMAT, _)) => personal.push(event),
            Some((version, _)) => {
                return Err(EventStoreError::other(format!(
                    "event {} has personal fields in format {version}, which this version of Arc \
                     cannot read",
                    event.event_id
                )))
            }
        }
    }
    let mut filled = Filled::default();
    for chunk in personal.chunks_mut(LOOKUP_CHUNK) {
        let ids: Vec<Uuid> = chunk.iter().map(|event| event.event_id).collect();
        for (event, lookup) in chunk.iter_mut().zip(look_up(store, &ids).await?) {
            if let Some(fields) = fill_event(event, lookup)? {
                filled.0.insert(event.event_id, fields);
            }
        }
    }
    Ok(filled)
}

async fn look_up(store: &dyn EventStore, ids: &[Uuid]) -> EventStoreResult<Vec<PersonalLookup>> {
    let found = store.personal_data(ids).await?;
    if found.len() != ids.len() {
        return Err(EventStoreError::other(
            "the event store did not answer for every event it was asked for personal fields of",
        ));
    }
    Ok(found)
}

/// Returns the names of the fields that got a value.
fn fill_event(event: &mut Event, lookup: PersonalLookup) -> EventStoreResult<Option<Vec<String>>> {
    let mismatch = EventStoreError::PersonalDataMismatch {
        event_id: event.event_id,
    };
    let (state, mut values) = match lookup {
        PersonalLookup::Stored(record) => {
            let hash = stored_hash(&event.payload).map(|(_, hash)| hash);
            if hash != Some(record.hash().as_str()) {
                return Err(mismatch);
            }
            match serde_json::from_str(&record.fields) {
                Ok(Value::Object(values)) => (STORED, values),
                _ => return Err(mismatch),
            }
        }
        PersonalLookup::Erased => (ERASED, Map::new()),
        PersonalLookup::Missing => {
            tracing::error!(
                event_id = %event.event_id,
                "the personal fields of an event are missing, and no erasure is recorded for it"
            );
            (MISSING, Map::new())
        }
    };
    let Some(payload) = event.payload.as_object_mut() else {
        return Ok(None);
    };
    payload.remove(PERSONAL_KEY);
    let mut names = Vec::new();
    for (name, value) in payload.iter_mut() {
        if marker_state(value) != Some(STORED) {
            continue;
        }
        *value = if state == STORED {
            names.push(name.clone());
            values
                .remove(name)
                .ok_or(EventStoreError::PersonalDataMismatch {
                    event_id: event.event_id,
                })?
        } else {
            marker(state)
        };
    }
    Ok((state == STORED).then_some(names))
}

impl Filled {
    /// Whether a person whose values these events hold was erased since they were filled in.
    pub(crate) async fn is_outdated(&self, store: &dyn EventStore) -> EventStoreResult<bool> {
        let ids: Vec<Uuid> = self.0.keys().copied().collect();
        for chunk in ids.chunks(LOOKUP_CHUNK) {
            let found = look_up(store, chunk).await?;
            if found.contains(&PersonalLookup::Erased) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// `message`, or a text in its place when it repeats a personal value of one of `events`. An
    /// error of a projector can: serde's `invalid type: string "..."` does.
    pub(crate) fn redact<'a>(
        &self,
        events: impl IntoIterator<Item = &'a Event>,
        message: String,
    ) -> String {
        if self.0.is_empty() {
            return message;
        }
        let text = message.to_lowercase();
        let repeats = events.into_iter().any(|event| {
            self.0.get(&event.event_id).is_some_and(|fields| {
                fields
                    .iter()
                    .filter_map(|name| event.payload.get(name))
                    .any(|value| is_repeated(value, &text))
            })
        });
        if repeats {
            "(the message is left out: it repeats a personal field of the event)".to_string()
        } else {
            message
        }
    }
}

/// Whether the lower-case `text` has `value`, or a word of it.
fn is_repeated(value: &Value, text: &str) -> bool {
    match value {
        Value::Null | Value::Bool(_) => false,
        Value::Number(number) => text.contains(&number.to_string()),
        Value::String(value) => {
            let value = value.trim().to_lowercase();
            // As `Debug` and JSON write it, too.
            let escaped = value.escape_debug().to_string();
            let whole = !value.is_empty() && (text.contains(&value) || text.contains(&escaped));
            whole
                || value
                    .split(|c: char| !c.is_alphanumeric())
                    .any(|word| word.chars().count() > 2 && text.contains(word))
        }
        Value::Array(items) => items.iter().any(|item| is_repeated(item, text)),
        Value::Object(object) => object.values().any(|item| is_repeated(item, text)),
    }
}

// ------------------------------------------------------------- resent requests

/// How the payload of a stored event compares with a request ([`compare_request`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestMatch {
    /// The stored event has the same content, personal fields included.
    Same,
    /// The content differs.
    Different,
    /// Everything that is left is the same, but the personal fields were erased or lost, so nobody
    /// can compare those.
    PersonalDataGone,
}

/// Compare the payload of a `stored` event with the payload that a request would have written, its
/// forgettable fields in plain text. For "Safe retries" in `docs/command-bus.md`: comparing with
/// `==` is always false for an event with forgettable fields.
///
/// # Errors
///
/// As [`load`].
pub async fn compare_request(
    store: &dyn EventStore,
    stored: &Event,
    request: &Value,
) -> EventStoreResult<RequestMatch> {
    let mut event = [stored.clone()];
    load(store, &mut event).await?;
    let [event] = event;
    if event.payload == *request {
        return Ok(RequestMatch::Same);
    }
    // Only markers that Arc wrote: in any other event they are the application's own content.
    if stored_hash(&stored.payload).is_none() {
        return Ok(RequestMatch::Different);
    }
    let mut request = request.clone();
    let mut gone = false;
    if let (Some(left), Some(request)) = (event.payload.as_object(), request.as_object_mut()) {
        for (name, value) in left {
            if matches!(marker_state(value), Some(ERASED | MISSING)) && request.contains_key(name) {
                request.insert(name.clone(), value.clone());
                gone = true;
            }
        }
    }
    Ok(if gone && event.payload == request {
        RequestMatch::PersonalDataGone
    } else {
        RequestMatch::Different
    })
}

// ------------------------------------------------------------- payload structs

/// A forgettable field in a payload struct or an aggregate's state. It reads a plain value and
/// every marker, so one struct works for new events, for erased ones and for events saved before
/// the field became forgettable.
///
/// It writes a value as plain JSON, and the other states as their marker. `Debug` never shows the
/// value.
///
/// ```rust
/// use arc_core::personal::Personal;
///
/// #[derive(serde::Deserialize)]
/// struct Registered {
///     plan: String,
///     name: Personal<String>,
/// }
///
/// let event: Registered = serde_json::from_str(
///     r#"{"plan": "basic", "name": {"$arc_personal": "erased"}}"#,
/// ).unwrap();
/// assert!(event.name.is_erased());
/// ```
#[derive(Clone, PartialEq, Eq, Default)]
pub enum Personal<T> {
    /// The value.
    Value(T),
    /// The value is kept apart. An aggregate always sees this; read models get the value.
    Stored,
    /// The person was erased.
    Erased,
    /// There is no value, and no erasure is recorded: it was lost, or never read.
    #[default]
    Missing,
}

impl<T> Personal<T> {
    /// The value, if it is here.
    pub fn value(self) -> Option<T> {
        match self {
            Self::Value(value) => Some(value),
            _ => None,
        }
    }

    /// A reference to the value, if it is here.
    pub fn as_value(&self) -> Option<&T> {
        match self {
            Self::Value(value) => Some(value),
            _ => None,
        }
    }

    /// Whether the person was erased.
    pub fn is_erased(&self) -> bool {
        matches!(self, Self::Erased)
    }
}

impl<T> From<T> for Personal<T> {
    fn from(value: T) -> Self {
        Self::Value(value)
    }
}

impl<T> fmt::Debug for Personal<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Value(_) => "Value(..)",
            Self::Stored => "Stored",
            Self::Erased => "Erased",
            Self::Missing => "Missing",
        })
    }
}

impl<T: Serialize> Serialize for Personal<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let state = match self {
            Self::Value(value) => return value.serialize(serializer),
            Self::Stored => STORED,
            Self::Erased => ERASED,
            Self::Missing => MISSING,
        };
        marker(state).serialize(serializer)
    }
}

impl<'de, T: DeserializeOwned> Deserialize<'de> for Personal<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        match marker_state(&value) {
            Some(STORED) => return Ok(Self::Stored),
            Some(ERASED) => return Ok(Self::Erased),
            Some(MISSING) => return Ok(Self::Missing),
            _ => {}
        }
        // serde's own message would repeat the value.
        serde_json::from_value(value)
            .map(Self::Value)
            .map_err(|_| D::Error::custom("a personal field does not have the expected type"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::NewEvent;
    use crate::event_store::VersionCheck;
    use serde_json::json;

    fn event(payload: Value) -> Event {
        Event::new(NewEvent {
            aggregate_type: "T",
            aggregate_id: "t",
            sequence: 1,
            event_type: "E",
            payload,
        })
    }

    /// Stored events depend on this format: a change needs a new `v`.
    #[test]
    fn the_hash_format_is_pinned() {
        let salt = "00".repeat(32);
        // printf 'arc.personal.v1\0' + for each part: 8-byte big-endian length, bytes | sha256sum
        assert_eq!(
            personal_hash(&salt, "p1", r#"{"name":"Ada"}"#),
            "2cd2fc595cfc20f6bd35f8b9b56fcd7833415e946dcecf85d4692fe5d5f9a157"
        );
        // A part cannot lend a byte to the next one.
        assert_ne!(personal_hash("a", "bc", ""), personal_hash("ab", "c", ""));
        assert_ne!(new_salt(), new_salt());
        assert_eq!(new_salt().len(), 64);
    }

    #[test]
    fn a_projector_error_does_not_repeat_a_value() {
        let event = event(json!({
            "plan": "basic", "name": "Ada O\"Neil", "born": { "year": 1815 }, "empty": ""
        }));
        let fields = vec!["name".into(), "born".into(), "empty".into()];
        let filled = Filled(HashMap::from([(event.event_id, fields)]));
        let kept = |message: &str| filled.redact([&event], message.to_string()) == message;
        assert!(kept("unknown plan basic"));
        assert!(kept("no such table: customers"));
        for message in [
            r#"invalid type: string "Ada O\"Neil", expected u64"#,
            "duplicate key ADA",
            "no customer neil",
            "year 1815 is out of range",
        ] {
            assert!(!kept(message), "{message}");
        }
        assert_eq!(Filled::default().redact([&event], "Ada".into()), "Ada");
    }

    #[test]
    fn personal_reads_values_and_markers() {
        let read = |value: Value| serde_json::from_value::<Personal<Option<String>>>(value);
        assert_eq!(
            read(json!("Ada")).unwrap().value(),
            Some(Some("Ada".into()))
        );
        assert_eq!(read(json!(null)).unwrap(), Personal::Value(None));
        for (state, expected) in [
            (STORED, Personal::Stored),
            (ERASED, Personal::Erased),
            (MISSING, Personal::Missing),
        ] {
            let found = read(marker(state)).unwrap();
            assert_eq!(found, expected);
            assert_eq!(serde_json::to_value(&found).unwrap(), marker(state));
        }
        let error = read(json!(["Ada"])).unwrap_err().to_string();
        assert!(!error.contains("Ada"), "{error}");
        assert_eq!(format!("{:?}", Personal::Value("Ada")), "Value(..)");
        let chosen = Forgettable::new("person-9", ["name"]);
        assert!(!format!("{chosen:?}").contains("person-9"));
    }

    #[tokio::test]
    async fn a_store_without_support_says_so() {
        struct Custom;
        #[async_trait::async_trait]
        impl EventStore for Custom {
            async fn append(
                &self,
                _: &str,
                _: VersionCheck,
                _: Vec<Event>,
            ) -> EventStoreResult<()> {
                Ok(())
            }
            async fn load_from(&self, _: &str, _: i64) -> EventStoreResult<Vec<Event>> {
                Ok(Vec::new())
            }
            async fn get_version(&self, _: &str) -> EventStoreResult<i64> {
                Ok(0)
            }
            async fn load(&self, _: &str) -> EventStoreResult<Vec<Event>> {
                Ok(Vec::new())
            }
            async fn stream_all(&self, _: i64) -> EventStoreResult<Vec<Event>> {
                Ok(Vec::new())
            }
        }
        assert!(!Custom.supports_personal_data());
        assert!(matches!(
            Custom.erase_subject("p").await,
            Err(EventStoreError::Unsupported)
        ));
        // Without forgettable fields nothing is looked up.
        let mut events = [event(json!({ "a": 1 }))];
        load(&Custom, &mut events).await.unwrap();
        events[0].payload = json!({ PERSONAL_KEY: { "v": 1, "hash": "00" }, "a": marker(STORED) });
        assert!(load(&Custom, &mut events).await.is_err());
        // A later format is refused, not shown as something else.
        events[0].payload[PERSONAL_KEY]["v"] = json!(2);
        let error = load(&Custom, &mut events).await.unwrap_err().to_string();
        assert!(error.contains("format 2"), "{error}");
    }
}
