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
use crate::event_store::{
    AppendRequest, BatchAppendError, EventStore, EventStoreError, EventStoreResult, ProjectionRead,
    TransactionScope, VersionCheck,
};
use crate::snapshot::Snapshot;
use async_trait::async_trait;
use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Mutex, PoisonError};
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

/// What the key [`PERSONAL_KEY`] at the top of a payload is.
#[derive(Debug, PartialEq, Eq)]
enum Envelope<'a> {
    /// Not Arc's: there is none, or an application without the feature uses the key for itself.
    None,
    /// Arc's: the format and the hash.
    Hash(u64, &'a str),
    /// The payload has markers, but the hash cannot be read: somebody changed the event.
    Unreadable,
}

fn envelope(payload: &Value) -> Envelope<'_> {
    let Some(object) = payload.as_object() else {
        return Envelope::None;
    };
    let Some(envelope) = object.get(PERSONAL_KEY) else {
        return Envelope::None;
    };
    let version = envelope.get("v").and_then(Value::as_u64);
    let hash = envelope.get("hash").and_then(Value::as_str);
    let is_hash = |hash: &str| hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit());
    let has_markers = || {
        object
            .values()
            .any(|value| marker_state(value) == Some(STORED))
    };
    match version.zip(hash) {
        Some((version, hash)) if is_hash(hash) || has_markers() => Envelope::Hash(version, hash),
        None if has_markers() => Envelope::Unreadable,
        _ => Envelope::None,
    }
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
///
/// More fields may be added: build it with [`PersonalRecord::new`], and destructure it with `..`.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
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
    /// The record of `event_id`: the person, the JSON object of the fields and the salt, as stored.
    #[must_use]
    pub fn new(
        event_id: Uuid,
        subject_id: impl Into<String>,
        fields: impl Into<String>,
        salt: impl Into<String>,
    ) -> Self {
        Self {
            event_id,
            subject_id: subject_id.into(),
            fields: fields.into(),
            salt: salt.into(),
        }
    }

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
    // Readers would take it for an event with personal fields, and fail for want of them.
    if let Some(event) = events
        .iter()
        .find(|event| envelope(&event.payload) != Envelope::None)
    {
        return Err(refused(
            event,
            format_args!("the payload uses the key '{PERSONAL_KEY}' as Arc does"),
        ));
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
    let record = PersonalRecord::new(
        event.event_id,
        subject_id,
        Value::Object(taken).to_string(),
        new_salt(),
    );
    event.payload[PERSONAL_KEY] = serde_json::json!({ "v": FORMAT, "hash": record.hash() });
    Ok(Some(record))
}

/// Helper for store implementations: every record belongs to an event of the same append, whose
/// hash it matches, and no event has two.
pub fn validate_records(events: &[Event], records: &[PersonalRecord]) -> EventStoreResult<()> {
    let mut seen = HashSet::new();
    for record in records {
        let event = events.iter().find(|e| e.event_id == record.event_id);
        let hash = record.hash();
        let matches =
            event.is_some_and(|event| envelope(&event.payload) == Envelope::Hash(FORMAT, &hash));
        if !matches || !seen.insert(record.event_id) {
            return Err(EventStoreError::other(format!(
                "the personal fields given for event {} do not belong to it; nothing was saved",
                record.event_id
            )));
        }
    }
    Ok(())
}

/// Helper for store implementations: refuses a blank id in [`EventStore::erase_subject`]. No event is
/// saved with one, so "nothing was stored for this person" would hide a mistake of the caller.
pub fn validate_subject(subject_id: &str) -> EventStoreResult<()> {
    if subject_id.trim().is_empty() {
        return Err(EventStoreError::other(
            "the id of the person to erase is blank; nothing was erased",
        ));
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
///
/// More cases may be added: match it with a `_` arm.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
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
///
/// More fields may be added: build it with [`ErasureReport::new`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ErasureReport {
    /// `0` when nothing is stored for this id: the person was erased before, or the id is wrong.
    pub events: u64,
}

impl ErasureReport {
    /// `events` events lost their personal fields.
    #[must_use]
    pub fn new(events: u64) -> Self {
        Self { events }
    }
}

/// Put the values of forgettable fields into `events`, for a handler or an export. The projection
/// engine does this for projectors.
///
/// Such an event then looks as its aggregate wrote it. A field whose value is gone holds the marker
/// `{"$arc_personal": "erased"}`, or `"missing"` when the row was lost without an erasure, which is
/// logged as an error. [`Personal`] reads all three. Events without forgettable fields do not
/// change and cost no lookup.
///
/// Calling it again on the same events does nothing, so it is safe on events that a projector loaded,
/// which have their values already.
///
/// The filled events hold personal data: do not store, publish or log them.
///
/// # Errors
///
/// [`EventStoreError::PersonalDataMismatch`] when a stored value was changed, an error when the hash
/// in the event cannot be read, and database errors.
pub async fn load(store: &dyn EventStore, events: &mut [Event]) -> EventStoreResult<()> {
    fill(store, events.iter_mut()).await.map(drop)
}

/// The events with forgettable fields that [`fill`] has seen, with the names of the fields that got
/// a value. No names: the values are gone.
#[derive(Default)]
pub(crate) struct Filled(HashMap<Uuid, Vec<String>>);

pub(crate) async fn fill<'a>(
    store: &dyn EventStore,
    events: impl Iterator<Item = &'a mut Event>,
) -> EventStoreResult<Filled> {
    let mut personal = Vec::new();
    for event in events {
        match envelope(&event.payload) {
            Envelope::None => {}
            Envelope::Hash(FORMAT, _) => personal.push(event),
            Envelope::Unreadable => {
                return Err(EventStoreError::other(format!(
                    "event {} has personal fields, but its '{PERSONAL_KEY}' cannot be read: the \
                     event was changed",
                    event.event_id
                )))
            }
            Envelope::Hash(version, _) => {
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
            filled.0.insert(event.event_id, fill_event(event, lookup)?);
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
fn fill_event(event: &mut Event, lookup: PersonalLookup) -> EventStoreResult<Vec<String>> {
    let mismatch = EventStoreError::PersonalDataMismatch {
        event_id: event.event_id,
    };
    let (state, mut values) = match lookup {
        PersonalLookup::Stored(record) => {
            if envelope(&event.payload) != Envelope::Hash(FORMAT, &record.hash()) {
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
        return Ok(Vec::new());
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
    // A marker was replaced in the event.
    if !values.is_empty() {
        return Err(mismatch);
    }
    Ok(names)
}

impl Filled {
    /// Whether a person whose values these events hold was erased since they were filled in.
    pub(crate) async fn is_outdated(&self, store: &dyn EventStore) -> EventStoreResult<bool> {
        let with_values = self.0.iter().filter(|(_, fields)| !fields.is_empty());
        let ids: Vec<Uuid> = with_values.map(|(id, _)| *id).collect();
        for chunk in ids.chunks(LOOKUP_CHUNK) {
            let found = look_up(store, chunk).await?;
            if found.contains(&PersonalLookup::Erased) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether no event had forgettable fields.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// `message`, or a text in its place when it repeats a personal value of one of `events`. An
    /// error of a projector can: serde's `invalid type: string "..."` does. So can the database's,
    /// when it refuses a row.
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

    /// [`redact`](Self::redact) for the error of a projector that was given `events`. When the value
    /// of one of them is gone, it adds which, because a plain type cannot read the marker, and
    /// serde's message names neither the event nor the field.
    pub(crate) fn explain<'a>(
        &self,
        events: impl IntoIterator<Item = &'a Event> + Clone,
        message: String,
    ) -> String {
        let gone = || {
            events.clone().into_iter().filter_map(|event| {
                let known = self.0.get(&event.event_id)?;
                known.is_empty().then(|| gone_fields(event))?
            })
        };
        // The one that the message is about, if it says so.
        let hint = gone()
            .find(|(id, _)| message.contains(id))
            .or_else(|| gone().next());
        let message = self.redact(events, message);
        match hint {
            Some((_, hint)) => format!("{message} ({hint})"),
            None => message,
        }
    }
}

/// The id of an event whose personal values are gone, and what to do about it.
fn gone_fields(event: &Event) -> Option<(String, String)> {
    let gone: Vec<String> = event
        .payload
        .as_object()?
        .iter()
        .filter_map(|(name, value)| match marker_state(value)? {
            state @ (ERASED | MISSING) => Some(format!("'{name}' is {state}")),
            _ => None,
        })
        .collect();
    let id = event.event_id.to_string();
    let hint = format!(
        "in event {} {id}, {}: if that is the cause, read the field as \
         arc_core::personal::Personal<T>, not as a plain type",
        event.event_type,
        gone.join(" and ")
    );
    (!gone.is_empty()).then_some((id, hint))
}

/// The event store as a projector gets it: the events that it loads have the values of their
/// forgettable fields, as the delivered event has. It remembers them for error messages.
///
/// It forwards every method of [`EventStore`]: one that is left out would silently get the trait's
/// default.
pub(crate) struct FilledStore<'a> {
    store: &'a dyn EventStore,
    /// The events with forgettable fields that were given to the projector.
    given: Mutex<(Filled, Vec<Event>)>,
}

impl<'a> FilledStore<'a> {
    pub(crate) fn new(store: &'a dyn EventStore) -> Self {
        Self {
            store,
            given: Mutex::default(),
        }
    }

    pub(crate) async fn fill(&self, events: &mut [Event]) -> EventStoreResult<()> {
        let filled = fill(self.store, events.iter_mut()).await?;
        if filled.is_empty() {
            return Ok(());
        }
        let mut given = self.given();
        let (known, copies) = &mut *given;
        for event in events {
            // The first answer stays: when the person is erased between two reads, it is the one
            // with the values.
            if known.0.contains_key(&event.event_id) {
                continue;
            }
            if let Some(fields) = filled.0.get(&event.event_id) {
                known.0.insert(event.event_id, fields.clone());
                copies.push(event.clone());
            }
        }
        Ok(())
    }

    async fn filled(&self, mut events: Vec<Event>) -> EventStoreResult<Vec<Event>> {
        self.fill(&mut events).await?;
        Ok(events)
    }

    fn given(&self) -> std::sync::MutexGuard<'_, (Filled, Vec<Event>)> {
        self.given.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// [`Filled::redact`] with everything that the projector was given.
    pub(crate) fn redact(&self, message: String) -> String {
        let (filled, events) = &*self.given();
        filled.redact(events, message)
    }

    /// [`Filled::explain`] with everything that the projector was given.
    pub(crate) fn explain(&self, message: String) -> String {
        let (filled, events) = &*self.given();
        filled.explain(events, message)
    }
}

#[async_trait]
impl EventStore for FilledStore<'_> {
    async fn load(&self, aggregate_id: &str) -> EventStoreResult<Vec<Event>> {
        self.filled(self.store.load(aggregate_id).await?).await
    }
    async fn load_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<Vec<Event>> {
        let events = self.store.load_stream(aggregate_type, aggregate_id).await?;
        self.filled(events).await
    }
    async fn load_event(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        sequence: i64,
    ) -> EventStoreResult<Option<Event>> {
        let event = self
            .store
            .load_event(aggregate_type, aggregate_id, sequence)
            .await?;
        Ok(self.filled(event.into_iter().collect()).await?.pop())
    }
    async fn load_from(
        &self,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> EventStoreResult<Vec<Event>> {
        let events = self.store.load_from(aggregate_id, from_sequence).await?;
        self.filled(events).await
    }
    async fn load_stream_from(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> EventStoreResult<Vec<Event>> {
        let events = self
            .store
            .load_stream_from(aggregate_type, aggregate_id, from_sequence)
            .await?;
        self.filled(events).await
    }
    async fn stream_all(&self, from_position: i64) -> EventStoreResult<Vec<Event>> {
        self.filled(self.store.stream_all(from_position).await?)
            .await
    }
    async fn stream_for_projection(
        &self,
        event_types: &[String],
        read: ProjectionRead<'_>,
    ) -> EventStoreResult<Vec<Event>> {
        let events = self.store.stream_for_projection(event_types, read).await?;
        self.filled(events).await
    }

    // Everything else as it is. Events to publish keep their markers.
    async fn pending_publications(
        &self,
        aggregate_type: &str,
        limit: usize,
    ) -> EventStoreResult<Vec<Event>> {
        self.store.pending_publications(aggregate_type, limit).await
    }
    fn supports_durable_publication(&self) -> bool {
        self.store.supports_durable_publication()
    }
    fn retry_allowed(&self) -> bool {
        self.store.retry_allowed()
    }
    async fn append_to_with_publication(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.store
            .append_to_with_publication(aggregate_type, aggregate_id, version_check, events)
            .await
    }
    async fn flush_publications(&self) -> EventStoreResult<()> {
        self.store.flush_publications().await
    }
    async fn acknowledge_publication(&self, event_id: Uuid) -> EventStoreResult<()> {
        self.store.acknowledge_publication(event_id).await
    }
    async fn acknowledge_publications(&self, event_ids: &[Uuid]) -> EventStoreResult<()> {
        self.store.acknowledge_publications(event_ids).await
    }
    async fn append_request(&self, request: AppendRequest<'_>) -> EventStoreResult<()> {
        self.store.append_request(request).await
    }
    async fn append_batch(&self, requests: Vec<AppendRequest<'_>>) -> Result<(), BatchAppendError> {
        self.store.append_batch(requests).await
    }
    async fn transaction_scope(&self) -> EventStoreResult<Option<TransactionScope>> {
        self.store.transaction_scope().await
    }
    fn supports_personal_data(&self) -> bool {
        self.store.supports_personal_data()
    }
    async fn personal_data(&self, event_ids: &[Uuid]) -> EventStoreResult<Vec<PersonalLookup>> {
        self.store.personal_data(event_ids).await
    }
    async fn erase_subject(&self, subject_id: &str) -> EventStoreResult<ErasureReport> {
        self.store.erase_subject(subject_id).await
    }
    async fn append(
        &self,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.store.append(aggregate_id, version_check, events).await
    }
    async fn append_to(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> EventStoreResult<()> {
        self.store
            .append_to(aggregate_type, aggregate_id, version_check, events)
            .await
    }
    async fn get_version(&self, aggregate_id: &str) -> EventStoreResult<i64> {
        self.store.get_version(aggregate_id).await
    }
    async fn get_stream_version(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<i64> {
        self.store
            .get_stream_version(aggregate_type, aggregate_id)
            .await
    }
    async fn save_snapshot(&self, snapshot: &Snapshot) -> EventStoreResult<()> {
        self.store.save_snapshot(snapshot).await
    }
    async fn load_snapshot(&self, aggregate_id: &str) -> EventStoreResult<Option<Snapshot>> {
        self.store.load_snapshot(aggregate_id).await
    }
    async fn load_snapshot_for(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> EventStoreResult<Option<Snapshot>> {
        self.store
            .load_snapshot_for(aggregate_type, aggregate_id)
            .await
    }
}

/// Whether the lower-case `text` has `value`, or a word of it. The keys inside a chosen field are
/// personal too: `{"+4477001234": "home"}`.
fn is_repeated(value: &Value, text: &str) -> bool {
    match value {
        Value::Null | Value::Bool(_) => false,
        Value::Number(number) => text.contains(&number.to_string()),
        Value::String(value) => is_text_repeated(value, text),
        Value::Array(items) => items.iter().any(|item| is_repeated(item, text)),
        Value::Object(object) => object
            .iter()
            .any(|(key, item)| is_text_repeated(key, text) || is_repeated(item, text)),
    }
}

fn is_text_repeated(value: &str, text: &str) -> bool {
    let value = value.trim().to_lowercase();
    // As `Debug` and JSON write it, too.
    let escaped = value.escape_debug().to_string();
    let whole = !value.is_empty() && (text.contains(&value) || text.contains(&escaped));
    whole
        || value
            .split(|c: char| !c.is_alphanumeric())
            .any(|word| word.chars().count() > 2 && text.contains(word))
}

// ------------------------------------------------------------- resent requests

/// How the payload of a stored event compares with a request ([`compare_request`]).
///
/// More cases may be added: match it with a `_` arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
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
    if envelope(&stored.payload) == Envelope::None {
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
            "plan": "basic", "name": "Ada O\"Neil", "empty": "",
            "born": { "year": 1815, "+4477001234": ["home"] }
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
            "unknown field `+4477001234`",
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

    /// Only Arc's own `$arc_personal` is read, and a damaged one is an error.
    #[test]
    fn the_key_is_arcs_only_with_markers_or_a_hash() {
        let hash = "0f".repeat(32);
        let of = |payload: &Value| match envelope(payload) {
            Envelope::None => "none",
            Envelope::Hash(..) => "hash",
            Envelope::Unreadable => "unreadable",
        };
        for own in [json!({ "v": 1, "hash": "x" }), json!("x"), json!(null)] {
            assert_eq!(of(&json!({ PERSONAL_KEY: own, "a": 1 })), "none");
        }
        let arcs = json!({ "v": 1, "hash": hash });
        assert_eq!(of(&json!({ PERSONAL_KEY: arcs })), "hash");
        for damaged in [
            json!({ "v": 1 }),
            json!({ "hash": hash }),
            json!("x"),
            json!(null),
        ] {
            let payload = json!({ PERSONAL_KEY: damaged, "a": marker(STORED) });
            assert_eq!(of(&payload), "unreadable", "{payload}");
        }
        // An event that was filled in, or a state copied into an event.
        assert_eq!(of(&json!({ "a": marker(STORED) })), "none");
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
