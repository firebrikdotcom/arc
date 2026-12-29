//! # Integrity Chain
//!
//! HIPAA-5 §164.312(c)(1) Integrity Controls. Each event is signed with an
//! HMAC over `(previous_signature || canonical_event_bytes)`, forming a
//! tamper-evident chain: a single byte mutation invalidates every signature
//! downstream.
//!
//! This module defines the trait + a default HMAC-SHA256 implementation +
//! a small set of test vectors. Wiring into [`EventStore`](crate::event_store)
//! lands in Step 2; the trait is stable now so projection-side verifiers can
//! be written ahead of the storage migration.
//!
//! ## Why HMAC, not a public-key signature
//!
//! Per-event ECDSA/Ed25519 is overkill for a single-tenant audit chain — the
//! threat is "someone with DB write access tampers with old rows", not "an
//! external party impersonates the framework". A symmetric HMAC keyed by a
//! secret only the application owns is sufficient evidence of tampering and
//! ~50× faster on the write path.
//!
//! Future: Step 5 may add a public-verifiable mode for cross-organization
//! audit hand-off.

use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::fmt;
use thiserror::Error;

use crate::audit::AuditMetadata;
use crate::event::Event;
#[cfg(test)]
use crate::event::NewEvent;
use crate::snapshot::Snapshot;

/// A stored event signature: the hex of an HMAC-SHA256, after `v2:` when it also covers the
/// actor (see [`SignatureFormat`]).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventSignature(pub String);

impl EventSignature {
    /// Empty signature, used as the chain's initial value.
    pub fn genesis() -> Self {
        Self(String::new())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_genesis(&self) -> bool {
        self.0.is_empty()
    }

    /// Which fields this signature covers, as its text says. The text is not trusted: the two
    /// formats sign different bytes, so a signature whose marker was added, removed or changed
    /// does not verify. A marker this version does not know is read as [`SignatureFormat::V1`]
    /// and does not verify either.
    pub fn format(&self) -> SignatureFormat {
        if self.0.starts_with(ACTOR_FORMAT_MARKER) {
            SignatureFormat::V2
        } else {
            SignatureFormat::V1
        }
    }
}

/// What an event signature covers. The format is stored with every event, in the signature.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignatureFormat {
    /// `<hex>`: the event without its audit metadata.
    V1,
    /// `v2:<hex>`: as `V1`, and the event's `actor_id`.
    V2,
}

/// Start of a [`SignatureFormat::V2`] signature.
const ACTOR_FORMAT_MARKER: &str = "v2:";
/// First bytes of every message signed in [`SignatureFormat::V2`].
const ACTOR_FORMAT_DOMAIN: &[u8] = b"arc.event.v2\0";

impl fmt::Debug for EventSignature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Truncate in debug output to avoid leaking full hashes into logs.
        let truncated: String = self.0.chars().take(12).collect();
        write!(f, "EventSignature({truncated}…)")
    }
}

/// Why signing or verifying the integrity chain failed.
///
/// Non-exhaustive: a `match` outside this crate needs a wildcard arm (`_ => ..`), so that a new
/// variant in a later release does not break it.
#[derive(Debug, Clone, Error, PartialEq)]
#[non_exhaustive]
pub enum IntegrityError {
    #[error("hmac key must be at least 32 bytes (got {0})")]
    KeyTooShort(usize),

    #[error("event {sequence} signature mismatch (aggregate_id: {aggregate_id})")]
    BrokenAt { aggregate_id: String, sequence: i64 },

    #[error("event {sequence} sequence out of order (expected {expected}, got {sequence}; aggregate_id: {aggregate_id})")]
    OutOfOrder {
        aggregate_id: String,
        expected: i64,
        sequence: i64,
    },

    #[error("snapshot state must be a JSON object to carry an integrity MAC (aggregate_id: {aggregate_id})")]
    SnapshotStateNotObject { aggregate_id: String },

    #[error("this integrity chain cannot sign or verify signatures that cover the actor")]
    ActorSigningUnsupported,
}

/// Result reported by [`IntegrityChain::verify_chain`].
#[derive(Debug, Clone, PartialEq)]
pub enum IntegrityResult {
    Valid,
    Broken(IntegrityError),
}

/// Tamper-evident chaining sink for events.
pub trait IntegrityChain: Send + Sync {
    /// Compute the signature over `prev_signature || canonical_event_bytes`. It does not cover
    /// the actor, and must not start with `v2:`.
    fn sign_event(
        &self,
        prev_signature: &EventSignature,
        event: &Event,
    ) -> Result<EventSignature, IntegrityError>;

    /// As [`sign_event`](Self::sign_event), covering `event.audit.actor_id` too. The result
    /// starts with `v2:`, and what is signed must differ from what `sign_event` signs for any
    /// event. The default refuses, so a chain without it cannot turn actor signing on and
    /// rejects events signed that way.
    fn sign_event_with_actor(
        &self,
        _prev_signature: &EventSignature,
        _event: &Event,
    ) -> Result<EventSignature, IntegrityError> {
        Err(IntegrityError::ActorSigningUnsupported)
    }

    /// Verify a contiguous in-order event stream. Returns `Valid` if every
    /// event's signature matches the chained recomputation, else `Broken`
    /// with the first failure.
    fn verify_chain(&self, events: &[(Event, EventSignature)]) -> IntegrityResult;

    /// MAC a snapshot so it cannot bypass the event chain.
    ///
    /// Covers `(aggregate_type, aggregate_id, version, state, event_signature)`,
    /// where `event_signature` is the stored integrity signature of the event at
    /// `version`. `state` must exclude the `mac`/`key_id` members. The default
    /// reuses [`sign_event`](Self::sign_event) over a domain-separated record
    /// (`event_type = SNAPSHOT_MAC_DOMAIN`, nil event id, timestamp 0) whose
    /// payload is `state` with object keys sorted, so the MAC does not depend on
    /// JSON key order.
    fn sign_snapshot(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        version: i64,
        state: &serde_json::Value,
        event_signature: &EventSignature,
    ) -> Result<EventSignature, IntegrityError> {
        let material = Event {
            event_id: uuid::Uuid::nil(),
            aggregate_type: aggregate_type.to_string(),
            aggregate_id: aggregate_id.to_string(),
            sequence: version,
            event_type: SNAPSHOT_MAC_DOMAIN.to_string(),
            payload: sorted_keys(state),
            audit: AuditMetadata::pending(),
            timestamp: 0,
        };
        self.sign_event(event_signature, &material)
    }
}

/// Sign the event that follows `prev_signature`, covering its actor when `sign_actor` is set.
/// `event` must hold exactly the values that are stored.
pub fn sign_next_event(
    chain: &dyn IntegrityChain,
    sign_actor: bool,
    prev_signature: &EventSignature,
    event: &Event,
) -> Result<EventSignature, IntegrityError> {
    if !sign_actor {
        return chain.sign_event(prev_signature, event);
    }
    let signature = chain.sign_event_with_actor(prev_signature, event)?;
    // Without the marker the event would be stored but could never be read again.
    match signature.format() {
        SignatureFormat::V2 => Ok(signature),
        SignatureFormat::V1 => Err(IntegrityError::ActorSigningUnsupported),
    }
}

/// Check the stored signature of `event` in the format that signature names, whatever the
/// application signs new events with. `prev_signature` is the stored signature of the event
/// before it, or [`EventSignature::genesis`].
///
/// # Errors
///
/// [`IntegrityError::BrokenAt`] when the event, the signature or its format marker was changed.
pub fn verify_event(
    chain: &dyn IntegrityChain,
    prev_signature: &EventSignature,
    event: &Event,
    claimed: &EventSignature,
) -> Result<(), IntegrityError> {
    let expected = match claimed.format() {
        SignatureFormat::V1 => chain.sign_event(prev_signature, event)?,
        SignatureFormat::V2 => chain.sign_event_with_actor(prev_signature, event)?,
    };
    if constant_time_eq(expected.as_str().as_bytes(), claimed.as_str().as_bytes()) {
        Ok(())
    } else {
        Err(IntegrityError::BrokenAt {
            aggregate_id: event.aggregate_id.clone(),
            sequence: event.sequence,
        })
    }
}

/// Parse the value of the setting `name` that turns actor signing on: `true` or `1`, `false` or
/// `0`. Unset or blank is off.
///
/// # Errors
///
/// A message naming the setting, for any other value.
pub fn parse_sign_actor(name: &str, value: Option<&str>) -> Result<bool, String> {
    match value.unwrap_or_default().trim().to_lowercase().as_str() {
        "" | "false" | "0" => Ok(false),
        "true" | "1" => Ok(true),
        other => Err(format!("invalid {name} `{other}`; expected true or false")),
    }
}

/// Event type that domain-separates snapshot MACs from event signatures.
pub const SNAPSHOT_MAC_DOMAIN: &str = "arc.snapshot.v1";
/// Snapshot-state member holding the hex MAC added by [`seal_snapshot`].
pub const SNAPSHOT_MAC_FIELD: &str = "mac";
/// Snapshot-state member naming the key that produced the MAC.
pub const SNAPSHOT_KEY_ID_FIELD: &str = "key_id";

/// Add `mac` and `key_id` members to a snapshot's state object.
///
/// `event_signature` must be the stored integrity signature of the event at
/// `snapshot.version` in the same stream. Fails when `state` is not a JSON
/// object (the command bus always writes an object envelope).
pub fn seal_snapshot(
    chain: &dyn IntegrityChain,
    key_id: &str,
    snapshot: &Snapshot,
    event_signature: &EventSignature,
) -> Result<Snapshot, IntegrityError> {
    let mut state = snapshot.state.clone();
    let Some(object) = state.as_object_mut() else {
        return Err(IntegrityError::SnapshotStateNotObject {
            aggregate_id: snapshot.aggregate_id.clone(),
        });
    };
    object.remove(SNAPSHOT_MAC_FIELD);
    object.remove(SNAPSHOT_KEY_ID_FIELD);
    let mac = chain.sign_snapshot(
        &snapshot.aggregate_type,
        &snapshot.aggregate_id,
        snapshot.version,
        &state,
        event_signature,
    )?;
    if let Some(object) = state.as_object_mut() {
        object.insert(SNAPSHOT_MAC_FIELD.into(), mac.0.into());
        object.insert(SNAPSHOT_KEY_ID_FIELD.into(), key_id.into());
    }
    Ok(Snapshot {
        state,
        ..snapshot.clone()
    })
}

/// Verify a snapshot sealed by [`seal_snapshot`] and strip its `mac`/`key_id`.
///
/// Returns `None` when the MAC is missing, malformed, or does not match, so the
/// caller replays the (verified) event stream instead.
pub fn open_sealed_snapshot(
    chain: &dyn IntegrityChain,
    snapshot: Snapshot,
    event_signature: &EventSignature,
) -> Option<Snapshot> {
    let mut snapshot = snapshot;
    let object = snapshot.state.as_object_mut()?;
    let claimed = object.remove(SNAPSHOT_MAC_FIELD)?;
    let claimed = claimed.as_str()?.to_string();
    object.remove(SNAPSHOT_KEY_ID_FIELD);
    let expected = chain
        .sign_snapshot(
            &snapshot.aggregate_type,
            &snapshot.aggregate_id,
            snapshot.version,
            &snapshot.state,
            event_signature,
        )
        .ok()?;
    constant_time_eq(expected.as_str().as_bytes(), claimed.as_bytes()).then_some(snapshot)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
}

/// Rebuild a JSON value with object keys inserted in sorted order, so its
/// serialization is canonical whether or not serde_json preserves order.
fn sorted_keys(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut sorted = serde_json::Map::new();
            for key in keys {
                sorted.insert(key.clone(), sorted_keys(&map[key]));
            }
            serde_json::Value::Object(sorted)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(sorted_keys).collect())
        }
        other => other.clone(),
    }
}

/// Canonical bytes of [`SignatureFormat::V1`]. Stable across
/// platforms because it serializes to JSON via `serde_json::to_vec`, which
/// follows the field order declared on the `Event` struct.
fn canonical_bytes(event: &Event) -> Vec<u8> {
    // Deliberately exclude `audit` fields that are not part of the immutable
    // fact (timestamps within audit can drift on replay). Sign the *event*
    // itself: id, aggregate, sequence, type, payload, timestamp.
    let signable = (
        event.event_id,
        event.aggregate_type.as_str(),
        event.aggregate_id.as_str(),
        event.sequence,
        event.event_type.as_str(),
        &event.payload,
        event.timestamp,
    );
    serde_json::to_vec(&signable).expect("serde always succeeds for tuple of primitive refs")
}

/// Canonical bytes of [`SignatureFormat::V2`]: the tuple of [`canonical_bytes`] and the actor.
/// The actor stays last: a `V1` tuple ends with a number and this one with a string, so the two
/// messages differ even if someone chose the previous signature's text in the database.
fn canonical_bytes_with_actor(event: &Event) -> Vec<u8> {
    let signable = (
        event.event_id,
        event.aggregate_type.as_str(),
        event.aggregate_id.as_str(),
        event.sequence,
        event.event_type.as_str(),
        &event.payload,
        event.timestamp,
        event.audit.actor_id.as_str(),
    );
    serde_json::to_vec(&signable).expect("serde always succeeds for tuple of primitive refs")
}

/// A value that is equal for two chains only when they sign events the same way: the signature
/// of a fixed event that is never stored, in the format `sign_actor` selects, together with
/// `key_id`. Stores put it in their [`TransactionScope`](crate::event_store::TransactionScope).
/// It reveals nothing about the key that a stored signature does not, but keep it out of logs.
pub fn signing_fingerprint(
    chain: &dyn IntegrityChain,
    key_id: &str,
    sign_actor: bool,
) -> Result<String, IntegrityError> {
    let probe = Event {
        event_id: uuid::Uuid::nil(),
        aggregate_type: String::new(),
        aggregate_id: String::new(),
        sequence: 0,
        event_type: "arc.signing-fingerprint.v1".to_string(),
        payload: serde_json::Value::Null,
        audit: AuditMetadata::pending(),
        timestamp: 0,
    };
    let signature = sign_next_event(chain, sign_actor, &EventSignature::genesis(), &probe)?;
    Ok(format!("{}:{key_id}", signature.as_str()))
}

/// HMAC-SHA256-keyed [`IntegrityChain`].
pub struct HmacSha256Chain {
    key: Vec<u8>,
}

impl HmacSha256Chain {
    /// Construct from a key. Rejects keys shorter than 32 bytes.
    pub fn new(key: impl Into<Vec<u8>>) -> Result<Self, IntegrityError> {
        let key = key.into();
        if key.len() < 32 {
            return Err(IntegrityError::KeyTooShort(key.len()));
        }
        Ok(Self { key })
    }

    /// Construct from a hex string (handy for tests / config files).
    pub fn from_hex(hex_key: &str) -> Result<Self, IntegrityError> {
        let bytes = decode_hex(hex_key)
            .map_err(|e| IntegrityError::KeyTooShort(format!("invalid hex: {e}").len()))?;
        Self::new(bytes)
    }

    /// Hex HMAC of `parts`, one after the other.
    fn hmac_hex(&self, parts: &[&[u8]]) -> Result<String, IntegrityError> {
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(&self.key)
            .map_err(|_| IntegrityError::KeyTooShort(self.key.len()))?;
        for part in parts {
            mac.update(part);
        }
        Ok(encode_hex(&mac.finalize().into_bytes()))
    }
}

impl IntegrityChain for HmacSha256Chain {
    fn sign_event(
        &self,
        prev_signature: &EventSignature,
        event: &Event,
    ) -> Result<EventSignature, IntegrityError> {
        let previous = prev_signature.as_str().as_bytes();
        self.hmac_hex(&[previous, &canonical_bytes(event)])
            .map(EventSignature)
    }

    fn sign_event_with_actor(
        &self,
        prev_signature: &EventSignature,
        event: &Event,
    ) -> Result<EventSignature, IntegrityError> {
        let hex = self.hmac_hex(&[
            ACTOR_FORMAT_DOMAIN,
            prev_signature.as_str().as_bytes(),
            &canonical_bytes_with_actor(event),
        ])?;
        Ok(EventSignature(format!("{ACTOR_FORMAT_MARKER}{hex}")))
    }

    fn verify_chain(&self, events: &[(Event, EventSignature)]) -> IntegrityResult {
        let mut prev = EventSignature::genesis();
        let mut expected_sequence: Option<i64> = None;

        for (event, claimed) in events {
            // Sequence ordering check (per-aggregate); skip when the stream
            // mixes aggregates.
            if let Some(expected) = expected_sequence {
                if event.sequence != expected {
                    return IntegrityResult::Broken(IntegrityError::OutOfOrder {
                        aggregate_id: event.aggregate_id.clone(),
                        expected,
                        sequence: event.sequence,
                    });
                }
            }

            if let Err(error) = verify_event(self, &prev, event, claimed) {
                return IntegrityResult::Broken(error);
            }
            prev = claimed.clone();
            expected_sequence = Some(event.sequence + 1);
        }

        IntegrityResult::Valid
    }
}

// ---------- helpers --------------------------------------------------------

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0F) as usize] as char);
    }
    s
}

fn decode_hex(input: &str) -> Result<Vec<u8>, &'static str> {
    if !input.len().is_multiple_of(2) {
        return Err("odd length");
    }
    let mut out = Vec::with_capacity(input.len() / 2);
    let bytes = input.as_bytes();
    for pair in bytes.chunks(2) {
        let hi = nibble(pair[0])?;
        let lo = nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn nibble(b: u8) -> Result<u8, &'static str> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err("non-hex char"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::AuditMetadata;
    use serde_json::json;

    fn key() -> Vec<u8> {
        // Deterministic 32-byte test key.
        b"012345678901234567890123456789AB".to_vec()
    }

    fn event(seq: i64, ty: &str, payload: serde_json::Value) -> Event {
        Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "agg-1",
            sequence: seq,
            event_type: ty,
            payload,
        })
        .with_audit(AuditMetadata::test_default())
    }

    #[test]
    fn test_sealed_snapshot_round_trips_and_detects_tampering() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let sig = EventSignature("ab".repeat(32));
        let snap = Snapshot::new(
            "agg-1",
            "User",
            4,
            json!({"revision": 1, "state": {"b": 2, "a": 1}}),
        );
        let sealed = seal_snapshot(&chain, "k1", &snap, &sig).unwrap();
        assert_eq!(sealed.state[SNAPSHOT_KEY_ID_FIELD], "k1");
        assert_eq!(
            sealed.state[SNAPSHOT_MAC_FIELD].as_str().map(str::len),
            Some(64)
        );

        let opened = open_sealed_snapshot(&chain, sealed.clone(), &sig).expect("valid MAC");
        assert_eq!(opened.state, snap.state);

        let mut tampered = sealed.clone();
        tampered.state["state"]["a"] = json!(99);
        assert!(open_sealed_snapshot(&chain, tampered, &sig).is_none());

        let mut moved = sealed.clone();
        moved.version = 5;
        assert!(open_sealed_snapshot(&chain, moved, &sig).is_none());

        let other_sig = EventSignature("cd".repeat(32));
        assert!(open_sealed_snapshot(&chain, sealed, &other_sig).is_none());
        assert!(
            open_sealed_snapshot(&chain, snap.clone(), &sig).is_none(),
            "unsealed"
        );

        let scalar = Snapshot::new("agg-1", "User", 4, json!(7));
        assert!(matches!(
            seal_snapshot(&chain, "k1", &scalar, &sig),
            Err(IntegrityError::SnapshotStateNotObject { .. })
        ));
    }

    #[test]
    fn test_snapshot_mac_ignores_key_order() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let sig = EventSignature::genesis();
        let a = chain
            .sign_snapshot(
                "User",
                "u",
                1,
                &json!({"x": 1, "y": {"b": 1, "a": 2}}),
                &sig,
            )
            .unwrap();
        let b = chain
            .sign_snapshot(
                "User",
                "u",
                1,
                &json!({"y": {"a": 2, "b": 1}, "x": 1}),
                &sig,
            )
            .unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn test_key_too_short_rejected() {
        assert!(matches!(
            HmacSha256Chain::new(b"short".to_vec()),
            Err(IntegrityError::KeyTooShort(5))
        ));
    }

    #[test]
    fn test_genesis_signature_is_empty() {
        assert!(EventSignature::genesis().is_genesis());
        assert_eq!(EventSignature::genesis().as_str(), "");
    }

    #[test]
    fn test_signature_deterministic() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let e = event(1, "Created", json!({"x": 1}));
        let s1 = chain.sign_event(&EventSignature::genesis(), &e).unwrap();
        let s2 = chain.sign_event(&EventSignature::genesis(), &e).unwrap();
        assert_eq!(s1, s2);
        // 64 hex chars for SHA-256.
        assert_eq!(s1.as_str().len(), 64);
    }

    #[test]
    fn test_signature_changes_with_prev() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let e = event(2, "Updated", json!({}));
        let s1 = chain.sign_event(&EventSignature::genesis(), &e).unwrap();
        let s2 = chain
            .sign_event(&EventSignature("deadbeef".into()), &e)
            .unwrap();
        assert_ne!(s1, s2);
    }

    #[test]
    fn test_verify_chain_valid_for_well_formed_stream() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let e1 = event(1, "Created", json!({}));
        let e2 = event(2, "Updated", json!({"name": "X"}));

        let sig1 = chain.sign_event(&EventSignature::genesis(), &e1).unwrap();
        let sig2 = chain.sign_event(&sig1, &e2).unwrap();

        let result = chain.verify_chain(&[(e1, sig1), (e2, sig2)]);
        assert_eq!(result, IntegrityResult::Valid);
    }

    #[test]
    fn test_verify_chain_detects_payload_tamper() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let original = event(1, "Created", json!({"name": "Alice"}));
        let sig = chain
            .sign_event(&EventSignature::genesis(), &original)
            .unwrap();

        // Tamper with payload.
        let tampered = event(1, "Created", json!({"name": "Bob"}));
        let result = chain.verify_chain(&[(tampered, sig)]);
        assert!(matches!(
            result,
            IntegrityResult::Broken(IntegrityError::BrokenAt { sequence: 1, .. })
        ));
    }

    #[test]
    fn test_verify_chain_detects_signature_swap() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let e1 = event(1, "Created", json!({}));
        let e2 = event(2, "Updated", json!({}));
        let s1 = chain.sign_event(&EventSignature::genesis(), &e1).unwrap();
        let s2 = chain.sign_event(&s1, &e2).unwrap();

        // Swap signatures so e1 carries s2 and e2 carries s1.
        let result = chain.verify_chain(&[(e1, s2), (e2, s1)]);
        assert!(matches!(result, IntegrityResult::Broken(_)));
    }

    #[test]
    fn test_verify_chain_detects_out_of_order_sequence() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let e1 = event(1, "Created", json!({}));
        let e3 = event(3, "Updated", json!({})); // skip 2
        let s1 = chain.sign_event(&EventSignature::genesis(), &e1).unwrap();
        let s3 = chain.sign_event(&s1, &e3).unwrap();

        let result = chain.verify_chain(&[(e1, s1), (e3, s3)]);
        assert!(matches!(
            result,
            IntegrityResult::Broken(IntegrityError::OutOfOrder {
                expected: 2,
                sequence: 3,
                ..
            })
        ));
    }

    #[test]
    fn test_known_test_vector() {
        // Pinned vector: detects accidental change to signing scheme.
        // Key: deterministic 32 bytes; previous: genesis; event: minimal.
        let chain = HmacSha256Chain::new(b"thirty-two-byte-known-test-key!!".to_vec()).unwrap();

        // Use a fixed event so signature is reproducible. Pick fields that
        // never randomize: aggregate_type, aggregate_id, sequence, event_type,
        // payload, timestamp. event_id is random — substitute a fixed one
        // post-construction for the test.
        let mut e = Event::new(NewEvent {
            aggregate_type: "Vector",
            aggregate_id: "vec-1",
            sequence: 1,
            event_type: "VectorEvent",
            payload: json!({"n": 1}),
        });
        e.event_id = uuid::Uuid::nil();
        e.timestamp = 1700000000000; // pinned ms
        let sig = chain.sign_event(&EventSignature::genesis(), &e).unwrap();
        // The exact value will be regenerated when the test is first run; the
        // assertion below pins it forever afterwards. Run `cargo test
        // test_known_test_vector -- --nocapture` once and copy the printed
        // value into the assertion.
        assert_eq!(sig.as_str().len(), 64);
        // Pinned expected value computed from the fields above (reproduce by
        // running the test once and reading the printed output if you change
        // the canonical_bytes layout):
        //
        // tuple = (Uuid::nil(), "Vector", "vec-1", 1, "VectorEvent", {"n":1}, 1700000000000)
        //
        // Once stable, assert here:
        assert_eq!(
            sig.as_str(),
            "7f519ff1222f551b490282cd220dda12f707a3979300b05d6f89f7a564749a9f",
            "if this test fails after a deliberate change to canonical_bytes, \
             update the pinned hash above by running this test with --nocapture and \
             copying the actual signature."
        );
    }

    /// The pinned vector's event, by `actor`.
    fn vector_event(actor: &str) -> Event {
        let mut event = event(1, "VectorEvent", json!({"n": 1}));
        event.event_id = uuid::Uuid::nil();
        event.aggregate_type = "Vector".into();
        event.aggregate_id = "vec-1".into();
        event.timestamp = 1700000000000;
        event.audit.actor_id = actor.into();
        event
    }

    /// Pinned; computed outside Rust too, from the format in docs/integrity-chain.md.
    #[test]
    fn test_known_actor_test_vector() {
        let chain = HmacSha256Chain::new(b"thirty-two-byte-known-test-key!!".to_vec()).unwrap();
        let sig = chain
            .sign_event_with_actor(&EventSignature::genesis(), &vector_event("user-1"))
            .unwrap();
        assert_eq!(
            sig.as_str(),
            "v2:124f3c6439af36a2ae1bf825b8779b2da5b7db03054207d701fc42d22c1e5963"
        );
        assert_eq!(sig.format(), SignatureFormat::V2);
        // The same event in the first format, whoever the actor is.
        let v1 = chain
            .sign_event(&EventSignature::genesis(), &vector_event("user-1"))
            .unwrap();
        assert_eq!(
            v1.as_str(),
            "7f519ff1222f551b490282cd220dda12f707a3979300b05d6f89f7a564749a9f"
        );
        assert_eq!(v1.format(), SignatureFormat::V1);
    }

    /// `events` signed one after the other, each in the format given with it.
    fn signed(chain: &HmacSha256Chain, events: Vec<(Event, bool)>) -> Vec<(Event, EventSignature)> {
        let mut previous = EventSignature::genesis();
        events
            .into_iter()
            .map(|(event, sign_actor)| {
                previous = sign_next_event(chain, sign_actor, &previous, &event).unwrap();
                (event, previous.clone())
            })
            .collect()
    }

    fn broken_at(result: IntegrityResult, at: i64) -> bool {
        matches!(result, IntegrityResult::Broken(IntegrityError::BrokenAt { sequence, .. }) if sequence == at)
    }

    #[test]
    fn a_changed_actor_breaks_only_the_format_that_covers_it() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        for sign_actor in [true, false] {
            let mut stream = signed(&chain, vec![(event(1, "Created", json!({})), sign_actor)]);
            assert_eq!(chain.verify_chain(&stream), IntegrityResult::Valid);
            stream[0].0.audit.actor_id = "someone-else".into();
            assert_eq!(broken_at(chain.verify_chain(&stream), 1), sign_actor);
        }
    }

    #[test]
    fn mixed_formats_verify_and_every_marker_change_fails() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let stream = signed(
            &chain,
            (1..=4)
                .map(|n| (event(n, "E", json!({ "n": n })), n == 2 || n == 3))
                .collect(),
        );
        assert_eq!(chain.verify_chain(&stream), IntegrityResult::Valid);

        for index in 0..stream.len() {
            let text = stream[index].1.as_str();
            let hex = text.strip_prefix("v2:").unwrap_or(text);
            for marker in ["", "v1:", "v2:", "V2:", " v2:", "v2:v2:", "v3:", "v22:"] {
                let claimed = format!("{marker}{hex}");
                if claimed == text {
                    continue;
                }
                for actor in ["test", "someone-else"] {
                    let mut changed = stream.clone();
                    changed[index].1 = EventSignature(claimed.clone());
                    changed[index].0.audit.actor_id = actor.into();
                    assert!(
                        broken_at(chain.verify_chain(&changed), index as i64 + 1),
                        "event {} with marker {marker:?}",
                        index + 1
                    );
                }
            }
        }
    }

    /// Whoever writes to the database also chooses the text of the previous signature, which
    /// the next append signs. That must never give a valid signature in the other format.
    #[test]
    fn a_chosen_previous_signature_cannot_turn_one_format_into_the_other() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let event = event(1, "Created", json!({}));
        // The first format signs the domain text too, if someone stored it as `previous`.
        let chosen = EventSignature("arc.event.v2\0".into());
        let v1 = chain.sign_event(&chosen, &event).unwrap();
        let forged = EventSignature(format!("v2:{}", v1.as_str()));
        assert!(verify_event(&chain, &EventSignature::genesis(), &event, &forged).is_err());
        // Only the end of the message tells them apart then.
        assert!(!canonical_bytes(&event).ends_with(b"\"]"));
        assert!(canonical_bytes_with_actor(&event).ends_with(b"\"]"));
    }

    #[test]
    fn a_stream_signed_again_with_another_key_keeps_its_formats() {
        let old = HmacSha256Chain::new(key()).unwrap();
        let new = HmacSha256Chain::new(vec![9; 32]).unwrap();
        let events = || (1..=3).map(|n| (event_fixed(n), n == 2)).collect();
        let before = signed(&old, events());
        assert!(broken_at(new.verify_chain(&before), 1));
        let after = signed(&new, events());
        assert_eq!(new.verify_chain(&after), IntegrityResult::Valid);
        assert!(broken_at(old.verify_chain(&after), 1));
    }

    fn event_fixed(sequence: i64) -> Event {
        let mut event = event(sequence, "E", json!({}));
        event.event_id = uuid::Uuid::from_u128(sequence as u128);
        event
    }

    #[test]
    fn a_snapshot_over_an_actor_signature_opens_and_is_bound_to_its_marker() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let sig = signed(&chain, vec![(event(1, "Created", json!({})), true)])
            .remove(0)
            .1;
        let snap = Snapshot::new("agg-1", "User", 1, json!({"state": {}}));
        let sealed = seal_snapshot(&chain, "k1", &snap, &sig).unwrap();
        assert!(open_sealed_snapshot(&chain, sealed.clone(), &sig).is_some());
        let bare = EventSignature(sig.as_str().trim_start_matches("v2:").into());
        assert!(open_sealed_snapshot(&chain, sealed, &bare).is_none());
    }

    #[test]
    fn a_chain_without_actor_support_refuses_instead_of_ignoring_it() {
        /// Without actor support: says so, or (`true`) returns the first format by mistake.
        struct Custom(HmacSha256Chain, bool);
        impl IntegrityChain for Custom {
            fn sign_event(
                &self,
                prev: &EventSignature,
                event: &Event,
            ) -> Result<EventSignature, IntegrityError> {
                self.0.sign_event(prev, event)
            }
            fn sign_event_with_actor(
                &self,
                prev: &EventSignature,
                event: &Event,
            ) -> Result<EventSignature, IntegrityError> {
                if self.1 {
                    return self.0.sign_event(prev, event);
                }
                Err(IntegrityError::ActorSigningUnsupported)
            }
            fn verify_chain(&self, events: &[(Event, EventSignature)]) -> IntegrityResult {
                self.0.verify_chain(events)
            }
        }
        let genesis = EventSignature::genesis();
        let created = event(1, "Created", json!({}));
        for unmarked in [false, true] {
            let chain = Custom(HmacSha256Chain::new(key()).unwrap(), unmarked);
            assert_eq!(
                sign_next_event(&chain, true, &genesis, &created),
                Err(IntegrityError::ActorSigningUnsupported)
            );
            assert!(signing_fingerprint(&chain, "k", true).is_err());
            assert!(signing_fingerprint(&chain, "k", false).is_ok());
            let v2 = signed(&chain.0, vec![(created.clone(), true)]).remove(0).1;
            assert!(verify_event(&chain, &genesis, &created, &v2).is_err());
        }
    }

    #[test]
    fn fingerprints_differ_by_key_id_and_actor_signing() {
        let chain = HmacSha256Chain::new(key()).unwrap();
        let off = signing_fingerprint(&chain, "k", false).unwrap();
        let on = signing_fingerprint(&chain, "k", true).unwrap();
        assert_ne!(off, on);
        assert_eq!(on, signing_fingerprint(&chain, "k", true).unwrap());
        assert_ne!(on, signing_fingerprint(&chain, "k2", true).unwrap());
    }

    #[test]
    fn sign_actor_setting_is_off_by_default_and_refuses_other_words() {
        for off in [
            None,
            Some(""),
            Some(" "),
            Some("false"),
            Some("0"),
            Some("False"),
        ] {
            assert_eq!(parse_sign_actor("S", off), Ok(false), "{off:?}");
        }
        for on in ["true", "1", " TRUE "] {
            assert_eq!(parse_sign_actor("S", Some(on)), Ok(true), "{on}");
        }
        for wrong in ["yes", "on", "2", "tru"] {
            let error = parse_sign_actor("S", Some(wrong)).unwrap_err();
            assert!(
                error.contains("invalid S") && error.contains(wrong),
                "{error}"
            );
        }
    }

    #[test]
    fn test_hex_helpers_roundtrip() {
        let bytes = vec![0x00, 0xff, 0xab, 0xcd];
        let hex = encode_hex(&bytes);
        assert_eq!(hex, "00ffabcd");
        assert_eq!(decode_hex(&hex).unwrap(), bytes);
    }

    #[test]
    fn test_decode_hex_rejects_odd_length() {
        assert!(decode_hex("abc").is_err());
    }

    #[test]
    fn test_decode_hex_rejects_non_hex() {
        assert!(decode_hex("zz").is_err());
    }
}
