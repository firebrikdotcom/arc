//! Signatures that cover the actor, on a real database. Shared by the SQLite and Postgres
//! stores: each implements [`Backend`] and calls `all_actor_signing_tests!`.
use arc_core::audit::AuditMetadata;
use arc_core::event::{Event, NewEvent};
use arc_core::event_store::{
    AppendRequest, EventStore, EventStoreError, EventStoreResult, ProjectionRead, VersionCheck,
};
use arc_core::integrity::{sign_next_event, EventSignature, HmacSha256Chain, IntegrityChain};
use arc_core::snapshot::Snapshot;
use serde_json::json;

/// One database under test, with the events and projection tables created.
pub trait Backend: Sized {
    type Events: EventStore + 'static;
    /// `None` skips the scenario (no live database configured).
    async fn new() -> Option<Self>;
    /// A store without a key.
    async fn unsigned(&self) -> Self::Events;
    /// A store signing with a key made of `key` bytes, id `test`. `None` never touches the
    /// actor setting, as an application that does not know it.
    async fn signed(&self, key: u8, sign_actor: Option<bool>) -> Self::Events;
    async fn exec(&self, sql: &str);
    /// Every `integrity_signature`, in append order.
    async fn signatures(&self) -> Vec<Option<String>>;
}

const KEY: u8 = 7;

fn event(id: &str, sequence: i64, event_type: &str) -> Event {
    Event::new(NewEvent {
        aggregate_type: "Item",
        aggregate_id: id,
        sequence,
        event_type,
        payload: json!({ "n": sequence, "name": "Zoë" }),
    })
    .with_audit(AuditMetadata {
        actor_id: "user-ü-1".into(),
        ..AuditMetadata::test_default()
    })
}

/// Append `Created`, `Ignored`, `Renamed` for the sequences 1, 2 and 3.
async fn append(store: &impl EventStore, id: &str, sequences: &[i64]) -> EventStoreResult<()> {
    let events = sequences
        .iter()
        .map(|n| event(id, *n, ["Created", "Ignored", "Renamed"][(n - 1) as usize]))
        .collect();
    let check = match sequences[0] - 1 {
        0 => VersionCheck::New,
        version => VersionCheck::Expected(version),
    };
    store
        .append_to_with_publication("Item", id, check, events)
        .await
}

type Read = (&'static str, EventStoreResult<Vec<Event>>);

/// Every way to read events, each of which returns or passes over the event at `sequence`.
async fn reads(store: &impl EventStore, id: &str, sequence: i64) -> Vec<Read> {
    let handles = ["Created".to_string(), "Renamed".to_string()];
    let after = ProjectionRead::AfterCheckpoints { projection: "P" };
    vec![
        ("load", store.load(id).await),
        ("load_from", store.load_from(id, sequence).await),
        ("load_stream", store.load_stream("Item", id).await),
        (
            "load_stream_from",
            store.load_stream_from("Item", id, sequence).await,
        ),
        (
            "load_event",
            store
                .load_event("Item", id, sequence)
                .await
                .map(|event| event.into_iter().collect()),
        ),
        ("stream_all", store.stream_all(0).await),
        ("pending", store.pending_publications("Item", 100).await),
        (
            "projection rebuild",
            store
                .stream_for_projection(&handles, ProjectionRead::All)
                .await,
        ),
        (
            "projection catch-up",
            store.stream_for_projection(&handles, after).await,
        ),
    ]
}

fn assert_all_pass(reads: Vec<Read>) {
    for (path, result) in reads {
        assert!(
            matches!(&result, Ok(events) if !events.is_empty()),
            "{path}: {result:?}"
        );
    }
}

fn assert_all_broken(reads: Vec<Read>) {
    for (path, result) in reads {
        assert!(
            matches!(result, Err(EventStoreError::Integrity { .. })),
            "{path}: {result:?}"
        );
    }
}

fn is_actor_format(signature: &Option<String>) -> bool {
    signature.as_ref().unwrap().starts_with("v2:")
}

pub async fn the_setting_is_off_by_default_and_changes_only_the_signature<B: Backend>(db: B) {
    for (id, sign_actor) in [("unset", None), ("off", Some(false)), ("on", Some(true))] {
        append(&db.signed(KEY, sign_actor).await, id, &[1])
            .await
            .unwrap();
    }
    let chain = HmacSha256Chain::new(vec![KEY; 32]).unwrap();
    let stored = db.unsigned().await.stream_all(0).await.unwrap();
    let genesis = EventSignature::genesis();
    let expected = [
        chain.sign_event(&genesis, &stored[0]).unwrap(),
        chain.sign_event(&genesis, &stored[1]).unwrap(),
        chain.sign_event_with_actor(&genesis, &stored[2]).unwrap(),
    ];
    let signatures = db.signatures().await;
    assert_eq!(signatures, expected.map(|signature| Some(signature.0)));
    assert_eq!(signatures[0].as_ref().unwrap().len(), 64, "no marker");
    assert!(is_actor_format(&signatures[2]));
}

pub async fn changed_actor_breaks_v2_chain<B: Backend>(db: B) {
    let on = db.signed(KEY, Some(true)).await;
    append(&on, "a", &[1, 2, 3]).await.unwrap();
    // Sequence 2 is of a type the projection does not handle: its reads only pass over it.
    for sequence in [1, 2] {
        assert_all_pass(reads(&on, "a", sequence).await);
        db.exec(&format!(
            "UPDATE events SET actor_id = 'someone-else' WHERE sequence = {sequence}"
        ))
        .await;
        assert_all_broken(reads(&on, "a", sequence).await);
        // What was signed decides, not the setting of the server that reads.
        assert_all_broken(reads(&db.signed(KEY, None).await, "a", sequence).await);
        db.exec("UPDATE events SET actor_id = 'user-ü-1'").await;
    }
    assert_all_pass(reads(&on, "a", 1).await);
}

/// Without the setting the actor is not covered: the difference the setting makes.
pub async fn changed_actor_passes_v1<B: Backend>(db: B) {
    append(&db.signed(KEY, None).await, "a", &[1, 2, 3])
        .await
        .unwrap();
    db.exec("UPDATE events SET actor_id = 'someone-else'").await;
    for reader in [None, Some(true)] {
        for sequence in [1, 2] {
            assert_all_pass(reads(&db.signed(KEY, reader).await, "a", sequence).await);
        }
    }
}

pub async fn changing_marker_and_actor_fails<B: Backend>(db: B) {
    let on = db.signed(KEY, Some(true)).await;
    append(&on, "a", &[1]).await.unwrap();
    let original = db.signatures().await.remove(0).unwrap();
    let hex = original.trim_start_matches("v2:").to_string();
    append(&db.signed(KEY, None).await, "b", &[1])
        .await
        .unwrap();
    let plain = db.signatures().await.remove(1).unwrap();
    for (id, original, changed) in [
        ("a", &original, hex.clone()),
        ("a", &original, format!("v1:{hex}")),
        ("a", &original, format!("v3:{hex}")),
        ("b", &plain, format!("v2:{plain}")),
        ("b", &plain, format!("v3:{plain}")),
    ] {
        for actor in ["user-ü-1", "someone-else"] {
            db.exec(&format!(
                "UPDATE events SET integrity_signature = '{changed}', actor_id = '{actor}' \
                 WHERE aggregate_id = '{id}'"
            ))
            .await;
            assert_all_broken(reads(&on, id, 1).await);
        }
        db.exec(&format!(
            "UPDATE events SET integrity_signature = '{original}', actor_id = 'user-ü-1' \
             WHERE aggregate_id = '{id}'"
        ))
        .await;
        assert_all_pass(reads(&on, id, 1).await);
    }
}

/// Two servers with different settings, or one whose setting changed twice.
pub async fn mixed_v1_v2_v1_stream_verifies<B: Backend>(db: B) {
    let off = db.signed(KEY, None).await;
    let on = db.signed(KEY, Some(true)).await;
    append(&off, "a", &[1]).await.unwrap();
    append(&on, "a", &[2]).await.unwrap();
    append(&off, "a", &[3]).await.unwrap();
    append(&on, "b", &[1, 2]).await.unwrap();
    append(&off, "c", &[1, 2, 3]).await.unwrap();
    let formats: Vec<bool> = db.signatures().await.iter().map(is_actor_format).collect();
    assert_eq!(
        formats,
        [false, true, false, true, true, false, false, false]
    );
    for reader in [&off, &on] {
        for (id, sequence) in [("a", 1), ("a", 2), ("a", 3), ("b", 1), ("c", 1)] {
            assert_all_pass(reads(reader, id, sequence).await);
        }
    }
    // Only the event signed with its actor notices.
    db.exec("UPDATE events SET actor_id = 'x' WHERE aggregate_id = 'a' AND sequence <> 2")
        .await;
    assert_all_pass(reads(&on, "a", 2).await);
    db.exec("UPDATE events SET actor_id = 'x' WHERE aggregate_id = 'a'")
        .await;
    assert_all_broken(reads(&on, "a", 2).await);
}

pub async fn snapshots_over_both_formats_still_load<B: Backend>(db: B) {
    let state = json!({ "revision": 1, "state": { "n": 1 } });
    for (id, writer) in [("old", None), ("new", Some(true))] {
        db.signed(KEY, writer)
            .await
            .append_request(AppendRequest {
                aggregate_type: "Item",
                aggregate_id: id,
                version_check: VersionCheck::New,
                events: vec![event(id, 1, "Created")],
                snapshot: Some(Snapshot::new(id, "Item", 1, state.clone())),
                queue_publication: false,
                personal: Vec::new(),
            })
            .await
            .unwrap();
        for reader in [None, Some(true)] {
            let store = db.signed(KEY, reader).await;
            let loaded = store.load_snapshot_for("Item", id).await.unwrap();
            assert_eq!(loaded.expect("the snapshot verifies").state, state, "{id}");
        }
    }
    // The snapshot is bound to the whole stored signature, its marker included.
    db.exec("UPDATE events SET integrity_signature = substr(integrity_signature, 4) WHERE aggregate_id = 'new'")
        .await;
    let store = db.signed(KEY, Some(true)).await;
    assert_eq!(store.load_snapshot_for("Item", "new").await.unwrap(), None);
}

/// Sign the stored stream of `id` with another key, each event in the format `sign_actor` gives.
async fn sign_again<B: Backend>(db: &B, id: &str, key: u8, sign_actor: impl Fn(i64) -> bool) {
    let chain = HmacSha256Chain::new(vec![key; 32]).unwrap();
    let mut previous = EventSignature::genesis();
    for event in db.unsigned().await.load(id).await.unwrap() {
        previous = sign_next_event(&chain, sign_actor(event.sequence), &previous, &event).unwrap();
        db.exec(&format!(
            "UPDATE events SET integrity_signature = '{}', integrity_key_id = 'test' \
             WHERE event_id = '{}'",
            previous.as_str(),
            event.event_id
        ))
        .await;
    }
}

pub async fn a_key_change_works_with_both_formats<B: Backend>(db: B) {
    append(&db.signed(KEY, None).await, "a", &[1])
        .await
        .unwrap();
    append(&db.signed(KEY, Some(true)).await, "a", &[2])
        .await
        .unwrap();
    let new = db.signed(9, Some(true)).await;
    for sequence in [1, 2] {
        assert_all_broken(reads(&new, "a", sequence).await);
    }
    sign_again(&db, "a", 9, |sequence| sequence == 2).await;
    append(&new, "a", &[3]).await.unwrap();
    for sequence in [1, 2, 3] {
        assert_all_pass(reads(&new, "a", sequence).await);
    }
    assert_all_broken(reads(&db.signed(KEY, Some(true)).await, "a", 1).await);
}

/// As without the setting: a store with a key refuses rows without a signature until they are
/// signed, and then the actor they carry is the one that counts.
pub async fn unsigned_rows_are_refused_until_they_are_signed<B: Backend>(db: B) {
    append(&db.unsigned().await, "a", &[1]).await.unwrap();
    db.exec("UPDATE events SET actor_id = 'legacy-pre-hipaa'")
        .await;
    for setting in [None, Some(true)] {
        let store = db.signed(KEY, setting).await;
        assert_all_broken(reads(&store, "a", 1).await);
        assert!(matches!(
            append(&store, "a", &[2]).await,
            Err(EventStoreError::Integrity { .. })
        ));
    }
    sign_again(&db, "a", KEY, |_| true).await;
    let on = db.signed(KEY, Some(true)).await;
    append(&on, "a", &[2]).await.unwrap();
    assert_all_pass(reads(&on, "a", 1).await);
    db.exec("UPDATE events SET actor_id = 'someone-else' WHERE sequence = 1")
        .await;
    assert_all_broken(reads(&on, "a", 1).await);
}

macro_rules! all_actor_signing_tests {
    ($backend:ty) => {
        all_actor_signing_tests!($backend;
            the_setting_is_off_by_default_and_changes_only_the_signature,
            changed_actor_breaks_v2_chain,
            changed_actor_passes_v1,
            changing_marker_and_actor_fails,
            mixed_v1_v2_v1_stream_verifies,
            snapshots_over_both_formats_still_load,
            a_key_change_works_with_both_formats,
            unsigned_rows_are_refused_until_they_are_signed,
        );
    };
    ($backend:ty; $($scenario:ident),+ $(,)?) => {
        $(
            #[tokio::test]
            async fn $scenario() {
                match <$backend as actor_signing_scenarios::Backend>::new().await {
                    Some(backend) => actor_signing_scenarios::$scenario(backend).await,
                    None => eprintln!("skipped: no live database configured"),
                }
            }
        )+
    };
}
