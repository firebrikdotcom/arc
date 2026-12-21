//! Backend-independent acceptance scenarios for ADR 0006 (projection
//! checkpoints). Each backend test file includes this module, implements
//! [`Backend`] and expands `checkpoint_tests!`. Every scenario uses a unique
//! tag for its projection, table, aggregate type and event types, so scenarios
//! can share one database and run in parallel.
#![allow(dead_code, async_fn_in_trait)]

use arc_core::{
    command_bus::CommandContext,
    event::{Event, NewEvent},
    event_store::EventStoreError,
    event_store::{EventStore, ProjectionRead, VersionCheck},
    projection::{
        ExternalProjectionError, ForcedRebuild, Projection, ProjectionEngine, ProjectionError,
        ProjectionResult, Projector,
    },
    read_model_store::{
        Checkpoint, CheckpointKey, CheckpointWrite, CollectionQuery, ProjectionReset,
        ReadModelBatch, ReadModelStore, ResetCondition, Upsert,
    },
};
use async_trait::async_trait;
use serde_json::json;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
};
use tokio::sync::Notify;

pub type Rm = Arc<dyn ReadModelStore>;

/// Non-checkpointed projections read the whole event log with `stream_all`,
/// which verifies every event of a shared database. The tamper scenario
/// corrupts one event for a moment, so it and the full-scan scenario exclude
/// each other.
static FULL_SCAN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// One database under test. `events` and `read_models` return a store with its
/// own connections over the same data, like a second process would.
pub trait Backend: Sized + Send + Sync + 'static {
    type Events: EventStore + Clone + 'static;
    /// Whether events are signed, so a tampered payload is detected.
    const INTEGRITY: bool;
    /// Whether `stream_for_projection` filters in the store (SQL stores do; the
    /// in-memory default reads everything and the engine re-checks).
    const FILTERED_READS: bool;
    /// `None` skips the scenario (no live database configured).
    async fn new() -> Option<Self>;
    async fn events(&self) -> Self::Events;
    async fn read_models(&self) -> Rm;
    /// A read-model store that has never seen this process's data. For the
    /// in-memory backend this is empty; for SQL it is a new connection pool.
    async fn fresh_read_models(&self) -> Rm {
        self.read_models().await
    }
    async fn create_view(&self, table: &str);
    async fn exec(&self, sql: &str);
}

/// Blocks a projector inside `apply` until the test opens the gate.
pub struct Gate {
    reached: Notify,
    release: Notify,
    open: AtomicBool,
}

impl Gate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            reached: Notify::new(),
            release: Notify::new(),
            open: AtomicBool::new(false),
        })
    }
    async fn pass(&self) {
        self.reached.notify_one();
        loop {
            let released = self.release.notified();
            if self.open.load(Ordering::SeqCst) {
                return;
            }
            released.await;
        }
    }
    pub async fn wait_until_reached(&self) {
        self.reached.notified().await;
    }
    pub fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.release.notify_waiters();
    }
}

/// A counting projector. Each handled event upserts a row keyed by aggregate
/// (`version` = event sequence, `gen` = the projector's generation), or, in
/// counter mode, increments one shared row.
#[derive(Clone)]
pub struct Probe {
    name: String,
    table: String,
    handles: Vec<String>,
    version: i64,
    gen: i64,
    applied: Arc<Mutex<Vec<(String, i64)>>>,
    fail_at: Arc<Mutex<Option<(String, i64)>>>,
    gate: Option<Arc<Gate>>,
    counter: bool,
}

impl Probe {
    pub fn with_gate(mut self, gate: Arc<Gate>) -> Self {
        self.gate = Some(gate);
        self
    }
    pub fn counting(mut self) -> Self {
        self.counter = true;
        self
    }
    /// Fail (after staging the upsert) when applying this aggregate/sequence.
    pub fn fail_at(&self, aggregate: &str, sequence: i64) {
        *self.fail_at.lock().unwrap() = Some((aggregate.to_string(), sequence));
    }
    pub fn stop_failing(&self) {
        *self.fail_at.lock().unwrap() = None;
    }
    pub fn applied(&self) -> Vec<(String, i64)> {
        self.applied.lock().unwrap().clone()
    }
    pub fn applied_sorted(&self) -> Vec<(String, i64)> {
        let mut applied = self.applied();
        applied.sort();
        applied
    }
    pub fn apply_count(&self) -> usize {
        self.applied.lock().unwrap().len()
    }
    pub fn forget(&self) {
        self.applied.lock().unwrap().clear();
    }
}

#[async_trait]
impl Projector for Probe {
    fn name(&self) -> &str {
        &self.name
    }
    fn handles(&self) -> Vec<String> {
        self.handles.clone()
    }
    fn version(&self) -> i64 {
        self.version
    }
    async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        self.applied
            .lock()
            .unwrap()
            .push((event.aggregate_id.clone(), event.sequence));
        if let Some(gate) = &self.gate {
            gate.pass().await;
        }
        let (key, version) = if self.counter {
            let current = store
                .get(&self.table, "counter")
                .await
                .map_err(|e| ProjectionError::other(e.to_string()))?
                .map_or(0, |row| row["version"].as_i64().unwrap());
            ("counter".to_string(), current + 1)
        } else {
            (event.aggregate_id.clone(), event.sequence)
        };
        store
            .upsert(Upsert::new(
                &self.table,
                &key,
                json!({"id": key, "version": version, "gen": self.gen}),
            ))
            .await
            .map_err(|e| ProjectionError::other(e.to_string()))?;
        let fail = self.fail_at.lock().unwrap().clone();
        if fail == Some((event.aggregate_id.clone(), event.sequence)) {
            return Err(ProjectionError::other("injected failure"));
        }
        Ok(())
    }
}

/// A projection that does not implement the checkpoint hooks.
pub struct Plain {
    name: String,
    handles: Vec<String>,
    handled: Arc<Mutex<Vec<(String, i64)>>>,
    cleared: Arc<AtomicUsize>,
}

#[async_trait]
impl Projection for Plain {
    fn name(&self) -> &str {
        &self.name
    }
    fn handles(&self) -> Vec<String> {
        self.handles.clone()
    }
    async fn handle(&self, event: &Event) -> ProjectionResult<()> {
        self.handled
            .lock()
            .unwrap()
            .push((event.aggregate_id.clone(), event.sequence));
        Ok(())
    }
    async fn clear(&self) -> ProjectionResult<()> {
        self.cleared.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

pub struct Ctx<B: Backend> {
    pub b: B,
    pub name: String,
    pub table: String,
    pub agg: String,
    created: String,
    renamed: String,
    ignored: String,
}

pub type Row3 = (String, i64, i64);

impl<B: Backend> Ctx<B> {
    pub async fn new(b: B) -> Self {
        let tag = uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
        let table = format!("ck_{tag}");
        b.create_view(&table).await;
        Self {
            name: format!("Probe_{tag}"),
            table,
            agg: format!("Agg_{tag}"),
            created: format!("Created_{tag}"),
            renamed: format!("Renamed_{tag}"),
            ignored: format!("Ignored_{tag}"),
            b,
        }
    }

    pub fn probe(&self, version: i64) -> Probe {
        Probe {
            name: self.name.clone(),
            table: self.table.clone(),
            handles: vec![self.created.clone(), self.renamed.clone()],
            version,
            gen: version,
            applied: Arc::default(),
            fail_at: Arc::default(),
            gate: None,
            counter: false,
        }
    }

    pub fn handles(&self) -> Vec<String> {
        vec![self.created.clone(), self.renamed.clone()]
    }

    /// `c` created, `r` renamed (both handled), `i` ignored (not handled).
    pub fn ev(&self, id: &str, sequence: i64, kind: char) -> Event {
        let event_type = match kind {
            'c' => &self.created,
            'r' => &self.renamed,
            _ => &self.ignored,
        };
        let mut event = Event::new(NewEvent {
            aggregate_type: &self.agg,
            aggregate_id: id,
            sequence,
            event_type,
            payload: json!({"n": sequence}),
        });
        event.audit = CommandContext::system().to_audit().unwrap();
        event
    }

    /// Append events to a new stream (first item must have sequence 1) or to an
    /// existing one.
    pub async fn append(&self, events: &B::Events, id: &str, items: &[(i64, char)]) {
        let check = if items[0].0 == 1 {
            VersionCheck::New
        } else {
            VersionCheck::Expected(items[0].0 - 1)
        };
        let batch = items.iter().map(|(s, k)| self.ev(id, *s, *k)).collect();
        events.append_to(&self.agg, id, check, batch).await.unwrap();
    }

    pub async fn load(&self, events: &B::Events, id: &str, sequence: i64) -> Event {
        events
            .load_event(&self.agg, id, sequence)
            .await
            .unwrap()
            .expect("event exists")
    }

    pub fn key(&self, id: &str) -> CheckpointKey {
        CheckpointKey::new(&self.name, &self.agg, id)
    }

    /// `(version, last_sequence)` of one aggregate's checkpoint.
    pub async fn cp(&self, rm: &Rm, id: &str) -> Option<(i64, i64)> {
        rm.checkpoint(&self.key(id))
            .await
            .unwrap()
            .map(|c| (c.version, c.last_sequence))
    }

    /// `(id, version, gen)` of every row, sorted by id.
    pub async fn rows(&self, rm: &Rm) -> Vec<Row3> {
        let mut rows: Vec<Row3> = rm
            .list(&self.table)
            .await
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r["id"].as_str().unwrap().to_string(),
                    r["version"].as_i64().unwrap(),
                    r["gen"].as_i64().unwrap(),
                )
            })
            .collect();
        rows.sort();
        rows
    }

    pub fn engine(&self, events: &B::Events, units: Vec<(Probe, Rm)>) -> ProjectionEngine {
        let mut engine = ProjectionEngine::new(Box::new(events.clone()));
        for (probe, rm) in units {
            engine.register_projector(Box::new(probe), rm, self.table.clone());
        }
        engine
    }

    /// The standard data set: `a` created/renamed/ignored (checkpoint 2), `b`
    /// created (1), `c` created/ignored/renamed (3), `d` only ignored (none).
    pub async fn seed(&self, events: &B::Events) {
        self.append(events, "a", &[(1, 'c'), (2, 'r'), (3, 'i')])
            .await;
        self.append(events, "b", &[(1, 'c')]).await;
        self.append(events, "c", &[(1, 'c'), (2, 'i'), (3, 'r')])
            .await;
        self.append(events, "d", &[(1, 'i')]).await;
    }

    /// Seed and sync once at `version`; returns the stores used.
    pub async fn synced(&self, version: i64) -> (B::Events, Rm, Probe) {
        let events = self.b.events().await;
        let rm = self.b.read_models().await;
        self.seed(&events).await;
        let probe = self.probe(version);
        let report = self
            .engine(&events, vec![(probe.clone(), rm.clone())])
            .sync_all()
            .await
            .unwrap();
        assert_eq!(report.rebuilt, std::slice::from_ref(&self.name));
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        (events, rm, probe)
    }

    /// Overwrite one aggregate's checkpoint (for crafting mixed versions).
    pub async fn forge(&self, rm: &Rm, id: &str, from: (i64, i64), to: (i64, i64)) {
        rm.commit_batch(ReadModelBatch {
            checkpoints: vec![CheckpointWrite {
                key: self.key(id),
                expected: Some(Checkpoint {
                    version: from.0,
                    last_sequence: from.1,
                }),
                next: Checkpoint {
                    version: to.0,
                    last_sequence: to.1,
                },
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    }
}

fn names(items: &[(&str, i64)]) -> Vec<(String, i64)> {
    items.iter().map(|(a, s)| (a.to_string(), *s)).collect()
}

// Criteria 2 and 3, and the owner's central requirement: a restart neither
// deletes nor replays read models that are already checkpointed.
pub async fn restart_keeps_and_does_not_replay_checkpointed_read_models<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (_events, rm, first) = c.synced(1).await;
    assert_eq!(first.apply_count(), 5, "a: 2, b: 1, c: 2 handled events");
    assert_eq!(c.cp(&rm, "a").await, Some((1, 2)));
    assert_eq!(c.cp(&rm, "b").await, Some((1, 1)));
    assert_eq!(c.cp(&rm, "c").await, Some((1, 3)));
    assert_eq!(c.cp(&rm, "d").await, None, "only unhandled events: no row");
    let rows_before = c.rows(&rm).await;
    assert_eq!(rows_before.len(), 3);

    // A row the projector did not write: a rebuild would delete it.
    rm.upsert(Upsert::new(
        &c.table,
        "marker",
        json!({"id": "marker", "version": 1, "gen": 99}),
    ))
    .await
    .unwrap();

    // "Restart": new stores, a new engine and a fresh projector.
    let events2 = c.b.events().await;
    let rm2 = c.b.fresh_read_models().await;
    let second = c.probe(1);
    let report = c
        .engine(&events2, vec![(second.clone(), rm2.clone())])
        .sync_all()
        .await
        .unwrap();
    assert!(report.rebuilt.is_empty(), "{:?}", report.rebuilt);
    assert_eq!(report.caught_up_events, 0);
    assert!(report.failures.is_empty());
    assert_eq!(second.apply_count(), 0, "nothing is replayed");
    let mut expected = rows_before.clone();
    expected.push(("marker".into(), 1, 99));
    expected.sort();
    assert_eq!(
        c.rows(&rm2).await,
        expected,
        "no row was deleted or rewritten"
    );
    assert_eq!(c.cp(&rm2, "a").await, Some((1, 2)));
    if B::FILTERED_READS {
        assert!(events2
            .stream_for_projection(
                &c.handles(),
                ProjectionRead::AfterCheckpoints {
                    projection: &c.name
                }
            )
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            events2
                .stream_for_projection(&c.handles(), ProjectionRead::All)
                .await
                .unwrap()
                .len(),
            5
        );
    }
}

// Criterion 4.
pub async fn catch_up_applies_only_events_past_each_checkpoint<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    // Appended straight to the event store, bypassing any bus.
    c.append(&events, "a", &[(4, 'r'), (5, 'i')]).await;
    c.append(&events, "e", &[(1, 'c'), (2, 'r')]).await;
    c.append(&events, "d", &[(2, 'c')]).await;

    let restarted = c.probe(1);
    let rm2 = c.b.fresh_read_models().await;
    let engine = c.engine(&events, vec![(restarted.clone(), rm2.clone())]);
    let report = engine.sync_all().await.unwrap();
    assert!(report.rebuilt.is_empty());
    assert_eq!(report.caught_up_events, 4);
    assert_eq!(
        restarted.applied_sorted(),
        names(&[("a", 4), ("d", 2), ("e", 1), ("e", 2)]),
        "each new event exactly once, nothing already checkpointed"
    );
    assert_eq!(c.cp(&rm2, "a").await, Some((1, 4)));
    assert_eq!(c.cp(&rm2, "e").await, Some((1, 2)));
    assert_eq!(c.cp(&rm2, "d").await, Some((1, 2)));
    assert_eq!(c.cp(&rm2, "b").await, Some((1, 1)));
    assert_eq!(c.cp(&rm2, "c").await, Some((1, 3)));
    assert_eq!(c.rows(&rm).await.len(), 5);

    restarted.forget();
    let again = engine.sync_all().await.unwrap();
    assert_eq!(again.caught_up_events, 0);
    assert_eq!(restarted.apply_count(), 0);
}

// Criteria 8 and 9.
pub async fn process_skips_duplicates_and_fills_gaps<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    c.append(&events, "a", &[(4, 'i'), (5, 'r'), (6, 'r')])
        .await;
    c.append(&events, "a", &[(7, 'r')]).await;
    let probe = c.probe(1);
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);

    // Checkpoint is 2 (event 3 was unhandled); 6 arrives first.
    let a6 = c.load(&events, "a", 6).await;
    engine.process(&a6).await.unwrap();
    assert_eq!(
        probe.applied(),
        names(&[("a", 5), ("a", 6)]),
        "the unhandled event 3 and 4 are skipped, the gap is filled in order"
    );
    assert_eq!(c.cp(&rm, "a").await, Some((1, 6)));

    probe.forget();
    engine.process(&a6).await.unwrap();
    engine
        .process(&c.load(&events, "a", 5).await)
        .await
        .unwrap();
    assert_eq!(
        probe.apply_count(),
        0,
        "redelivery and older events are skipped"
    );
    assert_eq!(c.cp(&rm, "a").await, Some((1, 6)));

    engine
        .process(&c.load(&events, "a", 7).await)
        .await
        .unwrap();
    assert_eq!(probe.applied(), names(&[("a", 7)]));
    assert_eq!(c.cp(&rm, "a").await, Some((1, 7)));
}

// Criterion 10 (engine level; the HTTP mapping is tested in arc-app).
pub async fn benthos_delivery_advances_checkpoints_and_rejects_bad_events<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    c.append(&events, "a", &[(4, 'r'), (5, 'r')]).await;
    c.append(&events, "f", &[(1, 'c')]).await;
    let probe = c.probe(1);
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);

    engine
        .process_external_delivery(&c.load(&events, "f", 1).await)
        .await
        .unwrap();
    assert_eq!(c.cp(&rm, "f").await, Some((1, 1)), "delivery advances");

    // Gap: 5 delivered before 4.
    let a5 = c.load(&events, "a", 5).await;
    engine.process_external_delivery(&a5).await.unwrap();
    assert_eq!(probe.applied(), names(&[("f", 1), ("a", 4), ("a", 5)]));
    assert_eq!(c.cp(&rm, "a").await, Some((1, 5)));

    probe.forget();
    engine.process_external_delivery(&a5).await.unwrap();
    assert_eq!(
        probe.apply_count(),
        0,
        "a redelivery is Ok (HTTP 204), not applied"
    );

    let mut forged = c.load(&events, "a", 5).await;
    forged.payload = json!({"n": 12345});
    assert!(matches!(
        engine.process_external_delivery(&forged).await,
        Err(ExternalProjectionError::EventMismatch)
    ));
    assert!(matches!(
        engine.process_external_delivery(&c.ev("a", 99, 'r')).await,
        Err(ExternalProjectionError::MissingEvent)
    ));
    assert_eq!(
        c.cp(&rm, "a").await,
        Some((1, 5)),
        "a rejected event moves nothing"
    );
    assert_eq!(probe.apply_count(), 0);
}

// Criterion 11 on the live path (sync is covered by the restart scenario, where
// aggregate `d` has only unhandled events).
pub async fn unhandled_events_create_and_move_no_checkpoint<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, probe) = c.synced(1).await;
    c.append(&events, "a", &[(4, 'i')]).await;
    c.append(&events, "g", &[(1, 'i')]).await;
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);
    probe.forget();
    engine
        .process(&c.load(&events, "a", 4).await)
        .await
        .unwrap();
    engine
        .process(&c.load(&events, "g", 1).await)
        .await
        .unwrap();
    engine
        .process_external_delivery(&c.load(&events, "g", 1).await)
        .await
        .unwrap();
    assert_eq!(probe.apply_count(), 0);
    assert_eq!(c.cp(&rm, "a").await, Some((1, 2)), "does not move");
    assert_eq!(c.cp(&rm, "g").await, None, "is not created");
    let report = engine.sync_all().await.unwrap();
    assert_eq!(report.caught_up_events, 0);
    assert_eq!(c.cp(&rm, "g").await, None);
}

// Criteria 5 and 20: one rebuild per version change.
pub async fn version_bump_rebuilds_exactly_once<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    let v2 = c.probe(2);
    let engine = c.engine(&events, vec![(v2.clone(), rm.clone())]);
    let report = engine.sync_all().await.unwrap();
    assert_eq!(report.rebuilt, std::slice::from_ref(&c.name));
    assert_eq!(v2.apply_count(), 5, "every handled event is replayed once");
    assert!(c.rows(&rm).await.iter().all(|r| r.2 == 2));
    assert_eq!(c.cp(&rm, "a").await, Some((2, 2)));
    assert_eq!(c.cp(&rm, "c").await, Some((2, 3)));
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), Some((2, 2)));

    v2.forget();
    let report = engine.sync_all().await.unwrap();
    assert!(report.rebuilt.is_empty());
    assert_eq!(v2.apply_count(), 0);
}

// Criterion 5, mixed versions.
pub async fn mixed_checkpoint_versions_rebuild_once<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    c.forge(&rm, "a", (1, 2), (2, 3)).await;
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), Some((1, 2)));
    let v2 = c.probe(2);
    let engine = c.engine(&events, vec![(v2.clone(), rm.clone())]);
    assert_eq!(
        engine.sync_all().await.unwrap().rebuilt,
        std::slice::from_ref(&c.name)
    );
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), Some((2, 2)));
    assert_eq!(c.cp(&rm, "a").await, Some((2, 2)));
    assert!(engine.sync_all().await.unwrap().rebuilt.is_empty());
}

// Criterion 6.
pub async fn rebuild_is_atomic_for_concurrent_readers<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    let gate = Gate::new();
    let v2 = c.probe(2).with_gate(gate.clone());
    let engine = c.engine(&events, vec![(v2.clone(), rm.clone())]);
    let reader = c.b.read_models().await;
    let before = c.rows(&reader).await;
    assert_eq!(before.len(), 3);

    let (report, seen) = tokio::join!(engine.sync_all(), async {
        gate.wait_until_reached().await;
        // The projector is blocked mid-replay: the first event is staged.
        let rows = c.rows(&reader).await;
        let cp = c.cp(&reader, "a").await;
        let versions = reader.checkpoint_versions(&c.name).await.unwrap();
        gate.open();
        (rows, cp, versions)
    });
    assert_eq!(report.unwrap().rebuilt, std::slice::from_ref(&c.name));
    assert_eq!(
        seen.0, before,
        "readers see the old rows, never empty or partial"
    );
    assert_eq!(seen.1, Some((1, 2)));
    assert_eq!(seen.2, Some((1, 1)));
    let after = c.rows(&reader).await;
    assert_eq!(after.len(), 3);
    assert!(after.iter().all(|r| r.2 == 2));
}

// Criterion 6, failure half.
pub async fn failed_rebuild_keeps_old_rows_and_checkpoints<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    let before = c.rows(&rm).await;
    let v2 = c.probe(2);
    v2.fail_at("c", 3);
    let engine = c.engine(&events, vec![(v2.clone(), rm.clone())]);
    if let Ok(report) = engine.sync_all().await {
        assert!(report.rebuilt.is_empty());
        assert_eq!(report.failures.len(), 1, "{:?}", report.failures);
        assert_eq!(report.failures[0].projection, c.name);
    }
    assert_eq!(c.rows(&rm).await, before);
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), Some((1, 1)));
    assert_eq!(c.cp(&rm, "c").await, Some((1, 3)));

    // The same holds for the explicit rebuild entry points (criterion 20).
    assert!(engine.rebuild_projection(&c.name).await.is_err());
    assert!(engine.rebuild_all().await.is_err());
    assert_eq!(c.rows(&rm).await, before);
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), Some((1, 1)));
}

// Criterion 7.
pub async fn live_path_is_atomic_when_a_projector_fails<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, probe) = c.synced(1).await;
    c.append(&events, "a", &[(4, 'r')]).await;
    let a4 = c.load(&events, "a", 4).await;
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);
    let before = c.rows(&rm).await;

    probe.fail_at("a", 4);
    assert!(engine.process(&a4).await.is_err());
    assert_eq!(
        c.rows(&rm).await,
        before,
        "the staged upsert was not committed"
    );
    assert_eq!(
        c.cp(&rm, "a").await,
        Some((1, 2)),
        "the checkpoint did not move"
    );

    probe.stop_failing();
    engine.process(&a4).await.unwrap();
    assert_eq!(c.cp(&rm, "a").await, Some((1, 4)));
    assert!(c.rows(&rm).await.contains(&("a".into(), 4, 1)));
}

// Crash mid-batch during catch-up, and criterion 16 (first part).
pub async fn failing_aggregate_mid_batch_leaves_it_unchanged_and_others_catch_up<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, probe) = c.synced(1).await;
    c.append(&events, "a", &[(4, 'r'), (5, 'r'), (6, 'r')])
        .await;
    c.append(&events, "b", &[(2, 'r')]).await;
    probe.fail_at("a", 6);
    probe.forget();
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);
    let report = engine.sync_all().await.unwrap();

    assert_eq!(report.failures.len(), 1, "{:?}", report.failures);
    assert_eq!(
        report.failures[0].aggregate,
        Some((c.agg.clone(), "a".to_string()))
    );
    assert_eq!(
        c.cp(&rm, "a").await,
        Some((1, 2)),
        "no partial advance to 4 or 5"
    );
    assert!(
        c.rows(&rm).await.contains(&("a".into(), 2, 1)),
        "the row of a was not partially updated"
    );
    assert_eq!(
        c.cp(&rm, "b").await,
        Some((1, 2)),
        "other aggregates caught up"
    );
    assert!(c.rows(&rm).await.contains(&("b".into(), 2, 1)));

    probe.stop_failing();
    let report = engine.sync_all().await.unwrap();
    assert!(report.failures.is_empty());
    assert_eq!(c.cp(&rm, "a").await, Some((1, 6)));
}

// Criterion 12: two engines on separate stores over one database.
pub async fn two_engines_process_the_same_event_once<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (ev1, ev2) = (c.b.events().await, c.b.events().await);
    let (rm1, rm2) = (c.b.read_models().await, c.b.read_models().await);
    let (p1, p2) = (c.probe(1).counting(), c.probe(1).counting());
    let e1 = c.engine(&ev1, vec![(p1.clone(), rm1.clone())]);
    let e2 = c.engine(&ev2, vec![(p2.clone(), rm2.clone())]);
    for sequence in 1..=6 {
        c.append(
            &ev1,
            "a",
            &[(sequence, if sequence == 1 { 'c' } else { 'r' })],
        )
        .await;
        let event = c.load(&ev1, "a", sequence).await;
        let (left, right) = tokio::join!(e1.process(&event), e2.process(&event));
        left.unwrap();
        right.unwrap();
        assert_eq!(c.cp(&rm1, "a").await, Some((1, sequence)));
    }
    let counter = rm1.get(&c.table, "counter").await.unwrap().unwrap();
    assert_eq!(counter["version"], 6, "each event counted once");
}

// Criterion 13.
pub async fn two_engines_sync_a_pending_rebuild_once<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    // First sync: events and no checkpoints.
    let events = c.b.events().await;
    c.seed(&events).await;
    let (ev1, ev2) = (c.b.events().await, c.b.events().await);
    let (rm1, rm2) = (c.b.read_models().await, c.b.read_models().await);
    let (p1, p2) = (c.probe(1), c.probe(1));
    let e1 = c.engine(&ev1, vec![(p1.clone(), rm1.clone())]);
    let e2 = c.engine(&ev2, vec![(p2.clone(), rm2.clone())]);
    let (left, right) = tokio::join!(e1.sync_all(), e2.sync_all());
    let (left, right) = (left.unwrap(), right.unwrap());
    let rebuilt = [&left, &right]
        .iter()
        .filter(|r| !r.rebuilt.is_empty())
        .count();
    assert!(rebuilt <= 1, "at most one engine reports the rebuild");
    assert!(left.failures.is_empty() && right.failures.is_empty());
    let rows = c.rows(&rm1).await;
    assert_eq!(
        rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    assert_eq!(c.cp(&rm1, "a").await, Some((1, 2)));
    assert_eq!(c.cp(&rm1, "c").await, Some((1, 3)));
    assert_eq!(
        rm1.checkpoint_versions(&c.name).await.unwrap(),
        Some((1, 1))
    );

    // Version bump: both engines at version 2 at once.
    let (q1, q2) = (c.probe(2), c.probe(2));
    let e1 = c.engine(&ev1, vec![(q1.clone(), rm1.clone())]);
    let e2 = c.engine(&ev2, vec![(q2.clone(), rm2.clone())]);
    let (left, right) = tokio::join!(e1.sync_all(), e2.sync_all());
    let (left, right) = (left.unwrap(), right.unwrap());
    let rebuilt = [&left, &right]
        .iter()
        .filter(|r| !r.rebuilt.is_empty())
        .count();
    assert!(rebuilt <= 1, "at most one engine reports the rebuild");
    let rows = c.rows(&rm1).await;
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|r| r.2 == 2));
    assert_eq!(
        rm1.checkpoint_versions(&c.name).await.unwrap(),
        Some((2, 2))
    );
    assert_eq!(c.cp(&rm1, "a").await, Some((2, 2)));
}

// Criterion 14.
pub async fn a_checkpoint_from_a_newer_projector_is_refused<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, probe) = c.synced(1).await;
    c.append(&events, "a", &[(4, 'r')]).await;
    c.forge(&rm, "a", (1, 2), (2, 3)).await;
    let before = c.rows(&rm).await;
    probe.forget();
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);
    let a4 = c.load(&events, "a", 4).await;

    assert!(matches!(
        engine.process(&a4).await,
        Err(ProjectionError::VersionAhead {
            stored: 2,
            current: 1,
            ..
        })
    ));
    assert!(matches!(
        engine.process_external_delivery(&a4).await,
        Err(ExternalProjectionError::Projection(_))
    ));
    assert_eq!(probe.apply_count(), 0);
    assert_eq!(c.rows(&rm).await, before);
    assert_eq!(c.cp(&rm, "a").await, Some((2, 3)), "nothing was written");
}

// Criterion 14, sync half: an older projector leaves newer checkpoints alone,
// at sync and at the reset's compare-and-set.
pub async fn sync_reports_a_newer_checkpoint_version_as_a_failure<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, probe) = c.synced(1).await;
    // `b` has a pending event, so a catch-up would write if it ran.
    c.append(&events, "b", &[(2, 'r')]).await;
    c.forge(&rm, "a", (1, 2), (2, 3)).await;
    let before = c.rows(&rm).await;
    probe.forget();
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);
    let report = engine.sync_all().await.unwrap();
    assert!(
        report.rebuilt.is_empty(),
        "an older projector must not rebuild over newer rows"
    );
    assert_eq!(report.caught_up_events, 0, "{report:?}");
    assert_eq!(report.failures.len(), 1, "{report:?}");
    let failure = &report.failures[0];
    assert_eq!(failure.projection, c.name);
    assert_eq!(failure.aggregate, None);
    assert!(
        failure.error.contains("version 2") && failure.error.contains("version 1"),
        "{}",
        failure.error
    );
    assert_eq!(probe.apply_count(), 0);
    assert_eq!(c.rows(&rm).await, before);
    assert_eq!(c.cp(&rm, "a").await, Some((2, 3)));
    assert_eq!(c.cp(&rm, "b").await, Some((1, 1)));
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), Some((1, 2)));

    // The backend refuses the same reset even when a stale read let it through.
    let error = rm
        .commit_batch(ReadModelBatch {
            reset: Some(ProjectionReset {
                projection: c.name.clone(),
                table: c.table.clone(),
                version: 1,
                condition: ResetCondition::UnlessBuilt,
            }),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(error.is_conflict(), "{error}");
    assert_eq!(c.rows(&rm).await, before);
    assert_eq!(c.cp(&rm, "a").await, Some((2, 3)));
}

// Criterion 15.
pub async fn live_path_keeps_the_older_version_and_the_next_sync_rebuilds<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    c.append(&events, "a", &[(4, 'r')]).await;
    let v2 = c.probe(2);
    let engine = c.engine(&events, vec![(v2.clone(), rm.clone())]);
    engine
        .process(&c.load(&events, "a", 4).await)
        .await
        .unwrap();
    assert_eq!(
        c.cp(&rm, "a").await,
        Some((1, 4)),
        "the live path keeps the existing, older version"
    );
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), Some((1, 1)));
    let report = engine.sync_all().await.unwrap();
    assert_eq!(report.rebuilt, std::slice::from_ref(&c.name));
    assert_eq!(c.cp(&rm, "a").await, Some((2, 4)));
    assert!(c.rows(&rm).await.iter().all(|r| r.2 == 2));
}

// Criterion 16 (duplicate names).
pub async fn duplicate_projection_names_fail_before_any_write<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let events = c.b.events().await;
    let rm = c.b.read_models().await;
    c.seed(&events).await;
    let engine = c.engine(
        &events,
        vec![(c.probe(1), rm.clone()), (c.probe(1), rm.clone())],
    );
    assert!(engine.sync_all().await.is_err());
    assert!(c.rows(&rm).await.is_empty());
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), None);
}

// Criterion 18.
pub async fn non_checkpointed_projections_are_cleared_and_replayed<B: Backend>(b: B) {
    let _full_scan = FULL_SCAN.lock().await;
    let c = Ctx::new(b).await;
    let events = c.b.events().await;
    let rm = c.b.read_models().await;
    c.seed(&events).await;
    let plain = Plain {
        name: format!("Plain_{}", c.name),
        handles: c.handles(),
        handled: Arc::default(),
        cleared: Arc::default(),
    };
    let (handled, cleared, name) = (
        plain.handled.clone(),
        plain.cleared.clone(),
        plain.name.clone(),
    );
    let mut engine = ProjectionEngine::new(Box::new(events.clone()));
    engine.register(Box::new(plain));
    for round in 1..=2 {
        let report = engine.sync_all().await.unwrap();
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        assert_eq!(
            cleared.load(Ordering::SeqCst),
            round,
            "cleared at every sync"
        );
        assert_eq!(handled.lock().unwrap().len(), 5 * round, "replayed in full");
    }
    handled.lock().unwrap().clear();
    engine
        .process(&c.load(&events, "a", 2).await)
        .await
        .unwrap();
    assert_eq!(
        handled.lock().unwrap().len(),
        1,
        "handled exactly as before"
    );
    assert_eq!(rm.checkpoint_versions(&name).await.unwrap(), None);
    assert_eq!(c.cp(&rm, "a").await, None);
}

// Criterion 20.
pub async fn rebuild_all_and_rebuild_projection_always_rebuild<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, probe) = c.synced(1).await;
    rm.upsert(Upsert::new(
        &c.table,
        "marker",
        json!({"id": "marker", "version": 1, "gen": 99}),
    ))
    .await
    .unwrap();
    probe.forget();
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);
    engine.rebuild_all().await.unwrap();
    assert_eq!(probe.apply_count(), 5, "rebuilt although nothing changed");
    assert_eq!(c.rows(&rm).await.len(), 3, "the stray row is gone");
    assert_eq!(c.cp(&rm, "c").await, Some((1, 3)));

    let v2 = c.probe(2);
    let engine = c.engine(&events, vec![(v2.clone(), rm.clone())]);
    engine.rebuild_projection(&c.name).await.unwrap();
    assert_eq!(v2.apply_count(), 5);
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), Some((2, 2)));
    assert!(engine.sync_all().await.unwrap().rebuilt.is_empty());
}

// Criterion 21.
pub async fn a_tampered_event_past_a_checkpoint_fails_sync<B: Backend>(b: B) {
    if !B::INTEGRITY {
        return;
    }
    let _full_scan = FULL_SCAN.lock().await;
    let c = Ctx::new(b).await;
    let (events, rm, probe) = c.synced(1).await;
    c.append(&events, "a", &[(4, 'i'), (5, 'r')]).await;
    let set_payload = |payload: &str| {
        format!(
            "UPDATE events SET payload = '{payload}' WHERE aggregate_type = '{}' \
             AND aggregate_id = 'a' AND sequence = 5",
            c.agg
        )
    };
    c.b.exec(&set_payload("{\"n\": 999}")).await;
    let before = c.rows(&rm).await;
    probe.forget();
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);
    assert!(
        engine.sync_all().await.is_err(),
        "tampering must not be projected"
    );
    assert_eq!(probe.apply_count(), 0);
    assert_eq!(c.rows(&rm).await, before);
    assert_eq!(c.cp(&rm, "a").await, Some((1, 2)));
    // Restore the event so the shared database verifies again.
    c.b.exec(&set_payload("{\"n\":5}")).await;
    assert!(c
        .engine(&events, vec![(c.probe(1), rm.clone())])
        .sync_all()
        .await
        .is_ok());
}

// Review F4: a live write after a failed first rebuild creates a checkpoint
// row at the current version, but the projection was never built: the next
// sync must still rebuild it.
pub async fn a_live_write_after_a_failed_first_rebuild_still_rebuilds<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let events = c.b.events().await;
    let rm = c.b.read_models().await;
    c.seed(&events).await;
    let probe = c.probe(1);
    probe.fail_at("c", 3);
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);
    let report = engine.sync_all().await.unwrap();
    assert!(report.rebuilt.is_empty(), "{report:?}");
    assert_eq!(report.failures.len(), 1, "{report:?}");
    assert!(
        c.rows(&rm).await.is_empty(),
        "the failed rebuild committed nothing"
    );

    probe.stop_failing();
    c.append(&events, "a", &[(4, 'r')]).await;
    engine
        .process(&c.load(&events, "a", 4).await)
        .await
        .unwrap();
    assert_eq!(c.cp(&rm, "a").await, Some((1, 4)));
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), Some((1, 1)));
    assert_eq!(
        rm.checkpoint(&CheckpointKey::projection_marker(&c.name))
            .await
            .unwrap(),
        None,
        "the live path never writes the marker"
    );

    probe.forget();
    let report = engine.sync_all().await.unwrap();
    assert_eq!(
        report.rebuilt,
        std::slice::from_ref(&c.name),
        "rows from the live path are not a build"
    );
    assert_eq!(c.cp(&rm, "a").await, Some((1, 4)));
    assert_eq!(c.cp(&rm, "c").await, Some((1, 3)));
    assert_eq!(c.rows(&rm).await.len(), 3);
    assert!(engine.sync_all().await.unwrap().rebuilt.is_empty());
}

// Review F5 and criteria 3 and 13: a projection with no handled events yet is
// built once, and later syncs only catch up.
pub async fn an_empty_projection_is_built_once<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let events = c.b.events().await;
    let rm = c.b.read_models().await;
    let probe = c.probe(1);
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);
    let first = engine.sync_all().await.unwrap();
    assert_eq!(first.rebuilt, std::slice::from_ref(&c.name));
    assert_eq!(
        rm.checkpoint(&CheckpointKey::projection_marker(&c.name))
            .await
            .unwrap(),
        Some(Checkpoint {
            version: 1,
            last_sequence: 0
        }),
        "the rebuild wrote the marker"
    );
    assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), None);
    let second = engine.sync_all().await.unwrap();
    assert!(second.rebuilt.is_empty(), "{second:?}");
    assert!(second.failures.is_empty(), "{second:?}");

    // Two engines start at once on an empty log that was never built.
    let c = Ctx::new(c.b).await;
    let (ev1, ev2) = (c.b.events().await, c.b.events().await);
    let (rm1, rm2) = (c.b.read_models().await, c.b.read_models().await);
    let e1 = c.engine(&ev1, vec![(c.probe(1), rm1.clone())]);
    let e2 = c.engine(&ev2, vec![(c.probe(1), rm2.clone())]);
    let (left, right) = tokio::join!(e1.sync_all(), e2.sync_all());
    let (left, right) = (left.unwrap(), right.unwrap());
    let rebuilt = [&left, &right]
        .iter()
        .filter(|r| !r.rebuilt.is_empty())
        .count();
    assert!(rebuilt <= 1, "{left:?} {right:?}");
    assert!(left.failures.is_empty() && right.failures.is_empty());
    assert!(e1.sync_all().await.unwrap().rebuilt.is_empty());
}

/// An event store that, on the first catch-up read, returns only events past
/// each aggregate's checkpoint (as the SQL stores do) and then lowers those
/// checkpoints with `lower`, like a concurrent reset committing between the
/// read and the catch-up transaction. Every catch-up read also leaves out the
/// `(aggregate id, sequence)` events in `hide`, as a paged read whose ranges
/// were filtered against different checkpoints can.
pub struct LoweringEvents<E> {
    inner: E,
    read_models: Rm,
    lower: Mutex<Option<ReadModelBatch>>,
    hide: Vec<(String, i64)>,
}

#[async_trait]
impl<E: EventStore> EventStore for LoweringEvents<E> {
    async fn append(
        &self,
        aggregate_id: &str,
        version_check: VersionCheck,
        events: Vec<Event>,
    ) -> arc_core::event_store::EventStoreResult<()> {
        self.inner.append(aggregate_id, version_check, events).await
    }
    async fn load(
        &self,
        aggregate_id: &str,
    ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
        self.inner.load(aggregate_id).await
    }
    async fn load_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
        self.inner.load_stream(aggregate_type, aggregate_id).await
    }
    async fn load_event(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        sequence: i64,
    ) -> arc_core::event_store::EventStoreResult<Option<Event>> {
        self.inner
            .load_event(aggregate_type, aggregate_id, sequence)
            .await
    }
    async fn load_from(
        &self,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
        self.inner.load_from(aggregate_id, from_sequence).await
    }
    async fn load_stream_from(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        from_sequence: i64,
    ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
        self.inner
            .load_stream_from(aggregate_type, aggregate_id, from_sequence)
            .await
    }
    async fn stream_all(&self, from: i64) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
        self.inner.stream_all(from).await
    }
    async fn stream_for_projection(
        &self,
        event_types: &[String],
        read: ProjectionRead<'_>,
    ) -> arc_core::event_store::EventStoreResult<Vec<Event>> {
        let mut events = self.inner.stream_for_projection(event_types, read).await?;
        let ProjectionRead::AfterCheckpoints { projection } = read else {
            return Ok(events);
        };
        events.retain(|event| {
            !self
                .hide
                .contains(&(event.aggregate_id.clone(), event.sequence))
        });
        let Some(lower) = self.lower.lock().unwrap().take() else {
            return Ok(events);
        };
        let mut kept = Vec::new();
        for event in events.drain(..) {
            let key = CheckpointKey::new(projection, &event.aggregate_type, &event.aggregate_id);
            let last = self
                .read_models
                .checkpoint(&key)
                .await
                .unwrap()
                .map_or(0, |cp| cp.last_sequence);
            if event.sequence > last {
                kept.push(event);
            }
        }
        self.read_models.commit_batch(lower).await.unwrap();
        Ok(kept)
    }
    async fn get_version(
        &self,
        aggregate_id: &str,
    ) -> arc_core::event_store::EventStoreResult<i64> {
        self.inner.get_version(aggregate_id).await
    }
}

// Review F3: catch-up read past checkpoint 2, then a concurrent reset lowered
// it to 1. The event in between must still be applied, not skipped forever.
pub async fn catch_up_fills_events_below_the_read_when_a_checkpoint_was_lowered<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    c.append(&events, "a", &[(4, 'r'), (5, 'r')]).await;
    let checkpoint = |id: &str, last_sequence| CheckpointWrite {
        key: c.key(id),
        expected: None,
        next: Checkpoint {
            version: 1,
            last_sequence,
        },
    };
    let row = |id: &str, version| {
        arc_core::read_model_store::RowOp::Upsert(Upsert::new(
            &c.table,
            id,
            json!({"id": id, "version": version, "gen": 1}),
        ))
    };
    // A rebuild that had read only `a`'s first event.
    let lower = ReadModelBatch {
        reset: Some(ProjectionReset {
            projection: c.name.clone(),
            table: c.table.clone(),
            version: 1,
            condition: ResetCondition::Always,
        }),
        checkpoints: vec![checkpoint("a", 1), checkpoint("b", 1), checkpoint("c", 3)],
        ops: vec![row("a", 1), row("b", 1), row("c", 3)],
    };
    let lowering = LoweringEvents {
        inner: events.clone(),
        read_models: rm.clone(),
        lower: Mutex::new(Some(lower)),
        hide: Vec::new(),
    };
    let probe = c.probe(1);
    let mut engine = ProjectionEngine::new(Box::new(lowering));
    engine.register_projector(Box::new(probe.clone()), rm.clone(), c.table.clone());
    let report = engine.sync_all().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
    assert!(report.rebuilt.is_empty(), "{report:?}");
    assert_eq!(
        probe.applied(),
        names(&[("a", 2), ("a", 4), ("a", 5)]),
        "event 2 sits between the lowered checkpoint and the read; it is loaded and applied first"
    );
    assert_eq!(report.caught_up_events, 3);
    assert_eq!(c.cp(&rm, "a").await, Some((1, 5)));
}

// Round 7: a catch-up read with a hole in the middle of an aggregate's events
// past its checkpoint (a paged read's ranges filtered against different
// checkpoints). The read only selects the aggregate; its events are reloaded
// from the checkpoint, so the hidden ones are applied and the checkpoint never
// moves past an event that was not.
pub async fn catch_up_reloads_an_aggregate_whose_read_has_a_hole<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    c.append(
        &events,
        "a",
        &[(4, 'r'), (5, 'r'), (6, 'r'), (7, 'r'), (8, 'r'), (9, 'r')],
    )
    .await;
    let holey = LoweringEvents {
        inner: events.clone(),
        read_models: rm.clone(),
        lower: Mutex::new(None),
        hide: names(&[("a", 6), ("a", 7)]),
    };
    let probe = c.probe(1);
    let mut engine = ProjectionEngine::new(Box::new(holey));
    engine.register_projector(Box::new(probe.clone()), rm.clone(), c.table.clone());
    let report = engine.catch_up_all().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
    assert_eq!(
        probe.applied(),
        names(&[("a", 4), ("a", 5), ("a", 6), ("a", 7), ("a", 8), ("a", 9)]),
        "the events missing from the read are loaded and applied in order"
    );
    assert_eq!(report.caught_up_events, 6);
    assert_eq!(c.cp(&rm, "a").await, Some((1, 9)));
    assert_eq!(engine.catch_up_all().await.unwrap().caught_up_events, 0);
}

// Review F6 and criterion 21: a handled event past the checkpoint retyped to
// an unhandled type is skipped by the type-filtered read; its signature must
// still be checked, so sync fails instead of passing over it.
pub async fn a_handled_event_retyped_past_a_checkpoint_fails_sync<B: Backend>(b: B) {
    if !B::INTEGRITY {
        return;
    }
    let _full_scan = FULL_SCAN.lock().await;
    let c = Ctx::new(b).await;
    let (events, rm, probe) = c.synced(1).await;
    c.append(&events, "a", &[(4, 'r'), (5, 'r')]).await;
    let set_type = |event_type: &str| {
        format!(
            "UPDATE events SET event_type = '{event_type}' WHERE aggregate_type = '{}' \
             AND aggregate_id = 'a' AND sequence = 4",
            c.agg
        )
    };
    c.b.exec(&set_type(&c.ignored)).await;
    let before = c.rows(&rm).await;
    probe.forget();
    let engine = c.engine(&events, vec![(probe.clone(), rm.clone())]);
    let result = engine.sync_all().await;
    // Restore the event first, so the shared database verifies again.
    c.b.exec(&set_type(&c.renamed)).await;
    assert!(
        result.is_err(),
        "a retyped event must not be passed over: {result:?}"
    );
    assert_eq!(probe.apply_count(), 0);
    assert_eq!(c.rows(&rm).await, before);
    assert_eq!(c.cp(&rm, "a").await, Some((1, 2)));
    let report = engine.sync_all().await.unwrap();
    assert_eq!(report.caught_up_events, 2);
    assert_eq!(c.cp(&rm, "a").await, Some((1, 5)));
}

// Criterion 22.
pub async fn read_model_transaction_overlays_and_drops_cleanly<B: Backend>(b: B) {
    use arc_core::read_model_store::ReadModelTransaction;
    let c = Ctx::new(b).await;
    let rm = c.b.read_models().await;
    let row = |id: &str, v: i64| json!({"id": id, "version": v, "gen": 1});
    rm.upsert(Upsert::new(&c.table, "x", row("x", 1)))
        .await
        .unwrap();
    rm.upsert(Upsert::new(&c.table, "y", row("y", 1)))
        .await
        .unwrap();

    {
        let tx = ReadModelTransaction::begin(&*rm).unwrap();
        tx.upsert(Upsert::new(&c.table, "z", row("z", 1)))
            .await
            .unwrap();
        tx.upsert(Upsert::new(&c.table, "x", row("x", 2)))
            .await
            .unwrap();
        tx.delete(&c.table, "y").await.unwrap();
        assert_eq!(tx.get(&c.table, "x").await.unwrap().unwrap()["version"], 2);
        assert_eq!(tx.get(&c.table, "y").await.unwrap(), None, "tombstone");
        assert!(tx.get(&c.table, "z").await.unwrap().is_some());
        let mut ids: Vec<String> = tx
            .list(&c.table)
            .await
            .unwrap()
            .iter()
            .map(|r| r["id"].as_str().unwrap().to_string())
            .collect();
        ids.sort();
        assert_eq!(ids, ["x", "z"]);
        assert_eq!(
            tx.find_by(&c.table, "id", &json!("z")).await.unwrap().len(),
            1
        );
        assert!(tx
            .find_by(&c.table, "id", &json!("y"))
            .await
            .unwrap()
            .is_empty());
        assert!(tx
            .collection(&c.table, &CollectionQuery::new(10, 0).unwrap())
            .await
            .is_err());
        // Dropped without commit.
    }
    assert_eq!(
        c.rows(&rm).await,
        vec![("x".into(), 1, 1), ("y".into(), 1, 1)]
    );

    let tx = ReadModelTransaction::begin(&*rm).unwrap();
    tx.truncate(&c.table).await.unwrap();
    assert!(tx.list(&c.table).await.unwrap().is_empty());
    tx.upsert(Upsert::new(&c.table, "n", row("n", 1)))
        .await
        .unwrap();
    assert_eq!(c.rows_via(&tx).await.len(), 1);
    assert_eq!(c.rows(&rm).await.len(), 2, "still invisible before commit");
    tx.commit().await.unwrap();
    assert_eq!(c.rows(&rm).await, vec![("n".into(), 1, 1)]);
}

impl<B: Backend> Ctx<B> {
    async fn rows_via(&self, store: &dyn ReadModelStore) -> Vec<Row3> {
        store
            .list(&self.table)
            .await
            .unwrap()
            .iter()
            .map(|r| (r["id"].as_str().unwrap().to_string(), 0, 0))
            .collect()
    }
}

impl<B: Backend> Ctx<B> {
    /// Rebuild the seeded projection at `newer` with a newer projector, as an
    /// up-to-date instance's startup would (marker, rows and checkpoints at
    /// `newer`). Returns the rows it left.
    pub async fn rebuilt_by_newer(&self, events: &B::Events, rm: &Rm, newer: i64) -> Vec<Row3> {
        let report = self
            .engine(events, vec![(self.probe(newer), rm.clone())])
            .sync_all()
            .await
            .unwrap();
        assert_eq!(report.rebuilt, std::slice::from_ref(&self.name));
        assert_eq!(
            rm.checkpoint_versions(&self.name).await.unwrap(),
            Some((newer, newer))
        );
        self.rows(rm).await
    }
}

// Round 3, N1 (a, b): after a newer projector rebuilt the projection, an older
// instance's in-process live path skips the event (Ok, nothing written) while
// the retrying paths still refuse it.
pub async fn the_in_process_live_path_skips_an_aggregate_a_newer_projector_owns<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    let before = c.rebuilt_by_newer(&events, &rm, 2).await;
    c.append(&events, "a", &[(4, 'r')]).await;
    let a4 = c.load(&events, "a", 4).await;
    let older = c.probe(1);
    let engine = c.engine(&events, vec![(older.clone(), rm.clone())]);

    engine.process_live(&a4).await.unwrap();
    assert_eq!(older.apply_count(), 0, "nothing applied");
    assert_eq!(c.rows(&rm).await, before, "no read-model write");
    assert_eq!(c.cp(&rm, "a").await, Some((2, 2)), "no checkpoint write");

    assert!(matches!(
        engine.process(&a4).await,
        Err(ProjectionError::VersionAhead {
            stored: 2,
            current: 1,
            ..
        })
    ));
    assert!(matches!(
        engine.process_external_delivery(&a4).await,
        Err(ExternalProjectionError::Projection(_))
    ));
    assert_eq!(older.apply_count(), 0);
    assert_eq!(c.cp(&rm, "a").await, Some((2, 2)));
}

// Round 3, N1 (c): the operator switch rebuilds a rolled-back projection at
// the running version, replacing the newer rows, and live processing works
// again afterwards.
pub async fn a_forced_rebuild_recovers_a_rolled_back_projector<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    c.rebuilt_by_newer(&events, &rm, 2).await;
    c.append(&events, "a", &[(4, 'r')]).await;
    let older = c.probe(1);
    let engine = c.engine(&events, vec![(older.clone(), rm.clone())]);

    // Without the switch the older instance leaves it alone.
    let report = engine.sync_all().await.unwrap();
    assert!(report.rebuilt.is_empty());
    assert_eq!(report.failures.len(), 1, "{report:?}");
    assert!(c.rows(&rm).await.iter().all(|r| r.2 == 2));

    // Unknown names are ignored by one engine (serve checks them).
    let report = engine
        .sync_all_with(&ForcedRebuild::parse(&format!("Other_{}", c.name)))
        .await
        .unwrap();
    assert!(report.rebuilt.is_empty());

    for selection in [c.name.clone(), "all".to_string()] {
        older.forget();
        let report = engine
            .sync_all_with(&ForcedRebuild::parse(&selection))
            .await
            .unwrap();
        assert_eq!(report.rebuilt, std::slice::from_ref(&c.name), "{selection}");
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        assert_eq!(older.apply_count(), 6, "every handled event replayed");
        let rows = c.rows(&rm).await;
        assert_eq!(rows.len(), 3);
        assert!(
            rows.iter().all(|r| r.2 == 1),
            "rows rewritten by v1: {rows:?}"
        );
        assert_eq!(rm.checkpoint_versions(&c.name).await.unwrap(), Some((1, 1)));
        assert_eq!(c.cp(&rm, "a").await, Some((1, 4)));
    }

    c.append(&events, "a", &[(5, 'r')]).await;
    engine
        .process(&c.load(&events, "a", 5).await)
        .await
        .unwrap();
    assert_eq!(c.cp(&rm, "a").await, Some((1, 5)));
    let report = engine.sync_all().await.unwrap();
    assert!(report.rebuilt.is_empty(), "built at v1 now: {report:?}");
    assert!(report.failures.is_empty(), "{:?}", report.failures);
}

// Round 3, N2: an aggregate with no checkpoint is checked against the marker,
// so an older projector does not start a row under a newer rebuild.
pub async fn a_new_aggregate_under_a_newer_marker_is_not_written<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let events = c.b.events().await;
    let rm = c.b.read_models().await;
    c.seed(&events).await;
    let before = c.rebuilt_by_newer(&events, &rm, 2).await;
    c.append(&events, "n", &[(1, 'c')]).await;
    let n1 = c.load(&events, "n", 1).await;
    let older = c.probe(1);
    let engine = c.engine(&events, vec![(older.clone(), rm.clone())]);

    assert!(matches!(
        engine.process(&n1).await,
        Err(ProjectionError::VersionAhead {
            stored: 2,
            current: 1,
            ..
        })
    ));
    assert!(matches!(
        engine.process_external_delivery(&n1).await,
        Err(ExternalProjectionError::Projection(_))
    ));
    engine.process_live(&n1).await.unwrap();
    assert_eq!(older.apply_count(), 0);
    assert_eq!(c.rows(&rm).await, before, "no row for the new aggregate");
    assert_eq!(c.cp(&rm, "n").await, None, "no checkpoint for it either");

    // The up-to-date projector still takes it.
    let newer = c.probe(2);
    c.engine(&events, vec![(newer, rm.clone())])
        .process(&n1)
        .await
        .unwrap();
    assert_eq!(c.cp(&rm, "n").await, Some((2, 1)));
}

// Follow-up (ADR 0006 open question 3): the periodic catch-up pass of an
// up-to-date engine applies events an older instance skipped, for an
// existing aggregate and for a new one, without rebuilding; the older
// engine's pass leaves the projection alone.
pub async fn the_catch_up_pass_applies_skipped_events_without_rebuilding<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let (events, rm, _) = c.synced(1).await;
    let before = c.rebuilt_by_newer(&events, &rm, 2).await;
    c.append(&events, "a", &[(4, 'r')]).await;
    c.append(&events, "n", &[(1, 'c')]).await;
    let older = c.probe(1);
    let older_engine = c.engine(&events, vec![(older.clone(), rm.clone())]);
    for (id, sequence) in [("a", 4), ("n", 1)] {
        older_engine
            .process_live(&c.load(&events, id, sequence).await)
            .await
            .unwrap();
    }
    assert_eq!(c.rows(&rm).await, before, "the older instance skipped both");

    let report = older_engine.catch_up_all().await.unwrap();
    assert_eq!(report.caught_up_events, 0);
    assert_eq!(report.failures.len(), 1, "{report:?}");
    assert!(report.failures[0].aggregate.is_none());
    assert_eq!(older.apply_count(), 0);
    assert_eq!(c.rows(&rm).await, before);

    let newer = c.probe(2);
    let newer_engine = c.engine(&events, vec![(newer.clone(), rm.clone())]);
    let report = newer_engine.catch_up_all().await.unwrap();
    assert!(report.rebuilt.is_empty(), "{report:?}");
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(report.caught_up_events, 2);
    assert_eq!(newer.apply_count(), 2, "only the skipped events");
    assert_eq!(c.cp(&rm, "a").await, Some((2, 4)));
    assert_eq!(c.cp(&rm, "n").await, Some((2, 1)));
    assert_eq!(c.rows(&rm).await.len(), before.len() + 1);

    let report = newer_engine.catch_up_all().await.unwrap();
    assert_eq!(report.caught_up_events, 0, "nothing is applied twice");
    assert_eq!(newer.apply_count(), 2);
}

// Round 3, N3: an empty aggregate type or id collides with the reserved
// projection marker, so every store refuses it at append.
pub async fn an_event_with_a_blank_stream_identity_is_refused<B: Backend>(b: B) {
    let c = Ctx::new(b).await;
    let events = c.b.events().await;
    let id = format!("blank_{}", c.name);
    for (aggregate_type, aggregate_id) in [
        ("", id.as_str()),
        ("  ", id.as_str()),
        (c.agg.as_str(), " "),
    ] {
        let mut event = c.ev(aggregate_id, 1, 'c');
        event.aggregate_type = aggregate_type.to_string();
        let error = events
            .append_to(
                aggregate_type,
                aggregate_id,
                VersionCheck::New,
                vec![event.clone()],
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                EventStoreError::InvalidStreamIdentity { event_index: 0, .. }
            ),
            "{aggregate_type:?}/{aggregate_id:?}: {error}"
        );
        assert!(error.to_string().contains("non-empty"), "{error}");
        let legacy = events
            .append(aggregate_id, VersionCheck::New, vec![event])
            .await
            .unwrap_err();
        assert!(
            matches!(legacy, EventStoreError::InvalidStreamIdentity { .. }),
            "{legacy}"
        );
        assert!(events
            .load_stream(aggregate_type, aggregate_id)
            .await
            .unwrap()
            .is_empty());
    }
    // A well-formed event on the same id is still accepted.
    c.append(&events, &id, &[(1, 'c')]).await;
}

macro_rules! checkpoint_tests {
    ($backend:ty; $($scenario:ident),+ $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $scenario() {
                match <$backend as checkpoint_scenarios::Backend>::new().await {
                    Some(backend) => checkpoint_scenarios::$scenario(backend).await,
                    None => eprintln!("skipped: no live database configured"),
                }
            }
        )+
    };
}

macro_rules! all_checkpoint_tests {
    ($backend:ty) => {
        checkpoint_tests!($backend;
            restart_keeps_and_does_not_replay_checkpointed_read_models,
            catch_up_applies_only_events_past_each_checkpoint,
            process_skips_duplicates_and_fills_gaps,
            benthos_delivery_advances_checkpoints_and_rejects_bad_events,
            unhandled_events_create_and_move_no_checkpoint,
            version_bump_rebuilds_exactly_once,
            mixed_checkpoint_versions_rebuild_once,
            rebuild_is_atomic_for_concurrent_readers,
            failed_rebuild_keeps_old_rows_and_checkpoints,
            live_path_is_atomic_when_a_projector_fails,
            failing_aggregate_mid_batch_leaves_it_unchanged_and_others_catch_up,
            two_engines_process_the_same_event_once,
            two_engines_sync_a_pending_rebuild_once,
            a_checkpoint_from_a_newer_projector_is_refused,
            sync_reports_a_newer_checkpoint_version_as_a_failure,
            live_path_keeps_the_older_version_and_the_next_sync_rebuilds,
            duplicate_projection_names_fail_before_any_write,
            non_checkpointed_projections_are_cleared_and_replayed,
            rebuild_all_and_rebuild_projection_always_rebuild,
            a_tampered_event_past_a_checkpoint_fails_sync,
            read_model_transaction_overlays_and_drops_cleanly,
            a_live_write_after_a_failed_first_rebuild_still_rebuilds,
            an_empty_projection_is_built_once,
            catch_up_fills_events_below_the_read_when_a_checkpoint_was_lowered,
            catch_up_reloads_an_aggregate_whose_read_has_a_hole,
            a_handled_event_retyped_past_a_checkpoint_fails_sync,
            the_in_process_live_path_skips_an_aggregate_a_newer_projector_owns,
            a_forced_rebuild_recovers_a_rolled_back_projector,
            a_new_aggregate_under_a_newer_marker_is_not_written,
            an_event_with_a_blank_stream_identity_is_refused,
            the_catch_up_pass_applies_skipped_events_without_rebuilding,
        );
    };
}
