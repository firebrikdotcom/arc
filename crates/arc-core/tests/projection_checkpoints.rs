//! ADR 0006 acceptance scenarios on the in-memory stores, plus the criteria
//! that only concern the in-memory backend.
#[macro_use]
#[path = "support/checkpoint_scenarios.rs"]
mod checkpoint_scenarios;

use arc_core::{
    event_store::InMemoryEventStore,
    projection::ProjectionEngine,
    read_model_store::{InMemoryReadModelStore, ReadModelStore},
};
use checkpoint_scenarios::{Backend, Ctx, Rm};
use std::sync::Arc;

struct Memory {
    events: InMemoryEventStore,
    rm: Arc<InMemoryReadModelStore>,
}

impl Backend for Memory {
    type Events = InMemoryEventStore;
    const INTEGRITY: bool = false;
    const FILTERED_READS: bool = false;

    async fn new() -> Option<Self> {
        Some(Self {
            events: InMemoryEventStore::new(),
            rm: Arc::new(InMemoryReadModelStore::new()),
        })
    }
    async fn events(&self) -> InMemoryEventStore {
        self.events.clone()
    }
    async fn read_models(&self) -> Rm {
        self.rm.clone()
    }
    async fn fresh_read_models(&self) -> Rm {
        self.rm.clone()
    }
    async fn create_view(&self, _table: &str) {}
    async fn exec(&self, _sql: &str) {
        unreachable!("the in-memory backend has no SQL")
    }
}

ignored_checkpoint_tests!(Memory);
all_checkpoint_tests!(Memory);

/// Criterion 17: checkpoints live in the store instance; a new instance has none
/// and triggers a full rebuild.
#[tokio::test]
async fn a_new_in_memory_store_instance_rebuilds_everything() {
    let c = Ctx::new(Memory::new().await.unwrap()).await;
    let (events, rm, first) = c.synced(1).await;
    assert_eq!(first.apply_count(), 5);
    assert_eq!(c.cp(&rm, "a").await, Some((1, 2)));

    let second = c.probe(1);
    let fresh: Rm = Arc::new(InMemoryReadModelStore::new());
    let mut engine = ProjectionEngine::new(Box::new(events.clone()));
    engine.register_projector(Box::new(second.clone()), fresh.clone(), c.table.clone());
    let report = engine.sync_all().await.unwrap();
    assert_eq!(report.rebuilt, std::slice::from_ref(&c.name));
    assert_eq!(second.apply_count(), 5);
    assert_eq!(c.cp(&fresh, "a").await, Some((1, 2)));
    assert_eq!(c.rows(&fresh).await.len(), 3);

    // Same instance: the next sync only catches up.
    second.forget();
    assert!(engine.sync_all().await.unwrap().rebuilt.is_empty());
    assert_eq!(second.apply_count(), 0);
    let _ = fresh.supports_checkpoints();
}

/// Criterion 22: a store without checkpoint support refuses transactions.
#[tokio::test]
async fn a_transaction_needs_a_store_with_checkpoint_support() {
    use arc_core::read_model_store::{ReadModelError, ReadModelTransaction};
    struct NoCheckpoints;
    #[async_trait::async_trait]
    impl ReadModelStore for NoCheckpoints {
        async fn upsert(
            &self,
            _: arc_core::read_model_store::Upsert,
        ) -> Result<(), ReadModelError> {
            Ok(())
        }
        async fn delete(&self, _: &str, _: &str) -> Result<(), ReadModelError> {
            Ok(())
        }
        async fn get(&self, _: &str, _: &str) -> Result<Option<serde_json::Value>, ReadModelError> {
            Ok(None)
        }
        async fn find_by(
            &self,
            _: &str,
            _: &str,
            _: &serde_json::Value,
        ) -> Result<Vec<serde_json::Value>, ReadModelError> {
            Ok(vec![])
        }
        async fn list(&self, _: &str) -> Result<Vec<serde_json::Value>, ReadModelError> {
            Ok(vec![])
        }
        async fn collection(
            &self,
            _: &str,
            _: &arc_core::read_model_store::CollectionQuery,
        ) -> Result<arc_core::read_model_store::CollectionPage, ReadModelError> {
            Err(ReadModelError::unsupported("collection"))
        }
        async fn truncate(&self, _: &str) -> Result<(), ReadModelError> {
            Ok(())
        }
    }
    assert!(ReadModelTransaction::begin(&NoCheckpoints).is_err());
}
