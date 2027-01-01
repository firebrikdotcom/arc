//! ADR 0007 acceptance scenarios on the in-memory stores.
#[macro_use]
#[path = "support/transaction_scenarios.rs"]
mod transaction_scenarios;

use arc_core::{
    event_store::{EventStore, InMemoryEventStore},
    read_model_store::{InMemoryReadModelStore, ReadModelStore},
};
use std::sync::Arc;
use transaction_scenarios::Backend;

struct Memory {
    events: InMemoryEventStore,
    read_models: Arc<InMemoryReadModelStore>,
}

impl Backend for Memory {
    type Events = InMemoryEventStore;
    const SQL: bool = false;

    async fn new() -> Option<Self> {
        Some(Self {
            events: InMemoryEventStore::new(),
            read_models: Arc::new(InMemoryReadModelStore::new()),
        })
    }
    async fn store(&self) -> InMemoryEventStore {
        self.events.clone()
    }
    async fn signed_store(&self, _: u8) -> InMemoryEventStore {
        self.events.clone()
    }
    async fn actor_signed_store(&self, _: u8) -> InMemoryEventStore {
        self.events.clone()
    }
    async fn read_models(&self) -> Arc<dyn ReadModelStore> {
        self.read_models.clone()
    }
    async fn create_view(&self) {}
    async fn count(&self, table: &str) -> i64 {
        match table {
            "events" => self.events.stream_all(0).await.unwrap().len() as i64,
            "balances" => self.read_models.list("balances").await.unwrap().len() as i64,
            "snapshots" => {
                let mut found = 0;
                for (kind, id) in [("Account", "a"), ("Ledger", "l")] {
                    let snapshot = self.events.load_snapshot_for(kind, id).await.unwrap();
                    found += i64::from(snapshot.is_some());
                }
                found
            }
            // Not visible in the in-memory store.
            "projection_checkpoints" => 0,
            other => panic!("{other}"),
        }
    }
    async fn exec(&self, _: &str) {}
}

all_transaction_tests!(Memory);
