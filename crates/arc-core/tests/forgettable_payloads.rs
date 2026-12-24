//! ADR 0008 acceptance scenarios on the in-memory stores.
#[macro_use]
#[path = "support/personal_scenarios.rs"]
mod personal_scenarios;

use arc_core::{
    event_store::InMemoryEventStore,
    read_model_store::{InMemoryReadModelStore, ReadModelStore},
};
use personal_scenarios::{Backend, Signing};
use std::sync::Arc;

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
    async fn store(&self, forgettable: bool, _: Signing) -> InMemoryEventStore {
        self.events.clone().with_forgettable_payloads(forgettable)
    }
    async fn read_models(&self) -> Arc<dyn ReadModelStore> {
        self.read_models.clone()
    }
    async fn tables(&self) -> Vec<String> {
        Vec::new()
    }
    async fn dump(&self, table: &str) -> String {
        panic!("{table}")
    }
    async fn exec(&self, sql: &str) {
        panic!("{sql}")
    }
}

all_personal_tests!(Memory);
