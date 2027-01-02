//! Compatibility facade for the Arc-owned headless stack.
#[cfg(feature = "postgres")]
pub use arc_stack::es_stack::WriteGuard;
pub use arc_stack::es_stack::{
    apply_snapshot_policy, build, build_stores, build_stores_with, build_with_driver,
    check_store_settings, EsStack, EsStores, SchemaSetup, SharedStack, StoreOptions,
};
