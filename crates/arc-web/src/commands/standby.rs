//! A server that waits to become the writer (`ArcAppBuilder::start_in_standby`): what it checks
//! instead of setting up, what it refuses, and its activation. `commands::lifecycle` runs it.
use crate::commands::serve::{build_session_store, sync_projections, BuiltAggregateRuntime};
use crate::helpers::access_log_config::AccessLogSettings;
use crate::helpers::config::DatabaseConfig;
use crate::helpers::es_stack::EsStores;
use crate::server::{panic_text, Control};
use crate::SchemaSetup;
use arc_core::event_store::EventStoreError;
use arc_core::projection::{ForcedRebuild, SyncFailure};
use arc_core::session::{SessionRecord, SessionStore, SessionStoreError};
use async_trait::async_trait;
use futures::FutureExt;
use std::io;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use uuid::Uuid;

/// What [`activate`] works on. The command buses, engines and stores are those that the handlers
/// have already.
#[derive(Clone)]
pub(crate) struct Activator {
    pub(crate) runtimes: Vec<BuiltAggregateRuntime>,
    pub(crate) database: DatabaseConfig,
    pub(crate) access_log: AccessLogSettings,
    pub(crate) forced: ForcedRebuild,
}

/// The part of a normal start that standby left out: set up the schemas, then sync the
/// projections. Every step can be repeated. A panic (in a projector) is an error.
pub(crate) async fn activate(activator: Activator) -> io::Result<Vec<SyncFailure>> {
    AssertUnwindSafe(async {
        for runtime in &activator.runtimes {
            runtime.set_up_schema().await?;
        }
        build_session_store(&activator.database, SchemaSetup::Run).await?;
        activator.access_log.set_up_schema().await?;
        let mut failures = Vec::new();
        for runtime in &activator.runtimes {
            let (aggregate_type, engine) = runtime.projections();
            failures.extend(sync_projections(aggregate_type, engine, &activator.forced).await?);
        }
        Ok(failures)
    })
    .catch_unwind()
    .await
    .unwrap_or_else(|panic| {
        let text = panic_text(panic.as_ref());
        Err(io::Error::other(format!("the activation panicked: {text}")))
    })
}

/// Read once through the stores of an aggregate, as its handlers will: a missing view is the
/// application's table, which no schema check knows, and the stores can be the application's too.
pub(crate) async fn probe(
    aggregate_type: &str,
    views: &[String],
    stores: &EsStores,
) -> io::Result<()> {
    const NOBODY: &str = "arc-standby-check";
    let failed = |what: &str, error: &dyn std::fmt::Display| {
        io::Error::other(format!(
            "standby cannot read {what} of aggregate {aggregate_type}: {error}"
        ))
    };
    let store = &stores.command_event_store;
    store
        .load_stream(aggregate_type, NOBODY)
        .await
        .map_err(|error| failed("the events", &error))?;
    match store.load_snapshot_for(aggregate_type, NOBODY).await {
        Ok(_) | Err(EventStoreError::Unsupported) => {}
        Err(error) => return Err(failed("the snapshots", &error)),
    }
    for view in views {
        stores
            .read_model_store
            .get(view, NOBODY)
            .await
            .map_err(|error| failed(&format!("view {view}"), &error))?;
    }
    Ok(())
}

/// Whether two paths name the same file, also when one of them does not exist yet.
pub(crate) fn same_file(one: &Path, other: &Path) -> bool {
    let resolve = |path: &Path| -> PathBuf {
        let in_parent = || {
            let parent = match path.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => parent,
                _ => Path::new("."),
            };
            Some(parent.canonicalize().ok()?.join(path.file_name()?))
        };
        path.canonicalize()
            .ok()
            .or_else(in_parent)
            .unwrap_or_else(|| path.to_owned())
    };
    resolve(one) == resolve(other)
}

/// The JWT sessions of a server in standby: tokens are checked, and nothing is written until the
/// server is the writer. `SessionStoreError` can have no variant of its own for this, but handlers
/// answer `Sink` with 503 already.
pub(crate) struct StandbySessionStore {
    pub(crate) inner: Arc<dyn SessionStore>,
    pub(crate) control: Arc<Control>,
}

impl StandbySessionStore {
    fn writable(&self) -> Result<&dyn SessionStore, SessionStoreError> {
        if self.control.refuses_writes() {
            return Err(SessionStoreError::Sink(
                "this server is in standby and refuses writes".into(),
            ));
        }
        Ok(self.inner.as_ref())
    }
}

#[async_trait]
impl SessionStore for StandbySessionStore {
    async fn record_session(&self, record: SessionRecord) -> Result<(), SessionStoreError> {
        self.writable()?.record_session(record).await
    }
    async fn is_valid(&self, jti: Uuid, now_us: i64) -> Result<bool, SessionStoreError> {
        self.inner.is_valid(jti, now_us).await
    }
    async fn revoke(&self, jti: Uuid, now_us: i64) -> Result<(), SessionStoreError> {
        self.writable()?.revoke(jti, now_us).await
    }
    async fn revoke_all_for_actor(
        &self,
        actor_id: &str,
        now_us: i64,
    ) -> Result<usize, SessionStoreError> {
        self.writable()?
            .revoke_all_for_actor(actor_id, now_us)
            .await
    }
    async fn prune_expired(&self, now_us: i64) -> Result<usize, SessionStoreError> {
        self.writable()?.prune_expired(now_us).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_the_same_by_another_path() {
        let directory = std::env::temp_dir().join(format!("arc-same-{}", Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        let file = directory.join("app.sqlite");
        let detour = directory.join("../").join(directory.file_name().unwrap());
        // Before it exists, and after.
        for _ in 0..2 {
            assert!(same_file(&file, &detour.join("app.sqlite")));
            assert!(!same_file(&file, &directory.join("log.sqlite")));
            std::fs::write(&file, "").unwrap();
        }
        std::fs::remove_dir_all(&directory).unwrap();
    }
}
