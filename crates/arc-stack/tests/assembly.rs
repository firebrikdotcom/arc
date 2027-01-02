#![cfg(feature = "sqlite")]
use arc_core::{
    aggregate::{Aggregate, Command},
    command_bus::{CommandBusError, CommandContext},
    event::{Event, NewEvent},
    projection::{ProjectionResult, Projector},
    read_model_store::ReadModelStore,
};
use arc_stack::{config::DatabaseDriver, es_stack, ProjectorReg};
use async_trait::async_trait;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Example {
    version: i64,
}
#[derive(Clone)]
struct Create;
impl Command for Create {
    fn aggregate_id(&self) -> &str {
        "example"
    }
}
#[async_trait]
impl Aggregate for Example {
    type Command = Create;
    type Event = ();
    type Error = std::io::Error;
    fn aggregate_type() -> &'static str {
        "Example"
    }
    fn version(&self) -> i64 {
        self.version
    }
    async fn handle(&self, _: Create) -> Result<Vec<Event>, std::io::Error> {
        Ok(vec![Event::new(NewEvent {
            aggregate_type: "Example",
            aggregate_id: "example",
            sequence: self.version + 1,
            event_type: "Created",
            payload: serde_json::json!({}),
        })])
    }
    fn apply(&mut self, event: &Event) {
        self.version = event.sequence;
    }
}
struct Count(Arc<AtomicUsize>);
#[async_trait]
impl Projector for Count {
    fn name(&self) -> &str {
        "count"
    }
    fn handles(&self) -> Vec<String> {
        vec!["Created".into()]
    }
    async fn apply(&self, _: &Event, _: &dyn ReadModelStore) -> ProjectionResult<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
fn create_schema(path: &std::path::Path) {
    use diesel::connection::SimpleConnection as _;
    use diesel::Connection as _;
    let mut db = diesel::SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    for statement in [
        "CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE, aggregate_type TEXT NOT NULL, aggregate_id TEXT NOT NULL, sequence BIGINT NOT NULL, event_type TEXT NOT NULL, payload TEXT NOT NULL, timestamp BIGINT NOT NULL, actor_id TEXT NOT NULL, actor_session_id TEXT, source_ip TEXT, user_agent TEXT, timestamp_utc_us BIGINT NOT NULL, causation_id TEXT, correlation_id TEXT NOT NULL, integrity_signature TEXT, integrity_key_id TEXT, UNIQUE(aggregate_type, aggregate_id, sequence))",
        "CREATE TABLE snapshots (aggregate_type TEXT NOT NULL, aggregate_id TEXT NOT NULL, version BIGINT NOT NULL, state TEXT NOT NULL, created_at BIGINT NOT NULL, PRIMARY KEY(aggregate_type, aggregate_id))",
        "CREATE TABLE items (id TEXT PRIMARY KEY, data TEXT NOT NULL, version BIGINT NOT NULL)",
        "CREATE TABLE projection_checkpoints (projection TEXT NOT NULL, version BIGINT NOT NULL, aggregate_type TEXT NOT NULL, aggregate_id TEXT NOT NULL, last_sequence BIGINT NOT NULL, PRIMARY KEY (projection, aggregate_type, aggregate_id))",
    ] {
        db.batch_execute(statement).unwrap();
    }
}

#[tokio::test]
async fn sqlite_explicit_and_environment_builds_subscribe_once_without_automatic_rebuild() {
    let path = std::env::temp_dir().join(format!("arc-stack-{}.sqlite", uuid::Uuid::new_v4()));
    create_schema(&path);
    let path_str = path.to_str().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let stack = es_stack::build_with_driver::<Example>(
        DatabaseDriver::Sqlite,
        path_str,
        vec![ProjectorReg::new(Count(count.clone()), "items")],
        None,
    )
    .await
    .unwrap();
    // Startup: the first sync builds the (empty) projection and writes its
    // marker, so later syncs only catch up.
    let report = stack.projection_engine.sync_all().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
    assert_eq!(report.rebuilt, ["count"]);
    stack
        .command_bus
        .dispatch(Create, CommandContext::for_actor("test"))
        .await
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    drop(stack);
    std::env::set_var("DATABASE_DRIVER", "sqlite");
    let stack = es_stack::build::<Example>(
        path_str,
        vec![ProjectorReg::new(Count(count.clone()), "items")],
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        count.load(Ordering::SeqCst),
        1,
        "construction must not replay events"
    );
    let report = stack.projection_engine.sync_all().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
    assert_eq!(
        count.load(Ordering::SeqCst),
        1,
        "startup sync must not re-apply checkpointed events"
    );
    drop(stack);
    std::env::remove_var("DATABASE_DRIVER");
    let _ = std::fs::remove_file(path);
}

/// A second aggregate type, for a stack of its own.
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Other(Example);
#[derive(Clone)]
struct CreateOther {
    accepted: bool,
}
impl Command for CreateOther {
    fn aggregate_id(&self) -> &str {
        "other"
    }
}
#[async_trait]
impl Aggregate for Other {
    type Command = CreateOther;
    type Event = ();
    type Error = std::io::Error;
    fn aggregate_type() -> &'static str {
        "Other"
    }
    fn version(&self) -> i64 {
        self.0.version
    }
    async fn handle(&self, command: CreateOther) -> Result<Vec<Event>, std::io::Error> {
        if !command.accepted {
            return Err(std::io::Error::other("refused"));
        }
        Ok(vec![Event::new(NewEvent {
            aggregate_type: "Other",
            aggregate_id: "other",
            sequence: self.version() + 1,
            event_type: "Created",
            payload: serde_json::json!({}),
        })])
    }
    fn apply(&mut self, event: &Event) {
        self.0.version = event.sequence;
    }
}

/// Two stacks on one database, as an application builds them, save together or not at all, and
/// each one's projector runs for its own events.
#[tokio::test]
async fn transaction_across_two_stacks() {
    let path = std::env::temp_dir().join(format!("arc-stack-{}.sqlite", uuid::Uuid::new_v4()));
    create_schema(&path);
    let url = path.to_str().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let examples = es_stack::build_with_driver::<Example>(
        DatabaseDriver::Sqlite,
        url,
        vec![ProjectorReg::new(Count(count.clone()), "items")],
        None,
    )
    .await
    .unwrap();
    examples.projection_engine.sync_all().await.unwrap();
    let others = es_stack::build_with_driver::<Other>(DatabaseDriver::Sqlite, url, vec![], None)
        .await
        .unwrap();
    let (examples, others) = (&examples.command_bus, &others.command_bus);
    let run = |accepted: bool| {
        examples.transaction(move |tx| async move {
            let context = CommandContext::for_actor("test");
            tx.dispatch(examples, Create, context.clone()).await?;
            tx.dispatch(others, CreateOther { accepted }, context)
                .await?;
            Ok::<_, CommandBusError>(())
        })
    };
    let store = examples.event_store();

    assert!(run(false).await.is_err());
    assert_eq!(store.stream_all(0).await.unwrap().len(), 0);
    assert_eq!(count.load(Ordering::SeqCst), 0);

    run(true).await.unwrap();
    assert_eq!(store.stream_all(0).await.unwrap().len(), 2);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_file(path);
}

/// What the options stand for without a change, and the one that SQLite has no use for.
#[tokio::test]
async fn default_store_options_match_build_stores() {
    use es_stack::{build_stores, build_stores_with, SchemaSetup, StoreOptions};
    let options = StoreOptions::new();
    assert_eq!(options.schema, SchemaSetup::Run);
    #[cfg(feature = "postgres")]
    {
        struct Never;
        #[async_trait]
        impl es_stack::WriteGuard for Never {
            async fn check(
                &self,
                _: &mut sqlx_postgres::PgConnection,
            ) -> arc_core::event_store::EventStoreResult<()> {
                unreachable!()
            }
        }
        assert!(options.write_guard.is_none());
        let guarded = StoreOptions::new().with_write_guard(Arc::new(Never));
        let refused = build_stores_with(DatabaseDriver::Sqlite, "unused.sqlite", guarded).await;
        let error = refused.err().expect("SQLite has no write guard");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    }
    // The same errors too.
    let (driver, url) = (DatabaseDriver::Sqlite, "/missing-directory/events.sqlite");
    let old = build_stores(driver, url).await.err().unwrap();
    let new = build_stores_with(driver, url, options).await.err().unwrap();
    assert_eq!(old.to_string(), new.to_string());
}
