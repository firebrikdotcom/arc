//! `arc serve` startup (ADR 0006 criteria 16 and 19): it catches up from
//! checkpoints instead of rebuilding, fails loudly when the migration is
//! missing, and keeps running when one aggregate cannot be projected.
use arc_core::{
    aggregate::{Aggregate, Command},
    audit::AuditMetadata,
    event::{Event, NewEvent},
    event_store::{EventStore, VersionCheck},
    projection::{ProjectionError, ProjectionResult, Projector},
    read_model_store::{ReadModelStore, Upsert},
};
use arc_es_sqlite::{SqliteEventStore, SqliteReadModelStore};
use arc_web::ArcApp;
use async_trait::async_trait;
use diesel::{connection::SimpleConnection, Connection};
use serde_json::json;

#[path = "support/env_guard.rs"]
mod env_guard;

static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Item {
    version: i64,
}
#[derive(Clone)]
struct Create(String);
impl Command for Create {
    fn aggregate_id(&self) -> &str {
        &self.0
    }
}
#[derive(Debug, thiserror::Error)]
#[error("item error")]
struct ItemError;
#[async_trait]
impl Aggregate for Item {
    type Command = Create;
    type Event = ();
    type Error = ItemError;
    fn aggregate_type() -> &'static str {
        "Item"
    }
    fn version(&self) -> i64 {
        self.version
    }
    async fn handle(&self, _: Create) -> Result<Vec<Event>, ItemError> {
        Ok(vec![])
    }
    fn apply(&mut self, event: &Event) {
        self.version = event.sequence;
    }
}

struct Items {
    fail_for: Option<&'static str>,
}
#[async_trait]
impl Projector for Items {
    fn name(&self) -> &str {
        "items"
    }
    fn handles(&self) -> Vec<String> {
        vec!["Created".into()]
    }
    async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        if self.fail_for == Some(event.aggregate_id.as_str()) {
            return Err(ProjectionError::other("cannot project this aggregate"));
        }
        store
            .upsert(Upsert::new(
                "items",
                &event.aggregate_id,
                json!({"id": event.aggregate_id, "version": event.sequence}),
            ))
            .await
            .map_err(|e| ProjectionError::other(e.to_string()))
    }
}

fn schema(with_checkpoints: bool) -> Vec<&'static str> {
    let mut statements = vec![
        "CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE, aggregate_type TEXT NOT NULL, aggregate_id TEXT NOT NULL, sequence BIGINT NOT NULL, event_type TEXT NOT NULL, payload TEXT NOT NULL, timestamp BIGINT NOT NULL, actor_id TEXT NOT NULL, actor_session_id TEXT, source_ip TEXT, user_agent TEXT, timestamp_utc_us BIGINT NOT NULL, causation_id TEXT, correlation_id TEXT NOT NULL, integrity_signature TEXT, integrity_key_id TEXT, UNIQUE(aggregate_type, aggregate_id, sequence))",
        "CREATE TABLE snapshots (aggregate_type TEXT NOT NULL, aggregate_id TEXT NOT NULL, version BIGINT NOT NULL, state TEXT NOT NULL, created_at BIGINT NOT NULL, PRIMARY KEY(aggregate_type, aggregate_id))",
        "CREATE TABLE items (id TEXT PRIMARY KEY, data TEXT NOT NULL, version BIGINT NOT NULL)",
    ];
    if with_checkpoints {
        statements.push("CREATE TABLE projection_checkpoints (projection TEXT NOT NULL, version BIGINT NOT NULL, aggregate_type TEXT NOT NULL, aggregate_id TEXT NOT NULL, last_sequence BIGINT NOT NULL, PRIMARY KEY (projection, aggregate_type, aggregate_id))");
    }
    statements
}

fn database(with_checkpoints: bool) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("arc-startup-{}.sqlite", uuid::Uuid::new_v4()));
    let mut db = diesel::SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    for statement in schema(with_checkpoints) {
        db.batch_execute(statement).unwrap();
    }
    path
}

async fn append(url: &str, id: &str, sequence: i64) {
    let event = Event::new(NewEvent {
        aggregate_type: "Item",
        aggregate_id: id,
        sequence,
        event_type: "Created",
        payload: json!({}),
    })
    .with_audit(AuditMetadata::test_default());
    let check = if sequence == 1 {
        VersionCheck::New
    } else {
        VersionCheck::Expected(sequence - 1)
    };
    SqliteEventStore::new(url)
        .await
        .unwrap()
        .append_to("Item", id, check, vec![event])
        .await
        .unwrap();
}

fn env(url: &str) -> env_guard::EnvGuard {
    env_guard::EnvGuard::new(&[
        ("DATABASE_URL", Some(url)),
        ("DATABASE_DRIVER", None),
        ("EVENT_BUS", None),
        (
            "SECRET_KEY",
            Some("0123456789012345678901234567890123456789012345678901234567890123"),
        ),
    ])
}

fn app(fail_for: Option<&'static str>) -> arc_web::ArcAppBuilder {
    ArcApp::builder()
        .register_aggregate::<Item>()
        .register_projector(Items { fail_for }, "items")
        .register_routes(|cfg| {
            cfg.route("/ping", actix_web::web::get().to(|| async { "pong" }));
        })
}

/// Start `serve`; returns the task once the port accepts connections.
async fn start(builder: arc_web::ArcAppBuilder) -> tokio::task::JoinHandle<std::io::Result<()>> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let server = actix_web::rt::spawn(async move { builder.serve("127.0.0.1".into(), port).await });
    for _ in 0..250 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            return server;
        }
        assert!(!server.is_finished(), "serve stopped: {:?}", server.await);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("serve never listened");
}

async fn row(url: &str, id: &str) -> Option<serde_json::Value> {
    SqliteReadModelStore::new(url)
        .await
        .unwrap()
        .get("items", id)
        .await
        .unwrap()
}

#[actix_web::test]
async fn serve_exits_with_the_missing_migration_named_when_the_checkpoint_table_is_absent() {
    let _lock = ENV_LOCK.lock().await;
    let path = database(false);
    let url = path.to_str().unwrap();
    let _env = env(url);
    append(url, "one", 1).await;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        app(None).serve("127.0.0.1".into(), 0),
    )
    .await
    .expect("serve must fail fast, not hang");
    let error = result
        .expect_err("serve must exit with an error")
        .to_string();
    assert!(error.contains("projection_checkpoints"), "{error}");
    assert!(error.to_lowercase().contains("migration"), "{error}");
    let _ = std::fs::remove_file(path);
}

#[actix_web::test]
async fn serve_catches_up_from_checkpoints_and_never_rebuilds_existing_read_models() {
    let _lock = ENV_LOCK.lock().await;
    let path = database(true);
    let url = path.to_str().unwrap();
    let _env = env(url);
    append(url, "one", 1).await;

    // First start: builds the read model.
    let server = start(app(None)).await;
    assert!(row(url, "one").await.is_some());
    server.abort();

    // A row the projector did not write, and an event appended while down.
    SqliteReadModelStore::new(url)
        .await
        .unwrap()
        .upsert(Upsert::new(
            "items",
            "marker",
            json!({"id": "marker", "version": 1}),
        ))
        .await
        .unwrap();
    append(url, "late", 1).await;

    // Restart: only the late event is applied; nothing is deleted or replayed.
    let server = start(app(None)).await;
    assert!(
        row(url, "marker").await.is_some(),
        "a rebuild would have deleted it"
    );
    assert!(row(url, "one").await.is_some());
    assert!(
        row(url, "late").await.is_some(),
        "the event past the checkpoint was applied"
    );
    server.abort();
    let _ = std::fs::remove_file(path);
}

#[actix_web::test]
async fn serve_keeps_running_when_one_aggregate_cannot_be_projected() {
    let _lock = ENV_LOCK.lock().await;
    let path = database(true);
    let url = path.to_str().unwrap();
    let _env = env(url);
    append(url, "good", 1).await;
    // Built once, so the next start catches up (a failing rebuild commits nothing).
    start(app(None)).await.abort();
    append(url, "bad", 1).await;
    append(url, "fine", 1).await;
    let server = start(app(Some("bad"))).await;
    assert!(!server.is_finished());
    assert!(
        row(url, "good").await.is_some(),
        "other aggregates are caught up"
    );
    assert!(row(url, "fine").await.is_some());
    assert!(
        row(url, "bad").await.is_none(),
        "the failing aggregate keeps its last state"
    );
    server.abort();
    let _ = std::fs::remove_file(path);
}

// Without the `nats` feature, `EVENT_BUS=nats` is refused before the database is opened.
#[cfg(feature = "nats")]
fn nats_env(url: &str) -> env_guard::EnvGuard {
    env_guard::EnvGuard::new(&[
        ("DATABASE_URL", Some(url)),
        ("DATABASE_DRIVER", None),
        ("EVENT_BUS", Some("nats")),
        // Nothing listens here: the bus cannot connect, so `serve` stops
        // right after the startup sync.
        ("NATS_URL", Some("nats://127.0.0.1:1")),
        (
            "SECRET_KEY",
            Some("0123456789012345678901234567890123456789012345678901234567890123"),
        ),
    ])
}

#[cfg(feature = "nats")]
async fn serve_until_it_stops(builder: arc_web::ArcAppBuilder) -> std::io::Result<()> {
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        builder.serve("127.0.0.1".into(), 0),
    )
    .await
    .expect("serve must stop: no NATS server is reachable")
}

#[cfg(feature = "nats")]
#[actix_web::test]
async fn serve_syncs_projections_at_startup_with_the_nats_bus() {
    let _lock = ENV_LOCK.lock().await;
    let path = database(true);
    let url = path.to_str().unwrap();
    let _env = nats_env(url);
    append(url, "one", 1).await;

    let error = serve_until_it_stops(app(None))
        .await
        .expect_err("no NATS server is reachable");
    assert!(
        !error.to_string().contains("projection"),
        "the bus failed, not the sync: {error}"
    );
    assert!(
        row(url, "one").await.is_some(),
        "EVENT_BUS=nats builds and catches up read models at startup"
    );

    // An event Benthos never delivered (dead-lettered) is caught up at the next start.
    append(url, "dead-lettered", 1).await;
    let _ = serve_until_it_stops(app(None)).await;
    assert!(row(url, "dead-lettered").await.is_some());
    let _ = std::fs::remove_file(path);
}

#[cfg(feature = "nats")]
#[actix_web::test]
async fn serve_with_the_nats_bus_exits_with_the_missing_migration_named() {
    let _lock = ENV_LOCK.lock().await;
    let path = database(false);
    let url = path.to_str().unwrap();
    let _env = nats_env(url);
    append(url, "one", 1).await;
    let error = serve_until_it_stops(app(None))
        .await
        .expect_err("serve must exit with an error")
        .to_string();
    assert!(error.contains("projection_checkpoints"), "{error}");
    assert!(error.to_lowercase().contains("migration"), "{error}");
    let _ = std::fs::remove_file(path);
}
