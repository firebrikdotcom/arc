//! A small application for the tests that run a whole server: one aggregate, one read model, on a
//! SQLite file of its own.
#![allow(dead_code)]
use actix_web::{web, HttpResponse};
use arc_core::{
    access_log::{AccessLogger, AccessedResource, PurposeOfUse, Sensitivity},
    aggregate::{Aggregate, Command},
    audit::AuditMetadata,
    command_bus::{CommandBus, CommandContext},
    event::{Event, NewEvent},
    event_store::{EventStore, VersionCheck},
    projection::{ProjectionError, ProjectionResult, Projector},
    read_model_store::{ReadModelStore, Upsert},
};
use arc_web::helpers::access_log::{record_read, Sensitive};
use arc_web::{http::errors::AppError, ArcApp, ArcAppBuilder, Ready};
use async_trait::async_trait;
use diesel::{connection::SimpleConnection, Connection, SqliteConnection};
use serde_json::json;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{oneshot, Semaphore};

use crate::env_guard::EnvGuard;

/// For every test that sets the environment, or sends this process a signal.
pub static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Nothing takes this long. A test that waits for it fails.
pub const NEVER: Duration = Duration::from_secs(40);

pub async fn soon<T>(what: &str, future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(NEVER, future)
        .await
        .unwrap_or_else(|_| panic!("waited too long for {what}"))
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
pub struct Item {
    version: i64,
}
#[derive(Clone)]
pub struct Create(pub String);
impl Command for Create {
    fn aggregate_id(&self) -> &str {
        &self.0
    }
}
#[derive(Debug, thiserror::Error)]
#[error("item error")]
pub struct ItemError;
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
    async fn handle(&self, command: Create) -> Result<Vec<Event>, ItemError> {
        Ok(vec![created(&command.0, self.version + 1)])
    }
    fn apply(&mut self, event: &Event) {
        self.version = event.sequence;
    }
}

pub fn created(id: &str, sequence: i64) -> Event {
    Event::new(NewEvent {
        aggregate_type: "Item",
        aggregate_id: id,
        sequence,
        event_type: "Created",
        payload: json!({}),
    })
}

/// A place where code under test waits until the test lets it go on.
pub struct Gate {
    entered: Semaphore,
    opened: Semaphore,
}
impl Gate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            opened: Semaphore::new(0),
        })
    }
    pub async fn pass(&self) {
        self.entered.add_permits(1);
        self.opened.acquire().await.unwrap().forget();
    }
    /// Wait until somebody waits at the gate.
    pub async fn entered(&self) {
        soon("the gate", self.entered.acquire())
            .await
            .unwrap()
            .forget();
    }
    /// Let one through, now or later.
    pub fn open(&self) {
        self.opened.add_permits(1);
    }
}

/// Fills `items`.
#[derive(Default)]
pub struct Items {
    pub fail_for: Option<&'static str>,
    pub gate: Option<Arc<Gate>>,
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
        if let Some(gate) = &self.gate {
            gate.pass().await;
        }
        if self.fail_for == Some(event.aggregate_id.as_str()) {
            assert_ne!(event.aggregate_id, "panic", "a projector with a bug");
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

pub async fn read_item(
    id: web::Path<String>,
    store: web::Data<dyn ReadModelStore>,
) -> HttpResponse {
    match store.get("items", &id).await {
        Ok(Some(row)) => HttpResponse::Ok().json(row),
        Ok(None) => HttpResponse::NotFound().finish(),
        Err(error) => HttpResponse::InternalServerError().body(error.to_string()),
    }
}

pub async fn create_item(
    id: web::Path<String>,
    bus: web::Data<CommandBus<Item>>,
) -> Result<HttpResponse, AppError> {
    bus.dispatch(Create(id.into_inner()), CommandContext::for_actor("test"))
        .await?;
    Ok(HttpResponse::Created().finish())
}

/// `GET` and `POST /items/{id}`.
pub fn routes(cfg: &mut web::ServiceConfig) {
    cfg.route("/items/{id}", web::get().to(read_item))
        .route("/items/{id}", web::post().to(create_item));
}

pub fn app(projector: Items) -> ArcAppBuilder {
    ArcApp::builder()
        .register_aggregate::<Item>()
        .register_projector(projector, "items")
        .register_routes(routes)
}

/// `GET /audited/{id}`: a read of regulated data, which needs its access log entry.
pub fn audited_route(cfg: &mut web::ServiceConfig) {
    async fn audited(
        id: web::Path<String>,
        request: actix_web::HttpRequest,
        log: web::Data<dyn AccessLogger>,
    ) -> Result<HttpResponse, AppError> {
        let resource = AccessedResource::new("item", id.as_str(), Sensitivity::Phi);
        let data = Sensitive::phi(json!({"id": id.as_str()}));
        let purpose = PurposeOfUse::Operations;
        let read = record_read(log.get_ref(), &request, "test", resource, purpose, data).await?;
        Ok(HttpResponse::Ok().json(read.into_inner()))
    }
    cfg.route("/audited/{id}", web::get().to(audited));
}

/// `GET /slow` waits at `gate`, then answers.
pub fn slow_route(app: ArcAppBuilder, gate: &Arc<Gate>) -> ArcAppBuilder {
    async fn slow(gate: web::Data<Gate>) -> &'static str {
        gate.pass().await;
        "finished"
    }
    app.register_data(gate.clone()).register_routes(|cfg| {
        cfg.route("/slow", web::get().to(slow));
    })
}

pub const SQLITE_SCHEMA: &str = "
CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE, aggregate_type TEXT NOT NULL, aggregate_id TEXT NOT NULL, sequence BIGINT NOT NULL, event_type TEXT NOT NULL, payload TEXT NOT NULL, timestamp BIGINT NOT NULL, actor_id TEXT NOT NULL, actor_session_id TEXT, source_ip TEXT, user_agent TEXT, timestamp_utc_us BIGINT NOT NULL, causation_id TEXT, correlation_id TEXT NOT NULL, integrity_signature TEXT, integrity_key_id TEXT, UNIQUE(aggregate_type, aggregate_id, sequence));
CREATE TABLE snapshots (aggregate_type TEXT NOT NULL, aggregate_id TEXT NOT NULL, version BIGINT NOT NULL, state TEXT NOT NULL, created_at BIGINT NOT NULL, PRIMARY KEY(aggregate_type, aggregate_id));
CREATE TABLE event_publication_cursors (aggregate_type TEXT NOT NULL PRIMARY KEY, last_event_id INTEGER NOT NULL);
CREATE TABLE event_publication_acks (id INTEGER NOT NULL PRIMARY KEY);
CREATE TABLE projection_checkpoints (projection TEXT NOT NULL, version BIGINT NOT NULL, aggregate_type TEXT NOT NULL, aggregate_id TEXT NOT NULL, last_sequence BIGINT NOT NULL, PRIMARY KEY (projection, aggregate_type, aggregate_id));
CREATE TABLE jwt_sessions (jti TEXT NOT NULL PRIMARY KEY, actor_id TEXT NOT NULL, created_at_us BIGINT NOT NULL, expires_at_us BIGINT NOT NULL, revoked_at_us BIGINT);
CREATE TABLE items (id TEXT PRIMARY KEY, data TEXT NOT NULL, version BIGINT NOT NULL);
";

/// A SQLite file that is removed at the end.
pub struct Database(pub String);
impl Database {
    /// The path only: the file does not exist yet.
    pub fn missing() -> Self {
        let name = format!("arc-hooks-{}.sqlite", uuid::Uuid::new_v4());
        let path = std::env::temp_dir().join(name);
        Self(path.to_str().unwrap().to_owned())
    }
    pub fn new() -> Self {
        let database = Self::missing();
        create_sqlite(&database.0);
        database
    }
    pub fn url(&self) -> &str {
        &self.0
    }
    pub fn execute(&self, sql: &str) {
        let mut db = SqliteConnection::establish(&self.0).unwrap();
        db.batch_execute("PRAGMA busy_timeout = 5000").unwrap();
        db.batch_execute(sql).unwrap();
    }
    pub fn count(&self, table: &str) -> i64 {
        use diesel::RunQueryDsl;
        #[derive(diesel::QueryableByName)]
        struct Count {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            n: i64,
        }
        let mut db = SqliteConnection::establish(&self.0).unwrap();
        db.batch_execute("PRAGMA busy_timeout = 5000").unwrap();
        diesel::sql_query(format!("SELECT COUNT(*) AS n FROM {table}"))
            .get_result::<Count>(&mut db)
            .unwrap()
            .n
    }
    /// Store an event as another process would: nothing projects it here.
    pub async fn append(&self, id: &str) {
        let store = arc_es_sqlite::SqliteEventStore::new(&self.0).await.unwrap();
        append(&store, id).await;
    }
    pub async fn has_row(&self, id: &str) -> bool {
        let store = arc_es_sqlite::SqliteReadModelStore::new(&self.0)
            .await
            .unwrap();
        store.get("items", id).await.unwrap().is_some()
    }
}
impl Drop for Database {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0));
        }
    }
}

pub fn create_sqlite(path: &str) {
    SqliteConnection::establish(path)
        .unwrap()
        .batch_execute(SQLITE_SCHEMA)
        .unwrap();
}

pub async fn append(store: &dyn EventStore, id: &str) {
    let event = created(id, 1).with_audit(AuditMetadata::test_default());
    store
        .append_to("Item", id, VersionCheck::New, vec![event])
        .await
        .unwrap();
}

/// The environment of a server on `url`, with `more` settings. Everything else is unset.
pub fn settings(url: &str, more: &[(&str, &str)]) -> EnvGuard {
    let key = "0123456789abcdef".repeat(4);
    let mut values = vec![
        ("DATABASE_URL", Some(url)),
        ("SECRET_KEY", Some(key.as_str())),
        // A client that reads without pause is not what the limit is for.
        ("GLOBAL_RATE_LIMIT_MAX_REQUESTS", Some("1000000")),
    ];
    for name in [
        "DATABASE_DRIVER",
        "EVENT_BUS",
        "NATS_URL",
        "NATS_STREAM",
        "ACCESS_LOG_DRIVER",
        "ACCESS_LOG_REQUIRED",
        "ACCESS_LOG_SQLITE_PATH",
        "ARC_EVENT_DELIVERY",
        "ARC_BUSY_RETRY_ATTEMPTS",
        "ARC_EVENTS_APPEND_ONLY",
        "ARC_FORGETTABLE_PAYLOADS",
        "ARC_PROJECTIONS_CATCH_UP_SECS",
        "ARC_PROJECTIONS_REBUILD",
        "EVENT_INTEGRITY_KEY",
        "EVENT_INTEGRITY_SIGN_ACTOR",
    ] {
        values.push((name, None));
    }
    for (name, value) in more {
        values.retain(|(known, _)| known != name);
        values.push((name, Some(value)));
    }
    EnvGuard::new(&values)
}

pub type Serving = tokio::task::JoinHandle<io::Result<()>>;

/// A port that was free a moment ago.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Start `serve` on a free port and wait for its ready hook.
pub async fn start(app: ArcAppBuilder) -> (Serving, Ready) {
    let (send, ready) = oneshot::channel();
    let app = app.on_ready(|ready| async {
        let _ = send.send(ready);
        Ok(())
    });
    let serving = actix_web::rt::spawn(app.serve("127.0.0.1".into(), 0));
    match soon("the server to be ready", ready).await {
        Ok(ready) => (serving, ready),
        Err(_) => panic!("serve ended: {:?}", serving.await),
    }
}

/// Start `serve` without its ready hook, and wait until it answers.
pub async fn start_on_port(app: ArcAppBuilder) -> (Serving, SocketAddr) {
    let port = free_port();
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let serving = actix_web::rt::spawn(app.serve("127.0.0.1".into(), port));
    for _ in 0..1000 {
        if tokio::net::TcpStream::connect(address).await.is_ok() {
            request(address, "GET", "/items/none").await;
            return (serving, address);
        }
        assert!(!serving.is_finished(), "serve ended: {:?}", serving.await);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("serve never listened");
}

/// What `serve` returned.
pub async fn end(serving: Serving) -> io::Result<()> {
    soon("serve to return", serving).await.unwrap()
}

/// The whole response, or the error of the connection.
pub async fn try_request(address: SocketAddr, method: &str, path: &str) -> io::Result<String> {
    let mut stream = tokio::net::TcpStream::connect(address).await?;
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await?;
    Ok(response)
}

pub async fn request(address: SocketAddr, method: &str, path: &str) -> String {
    soon("a response", try_request(address, method, path))
        .await
        .unwrap()
}

/// A client that reads without pause, from the new copy when it answers, else from the old one.
pub async fn read_until(
    stop: Arc<AtomicBool>,
    copies: Arc<Mutex<Vec<SocketAddr>>>,
    path: &'static str,
) -> usize {
    let mut reads = 0;
    while !stop.load(Ordering::SeqCst) {
        let known = copies.lock().unwrap().clone();
        let mut answers = Vec::new();
        for address in known.into_iter().rev() {
            match try_request(address, "GET", path).await {
                Ok(response) if response.contains(" 200 ") => {
                    answers.clear();
                    break;
                }
                other => answers.push(format!("{address}: {other:?}")),
            }
        }
        assert!(answers.is_empty(), "no copy answered: {answers:?}");
        reads += 1;
    }
    reads
}

/// The status of a response.
pub async fn status(address: SocketAddr, method: &str, path: &str) -> u16 {
    status_of(&request(address, method, path).await)
}

pub fn status_of(response: &str) -> u16 {
    response
        .split(' ')
        .nth(1)
        .and_then(|status| status.parse().ok())
        .unwrap_or_else(|| panic!("no status in {response:?}"))
}

/// Send this process a signal, as an operator would.
#[cfg(unix)]
pub fn signal(name: &str) {
    let command = format!("kill -{name} {}", std::process::id());
    let sent = std::process::Command::new("sh")
        .args(["-c", &command])
        .status()
        .unwrap();
    assert!(sent.success());
}
