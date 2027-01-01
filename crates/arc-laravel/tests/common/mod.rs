//! Shared test application: a Laravel app on a temporary database (a SQLite file, or a fresh
//! PostgreSQL database) with Arc's provider, a `widgets` table standing in for application
//! models, and an `Account` aggregate.
//!
//! [`backend_tests!`] runs a test on each enabled backend, as `name::sqlite` and
//! `name::postgres`. The PostgreSQL run needs `ARC_LARAVEL_PG_URL` (a server URL whose user may
//! create databases; `scripts/test-arc-laravel-postgres.sh` starts one) and is skipped without
//! it.
#![allow(dead_code)]

use std::cell::Cell;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use arc_core::aggregate::{Aggregate, Command};
use arc_core::audit::AuditMetadata;
use arc_core::event::{Event as ArcEvent, NewEvent};
use arc_core::event_bus::{EventBus, EventBusResult, EventHandler, InProcessEventBus};
use arc_laravel::{ArcEventDispatched, ArcLaravelEventBus, ArcServiceProvider};
use async_trait::async_trait;
use laravel::config::database::ConnectionConfig;
use laravel::container::Inject;
use laravel::event::Event;
use laravel::foundation::ApplicationBuilder;
use laravel::model::{create, model};
use laravel::testing::prelude::*;

laravel::db::migrations!(fn app_migrations = "tests/migrations");

pub const KEY: &str = "0123456789abcdef0123456789abcdef";

/// The name of the application's default connection in every test app.
pub const APP_CONNECTION: &str = "app";

/// The database a test runs on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    Sqlite,
    Postgres,
}

thread_local! {
    static BACKEND: Cell<Backend> = const { Cell::new(Backend::Sqlite) };
}

/// The backend of the running test (set by [`backend_tests!`]; SQLite otherwise).
pub fn backend() -> Backend {
    BACKEND.with(Cell::get)
}

/// Select the backend for the rest of this test. Returns `false` when it is PostgreSQL and
/// `ARC_LARAVEL_PG_URL` is unset, so the test is skipped.
pub fn use_backend(backend: Backend) -> bool {
    BACKEND.with(|cell| cell.set(backend));
    if backend == Backend::Postgres && pg_url().is_none() {
        eprintln!("ARC_LARAVEL_PG_URL is unset: skipping the PostgreSQL run");
        return false;
    }
    true
}

pub fn is_postgres() -> bool {
    backend() == Backend::Postgres
}

/// The PostgreSQL server the PostgreSQL runs use.
pub fn pg_url() -> Option<String> {
    std::env::var("ARC_LARAVEL_PG_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
}

/// Run each test once per enabled backend: `name::sqlite` and `name::postgres`.
#[allow(unused_macros)]
macro_rules! backend_tests {
    ($($(#[$attr:meta])* async fn $name:ident() $body:block)*) => {$(
        mod $name {
            #[allow(unused_imports)]
            use super::*;

            #[cfg(feature = "sqlite")]
            $(#[$attr])*
            async fn sqlite() {
                assert!($crate::common::use_backend($crate::common::Backend::Sqlite));
                $body
            }

            #[cfg(feature = "postgres")]
            $(#[$attr])*
            async fn postgres() {
                if !$crate::common::use_backend($crate::common::Backend::Postgres) {
                    return;
                }
                $body
            }
        }
    )*};
}

/// The raw PostgreSQL client the tests use for sessions of their own (lock holders, admin
/// statements, catalog reads): the sqlx 0.9 driver crates `arc_es_postgres` builds on, which
/// Laravel for Rust no longer brings since its 0.3 dropped `sqlx`.
#[cfg(feature = "postgres")]
#[allow(unused_imports)]
pub mod sqlx {
    pub use sqlx_core::connection::Connection;
    pub use sqlx_core::executor::Executor;
    pub use sqlx_core::query::query;
    pub use sqlx_core::query_as::query_as;
    pub use sqlx_core::query_scalar::query_scalar;
    pub use sqlx_core::row::Row;
    pub use sqlx_core::sql_str::AssertSqlSafe;
    pub use sqlx_postgres::PgConnection;
}

/// Without the `postgres` feature no test selects PostgreSQL.
#[cfg(not(feature = "postgres"))]
pub fn pg_admin(_sql: String) {
    unreachable!("PostgreSQL tests need the `postgres` feature");
}

/// Run `sql` on the PostgreSQL server's maintenance connection, on a thread of its own (so it
/// works from synchronous code inside any runtime).
#[cfg(feature = "postgres")]
pub fn pg_admin(sql: String) {
    let url = pg_url().expect("ARC_LARAVEL_PG_URL");
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                use self::sqlx::{Connection, Executor};
                let mut connection = self::sqlx::PgConnection::connect(&url)
                    .await
                    .expect("connect to ARC_LARAVEL_PG_URL");
                connection
                    .execute(self::sqlx::AssertSqlSafe(sql))
                    .await
                    .expect("admin statement");
                let _ = connection.close().await;
            });
    })
    .join()
    .expect("admin thread");
}

/// A fresh, empty PostgreSQL database on the test server; returns its URL.
pub fn pg_database() -> String {
    let name = pg_database_name();
    pg_admin(format!("CREATE DATABASE {name}"));
    pg_database_url(&name)
}

/// A new database name, unique to this run; nothing creates it.
pub fn pg_database_name() -> String {
    format!("t_{}", uuid::Uuid::new_v4().simple())
}

/// The URL of the database `name` on the test server, whether or not it exists.
pub fn pg_database_url(name: &str) -> String {
    let base = pg_url().expect("ARC_LARAVEL_PG_URL");
    let (server, query) = match base.split_once('?') {
        Some((server, query)) => (server, format!("?{query}")),
        None => (base.as_str(), String::new()),
    };
    let (server, _) = server
        .rsplit_once('/')
        .expect("a database in ARC_LARAVEL_PG_URL");
    format!("{server}/{name}{query}")
}

/// One test database: a temporary SQLite file, or on PostgreSQL a database of its own.
pub struct TestDb {
    dir: tempfile::TempDir,
    postgres: Option<String>,
}

impl TestDb {
    /// A database on the running test's backend.
    pub fn new() -> Self {
        match backend() {
            Backend::Sqlite => Self::sqlite(),
            Backend::Postgres => Self {
                dir: tempfile::tempdir().expect("temp dir"),
                postgres: Some(pg_database()),
            },
        }
    }

    /// A SQLite file, whatever the running test's backend.
    pub fn sqlite() -> Self {
        Self {
            dir: tempfile::tempdir().expect("temp dir"),
            postgres: None,
        }
    }

    pub fn is_postgres(&self) -> bool {
        self.postgres.is_some()
    }

    pub fn path(&self) -> PathBuf {
        assert!(
            self.postgres.is_none(),
            "a PostgreSQL test database has no file"
        );
        self.dir.path().join("database.sqlite")
    }

    /// The connection URL. Append options with [`Self::url_with`].
    pub fn url(&self) -> String {
        match &self.postgres {
            Some(url) => url.clone(),
            None => format!("sqlite://{}?mode=rwc", self.path().display()),
        }
    }

    /// The URL with `option` (`key=value`) appended.
    pub fn url_with(&self, option: &str) -> String {
        let url = self.url();
        let separator = if url.contains('?') { '&' } else { '?' };
        format!("{url}{separator}{option}")
    }

    /// A plain file path, as `arc_es_sqlite::SqliteEventStore::new` takes it.
    pub fn file(&self) -> String {
        self.path().display().to_string()
    }

    pub fn configure(&self) -> ApplicationBuilder {
        configure(&self.url())
    }

    /// For tests that queue many writers on one SQLite file: a 30 s busy timeout instead of
    /// Laravel's 5 s, so a loaded machine doesn't turn a long queue into `SQLITE_BUSY`. A lock
    /// upgrade deadlock still fails at once (SQLite skips the busy handler for it), which is
    /// what these tests guard against. PostgreSQL is unchanged.
    pub fn configure_contended(&self) -> ApplicationBuilder {
        match self.postgres {
            Some(_) => self.configure(),
            None => configure(&self.url_with("busy_timeout=30000")),
        }
    }

    pub fn app(&self) -> Application {
        self.configure().create()
    }

    pub fn app_with_key(&self) -> Application {
        self.configure()
            .with_env("ARC_EVENT_INTEGRITY_KEY", KEY)
            .with_env("ARC_EVENT_INTEGRITY_KEY_ID", "test-key")
            .create()
    }

    /// A migrated application.
    pub async fn migrated(&self) -> Application {
        let app = self.app();
        migrate(&app).await;
        app
    }
}

pub fn configure(url: &str) -> ApplicationBuilder {
    let url = url.to_owned();
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        // Relays in tests see events right after they're appended.
        .with_env("ARC_PUBLICATION_GRACE_MS", "0")
        .with_config(move |config, _| {
            let mut connection = ConnectionConfig::new(url);
            connection.max_connections = 8;
            config.database.default = APP_CONNECTION.into();
            config
                .database
                .connections
                .insert(APP_CONNECTION.into(), connection);
        })
        .with_providers(|providers| {
            providers.add(ArcServiceProvider);
        })
        .with_migrations(app_migrations())
        .with_services(|services| {
            services.instance(Records::default());
        })
        .with_events(|events, _| {
            events.listen(record_arc_event);
        })
}

pub async fn migrate(app: &Application) {
    app.command("migrate").await.assert_successful();
}

/// What listeners and handlers saw, in order.
#[derive(Default)]
pub struct Records {
    values: Mutex<Vec<String>>,
}

impl Records {
    pub fn push(&self, value: impl Into<String>) {
        self.values.lock().unwrap().push(value.into());
    }

    pub fn all(&self) -> Vec<String> {
        self.values.lock().unwrap().clone()
    }
}

/// Laravel listener: records each committed Arc event with the widget count it can see.
pub async fn record_arc_event(
    event: Event<ArcEventDispatched>,
    records: Inject<Records>,
) -> laravel::Result<()> {
    let widgets: Option<i64> = laravel::db::default_connection()?
        .query("SELECT COUNT(*) FROM widgets")
        .scalar()
        .await?;
    records.push(format!(
        "laravel {} {} (widgets {})",
        event.event.event_type,
        event.event.sequence,
        widgets.unwrap_or(0)
    ));
    Ok(())
}

/// Arc handler: records the events it handles.
#[derive(Clone, Default)]
pub struct ArcRecorder {
    pub seen: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl EventHandler for ArcRecorder {
    fn handles(&self) -> Vec<String> {
        vec!["AccountOpened".into(), "Deposited".into()]
    }

    async fn handle(
        &self,
        event: &ArcEvent,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.seen
            .lock()
            .unwrap()
            .push(format!("arc {} {}", event.event_type, event.sequence));
        Ok(())
    }
}

/// An `ArcLaravelEventBus` whose inner bus feeds an [`ArcRecorder`].
pub async fn recording_bus() -> (ArcLaravelEventBus, ArcRecorder) {
    let recorder = ArcRecorder::default();
    let mut inner = InProcessEventBus::new();
    inner.subscribe(Box::new(recorder.clone())).await.unwrap();
    (ArcLaravelEventBus::new(Arc::new(inner)), recorder)
}

/// An inner bus that fails every publish.
pub struct FailingBus;

#[async_trait]
impl EventBus for FailingBus {
    async fn publish(&self, _: Vec<ArcEvent>) -> EventBusResult<()> {
        Err(arc_core::event_bus::EventBusError::other(
            "injected delivery failure",
        ))
    }

    async fn subscribe(&mut self, _: Box<dyn EventHandler>) -> EventBusResult<()> {
        Ok(())
    }
}

// ── Account aggregate ────────────────────────────────────────────────────────

/// How often `Account::handle` ran, per aggregate id (retries run it again).
static HANDLED: std::sync::LazyLock<Mutex<std::collections::HashMap<String, usize>>> =
    std::sync::LazyLock::new(Mutex::default);

/// How often `Account::handle` ran for `id` in this process.
pub fn handled(id: &str) -> usize {
    HANDLED.lock().unwrap().get(id).copied().unwrap_or(0)
}

#[derive(Clone)]
pub enum AccountCommand {
    Open {
        id: String,
    },
    Deposit {
        id: String,
        amount: i64,
    },
    /// A deposit whose event id comes from the client's request id.
    DepositOnce {
        id: String,
        amount: i64,
        request_id: uuid::Uuid,
    },
    /// Panics in `handle`, to test what a panicking command leaves behind.
    Panic {
        id: String,
    },
}

impl Command for AccountCommand {
    fn aggregate_id(&self) -> &str {
        match self {
            AccountCommand::Open { id }
            | AccountCommand::Deposit { id, .. }
            | AccountCommand::DepositOnce { id, .. }
            | AccountCommand::Panic { id } => id,
        }
    }
}

#[derive(Debug)]
pub struct AccountError(pub &'static str);

impl std::fmt::Display for AccountError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for AccountError {}

/// A Laravel model in the same database as Arc's tables.
#[model]
pub struct Widget {
    pub id: i64,
    pub name: String,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
pub struct Account {
    pub version: i64,
    pub opened: bool,
    pub balance: i64,
}

#[async_trait]
impl Aggregate for Account {
    type Command = AccountCommand;
    type Event = ();
    type Error = AccountError;

    fn aggregate_type() -> &'static str {
        "Account"
    }

    fn version(&self) -> i64 {
        self.version
    }

    async fn handle(&self, command: AccountCommand) -> Result<Vec<ArcEvent>, AccountError> {
        *HANDLED
            .lock()
            .unwrap()
            .entry(command.aggregate_id().to_owned())
            .or_default() += 1;
        let request_id = match &command {
            AccountCommand::DepositOnce { request_id, .. } => Some(*request_id),
            _ => None,
        };
        let (id, event_type, payload) = match command {
            AccountCommand::Open { id } => {
                if self.opened {
                    return Err(AccountError("account already open"));
                }
                (id, "AccountOpened", serde_json::json!({}))
            }
            AccountCommand::Deposit { id, amount }
            | AccountCommand::DepositOnce { id, amount, .. } => {
                if !self.opened {
                    return Err(AccountError("account not open"));
                }
                if amount <= 0 {
                    return Err(AccountError("deposit must be positive"));
                }
                (id, "Deposited", serde_json::json!({ "amount": amount }))
            }
            AccountCommand::Panic { id } => panic!("injected panic in the handler of {id}"),
        };
        let mut event = ArcEvent::new(NewEvent {
            aggregate_type: "Account",
            aggregate_id: &id,
            sequence: self.version + 1,
            event_type,
            payload,
        });
        if let Some(request_id) = request_id {
            event.event_id = request_id;
        }
        Ok(vec![event])
    }

    fn apply(&mut self, event: &ArcEvent) {
        self.version = event.sequence;
        match event.event_type.as_str() {
            "AccountOpened" => self.opened = true,
            "Deposited" => self.balance += event.payload["amount"].as_i64().unwrap_or(0),
            _ => {}
        }
    }
}

/// A stamped event, ready to append.
pub fn stamped_event(
    aggregate_type: &str,
    aggregate_id: &str,
    sequence: i64,
    event_type: &str,
    payload: serde_json::Value,
) -> ArcEvent {
    ArcEvent::new(NewEvent {
        aggregate_type,
        aggregate_id,
        sequence,
        event_type,
        payload,
    })
    .with_audit(AuditMetadata::test_default())
}

/// `sql` written with `?` placeholders, in the running backend's placeholders (`$1`.. on
/// PostgreSQL). Test SQL only; the crate writes each statement per database.
pub fn q(sql: &str) -> laravel::db::AssertSqlSafe<String> {
    if !is_postgres() {
        return laravel::db::AssertSqlSafe(sql.to_owned());
    }
    let mut out = String::with_capacity(sql.len() + 8);
    let mut n = 0;
    for c in sql.chars() {
        if c == '?' {
            n += 1;
            out.push_str(&format!("${n}"));
        } else {
            out.push(c);
        }
    }
    laravel::db::AssertSqlSafe(out)
}

/// The application's default connection.
pub fn app_db() -> laravel::db::Connection {
    laravel::db::default_connection().unwrap()
}

/// Run a statement on the application's default connection (joins an open transaction).
pub async fn exec(sql: &str) {
    app_db().query(q(sql)).statement().await.unwrap();
}

/// Count rows of `table` through the application's default connection.
pub async fn count(table: &str, filter: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) FROM {table} {filter}");
    app_db()
        .query(q(&sql))
        .scalar::<i64>()
        .await
        .unwrap()
        .unwrap_or(0)
}

/// Create a widget model; it joins the ambient transaction, if any.
pub async fn create_widget(name: &str) -> laravel::Result<Widget> {
    create!(Widget { name: name }).await
}

/// Without the `sqlite` feature no test selects SQLite.
#[cfg(not(feature = "sqlite"))]
pub async fn journal_mode() -> String {
    unreachable!("SQLite tests need the `sqlite` feature");
}

/// The default connection's journal mode (SQLite only).
#[cfg(feature = "sqlite")]
pub async fn journal_mode() -> String {
    laravel::db::default_connection()
        .unwrap()
        .query("PRAGMA journal_mode")
        .scalar::<String>()
        .await
        .unwrap()
        .unwrap_or_default()
}

/// The committed publication cursor of `aggregate_type`, if it has one.
pub async fn cursor(aggregate_type: &str) -> Option<i64> {
    app_db()
        .query(q(
            "SELECT last_event_id FROM event_publication_cursors WHERE aggregate_type = ?",
        ))
        .bind(aggregate_type.to_owned())
        .scalar::<i64>()
        .await
        .unwrap()
}

/// The `events.id` of the event with `event_id`.
pub async fn row_id(event_id: uuid::Uuid) -> i64 {
    app_db()
        .query(q("SELECT id FROM events WHERE event_id = ?"))
        .bind(event_id.to_string())
        .scalar::<i64>()
        .await
        .unwrap()
        .expect("event row")
}

/// Wait (up to 5 s) until `condition` holds, yielding to background tasks between checks.
pub async fn eventually(condition: impl AsyncFn() -> bool) {
    let started = std::time::Instant::now();
    while !condition().await {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "condition not met within 5 s"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}
