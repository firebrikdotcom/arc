//! `serve` with `ACCESS_LOG_DRIVER=postgres` and a table it cannot prepare: the server must not
//! start, and above all not without its access log. Against a live database when
//! `ARC_POSTGRES_TEST_DATABASE_URL` is set; otherwise the test returns early.
#![cfg(feature = "postgres")]
use arc_core::{
    aggregate::{Aggregate, Command},
    event::Event,
};
use arc_web::ArcApp;
use async_trait::async_trait;
use sqlx_core::{raw_sql::raw_sql, sql_str::AssertSqlSafe};
use sqlx_postgres::{PgPool, PgPoolOptions};
use std::time::Duration;

#[path = "support/env_guard.rs"]
mod env_guard;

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

async fn exec(admin: &PgPool, sql: String) {
    raw_sql(AssertSqlSafe(sql)).execute(admin).await.unwrap();
}

/// Whether `serve` was still running after a while, or the error it ended with.
async fn serve(url: &str) -> Result<(), String> {
    let _env = env_guard::EnvGuard::new(&[
        ("DATABASE_URL", Some(url)),
        ("DATABASE_DRIVER", None),
        ("EVENT_BUS", None),
        ("SECRET_KEY", Some(&"0123456789abcdef".repeat(4))),
        ("ACCESS_LOG_DRIVER", Some("postgres")),
        ("ACCESS_LOG_REQUIRED", None),
    ]);
    let serve = ArcApp::builder()
        .register_aggregate::<Item>()
        .register_routes(|_| {})
        .serve("127.0.0.1".into(), 0);
    match tokio::time::timeout(Duration::from_secs(20), serve).await {
        Ok(result) => Err(result.map_or_else(|e| e.to_string(), |()| "stopped".into())),
        Err(_) => Ok(()),
    }
}

#[actix_web::test]
async fn serve_does_not_start_without_its_access_log() {
    let Ok(base) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
        eprintln!("skipped: no live database configured");
        return;
    };
    let admin = PgPoolOptions::new().connect(&base).await.unwrap();
    let schema = format!("arc_serve_access_{}", uuid::Uuid::new_v4().simple());
    // The application has a table of its own with that name: everything else can be prepared.
    exec(
        &admin,
        format!("CREATE SCHEMA {schema}; CREATE TABLE {schema}.access_log (id BIGINT, note TEXT)"),
    )
    .await;
    let separator = if base.contains('?') { '&' } else { '?' };
    let outcome = serve(&format!(
        "{base}{separator}options=-csearch_path%3D{schema}"
    ))
    .await;
    exec(&admin, format!("DROP SCHEMA {schema} CASCADE")).await;

    let error = outcome.expect_err("the server started without its access log");
    assert!(
        error.contains("could not initialize access logging"),
        "{error}"
    );
    assert!(error.contains("access_log table"), "{error}");
}
