//! ADR 0006 acceptance scenarios on a live Postgres
//! (`ARC_POSTGRES_TEST_DATABASE_URL`); they skip when it is not set.
#[macro_use]
#[path = "../../arc-core/tests/support/checkpoint_scenarios.rs"]
mod checkpoint_scenarios;

use arc_core::read_model_store::ReadModelStore;
use arc_es_postgres::{PostgresEventStore, PostgresReadModelStore};
use checkpoint_scenarios::{Backend, Rm};
use sqlx_core::{raw_sql::raw_sql, sql_str::AssertSqlSafe};
use std::sync::Arc;
use tokio::sync::OnceCell;

const KEY: &[u8] = b"012345678901234567890123456789AB";

struct Pg {
    url: String,
    pool: PostgresEventStore,
}

/// The schema these scenarios own. Other tests in the same database (the
/// crate's unit tests among them) leave unsigned events in `public.events`,
/// and the full-scan scenarios read every event with an integrity key, so
/// the suite runs in a schema of its own, recreated at each run.
const SCHEMA_NAME: &str = "arc_projection_checkpoints_test";

static URL: OnceCell<String> = OnceCell::const_new();

async fn url() -> Option<String> {
    let base = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
    let url = URL
        .get_or_init(|| async {
            let admin = PostgresEventStore::new(&base).await.unwrap();
            raw_sql(AssertSqlSafe(format!(
                "DROP SCHEMA IF EXISTS {SCHEMA_NAME} CASCADE; CREATE SCHEMA {SCHEMA_NAME}"
            )))
            .execute(admin.pool())
            .await
            .unwrap();
            let separator = if base.contains('?') { '&' } else { '?' };
            let url = format!("{base}{separator}options=-csearch_path%3D{SCHEMA_NAME}");
            let events = PostgresEventStore::new(&url).await.unwrap();
            events.initialize_schema().await.unwrap();
            PostgresReadModelStore::new(&url)
                .await
                .unwrap()
                .initialize_schema()
                .await
                .unwrap();
            url
        })
        .await;
    Some(url.clone())
}

impl Backend for Pg {
    type Events = PostgresEventStore;
    const INTEGRITY: bool = true;
    const FILTERED_READS: bool = true;

    async fn new() -> Option<Self> {
        let url = url().await?;
        let pool = PostgresEventStore::new(&url).await.unwrap();
        Some(Self { url, pool })
    }
    async fn events(&self) -> PostgresEventStore {
        PostgresEventStore::new_with_integrity_key(&self.url, KEY, "test-key")
            .await
            .unwrap()
    }
    async fn read_models(&self) -> Rm {
        Arc::new(PostgresReadModelStore::new(&self.url).await.unwrap())
    }
    async fn create_view(&self, table: &str) {
        self.exec(&format!(
            "CREATE TABLE {table} (id TEXT PRIMARY KEY, version BIGINT NOT NULL, data JSONB NOT NULL)"
        ))
        .await;
    }
    async fn exec(&self, sql: &str) {
        raw_sql(AssertSqlSafe(sql.to_string()))
            .execute(self.pool.pool())
            .await
            .unwrap();
    }
}

all_checkpoint_tests!(Pg);

/// Criterion 1: `initialize_schema` creates the table, is idempotent and is safe
/// from several tasks at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn initialize_schema_creates_the_checkpoint_table_and_is_idempotent_and_race_free() {
    let Some(url) = url().await else { return };
    let stores = [
        PostgresReadModelStore::new(&url).await.unwrap(),
        PostgresReadModelStore::new(&url).await.unwrap(),
        PostgresReadModelStore::new(&url).await.unwrap(),
    ];
    let (a, b, c) = tokio::join!(
        stores[0].initialize_schema(),
        stores[1].initialize_schema(),
        stores[2].initialize_schema()
    );
    a.unwrap();
    b.unwrap();
    c.unwrap();
    stores[0].initialize_schema().await.unwrap();
    assert_eq!(
        stores[0].checkpoint_versions("never-synced").await.unwrap(),
        None
    );
    assert!(stores[0].supports_checkpoints());
}
