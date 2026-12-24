//! Signatures that cover the actor, on a live Postgres (`ARC_POSTGRES_TEST_DATABASE_URL`); the
//! tests skip when it is not set.
#[macro_use]
#[path = "support/actor_signing_scenarios.rs"]
mod actor_signing_scenarios;

use actor_signing_scenarios::Backend;
use arc_es_postgres::{PostgresEventStore, PostgresReadModelStore};
use sqlx_core::{query_scalar::query_scalar, raw_sql::raw_sql, sql_str::AssertSqlSafe};
use std::time::Duration;

/// A schema of its own, dropped at the end.
struct Pg {
    url: String,
    schema: String,
    base: String,
    admin: PostgresEventStore,
}

impl Drop for Pg {
    fn drop(&mut self) {
        let (base, schema) = (self.base.clone(), self.schema.clone());
        // Its own runtime: the test's cannot block here.
        let _ = std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let admin = PostgresEventStore::new(&base).await.unwrap();
                let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE");
                let _ = raw_sql(AssertSqlSafe(sql)).execute(admin.pool()).await;
            });
        })
        .join();
    }
}

impl Backend for Pg {
    type Events = PostgresEventStore;

    async fn new() -> Option<Self> {
        let base = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
        let schema = format!("arc_actor_{}", uuid::Uuid::new_v4().simple());
        let setup = PostgresEventStore::new(&base).await.unwrap();
        raw_sql(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(setup.pool())
            .await
            .unwrap();
        let separator = if base.contains('?') { '&' } else { '?' };
        let url = format!("{base}{separator}options=-csearch_path%3D{schema}");
        let admin = PostgresEventStore::new(&url).await.unwrap();
        admin.initialize_schema().await.unwrap();
        let read_models = PostgresReadModelStore::new(&url).await.unwrap();
        read_models.initialize_schema().await.unwrap();
        Some(Self {
            url,
            schema,
            base,
            admin,
        })
    }
    async fn unsigned(&self) -> PostgresEventStore {
        PostgresEventStore::with_pool(self.admin.pool().clone())
    }
    async fn signed(&self, key: u8, sign_actor: Option<bool>) -> PostgresEventStore {
        let store = PostgresEventStore::with_pool_and_integrity_key(
            self.admin.pool().clone(),
            vec![key; 32],
            "test",
        )
        .unwrap()
        .with_publication_grace(Duration::ZERO);
        match sign_actor {
            Some(sign_actor) => store.with_actor_signing(sign_actor).unwrap(),
            None => store,
        }
    }
    async fn exec(&self, sql: &str) {
        raw_sql(AssertSqlSafe(sql.to_string()))
            .execute(self.admin.pool())
            .await
            .unwrap();
    }
    async fn signatures(&self) -> Vec<Option<String>> {
        query_scalar("SELECT integrity_signature FROM events ORDER BY id")
            .fetch_all(self.admin.pool())
            .await
            .unwrap()
    }
}

all_actor_signing_tests!(Pg);

#[tokio::test]
async fn actor_signing_needs_a_key() {
    let Some(db) = Pg::new().await else {
        eprintln!("skipped: no live database configured");
        return;
    };
    let store = PostgresEventStore::new(&db.url).await.unwrap();
    assert!(store.clone().with_actor_signing(false).is_ok());
    let error = store.with_actor_signing(true).err().unwrap();
    assert!(error.to_string().contains("integrity key"), "{error}");
}
