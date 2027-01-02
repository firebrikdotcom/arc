//! A PostgreSQL schema of its own for a test that runs a whole server.
#![allow(dead_code)]
use sqlx_core::{query_scalar::query_scalar, raw_sql::raw_sql, sql_str::AssertSqlSafe};
use sqlx_postgres::{PgPool, PgPoolOptions};

/// Dropped with everything in it at the end, also when the test fails.
pub struct Schema {
    base: String,
    pub name: String,
    pub url: String,
    /// Connections that use this schema.
    pub pool: PgPool,
}

impl Schema {
    /// An empty schema; `None` without `ARC_POSTGRES_TEST_DATABASE_URL`.
    pub async fn empty() -> Option<Self> {
        let Ok(base) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
            eprintln!("skipped: no live database configured");
            return None;
        };
        let name = format!("arc_hooks_{}", uuid::Uuid::new_v4().simple());
        let separator = if base.contains('?') { '&' } else { '?' };
        let url = format!("{base}{separator}options=-csearch_path%3D{name}");
        let admin = PgPoolOptions::new().connect(&base).await.unwrap();
        let create = format!("CREATE SCHEMA {name}");
        raw_sql(AssertSqlSafe(create))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
        let pool = PgPoolOptions::new()
            .max_connections(3)
            .connect(&url)
            .await
            .unwrap();
        Some(Self {
            base,
            name,
            url,
            pool,
        })
    }

    /// With the `items` view, which the application owns.
    pub async fn with_view() -> Option<Self> {
        let schema = Self::empty().await?;
        schema
            .execute("CREATE TABLE items (id TEXT PRIMARY KEY, version BIGINT NOT NULL, data JSONB NOT NULL)")
            .await;
        Some(schema)
    }

    pub async fn execute(&self, sql: &str) {
        raw_sql(AssertSqlSafe(sql))
            .execute(&self.pool)
            .await
            .unwrap();
    }

    pub async fn number(&self, sql: &str) -> i64 {
        query_scalar(AssertSqlSafe(sql))
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    pub async fn count(&self, table: &str) -> i64 {
        self.number(&format!("SELECT COUNT(*) FROM {table}")).await
    }

    /// Every table, index and trigger, with the number of rows of each table: what a server that
    /// must change nothing leaves as it is.
    pub async fn contents(&self) -> Vec<String> {
        let mut contents: Vec<String> = query_scalar(
            "SELECT relkind::text || ' ' || relname FROM pg_class \
             WHERE relnamespace = current_schema()::regnamespace \
             UNION ALL SELECT 'trigger ' || tgname FROM pg_trigger JOIN pg_class ON tgrelid = pg_class.oid \
             WHERE relnamespace = current_schema()::regnamespace ORDER BY 1",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap();
        let tables: Vec<String> = query_scalar(
            "SELECT tablename::text FROM pg_tables WHERE schemaname = current_schema() ORDER BY 1",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap();
        for table in tables {
            let rows = self.count(&table).await;
            contents.push(format!("{table}: {rows}"));
        }
        contents
    }
}

impl Drop for Schema {
    fn drop(&mut self) {
        let (base, name) = (self.base.clone(), self.name.clone());
        // `Drop` cannot wait on the runtime that it runs on.
        let dropped = std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async move {
                let admin = PgPoolOptions::new().connect(&base).await?;
                let drop = format!("SET lock_timeout = '20s'; DROP SCHEMA {name} CASCADE");
                raw_sql(AssertSqlSafe(drop)).execute(&admin).await
            })
        });
        match dropped.join() {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => eprintln!("schema {} is left behind: {error}", self.name),
            Err(_) => eprintln!("schema {} is left behind", self.name),
        }
    }
}
