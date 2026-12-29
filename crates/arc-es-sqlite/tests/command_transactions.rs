//! ADR 0007 acceptance scenarios on real SQLite files.
#[macro_use]
#[path = "support/transaction_scenarios.rs"]
mod transaction_scenarios;

use arc_core::command_bus::CommandBusError;
use arc_core::read_model_store::ReadModelStore;
use arc_es_sqlite::{SqliteEventStore, SqliteReadModelStore};
use diesel::{connection::SimpleConnection, prelude::*, r2d2};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use transaction_scenarios::{bus, ctx, deposit, Account, Backend, Published};

struct Sqlite(std::path::PathBuf);

impl Sqlite {
    fn url(&self) -> &str {
        self.0.to_str().unwrap()
    }
    fn connect(&self) -> SqliteConnection {
        let mut conn = SqliteConnection::establish(self.url()).unwrap();
        conn.batch_execute("PRAGMA busy_timeout = 5000").unwrap();
        conn
    }
}

impl Drop for Sqlite {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(QueryableByName)]
struct Count {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    n: i64,
}

impl Backend for Sqlite {
    type Events = SqliteEventStore;
    const SQL: bool = true;

    async fn new() -> Option<Self> {
        let path = std::env::temp_dir().join(format!("arc-tx-{}.db", uuid::Uuid::new_v4()));
        let db = Self(path);
        db.connect()
            .batch_execute(include_str!("fixtures/schema.sql"))
            .unwrap();
        Some(db)
    }
    async fn store(&self) -> SqliteEventStore {
        SqliteEventStore::new(self.url())
            .await
            .unwrap()
            .with_publication_grace(Duration::ZERO)
    }
    async fn signed_store(&self, key: u8) -> SqliteEventStore {
        SqliteEventStore::new_with_integrity_key(self.url(), vec![key; 32], "test")
            .await
            .unwrap()
    }
    async fn actor_signed_store(&self, key: u8) -> SqliteEventStore {
        let store = self.signed_store(key).await;
        store.with_actor_signing(true).unwrap()
    }
    async fn read_models(&self) -> Arc<dyn ReadModelStore> {
        Arc::new(SqliteReadModelStore::new(self.url()).await.unwrap())
    }
    async fn create_view(&self) {
        self.exec("CREATE TABLE balances (id TEXT NOT NULL PRIMARY KEY, version BIGINT NOT NULL, data TEXT NOT NULL)")
            .await;
    }
    async fn count(&self, table: &str) -> i64 {
        diesel::sql_query(format!("SELECT COUNT(*) AS n FROM {table}"))
            .get_result::<Count>(&mut self.connect())
            .unwrap()
            .n
    }
    async fn exec(&self, sql: &str) {
        self.connect().batch_execute(sql).unwrap();
    }
}

all_transaction_tests!(Sqlite);

/// The same scenarios with `ARC_EVENTS_APPEND_ONLY` on.
mod append_only {
    use super::*;

    struct AppendOnly(Sqlite);

    impl AppendOnly {
        async fn set(&self, on: bool) {
            let store = self.0.store().await;
            match on {
                true => store.apply_append_only(true).await.unwrap(),
                false => drop(store.remove_append_only().await.unwrap()),
            }
        }
    }

    impl Backend for AppendOnly {
        type Events = <Sqlite as Backend>::Events;
        const SQL: bool = true;

        async fn new() -> Option<Self> {
            let db = Self(Sqlite::new().await?);
            db.set(true).await;
            Some(db)
        }
        async fn store(&self) -> Self::Events {
            self.0.store().await
        }
        async fn signed_store(&self, key: u8) -> Self::Events {
            self.0.signed_store(key).await
        }
        async fn actor_signed_store(&self, key: u8) -> Self::Events {
            self.0.actor_signed_store(key).await
        }
        async fn read_models(&self) -> Arc<dyn ReadModelStore> {
            self.0.read_models().await
        }
        async fn create_view(&self) {
            self.0.create_view().await;
        }
        async fn count(&self, table: &str) -> i64 {
            self.0.count(table).await
        }
        /// A scenario that changes `events` by hand turns the setting off for it, as an operator does.
        async fn exec(&self, sql: &str) {
            let changes_events = sql.starts_with("UPDATE events");
            if changes_events {
                self.set(false).await;
            }
            self.0.exec(sql).await;
            if changes_events {
                self.set(true).await;
            }
        }
    }

    all_transaction_tests!(AppendOnly);
}

/// Another process holds the file past the busy timeout: the whole transaction runs again
/// until the file is free. The second run frees it, so the first is refused however slow the
/// machine is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_file_reruns_the_transaction() {
    let db = Sqlite::new().await.unwrap();
    let pool = r2d2::Pool::builder()
        .max_size(1)
        .build(r2d2::ConnectionManager::<SqliteConnection>::new(db.url()))
        .unwrap();
    // This pool has no busy timeout: a locked file is refused at once.
    let published = Published::default();
    let accounts = &bus::<Account>(SqliteEventStore::with_pool(pool), &published);
    let outside = &Mutex::new(db.connect());
    let execute = |sql: &str| outside.lock().unwrap().batch_execute(sql).unwrap();
    execute("BEGIN IMMEDIATE");
    let runs = &AtomicUsize::new(0);
    accounts
        .transaction(|tx| async move {
            if runs.fetch_add(1, Ordering::SeqCst) == 1 {
                execute("COMMIT");
            }
            tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
            tx.dispatch(accounts, deposit("b", 1), ctx()).await?;
            Ok::<_, CommandBusError>(())
        })
        .await
        .unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_eq!(db.count("events").await, 2);
    assert_eq!(published.len(), 2);
}
