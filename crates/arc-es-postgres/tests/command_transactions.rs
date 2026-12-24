//! ADR 0007 acceptance scenarios on a live Postgres (`ARC_POSTGRES_TEST_DATABASE_URL`); they
//! skip when it is not set.
#[macro_use]
#[path = "support/transaction_scenarios.rs"]
mod transaction_scenarios;

use arc_core::command_bus::CommandBusError;
use arc_core::event_store::{
    AppendRequest, BatchAppendError, EventStore, EventStoreError, EventStoreResult, VersionCheck,
};
use arc_core::read_model_store::ReadModelStore;
use arc_es_postgres::{PostgresEventStore, PostgresReadModelStore, WriteGuard};
use async_trait::async_trait;
use sqlx_core::{query_scalar::query_scalar, raw_sql::raw_sql, sql_str::AssertSqlSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use transaction_scenarios::{
    bus, ctx, deposit, moved, Account, Backend, Ledger, Published, Record,
};
use uuid::Uuid;

/// A schema of its own, dropped with the last store.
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
    const SQL: bool = true;

    async fn new() -> Option<Self> {
        let base = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
        let schema = format!("arc_tx_{}", Uuid::new_v4().simple());
        let setup = PostgresEventStore::new(&base).await.unwrap();
        raw_sql(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(setup.pool())
            .await
            .unwrap();
        let separator = if base.contains('?') { '&' } else { '?' };
        let url = format!("{base}{separator}options=-csearch_path%3D{schema}");
        let admin = PostgresEventStore::new(&url).await.unwrap();
        admin.initialize_schema().await.unwrap();
        PostgresReadModelStore::new(&url)
            .await
            .unwrap()
            .initialize_schema()
            .await
            .unwrap();
        Some(Self {
            url,
            schema,
            base,
            admin,
        })
    }
    async fn store(&self) -> PostgresEventStore {
        PostgresEventStore::new(&self.url)
            .await
            .unwrap()
            .with_publication_grace(Duration::ZERO)
    }
    async fn signed_store(&self, key: u8) -> PostgresEventStore {
        PostgresEventStore::new_with_integrity_key(&self.url, vec![key; 32], "test")
            .await
            .unwrap()
    }
    async fn read_models(&self) -> Arc<dyn ReadModelStore> {
        Arc::new(PostgresReadModelStore::new(&self.url).await.unwrap())
    }
    async fn create_view(&self) {
        self.exec("CREATE TABLE balances (id TEXT PRIMARY KEY, version BIGINT NOT NULL, data JSONB NOT NULL)")
            .await;
    }
    async fn count(&self, table: &str) -> i64 {
        query_scalar(AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
            .fetch_one(self.admin.pool())
            .await
            .unwrap()
    }
    async fn exec(&self, sql: &str) {
        raw_sql(AssertSqlSafe(sql.to_string()))
            .execute(self.admin.pool())
            .await
            .unwrap();
    }
}

all_transaction_tests!(Pg);

fn request<'a>(kind: &'a str, id: &'a str, sequence: i64, event_id: Uuid) -> AppendRequest<'a> {
    AppendRequest {
        aggregate_type: kind,
        aggregate_id: id,
        version_check: VersionCheck::Expected(sequence - 1),
        events: vec![moved(kind, id, sequence, event_id)],
        snapshot: None,
        queue_publication: true,
    }
}

async fn finishes<T>(work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), work)
        .await
        .expect("no append hangs")
}

/// Two processes write the same two streams at once, in opposite orders. Without the sorted
/// stream locks PostgreSQL finds a deadlock and cancels one of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opposite_order_batches_never_deadlock() {
    let Some(db) = Pg::new().await else { return };
    let (one, two) = (db.store().await, db.store().await);
    for sequence in 1..=60 {
        let id = Uuid::new_v4;
        let (first, second) = finishes(async {
            tokio::join!(
                one.append_batch(vec![
                    request("Account", "a", sequence, id()),
                    request("Ledger", "b", sequence, id()),
                ]),
                two.append_batch(vec![
                    request("Ledger", "b", sequence, id()),
                    request("Account", "a", sequence, id()),
                ]),
            )
        })
        .await;
        let lost = match (first, second) {
            (Ok(()), Err(lost)) | (Err(lost), Ok(())) => lost,
            other => panic!("exactly one wins: {other:?}"),
        };
        assert!(
            matches!(lost.source, EventStoreError::ConcurrencyConflict { .. }),
            "{lost:?}"
        );
    }
    assert_eq!(db.count("events").await, 120);
}

/// The same two event ids, sent at once in opposite orders on four streams: the stream locks
/// cannot order these. One is saved whole; the other gets an answer and saves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_ids_in_opposite_order_end_in_a_clear_error() {
    let Some(db) = Pg::new().await else { return };
    let (one, two) = (db.store().await, db.store().await);
    for _ in 0..5 {
        let (x, y) = (Uuid::new_v4(), Uuid::new_v4());
        let results = finishes(async {
            tokio::join!(
                one.append_batch(vec![
                    request("Account", "a", 1, x),
                    request("Account", "b", 1, y),
                ]),
                two.append_batch(vec![
                    request("Ledger", "a", 1, y),
                    request("Ledger", "b", 1, x),
                ]),
            )
        })
        .await;
        let lost: BatchAppendError = match results {
            (Ok(()), Err(lost)) | (Err(lost), Ok(())) => lost,
            other => panic!("exactly one wins: {other:?}"),
        };
        assert!(
            lost.source.is_transient()
                || matches!(lost.source, EventStoreError::DuplicateEvent { .. }),
            "{lost:?}"
        );
        assert_eq!(db.count("events").await, 2);
        db.exec("DELETE FROM events").await;
    }
}

struct Counting(AtomicUsize);

#[async_trait]
impl WriteGuard for Counting {
    async fn check(&self, _: &mut sqlx_postgres::PgConnection) -> EventStoreResult<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// One guard for both stores runs once, whatever the number of commands. A bus whose store has
/// another guard, or none, is refused: its rules would be passed over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_guard_runs_once_per_transaction() {
    let Some(db) = Pg::new().await else { return };
    let guard = Arc::new(Counting(AtomicUsize::new(0)));
    let published = Published::default();
    let accounts = &bus::<Account>(db.store().await.with_write_guard(guard.clone()), &published);
    let same = bus::<Ledger>(db.store().await.with_write_guard(guard.clone()), &published);
    let another = bus::<Ledger>(
        db.store()
            .await
            .with_write_guard(Arc::new(Counting(AtomicUsize::new(0)))),
        &published,
    );
    let none = bus::<Ledger>(db.store().await, &published);
    for (ledger, accepted) in [(&another, false), (&none, false), (&same, true)] {
        let result = accounts
            .transaction(|tx| async move {
                tx.dispatch(accounts, deposit("a", 1), ctx()).await?;
                tx.dispatch(accounts, deposit("b", 1), ctx()).await?;
                tx.dispatch(ledger, Record("l".into()), ctx()).await?;
                Ok::<_, CommandBusError>(())
            })
            .await;
        assert_eq!(result.is_ok(), accepted, "{result:?}");
        let expected = i64::from(accepted);
        assert_eq!(guard.0.load(Ordering::SeqCst) as i64, expected);
        assert_eq!(db.count("events").await, 3 * expected);
    }
}
