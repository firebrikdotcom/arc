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
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use transaction_scenarios::{
    balance, bus, ctx, deposit, deposit_as, moved, Account, AccountCommand, Backend, Ledger,
    Published, Record,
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
    async fn actor_signed_store(&self, key: u8) -> PostgresEventStore {
        let store = self.signed_store(key).await;
        store.with_actor_signing(true).unwrap()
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

/// The same scenarios with `ARC_EVENTS_APPEND_ONLY` on.
mod append_only {
    use super::*;

    struct AppendOnly(Pg);

    impl AppendOnly {
        async fn set(&self, on: bool) {
            let store = self.0.store().await;
            match on {
                true => store
                    .with_append_only(true)
                    .initialize_schema()
                    .await
                    .unwrap(),
                false => drop(store.remove_append_only().await.unwrap()),
            }
        }
    }

    impl Backend for AppendOnly {
        type Events = <Pg as Backend>::Events;
        const SQL: bool = true;

        async fn new() -> Option<Self> {
            let db = Self(Pg::new().await?);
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

fn request<'a>(kind: &'a str, id: &'a str, sequence: i64, event_id: Uuid) -> AppendRequest<'a> {
    AppendRequest::new(
        kind,
        id,
        VersionCheck::Expected(sequence - 1),
        vec![moved(kind, id, sequence, event_id)],
    )
    .with_queue_publication(true)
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

/// When a [`Proxy`] cuts a connection.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Cut {
    /// The server never sees the `COMMIT`.
    BeforeCommit,
    /// The server committed; its answer is lost.
    AfterCommit,
}

/// A TCP proxy in front of the test server that cuts one connection when told to.
struct Proxy {
    address: std::net::SocketAddr,
    armed: Arc<std::sync::Mutex<Option<Cut>>>,
}

impl Proxy {
    async fn start(server: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let armed = Arc::new(std::sync::Mutex::new(None));
        let shared = armed.clone();
        tokio::spawn(async move {
            loop {
                let (client, _) = listener.accept().await.unwrap();
                let server = TcpStream::connect(&server).await.unwrap();
                tokio::spawn(Self::carry(client, server, shared.clone()));
            }
        });
        Self { address, armed }
    }

    /// Returning closes both connections.
    async fn carry(
        mut client: TcpStream,
        mut server: TcpStream,
        armed: Arc<std::sync::Mutex<Option<Cut>>>,
    ) -> std::io::Result<()> {
        // The statement and its answer both hold this; `READ COMMITTED` does not.
        let is_commit = |bytes: &[u8]| bytes.windows(7).any(|part| part == b"COMMIT\0");
        let (mut asked, mut answered) = (vec![0; 65536], vec![0; 65536]);
        loop {
            tokio::select! {
                read = client.read(&mut asked) => {
                    let sent = &asked[..read?];
                    if sent.is_empty() {
                        return Ok(());
                    }
                    let cut = is_commit(sent).then(|| armed.lock().unwrap().take()).flatten();
                    if cut == Some(Cut::BeforeCommit) {
                        return Ok(());
                    }
                    server.write_all(sent).await?;
                    if cut == Some(Cut::AfterCommit) {
                        let mut answer = Vec::new();
                        while !is_commit(&answer) {
                            assert_ne!(server.read_buf(&mut answer).await?, 0);
                        }
                        return Ok(());
                    }
                }
                read = server.read(&mut answered) => {
                    let received = &answered[..read?];
                    if received.is_empty() {
                        return Ok(());
                    }
                    client.write_all(received).await?;
                }
            }
        }
    }

    fn cut(&self, when: Cut) {
        *self.armed.lock().unwrap() = Some(when);
    }

    fn assert_cut(&self) {
        assert_eq!(*self.armed.lock().unwrap(), None, "the cut happened");
    }
}

impl Pg {
    /// A proxy, and a store that reaches the server only through it.
    async fn behind_proxy(&self) -> (Proxy, PostgresEventStore) {
        let (login, rest) = self.url.split_once('@').unwrap();
        let (server, database) = rest.split_once('/').unwrap();
        let server = if server.contains(':') {
            server.to_string()
        } else {
            format!("{server}:5432")
        };
        let proxy = Proxy::start(server).await;
        let url = format!("{login}@{}/{database}", proxy.address);
        (proxy, PostgresEventStore::new(&url).await.unwrap())
    }
}

/// The connection is lost during the commit of a single command. The error says that nobody
/// knows whether it was saved, both when it was and when it was not, and nothing is retried. A
/// second try with the same event id saves it once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatch_that_loses_the_connection_during_commit_is_unknown() {
    let Some(db) = Pg::new().await else { return };
    let (proxy, store) = db.behind_proxy().await;
    let published = Published::default();
    let accounts = bus::<Account>(store, &published);
    for (cut, id) in [(Cut::AfterCommit, "saved"), (Cut::BeforeCommit, "lost")] {
        let saved = cut == Cut::AfterCommit;
        let command = deposit_as(id, 5, Uuid::new_v4());
        proxy.cut(cut);
        let error = accounts.dispatch(command.clone(), ctx()).await.unwrap_err();
        proxy.assert_cut();
        assert!(error.is_commit_unknown(), "{cut:?}: {error:?}");
        assert!(!error.is_transient());
        assert_eq!(balance(&db.admin, id).await, if saved { 5 } else { 0 });

        let again = accounts.dispatch(command, ctx()).await;
        if saved {
            assert_duplicate(again.map(drop));
        } else {
            again.unwrap();
        }
        assert_eq!(balance(&db.admin, id).await, 5, "{cut:?}");
    }
}

fn assert_duplicate(result: Result<(), CommandBusError>) {
    assert!(
        matches!(
            result,
            Err(CommandBusError::AppendFailed {
                source: EventStoreError::DuplicateEvent { .. },
                ..
            })
        ),
        "{result:?}"
    );
}

/// The same for a transaction: the money moves once, whatever the lost answer was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_that_loses_the_connection_during_commit_is_unknown() {
    for cut in [Cut::AfterCommit, Cut::BeforeCommit] {
        let Some(db) = Pg::new().await else { return };
        let (proxy, store) = db.behind_proxy().await;
        let published = Published::default();
        let accounts = &bus::<Account>(store, &published);
        accounts.dispatch(deposit("a", 10), ctx()).await.unwrap();
        let (withdrawal, credit) = (Uuid::new_v4(), Uuid::new_v4());
        let runs = &AtomicUsize::new(0);
        let transfer = || {
            accounts.transaction(move |tx| async move {
                runs.fetch_add(1, Ordering::SeqCst);
                let withdraw = AccountCommand::Withdraw {
                    id: "a".into(),
                    amount: 4,
                    note: withdrawal,
                };
                tx.dispatch(accounts, withdraw, ctx()).await?;
                tx.dispatch(accounts, deposit_as("b", 4, credit), ctx())
                    .await?;
                Ok::<_, CommandBusError>(())
            })
        };
        let saved = cut == Cut::AfterCommit;

        proxy.cut(cut);
        let error = transfer().await.unwrap_err();
        proxy.assert_cut();
        assert!(error.is_commit_unknown(), "{cut:?}: {error:?}");
        assert_eq!(runs.load(Ordering::SeqCst), 1, "never retried");
        assert_eq!(db.count("events").await, if saved { 3 } else { 1 });
        assert_eq!(published.len(), 1, "only the first deposit");

        let again = transfer().await;
        if saved {
            assert_duplicate(again);
        } else {
            again.unwrap();
        }
        assert_eq!(balance(&db.admin, "a").await, 6, "{cut:?}");
        assert_eq!(balance(&db.admin, "b").await, 4, "{cut:?}");
    }
}

/// A commit that the server refuses with an error is a definite failure. One that ends the
/// session is not: such an answer can also come right after a commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_commit_is_not_unknown() {
    let Some(db) = Pg::new().await else { return };
    let store = db.store().await;
    let at_commit = |body: &'static str| {
        format!(
            "CREATE OR REPLACE FUNCTION at_commit() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN {body}; RETURN NULL; END $$"
        )
    };
    db.exec(&at_commit("NULL")).await;
    db.exec(
        "CREATE CONSTRAINT TRIGGER at_commit AFTER INSERT ON events \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION at_commit()",
    )
    .await;
    let append = || store.append_batch(vec![request("Account", "a", 1, Uuid::new_v4())]);

    db.exec(&at_commit("RAISE EXCEPTION 'refused'")).await;
    let error = append().await.unwrap_err().source;
    assert!(
        matches!(error, EventStoreError::DatabaseError { .. }),
        "{error:?}"
    );

    db.exec(&at_commit(
        "RAISE EXCEPTION 'raced' USING ERRCODE = '40001'",
    ))
    .await;
    let error = append().await.unwrap_err().source;
    assert!(error.is_transient(), "{error:?}");

    db.exec(&at_commit("PERFORM pg_terminate_backend(pg_backend_pid())"))
        .await;
    let error = append().await.unwrap_err().source;
    assert!(error.is_commit_unknown(), "{error:?}");
    assert_eq!(db.count("events").await, 0);
}
