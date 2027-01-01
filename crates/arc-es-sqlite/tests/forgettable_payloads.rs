//! ADR 0008 acceptance scenarios on real SQLite files.
#[macro_use]
#[path = "support/personal_scenarios.rs"]
mod personal_scenarios;

use arc_core::event_store::EventStore;
use arc_core::read_model_store::ReadModelStore;
use arc_es_sqlite::{SqliteEventStore, SqliteReadModelStore};
use diesel::{connection::SimpleConnection, prelude::*};
use personal_scenarios::{bus, ctx, register, Backend, Customer, Published, Signing, VIEW};
use std::sync::Arc;
use std::time::Duration;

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
    fn texts(&self, sql: &str) -> Vec<String> {
        diesel::sql_query(sql)
            .load::<Text>(&mut self.connect())
            .unwrap()
            .into_iter()
            .map(|row| row.t)
            .collect()
    }
    /// The database file and, in WAL mode, the files beside it.
    fn bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        for end in ["", "-wal", "-journal"] {
            bytes.extend(std::fs::read(format!("{}{end}", self.url())).unwrap_or_default());
        }
        bytes
    }
}

impl Drop for Sqlite {
    fn drop(&mut self) {
        for end in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{end}", self.url()));
        }
    }
}

#[derive(QueryableByName)]
struct Text {
    #[diesel(sql_type = diesel::sql_types::Text)]
    t: String,
}

impl Backend for Sqlite {
    type Events = SqliteEventStore;
    const SQL: bool = true;

    async fn new() -> Option<Self> {
        let path = std::env::temp_dir().join(format!("arc-personal-{}.db", uuid::Uuid::new_v4()));
        let db = Self(path);
        db.connect()
            .batch_execute(include_str!("fixtures/schema.sql"))
            .unwrap();
        db.exec(&format!(
            "CREATE TABLE {VIEW} (id TEXT NOT NULL PRIMARY KEY, version BIGINT NOT NULL, data TEXT NOT NULL)"
        ))
        .await;
        Some(db)
    }
    async fn store(&self, forgettable: bool, signing: Signing) -> SqliteEventStore {
        let store = match signing {
            Signing::None => SqliteEventStore::new(self.url()).await.unwrap(),
            _ => SqliteEventStore::new_with_integrity_key(self.url(), vec![7; 32], "test")
                .await
                .unwrap()
                .with_actor_signing(signing == Signing::V2)
                .unwrap(),
        };
        // With the trigger, an erasure must not touch `events`. The scenarios that change events
        // by hand say so in their statement.
        store.apply_append_only(true).await.unwrap();
        store
            .with_publication_grace(Duration::ZERO)
            .with_forgettable_payloads(forgettable)
            .await
            .unwrap()
    }
    async fn read_models(&self) -> Arc<dyn ReadModelStore> {
        Arc::new(SqliteReadModelStore::new(self.url()).await.unwrap())
    }
    async fn tables(&self) -> Vec<String> {
        self.texts("SELECT name AS t FROM sqlite_master WHERE type = 'table'")
    }
    async fn dump(&self, table: &str) -> String {
        let columns = self
            .texts(&format!(
                "SELECT 'coalesce(CAST(\"' || name || '\" AS TEXT), '''')' AS t FROM pragma_table_info('{table}')"
            ))
            .join(" || '|' || ");
        self.texts(&format!("SELECT {columns} AS t FROM {table}"))
            .join("\n")
    }
    async fn exec(&self, sql: &str) {
        let changes_events = sql.starts_with("UPDATE events");
        let store = SqliteEventStore::new(self.url()).await.unwrap();
        if changes_events {
            store.remove_append_only().await.unwrap();
        }
        self.connect().batch_execute(sql).unwrap();
        if changes_events {
            store.apply_append_only(true).await.unwrap();
        }
    }
}

all_personal_tests!(Sqlite);
sql_personal_tests!(Sqlite);

/// Step 6 of the guide: SQLite keeps deleted bytes in the file until `VACUUM` and a checkpoint of
/// the write-ahead log.
#[tokio::test]
async fn vacuum_removes_the_deleted_bytes() {
    let db = Sqlite::new().await.unwrap();
    db.exec("PRAGMA journal_mode = WAL").await;
    let store = db.store(true, Signing::V1).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    let secret = "Zyxgard-the-recognizable";
    customers
        .dispatch(register("c1", "p1", secret), ctx())
        .await
        .unwrap();
    let has = |db: &Sqlite| {
        db.bytes()
            .windows(secret.len())
            .any(|part| part == secret.as_bytes())
    };
    assert!(has(&db));
    store.erase_subject("p1").await.unwrap();
    db.exec("VACUUM; PRAGMA wal_checkpoint(TRUNCATE);").await;
    assert!(!has(&db));
}

/// The tables come from the Diesel migration `create_forgettable_payloads`: a start with the
/// setting on never creates them, and says which command to run.
#[tokio::test]
async fn the_setting_needs_the_migration() {
    let db = Sqlite::new().await.unwrap();
    db.exec(
        "DROP TABLE event_personal_erasures; DROP INDEX idx_event_personal_data_subject; \
         DROP TABLE event_personal_data",
    )
    .await;
    let off = SqliteEventStore::new(db.url()).await.unwrap();
    off.with_forgettable_payloads(false).await.unwrap();
    let store = SqliteEventStore::new(db.url()).await.unwrap();
    let error = match store.with_forgettable_payloads(true).await {
        Ok(_) => panic!("started without the tables"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains("ARC_FORGETTABLE_PAYLOADS=true"), "{error}");
    assert!(error.contains("create_forgettable_payloads"), "{error}");
    assert!(error.contains("`make migrate`"), "{error}");
    assert!(!db.tables().await.iter().any(|t| t.contains("personal")));
}
