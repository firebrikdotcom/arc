//! Signatures that cover the actor, on real SQLite files.
#[macro_use]
#[path = "support/actor_signing_scenarios.rs"]
mod actor_signing_scenarios;

use actor_signing_scenarios::Backend;
use arc_es_sqlite::SqliteEventStore;
use diesel::{connection::SimpleConnection, prelude::*};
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
}

impl Drop for Sqlite {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(QueryableByName)]
struct Signature {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    integrity_signature: Option<String>,
}

impl Backend for Sqlite {
    type Events = SqliteEventStore;

    async fn new() -> Option<Self> {
        let path = std::env::temp_dir().join(format!("arc-actor-{}.db", uuid::Uuid::new_v4()));
        let db = Self(path);
        db.connect()
            .batch_execute(include_str!("fixtures/schema.sql"))
            .unwrap();
        Some(db)
    }
    async fn unsigned(&self) -> SqliteEventStore {
        SqliteEventStore::new(self.url()).await.unwrap()
    }
    async fn signed(&self, key: u8, sign_actor: Option<bool>) -> SqliteEventStore {
        let store = SqliteEventStore::new_with_integrity_key(self.url(), vec![key; 32], "test")
            .await
            .unwrap()
            .with_publication_grace(Duration::ZERO);
        match sign_actor {
            Some(sign_actor) => store.with_actor_signing(sign_actor).unwrap(),
            None => store,
        }
    }
    async fn exec(&self, sql: &str) {
        self.connect().batch_execute(sql).unwrap();
    }
    async fn signatures(&self) -> Vec<Option<String>> {
        diesel::sql_query("SELECT integrity_signature FROM events ORDER BY id")
            .load::<Signature>(&mut self.connect())
            .unwrap()
            .into_iter()
            .map(|row| row.integrity_signature)
            .collect()
    }
}

all_actor_signing_tests!(Sqlite);

#[tokio::test]
async fn actor_signing_needs_a_key() {
    let store = SqliteEventStore::new(":memory:").await.unwrap();
    assert!(store.clone().with_actor_signing(false).is_ok());
    let error = store.with_actor_signing(true).err().unwrap();
    assert!(error.to_string().contains("integrity key"), "{error}");
}
