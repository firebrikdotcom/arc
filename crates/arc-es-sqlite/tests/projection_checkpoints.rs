//! ADR 0006 acceptance scenarios on real SQLite files.
#[macro_use]
#[path = "../../arc-core/tests/support/checkpoint_scenarios.rs"]
mod checkpoint_scenarios;

use arc_es_sqlite::{SqliteEventStore, SqliteReadModelStore};
use checkpoint_scenarios::{Backend, Rm};
use diesel::{connection::SimpleConnection, prelude::*};
use std::sync::Arc;

struct Sqlite(std::path::PathBuf);

impl Sqlite {
    fn url(&self) -> &str {
        self.0.to_str().unwrap()
    }
    fn connect(&self) -> SqliteConnection {
        SqliteConnection::establish(self.url()).unwrap()
    }
}

impl Drop for Sqlite {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

impl Backend for Sqlite {
    type Events = SqliteEventStore;
    const INTEGRITY: bool = true;
    const FILTERED_READS: bool = true;

    async fn new() -> Option<Self> {
        let path = std::env::temp_dir().join(format!("arc-ck-{}.db", uuid::Uuid::new_v4()));
        let db = Self(path);
        db.connect()
            .batch_execute(include_str!("fixtures/schema.sql"))
            .unwrap();
        Some(db)
    }
    async fn events(&self) -> SqliteEventStore {
        SqliteEventStore::new_with_integrity_key(self.url(), vec![7; 32], "test")
            .await
            .unwrap()
    }
    async fn read_models(&self) -> Rm {
        Arc::new(SqliteReadModelStore::new(self.url()).await.unwrap())
    }
    async fn create_view(&self, table: &str) {
        self.connect()
            .batch_execute(&format!(
                "CREATE TABLE {table} (id TEXT NOT NULL PRIMARY KEY, version BIGINT NOT NULL, data TEXT NOT NULL)"
            ))
            .unwrap();
    }
    async fn exec(&self, sql: &str) {
        self.connect().batch_execute(sql).unwrap();
    }
}

ignored_checkpoint_tests!(Sqlite);
all_checkpoint_tests!(Sqlite);

/// Criterion 1: the shipped schema has the table and its primary key, and a
/// database without it makes the store name the missing migration.
#[tokio::test]
async fn the_schema_fixture_defines_the_checkpoint_primary_key_and_a_missing_table_is_named() {
    let db = Sqlite::new().await.unwrap();
    db.exec("INSERT INTO projection_checkpoints VALUES ('p', 1, 'T', 'a', 1)")
        .await;
    let duplicate = db
        .connect()
        .batch_execute("INSERT INTO projection_checkpoints VALUES ('p', 1, 'T', 'a', 2)");
    assert!(
        duplicate.is_err(),
        "(projection, aggregate_type, aggregate_id) is the key"
    );

    db.exec("DROP TABLE projection_checkpoints").await;
    let rm = db.read_models().await;
    let error = rm
        .checkpoint_versions("p")
        .await
        .expect_err("table is missing")
        .to_string();
    assert!(error.contains("projection_checkpoints"), "{error}");
    assert!(error.to_lowercase().contains("migration"), "{error}");
}

/// Criterion 1: the repository migration creates the table with its primary key
/// and `down.sql` drops it; both `arc_base` templates contain the same DDL.
#[tokio::test]
async fn the_migration_and_both_arc_base_templates_create_the_table_and_the_down_migration_drops_it(
) {
    fn table_columns(db: &Sqlite) -> Vec<(String, i32)> {
        #[derive(QueryableByName)]
        struct Column {
            #[diesel(sql_type = diesel::sql_types::Text)]
            name: String,
            #[diesel(sql_type = diesel::sql_types::Integer)]
            pk: i32,
        }
        diesel::sql_query(
            "SELECT name, pk FROM pragma_table_info('projection_checkpoints') ORDER BY cid",
        )
        .load::<Column>(&mut db.connect())
        .unwrap()
        .into_iter()
        .map(|c| (c.name, c.pk))
        .collect()
    }
    let expected: Vec<(String, i32)> = [
        ("projection", 1),
        ("version", 0),
        ("aggregate_type", 2),
        ("aggregate_id", 3),
        ("last_sequence", 0),
    ]
    .iter()
    .map(|(n, pk)| (n.to_string(), *pk))
    .collect();
    let fresh =
        || Sqlite(std::env::temp_dir().join(format!("arc-mig-{}.db", uuid::Uuid::new_v4())));

    let db = fresh();
    db.exec(include_str!(
        "../../../migrations/2026-12-20-000001_create_projection_checkpoints/up.sql"
    ))
    .await;
    assert_eq!(table_columns(&db), expected);
    db.exec(include_str!(
        "../../../migrations/2026-12-20-000001_create_projection_checkpoints/down.sql"
    ))
    .await;
    assert!(table_columns(&db).is_empty(), "down.sql drops the table");

    for (up, down) in [
        (
            include_str!("../../arc-cli/templates/migrations/arc_base/up.sql"),
            include_str!("../../arc-cli/templates/migrations/arc_base/down.sql"),
        ),
        (
            include_str!(
                "../../arc-cli/templates/android/rust/migrations/00000000000000_arc_base/up.sql"
            ),
            include_str!(
                "../../arc-cli/templates/android/rust/migrations/00000000000000_arc_base/down.sql"
            ),
        ),
    ] {
        let db = fresh();
        db.exec(up).await;
        assert_eq!(table_columns(&db), expected);
        db.exec(down).await;
        assert!(table_columns(&db).is_empty());
    }
}
