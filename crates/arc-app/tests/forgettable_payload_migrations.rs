//! The `2026-12-28-000001_create_forgettable_payloads` migration and both `arc_base` templates
//! create the tables that `SqliteEventStore::with_forgettable_payloads(true)` checks for, and the
//! down migrations drop them. Kept in this unpublished crate because it reads workspace files that
//! are not packaged with `arc-es-sqlite`.
use arc_es_sqlite::SqliteEventStore;
use diesel::{connection::SimpleConnection, prelude::*};

struct Db(std::path::PathBuf);

impl Db {
    fn fresh() -> Self {
        Db(std::env::temp_dir().join(format!("arc-forget-mig-{}.db", uuid::Uuid::new_v4())))
    }
    fn url(&self) -> &str {
        self.0.to_str().unwrap()
    }
    fn exec(&self, sql: &str) {
        SqliteConnection::establish(self.url())
            .unwrap()
            .batch_execute(sql)
            .unwrap();
    }
    /// Every column of the two tables and the index, in order.
    fn schema(&self) -> Vec<String> {
        #[derive(QueryableByName)]
        struct Line {
            #[diesel(sql_type = diesel::sql_types::Text)]
            line: String,
        }
        diesel::sql_query(
            "SELECT m.name || '.' || c.name || ' ' || c.type || ' ' || c.\"notnull\" || ' ' \
             || c.pk AS line FROM sqlite_master m JOIN pragma_table_info(m.name) c \
             WHERE m.name LIKE 'event\\_personal\\_%' ESCAPE '\\' \
             UNION ALL SELECT 'index ' || name || ' ' || tbl_name FROM sqlite_master \
             WHERE type = 'index' AND name = 'idx_event_personal_data_subject' ORDER BY 1",
        )
        .load::<Line>(&mut SqliteConnection::establish(self.url()).unwrap())
        .unwrap()
        .into_iter()
        .map(|line| line.line)
        .collect()
    }
    async fn forgettable_store_starts(&self) -> bool {
        let store = SqliteEventStore::new(self.url()).await.unwrap();
        store.with_forgettable_payloads(true).await.is_ok()
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

const BASE: &str = include_str!("../../arc-es-sqlite/tests/fixtures/schema.sql");

#[tokio::test]
async fn the_migration_and_both_arc_base_templates_create_the_forgettable_tables() {
    let up =
        include_str!("../../../migrations/2026-12-28-000001_create_forgettable_payloads/up.sql");
    let down =
        include_str!("../../../migrations/2026-12-28-000001_create_forgettable_payloads/down.sql");

    // A database of the release before: everything but the new tables.
    let db = Db::fresh();
    db.exec(BASE);
    db.exec(down);
    assert!(db.schema().is_empty());
    assert!(!db.forgettable_store_starts().await);
    db.exec(up);
    let expected = db.schema();
    assert_eq!(expected.len(), 8, "{expected:?}");
    assert!(db.forgettable_store_starts().await);
    // A database that a pre-release build set up at runtime already has them.
    db.exec(up);
    db.exec(down);
    assert!(db.schema().is_empty(), "down.sql drops them");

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
        let db = Db::fresh();
        db.exec(up);
        assert_eq!(db.schema(), expected);
        assert!(db.forgettable_store_starts().await);
        db.exec(down);
        assert!(db.schema().is_empty());
    }
}
