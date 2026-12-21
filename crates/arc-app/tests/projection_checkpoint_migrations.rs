//! ADR 0006 criterion 1, kept in this unpublished crate because it reads
//! workspace files (the repository migration and both `arc_base` templates)
//! that are not packaged with `arc-es-sqlite`.
use diesel::{connection::SimpleConnection, prelude::*};

struct Db(std::path::PathBuf);

impl Db {
    fn connect(&self) -> SqliteConnection {
        SqliteConnection::establish(self.0.to_str().unwrap()).unwrap()
    }
    fn exec(&self, sql: &str) {
        self.connect().batch_execute(sql).unwrap();
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Criterion 1: the repository migration creates the table with its primary key
/// and `down.sql` drops it; both `arc_base` templates contain the same DDL.
#[test]
fn the_migration_and_both_arc_base_templates_create_the_table_and_the_down_migration_drops_it() {
    fn table_columns(db: &Db) -> Vec<(String, i32)> {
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
    let fresh = || Db(std::env::temp_dir().join(format!("arc-mig-{}.db", uuid::Uuid::new_v4())));

    let db = fresh();
    db.exec(include_str!(
        "../../../migrations/2026-12-20-000001_create_projection_checkpoints/up.sql"
    ));

    assert_eq!(table_columns(&db), expected);
    db.exec(include_str!(
        "../../../migrations/2026-12-20-000001_create_projection_checkpoints/down.sql"
    ));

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
        db.exec(up);
        assert_eq!(table_columns(&db), expected);
        db.exec(down);
        assert!(table_columns(&db).is_empty());
    }
}
