//! The `2026-12-06-000001_convert_publication_markers` migration: per-event markers carried
//! over to the publication cursor without losing a pending event, and back.
//!
//! Kept in this unpublished crate because it reads workspace files (the repository migration
//! and `arc-es-sqlite`'s schema fixture) that are not packaged with `arc-es-sqlite`.
use std::time::Duration;

use arc_core::{
    command_bus::CommandContext,
    event::{Event, NewEvent},
    event_store::{EventStore, VersionCheck},
};
use arc_es_sqlite::SqliteEventStore;
use diesel::{connection::SimpleConnection, prelude::*, sql_types::BigInt};

const UP: &str =
    include_str!("../../../migrations/2026-12-06-000001_convert_publication_markers/up.sql");
const DOWN: &str =
    include_str!("../../../migrations/2026-12-06-000001_convert_publication_markers/down.sql");

struct Database(std::path::PathBuf);

impl Database {
    /// The schema with four `User` events, ids 1 to 4 (aggregate ids `u1` to `u4`).
    async fn with_four_events() -> (Self, SqliteEventStore) {
        let path = std::env::temp_dir().join(format!("arc-markers-{}.db", uuid::Uuid::new_v4()));
        let db = Self(path);
        db.exec(include_str!(
            "../../arc-es-sqlite/tests/fixtures/schema.sql"
        ));
        let store = SqliteEventStore::new(db.url())
            .await
            .unwrap()
            .with_publication_grace(Duration::ZERO);
        for n in 1..=4 {
            let id = format!("u{n}");
            let mut event = Event::new(NewEvent {
                aggregate_type: "User",
                aggregate_id: &id,
                sequence: 1,
                event_type: "Registered",
                payload: serde_json::json!({}),
            });
            event.audit = CommandContext::system().to_audit().unwrap();
            store
                .append_to("User", &id, VersionCheck::New, vec![event])
                .await
                .unwrap();
        }
        (db, store)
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

    fn ids(&self, sql: &str) -> Vec<i64> {
        #[derive(QueryableByName)]
        struct Row {
            #[diesel(sql_type = BigInt)]
            id: i64,
        }
        let mut conn = SqliteConnection::establish(self.url()).unwrap();
        diesel::sql_query(sql)
            .load::<Row>(&mut conn)
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect()
    }

    fn cursor(&self) -> Vec<i64> {
        self.ids(
            "SELECT last_event_id AS id FROM event_publication_cursors \
             WHERE aggregate_type = 'User'",
        )
    }

    fn acks(&self) -> Vec<i64> {
        self.ids("SELECT id FROM event_publication_acks ORDER BY id")
    }

    fn markers(&self) -> Vec<i64> {
        self.ids(
            "SELECT e.id AS id FROM event_publications p \
             JOIN events e ON e.event_id = p.event_id ORDER BY e.id",
        )
    }

    /// Mark the event with row id `id` as pending, as earlier versions did.
    fn mark(&self, id: i64) {
        self.exec(&format!(
            "INSERT INTO event_publications (event_id) SELECT event_id FROM events WHERE id = {id}"
        ));
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

async fn pending(store: &SqliteEventStore) -> Vec<String> {
    store
        .pending_publications("User", 100)
        .await
        .unwrap()
        .into_iter()
        .map(|event| event.aggregate_id)
        .collect()
}

#[tokio::test]
async fn a_marker_below_an_existing_cursor_lowers_it() {
    let (db, store) = Database::with_four_events().await;
    db.exec("INSERT INTO event_publication_cursors VALUES ('User', 3)");
    db.mark(2);
    db.exec(UP);
    assert_eq!(db.cursor(), [1]);
    assert_eq!(db.acks(), [3]);
    assert!(db.markers().is_empty());
    assert_eq!(pending(&store).await, ["u2", "u4"]);
}

#[tokio::test]
async fn a_type_without_a_cursor_starts_below_its_oldest_marker() {
    let (db, store) = Database::with_four_events().await;
    db.mark(3);
    db.exec(UP);
    assert_eq!(db.cursor(), [2]);
    assert_eq!(db.acks(), [4]);
    assert!(db.markers().is_empty());
    assert_eq!(pending(&store).await, ["u3"]);
}

#[tokio::test]
async fn a_cursor_below_every_marker_is_kept() {
    let (db, store) = Database::with_four_events().await;
    db.exec("INSERT INTO event_publication_cursors VALUES ('User', 1)");
    db.mark(3);
    db.exec(UP);
    assert_eq!(db.cursor(), [1]);
    assert!(db.acks().is_empty());
    assert!(db.markers().is_empty());
    assert_eq!(pending(&store).await, ["u2", "u3", "u4"]);
}

#[tokio::test]
async fn down_restores_a_marker_for_every_pending_event_and_up_converts_them_back() {
    let (db, store) = Database::with_four_events().await;
    db.exec("INSERT INTO event_publication_cursors VALUES ('User', 3)");
    db.mark(2);
    db.exec(UP);
    db.exec(DOWN);
    assert_eq!(db.markers(), [2, 4]);
    db.exec(UP);
    assert_eq!(db.cursor(), [1]);
    assert_eq!(db.acks(), [3]);
    assert!(db.markers().is_empty());
    assert_eq!(pending(&store).await, ["u2", "u4"]);
}

#[tokio::test]
async fn running_up_twice_changes_nothing_the_second_time() {
    let (db, _store) = Database::with_four_events().await;
    db.exec("INSERT INTO event_publication_cursors VALUES ('User', 3)");
    db.mark(2);
    db.exec(UP);
    let first = (db.cursor(), db.acks(), db.markers());
    db.exec(UP);
    assert_eq!((db.cursor(), db.acks(), db.markers()), first);
}
