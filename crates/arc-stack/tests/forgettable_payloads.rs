//! `ARC_FORGETTABLE_PAYLOADS` through the whole stack, and the steps of "Erase a person" in
//! `docs/forgettable-payloads.md`. In a test binary of its own, serial: the settings are read from
//! the process environment.
use arc_core::aggregate::{Aggregate, Command};
use arc_core::command_bus::{CommandContext, SnapshotPolicy};
use arc_core::event::{Event, NewEvent};
use arc_core::personal::{Forgettable, Personal};
use arc_core::projection::{ProjectionError, ProjectionResult, Projector};
use arc_core::read_model_store::{ReadModelStore, Upsert};
use arc_stack::config::{forgettable_payloads, DatabaseDriver};
use arc_stack::es_stack::{build_stores, build_with_driver, EsStack};
use arc_stack::ProjectorReg;
use serial_test::serial;

const NAME: &str = "ARC_FORGETTABLE_PAYLOADS";
const KEY: &str = "EVENT_INTEGRITY_KEY";
const APPEND_ONLY: &str = "ARC_EVENTS_APPEND_ONLY";

/// The settings, until dropped.
struct Settings;

impl Settings {
    fn new(settings: &[(&str, &str)]) -> Self {
        for (name, value) in settings {
            std::env::set_var(name, value);
        }
        Settings
    }
}

impl Drop for Settings {
    fn drop(&mut self) {
        for name in [NAME, KEY, APPEND_ONLY] {
            std::env::remove_var(name);
        }
    }
}

#[derive(Clone)]
struct Rename(&'static str);

impl Command for Rename {
    fn aggregate_id(&self) -> &str {
        "c1"
    }
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Customer {
    version: i64,
    name: Personal<String>,
}

#[derive(serde::Deserialize)]
struct Renamed {
    name: Personal<String>,
}

#[async_trait::async_trait]
impl Aggregate for Customer {
    type Command = Rename;
    type Event = ();
    type Error = std::io::Error;
    fn aggregate_type() -> &'static str {
        "Customer"
    }
    fn version(&self) -> i64 {
        self.version
    }
    async fn handle(&self, Rename(name): Rename) -> Result<Vec<Event>, std::io::Error> {
        Ok(vec![Event::new(NewEvent {
            aggregate_type: "Customer",
            aggregate_id: "c1",
            sequence: self.version + 1,
            event_type: "Renamed",
            payload: serde_json::json!({ "name": name }),
        })])
    }
    fn apply(&mut self, event: &Event) {
        self.version = event.sequence;
        let renamed: Renamed = serde_json::from_value(event.payload.clone()).unwrap();
        self.name = renamed.name;
    }
    fn forgettable(_: &Event) -> Option<Forgettable> {
        Some(Forgettable::new("person-1", ["name"]))
    }
}

struct Items;

#[async_trait::async_trait]
impl Projector for Items {
    fn name(&self) -> &str {
        "items"
    }
    fn handles(&self) -> Vec<String> {
        vec!["Renamed".into()]
    }
    async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        let renamed: Renamed = serde_json::from_value(event.payload.clone())
            .map_err(|e| ProjectionError::other(e.to_string()))?;
        let id = &event.aggregate_id;
        let name = renamed.name.value();
        let row = serde_json::json!({ "id": id, "version": event.sequence, "name": name });
        store
            .upsert(Upsert::new("items", id, row))
            .await
            .map_err(|e| ProjectionError::other(e.to_string()))
    }
}

async fn start(driver: DatabaseDriver, url: &str) -> EsStack<Customer> {
    let items = ProjectorReg::new(Items, "items");
    let every_event = Some(SnapshotPolicy::EveryNEvents(1));
    let stack = build_with_driver(driver, url, vec![items], every_event)
        .await
        .unwrap();
    let report = stack.projection_engine.sync_all().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
    stack
}

/// `dump` returns the whole database as text, in the order of the tables' names.
async fn forget_person_end_to_end(
    driver: DatabaseDriver,
    url: &str,
    dump: impl AsyncFn() -> String,
    run: impl AsyncFn(&str),
) {
    let on = [
        (NAME, "true"),
        (KEY, "arc-stack-forgettable-test-key-0123456789"),
        (APPEND_ONLY, "true"),
    ];
    // Off: refused and not saved in plain text. PostgreSQL creates no table; SQLite's come from
    // its migration and stay empty.
    let settings = Settings::new(&on[1..]);
    let stack = start(driver, url).await;
    let rename = |name| {
        stack
            .command_bus
            .dispatch(Rename(name), CommandContext::system())
    };
    let error = rename("Zyxgard-one").await.unwrap_err().to_string();
    assert!(error.contains(NAME), "{error}");
    let before = dump().await;
    assert!(!before.contains("Zyxgard"), "{before}");
    if driver == DatabaseDriver::Postgres {
        assert!(!before.contains("event_personal"), "{before}");
    }
    drop(settings);

    let _settings = Settings::new(&on);
    let stack = start(driver, url).await;
    for name in ["Zyxgard-one", "Zyxgard-two"] {
        let command = stack
            .command_bus
            .dispatch(Rename(name), CommandContext::system());
        command.await.unwrap();
    }
    let row = stack.read_model_store.get("items", "c1").await.unwrap();
    assert_eq!(row.unwrap()["name"], "Zyxgard-two");
    assert!(dump().await.contains("Zyxgard-one"));

    // Step 2, and its check.
    let report = stack.command_bus.erase_subject("person-1").await.unwrap();
    assert_eq!(report.events, 2);
    let report = stack.command_bus.erase_subject("person-1").await.unwrap();
    assert_eq!(report.events, 0);
    // Step 3.
    let rebuilt = stack.projection_engine.rebuild_projection("items").await;
    rebuilt.unwrap();
    // Step 4.
    run("DELETE FROM snapshots WHERE aggregate_type = 'Customer'").await;

    let after = dump().await;
    assert!(!after.contains("Zyxgard"), "{after}");
    let row = stack.read_model_store.get("items", "c1").await.unwrap();
    assert_eq!(row.unwrap()["name"], serde_json::Value::Null);

    // A restart reads and verifies everything, and goes on.
    let stack = start(driver, url).await;
    let events = stack
        .command_bus
        .event_store()
        .load_stream("Customer", "c1");
    assert_eq!(events.await.unwrap().len(), 2);
    let command = stack
        .command_bus
        .dispatch(Rename("someone else"), CommandContext::system());
    command.await.unwrap();
}

#[test]
#[serial]
fn forgettable_payloads_default_to_off() {
    let _settings = Settings::new(&[]);
    assert!(!forgettable_payloads().unwrap());
    let _settings = Settings::new(&[(NAME, "TRUE")]);
    assert!(forgettable_payloads().unwrap());
}

async fn a_wrong_value_refuses_to_start(driver: DatabaseDriver, url: &str) {
    let _settings = Settings::new(&[(NAME, "yes")]);
    let error = match build_stores(driver, url).await {
        Ok(_) => panic!("the stores were built"),
        Err(error) => error.to_string(),
    };
    assert_eq!(
        error,
        "invalid ARC_FORGETTABLE_PAYLOADS `yes`; expected true or false"
    );
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use super::*;
    use diesel::{connection::SimpleConnection, prelude::*, SqliteConnection};

    #[derive(QueryableByName)]
    struct Text {
        #[diesel(sql_type = diesel::sql_types::Text)]
        t: String,
    }

    #[tokio::test]
    #[serial]
    async fn sqlite_forgets_a_person_end_to_end() {
        let path = std::env::temp_dir().join(format!("arc-forget-{}.db", uuid::Uuid::new_v4()));
        let url = path.to_str().unwrap();
        let connect = || {
            let mut db = SqliteConnection::establish(url).unwrap();
            db.batch_execute("PRAGMA busy_timeout = 5000").unwrap();
            db
        };
        connect()
            .batch_execute(include_str!("support/schema.sql"))
            .unwrap();
        connect()
            .batch_execute(
                "CREATE TABLE items (id TEXT PRIMARY KEY, data TEXT NOT NULL, version BIGINT NOT NULL)",
            )
            .unwrap();
        let texts = |sql: String| -> Vec<String> {
            let rows = diesel::sql_query(sql).load::<Text>(&mut connect()).unwrap();
            rows.into_iter().map(|row| row.t).collect()
        };
        let dump = async || {
            let tables = texts(
                "SELECT name AS t FROM sqlite_master WHERE type = 'table' ORDER BY name".into(),
            );
            let mut dump = String::new();
            for table in tables {
                let columns = texts(format!(
                    "SELECT 'coalesce(CAST(\"' || name || '\" AS TEXT), '''')' AS t \
                     FROM pragma_table_info('{table}')"
                ));
                let columns = columns.join(" || '|' || ");
                let rows = texts(format!("SELECT {columns} AS t FROM {table}"));
                dump.push_str(&format!("{table}: {}\n", rows.join("\n")));
            }
            dump
        };
        let run = async |sql: &str| connect().batch_execute(sql).unwrap();
        forget_person_end_to_end(DatabaseDriver::Sqlite, url, dump, run).await;
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    #[serial]
    async fn sqlite_refuses_a_wrong_value() {
        a_wrong_value_refuses_to_start(DatabaseDriver::Sqlite, "/nowhere/arc.db").await;
    }
}

#[cfg(feature = "postgres")]
mod postgres {
    use super::*;
    use sqlx_core::{query_scalar::query_scalar, raw_sql::raw_sql, sql_str::AssertSqlSafe};

    #[tokio::test]
    #[serial]
    async fn postgres_forgets_a_person_end_to_end() {
        let Ok(base) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
            eprintln!("skipped: no live database configured");
            return;
        };
        let schema = format!("arc_forget_{}", uuid::Uuid::new_v4().simple());
        let separator = if base.contains('?') { '&' } else { '?' };
        let url = format!("{base}{separator}options=-csearch_path%3D{schema}");
        let admin = sqlx_postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        let run = async |sql: &str| {
            let done = raw_sql(AssertSqlSafe(sql.to_string()))
                .execute(&admin)
                .await;
            done.map(drop)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        };
        let texts = async |sql: String| -> Vec<String> {
            let rows = query_scalar(AssertSqlSafe(sql)).fetch_all(&admin).await;
            rows.unwrap()
        };
        let dump = async || {
            let tables = texts(format!(
                "SELECT tablename::text FROM pg_tables WHERE schemaname = '{schema}' ORDER BY 1"
            ))
            .await;
            let mut dump = String::new();
            for table in tables {
                let rows = texts(format!("SELECT row_to_json(t)::text FROM {table} t")).await;
                dump.push_str(&format!("{table}: {}\n", rows.join("\n")));
            }
            dump
        };
        run(&format!("CREATE SCHEMA {schema}")).await;
        run("CREATE TABLE items (id TEXT PRIMARY KEY, version BIGINT NOT NULL, data JSONB NOT NULL)")
            .await;
        forget_person_end_to_end(DatabaseDriver::Postgres, &url, dump, run).await;
        run(&format!("DROP SCHEMA {schema} CASCADE")).await;
    }

    #[tokio::test]
    #[serial]
    async fn postgres_refuses_a_wrong_value() {
        a_wrong_value_refuses_to_start(DatabaseDriver::Postgres, "postgres://127.0.0.1:1/x").await;
    }
}
