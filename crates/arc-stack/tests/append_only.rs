//! `ARC_EVENTS_APPEND_ONLY` through `build_stores`. In a test binary of its own, serial: the
//! setting is read from the process environment.
use arc_core::audit::AuditMetadata;
use arc_core::event::{Event, NewEvent};
use arc_core::event_store::VersionCheck;
use arc_stack::config::{events_append_only, DatabaseDriver};
use arc_stack::es_stack::{build_stores, remove_events_append_only};
use serial_test::serial;

const NAME: &str = "ARC_EVENTS_APPEND_ONLY";

/// The setting, until dropped.
struct Setting;

impl Setting {
    fn new(value: Option<&str>) -> Self {
        match value {
            Some(value) => std::env::set_var(NAME, value),
            None => std::env::remove_var(NAME),
        }
        Setting
    }
}

impl Drop for Setting {
    fn drop(&mut self) {
        std::env::remove_var(NAME);
    }
}

/// One start after another on the same database, as an operator changes the setting: each start
/// appends an event, and `run` (a statement from outside Arc) is refused only while the trigger
/// is there. The setting only tightens: `"off"` is the `events append-only off` command before
/// the start, with the setting unset.
async fn follows_the_setting(
    driver: DatabaseDriver,
    url: &str,
    mut run: impl AsyncFnMut(&str) -> Result<(), String>,
) {
    let starts = [
        (None, false),
        (Some("false"), false),
        (Some("true"), true),
        (Some("1"), true),
        // Deleting the line does not turn it off, and neither does `false`.
        (None, true),
        (Some("false"), true),
        (Some("0"), true),
        (Some(""), true),
        (Some("off"), false),
        (None, false),
        (Some("false"), false),
        (Some("true"), true),
        (Some("off"), false),
    ];
    for (n, (value, on)) in starts.into_iter().enumerate() {
        let _setting = match value {
            Some("off") => {
                let _unset = Setting::new(None);
                assert!(remove_events_append_only(driver, url).await.unwrap());
                Setting::new(None)
            }
            value => Setting::new(value),
        };
        let store = build_stores(driver, url).await.unwrap().command_event_store;
        let id = format!("a{n}");
        let event = Event::new(NewEvent {
            aggregate_type: "Account",
            aggregate_id: &id,
            sequence: 1,
            event_type: "Opened",
            payload: serde_json::json!({}),
        })
        .with_audit(AuditMetadata::system());
        store
            .append(&id, VersionCheck::New, vec![event])
            .await
            .unwrap();
        for sql in [
            "UPDATE events SET actor_id = 'x'",
            &format!("DELETE FROM events WHERE aggregate_id <> '{id}'"),
        ] {
            match run(sql).await {
                Ok(()) => assert!(!on, "{value:?}: {sql} went through"),
                Err(error) => {
                    assert!(on, "{value:?}: {error}");
                    assert!(error.contains(NAME), "{error}");
                    assert!(error.contains("docs/append-only-events.md"), "{error}");
                }
            }
        }
        assert_eq!(store.load(&id).await.unwrap().len(), 1);
    }
}

/// Before any connection: the address does not have to exist.
async fn a_wrong_value_refuses_to_start(driver: DatabaseDriver, url: &str) {
    let _setting = Setting::new(Some("yes"));
    let error = match build_stores(driver, url).await {
        Ok(_) => panic!("the stores were built"),
        Err(error) => error.to_string(),
    };
    assert_eq!(
        error,
        "invalid ARC_EVENTS_APPEND_ONLY `yes`; expected true or false"
    );
}

/// Unset and `false` both leave the trigger as it is; the start only logs them differently.
#[test]
#[serial]
fn append_only_unset_is_not_false() {
    for (value, expected) in [
        (None, None),
        (Some(" "), None),
        (Some("TRUE"), Some(true)),
        (Some("1"), Some(true)),
        (Some("False"), Some(false)),
        (Some("0"), Some(false)),
    ] {
        let _setting = Setting::new(value);
        assert_eq!(events_append_only().unwrap(), expected, "{value:?}");
    }
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use super::*;
    use diesel::{connection::SimpleConnection, Connection, SqliteConnection};

    #[tokio::test]
    #[serial]
    async fn sqlite_follows_the_setting() {
        let path = std::env::temp_dir().join(format!("arc-append-{}.db", uuid::Uuid::new_v4()));
        let url = path.to_str().unwrap();
        let mut db = SqliteConnection::establish(url).unwrap();
        db.batch_execute(include_str!("support/schema.sql"))
            .unwrap();
        follows_the_setting(DatabaseDriver::Sqlite, url, async |sql| {
            db.batch_execute(sql).map_err(|error| error.to_string())
        })
        .await;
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
    use sqlx_core::{raw_sql::raw_sql, sql_str::AssertSqlSafe};

    #[tokio::test]
    #[serial]
    async fn postgres_follows_the_setting() {
        let Ok(base) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
            eprintln!("skipped: no live database configured");
            return;
        };
        let schema = format!("arc_append_{}", uuid::Uuid::new_v4().simple());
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
            done.map(drop).map_err(|error| error.to_string())
        };
        run(&format!("CREATE SCHEMA {schema}")).await.unwrap();
        follows_the_setting(DatabaseDriver::Postgres, &url, run).await;
        run(&format!("DROP SCHEMA {schema} CASCADE")).await.unwrap();
    }

    #[tokio::test]
    #[serial]
    async fn postgres_refuses_a_wrong_value() {
        a_wrong_value_refuses_to_start(DatabaseDriver::Postgres, "postgres://127.0.0.1:1/x").await;
    }
}
