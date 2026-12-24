//! `EVENT_INTEGRITY_SIGN_ACTOR` through `build_stores`. In a test binary of its own, serial:
//! the setting is read from the process environment.
use arc_core::audit::AuditMetadata;
use arc_core::event::{Event, NewEvent};
use arc_core::event_store::VersionCheck;
use arc_stack::config::{event_integrity_sign_actor, DatabaseDriver};
use arc_stack::es_stack::build_stores;
use serial_test::serial;

const KEY: &str = "arc-stack-sign-actor-test-key-0123456789";
const VARIABLES: [&str; 3] = [
    "EVENT_INTEGRITY_KEY",
    "EVENT_INTEGRITY_KEY_ID",
    "EVENT_INTEGRITY_SIGN_ACTOR",
];

/// Exactly these settings, until dropped.
struct Settings;

impl Settings {
    fn new(key: Option<&str>, sign_actor: Option<&str>) -> Self {
        drop(Settings);
        for (name, value) in [(VARIABLES[0], key), (VARIABLES[2], sign_actor)] {
            if let Some(value) = value {
                std::env::set_var(name, value);
            }
        }
        Settings
    }
}

impl Drop for Settings {
    fn drop(&mut self) {
        for name in VARIABLES {
            std::env::remove_var(name);
        }
    }
}

/// Save one event with the settings in effect, change its actor with `tamper`, and say whether
/// it still loads. `read_with` is the setting of the process that reads it.
async fn loads_after_tampering(
    driver: DatabaseDriver,
    url: &str,
    write_with: Option<&str>,
    read_with: Option<&str>,
    tamper: impl AsyncFnOnce(),
) -> bool {
    let settings = Settings::new(Some(KEY), write_with);
    let store = build_stores(driver, url).await.unwrap().command_event_store;
    let event = Event::new(NewEvent {
        aggregate_type: "Signed",
        aggregate_id: "s",
        sequence: 1,
        event_type: "Created",
        payload: serde_json::json!({}),
    })
    .with_audit(AuditMetadata::system());
    store
        .append("s", VersionCheck::New, vec![event])
        .await
        .unwrap();
    drop(settings);
    let _settings = Settings::new(Some(KEY), read_with);
    let store = build_stores(driver, url).await.unwrap().command_event_store;
    assert_eq!(store.load("s").await.unwrap().len(), 1);
    tamper().await;
    store.load("s").await.is_ok()
}

const CASES: [(Option<&str>, Option<&str>, bool); 4] = [
    (None, None, true),
    (Some("false"), Some("true"), true),
    (Some("true"), Some("true"), false),
    (Some("1"), None, false),
];

async fn refusal(driver: DatabaseDriver, url: &str) -> String {
    match build_stores(driver, url).await {
        Ok(_) => panic!("the stores were built"),
        Err(error) => error.to_string(),
    }
}

/// Before any connection: the address does not have to exist.
async fn wrong_settings_refuse_to_start(driver: DatabaseDriver, url: &str) {
    let _settings = Settings::new(None, Some("true"));
    let error = refusal(driver, url).await;
    assert_eq!(
        error,
        "EVENT_INTEGRITY_SIGN_ACTOR needs EVENT_INTEGRITY_KEY"
    );
    let _settings = Settings::new(Some(KEY), Some("yes"));
    let error = refusal(driver, url).await;
    assert!(
        error.contains("invalid EVENT_INTEGRITY_SIGN_ACTOR `yes`"),
        "{error}"
    );
}

#[test]
#[serial]
fn sign_actor_defaults_to_false() {
    let _settings = Settings::new(None, None);
    assert!(!event_integrity_sign_actor().unwrap());
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use super::*;
    use diesel::{connection::SimpleConnection, Connection, SqliteConnection};

    #[tokio::test]
    #[serial]
    async fn sqlite_signs_the_actor_only_when_asked() {
        for (write_with, read_with, loads) in CASES {
            let path =
                std::env::temp_dir().join(format!("arc-sign-actor-{}.db", uuid::Uuid::new_v4()));
            let url = path.to_str().unwrap();
            let mut db = SqliteConnection::establish(url).unwrap();
            db.batch_execute(include_str!("support/schema.sql"))
                .unwrap();
            let tamper = async || {
                db.batch_execute("UPDATE events SET actor_id = 'someone-else'")
                    .unwrap();
            };
            let result =
                loads_after_tampering(DatabaseDriver::Sqlite, url, write_with, read_with, tamper)
                    .await;
            let _ = std::fs::remove_file(&path);
            assert_eq!(result, loads, "{write_with:?} {read_with:?}");
        }
    }

    #[tokio::test]
    #[serial]
    async fn sqlite_refuses_wrong_settings() {
        wrong_settings_refuse_to_start(DatabaseDriver::Sqlite, "/nowhere/arc.db").await;
    }
}

#[cfg(feature = "postgres")]
mod postgres {
    use super::*;
    use sqlx_core::{raw_sql::raw_sql, sql_str::AssertSqlSafe};

    #[tokio::test]
    #[serial]
    async fn postgres_signs_the_actor_only_when_asked() {
        let Ok(base) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
            eprintln!("skipped: no live database configured");
            return;
        };
        let admin = sqlx_postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&base)
            .await
            .unwrap();
        let run = async |sql: String| {
            raw_sql(AssertSqlSafe(sql)).execute(&admin).await.unwrap();
        };
        for (write_with, read_with, loads) in CASES {
            let schema = format!("arc_sign_actor_{}", uuid::Uuid::new_v4().simple());
            run(format!("CREATE SCHEMA {schema}")).await;
            let separator = if base.contains('?') { '&' } else { '?' };
            let url = format!("{base}{separator}options=-csearch_path%3D{schema}");
            let tamper = async || {
                run(format!(
                    "UPDATE {schema}.events SET actor_id = 'someone-else'"
                ))
                .await;
            };
            let result = loads_after_tampering(
                DatabaseDriver::Postgres,
                &url,
                write_with,
                read_with,
                tamper,
            )
            .await;
            run(format!("DROP SCHEMA {schema} CASCADE")).await;
            assert_eq!(result, loads, "{write_with:?} {read_with:?}");
        }
    }

    #[tokio::test]
    #[serial]
    async fn postgres_refuses_wrong_settings() {
        wrong_settings_refuse_to_start(DatabaseDriver::Postgres, "postgres://127.0.0.1:1/x").await;
    }
}
