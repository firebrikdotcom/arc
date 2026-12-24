//! `arc migrate` as an operator runs it: a process of its own, with settings in the environment.
#![cfg(feature = "postgres")]

use sqlx_core::{query_scalar::query_scalar, raw_sql::raw_sql, sql_str::AssertSqlSafe};
use std::path::Path;
use std::process::{Command, Output};

fn migrate(directory: &Path, url: &str, forgettable: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_arc"));
    command
        .arg("migrate")
        .current_dir(directory)
        .env("APP_URL", "127.0.0.1")
        .env("SECRET_KEY", "0".repeat(128))
        .env("DATABASE_DRIVER", "postgres")
        .env("DATABASE_URL", url)
        .env_remove("ARC_EVENTS_APPEND_ONLY")
        .env_remove("ARC_FORGETTABLE_PAYLOADS");
    if let Some(value) = forgettable {
        command.env("ARC_FORGETTABLE_PAYLOADS", value);
    }
    command.output().unwrap()
}

/// The role of `migrate` may create tables, the role of the server perhaps not.
#[tokio::test]
async fn migrate_creates_the_tables_for_forgettable_payloads() {
    let Ok(base) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
        eprintln!("skipped: no live database configured");
        return;
    };
    let schema = format!("arc_migrate_{}", uuid::Uuid::new_v4().simple());
    // An empty `.env` of its own, so that no other one is read.
    let directory = std::env::temp_dir().join(&schema);
    std::fs::create_dir(&directory).unwrap();
    std::fs::write(directory.join(".env"), "").unwrap();
    let separator = if base.contains('?') { '&' } else { '?' };
    let url = format!("{base}{separator}options=-csearch_path%3D{schema}");
    let admin = sqlx_postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let run = async |sql: String| {
        raw_sql(AssertSqlSafe(sql)).execute(&admin).await.unwrap();
    };
    let tables = async || -> Vec<String> {
        query_scalar(AssertSqlSafe(format!(
            "SELECT tablename::text FROM pg_tables \
             WHERE schemaname = '{schema}' AND tablename LIKE 'event_personal%' ORDER BY 1"
        )))
        .fetch_all(&admin)
        .await
        .unwrap()
    };
    run(format!("CREATE SCHEMA {schema}")).await;

    let wrong = migrate(&directory, &url, Some("yes"));
    assert!(!wrong.status.success(), "{wrong:?}");
    let error = String::from_utf8_lossy(&wrong.stderr);
    assert!(error.contains("ARC_FORGETTABLE_PAYLOADS"), "{error}");

    let off = migrate(&directory, &url, None);
    assert!(off.status.success(), "{off:?}");
    assert!(tables().await.is_empty());

    let on = migrate(&directory, &url, Some("true"));
    assert!(on.status.success(), "{on:?}");
    assert_eq!(
        tables().await,
        ["event_personal_data", "event_personal_erasures"]
    );
    run(format!("DROP SCHEMA {schema} CASCADE")).await;
    std::fs::remove_dir_all(directory).unwrap();
}
