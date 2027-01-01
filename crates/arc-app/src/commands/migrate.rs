use crate::database::seeders::create_users::seed_default_user;
use crate::domain::user::aggregate::UserAggregate;
use crate::helpers::config;
use crate::helpers::config::DatabaseDriver;
use crate::helpers::database::{get_connection, MIGRATIONS};
use crate::helpers::es_stack;

use diesel::r2d2::{ConnectionManager, PooledConnection};
use diesel::SqliteConnection;
use diesel_migrations::MigrationHarness;
use std::env;
use std::fs;
use std::io;
use tracing::info;

/// Runs pending database migrations for the configured driver. Supports
/// `--fresh` to drop and recreate the database, and `--seed` to populate with
/// default data after migration.
pub async fn run(args: &[String]) -> io::Result<()> {
    info!("Starting migration procedure");

    match DatabaseDriver::from_env() {
        DatabaseDriver::Sqlite => run_sqlite(args).await,
        DatabaseDriver::Postgres => run_postgres(args).await,
    }
}

async fn run_sqlite(args: &[String]) -> io::Result<()> {
    if args.contains(&"--fresh".to_string()) {
        info!("Reverting all migrations");
        let database: String =
            env::var("DATABASE_URL").unwrap_or_else(|_| "database/database.sqlite".to_string());
        fs::remove_file(&database).expect("Failed to remove database file");
        info!("Removed database file: {}", database);
    }

    info!("Running pending migrations");
    let mut conn: PooledConnection<ConnectionManager<SqliteConnection>> = get_connection();
    conn.run_pending_migrations(MIGRATIONS)
        .expect("Failed to run migrations");
    info!("Migrations completed successfully");

    if args.contains(&"--seed".to_string()) {
        run_seed().await;
    }

    Ok(())
}

#[cfg(feature = "postgres")]
async fn run_postgres(args: &[String]) -> io::Result<()> {
    use arc_es_postgres::{PostgresEventStore, PostgresReadModelStore};

    if args.contains(&"--fresh".to_string()) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "`migrate --fresh` is not supported for DATABASE_DRIVER=postgres; \
             drop and recreate the Postgres database out of band",
        ));
    }

    let append_only = config::events_append_only()?;
    let forgettable = config::forgettable_payloads()?;
    let url = config::database_url();
    info!("Initializing Postgres schema");
    let event_store = PostgresEventStore::new(&url)
        .await
        .expect("Failed to connect Postgres event store")
        .with_append_only(append_only)
        .with_forgettable_payloads(forgettable);
    event_store
        .initialize_schema()
        .await
        .expect("Failed to initialize Postgres event-store schema");
    let read_model_store = PostgresReadModelStore::new(&url)
        .await
        .expect("Failed to connect Postgres read-model store");
    read_model_store
        .initialize_schema()
        .await
        .expect("Failed to initialize Postgres read-model schema");
    info!("Postgres schema initialized");

    if args.contains(&"--seed".to_string()) {
        run_seed().await;
    }

    Ok(())
}

#[cfg(not(feature = "postgres"))]
async fn run_postgres(_args: &[String]) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "DATABASE_DRIVER=postgres requires building with the `postgres` cargo feature",
    ))
}

async fn run_seed() {
    info!("Running seeders");
    let stack = es_stack::build::<UserAggregate>(
        &config::database_url(),
        crate::user_projectors(),
        crate::user_snapshot_policy(),
    )
    .await
    .expect("Failed to build ES stack");
    seed_default_user(&stack.command_bus, stack.read_model_store.as_ref())
        .await
        .expect("Failed to seed default user");
    info!("Seeders completed successfully");
}

#[cfg(all(test, feature = "postgres"))]
mod tests {
    use sqlx_core::{query_scalar::query_scalar, raw_sql::raw_sql, sql_str::AssertSqlSafe};
    use std::process::{Command, Output};

    const CHILD: &str = "ARC_TEST_MIGRATE_CHILD";

    /// `migrate` in a process of its own, with settings in the environment. This test executable
    /// and not `target/debug/arc`: `arc-web-cli` has a program of that name too, and a build of the
    /// workspace leaves whichever was linked last.
    fn migrate(url: &str, forgettable: Option<&str>) -> Output {
        migrate_with(url, forgettable, None)
    }

    fn migrate_with(url: &str, forgettable: Option<&str>, append_only: Option<&str>) -> Output {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "--nocapture"])
            .arg("commands::migrate::tests::child_runs_migrate")
            .env(CHILD, "1")
            .env("DATABASE_DRIVER", "postgres")
            .env("DATABASE_URL", url)
            .env_remove("ARC_EVENTS_APPEND_ONLY")
            .env_remove("ARC_FORGETTABLE_PAYLOADS");
        if let Some(value) = forgettable {
            command.env("ARC_FORGETTABLE_PAYLOADS", value);
        }
        if let Some(value) = append_only {
            command.env("ARC_EVENTS_APPEND_ONLY", value);
        }
        command.output().unwrap()
    }

    /// Does nothing unless [`migrate`] started it.
    #[tokio::test]
    async fn child_runs_migrate() {
        if std::env::var_os(CHILD).is_some() {
            super::run(&[]).await.unwrap();
        }
    }

    /// The role of `migrate` may create tables, the role of the server perhaps not.
    #[tokio::test]
    async fn migrate_creates_the_tables_for_forgettable_payloads() {
        let Ok(base) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
            return;
        };
        let schema = format!("arc_migrate_{}", uuid::Uuid::new_v4().simple());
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
        let tables = async |pattern: &str| -> Vec<String> {
            query_scalar(AssertSqlSafe(format!(
                "SELECT tablename::text FROM pg_tables \
                 WHERE schemaname = '{schema}' AND tablename LIKE '{pattern}' ORDER BY 1"
            )))
            .fetch_all(&admin)
            .await
            .unwrap()
        };
        run(format!("CREATE SCHEMA {schema}")).await;

        let wrong = migrate(&url, Some("yes"));
        assert!(!wrong.status.success(), "{wrong:?}");
        let error = String::from_utf8_lossy(&wrong.stderr);
        assert!(error.contains("ARC_FORGETTABLE_PAYLOADS"), "{error}");

        let off = migrate(&url, None);
        assert!(off.status.success(), "{off:?}");
        assert_eq!(tables("events").await, ["events"]);
        assert!(tables("event_personal%").await.is_empty());

        let on = migrate(&url, Some("true"));
        assert!(on.status.success(), "{on:?}");
        assert_eq!(
            tables("event_personal%").await,
            ["event_personal_data", "event_personal_erasures"]
        );
        run(format!("DROP SCHEMA {schema} CASCADE")).await;
    }

    /// A `migrate` from a laptop with `ARC_EVENTS_APPEND_ONLY=false` leaves the trigger of the
    /// servers in place; only `events append-only off` removes it.
    #[tokio::test]
    async fn migrate_with_append_only_false_keeps_the_trigger() {
        let Ok(base) = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL") else {
            return;
        };
        let schema = format!("arc_migrate_{}", uuid::Uuid::new_v4().simple());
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
        let triggers = async || -> i64 {
            query_scalar(AssertSqlSafe(format!(
                "SELECT count(*) FROM pg_trigger g JOIN pg_class c ON c.oid = g.tgrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = '{schema}' AND g.tgname = 'arc_events_append_only'"
            )))
            .fetch_one(&admin)
            .await
            .unwrap()
        };
        run(format!("CREATE SCHEMA {schema}")).await;
        for (value, expected) in [(Some("true"), 1), (Some("false"), 1), (None, 1)] {
            let done = migrate_with(&url, None, value);
            assert!(done.status.success(), "{done:?}");
            assert_eq!(triggers().await, expected, "{value:?}");
        }
        let database = arc_web::helpers::config::DatabaseConfig::resolve(
            Some(arc_web::helpers::config::DatabaseDriver::Postgres.as_str()),
            Some(&url),
        )
        .unwrap();
        let off = ["append-only".to_string(), "off".to_string()];
        arc_web::commands::events::run(&off, &database)
            .await
            .unwrap();
        assert_eq!(triggers().await, 0);
        run(format!("DROP SCHEMA {schema} CASCADE")).await;
    }
}
