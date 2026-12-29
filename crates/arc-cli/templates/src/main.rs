use std::{env, fs, path::Path};

use anyhow::{bail, Context};
use arc_web::helpers::config::{DatabaseConfig, DatabaseDriver};
use arc_web::{ArcApp, ArcAppBuilder, PluginSetupContext};
use diesel::prelude::*;
use diesel_migrations::{embed_migrations, EmbeddedMigrations, MigrationHarness};
use rand::RngCore;
use tracing::info;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::domain::AppAggregate;
// arc:resource-imports
// arc:plugin-imports

mod domain;
mod routes;
// {{ui-module}}

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("./migrations");

/// The database backend chosen with `arc new --database`. The application
/// refuses a DATABASE_URL or DATABASE_DRIVER naming another backend; Cargo.toml
/// must agree (arc-web's `postgres` feature for PostgreSQL).
const DATABASE: DatabaseDriver = DatabaseDriver::{{database-variant}};

#[actix_web::main]
async fn main() -> anyhow::Result<()> {
    let command = env::args().nth(1).unwrap_or_else(|| "serve".to_string());
    if command == "setup" {
        prepare_env()?;
    }
    dotenvy::dotenv().ok();
    init_logging();
    match command.as_str() {
        "setup" => {
            let database = database()?;
            migrate(&database)?;
            setup_plugins(&database).await?;
            println!("Setup complete. Run `make dev`.");
            Ok(())
        }
        "migrate" => migrate(&database()?),
        "serve" => serve().await,
        // `events append-only off`: ARC_EVENTS_APPEND_ONLY only ever installs the trigger.
        "events" => {
            let args: Vec<String> = env::args().skip(2).collect();
            Ok(arc_web::commands::events::run(&args, &database()?).await?)
        }
        other => bail!("unknown command `{other}`; expected setup, migrate, serve, or events"),
    }
}

fn builder() -> ArcAppBuilder {
    ArcApp::builder()
        .database(DATABASE)
        .register_aggregate::<AppAggregate>()
        // {{ui-host-registration}}
        // arc:resource-registrations
        // arc:plugin-registrations
        .register_routes(routes::config)
}

/// `DATABASE_URL` and `DATABASE_DRIVER`, checked against [`DATABASE`] before
/// anything is opened.
fn database() -> anyhow::Result<DatabaseConfig> {
    Ok(DatabaseConfig::from_env_pinned(Some(DATABASE))?)
}

async fn setup_plugins(database: &DatabaseConfig) -> anyhow::Result<()> {
    builder()
        .setup_plugins(&PluginSetupContext {
            database_url: &database.url,
            project_root: Path::new("."),
        })
        .await?;
    Ok(())
}

fn init_logging() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,actix_web=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();
}
fn prepare_env() -> anyhow::Result<()> {
    if !Path::new(".env").exists() {
        let example = fs::read_to_string(".env.example").context("missing .env.example")?;
        let mut secret = [0_u8; 64];
        rand::thread_rng().fill_bytes(&mut secret);
        let secret = secret
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        fs::write(".env", example.replace("generate-me", &secret))?;
    }
    Ok(())
}
fn migrate(database: &DatabaseConfig) -> anyhow::Result<()> {
    // {{migrate-connection}}
    connection
        .run_pending_migrations(MIGRATIONS)
        .map_err(|e| anyhow::anyhow!("migration failed: {e}"))?;
    Ok(())
}
async fn serve() -> anyhow::Result<()> {
    for key in ["APP_URL", "SECRET_KEY", "DATABASE_URL"] {
        if env::var_os(key).is_none() {
            bail!("missing {key}; run `make setup` first");
        }
    }
    let host = env::var("APP_URL")?;
    let port = env::var("APP_PORT")
        .unwrap_or_else(|_| "8080".into())
        .parse::<u16>()?;
    info!(url=%format!("http://{host}:{port}"),"Arc application starting");
    builder().serve(host, port).await?;
    Ok(())
}
