//! `events append-only off`: the one-shot removal of the append-only trigger on `events`.
//! `ARC_EVENTS_APPEND_ONLY` only ever installs it. Guide: `docs/append-only-events.md`.
use crate::helpers::config::DatabaseConfig;
use std::io;

/// How to call it, for error messages.
pub const USAGE: &str = "usage: events append-only off";

/// Run `events <args>`, with `args` the words after `events` (for example
/// `["append-only", "off"]`), against `database`. Logs what it did at INFO (target `arc_web`).
///
/// # Errors
///
/// Other arguments ([`USAGE`]), or the database refused (for example a role that does not own
/// `events`).
pub async fn run(args: &[String], database: &DatabaseConfig) -> io::Result<()> {
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    if words != ["append-only", "off"] {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unknown events command `{}`; {USAGE}", words.join(" ")),
        ));
    }
    let removed = arc_stack::es_stack::remove_events_append_only(database.driver, &database.url)
        .await
        .map_err(|error| io::Error::other(error.to_string()))?;
    tracing::info!("{}", outcome(removed));
    Ok(())
}

fn outcome(removed: bool) -> &'static str {
    if removed {
        "Removed the append-only trigger on events. A process that starts with \
         ARC_EVENTS_APPEND_ONLY=true installs it again: set it to false or remove it everywhere \
         first."
    } else {
        "No append-only trigger on events: nothing to remove."
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::helpers::config::DatabaseDriver;

    fn sqlite(url: &str) -> DatabaseConfig {
        DatabaseConfig::resolve(Some(DatabaseDriver::Sqlite.as_str()), Some(url)).unwrap()
    }

    #[tokio::test]
    async fn other_words_are_refused_with_the_usage() {
        let database = sqlite("/nowhere/arc.db");
        for args in [&[][..], &["append-only"], &["append-only", "on"], &["off"]] {
            let args: Vec<String> = args.iter().map(|word| word.to_string()).collect();
            let error = run(&args, &database).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(error.to_string().ends_with(USAGE), "{error}");
        }
    }

    #[tokio::test]
    async fn it_removes_the_triggers() {
        use diesel::{connection::SimpleConnection, Connection, SqliteConnection};
        let path = std::env::temp_dir().join(format!("arc-events-off-{}.db", uuid::Uuid::new_v4()));
        let url = path.to_str().unwrap();
        SqliteConnection::establish(url)
            .unwrap()
            .batch_execute(
                "CREATE TABLE events (id INTEGER PRIMARY KEY, integrity_signature TEXT); \
                 CREATE TRIGGER arc_events_no_delete BEFORE DELETE ON events BEGIN SELECT RAISE(ABORT, 'kept'); END",
            )
            .unwrap();
        let args = ["append-only".to_string(), "off".to_string()];
        run(&args, &sqlite(url)).await.unwrap();
        run(&args, &sqlite(url)).await.unwrap();
        let mut conn = SqliteConnection::establish(url).unwrap();
        conn.batch_execute("DELETE FROM events").unwrap();
        let _ = std::fs::remove_file(&path);
        assert!(outcome(true).starts_with("Removed"));
    }
}
