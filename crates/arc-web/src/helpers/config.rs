use std::env;

/// Default database file path used when DATABASE_URL is not set
pub const DEFAULT_DATABASE_URL: &str = arc_stack::config::DEFAULT_SQLITE_DATABASE_URL;

/// Default database connection pool size
pub const DEFAULT_POOL_LIMIT: u32 = 10;

/// Default number of new aggregate events between user snapshots.
pub const DEFAULT_USER_SNAPSHOT_INTERVAL_EVENTS: i64 = 5;

pub use arc_stack::config::{
    event_integrity_key, event_integrity_key_id, event_integrity_sign_actor, events_append_only,
    forgettable_payloads, normalize_database_url, on_off_setting, parse_on_off_setting,
    DatabaseConfig, DatabaseDriver,
};

/// The application's database URL, resolved by [`DatabaseConfig::from_env`]
/// from `DATABASE_URL` and `DATABASE_DRIVER`.
///
/// Startup paths (`ArcAppBuilder::serve`, `setup_plugins`, generated
/// `setup`/`migrate`) validate the configuration first and fail on any
/// disagreement. When the configuration does not resolve, this returns the raw
/// `DATABASE_URL` (or the SQLite default) so callers that only need a string
/// keep working; the error surfaces at the next validated step.
pub fn database_url() -> String {
    match DatabaseConfig::from_env() {
        Ok(config) => config.url,
        Err(_) => env::var("DATABASE_URL")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_DATABASE_URL.to_string()),
    }
}

/// Number of new events between aggregate snapshots (`USER_SNAPSHOT_INTERVAL_EVENTS`,
/// default 5). Values <= 0 return `None`, which callers map to
/// `SnapshotPolicy::Disabled`; snapshots never change command results.
pub fn user_snapshot_interval_events() -> Option<i64> {
    let interval = env::var("USER_SNAPSHOT_INTERVAL_EVENTS")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(|value| {
            value
                .parse()
                .expect("USER_SNAPSHOT_INTERVAL_EVENTS must be a number")
        })
        .unwrap_or(DEFAULT_USER_SNAPSHOT_INTERVAL_EVENTS);

    (interval > 0).then_some(interval)
}

/// Get the database pool limit from environment or use default
pub fn database_pool_limit() -> u32 {
    env::var("DATABASE_POOL_LIMIT")
        .unwrap_or_else(|_| DEFAULT_POOL_LIMIT.to_string())
        .parse()
        .expect("DATABASE_POOL_LIMIT must be a number")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;

    #[test]
    #[serial]
    fn database_url_follows_the_resolver() {
        env::remove_var("DATABASE_DRIVER");
        env::remove_var("DATABASE_URL");
        assert_eq!(database_url(), DEFAULT_DATABASE_URL);
        env::set_var("DATABASE_URL", "data/app.sqlite");
        assert_eq!(database_url(), "data/app.sqlite");
        env::set_var("DATABASE_DRIVER", "postgres");
        // Unresolvable: the raw URL is returned and validated startup fails.
        assert_eq!(database_url(), "data/app.sqlite");
        assert!(DatabaseConfig::from_env().is_err());
        env::remove_var("DATABASE_DRIVER");
        env::remove_var("DATABASE_URL");
    }

    #[test]
    #[serial]
    fn user_snapshot_interval_defaults_to_five_events() {
        env::remove_var("USER_SNAPSHOT_INTERVAL_EVENTS");
        assert_eq!(DEFAULT_USER_SNAPSHOT_INTERVAL_EVENTS, 5);
        assert_eq!(user_snapshot_interval_events(), Some(5));
    }

    #[test]
    #[serial]
    fn user_snapshot_interval_reads_env_override() {
        env::set_var("USER_SNAPSHOT_INTERVAL_EVENTS", "25");
        assert_eq!(user_snapshot_interval_events(), Some(25));
        env::remove_var("USER_SNAPSHOT_INTERVAL_EVENTS");
    }

    #[test]
    #[serial]
    fn user_snapshot_interval_non_positive_disables_snapshots() {
        env::set_var("USER_SNAPSHOT_INTERVAL_EVENTS", "0");
        assert_eq!(user_snapshot_interval_events(), None);
        env::remove_var("USER_SNAPSHOT_INTERVAL_EVENTS");
    }
}
