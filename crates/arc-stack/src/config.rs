//! Database selection and event integrity configuration.
//!
//! [`DatabaseConfig`] is the single place that decides which backend an Arc
//! process uses (ADR 0005). The URL says where the data is, `DATABASE_DRIVER`
//! is an optional assertion, a generated application's pinned backend must
//! agree with both, and every disagreement is an error before any connection
//! is opened.
use arc_core::integrity::parse_sign_actor;
use std::{borrow::Cow, env, io};

/// SQLite database used when `DATABASE_URL` is unset and nothing asks for
/// PostgreSQL.
pub const DEFAULT_SQLITE_DATABASE_URL: &str = "database/database.sqlite";

/// Storage backend selected at startup behind the `EventStore` /
/// `ReadModelStore` traits. Parsing is always available; constructing the
/// Postgres stores additionally requires the `postgres` cargo feature.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatabaseDriver {
    Sqlite,
    Postgres,
}

impl DatabaseDriver {
    /// Read `DATABASE_DRIVER` from the environment, defaulting to SQLite.
    ///
    /// Lenient and URL-blind; kept for source compatibility. Startup paths use
    /// [`DatabaseConfig::from_env`], which also checks `DATABASE_URL`.
    pub fn from_env() -> Self {
        Self::parse(&env::var("DATABASE_DRIVER").unwrap_or_else(|_| "sqlite".to_string()))
    }

    /// Parse a driver name. Anything other than a recognized Postgres alias
    /// falls back to SQLite, matching the historical default.
    ///
    /// Kept for source compatibility; startup paths use [`Self::try_parse`].
    pub fn parse(value: &str) -> Self {
        match value.trim().to_ascii_lowercase().as_str() {
            "postgres" | "postgresql" | "pg" => DatabaseDriver::Postgres,
            _ => DatabaseDriver::Sqlite,
        }
    }

    /// Strictly parse a driver name: `sqlite`, `postgres`, `postgresql` or
    /// `pg`, case-insensitive. Anything else is an `Unsupported` error.
    pub fn try_parse(value: &str) -> io::Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "sqlite" => Ok(DatabaseDriver::Sqlite),
            "postgres" | "postgresql" | "pg" => Ok(DatabaseDriver::Postgres),
            _ => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "unsupported DATABASE_DRIVER `{}`; expected sqlite or postgres",
                    value.trim()
                ),
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            DatabaseDriver::Sqlite => "sqlite",
            DatabaseDriver::Postgres => "postgres",
        }
    }

    /// Whether `DATABASE_URL` names a local filesystem path the startup health
    /// check can stat. Postgres uses a connection string, not a file.
    pub fn is_file_backed(self) -> bool {
        matches!(self, DatabaseDriver::Sqlite)
    }

    /// The backend a database URL names: `postgres://` or `postgresql://`
    /// (case-insensitive) is PostgreSQL, a `file:` URL or anything without a
    /// `scheme://` prefix (a path, `:memory:`) is SQLite, and any other
    /// `scheme://` is an `Unsupported` error.
    pub fn from_url(url: &str) -> io::Result<Self> {
        let trimmed = url.trim_start();
        let Some((scheme, _)) = trimmed.split_once("://") else {
            if is_key_value_dsn(trimmed) {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "unsupported DATABASE_URL: libpq key-value connection strings \
                     (`host=... dbname=...`) are not supported; use a postgres:// URL \
                     such as postgres://user:password@host:5432/dbname",
                ));
            }
            return Ok(DatabaseDriver::Sqlite);
        };
        let is_scheme = scheme
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
        if !is_scheme {
            return Ok(DatabaseDriver::Sqlite);
        }
        match scheme.to_ascii_lowercase().as_str() {
            "postgres" | "postgresql" => Ok(DatabaseDriver::Postgres),
            "file" => Ok(DatabaseDriver::Sqlite),
            _ => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "unsupported DATABASE_URL scheme `{scheme}`; expected a SQLite path or a postgres:// URL"
                ),
            )),
        }
    }
}

/// `host=localhost dbname=arc`: a libpq key-value DSN, which Arc does not
/// accept. It starts with a `keyword=` pair and contains whitespace, so it is
/// told apart from a SQLite path and from a `file:` URL with a query.
fn is_key_value_dsn(value: &str) -> bool {
    let value = value.trim();
    let Some((keyword, _)) = value.split_once('=') else {
        return false;
    };
    let keyword = keyword.trim_end();
    !keyword.is_empty()
        && keyword
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
        && value.chars().any(char::is_whitespace)
}

/// `url` as handed to database drivers: a PostgreSQL scheme is lower-cased
/// (routing is case-insensitive, but libpq and sqlx accept only `postgres://`
/// and `postgresql://`) and leading whitespace is dropped. Any other URL is
/// returned unchanged.
pub fn normalize_database_url(url: &str) -> Cow<'_, str> {
    let trimmed = url.trim_start();
    match trimmed.split_once("://") {
        Some((scheme, rest))
            if matches!(
                DatabaseDriver::from_url(trimmed),
                Ok(DatabaseDriver::Postgres)
            ) =>
        {
            if scheme.bytes().any(|b| b.is_ascii_uppercase()) || trimmed.len() != url.len() {
                Cow::Owned(format!("{}://{rest}", scheme.to_ascii_lowercase()))
            } else {
                Cow::Borrowed(url)
            }
        }
        _ => Cow::Borrowed(url),
    }
}

/// The resolved database backend and URL of one Arc process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseConfig {
    pub driver: DatabaseDriver,
    /// The `DATABASE_URL`, with a PostgreSQL scheme lower-cased
    /// ([`normalize_database_url`]).
    pub url: String,
    /// `DATABASE_URL` was unset and `url` is the SQLite default.
    url_defaulted: bool,
}

impl DatabaseConfig {
    /// Resolve the backend from a `DATABASE_DRIVER` value and a `DATABASE_URL`
    /// value (either may be unset; empty counts as unset).
    ///
    /// 1. The URL scheme decides the backend.
    /// 2. A driver, when given, must be known and name the same backend.
    /// 3. With no URL, SQLite's `database/database.sqlite` is used unless the
    ///    driver names PostgreSQL, which is an error.
    /// 4. A PostgreSQL result in a binary built without the `postgres` cargo
    ///    feature is an error.
    ///
    /// The pinned backend of a generated application is checked by
    /// [`Self::resolve_pinned`] (or separately by [`Self::require`]).
    pub fn resolve(driver: Option<&str>, url: Option<&str>) -> io::Result<Self> {
        Self::resolve_backend(driver, url)?.check_feature()
    }

    /// [`Self::resolve`] for an application pinned to `pinned` (its generated
    /// `DATABASE` constant), applying ADR 0005's rules in order: the URL, the
    /// driver, the missing-URL default, the pin, then the cargo feature. A
    /// SQLite application given a PostgreSQL URL therefore reports the pin, not
    /// the missing feature.
    pub fn resolve_pinned(
        driver: Option<&str>,
        url: Option<&str>,
        pinned: Option<DatabaseDriver>,
    ) -> io::Result<Self> {
        let config = Self::resolve_backend(driver, url)?;
        let config = match pinned {
            Some(pinned) => config.require(pinned)?,
            None => config,
        };
        config.check_feature()
    }

    /// [`Self::resolve_pinned`] from the process environment.
    pub fn from_env_pinned(pinned: Option<DatabaseDriver>) -> io::Result<Self> {
        Self::resolve_pinned(
            env::var("DATABASE_DRIVER").ok().as_deref(),
            env::var("DATABASE_URL").ok().as_deref(),
            pinned,
        )
    }

    /// Rules 1 to 3: the backend and URL, without the cargo feature check.
    fn resolve_backend(driver: Option<&str>, url: Option<&str>) -> io::Result<Self> {
        let driver = driver.filter(|value| !value.trim().is_empty());
        let url = url.filter(|value| !value.trim().is_empty());
        let config = match url {
            Some(url) => Self {
                driver: Self::classify(driver, url)?,
                url: normalize_database_url(url).into_owned(),
                url_defaulted: false,
            },
            None => {
                let named = driver.map(DatabaseDriver::try_parse).transpose()?;
                if named == Some(DatabaseDriver::Postgres) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "DATABASE_DRIVER={} requires DATABASE_URL",
                            driver.unwrap_or_default().trim()
                        ),
                    ));
                }
                Self {
                    driver: DatabaseDriver::Sqlite,
                    url: DEFAULT_SQLITE_DATABASE_URL.to_string(),
                    url_defaulted: true,
                }
            }
        };
        Ok(config)
    }

    /// Rule 5: a PostgreSQL result needs the `postgres` cargo feature.
    fn check_feature(self) -> io::Result<Self> {
        if self.driver == DatabaseDriver::Postgres && !cfg!(feature = "postgres") {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "DATABASE_URL is a PostgreSQL URL, but this binary was built without the \
                 `postgres` cargo feature; create the app with `arc new <name> --database postgres` \
                 or enable arc-web's `postgres` feature",
            ));
        }
        Ok(self)
    }

    /// The backend `url` names, checked against an optional `DATABASE_DRIVER`
    /// value (rules 1 and 2 of [`Self::resolve`]). It does not check cargo
    /// features, so a capability package with its own backend feature (such
    /// as `arc-auth-db`) can report its own message.
    pub fn classify(driver: Option<&str>, url: &str) -> io::Result<DatabaseDriver> {
        let driver = driver.filter(|value| !value.trim().is_empty());
        let named = driver.map(DatabaseDriver::try_parse).transpose()?;
        let backend = DatabaseDriver::from_url(url)?;
        if let (Some(raw), Some(named)) = (driver, named) {
            if named != backend {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "DATABASE_DRIVER={} does not match DATABASE_URL, which names a {} database; \
                         set both to the same backend",
                        raw.trim(),
                        backend.as_str()
                    ),
                ));
            }
        }
        Ok(backend)
    }

    /// Resolve from `DATABASE_DRIVER` and `DATABASE_URL` in the process
    /// environment.
    pub fn from_env() -> io::Result<Self> {
        Self::resolve(
            env::var("DATABASE_DRIVER").ok().as_deref(),
            env::var("DATABASE_URL").ok().as_deref(),
        )
    }

    /// Require the backend a generated application was created with (its
    /// `DATABASE` constant).
    pub fn require(self, pinned: DatabaseDriver) -> io::Result<Self> {
        if self.driver == pinned {
            return Ok(self);
        }
        let found = if self.url_defaulted {
            "DATABASE_URL is not set".to_string()
        } else {
            format!("DATABASE_URL names a {} database", self.driver.as_str())
        };
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "this application was created with --database {}, but {found}",
                pinned.as_str()
            ),
        ))
    }

    /// Whether `DATABASE_URL` was unset and [`Self::url`] is the SQLite default.
    pub fn url_defaulted(&self) -> bool {
        self.url_defaulted
    }

    /// The filesystem path of a SQLite database: the URL without a `file:`
    /// prefix (and `//` authority marker) or `?query`. `None` for PostgreSQL
    /// and for in-memory SQLite databases, which have no file.
    pub fn sqlite_path(&self) -> Option<std::path::PathBuf> {
        if self.driver != DatabaseDriver::Sqlite {
            return None;
        }
        let url = self.url.trim();
        let (path, query) = match url.get(..5) {
            Some(prefix) if prefix.eq_ignore_ascii_case("file:") => {
                let rest = &url[5..];
                let rest = rest.strip_prefix("//").unwrap_or(rest);
                match rest.split_once('?') {
                    Some((path, query)) => (path, query),
                    None => (rest, ""),
                }
            }
            _ => (url, ""),
        };
        let in_memory = path.is_empty()
            || path == ":memory:"
            || query.split('&').any(|pair| pair == "mode=memory");
        (!in_memory).then(|| std::path::PathBuf::from(path))
    }
}

/// Optional HMAC key enabling HIPAA-5 event integrity signing/enforcement.
/// The storage layer validates length and rejects keys shorter than 32 bytes.
pub fn event_integrity_key() -> Option<Vec<u8>> {
    env::var("EVENT_INTEGRITY_KEY")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(|value| value.into_bytes())
}

/// Identifier stored with each event signature so future key rotation can
/// distinguish which key signed a row.
pub fn event_integrity_key_id() -> String {
    env::var("EVENT_INTEGRITY_KEY_ID").unwrap_or_else(|_| "default".to_string())
}

/// An on/off setting from the process environment, read like every other one of Arc's:
/// `true` or `1` is on; unset, empty, `false` or `0` is off; case and surrounding spaces do not
/// matter. Used for `EVENT_INTEGRITY_SIGN_ACTOR`, `ARC_FORGETTABLE_PAYLOADS` and plugin settings
/// such as `AUTH_BLOCK_OWN_ROLE_CHANGE`.
///
/// # Errors
///
/// Any other value: `invalid NAME `value`; expected true or false`. Callers refuse to start.
pub fn on_off_setting(name: &str) -> io::Result<bool> {
    let value = env::var_os(name).map(|value| value.to_string_lossy().into_owned());
    parse_on_off_setting(name, value.as_deref())
}

/// [`on_off_setting`] for a value read elsewhere (`None` when unset).
///
/// # Errors
///
/// As [`on_off_setting`].
pub fn parse_on_off_setting(name: &str, value: Option<&str>) -> io::Result<bool> {
    parse_sign_actor(name, value)
        .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))
}

/// Whether the signatures of new events also cover their `actor_id`:
/// `EVENT_INTEGRITY_SIGN_ACTOR`, `false` when unset. Reading events does not depend on it.
///
/// # Errors
///
/// A value other than `true`, `false`, `1` or `0`.
pub fn event_integrity_sign_actor() -> io::Result<bool> {
    on_off_setting("EVENT_INTEGRITY_SIGN_ACTOR")
}

/// The key, its id and whether to sign the actor; `None` when events are not signed.
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(crate) fn event_integrity() -> io::Result<Option<(Vec<u8>, String, bool)>> {
    let sign_actor = event_integrity_sign_actor()?;
    match event_integrity_key() {
        Some(key) => Ok(Some((key, event_integrity_key_id(), sign_actor))),
        None if sign_actor => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "EVENT_INTEGRITY_SIGN_ACTOR needs EVENT_INTEGRITY_KEY",
        )),
        None => Ok(None),
    }
}

/// Whether the database refuses `UPDATE` and `DELETE` on `events`: `ARC_EVENTS_APPEND_ONLY`.
/// The setting only tightens: building the stores installs or repairs the trigger for `true`, and
/// leaves the database as it is for `false` and for `None` (the variable unset or empty), logging
/// a trigger that is there. Only the app's `events append-only off` command
/// ([`crate::es_stack::remove_events_append_only`]) removes it, so one process started with
/// another value cannot turn it off for every server. Guide: `docs/append-only-events.md`.
///
/// # Errors
///
/// A value other than `true`, `false`, `1` or `0`.
pub fn events_append_only() -> io::Result<Option<bool>> {
    const NAME: &str = "ARC_EVENTS_APPEND_ONLY";
    let value = env::var_os(NAME).map(|value| value.to_string_lossy().into_owned());
    let Some(value) = value.filter(|value| !value.trim().is_empty()) else {
        return Ok(None);
    };
    // The same values as every other on/off setting of the event store.
    parse_sign_actor(NAME, Some(&value))
        .map(Some)
        .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))
}

/// Whether new events may have forgettable payload fields: `ARC_FORGETTABLE_PAYLOADS`, `false` when
/// unset. Guide: `docs/forgettable-payloads.md`.
///
/// # Errors
///
/// A value other than `true`, `false`, `1` or `0`.
pub fn forgettable_payloads() -> io::Result<bool> {
    on_off_setting(arc_core::personal::FORGETTABLE_PAYLOADS_ENV)
}

#[cfg(test)]
mod tests {
    use super::*;
    use DatabaseDriver::{Postgres, Sqlite};

    const PG: &str = "postgres://arc:arc@127.0.0.1:5433/app";
    const FEATURE: &str = "built without the `postgres` cargo feature";

    fn error(driver: Option<&str>, url: Option<&str>) -> io::Error {
        DatabaseConfig::resolve(driver, url).expect_err("resolution must fail")
    }

    fn resolved(driver: Option<&str>, url: Option<&str>) -> DatabaseConfig {
        DatabaseConfig::resolve(driver, url).expect("resolution must succeed")
    }

    #[test]
    fn try_parse_accepts_known_names_and_rejects_others() {
        for name in ["sqlite", "SQLite", " sqlite "] {
            assert_eq!(DatabaseDriver::try_parse(name).unwrap(), Sqlite);
        }
        for name in ["postgres", "postgresql", "pg", "PG", " Postgres "] {
            assert_eq!(DatabaseDriver::try_parse(name).unwrap(), Postgres);
        }
        let error = DatabaseDriver::try_parse("mysql").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        assert_eq!(
            error.to_string(),
            "unsupported DATABASE_DRIVER `mysql`; expected sqlite or postgres"
        );
        // The lenient parser keeps its historical fallback.
        assert_eq!(DatabaseDriver::parse("mysql"), Sqlite);
    }

    #[test]
    fn url_scheme_decides_the_backend() {
        for url in [
            "database/database.sqlite",
            ":memory:",
            "file::memory:?cache=shared",
            "file:app.db?mode=rwc",
            "file:///var/lib/app.db",
            "/abs/path/app.sqlite",
            "C:\\data\\app.sqlite",
            "dir/odd://name.sqlite",
        ] {
            assert_eq!(DatabaseDriver::from_url(url).unwrap(), Sqlite, "{url}");
        }
        for url in [
            PG,
            "postgresql://u@h/db",
            "PostgreSQL://u@h/db",
            " postgres://h",
        ] {
            assert_eq!(DatabaseDriver::from_url(url).unwrap(), Postgres, "{url}");
        }
        for url in ["sqlite://data/app.sqlite", "SQLITE://app.db"] {
            let error = DatabaseDriver::from_url(url).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::Unsupported, "{url}");
            assert!(error
                .to_string()
                .contains("unsupported DATABASE_URL scheme"));
        }
        let error = DatabaseDriver::from_url("mysql://u@h/db").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        assert_eq!(
            error.to_string(),
            "unsupported DATABASE_URL scheme `mysql`; expected a SQLite path or a postgres:// URL"
        );
    }

    #[test]
    fn sqlite_path_strips_file_prefix_and_query() {
        let path = |url: &str| {
            resolved(None, Some(url))
                .sqlite_path()
                .map(|p| p.to_string_lossy().into_owned())
        };
        assert_eq!(
            path("database/database.sqlite").as_deref(),
            Some("database/database.sqlite")
        );
        assert_eq!(
            path("file:data/app.db?mode=rwc").as_deref(),
            Some("data/app.db")
        );
        assert_eq!(
            path("file:///var/lib/app.db").as_deref(),
            Some("/var/lib/app.db")
        );
        assert_eq!(path("FILE:app.db").as_deref(), Some("app.db"));
        for url in [
            ":memory:",
            "file::memory:?cache=shared",
            "file:app?mode=memory&cache=shared",
        ] {
            assert_eq!(path(url), None, "{url}");
        }
        assert_eq!(
            resolved(None, None).sqlite_path().unwrap().to_str(),
            Some(DEFAULT_SQLITE_DATABASE_URL)
        );
        let postgres = DatabaseConfig {
            driver: Postgres,
            url: PG.into(),
            url_defaulted: false,
        };
        assert_eq!(postgres.sqlite_path(), None);
    }

    #[test]
    fn no_driver_and_no_url_defaults_to_sqlite() {
        for driver in [None, Some(""), Some("  "), Some("sqlite")] {
            for url in [None, Some("")] {
                let config = resolved(driver, url);
                assert_eq!(config.driver, Sqlite);
                assert_eq!(config.url, DEFAULT_SQLITE_DATABASE_URL);
                assert!(config.url_defaulted());
            }
        }
    }

    #[test]
    fn sqlite_url_with_absent_or_matching_driver_is_sqlite() {
        for driver in [None, Some(""), Some("sqlite"), Some("SQLITE")] {
            let config = resolved(driver, Some("data/app.sqlite"));
            assert_eq!(config.driver, Sqlite);
            assert_eq!(config.url, "data/app.sqlite");
            assert!(!config.url_defaulted());
        }
    }

    #[test]
    fn postgres_driver_with_sqlite_url_is_rejected() {
        for driver in ["postgres", "postgresql", "pg"] {
            let error = error(Some(driver), Some("database/database.sqlite"));
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(
                error.to_string(),
                format!(
                    "DATABASE_DRIVER={driver} does not match DATABASE_URL, which names a sqlite \
                     database; set both to the same backend"
                )
            );
        }
    }

    #[test]
    fn sqlite_driver_with_postgres_url_is_rejected() {
        let error = error(Some("sqlite"), Some(PG));
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "DATABASE_DRIVER=sqlite does not match DATABASE_URL, which names a postgres \
             database; set both to the same backend"
        );
    }

    #[test]
    fn postgres_driver_without_url_is_rejected() {
        for url in [None, Some("")] {
            let error = error(Some("postgres"), url);
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(
                error.to_string(),
                "DATABASE_DRIVER=postgres requires DATABASE_URL"
            );
        }
    }

    #[test]
    fn unknown_driver_is_rejected_with_or_without_url() {
        for url in [None, Some("app.sqlite"), Some(PG)] {
            let error = error(Some("mysql"), url);
            assert_eq!(error.kind(), io::ErrorKind::Unsupported);
            assert_eq!(
                error.to_string(),
                "unsupported DATABASE_DRIVER `mysql`; expected sqlite or postgres"
            );
        }
    }

    #[test]
    fn unknown_scheme_is_rejected() {
        for driver in [None, Some("sqlite"), Some("postgres")] {
            let error = error(driver, Some("mysql://u@h/db"));
            assert_eq!(error.kind(), io::ErrorKind::Unsupported);
            assert!(error.to_string().contains("scheme `mysql`"), "{error}");
        }
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn postgres_scheme_is_lower_cased_once_in_the_config() {
        for (url, expected) in [
            ("PostgreSQL://u@h/db", "postgresql://u@h/db"),
            ("POSTGRES://u:P@ss@h:5432/DB", "postgres://u:P@ss@h:5432/DB"),
            (" postgres://h/db", "postgres://h/db"),
            (PG, PG),
        ] {
            assert_eq!(normalize_database_url(url), expected, "{url}");
            let config = resolved(None, Some(url));
            assert_eq!(config.driver, Postgres);
            assert_eq!(config.url, expected, "{url}");
        }
        for url in ["Data/App.sqlite", "file:App.db?mode=rwc", ":memory:"] {
            assert_eq!(normalize_database_url(url), url);
            assert_eq!(resolved(None, Some(url)).url, url);
        }
    }

    #[test]
    fn libpq_key_value_dsn_is_rejected() {
        for url in [
            "host=localhost dbname=arc",
            "dbname=arc user=arc password=secret",
            "  host = db port=5432",
        ] {
            let error = DatabaseDriver::from_url(url).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::Unsupported, "{url}");
            assert!(
                error.to_string().starts_with("unsupported DATABASE_URL:"),
                "{error}"
            );
            assert!(error.to_string().contains("postgres://"), "{error}");
            assert!(DatabaseConfig::resolve(None, Some(url)).is_err());
        }
        for url in [
            "dbname=arc",
            "file:app.db?mode=rwc&cache=shared",
            "data/my app.sqlite",
        ] {
            assert_eq!(DatabaseDriver::from_url(url).unwrap(), Sqlite, "{url}");
        }
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn postgres_url_with_absent_or_matching_driver_is_postgres() {
        for driver in [
            None,
            Some(""),
            Some("postgres"),
            Some("postgresql"),
            Some("pg"),
        ] {
            let config = resolved(driver, Some(PG));
            assert_eq!(config.driver, Postgres);
            assert_eq!(config.url, PG);
        }
    }

    #[cfg(not(feature = "postgres"))]
    #[test]
    fn postgres_url_without_the_feature_is_rejected() {
        for driver in [None, Some("postgres")] {
            let error = error(driver, Some(PG));
            assert_eq!(error.kind(), io::ErrorKind::Unsupported);
            assert_eq!(
                error.to_string(),
                "DATABASE_URL is a PostgreSQL URL, but this binary was built without the \
                 `postgres` cargo feature; create the app with `arc new <name> --database \
                 postgres` or enable arc-web's `postgres` feature"
            );
        }
    }

    #[test]
    fn the_pin_is_checked_before_the_cargo_feature() {
        let error = DatabaseConfig::resolve_pinned(None, Some(PG), Some(Sqlite)).unwrap_err();
        assert_eq!(
            error.to_string(),
            "this application was created with --database sqlite, but DATABASE_URL names a \
             postgres database"
        );
        let error =
            DatabaseConfig::resolve_pinned(Some("postgres"), None, Some(Postgres)).unwrap_err();
        assert_eq!(
            error.to_string(),
            "DATABASE_DRIVER=postgres requires DATABASE_URL"
        );
        let error = DatabaseConfig::resolve_pinned(None, None, Some(Postgres)).unwrap_err();
        assert!(
            error.to_string().ends_with("DATABASE_URL is not set"),
            "{error}"
        );
        let config = DatabaseConfig::resolve_pinned(None, Some("a.sqlite"), Some(Sqlite)).unwrap();
        assert_eq!(config.driver, Sqlite);
        let pg = DatabaseConfig::resolve_pinned(None, Some(PG), Some(Postgres));
        if cfg!(feature = "postgres") {
            assert_eq!(pg.unwrap().driver, Postgres);
        } else {
            assert!(pg.unwrap_err().to_string().contains(FEATURE));
        }
    }

    #[test]
    fn classify_ignores_cargo_features() {
        assert_eq!(DatabaseConfig::classify(None, PG).unwrap(), Postgres);
        assert_eq!(DatabaseConfig::classify(Some("pg"), PG).unwrap(), Postgres);
        assert_eq!(
            DatabaseConfig::classify(Some(""), "a.sqlite").unwrap(),
            Sqlite
        );
        assert!(!DatabaseConfig::classify(Some("sqlite"), PG)
            .unwrap_err()
            .to_string()
            .contains(FEATURE));
    }

    #[test]
    fn pinned_backend_must_match() {
        let sqlite = resolved(None, Some("app.sqlite"));
        assert_eq!(sqlite.clone().require(Sqlite).unwrap(), sqlite);
        let error = sqlite.require(Postgres).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "this application was created with --database postgres, but DATABASE_URL names a \
             sqlite database"
        );

        let error = resolved(None, None).require(Postgres).unwrap_err();
        assert_eq!(
            error.to_string(),
            "this application was created with --database postgres, but DATABASE_URL is not set"
        );

        let postgres = DatabaseConfig {
            driver: Postgres,
            url: PG.into(),
            url_defaulted: false,
        };
        assert_eq!(postgres.clone().require(Postgres).unwrap(), postgres);
        assert_eq!(
            postgres.require(Sqlite).unwrap_err().to_string(),
            "this application was created with --database sqlite, but DATABASE_URL names a \
             postgres database"
        );
    }
}
