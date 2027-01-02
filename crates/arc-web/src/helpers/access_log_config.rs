//! Startup selection for the opt-in durable read audit journal.
use arc_core::access_log::{AccessLogPrivacy, AccessLogger, NoOpAccessLogger};
use arc_es_sqlite::SqliteAccessLogger;
use arc_stack::es_stack::SchemaSetup;
use std::{io, path::PathBuf, sync::Arc};

fn invalid(message: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("invalid access-log configuration: {message}"),
    )
}

/// Build from an injectable environment reader (also useful for startup tests).
/// Invalid or unavailable configured sinks prevent startup; never fall back.
pub async fn build_access_logger(
    get: impl Fn(&str) -> Option<String>,
) -> io::Result<Arc<dyn AccessLogger>> {
    AccessLogSettings::read(get)?.open(SchemaSetup::Run).await
}

/// The valid `ACCESS_LOG_*` settings. Reading them opens nothing.
#[derive(Clone)]
pub(crate) enum AccessLogSettings {
    Noop,
    Sqlite {
        path: PathBuf,
        privacy: AccessLogPrivacy,
        timeout_ms: u32,
    },
    #[cfg(feature = "postgres")]
    Postgres {
        url: String,
        privacy: AccessLogPrivacy,
        timeout_ms: u32,
    },
}

impl AccessLogSettings {
    pub(crate) fn read(get: impl Fn(&str) -> Option<String>) -> io::Result<Self> {
        let boolean = |key: &str| match get(key).as_deref() {
            None | Some("false") => Ok(false),
            Some("true") => Ok(true),
            _ => Err(invalid(&format!("{key} must be true or false"))),
        };
        // What the durable drivers have in common.
        let durable = || {
            let timeout_ms = get("ACCESS_LOG_BUSY_TIMEOUT_MS")
                .unwrap_or_else(|| "1000".into())
                .parse::<u32>()
                .ok()
                .filter(|ms| (1..=30_000).contains(ms))
                .ok_or_else(|| invalid("ACCESS_LOG_BUSY_TIMEOUT_MS must be 1..=30000"))?;
            let privacy = AccessLogPrivacy {
                include_source_ip: boolean("ACCESS_LOG_INCLUDE_SOURCE_IP")?,
                include_user_agent: boolean("ACCESS_LOG_INCLUDE_USER_AGENT")?,
            };
            Ok::<_, io::Error>((privacy, timeout_ms))
        };
        let required = boolean("ACCESS_LOG_REQUIRED")?;
        match get("ACCESS_LOG_DRIVER").as_deref().unwrap_or("noop") {
            "noop" if required => Err(invalid(
                "ACCESS_LOG_REQUIRED=true needs ACCESS_LOG_DRIVER=sqlite or postgres",
            )),
            "noop" => Ok(Self::Noop),
            "sqlite" => {
                let path = PathBuf::from(
                    get("ACCESS_LOG_SQLITE_PATH")
                        .ok_or_else(|| invalid("ACCESS_LOG_SQLITE_PATH is not set"))?,
                );
                let (privacy, timeout_ms) = durable()?;
                Ok(Self::Sqlite {
                    path,
                    privacy,
                    timeout_ms,
                })
            }
            "postgres" => {
                let (privacy, timeout_ms) = durable()?;
                let url = get("DATABASE_URL").unwrap_or_default();
                Self::postgres(url, privacy, timeout_ms)
            }
            _ => Err(invalid(
                "ACCESS_LOG_DRIVER must be noop, sqlite or postgres",
            )),
        }
    }

    /// `ACCESS_LOG_DRIVER=postgres`, in the application's database.
    #[cfg(feature = "postgres")]
    fn postgres(url: String, privacy: AccessLogPrivacy, timeout_ms: u32) -> io::Result<Self> {
        use crate::helpers::config::DatabaseDriver;
        if !matches!(DatabaseDriver::from_url(&url), Ok(DatabaseDriver::Postgres)) {
            return Err(invalid(
                "ACCESS_LOG_DRIVER=postgres needs a postgres:// DATABASE_URL",
            ));
        }
        Ok(Self::Postgres {
            url,
            privacy,
            timeout_ms,
        })
    }

    #[cfg(not(feature = "postgres"))]
    fn postgres(_url: String, _privacy: AccessLogPrivacy, _timeout_ms: u32) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "ACCESS_LOG_DRIVER=postgres, but this binary was built without arc-web's `postgres` \
             cargo feature",
        ))
    }

    /// Prepare the table of `ACCESS_LOG_DRIVER=postgres`. The other drivers need nothing.
    pub(crate) async fn set_up_schema(&self) -> io::Result<()> {
        #[cfg(feature = "postgres")]
        if let Self::Postgres { .. } = self {
            self.clone().open(SchemaSetup::Run).await?;
        }
        Ok(())
    }

    /// Open the journal. Where it lives in the application's database, `schema` says whether its
    /// table is prepared or only looked for; a SQLite journal is a file of its own.
    pub(crate) async fn open(self, schema: SchemaSetup) -> io::Result<Arc<dyn AccessLogger>> {
        #[cfg(not(feature = "postgres"))]
        let _ = schema;
        match self {
            Self::Noop => {
                tracing::warn!("access logging disabled: instrumented reads are not persisted");
                Ok(Arc::new(NoOpAccessLogger))
            }
            Self::Sqlite {
                path,
                privacy,
                timeout_ms,
            } => {
                let logger = SqliteAccessLogger::open(path, privacy, timeout_ms)
                    .await
                    .map_err(|_| io::Error::other("could not initialize durable access journal"))?;
                tracing::info!("durable SQLite access logging initialized");
                Ok(Arc::new(logger))
            }
            #[cfg(feature = "postgres")]
            Self::Postgres {
                url,
                privacy,
                timeout_ms,
            } => {
                let failed = |error: arc_core::access_log::AccessLogError| {
                    io::Error::other(format!(
                        "could not initialize access logging in the DATABASE_URL database: {error}"
                    ))
                };
                let logger = arc_es_postgres::PostgresAccessLogger::open(
                    &crate::helpers::config::normalize_database_url(&url),
                    privacy,
                    std::time::Duration::from_millis(u64::from(timeout_ms)),
                )
                .await
                .map_err(failed)?;
                match schema {
                    SchemaSetup::Run => logger.initialize_schema().await.map_err(failed)?,
                    _ => logger.check_schema().await.map_err(failed)?,
                }
                tracing::info!("PostgreSQL access logging initialized");
                Ok(Arc::new(logger))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn configuration_rejects_missing_required_unknown_and_unavailable() {
        for settings in [
            vec![("ACCESS_LOG_REQUIRED", "true")],
            vec![("ACCESS_LOG_DRIVER", "typo")],
            vec![("ACCESS_LOG_DRIVER", "sqlite")],
            vec![("ACCESS_LOG_REQUIRED", "yes")],
            vec![
                ("ACCESS_LOG_DRIVER", "sqlite"),
                ("ACCESS_LOG_SQLITE_PATH", "/missing-parent/audit.db"),
            ],
            vec![
                ("ACCESS_LOG_DRIVER", "sqlite"),
                ("ACCESS_LOG_SQLITE_PATH", ":memory:"),
            ],
        ] {
            assert!(build_access_logger(|key| settings
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| v.to_string()))
            .await
            .is_err());
        }
        assert!(build_access_logger(|_| None).await.is_ok());
    }

    async fn build_error(settings: &[(&str, &str)]) -> String {
        match build_access_logger(|key| {
            settings
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| v.to_string())
        })
        .await
        {
            Ok(_) => panic!("{settings:?} must not start"),
            Err(error) => error.to_string(),
        }
    }

    #[tokio::test]
    async fn noop_is_default() {
        use arc_core::access_log::{AccessLogError, AccessLogQuery};
        // A Postgres application does not start logging by itself.
        let logger = build_access_logger(|key| {
            (key == "DATABASE_URL").then(|| "postgres://arc@127.0.0.1:1/arc".to_string())
        })
        .await
        .unwrap();
        assert!(matches!(
            logger.search(&AccessLogQuery::default()).await,
            Err(AccessLogError::Unsupported)
        ));
    }

    #[tokio::test]
    async fn unknown_driver_lists_the_known_ones() {
        assert_eq!(
            build_error(&[("ACCESS_LOG_DRIVER", "typo")]).await,
            "invalid access-log configuration: ACCESS_LOG_DRIVER must be noop, sqlite or postgres"
        );
    }

    #[cfg(not(feature = "postgres"))]
    #[tokio::test]
    async fn postgres_driver_without_the_feature_fails() {
        let error = build_error(&[
            ("ACCESS_LOG_DRIVER", "postgres"),
            ("DATABASE_URL", "postgres://arc@127.0.0.1:1/arc"),
        ])
        .await;
        assert!(error.contains("`postgres` cargo feature"), "{error}");
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn postgres_driver_with_sqlite_url_fails() {
        for url in ["", "database/database.sqlite", "mysql://h/db"] {
            let error =
                build_error(&[("ACCESS_LOG_DRIVER", "postgres"), ("DATABASE_URL", url)]).await;
            assert!(error.contains("postgres:// DATABASE_URL"), "{error}");
        }
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn postgres_driver_unreachable_fails() {
        let error = build_error(&[
            ("ACCESS_LOG_DRIVER", "postgres"),
            ("ACCESS_LOG_BUSY_TIMEOUT_MS", "200"),
            ("DATABASE_URL", "postgres://arc:PRIVATE@127.0.0.1:1/arc"),
        ])
        .await;
        assert!(
            error.contains("could not connect (connection refused)"),
            "{error}"
        );
        assert!(!error.contains("PRIVATE"), "{error}");
    }

    #[tokio::test]
    async fn postgres_driver_checks_the_shared_settings() {
        for setting in [
            ("ACCESS_LOG_BUSY_TIMEOUT_MS", "0"),
            ("ACCESS_LOG_BUSY_TIMEOUT_MS", "30001"),
            ("ACCESS_LOG_INCLUDE_SOURCE_IP", "yes"),
            ("ACCESS_LOG_INCLUDE_USER_AGENT", "1"),
            ("ACCESS_LOG_REQUIRED", "on"),
        ] {
            let error = build_error(&[("ACCESS_LOG_DRIVER", "postgres"), setting]).await;
            assert!(error.contains(setting.0), "{error}");
        }
    }
}
