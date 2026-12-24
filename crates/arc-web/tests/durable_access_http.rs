use actix_web::{test, web, App, HttpRequest};
use arc_core::access_log::{AccessLogger, AccessedResource, PurposeOfUse, Sensitivity};
use arc_es_sqlite::{AccessLogPrivacy, SqliteAccessLogger};
use arc_web::helpers::access_log::{record_read, Sensitive};
use diesel::{connection::SimpleConnection, Connection, SqliteConnection};
use std::sync::Arc;
use uuid::Uuid;

#[actix_web::test]
async fn durable_sink_failure_never_releases_phi_and_recovers() {
    let path = std::env::temp_dir().join(format!("arc-test-http-audit-{}.db", Uuid::new_v4()));
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let _cleanup = Cleanup(path.clone());
    let logger: Arc<dyn AccessLogger> = Arc::new(
        SqliteAccessLogger::open(path.clone(), AccessLogPrivacy::default(), 25)
            .await
            .unwrap(),
    );
    let app = test::init_service(App::new().app_data(web::Data::from(logger)).route(
        "/",
        web::get().to(
            |req: HttpRequest, logger: web::Data<dyn AccessLogger>| async move {
                record_read(
                    logger.get_ref(),
                    &req,
                    "synthetic-user",
                    AccessedResource::new("Record", "1", Sensitivity::Phi),
                    PurposeOfUse::Treatment,
                    Sensitive::new("PRIVATE-RESPONSE-VALUE", Sensitivity::Phi),
                )
                .await
            },
        ),
    ))
    .await;
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    for fail in [false, true, false] {
        if fail {
            conn.batch_execute("BEGIN EXCLUSIVE").unwrap();
        }
        let response =
            test::call_service(&app, test::TestRequest::get().uri("/").to_request()).await;
        assert_eq!(response.status().as_u16(), if fail { 503 } else { 200 });
        let body = String::from_utf8(test::read_body(response).await.to_vec()).unwrap();
        assert_eq!(body.contains("PRIVATE-RESPONSE-VALUE"), !fail);
        if fail {
            conn.batch_execute("ROLLBACK").unwrap();
        }
    }
    // An unavailable disk path must produce the same fail-closed wire response.
    drop(conn);
    let saved = path.with_extension("saved");
    std::fs::rename(&path, &saved).unwrap();
    std::fs::create_dir(&path).unwrap();
    let response = test::call_service(&app, test::TestRequest::get().uri("/").to_request()).await;
    let status = response.status();
    let body = test::read_body(response).await;
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(saved, &path).unwrap();
    assert_eq!(status.as_u16(), 503);
    assert!(!String::from_utf8_lossy(&body).contains("PRIVATE-RESPONSE-VALUE"));
}

/// `ACCESS_LOG_DRIVER=postgres` over HTTP, against a live database when
/// `ARC_POSTGRES_TEST_DATABASE_URL` is set; otherwise each test returns early.
#[cfg(feature = "postgres")]
mod postgres {
    use super::*;
    use arc_core::access_log::AccessLogQuery;
    use arc_web::helpers::access_log_config::build_access_logger;
    use sqlx_core::{raw_sql::raw_sql, sql_str::AssertSqlSafe};
    use sqlx_postgres::{PgPool, PgPoolOptions};

    struct Schema {
        admin: PgPool,
        base: String,
        name: String,
    }

    impl Schema {
        async fn new() -> Option<Self> {
            let base = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
            let admin = PgPoolOptions::new()
                .max_connections(1)
                .connect(&base)
                .await
                .unwrap();
            let name = format!("arc_access_http_{}", Uuid::new_v4().simple());
            let schema = Self { admin, base, name };
            schema.exec(&format!("CREATE SCHEMA {}", schema.name)).await;
            Some(schema)
        }

        async fn exec(&self, sql: &str) {
            raw_sql(AssertSqlSafe(sql.to_string()))
                .execute(&self.admin)
                .await
                .unwrap();
        }

        /// `base` confined to this schema through `search_path`.
        fn url(&self, base: &str) -> String {
            let separator = if base.contains('?') { '&' } else { '?' };
            format!("{base}{separator}options=-csearch_path%3D{}", self.name)
        }

        /// The logger one server builds at startup.
        async fn server(
            &self,
            url: &str,
            extra: &[(&str, &str)],
        ) -> std::io::Result<Arc<dyn AccessLogger>> {
            let settings = [
                ("ACCESS_LOG_DRIVER", "postgres"),
                ("ACCESS_LOG_REQUIRED", "true"),
                ("DATABASE_URL", url),
            ];
            build_access_logger(|key| {
                settings
                    .iter()
                    .chain(extra)
                    .find(|(k, _)| *k == key)
                    .map(|(_, v)| v.to_string())
            })
            .await
        }

        async fn finish(self) {
            self.exec(&format!("DROP SCHEMA {} CASCADE", self.name))
                .await;
        }
    }

    async fn open_record(
        req: HttpRequest,
        logger: web::Data<dyn AccessLogger>,
    ) -> impl actix_web::Responder {
        let id = req.match_info().get("id").unwrap_or_default().to_string();
        record_read(
            logger.get_ref(),
            &req,
            "synthetic-user",
            AccessedResource::new("Record", id, Sensitivity::Phi),
            PurposeOfUse::Treatment,
            Sensitive::new("PRIVATE-RESPONSE-VALUE", Sensitivity::Phi),
        )
        .await
    }

    /// GET a record from a server that uses `logger`: status and body.
    async fn get(logger: &Arc<dyn AccessLogger>, id: &str) -> (u16, String) {
        let app = test::init_service(
            App::new()
                .app_data(web::Data::from(logger.clone()))
                .route("/records/{id}", web::get().to(open_record)),
        )
        .await;
        let request = test::TestRequest::get()
            .uri(&format!("/records/{id}"))
            .insert_header(("User-Agent", "test-agent"))
            .peer_addr("192.0.2.1:1000".parse().unwrap())
            .to_request();
        let response = test::call_service(&app, request).await;
        let status = response.status().as_u16();
        let body = test::read_body(response).await;
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[actix_web::test]
    async fn postgres_disclosure_is_recorded() {
        let Some(schema) = Schema::new().await else {
            return;
        };
        let url = schema.url(&schema.base);
        let one = schema.server(&url, &[]).await.unwrap();
        let two = schema
            .server(
                &url,
                &[
                    ("ACCESS_LOG_INCLUDE_SOURCE_IP", "true"),
                    ("ACCESS_LOG_INCLUDE_USER_AGENT", "true"),
                ],
            )
            .await
            .unwrap();
        for logger in [&one, &two] {
            let (status, body) = get(logger, "42").await;
            assert_eq!(status, 200);
            assert!(body.contains("PRIVATE-RESPONSE-VALUE"));
        }
        // Either server answers for both, newest first.
        let query = AccessLogQuery {
            resource: Some(("Record".into(), "42".into())),
            actor_id: Some("synthetic-user".into()),
            ..AccessLogQuery::default()
        };
        let entries = one.search(&query).await.unwrap().entries;
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].actor.source_ip.as_deref(), Some("192.0.2.1"));
        assert_eq!(entries[0].actor.user_agent.as_deref(), Some("test-agent"));
        assert_eq!(entries[1].actor.source_ip, None);
        assert_eq!(entries[1].actor.user_agent, None);
        assert!(!format!("{entries:?}").contains("PRIVATE-RESPONSE-VALUE"));
        schema.finish().await;
    }

    #[actix_web::test]
    async fn required_with_postgres_withholds_response() {
        let Some(schema) = Schema::new().await else {
            return;
        };
        let logger = schema.server(&schema.url(&schema.base), &[]).await.unwrap();
        let rename =
            |from: &str, to: &str| format!("ALTER TABLE {}.{from} RENAME TO {to}", schema.name);
        schema.exec(&rename("access_log", "gone")).await;
        let (status, body) = get(&logger, "42").await;
        assert_eq!(status, 503);
        assert!(!body.contains("PRIVATE-RESPONSE-VALUE"));
        schema.exec(&rename("gone", "access_log")).await;
        assert_eq!(get(&logger, "42").await.0, 200);
        schema.finish().await;
    }

    #[actix_web::test]
    async fn postgres_driver_without_table_rights_fails() {
        let Some(schema) = Schema::new().await else {
            return;
        };
        let role = format!("arc_reader_{}", Uuid::new_v4().simple());
        schema
            .exec(&format!(
                "CREATE ROLE {role} LOGIN PASSWORD 'reader'; GRANT USAGE ON SCHEMA {} TO {role}",
                schema.name
            ))
            .await;
        let (_, host) = schema.base.split_once('@').unwrap();
        let url = schema.url(&format!("postgres://{role}:reader@{host}"));

        // It may not create the table.
        let missing = schema.server(&url, &[]).await.err().map(|e| e.to_string());
        // The table exists, but it may only read it.
        schema.server(&schema.url(&schema.base), &[]).await.unwrap();
        schema
            .exec(&format!(
                "GRANT SELECT ON {}.access_log TO {role}",
                schema.name
            ))
            .await;
        let read_only = schema.server(&url, &[]).await.err().map(|e| e.to_string());
        // With the documented rights on an existing table it starts and logs.
        schema
            .exec(&format!(
                "GRANT INSERT ON {0}.access_log TO {role}; \
                 GRANT USAGE ON SEQUENCE {0}.access_log_id_seq TO {role}",
                schema.name
            ))
            .await;
        let granted = match schema.server(&url, &[]).await {
            Ok(logger) => Ok(get(&logger, "42").await.0),
            Err(error) => Err(error.to_string()),
        };

        schema
            .exec(&format!("DROP OWNED BY {role}; DROP ROLE {role}"))
            .await;
        schema.finish().await;
        assert_eq!(granted, Ok(200));
        for error in [missing, read_only] {
            let error = error.expect("startup must fail");
            assert!(error.contains("SQLSTATE 42501"), "{error}");
            assert!(!error.contains("reader"), "{error}");
        }
    }
}
