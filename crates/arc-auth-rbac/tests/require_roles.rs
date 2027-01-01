//! `RequireRoles` in a running Actix application: who passes, what a refusal answers and what
//! it writes to the log.
use actix_web::{
    body::{to_bytes, MessageBody},
    dev::{Service, ServiceResponse},
    http::{Method, StatusCode},
    test::{self, TestRequest},
    web, App, HttpMessage, HttpResponse,
};
use arc_auth_core::{
    AuthError, CollectionPage, CollectionQuery, Identity, IdentityStore, RoleActor, RoleChange,
};
use arc_auth_rbac::{RbacPlugin, RequireRoles};
use arc_web::ui::{TemplateBundle, TemplateDef, TemplateName, UiHost, UiRegistry};
use std::{cell::RefCell, io::Write, sync::Arc, sync::Once};

const BROWSER: &str = "text/html,application/xhtml+xml,*/*;q=0.8";
const MESSAGE: &str = "You do not have access to this operation.";
const READS: [&str; 4] = ["GET", "HEAD", "OPTIONS", "TRACE"];
const WRITES: [&str; 4] = ["POST", "PUT", "PATCH", "DELETE"];

// ---- identities ----

struct Users {
    offline: bool,
}

fn user(id: &str) -> Option<Identity> {
    let roles: &[&str] = match id {
        "viewer" | "inactive" => &["viewer"],
        "editor" => &["editor"],
        "both" => &["viewer", "editor"],
        "roleless" => &[],
        _ => return None,
    };
    Some(Identity {
        id: format!("id-{id}"),
        name: format!("Name of {id}"),
        email: format!("{id}@example.test"),
        active: id != "inactive",
        roles: roles.iter().map(|role| (*role).to_owned()).collect(),
    })
}

#[async_trait::async_trait]
impl IdentityStore for Users {
    async fn get(&self, id: &str) -> Result<Option<Identity>, AuthError> {
        if self.offline {
            return Err(AuthError::Store("postgres://app:db-password@db".into()));
        }
        Ok(id.strip_prefix("id-").and_then(user))
    }
    async fn authenticate(&self, _: &str, _: &str) -> Result<Identity, AuthError> {
        unimplemented!()
    }
    async fn list(&self) -> Result<Vec<Identity>, AuthError> {
        unimplemented!()
    }
    async fn collection(&self, _: &CollectionQuery) -> Result<CollectionPage<Identity>, AuthError> {
        unimplemented!()
    }
    async fn has_users(&self) -> Result<bool, AuthError> {
        unimplemented!()
    }
    async fn create_user(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &[String],
    ) -> Result<Identity, AuthError> {
        unimplemented!()
    }
    async fn create_user_as(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &[String],
        _: &RoleActor,
    ) -> Result<Identity, AuthError> {
        unimplemented!()
    }
    async fn update_profile(&self, _: &str, _: &str, _: &str) -> Result<Identity, AuthError> {
        unimplemented!()
    }
    async fn change_password(&self, _: &str, _: &str) -> Result<(), AuthError> {
        unimplemented!()
    }
    async fn set_roles(&self, _: &str, _: &[String], _: &RoleActor) -> Result<Identity, AuthError> {
        unimplemented!()
    }
    async fn role_history(&self, _: &str, _: u32) -> Result<Vec<RoleChange>, AuthError> {
        unimplemented!()
    }
    async fn set_active(&self, _: &str, _: bool) -> Result<Identity, AuthError> {
        unimplemented!()
    }
}

// ---- application under test ----

/// Records live in `/admin` > `/records` > `/{id}`, so the guard sits inside nested scopes.
/// The outer middleware stands in for `RequireSession` (`x-session`) and Arc's JWT middleware
/// (`x-jwt`), which leave an `Identity` or an actor id on the request.
async fn app(
    guard: RequireRoles,
    ui: Option<&UiHost>,
    offline: bool,
) -> impl Service<
    actix_http::Request,
    Response = ServiceResponse<impl MessageBody>,
    Error = actix_web::Error,
> {
    let store: Arc<dyn IdentityStore> = Arc::new(Users { offline });
    let registry = UiRegistry::build(ui, &[]).unwrap().map(web::Data::new);
    test::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .configure(|cfg| {
                if let Some(registry) = registry {
                    cfg.app_data(registry);
                }
            })
            .service(
                web::scope("/admin").service(
                    web::scope("/records")
                        .wrap(guard)
                        .wrap_fn(|req, service| {
                            let header = |name| {
                                let value = req.headers().get(name)?;
                                Some(value.to_str().unwrap().to_owned())
                            };
                            let (session, jwt) = (header("x-session"), header("x-jwt"));
                            if let Some(identity) = session.as_deref().and_then(user) {
                                req.extensions_mut().insert(identity);
                            }
                            if let Some(actor_id) = jwt {
                                req.extensions_mut().insert(actor_id);
                            }
                            service.call(req)
                        })
                        .route(
                            "/{id}",
                            web::route().to(|| async { HttpResponse::Ok().body("handler ran") }),
                        ),
                ),
            ),
    )
    .await
}

fn request(method: &str, session: &str) -> TestRequest {
    TestRequest::with_uri("/admin/records/7")
        .method(Method::from_bytes(method.as_bytes()).unwrap())
        .insert_header(("x-session", session))
}

/// Status per method for a session user.
async fn statuses(guard: RequireRoles, session: &str, methods: &[&str]) -> Vec<u16> {
    let app = app(guard, None, false).await;
    let mut result = vec![];
    for method in methods {
        let response = test::call_service(&app, request(method, session).to_request()).await;
        result.push(response.status().as_u16());
    }
    result
}

async fn body(response: ServiceResponse<impl MessageBody>) -> String {
    let bytes = to_bytes(response.into_body()).await.ok().unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

// ---- log capture: one subscriber, one buffer per test thread ----

thread_local!(static LOG: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) });
struct ThreadLog;
impl Write for ThreadLog {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG.with(|log| log.borrow_mut().extend_from_slice(bytes));
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn capture_log() {
    static START: Once = Once::new();
    START.call_once(|| {
        // The filter every generated application starts with must let the refusals through.
        let settings = include_str!("support/host/env.example.tpl");
        let filter = settings
            .lines()
            .find_map(|line| line.strip_prefix("RUST_LOG="))
            .unwrap()
            .replace("{{crate-name}}", "my_app");
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .without_time()
            .with_writer(|| ThreadLog)
            .init();
    });
    LOG.with(|log| log.borrow_mut().clear());
}
fn log_lines() -> Vec<String> {
    let bytes = LOG.with(|log| std::mem::take(&mut *log.borrow_mut()));
    let text = String::from_utf8(bytes).unwrap();
    text.lines().map(|line| line.trim().to_owned()).collect()
}

// ---- two lists ----

fn two_lists() -> RequireRoles {
    RequireRoles::new(&["viewer"]).with_write_roles(&["editor"])
}

#[actix_web::test]
async fn write_roles_apply_to_post_put_patch_delete() {
    assert_eq!(statuses(two_lists(), "viewer", &WRITES).await, [403; 4]);
    assert_eq!(statuses(two_lists(), "editor", &WRITES).await, [200; 4]);
    assert_eq!(statuses(two_lists(), "both", &WRITES).await, [200; 4]);
    assert_eq!(statuses(two_lists(), "inactive", &WRITES).await, [403; 4]);
}

#[actix_web::test]
async fn read_roles_apply_to_get_head_options() {
    assert_eq!(statuses(two_lists(), "viewer", &READS).await, [200; 4]);
    assert_eq!(statuses(two_lists(), "both", &READS).await, [200; 4]);
    assert_eq!(statuses(two_lists(), "roleless", &READS).await, [403; 4]);
}

#[actix_web::test]
async fn write_only_role_cannot_read() {
    assert_eq!(statuses(two_lists(), "editor", &READS).await, [403; 4]);
}

#[actix_web::test]
async fn unknown_method_counts_as_write() {
    let methods = ["PURGE", "CONNECT", "get", "PROPPATCH"];
    assert_eq!(statuses(two_lists(), "viewer", &methods).await, [403; 4]);
    assert_eq!(statuses(two_lists(), "editor", &methods).await, [200; 4]);
}

#[actix_web::test]
async fn empty_write_list_makes_the_routes_read_only() {
    for reads in [&["viewer"][..], &[]] {
        let guard = || RequireRoles::new(reads).with_write_roles(&[]);
        assert_eq!(statuses(guard(), "both", &READS).await, [200; 4]);
        assert_eq!(statuses(guard(), "both", &WRITES).await, [403; 4]);
    }
}

#[actix_web::test]
async fn a_write_disguised_as_a_read_is_still_a_write() {
    let app = app(two_lists(), None, false).await;
    for name in [
        "x-http-method-override",
        "x-http-method",
        "x-method-override",
    ] {
        let disguised = request("POST", "viewer")
            .uri("/admin/records/7?_method=GET")
            .insert_header((name, "GET"))
            .set_form([("_method", "GET")])
            .to_request();
        let response = test::call_service(&app, disguised).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{name}");
    }
}

// ---- one list, as before ----

#[actix_web::test]
async fn single_list_applies_to_every_method() {
    let methods = [
        "GET", "HEAD", "OPTIONS", "TRACE", "POST", "PUT", "PATCH", "DELETE", "PURGE",
    ];
    for (required, session, status) in [
        (&["viewer"][..], "viewer", 200),
        (&["viewer"], "both", 200),
        (&["viewer"], "editor", 403),
        (&["viewer"], "roleless", 403),
        (&["viewer"], "inactive", 403),
        (&["viewer"], "nobody", 403),
        (&["viewer", "editor"], "viewer", 200),
        (&["viewer", "editor"], "editor", 200),
        (&[], "viewer", 200),
        (&[], "roleless", 200),
        (&[], "inactive", 403),
        (&[], "nobody", 403),
    ] {
        assert_eq!(
            statuses(RequireRoles::new(required), session, &methods).await,
            [status; 9],
            "{session} with {required:?}"
        );
    }
}

// ---- log ----

#[actix_web::test]
async fn every_refusal_logs_one_line_without_request_data() {
    let app = app(two_lists(), None, false).await;
    for (method, session, jwt, user_id, required, reason) in [
        ("POST", "viewer", "", "id-viewer", "editor", "missing_role"),
        ("GET", "editor", "", "id-editor", "viewer", "missing_role"),
        (
            "PUT",
            "",
            "id-viewer",
            "id-viewer",
            "editor",
            "missing_role",
        ),
        ("GET", "inactive", "", "id-inactive", "viewer", "inactive"),
        ("GET", "", "id-gone", "id-gone", "viewer", "unknown_user"),
        ("GET", "", "", "none", "viewer", "unknown_user"),
    ] {
        capture_log();
        let mut request = TestRequest::with_uri("/admin/records/path-secret?q=query-secret")
            .method(method.parse().unwrap())
            .insert_header(("x-session", session))
            .insert_header(("authorization", "Bearer token-secret"))
            .insert_header(("cookie", "id=cookie-secret"))
            .set_payload("body-secret");
        if !jwt.is_empty() {
            request = request.insert_header(("x-jwt", jwt));
        }
        let response = test::call_service(&app, request.to_request()).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            log_lines(),
            [format!(
                "WARN arc_web::roles: request refused user_id=\"{user_id}\" method=\"{method}\" \
                 route=\"/admin/records/{{id}}\" required_roles=[\"{required}\"] \
                 reason=\"{reason}\""
            )]
        );
    }
}

#[actix_web::test]
async fn an_unknown_route_is_logged_without_its_path() {
    let app = app(two_lists(), None, false).await;
    capture_log();
    let request = request("GET", "editor")
        .uri("/admin/records/7/path-secret")
        .to_request();
    test::call_service(&app, request).await;
    let lines = log_lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("route=\"unmatched\""), "{lines:?}");
    assert!(!lines[0].contains("path-secret"), "{lines:?}");
}

#[actix_web::test]
async fn a_read_only_route_says_so_in_the_log() {
    let guard = RequireRoles::new(&["viewer"]).with_write_roles(&[]);
    let app = app(guard, None, false).await;
    capture_log();
    test::call_service(&app, request("POST", "viewer").to_request()).await;
    let lines = log_lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].ends_with("required_roles=[] reason=\"read_only\""));
}

#[actix_web::test]
async fn allowed_requests_are_not_logged() {
    let app = app(two_lists(), None, false).await;
    capture_log();
    let response = test::call_service(&app, request("GET", "viewer").to_request()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(log_lines().is_empty());
}

#[actix_web::test]
async fn store_outage_is_logged_and_refused() {
    let app = app(RequireRoles::new(&["viewer"]), None, true).await;
    capture_log();
    let request = TestRequest::with_uri("/admin/records/7").insert_header(("x-jwt", "id-viewer"));
    let response = test::call_service(&app, request.to_request()).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(!body(response).await.contains("db-password"));
    let lines = log_lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("user_id=\"id-viewer\""));
    assert!(lines[0].contains("reason=\"store_unavailable\""));
    assert!(!lines[0].contains("db-password"));
}

// ---- answers ----

const LAYOUT: TemplateDef = TemplateDef {
    name: TemplateName("layouts/public.html"),
    source: "<title>{{ title }}</title><body id=\"host\">{% block content %}{% endblock %}",
};
const PLAIN_HOST: &[TemplateDef] = &[LAYOUT];
const HOST_WITH_403: &[TemplateDef] = &[
    LAYOUT,
    TemplateDef {
        name: TemplateName("errors/403.html"),
        source: "{% extends \"layouts/public.html\" %}{% block content %}Ask Bea.{% endblock %}",
    },
];
fn host(templates: &'static [TemplateDef]) -> UiHost {
    UiHost {
        owner: "app",
        templates: TemplateBundle { templates },
        admin_layout: LAYOUT.name,
        public_layout: LAYOUT.name,
    }
}
fn header<'a, B>(response: &'a ServiceResponse<B>, name: &str) -> &'a str {
    response.headers().get(name).unwrap().to_str().unwrap()
}
async fn refused_page(ui: Option<&UiHost>) -> String {
    let app = app(two_lists(), ui, false).await;
    let request = request("POST", "viewer").insert_header(("accept", BROWSER));
    let response = test::call_service(&app, request.to_request()).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        header(&response, "content-type"),
        "text/html; charset=utf-8"
    );
    assert_eq!(header(&response, "cache-control"), "no-store");
    assert_eq!(header(&response, "vary"), "Accept");
    let page = body(response).await;
    assert!(!page.contains("editor"), "names the role: {page}");
    page
}

#[actix_web::test]
async fn browser_gets_layout_page() {
    let page = refused_page(Some(&host(PLAIN_HOST))).await;
    assert!(page.starts_with("<title>Access denied</title><body id=\"host\">"));
    assert!(page.contains(MESSAGE));
    assert!(page.contains("href=\"/\""));
}

#[actix_web::test]
async fn host_403_template_wins() {
    let page = refused_page(Some(&host(HOST_WITH_403))).await;
    assert!(page.ends_with("<body id=\"host\">Ask Bea."), "{page}");
}

#[actix_web::test]
async fn missing_registry_gets_plain_page() {
    let page = refused_page(None).await;
    assert!(page.starts_with("<!doctype html>"));
    assert!(page.contains(MESSAGE));
    assert!(page.contains("href=\"/\""));
}

async fn assert_json(request: TestRequest) {
    let app = app(two_lists(), Some(&host(PLAIN_HOST)), false).await;
    let response = test::call_service(&app, request.to_request()).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(header(&response, "content-type"), "application/json");
    assert_eq!(header(&response, "cache-control"), "no-store");
    let json: serde_json::Value = serde_json::from_str(&body(response).await).unwrap();
    assert_eq!(
        json,
        serde_json::json!({"error": "Forbidden", "message": MESSAGE})
    );
}

#[actix_web::test]
async fn jwt_request_gets_json_even_with_html_accept() {
    assert_json(
        TestRequest::post()
            .uri("/admin/records/7")
            .insert_header(("x-jwt", "id-viewer"))
            .insert_header(("accept", BROWSER)),
    )
    .await;
}

#[actix_web::test]
async fn json_accept_gets_json() {
    assert_json(request("POST", "viewer").insert_header(("accept", "application/json"))).await;
    assert_json(request("POST", "viewer").insert_header(("accept", "*/*"))).await;
    assert_json(request("POST", "viewer")).await;
}

#[test]
fn rbac_without_ui_host_builds() {
    let builder = arc_web::ArcApp::builder().register_plugin(RbacPlugin);
    assert!(builder.build_ui_registry().unwrap().is_none());
}
