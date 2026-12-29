//! The user pages of `arc-auth-admin` over a real identity store on SQLite and PostgreSQL:
//! signing in, changing roles, the refusals and the role history.
mod common;

use actix_session::{storage::CookieSessionStore, SessionMiddleware};
use actix_web::{
    cookie::{Cookie, Key},
    http::StatusCode,
    test, web, App,
};
use arc_auth_admin::AuthAdminPlugin;
use arc_auth_core::{
    AuthError, CollectionPage, CollectionQuery, Identity, IdentityStore, RoleActor, RoleChange,
};
use arc_auth_db::{DbIdentityPlugin, DbIdentityStore};
use arc_web::{
    ui::{TemplateBundle, TemplateDef, TemplateName, UiHost},
    ArcApp, ArcPlugin,
};
use common::execute;
use std::sync::Arc;

macro_rules! view {
    ($name:literal) => {
        TemplateDef {
            name: TemplateName($name),
            source: include_str!(concat!("../../arc-cli/templates/resources/views/", $name)),
        }
    };
}
/// The layouts and components of an application made with `arc new --ui`.
const HOST: UiHost = UiHost {
    owner: "app",
    templates: TemplateBundle {
        templates: &[
            view!("layouts/admin.html"),
            view!("layouts/public.html"),
            view!("components/ui.html"),
        ],
    },
    admin_layout: TemplateName("layouts/admin.html"),
    public_layout: TemplateName("layouts/public.html"),
};

struct Page {
    status: StatusCode,
    location: String,
    body: String,
}
/// One browser: it keeps its cookies and sends the CSRF token of the last page it opened.
struct Browser {
    store: Arc<dyn IdentityStore>,
    key: Key,
    cookies: Vec<Cookie<'static>>,
    token: String,
}
impl Browser {
    async fn sign_in(store: &DbIdentityStore, user: &Identity) -> Self {
        Self::sign_in_to(Arc::new(store.clone()), user).await
    }
    async fn sign_in_to(store: Arc<dyn IdentityStore>, user: &Identity) -> Self {
        let mut browser = Self {
            store,
            key: Key::generate(),
            cookies: Vec::new(),
            token: String::new(),
        };
        browser.get("/signin").await;
        let form = [("email", user.email.as_str()), ("password", "password")];
        let page = browser.post("/signin", &form).await;
        assert_eq!(page.status, StatusCode::SEE_OTHER, "{}", page.body);
        browser
    }
    async fn get(&mut self, path: &str) -> Page {
        self.send(test::TestRequest::get().uri(path)).await
    }
    async fn post(&mut self, path: &str, fields: &[(&str, &str)]) -> Page {
        let mut fields = fields.to_vec();
        let token = self.token.clone();
        fields.push(("csrf_token", &token));
        let request = test::TestRequest::post().uri(path).set_form(fields);
        self.send(request).await
    }
    async fn send(&mut self, mut request: test::TestRequest) -> Page {
        let store = Arc::clone(&self.store);
        let registry = ArcApp::builder()
            .register_ui_host(HOST)
            .register_plugin(AuthAdminPlugin)
            .build_ui_registry()
            .unwrap()
            .unwrap();
        let app = test::init_service(
            App::new()
                .app_data(web::Data::from(store))
                .app_data(web::Data::new(registry))
                .wrap(SessionMiddleware::new(
                    CookieSessionStore::default(),
                    self.key.clone(),
                ))
                .configure(arc_auth_admin::routes),
        )
        .await;
        for cookie in &self.cookies {
            request = request.cookie(cookie.clone());
        }
        let response = test::call_service(&app, request.to_request()).await;
        for cookie in response.response().cookies() {
            self.cookies.retain(|old| old.name() != cookie.name());
            self.cookies.push(cookie.into_owned());
        }
        let status = response.status();
        let location = response
            .headers()
            .get("location")
            .map(|value| value.to_str().unwrap().to_owned())
            .unwrap_or_default();
        let body = String::from_utf8(test::read_body(response).await.to_vec()).unwrap();
        if let Some((_, rest)) = body.split_once("name=\"csrf_token\" value=\"") {
            self.token = rest.split('"').next().unwrap().to_owned();
        }
        Page {
            status,
            location,
            body,
        }
    }
}

/// Everything after the "Role history" heading.
fn history(page: &Page) -> &str {
    page.body.split_once("<h2>Role history</h2>").unwrap().1
}
fn list(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}
/// A set up database with the extra role `approver`, the administrator Ada and Bob, a `user`.
async fn start(url: &str) -> (DbIdentityStore, Identity, Identity) {
    let store = DbIdentityStore::new(url).with_block_own_role_change(false);
    std::env::set_var("ARC_SETUP_ADMIN_NAME", "Ada");
    std::env::set_var("ARC_SETUP_ADMIN_EMAIL", "ada@example.test");
    std::env::set_var("ARC_SETUP_ADMIN_PASSWORD", "password");
    DbIdentityPlugin::new(url)
        .setup(&common::context(url))
        .await
        .unwrap();
    execute(
        url,
        "INSERT INTO roles (id, name) VALUES ('r1', 'approver')",
    );
    let bob = store
        .create_user("Bob", "bob@example.test", "password", &list(&["user"]))
        .await
        .unwrap();
    let ada = store.list().await.unwrap().remove(0);
    assert_eq!(ada.name, "Ada");
    (store, ada, bob)
}

async fn a_role_change_shows_in_the_history(url: &str) {
    let (store, ada, bob) = start(url).await;
    let mut browser = Browser::sign_in(&store, &ada).await;
    let path = format!("/admin/users/{}", bob.id);
    let page = browser.get(&path).await;
    assert!(history(&page).contains(">System</span>"));
    // The signed-in administrator is recorded, whatever the form claims.
    let form = [
        ("roles", "user, approver"),
        ("changed_by", bob.id.as_str()),
        ("created_by", bob.id.as_str()),
    ];
    let saved = browser.post(&format!("{path}/roles"), &form).await;
    assert_eq!(saved.status, StatusCode::SEE_OTHER, "{}", saved.body);
    assert_eq!(saved.location, format!("{path}#workspace"));
    let changes = store.role_history(&bob.id, 10).await.unwrap();
    assert_eq!(changes[0].changed_by, RoleActor::User(ada.id.clone()));
    let page = browser.get(&path).await;
    assert!(page.body.contains("Roles updated."));
    let (newest, older) = history(&page).split_once("</tr><tr>").unwrap();
    let newest = newest.split_once("<tbody>").unwrap().1;
    assert!(newest.contains(&format!("<a href=\"/admin/users/{}\">Ada</a>", ada.id)));
    let (before, after) = newest.split_once("data-label=\"After\"").unwrap();
    assert!(!before.contains(">approver<") && before.contains(">user<"));
    assert!(after.contains(">approver<") && after.contains(">user<"));
    assert!(older.contains(">System</span>") && older.contains(">None</td>"));
    for secret in ["password_hash", "$argon2", "arc_auth_session_id"] {
        assert!(!page.body.contains(secret));
    }
}

async fn an_unknown_role_is_shown_beside_the_field(url: &str) {
    let (store, ada, bob) = start(url).await;
    let mut browser = Browser::sign_in(&store, &ada).await;
    browser.get("/admin/users/new").await;
    let form = [("roles", "user, <b>boss</b>")];
    let path = format!("/admin/users/{}/roles", bob.id);
    let page = browser.post(&path, &form).await;
    assert_eq!(page.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(page.body.contains(
        "<p id=\"roles-error\" class=\"field__error\">roles do not exist: &lt;b&gt;boss&lt;&#x2F;b&gt;</p>"
    ));
    assert!(page
        .body
        .contains("value=\"user, &lt;b&gt;boss&lt;&#x2F;b&gt;\""));
    assert!(!page.body.contains("<b>boss"));
    assert_eq!(store.get(&bob.id).await.unwrap(), Some(bob));
    // The page that shows the refusal can be corrected and sent again.
    let page = browser.post(&path, &[("roles", "approver")]).await;
    assert_eq!(page.status, StatusCode::SEE_OTHER, "{}", page.body);

    // The same when creating a user: nothing typed is lost, except the password.
    browser.get("/admin/users/new").await;
    let mut form = [
        ("name", "Carl"),
        ("email", "carl@example.test"),
        ("password", "typed-secret"),
        ("roles", "boss"),
    ];
    let page = browser.post("/admin/users/new", &form).await;
    assert_eq!(page.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(page.body.contains(
        "<p id=\"user-roles-error\" class=\"field__error\">roles do not exist: boss</p>"
    ));
    for kept in ["Carl", "carl@example.test", "boss"] {
        assert!(page.body.contains(&format!("value=\"{kept}\"")), "{kept}");
    }
    assert!(!page.body.contains("typed-secret") && !page.body.contains("alert--error"));
    assert_eq!(store.list().await.unwrap().len(), 2);
    form[3].1 = "user";
    let page = browser.post("/admin/users/new", &form).await;
    assert_eq!(page.status, StatusCode::SEE_OTHER, "{}", page.body);
    let page = browser.get(&page.location).await;
    assert!(history(&page).contains(">Ada</a>"));
}

async fn a_refused_own_change_shows_the_message(url: &str) {
    let (store, ada, _) = start(url).await;
    let store = store.with_block_own_role_change(true);
    let mut browser = Browser::sign_in(&store, &ada).await;
    let path = format!("/admin/users/{}", ada.id);
    browser.get(&path).await;
    let form = [("roles", "admin,approver")];
    let page = browser.post(&format!("{path}/roles"), &form).await;
    assert_eq!(page.status, StatusCode::FORBIDDEN);
    assert!(page.body.contains("<p id=\"roles-error\" class=\"field__error\">you cannot change your own roles; ask another administrator</p>"));
    assert!(page.body.contains("value=\"admin,approver\""));
    assert_eq!(store.get(&ada.id).await.unwrap(), Some(ada.clone()));
    assert_eq!(store.role_history(&ada.id, 10).await.unwrap().len(), 1);
    // The administrator is still signed in.
    assert_eq!(browser.get(&path).await.status, StatusCode::OK);
    // The last administrator is protected with the setting off too.
    browser.store = Arc::new(store.clone().with_block_own_role_change(false));
    let page = browser
        .post(&format!("{path}/roles"), &[("roles", "user")])
        .await;
    assert_eq!(page.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(page.body.contains("final active administrator"));
}

async fn the_history_escapes_names_and_has_a_limit_and_an_empty_state(url: &str) {
    let (store, ada, bob) = start(url).await;
    let add = |name: &'static str, email: &'static str, roles: Vec<String>| {
        let store = store.clone();
        async move { store.create_user(name, email, "pw", &roles).await.unwrap() }
    };
    let mallory = add("<script>x</script>", "mallory@example.test", vec![]).await;
    let system = add("System", "system@example.test", vec![]).await;
    let gone = add("Gone", "gone@example.test", vec![]).await;
    execute(url, "INSERT INTO roles (id, name) VALUES ('r2', '<i>x')");
    let mut browser = Browser::sign_in(&store, &ada).await;
    let page = browser.get(&format!("/admin/users/{}", mallory.id)).await;
    assert!(history(&page).contains("No role changes recorded."));

    for (actor, roles) in [(&mallory, "<i>x"), (&system, "user"), (&gone, "approver")] {
        let actor = RoleActor::User(actor.id.clone());
        store
            .set_roles(&bob.id, &list(&[roles]), &actor)
            .await
            .unwrap();
    }
    execute(url, &format!("DELETE FROM users WHERE id='{}'", gone.id));
    let path = format!("/admin/users/{}", bob.id);
    let page = browser.get(&path).await;
    let shown = history(&page);
    assert!(shown.contains("&lt;script&gt;x") && shown.contains("&lt;i&gt;x"));
    assert!(!page.body.contains("<script>x") && !page.body.contains("<i>x"));
    assert!(shown.contains(&format!("{} (deleted user)", gone.id)));
    // A user named "System" is a link, the system is not.
    assert!(shown.contains(&format!(
        "<a href=\"/admin/users/{}\">System</a>",
        system.id
    )));
    assert!(!shown.contains("Showing the last"));

    for n in 0..47 {
        let roles = list(&[["user", "approver"][n % 2]]);
        store
            .set_roles(&bob.id, &roles, &RoleActor::System)
            .await
            .unwrap();
    }
    let page = browser.get(&path).await;
    assert_eq!(history(&page).matches("<time ").count(), 50);
    assert!(history(&page).contains("Showing the last 50 changes."));
}

async fn a_database_without_the_table_says_what_to_run(url: &str) {
    let (store, ada, bob) = start(url).await;
    execute(url, "DROP TABLE role_changes");
    let mut browser = Browser::sign_in(&store, &ada).await;
    let path = format!("/admin/users/{}", bob.id);
    let page = browser.get(&path).await;
    assert_eq!(page.status, StatusCode::OK);
    assert!(history(&page).contains("run `make setup`"));
    let page = browser
        .post(&format!("{path}/roles"), &[("roles", "approver")])
        .await;
    assert_eq!(page.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(page.body.contains("id=\"roles-error\""));
    assert_eq!(store.get(&bob.id).await.unwrap(), Some(bob));
}

/// After a refusal the browser's address is the form's target, so reloading or reopening it
/// must lead back to the user.
async fn opening_the_roles_address_goes_to_the_user(url: &str) {
    let (store, ada, bob) = start(url).await;
    let path = format!("/admin/users/{}", bob.id);
    let roles = format!("{path}/roles");
    let mut browser = Browser::sign_in(&store, &ada).await;
    let page = browser.get(&roles).await;
    assert_eq!(page.status, StatusCode::SEE_OTHER);
    assert_eq!(page.location, path);
    assert_eq!(browser.get(&page.location).await.status, StatusCode::OK);
    // Whatever stands in the id stays an escaped part of the path.
    let page = browser.get("/admin/users/a%0d%0ab%2F..%2F/roles").await;
    assert_eq!(page.status, StatusCode::SEE_OTHER);
    assert_eq!(page.location, "/admin/users/a%0d%0ab%2F..%2F");
    let page = browser.get("/admin/users/roles/roles").await;
    assert_eq!(page.location, "/admin/users/roles");

    // Someone who may not open the user's page gets the same answer here.
    let mut user = Browser::sign_in(&store, &bob).await;
    let mut visitor = Browser {
        store: Arc::new(store.clone()),
        key: Key::generate(),
        cookies: Vec::new(),
        token: String::new(),
    };
    let (page, address) = (user.get(&path).await, user.get(&roles).await);
    assert_eq!(page.status, StatusCode::FORBIDDEN);
    assert_eq!(address.status, StatusCode::FORBIDDEN);
    assert_eq!(address.location, "");
    let (page, address) = (visitor.get(&path).await, visitor.get(&roles).await);
    assert_ne!(address.location, path);
    assert_eq!(
        (address.status, address.location),
        (page.status, page.location)
    );
}

/// `Admin` and `admin` are different roles, so their badges must not be put in capitals.
async fn role_names_keep_their_letter_case_and_long_names_wrap(url: &str) {
    let (store, ada, bob) = start(url).await;
    execute(url, "INSERT INTO roles (id, name) VALUES ('r2', 'Admin')");
    store
        .set_roles(&bob.id, &list(&["Admin"]), &RoleActor::System)
        .await
        .unwrap();
    let mut browser = Browser::sign_in(&store, &ada).await;
    let page = browser.get(&format!("/admin/users/{}", bob.id)).await;
    let badge = |role: &str| format!("<span class=\"badge badge--verbatim\">{role}</span>");
    // The roles now, and the newest change in the history.
    assert_eq!(page.body.matches(&badge("Admin")).count(), 2);
    assert!(history(&page).contains(&badge("user")));
    let users = browser.get("/admin/users").await;
    assert!(users.body.contains(&badge("Admin")) && users.body.contains(&badge("admin")));
    let css = include_str!("../../arc-cli/templates/public/styles.css");
    assert!(css.contains(".badge--verbatim { text-transform: none; }"));
    // A long name without spaces must not make the page wider than a phone.
    for rule in [
        ".page-head h1 { margin-bottom: 0; overflow-wrap: anywhere;",
        ".breadcrumbs { overflow-wrap: anywhere;",
    ] {
        assert!(css.contains(rule), "{rule}");
    }
}

/// A custom store that does not record role changes: `create_user_as` calls `create_user`, and
/// `role_history` is empty. The rest goes to a real store, browser sessions included, which
/// signing in needs.
struct WithoutRoleHistory(DbIdentityStore);

#[async_trait::async_trait]
impl IdentityStore for WithoutRoleHistory {
    async fn authenticate_browser(
        &self,
        email: &str,
        password: &str,
        ttl_seconds: u32,
    ) -> Result<(Identity, String), AuthError> {
        self.0
            .authenticate_browser(email, password, ttl_seconds)
            .await
    }
    async fn browser_identity(&self, session_id: &str) -> Result<Option<Identity>, AuthError> {
        self.0.browser_identity(session_id).await
    }
    async fn revoke_browser_session(&self, session_id: &str) -> Result<(), AuthError> {
        self.0.revoke_browser_session(session_id).await
    }
    async fn authenticate(&self, email: &str, password: &str) -> Result<Identity, AuthError> {
        self.0.authenticate(email, password).await
    }
    async fn get(&self, id: &str) -> Result<Option<Identity>, AuthError> {
        self.0.get(id).await
    }
    async fn list(&self) -> Result<Vec<Identity>, AuthError> {
        self.0.list().await
    }
    async fn collection(
        &self,
        query: &CollectionQuery,
    ) -> Result<CollectionPage<Identity>, AuthError> {
        self.0.collection(query).await
    }
    async fn has_users(&self) -> Result<bool, AuthError> {
        self.0.has_users().await
    }
    async fn create_user(
        &self,
        name: &str,
        email: &str,
        password: &str,
        roles: &[String],
    ) -> Result<Identity, AuthError> {
        self.0.create_user(name, email, password, roles).await
    }
    async fn create_user_as(
        &self,
        name: &str,
        email: &str,
        password: &str,
        roles: &[String],
        _created_by: &RoleActor,
    ) -> Result<Identity, AuthError> {
        self.create_user(name, email, password, roles).await
    }
    async fn update_profile(
        &self,
        id: &str,
        name: &str,
        email: &str,
    ) -> Result<Identity, AuthError> {
        self.0.update_profile(id, name, email).await
    }
    async fn change_password(&self, id: &str, password: &str) -> Result<(), AuthError> {
        self.0.change_password(id, password).await
    }
    async fn set_roles(
        &self,
        id: &str,
        roles: &[String],
        changed_by: &RoleActor,
    ) -> Result<Identity, AuthError> {
        self.0.set_roles(id, roles, changed_by).await
    }
    async fn role_history(&self, _id: &str, _limit: u32) -> Result<Vec<RoleChange>, AuthError> {
        Ok(Vec::new())
    }
    async fn set_active(&self, id: &str, active: bool) -> Result<Identity, AuthError> {
        self.0.set_active(id, active).await
    }
}

/// The admin creates a user and shows their page over a store that only delegates the two
/// role-recording methods.
async fn a_store_without_role_history_creates_and_shows_users(url: &str) {
    let (store, ada, _) = start(url).await;
    let mut browser = Browser::sign_in_to(Arc::new(WithoutRoleHistory(store.clone())), &ada).await;
    browser.get("/admin/users/new").await;
    let form = [
        ("name", "Cleo"),
        ("email", "cleo@example.test"),
        ("password", "password"),
        ("roles", "user"),
    ];
    let created = browser.post("/admin/users/new", &form).await;
    assert_eq!(created.status, StatusCode::SEE_OTHER, "{}", created.body);
    let cleo = store
        .list()
        .await
        .unwrap()
        .into_iter()
        .find(|user| user.email == "cleo@example.test")
        .unwrap();
    assert_eq!(cleo.roles, list(&["user"]));
    assert_eq!(created.location, format!("/admin/users/{}", cleo.id));
    let page = browser.get(&created.location).await;
    assert_eq!(page.status, StatusCode::OK, "{}", page.body);
    assert!(page.body.contains("User created."));
    assert!(history(&page).contains("No role changes recorded."));
    assert!(!history(&page).contains("could not be read"));
}

on_both_databases!(
    a_store_without_role_history_creates_and_shows_users,
    a_role_change_shows_in_the_history,
    an_unknown_role_is_shown_beside_the_field,
    a_refused_own_change_shows_the_message,
    the_history_escapes_names_and_has_a_limit_and_an_empty_state,
    a_database_without_the_table_says_what_to_run,
    opening_the_roles_address_goes_to_the_user,
    role_names_keep_their_letter_case_and_long_names_wrap,
);
