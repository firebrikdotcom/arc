use actix_session::SessionExt;
use actix_web::{
    body::EitherBody,
    dev::{forward_ready, Service, ServiceRequest, ServiceResponse, Transform},
    http::{header::ACCEPT, Method},
    web, Error, HttpMessage, HttpResponse,
};
use arc_auth_core::{AuthorizationPolicy, Identity};
use arc_web::{
    ui::{plain_forbidden_page, UiRegistry},
    ArcAppBuilder, ArcPlugin,
};
use futures_util::future::LocalBoxFuture;
use std::{
    future::{ready, Ready},
    sync::Arc,
};

pub const ADMIN: &str = "admin";
pub const USER: &str = "user";

pub struct SimpleRbac;

pub struct RbacPlugin;
#[async_trait::async_trait]
impl ArcPlugin for RbacPlugin {
    fn name(&self) -> &'static str {
        "auth-rbac"
    }
    fn register(&self, builder: ArcAppBuilder) -> ArcAppBuilder {
        builder
    }
}

impl AuthorizationPolicy for SimpleRbac {
    fn permits(&self, identity: &Identity, required_roles: &[&str]) -> bool {
        identity.active
            && (required_roles.is_empty()
                || required_roles
                    .iter()
                    .any(|required| identity.has_role(required)))
    }
}

/// Role guard used after a transport authenticator. It accepts session identities
/// or resolves the actor id installed by Arc's JWT middleware.
///
/// ```
/// use arc_auth_rbac::RequireRoles;
///
/// // One list for every method.
/// let _ = RequireRoles::new(&["viewer", "editor"]);
/// // Both roles may read; only `editor` may change data.
/// let _ = RequireRoles::new(&["viewer", "editor"]).with_write_roles(&["editor"]);
/// // Both roles may read; nobody may change data.
/// let _ = RequireRoles::new(&["viewer", "editor"]).with_write_roles(&[]);
/// ```
///
/// A refused request never reaches the handler. It gets a 403 (a page for a browser, JSON for an
/// API client) and writes one `warn` line to the log, target `arc_web::roles`, with the user id,
/// the method, the route pattern, the roles required and the reason.
pub struct RequireRoles {
    lists: RoleLists,
}
impl RequireRoles {
    /// Accept an active identity that has any of `roles`, for every method.
    ///
    /// An empty list accepts every active identity.
    pub fn new(roles: &[&str]) -> Self {
        Self {
            lists: RoleLists {
                read: owned(roles),
                write: None,
            },
        }
    }

    /// Use a separate list for requests that change data.
    ///
    /// `GET`, `HEAD`, `OPTIONS` and `TRACE` keep the list given to [`RequireRoles::new`]. Every
    /// other method uses `roles`: `POST`, `PUT`, `PATCH`, `DELETE`, and any method Arc does not
    /// know. The method decides, so a `GET` route that changes data counts as reading.
    ///
    /// The lists are independent: a role that is only in `roles` may change data but not read
    /// it. **An empty list means nobody may change data**, unlike the empty list in
    /// [`RequireRoles::new`], so that a list left empty by mistake closes writes instead of
    /// opening them.
    pub fn with_write_roles(mut self, roles: &[&str]) -> Self {
        self.lists.write = Some(owned(roles));
        self
    }
}

fn owned(roles: &[&str]) -> Arc<[String]> {
    roles.iter().map(|role| (*role).to_owned()).collect()
}

#[derive(Clone)]
struct RoleLists {
    read: Arc<[String]>,
    /// `None`: `read` applies to every method. `Some` and empty: nobody may write.
    write: Option<Arc<[String]>>,
}
impl RoleLists {
    /// The roles required for `method`, and whether the list closes it to everyone.
    fn for_method(&self, method: &Method) -> (&[String], bool) {
        let reads = matches!(
            *method,
            Method::GET | Method::HEAD | Method::OPTIONS | Method::TRACE
        );
        match &self.write {
            Some(write) if !reads => (write, write.is_empty()),
            _ => (&self.read, false),
        }
    }
}

/// Below `arc_web`, because generated applications log only their own crate, `arc_web` and
/// `actix_web` (`RUST_LOG` in `.env`): a target of this crate's name would be dropped there.
const REFUSAL_LOG_TARGET: &str = "arc_web::roles";

/// Why a request was refused, as written to the log.
#[derive(Clone, Copy)]
enum Refusal {
    MissingRole,
    ReadOnly,
    Inactive,
    UnknownUser,
    StoreUnavailable,
}
impl Refusal {
    fn as_str(self) -> &'static str {
        match self {
            Self::MissingRole => "missing_role",
            Self::ReadOnly => "read_only",
            Self::Inactive => "inactive",
            Self::UnknownUser => "unknown_user",
            Self::StoreUnavailable => "store_unavailable",
        }
    }
}

impl<S, B> Transform<S, ServiceRequest> for RequireRoles
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error> + 'static,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<EitherBody<B>>;
    type Error = Error;
    type InitError = ();
    type Transform = RoleCheck<S>;
    type Future = Ready<Result<Self::Transform, ()>>;
    fn new_transform(&self, service: S) -> Self::Future {
        ready(Ok(RoleCheck {
            service: Arc::new(service),
            lists: self.lists.clone(),
        }))
    }
}
pub struct RoleCheck<S> {
    service: Arc<S>,
    lists: RoleLists,
}
impl<S, B> Service<ServiceRequest> for RoleCheck<S>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error> + 'static,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<EitherBody<B>>;
    type Error = Error;
    type Future = LocalBoxFuture<'static, Result<Self::Response, Error>>;
    forward_ready!(service);
    fn call(&self, req: ServiceRequest) -> Self::Future {
        let lists = self.lists.clone();
        let service = self.service.clone();
        Box::pin(async move {
            let actor_id = { req.extensions().get::<String>().cloned() };
            let found = match &actor_id {
                Some(id) => match req.app_data::<web::Data<dyn arc_auth_core::IdentityStore>>() {
                    // The error text may name the database, so only the reason is logged.
                    Some(store) => store.get(id).await.map_err(|_| Refusal::StoreUnavailable),
                    None => Err(Refusal::StoreUnavailable),
                },
                // Only accept the identity validated by RequireSession on this request.
                None => Ok(req.extensions().get::<Identity>().cloned()),
            };
            let (roles, closed) = lists.for_method(req.method());
            let refusal = match &found {
                Err(reason) => *reason,
                Ok(None) => Refusal::UnknownUser,
                Ok(Some(identity)) if !identity.active => Refusal::Inactive,
                Ok(Some(_)) if closed => Refusal::ReadOnly,
                Ok(Some(identity)) => {
                    let required = roles.iter().map(String::as_str).collect::<Vec<_>>();
                    if SimpleRbac.permits(identity, &required) {
                        return service
                            .call(req)
                            .await
                            .map(ServiceResponse::map_into_left_body);
                    }
                    Refusal::MissingRole
                }
            };
            let user_id = match &found {
                Ok(Some(identity)) => Some(&identity.id),
                _ => actor_id.as_ref(),
            };
            // The route pattern, never the path: a path holds record ids.
            tracing::warn!(
                target: REFUSAL_LOG_TARGET,
                user_id = user_id.map_or("none", String::as_str),
                method = req.method().as_str(),
                route = req.match_pattern().as_deref().unwrap_or("unmatched"),
                required_roles = ?roles,
                reason = refusal.as_str(),
                "request refused"
            );
            let response = forbidden(&req, actor_id.is_some());
            Ok(req.into_response(response.map_into_right_body()))
        })
    }
}

/// JSON for API clients, a page for browsers. Neither names the roles required.
fn forbidden(req: &ServiceRequest, api: bool) -> HttpResponse {
    if api || !accepts_html(req) {
        return HttpResponse::Forbidden()
            .insert_header(("Cache-Control", "no-store"))
            .insert_header(("Vary", "Accept"))
            .json(serde_json::json!({
                "error": "Forbidden",
                "message": "You do not have access to this operation."
            }));
    }
    match req.app_data::<web::Data<UiRegistry>>() {
        Some(registry) => registry.render_forbidden(req.request(), &req.get_session()),
        None => plain_forbidden_page(),
    }
}

fn accepts_html(req: &ServiceRequest) -> bool {
    req.headers().get_all(ACCEPT).any(|value| {
        value
            .to_str()
            .is_ok_and(|value| value.to_ascii_lowercase().contains("text/html"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn permits_any_matching_role() {
        let identity = Identity {
            id: "1".into(),
            name: "A".into(),
            email: "a@b.c".into(),
            active: true,
            roles: vec![ADMIN.into()],
        };
        assert!(SimpleRbac.permits(&identity, &[ADMIN]));
        assert!(!SimpleRbac.permits(&identity, &[USER]));
    }
}
