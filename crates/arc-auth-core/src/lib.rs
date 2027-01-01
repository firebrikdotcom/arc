pub use arc_core::read_model_store::{CollectionPage, CollectionQuery};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Identity {
    pub id: String,
    pub name: String,
    pub email: String,
    pub active: bool,
    pub roles: Vec<String>,
}

impl Identity {
    pub fn has_role(&self, role: &str) -> bool {
        self.roles.iter().any(|assigned| assigned == role)
    }
}

/// Who changes a user's roles.
///
/// In a request handler, build `User` from the signed-in identity, never from a form field.
///
/// More kinds may be added: match it with a `_` arm, or use [`RoleActor::kind`] and
/// [`RoleActor::user_id`].
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[non_exhaustive]
pub enum RoleActor {
    /// The id of the signed-in user who makes the change.
    User(String),
    /// Setup, seed or console code, with no signed-in user.
    System,
}

impl RoleActor {
    /// A short name of the kind, for storage: `"user"` or `"system"`.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::User(_) => "user",
            Self::System => "system",
        }
    }

    /// The id of the signed-in user, if a user made the change.
    #[must_use]
    pub fn user_id(&self) -> Option<&str> {
        match self {
            Self::User(id) => Some(id),
            Self::System => None,
        }
    }
}

/// One recorded change of a user's roles.
///
/// More fields may be added: build it with [`RoleChange::new`], and destructure it with `..`.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[non_exhaustive]
pub struct RoleChange {
    /// Whose roles changed. That user may have been deleted since.
    pub user_id: String,
    /// Who made the change.
    pub changed_by: RoleActor,
    /// Today's name of the user in `changed_by`; `None` for the system or a deleted user.
    pub changed_by_name: Option<String>,
    /// Role names before the change, sorted.
    pub old_roles: Vec<String>,
    /// Role names after the change, sorted.
    pub new_roles: Vec<String>,
    /// When, in microseconds since 1970 (UTC).
    pub changed_at_us: i64,
}

impl RoleChange {
    /// A change of `user_id`'s roles from `old_roles` to `new_roles`, made by `changed_by` at
    /// `changed_at_us`. `changed_by_name` is today's name of that user, `None` for the system.
    #[must_use]
    pub fn new(
        user_id: impl Into<String>,
        changed_by: RoleActor,
        changed_by_name: Option<String>,
        old_roles: Vec<String>,
        new_roles: Vec<String>,
        changed_at_us: i64,
    ) -> Self {
        Self {
            user_id: user_id.into(),
            changed_by,
            changed_by_name,
            old_roles,
            new_roles,
            changed_at_us,
        }
    }
}

/// Why an [`IdentityStore`] operation failed.
///
/// Non-exhaustive: a `match` outside this crate needs a wildcard arm (`_ => ..`), so that a new
/// variant in a later release does not break it.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AuthError {
    #[error("invalid credentials")]
    InvalidCredentials,
    #[error("identity not found")]
    NotFound,
    #[error("email is already registered")]
    DuplicateEmail,
    #[error("invalid input: {0}")]
    InvalidInput(String),
    /// Every requested role that does not exist. Nothing was changed.
    #[error("roles do not exist: {}", .0.join(", "))]
    UnknownRoles(Vec<String>),
    /// The store is set to refuse a user's change to their own roles.
    #[error("you cannot change your own roles; ask another administrator")]
    OwnRoleChange,
    #[error("identity store unavailable: {0}")]
    Store(String),
}

#[async_trait]
pub trait IdentityStore: Send + Sync {
    /// Issue a durable browser session atomically with credential verification.
    /// Stores without browser-session support fail closed.
    async fn authenticate_browser(
        &self,
        _email: &str,
        _password: &str,
        _ttl_seconds: u32,
    ) -> Result<(Identity, String), AuthError> {
        Err(AuthError::Store(
            "browser sessions are not supported".into(),
        ))
    }
    async fn browser_identity(&self, _session_id: &str) -> Result<Option<Identity>, AuthError> {
        Err(AuthError::Store(
            "browser sessions are not supported".into(),
        ))
    }
    async fn revoke_browser_session(&self, _session_id: &str) -> Result<(), AuthError> {
        Err(AuthError::Store(
            "browser sessions are not supported".into(),
        ))
    }
    async fn authenticate(&self, email: &str, password: &str) -> Result<Identity, AuthError>;
    async fn get(&self, id: &str) -> Result<Option<Identity>, AuthError>;
    async fn list(&self) -> Result<Vec<Identity>, AuthError>;
    /// Bounded users ordered by email and ID, matching name or email.
    async fn collection(
        &self,
        query: &CollectionQuery,
    ) -> Result<CollectionPage<Identity>, AuthError>;
    async fn has_users(&self) -> Result<bool, AuthError>;
    /// Create a user. Roles given here are recorded as assigned by [`RoleActor::System`].
    async fn create_user(
        &self,
        name: &str,
        email: &str,
        password: &str,
        roles: &[String],
    ) -> Result<Identity, AuthError>;
    /// [`create_user`](Self::create_user), recording who assigned the roles. `arc-auth-admin`
    /// creates users through it.
    ///
    /// Required, so that a store cannot compile and then fail at the first user an
    /// administrator creates. A store that does not record role changes can call
    /// `self.create_user(name, email, password, roles)` and ignore `created_by`.
    async fn create_user_as(
        &self,
        name: &str,
        email: &str,
        password: &str,
        roles: &[String],
        created_by: &RoleActor,
    ) -> Result<Identity, AuthError>;
    async fn update_profile(
        &self,
        id: &str,
        name: &str,
        email: &str,
    ) -> Result<Identity, AuthError>;
    async fn change_password(&self, id: &str, password: &str) -> Result<(), AuthError>;
    /// Replace a user's roles and record who did it, or change nothing and return an error.
    /// A role that does not exist is [`AuthError::UnknownRoles`].
    async fn set_roles(
        &self,
        id: &str,
        roles: &[String],
        changed_by: &RoleActor,
    ) -> Result<Identity, AuthError>;
    /// The last `limit` role changes of a user, newest first. A deleted user keeps their history.
    /// `arc-auth-admin` shows it on the user's page.
    ///
    /// Required. A store that does not record role changes returns `Ok(Vec::new())`.
    async fn role_history(&self, id: &str, limit: u32) -> Result<Vec<RoleChange>, AuthError>;
    async fn set_active(&self, id: &str, active: bool) -> Result<Identity, AuthError>;
}

pub trait AuthorizationPolicy: Send + Sync {
    fn permits(&self, identity: &Identity, required_roles: &[&str]) -> bool;
}
