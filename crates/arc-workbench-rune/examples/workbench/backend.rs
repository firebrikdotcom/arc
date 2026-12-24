//! The data source behind the desktop Workbench.
//!
//! Slice 1 ships only [`MockBackend`], called synchronously from event handlers. A later HTTP
//! backend maps the trait onto Arc's JSON API (JWT bearer auth, see `crates/arc-app/src/routes.rs`):
//!
//! | method              | request                                                    |
//! |---------------------|------------------------------------------------------------|
//! | [`Backend::sign_in`]        | `POST /api/v1/login` with `{email, password}`, returns a JWT |
//! | [`Backend::profile`]        | `GET /api/v1/protected/profile`                      |
//! | [`Backend::update_profile`] | `PATCH /api/v1/protected/profile` with `{name, email}` |
//! | [`Backend::sign_out`]       | `POST /api/v1/protected/logout`                      |
//!
//! No change-password API exists yet: [`Backend::change_password`] has no HTTP mapping until
//! Arc adds one, and an HTTP backend must report it as unsupported rather than pretend.

use rune::SecretString;

/// The signed-in operator.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct User {
    pub name: String,
    pub email: String,
}

/// A failure the UI shows verbatim.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendError(pub String);

impl std::fmt::Display for BackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BackendError {}

/// What the Workbench needs from Arc.
pub trait Backend {
    /// Exchange credentials for a session.
    fn sign_in(&mut self, email: &str, password: &str) -> Result<User, BackendError>;
    /// The signed-in operator's profile.
    fn profile(&self) -> Result<User, BackendError>;
    /// Save name and email.
    fn update_profile(&mut self, name: &str, email: &str) -> Result<User, BackendError>;
    /// Replace the password after checking the old one.
    fn change_password(&mut self, old: &str, new: &str) -> Result<(), BackendError>;
    /// End the session.
    fn sign_out(&mut self);
}

/// The message for rejected credentials (same as the web sign-in).
pub const INVALID_CREDENTIALS: &str = "Invalid credentials";

/// In-memory stand-in: one operator, `admin@example.com` / `password`, named "Jekyll Hyde".
/// `Debug` is derived but redacting: the password is a [`SecretString`], whose `Debug` prints
/// no plaintext. Not `Clone`, so the password cannot be copied.
#[derive(Debug)]
pub struct MockBackend {
    user: User,
    password: SecretString,
    signed_in: bool,
}

impl Default for MockBackend {
    fn default() -> Self {
        Self {
            user: User {
                name: "Jekyll Hyde".into(),
                email: "admin@example.com".into(),
            },
            password: SecretString::new("password"),
            signed_in: false,
        }
    }
}

impl MockBackend {
    fn require_session(&self) -> Result<(), BackendError> {
        if self.signed_in {
            Ok(())
        } else {
            Err(BackendError(
                "Your session has ended. Sign in again.".into(),
            ))
        }
    }
}

impl Backend for MockBackend {
    fn sign_in(&mut self, email: &str, password: &str) -> Result<User, BackendError> {
        if email.trim().eq_ignore_ascii_case(&self.user.email) && self.password.ct_eq_str(password)
        {
            self.signed_in = true;
            Ok(self.user.clone())
        } else {
            Err(BackendError(INVALID_CREDENTIALS.into()))
        }
    }

    fn profile(&self) -> Result<User, BackendError> {
        self.require_session()?;
        Ok(self.user.clone())
    }

    fn update_profile(&mut self, name: &str, email: &str) -> Result<User, BackendError> {
        self.require_session()?;
        self.user = User {
            name: name.trim().into(),
            email: email.trim().into(),
        };
        Ok(self.user.clone())
    }

    fn change_password(&mut self, old: &str, new: &str) -> Result<(), BackendError> {
        self.require_session()?;
        if !self.password.ct_eq_str(old) {
            return Err(BackendError(INVALID_CREDENTIALS.into()));
        }
        self.password.replace_str(new);
        Ok(())
    }

    fn sign_out(&mut self) {
        self.signed_in = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mock_accepts_only_the_sample_operator() {
        let mut b = MockBackend::default();
        assert_eq!(
            b.sign_in("admin@example.com", "nope"),
            Err(BackendError(INVALID_CREDENTIALS.into()))
        );
        let u = b.sign_in("admin@example.com", "password").unwrap();
        assert_eq!(u.name, "Jekyll Hyde");
        assert!(b.change_password("wrong", "secret").is_err());
        b.change_password("password", "secret").unwrap();
        b.sign_out();
        assert!(b.profile().is_err());
        assert!(b.sign_in("admin@example.com", "secret").is_ok());
        assert!(b.sign_in("admin@example.com", "password").is_err());
    }

    #[test]
    fn debug_output_redacts_the_password() {
        let mut b = MockBackend::default();
        let shown = format!("{b:?}");
        assert!(!shown.contains("password\""), "plaintext in {shown}");
        assert!(!shown.contains("\"password"), "plaintext in {shown}");
        b.sign_in("admin@example.com", "password").unwrap();
        b.change_password("password", "hunter22").unwrap();
        let shown = format!("{b:?}");
        assert!(!shown.contains("hunter22"), "new password in {shown}");
    }
}
