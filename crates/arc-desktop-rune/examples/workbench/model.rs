//! App state and every state transition. Views only read [`App`]; handlers call the methods
//! here, so integration tests can drive the same paths without pointer events.

use rune::prefs::Prefs;
use rune::{SecretInput, TextEdit};

use crate::backend::{Backend, MockBackend, User};

/// The preferences namespace and the rail key (values match the web `arc:rail` storage).
pub const PREFS_APP_ID: &str = "com.firebrik.arc.desktop";
pub const RAIL_PREF: &str = "rail";
pub const RAIL_COLLAPSED: &str = "collapsed";
pub const RAIL_EXPANDED: &str = "expanded";

/// Which page is showing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Screen {
    SignIn,
    Dashboard,
    Profile,
    Settings,
    /// Every component and tone, for design review (not in the rail).
    Gallery,
}

impl Screen {
    /// Pages that need a session.
    pub fn needs_session(self) -> bool {
        self != Screen::SignIn
    }
}

/// Field-level validation errors of a form.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FormErrors {
    pub first: Option<String>,
    pub second: Option<String>,
}

impl FormErrors {
    pub fn is_empty(&self) -> bool {
        self.first.is_none() && self.second.is_none()
    }
}

pub const NAME_RANGE: (usize, usize) = (3, 45);
pub const PASSWORD_RANGE: (usize, usize) = (5, 45);

/// Name and email: 3 to 45 characters (the web form's `minlength`/`maxlength`).
pub fn validate_name(name: &str) -> Option<String> {
    let n = name.trim().chars().count();
    (n < NAME_RANGE.0 || n > NAME_RANGE.1).then(|| "Name must be 3 to 45 characters.".to_string())
}

/// Email: 3 to 45 characters with an "@" (the web form's `type="email"`).
pub fn validate_email(email: &str) -> Option<String> {
    let e = email.trim();
    let n = e.chars().count();
    if n < NAME_RANGE.0 || n > NAME_RANGE.1 {
        return Some("Email must be 3 to 45 characters.".to_string());
    }
    let ok = e
        .split_once('@')
        .is_some_and(|(a, b)| !a.is_empty() && !b.is_empty() && !b.contains('@'));
    (!ok).then(|| "Enter a valid email address.".to_string())
}

/// Passwords: 5 to 45 characters. Reads only the length, never the plaintext.
pub fn validate_password(password: &SecretInput) -> Option<String> {
    let n = password.char_count();
    (n < PASSWORD_RANGE.0 || n > PASSWORD_RANGE.1)
        .then(|| "Password must be 5 to 45 characters.".to_string())
}

/// An empty single-line password field.
fn secret() -> SecretInput {
    SecretInput::empty().single_line()
}

/// The whole desktop app state.
pub struct App {
    pub screen: Screen,
    /// The signed-in operator (`None` on the sign-in page).
    pub user: Option<User>,

    // Sign in
    pub email: TextEdit,
    /// Masked and zeroized; read only inside [`SecretInput::expose_secret`] at submit.
    pub password: SecretInput,
    pub signin_error: Option<String>,

    // Profile
    pub profile_name: TextEdit,
    pub profile_email: TextEdit,
    pub profile_errors: FormErrors,
    pub profile_notice: Option<String>,
    pub profile_failure: Option<String>,

    // Password
    pub old_password: SecretInput,
    pub new_password: SecretInput,
    pub password_errors: FormErrors,
    pub password_notice: Option<String>,
    pub password_failure: Option<String>,

    /// Rail collapsed to 72 pt (wide windows only), persisted under [`RAIL_PREF`].
    pub rail_collapsed: bool,
    /// Gallery inputs: the filter bar and the three sample fields each have their own state.
    pub filter: TextEdit,
    pub gallery_text: TextEdit,
    pub gallery_invalid: TextEdit,
    pub gallery_disabled: TextEdit,
    /// The gallery's sample toast is showing (Escape or Dismiss hides it).
    pub gallery_toast: bool,

    pub prefs: Prefs,
    pub backend: Box<dyn Backend>,
}

impl Default for App {
    fn default() -> Self {
        Self::new()
    }
}

impl App {
    /// The app with the mock backend. Preferences persist on disk in a windowed run and stay in
    /// memory in headless runs (`--snap`, `--tree`, tests) or when `ARC_DESKTOP_MEMORY_PREFS`
    /// is set.
    pub fn new() -> Self {
        let memory = rune::is_headless() || std::env::var_os("ARC_DESKTOP_MEMORY_PREFS").is_some();
        let prefs = if memory {
            Prefs::memory()
        } else {
            Prefs::open(PREFS_APP_ID)
        };
        Self::with(Box::new(MockBackend::default()), prefs)
    }

    /// The app over an explicit backend and preferences store.
    pub fn with(backend: Box<dyn Backend>, prefs: Prefs) -> Self {
        let rail_collapsed = prefs.get::<String>(RAIL_PREF).as_deref() == Some(RAIL_COLLAPSED);
        Self {
            screen: Screen::SignIn,
            user: None,
            email: TextEdit::new(""),
            password: secret(),
            signin_error: None,
            profile_name: TextEdit::new(""),
            profile_email: TextEdit::new(""),
            profile_errors: FormErrors::default(),
            profile_notice: None,
            profile_failure: None,
            old_password: secret(),
            new_password: secret(),
            password_errors: FormErrors::default(),
            password_notice: None,
            password_failure: None,
            rail_collapsed,
            filter: TextEdit::new(""),
            gallery_text: TextEdit::new(""),
            gallery_invalid: TextEdit::new(""),
            gallery_disabled: TextEdit::new("Read only"),
            gallery_toast: true,
            prefs,
            backend,
        }
    }

    /// Navigate. Pages that need a session fall back to sign in without one. Leaving the
    /// profile page drops its typed passwords; opening it reloads the form (see
    /// [`Self::load_profile`]).
    pub fn go(&mut self, screen: Screen) {
        let screen = if screen.needs_session() && self.user.is_none() {
            Screen::SignIn
        } else {
            screen
        };
        if self.screen == Screen::Profile && screen != Screen::Profile {
            self.old_password.clear();
            self.new_password.clear();
        }
        if screen == Screen::Profile {
            self.load_profile();
        }
        self.screen = screen;
    }

    fn clear_profile_feedback(&mut self) {
        self.profile_notice = None;
        self.profile_failure = None;
        self.password_notice = None;
        self.password_failure = None;
        self.profile_errors = FormErrors::default();
        self.password_errors = FormErrors::default();
    }

    /// Submit the sign-in form.
    pub fn sign_in(&mut self) {
        let email = self.email.text.trim().to_string();
        let backend = &mut self.backend;
        let result = self
            .password
            .expose_secret(|password| backend.sign_in(&email, password));
        self.password.clear();
        match result {
            Ok(user) => {
                self.user = Some(user);
                self.signin_error = None;
                self.go(Screen::Dashboard);
            }
            Err(e) => self.signin_error = Some(e.0),
        }
    }

    /// End the session and return to sign in.
    pub fn sign_out(&mut self) {
        self.backend.sign_out();
        self.user = None;
        self.password.clear();
        self.old_password.clear();
        self.new_password.clear();
        self.clear_profile_feedback();
        self.go(Screen::SignIn);
    }

    /// Fill the profile form from the backend. A fresh form shows no stale errors or notices.
    pub fn load_profile(&mut self) {
        self.clear_profile_feedback();
        if let Ok(u) = self
            .backend
            .profile()
            .or_else(|_| self.user.clone().ok_or(()))
        {
            self.profile_name.replace_text(u.name);
            self.profile_email.replace_text(u.email);
        }
    }

    /// Submit "Profile data".
    pub fn save_profile(&mut self) {
        self.profile_notice = None;
        self.profile_failure = None;
        let name = self.profile_name.text.clone();
        let email = self.profile_email.text.clone();
        self.profile_errors = FormErrors {
            first: validate_name(&name),
            second: validate_email(&email),
        };
        if !self.profile_errors.is_empty() {
            return;
        }
        match self.backend.update_profile(&name, &email) {
            Ok(user) => {
                self.user = Some(user);
                self.profile_notice = Some("Profile saved.".into());
            }
            Err(e) => self.profile_failure = Some(e.0),
        }
    }

    /// Submit "Password".
    pub fn change_password(&mut self) {
        self.password_notice = None;
        self.password_failure = None;
        self.password_errors = FormErrors {
            first: validate_password(&self.old_password),
            second: validate_password(&self.new_password),
        };
        if !self.password_errors.is_empty() {
            return;
        }
        let backend = &mut self.backend;
        let new_password = &self.new_password;
        let result = self.old_password.expose_secret(|old| {
            new_password.expose_secret(|new| backend.change_password(old, new))
        });
        match result {
            Ok(()) => {
                self.old_password.clear();
                self.new_password.clear();
                self.password_notice = Some("Password changed.".into());
            }
            Err(e) => self.password_failure = Some(e.0),
        }
    }

    /// Collapse or expand the rail and remember it.
    pub fn toggle_rail(&mut self) {
        self.set_rail_collapsed(!self.rail_collapsed);
    }

    pub fn set_rail_collapsed(&mut self, collapsed: bool) {
        self.rail_collapsed = collapsed;
        // A failed write only loses the preference; the rail still toggles.
        let _ = self.prefs.set(
            RAIL_PREF,
            if collapsed {
                RAIL_COLLAPSED
            } else {
                RAIL_EXPANDED
            },
        );
    }

    /// Sign in as the sample operator without the form (scenes, tests).
    pub fn sign_in_sample(&mut self) {
        self.email.replace_text("admin@example.com");
        self.password.replace_str("password");
        self.sign_in();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn app() -> App {
        App::with(Box::new(MockBackend::default()), Prefs::memory())
    }

    #[test]
    fn pages_need_a_session() {
        let mut a = app();
        a.go(Screen::Profile);
        assert_eq!(a.screen, Screen::SignIn);
        a.sign_in_sample();
        assert_eq!(a.screen, Screen::Dashboard);
        a.go(Screen::Profile);
        assert_eq!(a.profile_name.text, "Jekyll Hyde");
    }

    #[test]
    fn wrong_credentials_show_the_web_message() {
        let mut a = app();
        a.email.replace_text("admin@example.com");
        a.password.replace_str("nope");
        a.sign_in();
        assert_eq!(a.signin_error.as_deref(), Some("Invalid credentials"));
        assert!(a.password.is_empty(), "a failed sign-in drops the password");
        assert_eq!(a.screen, Screen::SignIn);
    }

    #[test]
    fn profile_validation_and_save() {
        let mut a = app();
        a.sign_in_sample();
        a.go(Screen::Profile);
        a.profile_name.replace_text("Al");
        a.profile_email.replace_text("bad");
        a.save_profile();
        assert!(a.profile_errors.first.is_some() && a.profile_errors.second.is_some());
        a.profile_name.replace_text("Henry Jekyll");
        a.profile_email.replace_text("henry@example.com");
        a.save_profile();
        assert_eq!(a.profile_notice.as_deref(), Some("Profile saved."));
        assert_eq!(a.user.as_ref().unwrap().name, "Henry Jekyll");
    }

    #[test]
    fn rail_preference_round_trips() {
        let mut a = app();
        a.toggle_rail();
        assert_eq!(
            a.prefs.get::<String>(RAIL_PREF).as_deref(),
            Some(RAIL_COLLAPSED)
        );
        let prefs = std::mem::replace(&mut a.prefs, Prefs::memory());
        let b = App::with(Box::new(MockBackend::default()), prefs);
        assert!(b.rail_collapsed);
    }
}
