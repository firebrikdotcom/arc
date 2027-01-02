//! Keeps the operator signed in when the app is closed and reopened.
//!
//! [`RememberingBackend`] wraps a [`Backend`]: signing in saves a session token in the
//! platform's credential store (Android Keystore, iOS Keychain), signing out erases it, and
//! [`resume`] restores it at launch. The password is never stored.
//!
//! A session lasts until sign out unless the app sets a lifetime ([`crate::SESSION_LIFETIME`]).
//! The sign-in time is always saved with the token, so a lifetime added in an update also applies
//! to sessions that are already stored. Launch checks it; a running app is not signed out.
//!
//! The store's calls block, so Rune asks for them off the UI thread: one worker thread runs them
//! in order, which also keeps a quick sign in and sign out from landing the wrong way round.

use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rune::credentials::Credentials;

use crate::backend::{Backend, BackendError, MockBackend, User};
use crate::model::{App, Screen};

/// The credential store entry that holds the session.
pub const SESSION_SERVICE: &str = "com.firebrik.arc.mobile.session";

/// How long launch waits for the store. Past it the app opens on sign in and keeps the entry.
const RESTORE_WAIT: Duration = Duration::from_secs(2);

/// A backend that can hand out a session token and accept it back in a later launch.
pub trait ResumableBackend: Backend {
    /// The signed-in session's token.
    fn token(&self) -> Option<String>;
    /// Continue the session `token` stands for, or refuse it.
    fn resume(&mut self, token: &str) -> bool;
}

/// The mock has no server to check a token, so it accepts one fixed value and nothing else. It
/// starts every launch with the sample operator: profile and password edits are not kept.
const MOCK_TOKEN: &str = "mock-session-v1";

impl ResumableBackend for MockBackend {
    fn token(&self) -> Option<String> {
        self.profile().ok().map(|_| MOCK_TOKEN.to_string())
    }

    fn resume(&mut self, token: &str) -> bool {
        token == MOCK_TOKEN && self.sign_in("admin@example.com", "password").is_ok()
    }
}

/// The stored value: the sign-in time in Unix seconds, a space, the token.
fn encode(signed_in_at: u64, token: &str) -> String {
    format!("{signed_in_at} {token}")
}

/// The token in `stored`, unless it is malformed or older than `lifetime` at `now`. A sign-in
/// time in the future (the clock was set back) counts as just signed in.
fn live_token(stored: &str, lifetime: Option<Duration>, now: u64) -> Option<&str> {
    let (at, token) = stored.split_once(' ')?;
    let age = now.saturating_sub(at.parse().ok()?);
    lifetime
        .is_none_or(|limit| age < limit.as_secs())
        .then_some(token)
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

enum Job {
    Load(Sender<Option<String>>),
    Save { account: String, value: String },
    Forget,
}

/// The worker that owns the credential store.
struct SessionStore {
    jobs: Sender<Job>,
}

impl SessionStore {
    fn new(store: Credentials) -> Self {
        let (jobs, queue) = channel();
        // Without a worker every send fails and the app only loses the remembered session.
        if let Err(e) = std::thread::Builder::new()
            .name("arc-session".into())
            .spawn(move || work(&store, &queue))
        {
            eprintln!("arc: no session worker: {e}");
        }
        Self { jobs }
    }

    fn load(&self) -> Option<String> {
        let (reply, answer) = channel();
        self.jobs.send(Job::Load(reply)).ok()?;
        answer.recv_timeout(RESTORE_WAIT).ok().flatten()
    }
}

fn work(store: &Credentials, queue: &Receiver<Job>) {
    for job in queue {
        let result = match job {
            Job::Load(reply) => store.read(SESSION_SERVICE).map(|found| {
                // Bytes that are not text become a malformed value, which is then erased.
                let value = found.map(|c| String::from_utf8_lossy(c.secret()).into_owned());
                let _ = reply.send(value);
            }),
            Job::Save { account, value } => {
                store.write(SESSION_SERVICE, &account, value.as_bytes())
            }
            Job::Forget => store.delete(SESSION_SERVICE).map(|_| ()),
        };
        // The errors name no secret.
        if let Err(e) = result {
            eprintln!("arc: session store: {e}");
        }
    }
}

/// A backend whose session outlives the process.
pub struct RememberingBackend<B> {
    inner: B,
    store: SessionStore,
}

impl<B: ResumableBackend> RememberingBackend<B> {
    /// Wraps `inner` and resumes the stored session, if there is one. `lifetime` counts from
    /// sign in; `None` means forever. An expired session, or one the backend refuses, is erased.
    pub fn new(mut inner: B, store: Credentials, lifetime: Option<Duration>) -> Self {
        let store = SessionStore::new(store);
        if let Some(stored) = store.load()
            && !live_token(&stored, lifetime, unix_now()).is_some_and(|t| inner.resume(t))
        {
            let _ = store.jobs.send(Job::Forget);
        }
        Self { inner, store }
    }
}

impl<B: ResumableBackend> Backend for RememberingBackend<B> {
    fn sign_in(&mut self, email: &str, password: &str) -> Result<User, BackendError> {
        let user = self.inner.sign_in(email, password)?;
        if let Some(token) = self.inner.token() {
            let account = user.email.clone();
            let value = encode(unix_now(), &token);
            let _ = self.store.jobs.send(Job::Save { account, value });
        }
        Ok(user)
    }

    fn profile(&self) -> Result<User, BackendError> {
        self.inner.profile()
    }

    fn update_profile(&mut self, name: &str, email: &str) -> Result<User, BackendError> {
        self.inner.update_profile(name, email)
    }

    fn change_password(&mut self, old: &str, new: &str) -> Result<(), BackendError> {
        self.inner.change_password(old, new)
    }

    fn sign_out(&mut self) {
        self.inner.sign_out();
        let _ = self.store.jobs.send(Job::Forget);
    }
}

/// Opens the dashboard when the backend already has a session.
pub fn resume(mut app: App) -> App {
    if let Ok(user) = app.backend.profile() {
        app.user = Some(user);
        app.go(Screen::Dashboard);
    }
    app
}

#[cfg(test)]
mod tests {
    use super::*;
    use rune::prefs::Prefs;

    /// A launch of the app over `store`, which outlives it as the platform's does.
    fn launch(store: &Credentials) -> App {
        launch_with(store, crate::SESSION_LIFETIME)
    }

    fn launch_with(store: &Credentials, lifetime: Option<Duration>) -> App {
        let backend = RememberingBackend::new(MockBackend::default(), store.clone(), lifetime);
        resume(App::with(Box::new(backend), Prefs::memory()))
    }

    /// Waits until the worker of a closed app has finished: a new worker's answer is not ordered
    /// after the old one's writes.
    fn wait_for(store: &Credentials, stored: bool) {
        for _ in 0..200 {
            if store.read(SESSION_SERVICE).unwrap().is_some() == stored {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!(
            "the session was never {}",
            if stored { "saved" } else { "erased" }
        );
    }

    #[test]
    fn closing_the_app_keeps_the_session_and_signing_out_ends_it() {
        let store = Credentials::memory();
        let mut app = launch(&store);
        assert_eq!(app.screen, Screen::SignIn, "nothing stored yet");
        app.sign_in_sample();
        wait_for(&store, true);
        drop(app);

        let mut app = launch(&store);
        assert_eq!(app.screen, Screen::Dashboard);
        assert_eq!(app.user.as_ref().unwrap().email, "admin@example.com");
        app.sign_out();
        wait_for(&store, false);
        drop(app);

        assert_eq!(launch(&store).screen, Screen::SignIn);
    }

    #[test]
    fn a_rejected_sign_in_stores_nothing_and_the_password_is_never_stored() {
        let store = Credentials::memory();
        let mut app = launch(&store);
        app.email.replace_text("admin@example.com");
        app.password.replace_str("nope");
        app.sign_in();
        app.sign_in_sample();
        wait_for(&store, true);
        let saved = store.read(SESSION_SERVICE).unwrap().unwrap();
        let saved = std::str::from_utf8(saved.secret()).unwrap();
        assert_eq!(saved.split_once(' ').unwrap().1, MOCK_TOKEN);
    }

    #[test]
    fn a_refused_token_is_erased() {
        let store = Credentials::memory();
        for bad in [encode(unix_now(), "revoked"), "malformed".into()] {
            store.write(SESSION_SERVICE, "x", bad.as_bytes()).unwrap();
            assert_eq!(launch(&store).screen, Screen::SignIn);
            wait_for(&store, false);
        }
    }

    #[test]
    fn a_session_lasts_forever_unless_a_lifetime_is_set() {
        const DAY: u64 = 24 * 60 * 60;
        let store = Credentials::memory();
        let save = |age: u64| {
            let value = encode(unix_now() - age, MOCK_TOKEN);
            store.write(SESSION_SERVICE, "x", value.as_bytes()).unwrap();
        };
        let week = Some(Duration::from_secs(7 * DAY));

        save(50 * 365 * DAY);
        assert_eq!(launch(&store).screen, Screen::Dashboard, "the default");

        save(6 * DAY);
        assert_eq!(launch_with(&store, week).screen, Screen::Dashboard);
        save(8 * DAY);
        assert_eq!(launch_with(&store, week).screen, Screen::SignIn);
        wait_for(&store, false);

        let ahead = encode(1_000, MOCK_TOKEN);
        assert_eq!(
            live_token(&ahead, week, 500),
            Some(MOCK_TOKEN),
            "clock set back"
        );
    }
}
