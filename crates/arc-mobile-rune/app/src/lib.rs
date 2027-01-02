//! Sample app: Arc's admin Workbench on Android and iOS, built on `arc_mobile_rune`. It is a
//! consumer of the library, not part of it.
//!
//! The state, validation, mock backend, element keys and the dashboard, profile, settings and
//! gallery pages are the desktop sample's own files (`crates/arc-desktop-rune/examples/workbench`),
//! included with `#[path]`. This crate owns the mobile shell, sign in, the root view and its
//! phone-size tests.
//!
//! - Android: `rune android build` packages this `cdylib` (`rune::android_main!` below) with
//!   `AndroidManifest.xml`.
//! - iOS: Rune's `scripts/ios-app` bundles the `arc-mobile-workbench` binary;
//!   `arc_mobile_workbench_create_view` embeds the app in a UIKit or SwiftUI host.
//! - Desktop: `cargo run --offline -p arc-mobile-workbench` opens a 390 x 844 preview window;
//!   `--snap out.png --scene dashboard --settle --size 390x844` renders a scene headless.

#![deny(unsafe_code)]

#[path = "../../../arc-desktop-rune/examples/workbench/backend.rs"]
pub mod backend;
#[path = "../../../arc-desktop-rune/examples/workbench/keys.rs"]
pub mod keys;
#[path = "../../../arc-desktop-rune/examples/workbench/model.rs"]
pub mod model;
pub mod screens;
pub mod session;

#[cfg(test)]
mod flows;

use std::time::Duration;

use arc_mobile_rune::back::back_to;
use arc_mobile_rune::{FAMILIES, FONTS, MobileUi};
use rune::credentials::Credentials;
use rune::prefs::Prefs;
use rune::{AppSpec, ColorScheme, Cx, El, KeyEvent, StatusBarStyle, SystemChrome, Tx, col};

use backend::MockBackend;
use model::{App, Screen};
use session::RememberingBackend;

/// The preferences namespace (Android files dir, iOS Application Support), separate from the
/// desktop sample's `com.firebrik.arc.desktop`.
pub const PREFS_APP_ID: &str = "com.firebrik.arc.mobile";

/// How long a sign-in lasts when the app is closed and reopened, counted from sign in: `None`
/// keeps it until sign out. For 30 days, use `Some(Duration::from_secs(30 * 24 * 60 * 60))`.
pub const SESSION_LIFETIME: Option<Duration> = None;

/// The app over the mock backend. Preferences persist on the device and stay in memory in
/// headless runs (`--snap`, tests) or when `ARC_MOBILE_MEMORY_PREFS` is set. The session persists
/// on Android and iOS only ([`session`]); the desktop preview always starts signed out.
///
/// Do not use `App::new()` or `App::default()` here: those are the desktop sample's, with the
/// desktop preferences namespace.
pub fn init() -> App {
    let memory = rune::is_headless() || std::env::var_os("ARC_MOBILE_MEMORY_PREFS").is_some();
    let prefs = if memory {
        Prefs::memory()
    } else {
        Prefs::open(PREFS_APP_ID)
    };
    let on_device = cfg!(any(target_os = "android", target_os = "ios"));
    let credentials = if memory || !on_device {
        Credentials::memory()
    } else {
        Credentials::system()
    };
    let backend = RememberingBackend::new(MockBackend::default(), credentials, SESSION_LIFETIME);
    session::resume(App::with(Box::new(backend), prefs))
}

/// Pages Back leaves for the dashboard. Back on the dashboard or sign in leaves the app.
pub fn is_nested(screen: Screen) -> bool {
    matches!(screen, Screen::Profile | Screen::Settings | Screen::Gallery)
}

/// Android Back (Escape) on a nested page opens the dashboard.
fn on_key(s: &mut App, ev: &KeyEvent, _: &mut Tx) -> bool {
    let nested = is_nested(s.screen);
    back_to(ev, nested, || s.go(Screen::Dashboard))
}

/// The app: scenes for headless snapshots, the bundled fonts and the Back handler.
pub fn spec() -> AppSpec<App> {
    AppSpec::<App> {
        scenes: &[
            ("signin", |_| {}),
            ("signin-error", |s| {
                s.email.replace_text("admin@example.com");
                s.password.replace_str("wrong");
                s.sign_in();
            }),
            ("dashboard", |s| s.sign_in_sample()),
            // The collapsed rail exists on tablets only (over 850 pt usable).
            ("dashboard-collapsed", |s| {
                s.sign_in_sample();
                s.rail_collapsed = true;
            }),
            ("profile", |s| {
                s.sign_in_sample();
                s.go(Screen::Profile);
            }),
            ("profile-saved", |s| {
                s.sign_in_sample();
                s.go(Screen::Profile);
                s.save_profile();
            }),
            ("profile-invalid", |s| {
                s.sign_in_sample();
                s.go(Screen::Profile);
                s.profile_name.replace_text("Al");
                s.profile_email.replace_text("not-an-email");
                s.save_profile();
                s.old_password.replace_str("abc");
                s.new_password.clear();
                s.change_password();
            }),
            ("settings", |s| {
                s.sign_in_sample();
                s.go(Screen::Settings);
            }),
            ("gallery", |s| {
                s.sign_in_sample();
                s.go(Screen::Gallery);
            }),
        ],
        fonts: FONTS,
        families: FAMILIES,
        on_key: Some(on_key),
        ..AppSpec::new("Arc Workbench", (390.0, 844.0), init, view)
    }
}

/// The whole screen.
pub fn view(s: &App, cx: &mut Cx<App>) -> El {
    let m = MobileUi::frame(cx);
    let ui = &m.ui;
    let page = match s.screen {
        Screen::SignIn => screens::signin::view(s, &m),
        Screen::Dashboard => screens::shell(s, &m, screens::dashboard::view(ui)),
        Screen::Profile => screens::shell(s, &m, screens::profile::view(s, ui)),
        Screen::Settings => screens::shell(s, &m, screens::settings::view(ui)),
        Screen::Gallery => screens::shell(s, &m, screens::gallery::view(s, ui)),
    };
    col()
        .key("root")
        .w_full()
        .h_full()
        .fill(ui.p.canvas)
        .child(page)
}

/// The app with its system chrome: dark system-bar icons over the light canvas bands, also when
/// the device is in dark mode. iOS reads the status-bar style. Android ignores it and picks the
/// icons from the colour scheme, which is fixed to light because Workbench has no dark theme.
pub fn app() -> rune::App<App> {
    let app = rune::App::new(spec())
        .system_chrome(SystemChrome::new().status_bar_style(StatusBarStyle::Dark));
    app.handle().set_color_scheme(ColorScheme::Light);
    app
}

/// Runs the app: a window on desktop, the Activity's surface on Android, a UIKit scene on iOS.
pub fn start() {
    app().run();
}

rune::android_main!(start);

/// The iOS embedding entry point: a `UIView` for Rune's Swift `RuneHostView` (see Rune's
/// `IOS.md`, "Embedding"). Needs `staticlib` in `crate-type`.
///
/// Call it on the main thread: `rune::ios::view_app` asserts that, and a panic across this
/// `extern "C"` boundary aborts the app. It returns an owned `UIView *` (+1 retain): take it in
/// Swift with `Unmanaged<UIView>.fromOpaque(ptr).takeRetainedValue()`, or release it with
/// Rune's `rune_ios_view_destroy`.
#[cfg(target_os = "ios")]
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn arc_mobile_workbench_create_view() -> *mut std::ffi::c_void {
    rune::ios::view_app(app())
}
