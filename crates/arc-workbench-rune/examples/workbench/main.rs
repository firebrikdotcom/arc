//! Sample app: Arc's admin Workbench as a native Rune desktop app, built on
//! `arc_workbench_rune`. It is a consumer of the library, not part of it.
//!
//! The same screens as the web admin (`crates/arc-app/src/resources/views/`) drawn with the
//! `arc_workbench_rune` design system: sign in, dashboard, profile and settings inside the
//! rail / topbar / workspace frame, plus a component gallery. Data comes from
//! [`backend::MockBackend`] until the HTTP backend lands.
//!
//! Run it with `cargo run --offline --example workbench`; `--snap out.png --scene dashboard
//! --settle` renders a scene headless. `flows.rs` drives it through the headless runtime.

#![forbid(unsafe_code)]

pub mod backend;
pub mod model;
pub mod screens;

use arc_workbench_rune::tokens::size;
use arc_workbench_rune::{FAMILIES, FONTS, Ui};
use rune::{AppSpec, Cx, El, col};

#[cfg(test)]
mod flows;

use model::{App, Screen};

/// Element keys tests and scripts can click or find.
mod keys {
    pub const SIGNIN_EMAIL: &str = "signin-email";
    pub const SIGNIN_PASSWORD: &str = "signin-password";
    pub const SIGNIN_SUBMIT: &str = "signin-submit";
    pub const SIGNIN_ERROR: &str = "signin-error";
    pub const SIGNIN_LEDE: &str = "signin-lede";
    pub const NAV_DASHBOARD: &str = "nav-dashboard";
    pub const NAV_PROFILE: &str = "nav-profile";
    pub const NAV_SETTINGS: &str = "nav-settings";
    // Keys the layout sets inside the library; only the flow tests look them up.
    #[cfg(test)]
    pub const RAIL: &str = "rail";
    #[cfg(test)]
    pub const RAIL_TOGGLE: &str = "rail-toggle";
    pub const SIGN_OUT: &str = "sign-out";
    pub const USER_NAME: &str = "topbar-user";
    pub const CRUMB_HOME: &str = "crumb-home";
    pub const PROFILE_NAME: &str = "profile-name";
    pub const PROFILE_EMAIL: &str = "profile-email";
    pub const PROFILE_SAVE: &str = "profile-save";
    pub const PROFILE_NOTICE: &str = "profile-notice";
    pub const PASSWORD_OLD: &str = "password-old";
    pub const PASSWORD_NEW: &str = "password-new";
    pub const PASSWORD_CHANGE: &str = "password-change";
    pub const PASSWORD_NOTICE: &str = "password-notice";
}

/// The window: scenes for headless snapshots and the bundled fonts.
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
        min_size: Some((400.0, 480.0)),
        ..AppSpec::new("Arc Workbench", (1280.0, 800.0), App::new, view)
    }
}

/// The whole window.
pub fn view(s: &App, cx: &mut Cx<App>) -> El {
    let ui = Ui::new(cx);
    // `:focus-visible { outline: 3px solid var(--primary); outline-offset: 3px }`.
    cx.focus_ring(size::FOCUS_RING, size::FOCUS_OFFSET, ui.p.primary);
    let page = match s.screen {
        Screen::SignIn => screens::signin::view(s, &ui),
        Screen::Dashboard => screens::shell(s, &ui, screens::dashboard::view(&ui)),
        Screen::Profile => screens::shell(s, &ui, screens::profile::view(s, &ui)),
        Screen::Settings => screens::shell(s, &ui, screens::settings::view(&ui)),
        Screen::Gallery => screens::shell(s, &ui, screens::gallery::view(s, &ui)),
    };
    col()
        .key("root")
        .w_full()
        .h_full()
        .fill(ui.p.canvas)
        .child(page)
}

fn main() {
    rune::run(spec());
}
