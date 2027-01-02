//! Sample app: Arc's admin Workbench as a native Rune desktop app, built on
//! `arc_desktop_rune`. It is a consumer of the library, not part of it.
//!
//! The same screens as the web admin (`crates/arc-app/src/resources/views/`) drawn with the
//! `arc_desktop_rune` design system: sign in, dashboard, profile and settings inside the
//! rail / topbar / workspace frame, plus a component gallery. Data comes from
//! [`backend::MockBackend`] until the HTTP backend lands.
//!
//! Run it with `cargo run --offline --example workbench`; `--snap out.png --scene dashboard
//! --settle` renders a scene headless. `flows.rs` drives it through the headless runtime.

#![forbid(unsafe_code)]

pub mod backend;
mod keys;
pub mod model;
pub mod screens;

use arc_desktop_rune::{FAMILIES, FONTS, Ui};
use rune::{AppSpec, Cx, El, col};

#[cfg(test)]
mod flows;

use model::{App, Screen};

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
    let ui = Ui::frame(cx);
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
