//! The mobile shell and sign in; the other pages are the desktop sample's files.

#[path = "../../../../arc-desktop-rune/examples/workbench/screens/dashboard.rs"]
pub mod dashboard;
#[path = "../../../../arc-desktop-rune/examples/workbench/screens/gallery.rs"]
pub mod gallery;
#[path = "../../../../arc-desktop-rune/examples/workbench/screens/profile.rs"]
pub mod profile;
#[path = "../../../../arc-desktop-rune/examples/workbench/screens/settings.rs"]
pub mod settings;
pub mod signin;

use arc_mobile_rune::components::{brand, button, mono};
use arc_mobile_rune::data::{Crumb, RailItem};
use arc_mobile_rune::layout::{rail, rail_toggle, topbar, workspace};
use arc_mobile_rune::shell::mobile_workbench;
use arc_mobile_rune::{MobileUi, Variant};
use rune::El;

use crate::keys;
use crate::model::{App, Screen};

/// The rail items (D Dashboard, P Profile, S Settings).
pub fn rail_items() -> Vec<RailItem<Screen>> {
    vec![
        RailItem::new(keys::NAV_DASHBOARD, "Dashboard", Screen::Dashboard),
        RailItem::new(keys::NAV_PROFILE, "Profile", Screen::Profile),
        RailItem::new(keys::NAV_SETTINGS, "Settings", Screen::Settings),
    ]
}

/// `Home / <page>` for a nested page; Home opens the dashboard.
pub fn crumbs(page_key: &str, page: &str) -> Vec<Crumb<Screen>> {
    vec![
        Crumb::link(keys::CRUMB_HOME, "Home", Screen::Dashboard),
        Crumb::current(format!("crumb-{page_key}"), page),
    ]
}

/// The signed-in frame: the rail (stacked above the topbar on phones), the topbar (operator
/// name, Sign out; the rail toggle on tablets) and the workspace, inside the safe area.
pub fn shell(s: &App, m: &MobileUi, content: Vec<El>) -> El {
    let ui = &m.ui;
    let collapsed = s.rail_collapsed;
    let name = s.user.as_ref().map(|u| u.name.as_str()).unwrap_or("");
    let rail = rail(
        ui,
        brand(ui, "brand", "Arc", true, collapsed && ui.bp.is_wide()),
        &rail_items(),
        &s.screen,
        collapsed,
        |s: &mut App, screen| s.go(screen),
    );
    let toggle = rail_toggle(ui, collapsed, |s: &mut App| s.toggle_rail());
    let topbar = topbar(
        ui,
        toggle,
        vec![
            mono(ui, name).key(keys::USER_NAME).truncate().shrink(),
            button(
                ui,
                keys::SIGN_OUT,
                "Sign out",
                Variant::Default,
                |s: &mut App| s.sign_out(),
            ),
        ],
    );
    mobile_workbench(m, rail, topbar, workspace(ui, content))
}
