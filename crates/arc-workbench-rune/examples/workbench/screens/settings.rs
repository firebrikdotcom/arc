//! Settings (`admin/pages/settings.html`): an empty state until the app adds settings.

use arc_workbench_rune::Ui;
use arc_workbench_rune::components::{breadcrumbs, empty_state, page_head, panel};
use rune::El;

use crate::model::App;

pub fn view(ui: &Ui) -> Vec<El> {
    vec![
        breadcrumbs(
            ui,
            &super::crumbs("settings", "Settings"),
            |s: &mut App, screen| s.go(screen),
        ),
        page_head(
            ui,
            "page-head",
            "Application / configuration",
            "Settings",
            None,
        ),
        panel(
            ui,
            "settings-panel",
            None,
            empty_state(
                ui,
                "empty",
                "00",
                "No settings yet",
                "Add your application's settings to this page.",
            ),
        ),
    ]
}
