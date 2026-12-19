//! Component gallery: every Workbench component and tone on one page, for design review.

use arc_workbench_rune::components::{
    actions, alert, badge, body, button, button_state, data_table, empty_state, error_code,
    eyebrow, field, filter_bar, flow, h2, lede, margins, page_head, panel, panel_body, panel_head,
    setting_row, status_dot, text_link, text_links, toast,
};
use arc_workbench_rune::data::{FieldKind, FieldSpec};
use arc_workbench_rune::tokens::gap;
use arc_workbench_rune::{Tone, Ui, Variant};
use rune::{El, row};

use crate::model::App;

pub fn view(s: &App, ui: &Ui) -> Vec<El> {
    let noop = |_: &mut App| {};
    let section = |key: &str, title: &str, children: Vec<El>| {
        panel(
            ui,
            key.to_string(),
            Some(panel_head(ui, title, None)),
            panel_body(ui, children),
        )
    };
    let mut page = vec![
        page_head(
            ui,
            "page-head",
            "Design system / gallery",
            "Components",
            Some(badge(ui, "badge-slice", "Slice 1", Tone::Neutral)),
        ),
        section(
            "gallery-type",
            "Type",
            vec![
                eyebrow(ui, "Eyebrow / mono uppercase"),
                h2(ui, "Heading two"),
                lede(
                    ui,
                    "Lede paragraph: muted, generous line height, about forty characters wide.",
                ),
                body(ui, "Body copy in Inter at 16 pt."),
                error_code(ui, "Error 404"),
            ],
        ),
        section(
            "gallery-buttons",
            "Buttons",
            vec![actions(vec![
                button(ui, "g-default", "Default", Variant::Default, noop),
                button(ui, "g-primary", "Primary", Variant::Primary, noop),
                button_state(ui, "g-disabled", "Disabled", Variant::Default, true, noop),
            ])],
        ),
        section(
            "gallery-badges",
            "Badges and status",
            vec![
                row()
                    .flex_wrap()
                    .items_center()
                    .gap(gap::ACTIONS)
                    .children(
                        Tone::ALL
                            .iter()
                            .map(|t| badge(ui, format!("badge-{}", t.name()), t.name(), *t)),
                    )
                    .child(status_dot(ui, "ONLINE")),
            ],
        ),
        section(
            "gallery-alerts",
            "Alerts",
            // Stacked alerts collapse their 1rem margins to one 16 pt gap, as on the web.
            flow(
                [
                    (Tone::Success, "Profile saved."),
                    (Tone::Error, "Invalid credentials"),
                    (Tone::Warning, "Telemetry is not configured."),
                    (Tone::Neutral, "A neutral notice."),
                ]
                .into_iter()
                .map(|(tone, msg)| {
                    (
                        alert(ui, format!("alert-{}", tone.name()), tone, msg),
                        margins::ALERT,
                    )
                })
                .collect(),
            ),
        ),
        section(
            "gallery-fields",
            "Fields",
            flow(vec![
                (
                    field(
                        ui,
                        FieldSpec::new("g-field", "Text", &s.gallery_text, FieldKind::Text)
                            .placeholder("Type here"),
                        |s: &mut App| &mut s.gallery_text,
                    ),
                    margins::FIELD,
                ),
                (
                    field(
                        ui,
                        FieldSpec::new("g-invalid", "Invalid", &s.gallery_invalid, FieldKind::Text)
                            .error(Some("Name must be 3 to 45 characters.")),
                        |s: &mut App| &mut s.gallery_invalid,
                    ),
                    margins::FIELD,
                ),
                (
                    field(
                        ui,
                        FieldSpec::new(
                            "g-disabled-field",
                            "Disabled",
                            &s.gallery_disabled,
                            FieldKind::Text,
                        )
                        .disabled(true)
                        .help("Disabled inputs use the canvas fill."),
                        |s: &mut App| &mut s.gallery_disabled,
                    ),
                    margins::FIELD,
                ),
                (
                    text_links(
                        ui,
                        vec![
                            text_link(ui, "g-link-a", "Forgot password", noop),
                            text_link(ui, "g-link-b", "Back to site", noop),
                        ],
                    ),
                    margins::TEXT_LINKS,
                ),
            ]),
        ),
        filter_bar(
            ui,
            "Search",
            &s.filter,
            |s: &mut App| &mut s.filter,
            noop,
            |s: &mut App| s.filter.replace_text(""),
        ),
        panel(
            ui,
            "gallery-settings",
            Some(panel_head(ui, "Setting rows", None)),
            rune::col()
                .w_full()
                .child(setting_row(
                    ui,
                    "Rail",
                    "Remember the collapsed rail between launches.",
                    badge(ui, "badge-rail", "On", Tone::Success),
                    false,
                ))
                .child(setting_row(
                    ui,
                    "Telemetry",
                    "No adapter configured.",
                    badge(ui, "badge-telemetry", "Off", Tone::Warning),
                    true,
                )),
        ),
        panel(
            ui,
            "gallery-table",
            Some(panel_head(ui, "Data table", None)),
            data_table(
                ui,
                "data-table",
                &["Event", "Aggregate", "Version"],
                &[
                    vec!["UserRegistered".into(), "user/1".into(), "1".into()],
                    vec!["ProfileUpdated".into(), "user/1".into(), "2".into()],
                ],
                empty_state(
                    ui,
                    "table-empty",
                    "00",
                    "No events",
                    "Nothing recorded yet.",
                ),
            ),
        ),
        panel(
            ui,
            "gallery-empty",
            Some(panel_head(ui, "Empty state", None)),
            empty_state(
                ui,
                "empty",
                "00",
                "No telemetry source",
                "Arc never fabricates operational metrics.",
            ),
        ),
    ];
    if s.gallery_toast {
        page.push(toast(
            ui,
            "toast",
            Tone::Success,
            "Toast: saved.",
            |s: &mut App| s.gallery_toast = false,
        ));
    }
    page
}
