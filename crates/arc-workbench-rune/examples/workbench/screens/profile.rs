//! Profile (`admin/pages/profile.html`): profile data and password forms.

use arc_workbench_rune::components::{
    actions, alert, breadcrumbs, button, field, flow, margins, page_head, panel, panel_body,
    panel_head, password_field,
};
use arc_workbench_rune::data::{FieldKind, FieldSpec, PasswordKind};
use arc_workbench_rune::{Tone, Ui, Variant};
use rune::El;

use crate::keys;
use crate::model::App;

pub fn view(s: &App, ui: &Ui) -> Vec<El> {
    vec![
        breadcrumbs(
            ui,
            &super::crumbs("profile", "Profile"),
            |s: &mut App, screen| s.go(screen),
        ),
        page_head(ui, "page-head", "Operator / identity", "Profile", None),
        profile_panel(s, ui),
        password_panel(s, ui),
    ]
}

fn profile_panel(s: &App, ui: &Ui) -> El {
    let mut body = Vec::new();
    if let Some(msg) = &s.profile_notice {
        body.push((
            alert(ui, keys::PROFILE_NOTICE, Tone::Success, msg),
            margins::ALERT,
        ));
    }
    if let Some(msg) = &s.profile_failure {
        body.push((
            alert(ui, "profile-failure", Tone::Error, msg),
            margins::ALERT,
        ));
    }
    body.push((
        field(
            ui,
            FieldSpec::new(keys::PROFILE_NAME, "Name", &s.profile_name, FieldKind::Text)
                .placeholder("Jekyll Hyde")
                .error(s.profile_errors.first.as_deref()),
            |s: &mut App| &mut s.profile_name,
        ),
        margins::FIELD,
    ));
    body.push((
        field(
            ui,
            FieldSpec::new(
                keys::PROFILE_EMAIL,
                "Email",
                &s.profile_email,
                FieldKind::Email,
            )
            .placeholder("you@example.com")
            .error(s.profile_errors.second.as_deref()),
            |s: &mut App| &mut s.profile_email,
        ),
        margins::FIELD,
    ));
    // `profile.html` wraps the button in `.actions` (2rem above it).
    let save = button(
        ui,
        keys::PROFILE_SAVE,
        "Save profile",
        Variant::Primary,
        |s: &mut App| s.save_profile(),
    );
    body.push((actions(vec![save]), margins::ACTIONS));
    panel(
        ui,
        "profile-panel",
        Some(panel_head(ui, "Profile data", None)),
        panel_body(ui, flow(body)),
    )
}

fn password_panel(s: &App, ui: &Ui) -> El {
    let mut body = Vec::new();
    if let Some(msg) = &s.password_notice {
        body.push((
            alert(ui, keys::PASSWORD_NOTICE, Tone::Success, msg),
            margins::ALERT,
        ));
    }
    if let Some(msg) = &s.password_failure {
        body.push((
            alert(ui, "password-failure", Tone::Error, msg),
            margins::ALERT,
        ));
    }
    body.push((
        password_field(
            ui,
            FieldSpec::password(
                keys::PASSWORD_OLD,
                "Old password",
                &s.old_password,
                PasswordKind::Current,
            )
            .error(s.password_errors.first.as_deref()),
            |s: &mut App| &mut s.old_password,
        ),
        margins::FIELD,
    ));
    body.push((
        password_field(
            ui,
            FieldSpec::password(
                keys::PASSWORD_NEW,
                "New password",
                &s.new_password,
                PasswordKind::New,
            )
            .error(s.password_errors.second.as_deref()),
            |s: &mut App| &mut s.new_password,
        ),
        margins::FIELD,
    ));
    let change = button(
        ui,
        keys::PASSWORD_CHANGE,
        "Change password",
        Variant::Primary,
        |s: &mut App| s.change_password(),
    );
    body.push((actions(vec![change]), margins::ACTIONS));
    panel(
        ui,
        "password-panel",
        Some(panel_head(ui, "Password", None)),
        panel_body(ui, flow(body)),
    )
}
