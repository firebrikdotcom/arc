//! Sign in (`crates/arc-app/src/resources/views/signin.html`) inside the safe area. The virtual
//! keyboard shows Next on the email field and Go on the password field.

use arc_mobile_rune::components::{
    alert, brand, build_mark, button, eyebrow, field_submit, flow, h1, lede, margins,
    password_field_submit,
};
use arc_mobile_rune::data::{FieldKind, FieldSpec, PasswordKind};
use arc_mobile_rune::shell::mobile_focused;
use arc_mobile_rune::{MobileUi, Tone, Variant};
use rune::{El, EnterKeyHint};

use crate::keys;
use crate::model::App;

pub fn view(s: &App, m: &MobileUi) -> El {
    let ui = &m.ui;
    // Blocks with their CSS margins; `flow` collapses adjacent ones as the web form does.
    let mut panel = vec![
        (eyebrow(ui, "Authorized operators"), margins::EYEBROW),
        (h1(ui, "Sign in"), margins::h1(ui.width)),
        (
            lede(ui, "Enter your credentials to open the workbench.").key(keys::SIGNIN_LEDE),
            margins::LEDE,
        ),
    ];
    if let Some(err) = &s.signin_error {
        panel.push((
            alert(ui, keys::SIGNIN_ERROR, Tone::Error, err),
            margins::ALERT,
        ));
    }
    panel.push((
        field_submit(
            ui,
            FieldSpec::new(
                keys::SIGNIN_EMAIL,
                "Email address",
                &s.email,
                FieldKind::Email,
            )
            .enter_key(EnterKeyHint::Next),
            |s: &mut App| &mut s.email,
            // Next (or Return) moves on to the password.
            |_: &mut App, tx| tx.focus(keys::SIGNIN_PASSWORD, false),
        ),
        margins::FIELD,
    ));
    panel.push((
        password_field_submit(
            ui,
            FieldSpec::password(
                keys::SIGNIN_PASSWORD,
                "Password",
                &s.password,
                PasswordKind::Current,
            )
            .enter_key(EnterKeyHint::Go),
            |s: &mut App| &mut s.password,
            |s: &mut App, _| s.sign_in(),
        ),
        margins::FIELD,
    ));
    panel.push((
        button(
            ui,
            keys::SIGNIN_SUBMIT,
            "Sign in",
            Variant::Primary,
            |s: &mut App| s.sign_in(),
        )
        .w_full(),
        margins::NONE,
    ));
    mobile_focused(
        m,
        brand(ui, "brand", "Arc", false, false),
        flow(panel),
        build_mark(ui, "ARC / INSTRUMENT PANEL"),
    )
}
