//! The two page shells inside the safe area.
//!
//! Both fill the whole screen with the Workbench canvas, so the status bar band and the home
//! indicator area are light on every screen, and the app asks for dark bar icons once (on Android
//! with a light `ColorScheme`, or dark mode would put white icons on the canvas). Content sits inside the safe area and
//! above the soft keyboard; the scroll viewport (keyed [`SCROLL_KEY`]) ends where the keyboard or
//! the home indicator begins.

use arc_desktop_rune::layout::{focused_body, stacked_body, workbench_shell};
use arc_desktop_rune::tokens::{pad, stroke};
use rune::{El, KeyboardDismissMode, ScrollSpec, col};

use crate::ui::MobileUi;

/// Key of the full-screen root of both shells.
pub const SHELL_KEY: &str = "mobile-shell";
/// Key of the scroll viewport inside the safe area (compact and narrow layouts, and sign in).
pub const SCROLL_KEY: &str = "mobile-scroll";

/// The canvas-filled root, padded by the safe area and the keyboard.
fn safe_root(m: &MobileUi) -> El {
    let i = m.insets;
    col()
        .key(SHELL_KEY)
        .w_full()
        .h_full()
        .fill(m.ui.p.canvas)
        .pt(i.top)
        .pr(i.right)
        .pb(i.bottom_with_keyboard())
        .pl(i.left)
}

/// A scroll viewport that takes the rest of the safe area. When the keyboard opens, Rune
/// scrolls the focused field's caret into view; the scroll margin (a field's padding and
/// border) keeps the whole field above the keyboard, not only its text line.
///
/// A drag scrolls and leaves the keyboard open, so content under it can be reached; dragging
/// down across the keyboard's top edge pulls it away. Not `KeyboardDismissMode::OnDrag`: that
/// closes the keyboard on every drag, which makes a form that fits the screen unscrollable.
fn safe_scroll() -> El {
    col()
        .key(SCROLL_KEY)
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .scroll(ScrollSpec::default())
        .scroll_margin(pad::FIELD_INPUT + stroke::BORDER)
        .keyboard_dismiss_mode(KeyboardDismissMode::Interactive)
}

/// The signed-in frame. Phones (compact and narrow) stack the rail above the topbar and the
/// workspace in one scrolling column. Tablets (over 850 pt usable) get the desktop workbench with
/// the collapsible rail, inset by the safe area.
pub fn mobile_workbench(m: &MobileUi, rail: El, topbar: El, workspace: El) -> El {
    let ui = &m.ui;
    let root = safe_root(m);
    if ui.bp.is_wide() {
        root.child(
            col()
                .w_full()
                .grow(1.0)
                .min_h(0.0)
                .child(workbench_shell(ui, rail, topbar, workspace)),
        )
    } else {
        root.child(safe_scroll().child(stacked_body(rail, topbar, workspace)))
    }
}

/// The sign-in frame: the focused panel in a scroll viewport.
pub fn mobile_focused(m: &MobileUi, brand: El, panel_children: Vec<El>, build_mark: El) -> El {
    safe_root(m).child(safe_scroll().child(focused_body(&m.ui, brand, panel_children, build_mark)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arc_desktop_rune::components::{brand, build_mark, button, mono};
    use arc_desktop_rune::layout::{topbar, workspace};
    use arc_desktop_rune::{Ui, Variant};
    use rune::{Env, Runtime, text};

    const PHONE: (f32, f32) = (390.0, 844.0);
    const SAFE: [f32; 4] = [59.0, 0.0, 34.0, 0.0];

    fn signed_in(_: &(), cx: &mut rune::Cx<()>) -> El {
        let m = MobileUi::frame(cx);
        let ui: &Ui = &m.ui;
        let rail = col().key("rail").h(200.0).w_full();
        let top = topbar(
            ui,
            None,
            vec![
                mono(ui, "Operator"),
                button(
                    ui,
                    "sign-out",
                    "Sign out",
                    Variant::Default,
                    |_: &mut ()| {},
                ),
            ],
        );
        let ws = workspace(ui, vec![col().key("tall").h(2000.0).w_full()]);
        mobile_workbench(&m, rail, top, ws)
    }

    fn sign_in(_: &(), cx: &mut rune::Cx<()>) -> El {
        let m = MobileUi::frame(cx);
        mobile_focused(
            &m,
            brand(&m.ui, "brand", "Arc", false, false),
            vec![text("Panel")],
            build_mark(&m.ui, "build"),
        )
    }

    fn rt(view: fn(&(), &mut rune::Cx<()>) -> El, keyboard: f32) -> Runtime<()> {
        let mut rt = Runtime::new((), view, PHONE, Env::new(false, 1.0)).strict_keys(true);
        rt.set_safe_area(SAFE);
        rt.set_keyboard_inset(keyboard);
        rt.frame(0.0);
        rt.settle_all();
        rt.frame(1.0 / 60.0);
        rt
    }

    fn rect(rt: &Runtime<()>, key: &str) -> [f32; 4] {
        rt.presented(key)
            .unwrap_or_else(|| panic!("{key:?} not presented"))
            .0
    }

    fn near(actual: f32, expected: f32, what: &str) {
        assert!(
            (actual - expected).abs() <= 0.5,
            "{what}: expected {expected}, got {actual}"
        );
    }

    #[test]
    fn the_scroll_viewport_fills_the_safe_area() {
        for view in [signed_in as fn(&(), &mut rune::Cx<()>) -> El, sign_in] {
            let rt = rt(view, 0.0);
            let shell = rect(&rt, SHELL_KEY);
            near(shell[3], PHONE.1, "the root fills the screen");
            let s = rect(&rt, SCROLL_KEY);
            near(s[1], SAFE[0], "viewport top");
            near(s[1] + s[3], PHONE.1 - SAFE[2], "viewport bottom");
            assert!(rt.duplicate_keys().is_empty());
        }
    }

    #[test]
    fn the_keyboard_shrinks_the_viewport() {
        for view in [signed_in as fn(&(), &mut rune::Cx<()>) -> El, sign_in] {
            let rt = rt(view, 336.0);
            let s = rect(&rt, SCROLL_KEY);
            near(
                s[1] + s[3],
                PHONE.1 - 336.0,
                "viewport bottom above the keyboard",
            );
        }
    }

    #[test]
    fn tablets_get_the_wide_workbench() {
        let mut rt = Runtime::new((), signed_in, (1024.0, 1366.0), Env::new(false, 1.0));
        rt.set_safe_area([24.0, 0.0, 20.0, 0.0]);
        rt.frame(0.0);
        assert!(
            rt.find(SCROLL_KEY).is_none(),
            "the wide workspace scrolls itself"
        );
        assert!(rt.find("workspace-scroll").is_some());
        let top = rect(&rt, "topbar");
        near(top[1], 24.0, "topbar below the status bar");
    }

    #[test]
    fn side_insets_pad_the_content() {
        let mut rt = Runtime::new((), signed_in, (844.0, 390.0), Env::new(false, 1.0));
        rt.set_safe_area([0.0, 47.0, 21.0, 47.0]);
        rt.frame(0.0);
        let s = rect(&rt, SCROLL_KEY);
        near(s[0], 47.0, "viewport left");
        near(s[2], 750.0, "viewport width");
    }
}
