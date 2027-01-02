//! The Workbench frame: rail, topbar, workspace and the two page shells.
//!
//! Wide windows (over 850 pt) put the dark rail beside the content and let it collapse to
//! 72 pt (`workbench.js`); compact windows stack the rail above the topbar in one scrolling
//! column with a two-column navigation grid, as the stylesheet's `max-width: 850px` rule does.

use rune::{Current, El, GridTrack, ScrollSpec, col, el, row, text};

use crate::components::press;
use crate::data::RailItem;
use crate::tokens::{
    Breakpoint, focused_panel_pad, focused_shell_pad, gap, pad, shadow, size, stroke, type_,
    workspace_pad,
};
use crate::ui::{Ui, upper};

/// `.rail`: the dark navigation column with the brand and one link per item.
pub fn rail<S: 'static, R: Clone + PartialEq + 'static>(
    ui: &Ui,
    brand: El,
    items: &[RailItem<R>],
    current: &R,
    collapsed: bool,
    go: impl Fn(&mut S, R) + Clone + 'static,
) -> El {
    let p = ui.p;
    let wide = ui.bp.is_wide();
    let collapsed = collapsed && wide;
    let links = items.iter().map(|item| {
        let active = &item.route == current;
        let color = if active { p.primary } else { p.panel };
        let glyph = el()
            .size(size::RAIL_GLYPH, size::RAIL_GLYPH)
            .border(stroke::HAIR, color)
            .group_border(p.primary)
            .center()
            .child(upper(item.glyph.clone(), type_::GLYPH, color).group_color(p.primary))
            .a11y_hidden();
        let route = item.route.clone();
        let go = go.clone();
        let mut link = row()
            .key(item.key.clone())
            .role("link")
            .label(item.label.clone())
            .focusable(true)
            .items_center()
            .gap(gap::RAIL_LINK)
            .padding(pad::RAIL_LINK + stroke::HAIR)
            .min_h(ui.min_target)
            .border(stroke::HAIR, if active { p.primary } else { p.ink })
            .hover_border(p.primary)
            .hover_group()
            .on_press(move |s: &mut S| go(s, route.clone()))
            .child(glyph);
        if active {
            link = link.current(Current::Page);
        }
        if collapsed {
            link.justify_center()
                .px(pad::RAIL_LINK_COLLAPSED_X + stroke::HAIR)
                .min_w(ui.min_target)
                .help(item.label.clone())
        } else {
            link.child(
                upper(item.label.clone(), type_::RAIL_LINK, color)
                    .group_color(p.primary)
                    .truncate()
                    .a11y_hidden(),
            )
        }
    });
    let nav = if wide {
        col().gap(gap::RAIL_NAV).children(links)
    } else {
        let tracks = [GridTrack::new(0.0, 1.0); size::RAIL_NAV_COLS_COMPACT];
        el().grid_columns(&tracks)
            .gap(gap::RAIL_NAV)
            .children(links)
    };
    let nav = nav
        .key("rail-nav")
        .role("navigation")
        .label("Application")
        .w_full();
    let rail_pad = pad::RAIL;
    let mut r = col().key("rail").fill(p.ink).child(brand).child(nav);
    if wide {
        let px = if collapsed {
            pad::RAIL_COLLAPSED_X
        } else {
            rail_pad
        };
        r = r
            .w(if collapsed {
                collapsed_rail_w(ui)
            } else {
                size::RAIL_W
            })
            .h_full()
            .pt(rail_pad)
            .pb(rail_pad)
            .pl(px)
            .pr(px + stroke::BORDER)
            .border_sides([0.0, stroke::BORDER, 0.0, 0.0], p.border)
            .clip_rounded(0.0);
    } else {
        r = r
            .w_full()
            .padding(rail_pad)
            .pb(rail_pad + stroke::BORDER)
            .border_sides([0.0, 0.0, stroke::BORDER, 0.0], p.border);
    }
    r
}

/// The collapsed rail's width: 72 pt, or wider when [`Ui::min_target`] plus the rail's padding
/// and border would not fit (touch screens). Always 72 pt on desktop.
pub fn collapsed_rail_w(ui: &Ui) -> f32 {
    size::RAIL_COLLAPSED_W.max(ui.min_target + 2.0 * pad::RAIL_COLLAPSED_X + stroke::BORDER)
}

/// `.rail-toggle`: the 36 pt collapse button, or [`Ui::min_target`] if that is larger (wide
/// windows only; `None` otherwise).
pub fn rail_toggle<S: 'static>(
    ui: &Ui,
    collapsed: bool,
    on_toggle: impl Fn(&mut S) + 'static,
) -> Option<El> {
    if !ui.bp.is_wide() {
        return None;
    }
    let p = ui.p;
    Some(press(
        el().key("rail-toggle")
            .role("button")
            .label(if collapsed {
                "Expand navigation"
            } else {
                "Collapse navigation"
            })
            .expanded(!collapsed)
            .focusable(true)
            .size(
                size::RAIL_TOGGLE.max(ui.min_target),
                size::RAIL_TOGGLE.max(ui.min_target),
            )
            .fill(p.raised)
            .hover(p.white)
            .border(stroke::BORDER, p.border)
            .center()
            .child(
                text(if collapsed { "\u{00BB}" } else { "\u{00AB}" })
                    .font(type_::TOGGLE)
                    .color(p.ink)
                    .a11y_hidden(),
            ),
        on_toggle,
    ))
}

/// `.topbar`: 56 pt bar with the rail toggle at the left and `trailing` at the right.
pub fn topbar(ui: &Ui, toggle: Option<El>, trailing: Vec<El>) -> El {
    let mut r = row()
        .key("topbar")
        .role("banner")
        .w_full()
        .h(size::TOPBAR_H)
        .px(pad::TOPBAR_X)
        .pb(stroke::BORDER)
        .items_center()
        .gap(gap::TOPBAR)
        .fill(ui.p.panel)
        .border_sides([0.0, 0.0, stroke::BORDER, 0.0], ui.p.border);
    if let Some(t) = toggle {
        r = r.child(t);
    }
    r.child(el().grow(1.0)).children(trailing)
}

/// `.workspace`: the canvas content area with fluid padding. On wide windows it scrolls on its
/// own; compact windows scroll the whole stacked shell instead.
pub fn workspace(ui: &Ui, children: Vec<El>) -> El {
    let inner = col()
        .key("workspace")
        .role("main")
        .w_full()
        .padding(workspace_pad(ui.width))
        .children(children);
    if ui.bp.is_wide() {
        col()
            .key("workspace-scroll")
            .grow(1.0)
            .min_h(0.0)
            .w_full()
            .fill(ui.p.canvas)
            .scroll(ScrollSpec::default())
            .child(inner)
    } else {
        inner.fill(ui.p.canvas)
    }
}

/// The compact (850 pt and below) workbench column: the rail stacked above the topbar and the
/// workspace, without a scroll viewport. [`workbench_shell`] scrolls it; a mobile shell can
/// wrap it in its own scroll with safe-area padding.
pub fn stacked_body(rail: El, topbar: El, workspace: El) -> El {
    col().w_full().child(rail).child(topbar).child(workspace)
}

/// `.workbench`: the whole signed-in frame.
pub fn workbench_shell(ui: &Ui, rail: El, topbar: El, workspace: El) -> El {
    let root = col().key("workbench").w_full().h_full().fill(ui.p.canvas);
    if ui.bp.is_wide() {
        root.child(
            row().w_full().h_full().child(rail).child(
                col()
                    .grow(1.0)
                    .shrink()
                    .min_w(0.0)
                    .h_full()
                    .min_h(0.0)
                    .child(topbar)
                    .child(workspace),
            ),
        )
    } else {
        root.child(
            col()
                .key("workbench-scroll")
                .w_full()
                .grow(1.0)
                .min_h(0.0)
                .scroll(ScrollSpec::default())
                .child(stacked_body(rail, topbar, workspace)),
        )
    }
}

/// The `.focused-panel` hard shadow offset: 5 pt, or 3 pt at `max-width: 520px`.
pub fn focused_shadow(bp: Breakpoint) -> f32 {
    if bp == Breakpoint::Narrow {
        shadow::HARD_NARROW
    } else {
        shadow::HARD
    }
}

/// `.focused-shell` + `.focused-panel`: a centred column (at most 608 pt) with the brand, a
/// bordered panel with the hard 5 pt shadow (3 pt when narrow) and a build mark below.
pub fn focused_shell(ui: &Ui, brand: El, panel_children: Vec<El>, build_mark: El) -> El {
    col()
        .key("focused-scroll")
        .w_full()
        .h_full()
        .fill(ui.p.canvas)
        .scroll(ScrollSpec::default())
        .child(focused_body(ui, brand, panel_children, build_mark))
}

/// The content of [`focused_shell`] without its full-window scroll viewport, for a shell that
/// scrolls it itself (for example inside a phone's safe area).
pub fn focused_body(ui: &Ui, brand: El, panel_children: Vec<El>, build_mark: El) -> El {
    let p = ui.p;
    let width = size::FOCUSED_MAX_W.min((ui.width - size::FOCUSED_GUTTER).max(0.0));
    let offset = focused_shadow(ui.bp);
    let panel = col()
        .key("focused-panel")
        .w_full()
        .padding(focused_panel_pad(ui.width) + stroke::BORDER)
        .fill(p.panel)
        .border(stroke::BORDER, p.border)
        .box_shadow(ui.hard_shadow(offset))
        .children(panel_children);
    let pad = focused_shell_pad(ui.height);
    row().w_full().justify_center().child(
        col()
            .key("focused-shell")
            .role("main")
            .w(width)
            .pt(pad)
            // Leave room for the hard shadow inside the scroll viewport's clip.
            .pb(pad + shadow::HARD)
            .items_start()
            .child(brand)
            .child(panel)
            .child(build_mark),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rune::{Env, Runtime, text};

    /// Below the 32 pt gutter the panel width used to go negative; it now clamps to zero.
    #[test]
    fn focused_shell_survives_a_window_narrower_than_its_gutter() {
        let mut rt = Runtime::new(
            (),
            |_: &(), cx| {
                let ui = Ui::frame(cx);
                focused_shell(&ui, text("Arc"), vec![text("Panel")], text("build"))
            },
            (10.0, 10.0),
            Env::default(),
        )
        .strict_keys(true);
        rt.frame(0.0);
        assert!(rt.duplicate_keys().is_empty());
    }

    #[test]
    fn the_collapsed_rail_is_72_on_desktop_and_fits_a_touch_target() {
        let desktop = Ui::sized(1280.0, 800.0);
        assert_eq!(collapsed_rail_w(&desktop), size::RAIL_COLLAPSED_W);
        let touch = desktop.with_min_target(48.0);
        let inner = collapsed_rail_w(&touch) - 2.0 * pad::RAIL_COLLAPSED_X - stroke::BORDER;
        assert!(inner >= 48.0, "collapsed rail content {inner} < 48");
    }

    #[test]
    fn narrow_focused_panel_uses_the_small_shadow() {
        assert_eq!(focused_shadow(Breakpoint::of(480.0)), 3.0);
        assert_eq!(focused_shadow(Breakpoint::of(800.0)), 5.0);
        assert_eq!(focused_shadow(Breakpoint::of(1280.0)), 5.0);
    }
}
