//! The per-frame mobile context.

use arc_desktop_rune::Ui;
use rune::Cx;

use crate::insets::Insets;
use crate::touch;

/// What a mobile view needs each frame: the Workbench [`Ui`] sized to the usable area (the
/// window minus the side and top/bottom safe-area insets) with touch-sized targets, and the
/// [`Insets`] the shells pad by.
///
/// Breakpoints and the fluid `clamp()` sizes come from the usable width, so a 390 pt phone is
/// narrow, the same phone in landscape (about 750 pt without its cutouts) is compact, and a
/// tablet over 850 pt gets the wide layout with the collapsible rail.
#[derive(Clone, Copy, Debug)]
pub struct MobileUi {
    pub ui: Ui,
    pub insets: Insets,
}

impl MobileUi {
    /// The context for this frame. Also sets the Workbench focus ring (as `Ui::frame` does), so
    /// call it once at the top of the root view on every run.
    ///
    /// The touch target is [`touch::MIN_TARGET`] on every build, not only once
    /// `Cx::touch_controls` turns true: on Android that happens at the first finger touch,
    /// and the layout would jump.
    pub fn frame<S: 'static>(cx: &mut Cx<S>) -> Self {
        let full = Ui::frame(cx);
        Self::sized(full.width, full.height, Insets::of(cx))
    }

    /// A context for an explicit window size and insets (tests, previews).
    pub fn sized(width: f32, height: f32, insets: Insets) -> Self {
        let w = (width - insets.left - insets.right).max(0.0);
        let h = (height - insets.top - insets.bottom).max(0.0);
        Self {
            ui: Ui::sized(w, h).with_min_target(touch::MIN_TARGET),
            insets,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arc_desktop_rune::Breakpoint;

    #[test]
    fn breakpoints_use_the_usable_width() {
        let none = Insets::default();
        assert_eq!(
            MobileUi::sized(390.0, 844.0, none).ui.bp,
            Breakpoint::Narrow
        );
        let landscape = Insets::new([0.0, 47.0, 21.0, 47.0], 0.0);
        let m = MobileUi::sized(844.0, 390.0, landscape);
        assert_eq!(m.ui.width, 750.0);
        assert_eq!(m.ui.bp, Breakpoint::Compact);
        assert!(MobileUi::sized(1024.0, 1366.0, none).ui.bp.is_wide());
        // 860 pt of window but 820 usable: compact, not wide.
        let side = Insets::new([0.0, 20.0, 0.0, 20.0], 0.0);
        assert_eq!(
            MobileUi::sized(860.0, 400.0, side).ui.bp,
            Breakpoint::Compact
        );
    }

    #[test]
    fn targets_are_touch_sized() {
        let m = MobileUi::sized(390.0, 844.0, Insets::default());
        assert_eq!(m.ui.min_target, touch::MIN_TARGET);
        assert!(m.ui.min_target >= 44.0);
    }

    #[test]
    fn usable_height_drops_the_vertical_safe_area() {
        let m = MobileUi::sized(390.0, 844.0, Insets::new([59.0, 0.0, 34.0, 0.0], 300.0));
        assert_eq!(
            m.ui.height, 751.0,
            "the keyboard does not change the layout height"
        );
    }
}
