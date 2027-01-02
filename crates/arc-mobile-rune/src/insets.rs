//! Safe-area and soft-keyboard insets.

use rune::Cx;

/// The parts of the screen the app must not draw content under, in points: the safe area
/// (status bar, cutouts, rounded corners, home indicator) and the on-screen keyboard.
///
/// Rune reports them natively on Android and iOS (`Cx::safe_area`, `Cx::keyboard_inset`);
/// headless tests set them with `Runtime::set_safe_area` and `Runtime::set_keyboard_inset`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Insets {
    pub top: f32,
    pub right: f32,
    pub bottom: f32,
    pub left: f32,
    /// How far the soft keyboard overlaps the window from the bottom (0 when closed).
    pub keyboard: f32,
}

impl Insets {
    /// From a `[top, right, bottom, left]` safe area and a keyboard overlap.
    pub fn new(safe_area: [f32; 4], keyboard: f32) -> Self {
        let [top, right, bottom, left] = safe_area.map(|v| v.max(0.0));
        Self {
            top,
            right,
            bottom,
            left,
            keyboard: keyboard.max(0.0),
        }
    }

    /// This frame's insets. In a headless render on a desktop host (`--snap`, `--tree`: the
    /// process arguments ask for one, see `rune::is_headless`), which has neither,
    /// `ARC_MOBILE_PREVIEW_INSETS="top,right,bottom,left"` and `ARC_MOBILE_PREVIEW_KEYBOARD=<pt>`
    /// stand in for the values Rune reports on a device. Tests and windowed runs ignore them.
    pub fn of<S: 'static>(cx: &Cx<S>) -> Self {
        let insets = Self::new(cx.safe_area(), cx.keyboard_inset());
        #[cfg(not(any(target_os = "android", target_os = "ios")))]
        let insets = preview::apply(insets);
        insets
    }

    /// The bottom padding that keeps content clear of both the home indicator and the keyboard
    /// (Rune's documented rule: `safe_area()[2].max(keyboard_inset())`).
    pub fn bottom_with_keyboard(&self) -> f32 {
        self.bottom.max(self.keyboard)
    }
}

/// Host-only stand-ins for device insets, read once per process.
#[cfg(not(any(target_os = "android", target_os = "ios")))]
mod preview {
    use super::Insets;
    use std::sync::OnceLock;

    pub const INSETS_VAR: &str = "ARC_MOBILE_PREVIEW_INSETS";
    pub const KEYBOARD_VAR: &str = "ARC_MOBILE_PREVIEW_KEYBOARD";

    /// `"t,r,b,l"` as four non-negative numbers.
    pub fn parse_insets(s: &str) -> Option<[f32; 4]> {
        let v: Vec<f32> = s
            .split(',')
            .map(|p| p.trim().parse::<f32>().ok().filter(|v| v.is_finite()))
            .collect::<Option<_>>()?;
        <[f32; 4]>::try_from(v).ok().map(|a| a.map(|v| v.max(0.0)))
    }

    fn env() -> (Option<[f32; 4]>, Option<f32>) {
        static ENV: OnceLock<(Option<[f32; 4]>, Option<f32>)> = OnceLock::new();
        *ENV.get_or_init(|| {
            let insets = std::env::var(INSETS_VAR)
                .ok()
                .and_then(|s| parse_insets(&s));
            let keyboard = std::env::var(KEYBOARD_VAR)
                .ok()
                .and_then(|s| s.trim().parse::<f32>().ok())
                .filter(|v| v.is_finite());
            (insets, keyboard)
        })
    }

    /// `insets` with any value set in the environment replacing it, in a headless render only.
    pub fn apply(insets: Insets) -> Insets {
        if !rune::is_headless() {
            return insets;
        }
        let (area, keyboard) = env();
        let area = area.unwrap_or([insets.top, insets.right, insets.bottom, insets.left]);
        Insets::new(area, keyboard.unwrap_or(insets.keyboard))
    }

    #[cfg(test)]
    mod tests {
        use super::parse_insets;

        #[test]
        fn preview_insets_parse_four_numbers() {
            assert_eq!(parse_insets("59,0,34,0"), Some([59.0, 0.0, 34.0, 0.0]));
            assert_eq!(parse_insets(" 1, 2 ,3,4 "), Some([1.0, 2.0, 3.0, 4.0]));
            assert_eq!(parse_insets("-5,0,0,0"), Some([0.0, 0.0, 0.0, 0.0]));
            assert_eq!(parse_insets("1,2,3"), None);
            assert_eq!(parse_insets("a,b,c,d"), None);
            assert_eq!(parse_insets("NaN,0,0,0"), None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_keyboard_replaces_the_bottom_inset_only_when_taller() {
        let i = Insets::new([59.0, 0.0, 34.0, 0.0], 0.0);
        assert_eq!(i.bottom_with_keyboard(), 34.0);
        let i = Insets::new([59.0, 0.0, 34.0, 0.0], 336.0);
        assert_eq!(i.bottom_with_keyboard(), 336.0);
        assert_eq!(i.top, 59.0);
    }

    #[test]
    fn negative_values_clamp_to_zero() {
        let i = Insets::new([-1.0, -2.0, -3.0, -4.0], -5.0);
        assert_eq!(i, Insets::default());
    }
}
