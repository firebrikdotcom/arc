//! Workbench design tokens, one-to-one with the web design system.
//!
//! Source of truth: `crates/arc-cli/templates/public/styles.css` (`:root` custom properties and
//! the literals its rules use). One CSS px is one Rune point and `1rem` is [`REM`] points, so
//! every length below is the CSS value converted at 16 pt per rem. `tests/token_parity.rs`
//! parses the stylesheet and fails when a token listed in its tables drifts from it (see that
//! file for exactly what is compared).
//!
//! [`rune::Color::srgb`] is not `const`, so colours live as `u32` hex constants in [`hex`] and
//! are resolved once into a [`Palette`].

use std::sync::OnceLock;

use rune::Color;

/// Points per CSS `rem` (1 CSS px = 1 Rune pt).
pub const REM: f32 = 16.0;

/// `(sans, mono)` for `AppSpec::families`: `--body` and `--mono` primary families.
pub const FAMILIES: (&str, &str) = ("Inter", "IBM Plex Mono");

/// Colour tokens as `0xRRGGBB`: the `:root` custom properties plus the literal colours the
/// stylesheet uses (`white` button hover and the three alert backgrounds).
pub mod hex {
    /// `--canvas`
    pub const CANVAS: u32 = 0xE8E1D4;
    /// `--panel`
    pub const PANEL: u32 = 0xF7F2E8;
    /// `--raised`
    pub const RAISED: u32 = 0xFFFAF0;
    /// `--ink`
    pub const INK: u32 = 0x171714;
    /// `--ink-muted`
    pub const INK_MUTED: u32 = 0x625E55;
    /// `--border`
    pub const BORDER: u32 = 0x26251F;
    /// `--border-subtle`
    pub const BORDER_SUBTLE: u32 = 0xB9B09F;
    /// `--primary`
    pub const PRIMARY: u32 = 0xE9A51A;
    /// `--primary-hover`
    pub const PRIMARY_HOVER: u32 = 0xF2B83C;
    /// `--danger`
    pub const DANGER: u32 = 0xB53824;
    /// `--success`
    pub const SUCCESS: u32 = 0x286747;
    /// `--warning`
    pub const WARNING: u32 = 0x9A6412;
    /// `--error`
    pub const ERROR: u32 = 0xA52C20;
    /// CSS `white` (`.button:hover`, `.rail-toggle:hover`, `.brand--rail`).
    pub const WHITE: u32 = 0xFFFFFF;
    /// `.alert--success` background.
    pub const ALERT_SUCCESS_BG: u32 = 0xD8F1DC;
    /// `.alert--error` background.
    pub const ALERT_ERROR_BG: u32 = 0xF4D4CA;
    /// `.alert--warning` background.
    pub const ALERT_WARNING_BG: u32 = 0xF5E4BC;
}

/// `--space-*` steps in points.
pub mod space {
    pub const S1: f32 = 4.0;
    pub const S2: f32 = 8.0;
    pub const S3: f32 = 12.0;
    pub const S4: f32 = 16.0;
    pub const S6: f32 = 24.0;
    pub const S8: f32 = 32.0;
    pub const S12: f32 = 48.0;
}

/// Border widths. Rune borders take no layout space (CSS is `border-box`), so components add
/// the width to their padding.
pub mod stroke {
    /// The 2 px structural border on panels, buttons, fields, rail and topbar.
    pub const BORDER: f32 = 2.0;
    /// The 1 px hairline (panel heads, metric cells, badges, rail links, table rows).
    pub const HAIR: f32 = 1.0;
}

/// Hard offset shadows (no blur, colour `--border`).
pub mod shadow {
    /// `--shadow-hard`: 5px 5px 0.
    pub const HARD: f32 = 5.0;
    /// `.button--primary`: 3px 3px 0.
    pub const BUTTON: f32 = 3.0;
    /// `.focused-panel` at `max-width: 520px`: 3px 3px 0.
    pub const HARD_NARROW: f32 = 3.0;
}

/// Fixed region and control sizes, and the layout breakpoints.
pub mod size {
    /// `.workbench` first row (3.5rem).
    pub const TOPBAR_H: f32 = 56.0;
    /// `.workbench` first column (15rem).
    pub const RAIL_W: f32 = 240.0;
    /// `.rail-collapsed .workbench` first column (4.5rem).
    pub const RAIL_COLLAPSED_W: f32 = 72.0;
    /// `.brand__mark` (2rem).
    pub const BRAND_MARK: f32 = 32.0;
    /// `.rail__glyph` (1.6rem).
    pub const RAIL_GLYPH: f32 = 25.6;
    /// `.rail-toggle` (2.25rem).
    pub const RAIL_TOGGLE: f32 = 36.0;
    /// `.status-dot::before` (.55rem).
    pub const STATUS_DOT: f32 = 8.8;
    /// `.focused-shell` max width (38rem).
    pub const FOCUSED_MAX_W: f32 = 608.0;
    /// `.filter-bar` input and button height (2.7rem).
    pub const FILTER_H: f32 = 43.2;
    /// `.filter-bar input` max width (24rem).
    pub const FILTER_INPUT_MAX_W: f32 = 384.0;
    /// `@media (max-width: 850px)`: single-column workbench.
    pub const COMPACT: f32 = 850.0;
    /// `@media (max-width: 520px)`: narrow phone layout.
    pub const NARROW: f32 = 520.0;
    /// `@media (max-width: 40rem)`: filter bar stacks.
    pub const FILTER_STACK: f32 = 640.0;
    /// `:focus-visible` outline width.
    pub const FOCUS_RING: f32 = 3.0;
    /// `:focus-visible` outline offset.
    pub const FOCUS_OFFSET: f32 = 3.0;
    /// `.focused-shell` side gutter: `width: min(38rem, calc(100% - 2rem))`.
    pub const FOCUSED_GUTTER: f32 = 2.0 * super::REM;
    /// Toast max width. Desktop only: the web design system has no toast.
    pub const TOAST_MAX_W: f32 = 420.0;
    /// `.metric-grid` columns: `repeat(4, ...)` wide.
    pub const METRIC_COLS_WIDE: usize = 4;
    /// `.metric-grid` columns at `max-width: 850px`.
    pub const METRIC_COLS_COMPACT: usize = 2;
    /// `.metric-grid` columns at `max-width: 520px`.
    pub const METRIC_COLS_NARROW: usize = 1;
    /// `.rail nav` columns at `max-width: 850px`.
    pub const RAIL_NAV_COLS_COMPACT: usize = 2;
    /// The minimum pointer target (WCAG 2.5.8). Not a stylesheet value.
    pub const MIN_TARGET: f32 = 24.0;
}

/// Padding literals of the stylesheet rules (CSS values; components add border widths).
pub mod pad {
    use super::REM;

    /// `.button`: padding `.72rem 1rem` (vertical).
    pub const BUTTON_Y: f32 = 0.72 * REM;
    /// `.button`: padding `.72rem 1rem` (horizontal).
    pub const BUTTON_X: f32 = REM;
    /// `.field input`: padding `.8rem`.
    pub const FIELD_INPUT: f32 = 0.8 * REM;
    /// `.alert`: padding `.8rem` (also the desktop toast).
    pub const ALERT: f32 = 0.8 * REM;
    /// `.badge`: padding `.35rem .45rem` (vertical).
    pub const BADGE_Y: f32 = 0.35 * REM;
    /// `.badge`: padding `.35rem .45rem` (horizontal).
    pub const BADGE_X: f32 = 0.45 * REM;
    /// `.rail`: padding `1.2rem`.
    pub const RAIL: f32 = 1.2 * REM;
    /// `.rail-collapsed .rail`: padding-inline `.75rem`.
    pub const RAIL_COLLAPSED_X: f32 = 0.75 * REM;
    /// `.rail nav a`: padding `.7rem`.
    pub const RAIL_LINK: f32 = 0.7 * REM;
    /// `.rail-collapsed .rail nav a`: padding-inline `0`.
    pub const RAIL_LINK_COLLAPSED_X: f32 = 0.0;
    /// `.topbar`: padding `0 1.5rem` (horizontal).
    pub const TOPBAR_X: f32 = 1.5 * REM;
    /// `.metric-grid article`: padding `1rem`.
    pub const METRIC_CELL: f32 = REM;
    /// `.panel__head`: padding `1rem`.
    pub const PANEL_HEAD: f32 = REM;
    /// `.setting-row`: padding `1rem`.
    pub const SETTING_ROW: f32 = REM;
    /// `.filter-bar`: padding `1rem`.
    pub const FILTER_BAR: f32 = REM;
    /// `.filter-bar input`: padding `0 .75rem` (horizontal).
    pub const FILTER_INPUT_X: f32 = 0.75 * REM;
    /// `.data-table th, td`: padding `.75rem`.
    pub const TABLE_CELL: f32 = 0.75 * REM;
    /// `.empty`: padding `3rem 1rem` (vertical).
    pub const EMPTY_Y: f32 = 3.0 * REM;
    /// `.empty`: padding `3rem 1rem` (horizontal).
    pub const EMPTY_X: f32 = REM;
}

/// Flex and grid gaps of the stylesheet rules.
pub mod gap {
    use super::REM;

    /// `.brand`: gap `.65rem`.
    pub const BRAND: f32 = 0.65 * REM;
    /// `.rail nav`: gap `.25rem`.
    pub const RAIL_NAV: f32 = 0.25 * REM;
    /// `.rail nav a`: gap `.65rem`.
    pub const RAIL_LINK: f32 = 0.65 * REM;
    /// `.status-dot::before`: margin-right `.45rem`.
    pub const STATUS_DOT: f32 = 0.45 * REM;
    /// `.breadcrumbs ol`: gap `.45rem` (the `/` separator's margin-left is the same).
    pub const CRUMB: f32 = 0.45 * REM;
    /// `.actions`: gap `.75rem`.
    pub const ACTIONS: f32 = 0.75 * REM;
    /// `.text-links`: gap `1rem`.
    pub const TEXT_LINKS: f32 = REM;
    /// `.page-head`: gap `1rem`.
    pub const PAGE_HEAD: f32 = REM;
    /// `.panel__head`: gap `1rem`.
    pub const PANEL_HEAD: f32 = REM;
    /// `.setting-row`: gap `1rem`.
    pub const SETTING_ROW: f32 = REM;
    /// `.topbar`: gap `1rem`.
    pub const TOPBAR: f32 = REM;
    /// `.filter-bar`: gap `.75rem`.
    pub const FILTER_BAR: f32 = 0.75 * REM;
}

/// Vertical margins of the stylesheet rules (and the two user-agent heading defaults).
pub mod margin {
    use super::REM;

    /// `.eyebrow`: margin `0 0 .7rem`.
    pub const EYEBROW_BOTTOM: f32 = 0.7 * REM;
    /// User-agent `h1` bottom margin, in em of the heading's own size (`.67em`).
    pub const H1_EM: f32 = 0.67;
    /// User-agent `h2` bottom margin, in em (`.83em`).
    pub const H2_EM: f32 = 0.83;
    /// User-agent `p` bottom margin, in em (`1em`).
    pub const P_EM: f32 = 1.0;
    /// `.field`: margin `1.2rem 0`.
    pub const FIELD: f32 = 1.2 * REM;
    /// `.field label`: margin-bottom `.45rem`.
    pub const LABEL_BOTTOM: f32 = 0.45 * REM;
    /// `.field__error`: margin `.4rem 0 0` (also the desktop help line).
    pub const FIELD_ERROR_TOP: f32 = 0.4 * REM;
    /// `.alert`: margin `1rem 0`.
    pub const ALERT: f32 = REM;
    /// `.actions`: margin-top `2rem`.
    pub const ACTIONS_TOP: f32 = 2.0 * REM;
    /// `.text-links`: margin-top `1.2rem`.
    pub const TEXT_LINKS_TOP: f32 = 1.2 * REM;
    /// `.build-mark`: margin `1.5rem 0 0`.
    pub const BUILD_MARK_TOP: f32 = 1.5 * REM;
    /// `.brand`: margin-bottom `1rem`.
    pub const BRAND_BOTTOM: f32 = REM;
    /// `.brand--rail`: margin-bottom `2rem`.
    pub const BRAND_RAIL_BOTTOM: f32 = 2.0 * REM;
    /// `.page-head`: margin-bottom `2rem`.
    pub const PAGE_HEAD_BOTTOM: f32 = 2.0 * REM;
    /// `.breadcrumbs`: margin `0 0 1rem`.
    pub const BREADCRUMBS_BOTTOM: f32 = REM;
    /// `.panel`: margin-bottom `1.5rem`.
    pub const PANEL_BOTTOM: f32 = 1.5 * REM;
    /// `.metric-grid`: margin-bottom `1.5rem`.
    pub const METRIC_GRID_BOTTOM: f32 = 1.5 * REM;
    /// `.metric-grid strong`: margin `.5rem 0`.
    pub const METRIC_VALUE_Y: f32 = 0.5 * REM;
    /// `.filter-bar`: margin-bottom `1rem`.
    pub const FILTER_BAR_BOTTOM: f32 = REM;
    /// `.setting-row p`: margin `.3rem 0 0`.
    pub const SETTING_DETAIL_TOP: f32 = 0.3 * REM;
}

/// Layout bands from the stylesheet's media queries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Breakpoint {
    /// Wider than 850 pt: rail beside the content, collapsible.
    Wide,
    /// 850 pt or less: rail stacked above the topbar, 2-column metrics.
    Compact,
    /// 520 pt or less: single-column metrics, stacked page head, 3 pt focused shadow.
    Narrow,
}

impl Breakpoint {
    /// The band for a window `width` in points.
    pub fn of(width: f32) -> Self {
        if width <= size::NARROW {
            Breakpoint::Narrow
        } else if width <= size::COMPACT {
            Breakpoint::Compact
        } else {
            Breakpoint::Wide
        }
    }

    /// True for [`Breakpoint::Wide`].
    pub fn is_wide(self) -> bool {
        self == Breakpoint::Wide
    }
}

/// CSS `clamp(min, preferred, max)`.
pub fn clamp(min: f32, preferred: f32, max: f32) -> f32 {
    preferred.max(min).min(max)
}

/// `.workspace` padding: `clamp(1rem, 4vw, 2.5rem)`.
pub fn workspace_pad(w: f32) -> f32 {
    clamp(16.0, 0.04 * w, 40.0)
}

/// `.panel__body` padding: `clamp(1rem, 3vw, 1.5rem)`.
pub fn panel_body_pad(w: f32) -> f32 {
    clamp(16.0, 0.03 * w, 24.0)
}

/// `.focused-panel` padding: `clamp(1.5rem, 6vw, 3.5rem)`.
pub fn focused_panel_pad(w: f32) -> f32 {
    clamp(24.0, 0.06 * w, 56.0)
}

/// `.focused-shell` vertical padding: `clamp(2rem, 8vh, 6rem)`.
pub fn focused_shell_pad(h: f32) -> f32 {
    clamp(32.0, 0.08 * h, 96.0)
}

/// `h1` size: `clamp(2.2rem, 6vw, 4.4rem)`.
pub fn h1_size(w: f32) -> f32 {
    clamp(35.2, 0.06 * w, 70.4)
}

/// `.page-head h1` size: `clamp(2rem, 4vw, 3.5rem)`.
pub fn page_h1_size(w: f32) -> f32 {
    clamp(32.0, 0.04 * w, 56.0)
}

/// Focused `h1` bottom margin: the user-agent `.67em` of the fluid [`h1_size`].
pub fn h1_margin_bottom(w: f32) -> f32 {
    margin::H1_EM * h1_size(w)
}

/// Advance width of Inter's `0` glyph in em (1292 of 2048 units per em, read from
/// `assets/fonts/InterVariable.ttf`): the CSS `ch` unit for `--body` text.
pub const INTER_CH_EM: f32 = 1292.0 / 2048.0;

/// `.lede` max width: `42ch` at the lede's own size, so `42 * 16.8 * 1292 / 2048` (about
/// 445 pt).
pub fn lede_max_w() -> f32 {
    42.0 * type_::LEDE.size * INTER_CH_EM
}

/// Every colour role, resolved once.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Palette {
    pub canvas: Color,
    pub panel: Color,
    pub raised: Color,
    pub ink: Color,
    pub ink_muted: Color,
    pub border: Color,
    pub border_subtle: Color,
    pub primary: Color,
    pub primary_hover: Color,
    pub danger: Color,
    pub success: Color,
    pub warning: Color,
    pub error: Color,
    pub white: Color,
    pub alert_success_bg: Color,
    pub alert_error_bg: Color,
    pub alert_warning_bg: Color,
}

impl Palette {
    /// The light Workbench palette (the only theme in slice 1).
    pub fn get() -> &'static Palette {
        static P: OnceLock<Palette> = OnceLock::new();
        P.get_or_init(Palette::build)
    }

    fn build() -> Palette {
        let c = Color::srgb;
        Palette {
            canvas: c(hex::CANVAS),
            panel: c(hex::PANEL),
            raised: c(hex::RAISED),
            ink: c(hex::INK),
            ink_muted: c(hex::INK_MUTED),
            border: c(hex::BORDER),
            border_subtle: c(hex::BORDER_SUBTLE),
            primary: c(hex::PRIMARY),
            primary_hover: c(hex::PRIMARY_HOVER),
            danger: c(hex::DANGER),
            success: c(hex::SUCCESS),
            warning: c(hex::WARNING),
            error: c(hex::ERROR),
            white: c(hex::WHITE),
            alert_success_bg: c(hex::ALERT_SUCCESS_BG),
            alert_error_bg: c(hex::ALERT_ERROR_BG),
            alert_warning_bg: c(hex::ALERT_WARNING_BG),
        }
    }
}

/// The type ramp. Tracking is in points (CSS `em` times the size). Uppercase styles are marked
/// in their docs; components apply `TextCase::Uppercase` to them.
pub mod type_ {
    use rune::TextStyle;

    const fn sans(size: f32, weight: f32, line: f32) -> TextStyle {
        TextStyle::new(size, weight).lh(line)
    }

    const fn mono(size: f32, weight: f32, line: f32) -> TextStyle {
        TextStyle::new(size, weight).mono().lh(line)
    }

    /// Letter spacing of `.mono, .eyebrow, .badge, .build-mark, .error-code`, in em.
    pub const CAPS_TRACKING_EM: f32 = 0.06;

    /// A mono style with the `.06em` caps tracking at its own size.
    const fn caps(size: f32, weight: f32, line: f32) -> TextStyle {
        mono(size, weight, line).tracking(CAPS_TRACKING_EM * size)
    }

    /// `h1` letter spacing, in em.
    pub const H1_TRACKING_EM: f32 = -0.055;
    /// `h1` line height, as a multiple of the size.
    pub const H1_LINE: f32 = 0.95;
    /// `.lede` line height, as a multiple of the size.
    pub const LEDE_LINE: f32 = 1.6;

    /// `.eyebrow`: mono 11.52 / 800, uppercase, .06em.
    pub const EYEBROW: TextStyle = caps(11.52, 800.0, 15.0);
    /// `h2`: sans 16 / 700.
    pub const H2: TextStyle = sans(16.0, 700.0, 20.0);
    /// Body copy: sans 16 / 400.
    pub const BODY: TextStyle = sans(16.0, 400.0, 20.0);
    /// `.lede`: sans 16.8 / 400, line-height 1.6.
    pub const LEDE: TextStyle = sans(16.8, 400.0, 16.8 * LEDE_LINE);
    /// `.button`: mono 12 / 800, uppercase.
    pub const BUTTON: TextStyle = mono(12.0, 800.0, 15.0);
    /// `.field label`: mono 11.52 / 700, uppercase.
    pub const LABEL: TextStyle = mono(11.52, 700.0, 15.0);
    /// `.field__error`: sans 12.8 / 400.
    pub const FIELD_ERROR: TextStyle = sans(12.8, 400.0, 16.0);
    /// `.breadcrumbs`: mono 10.88 / 700, uppercase.
    pub const CRUMB: TextStyle = mono(10.88, 700.0, 14.0);
    /// `.badge`: mono 9.92 / 800, uppercase, .06em.
    pub const BADGE: TextStyle = caps(9.92, 800.0, 12.0);
    /// `.metric-grid strong`: mono 16 / 800.
    pub const METRIC_VALUE: TextStyle = mono(16.0, 800.0, 20.0);
    /// `.metric-grid span, small`: sans 11.2 / 400.
    pub const METRIC_LABEL: TextStyle = sans(11.2, 400.0, 14.0);
    /// `.rail nav a`: mono 11.52 / 700, uppercase.
    pub const RAIL_LINK: TextStyle = mono(11.52, 700.0, 15.0);
    /// `.rail__glyph`: mono 11.2 / 800, uppercase.
    pub const GLYPH: TextStyle = mono(11.2, 800.0, 14.0);
    /// `.brand`: mono 12.8 / 800, uppercase.
    pub const BRAND: TextStyle = mono(12.8, 800.0, 16.0);
    /// Topbar `.mono`: mono 10.88 / 400, uppercase, .06em.
    pub const TOPBAR_MONO: TextStyle = caps(10.88, 400.0, 14.0);
    /// `.status-dot`: mono 10.88 / 800.
    pub const STATUS: TextStyle = mono(10.88, 800.0, 14.0);
    /// `.rail-toggle::before`: mono 16 / 800.
    pub const TOGGLE: TextStyle = mono(16.0, 800.0, 20.0);
    /// Inline `.mono` at the inherited body size: mono 16 / 400, uppercase, .06em.
    pub const MONO_INLINE: TextStyle = caps(16.0, 400.0, 20.0);
    /// `.build-mark`: mono 9.92 / 400, uppercase, .06em.
    pub const BUILD_MARK: TextStyle = caps(9.92, 400.0, 12.0);
    /// `.error-code`: mono 16 / 900, uppercase, .06em.
    pub const ERROR_CODE: TextStyle = caps(16.0, 900.0, 20.0);
    /// `.empty__index`: mono 48 / 800.
    pub const EMPTY_INDEX: TextStyle = mono(48.0, 800.0, 58.0);
    /// `.data-table th`: mono 10.88 / 800, uppercase.
    pub const TH: TextStyle = mono(10.88, 800.0, 14.0);
    /// `.text-links`: sans 13.6 / 400.
    pub const TEXT_LINKS: TextStyle = sans(13.6, 400.0, 17.0);

    /// `h1` on focused pages: sans 700, fluid size, line-height .95, -.055em.
    pub fn h1(width: f32) -> TextStyle {
        heading(super::h1_size(width))
    }

    /// `.page-head h1`: sans 700, fluid size, line-height .95, -.055em.
    pub fn page_h1(width: f32) -> TextStyle {
        heading(super::page_h1_size(width))
    }

    fn heading(size: f32) -> TextStyle {
        TextStyle::new(size, 700.0)
            .lh(size * H1_LINE)
            .tracking(H1_TRACKING_EM * size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn breakpoints_follow_the_media_queries() {
        assert_eq!(Breakpoint::of(1280.0), Breakpoint::Wide);
        assert_eq!(Breakpoint::of(851.0), Breakpoint::Wide);
        assert_eq!(Breakpoint::of(850.0), Breakpoint::Compact);
        assert_eq!(Breakpoint::of(521.0), Breakpoint::Compact);
        assert_eq!(Breakpoint::of(520.0), Breakpoint::Narrow);
    }

    #[test]
    fn fluid_values_clamp() {
        assert_eq!(workspace_pad(200.0), 16.0);
        assert_eq!(workspace_pad(800.0), 32.0);
        assert_eq!(workspace_pad(2000.0), 40.0);
        assert!((page_h1_size(1280.0) - 51.2).abs() < 1e-3);
        assert!((focused_shell_pad(800.0) - 64.0).abs() < 1e-3);
    }

    #[test]
    fn lede_and_h1_margin_follow_their_em_units() {
        assert!((lede_max_w() - 42.0 * 16.8 * 1292.0 / 2048.0).abs() < 1e-3);
        assert!((h1_margin_bottom(1280.0) - 0.67 * 70.4).abs() < 1e-3);
        assert!((h1_margin_bottom(400.0) - 0.67 * 35.2).abs() < 1e-3);
    }
}
