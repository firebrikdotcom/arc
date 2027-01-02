//! The per-frame design context every component reads, and the shared enums.

use rune::{Color, Cx, El, Shadow, TextCase, TextStyle, text};

use crate::tokens::{Breakpoint, Palette, size};

/// What a component needs to know about the frame: the palette and the window size (the web
/// design's media queries and `vw`/`vh` clamps are computed from it).
#[derive(Clone, Copy, Debug)]
pub struct Ui {
    pub p: &'static Palette,
    pub bp: Breakpoint,
    pub width: f32,
    pub height: f32,
    /// The smallest side of a pressable control, in points: [`size::MIN_TARGET`] (24, WCAG
    /// 2.5.8) by default. Buttons, links, breadcrumbs, rail links, the rail toggle, fields and
    /// the toast's Dismiss grow to it. Touch apps raise it with [`Ui::with_min_target`].
    pub min_target: f32,
}

impl Ui {
    /// The context for this frame's window size.
    pub fn new<S: 'static>(cx: &Cx<S>) -> Self {
        let (w, h) = cx.window_size();
        Self::sized(w, h)
    }

    /// [`Ui::new`] plus the Workbench defaults Rune keeps per frame: the keyboard focus ring
    /// (`:focus-visible { outline: 3px solid var(--primary); outline-offset: 3px }`). Call it
    /// once at the top of the root view on every run, in place of [`Ui::new`].
    pub fn frame<S: 'static>(cx: &mut Cx<S>) -> Self {
        let ui = Self::new(cx);
        cx.focus_ring(size::FOCUS_RING, size::FOCUS_OFFSET, ui.p.primary);
        ui
    }

    /// A context for an explicit size (tests, previews).
    pub fn sized(width: f32, height: f32) -> Self {
        Self {
            p: Palette::get(),
            bp: Breakpoint::of(width),
            width,
            height,
            min_target: size::MIN_TARGET,
        }
    }

    /// This context with a different [`Ui::min_target`] (for example 44 or 48 pt on a touch
    /// screen). Values below [`size::MIN_TARGET`] are raised to it.
    pub fn with_min_target(mut self, min_target: f32) -> Self {
        self.min_target = min_target.max(size::MIN_TARGET);
        self
    }

    /// A hard offset shadow in `--border` (`box-shadow: Npx Npx 0 var(--border)`).
    pub fn hard_shadow(&self, offset: f32) -> Shadow {
        Shadow {
            x: offset,
            y: offset,
            blur: 0.0,
            spread: 0.0,
            color: self.p.border,
            inset: false,
        }
    }
}

/// Semantic tone for alerts, badges and toasts (`--success`, `--warning`, `--error`, neutral).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Tone {
    Neutral,
    Success,
    Warning,
    Error,
}

impl Tone {
    pub const ALL: [Tone; 4] = [Tone::Neutral, Tone::Success, Tone::Warning, Tone::Error];

    /// Lower-case name, used in element keys.
    pub fn name(self) -> &'static str {
        match self {
            Tone::Neutral => "neutral",
            Tone::Success => "success",
            Tone::Warning => "warning",
            Tone::Error => "error",
        }
    }

    /// Border and text colour (`.badge--*`, `.alert--*` border).
    pub fn color(self, p: &Palette) -> Color {
        match self {
            Tone::Neutral => p.border,
            Tone::Success => p.success,
            Tone::Warning => p.warning,
            Tone::Error => p.error,
        }
    }

    /// Text colour on a badge: ink for neutral.
    pub fn text(self, p: &Palette) -> Color {
        match self {
            Tone::Neutral => p.ink,
            _ => self.color(p),
        }
    }

    /// Alert background (`None`: transparent).
    pub fn alert_bg(self, p: &Palette) -> Option<Color> {
        match self {
            Tone::Neutral => None,
            Tone::Success => Some(p.alert_success_bg),
            Tone::Warning => Some(p.alert_warning_bg),
            Tone::Error => Some(p.alert_error_bg),
        }
    }
}

/// Button treatment (`.button`, `.button--primary`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Variant {
    Default,
    Primary,
}

/// Mono uppercase text, the Workbench label voice (`text-transform: uppercase` in CSS). The
/// authored string is kept for accessibility; only the drawn glyphs are upper case.
pub fn upper(s: impl Into<String>, style: TextStyle, color: Color) -> El {
    text(s.into())
        .font(style)
        .color(color)
        .text_case(TextCase::Uppercase)
}
