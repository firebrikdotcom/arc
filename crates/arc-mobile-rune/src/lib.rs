//! Arc's Workbench design system on Rune for Android and iOS.
//!
//! The tokens, components and layouts come from [`arc_desktop_rune`] (re-exported here as
//! [`workbench`]): it holds the shared Workbench design system, and its name reflects its first
//! target. The web stylesheet stays the single source, guarded by that crate's
//! `tests/token_parity.rs`. This crate adds what a phone needs on top:
//!
//! - [`MobileUi`]: the frame context sized to the usable area, with touch-sized targets.
//! - [`Insets`]: the safe area (status bar, cutouts, home indicator) and the soft keyboard.
//! - [`touch::MIN_TARGET`]: 48 pt on Android, 44 pt on iOS.
//! - [`shell`]: the signed-in and sign-in shells inside the safe area.
//! - [`back`]: Android Back (Escape) for nested pages.
//!
//! ```ignore
//! // At the top of the root view; give the AppSpec `fonts: FONTS` and `families: FAMILIES`.
//! let m = arc_mobile_rune::MobileUi::frame(cx);
//! arc_mobile_rune::components::button(&m.ui, "save", "Save profile", Variant::Primary, |s: &mut App| s.save());
//! ```

#![forbid(unsafe_code)]

pub use arc_desktop_rune as workbench;
pub use arc_desktop_rune::{
    Breakpoint, FAMILIES, FONTS, Palette, Tone, Ui, Variant, components, data, layout, tokens,
};

pub mod back;
pub mod insets;
pub mod shell;
pub mod touch;
pub mod ui;

pub use insets::Insets;
pub use ui::MobileUi;
