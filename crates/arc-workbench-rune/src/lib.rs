//! Arc's Workbench design system for Rune.
//!
//! Source of truth: `crates/arc-cli/templates/public/styles.css` (and `workbench.js` for the
//! collapsible rail). This crate does not invent a new look; it carries the same tokens,
//! measurements and component treatments into native Rune elements:
//!
//! - [`tokens`]: colours, spacing, strokes, hard shadows, sizes, breakpoints, fluid clamps and
//!   the Inter / IBM Plex Mono type ramp.
//! - [`ui`]: the per-frame [`Ui`] context, [`Tone`] and button [`Variant`].
//! - [`components`]: buttons, fields, alerts, badges, panels, metrics, breadcrumbs, empty
//!   state, data table, filter bar and toast.
//! - [`layout`]: rail, rail toggle, topbar, workspace, the workbench shell and the focused
//!   (sign in) shell.
//! - [`data`]: the plain structs those builders render.
//!
//! ```ignore
//! // At the top of the root view; also sets the Workbench focus ring. Give the AppSpec
//! // `fonts: FONTS` and `families: FAMILIES`.
//! let ui = arc_workbench_rune::Ui::frame(cx);
//! arc_workbench_rune::components::button(&ui, "save", "Save profile", Variant::Primary, |s: &mut App| s.save());
//! ```

#![forbid(unsafe_code)]

pub mod components;
pub mod data;
pub mod layout;
pub mod tokens;
pub mod ui;

pub use tokens::{Breakpoint, FAMILIES, Palette};
pub use ui::{Tone, Ui, Variant};

/// Inter (variable) and IBM Plex Mono (Regular, Medium) for `AppSpec::fonts`. A non-empty list
/// replaces Rune's built-in Inter, so Inter is bundled too. Licenses sit beside the files in
/// `assets/fonts/` (SIL Open Font License 1.1).
pub const FONTS: &[&[u8]] = &[
    include_bytes!("../assets/fonts/InterVariable.ttf"),
    include_bytes!("../assets/fonts/IBMPlexMono-Regular.ttf"),
    include_bytes!("../assets/fonts/IBMPlexMono-Medium.ttf"),
];
