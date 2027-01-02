//! Touch target size. Mobile only: the web stylesheet has no counterpart, so the token parity
//! guard does not cover it.

/// The smallest side of a pressable control on a touch screen, in points (dp on Android).
///
/// - iOS: 44 pt, Apple's minimum and Rune's `IOS.md` ("Keep touch targets at least 44 pt").
/// - Android: 48 dp, Material's minimum and the size of Rune's Android selection handles.
/// - Host builds (tests, previews): 48, so CI checks the stricter value.
///
/// Rune has no hit slop: a control reacts only inside its own rect, so the rect itself must be
/// this large. `MobileUi` puts it in `Ui::min_target`. Not to be confused with
/// `arc_desktop_rune::components::MIN_TARGET`, the 24 pt desktop floor (WCAG 2.5.8).
pub const MIN_TARGET: f32 = if cfg!(target_os = "ios") { 44.0 } else { 48.0 };
