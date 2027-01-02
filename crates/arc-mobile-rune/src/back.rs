//! Android Back.
//!
//! Rune maps the Android Back gesture and button to `Key::Escape`. It first closes a modal or
//! blurs a focused text field; otherwise the key reaches `AppSpec::on_key`, and Android leaves
//! the Activity when `on_key` returns `false`.

use rune::{Key, KeyEvent};

/// For `AppSpec::on_key`: on Escape (Android Back) from a nested page, runs `go` (navigate up)
/// and returns `true` so the app stays open. On any other key, or on a top-level page, returns
/// `false`.
///
/// ```ignore
/// fn on_key(s: &mut App, ev: &KeyEvent, _: &mut Tx) -> bool {
///     let nested = s.screen != Screen::Dashboard && s.screen != Screen::SignIn;
///     arc_mobile_rune::back::back_to(ev, nested, || s.go(Screen::Dashboard))
/// }
/// ```
pub fn back_to(ev: &KeyEvent, nested: bool, go: impl FnOnce()) -> bool {
    if nested && matches!(ev.key, Key::Escape) {
        go();
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(key: Key) -> KeyEvent {
        KeyEvent {
            key,
            mods: Default::default(),
        }
    }

    #[test]
    fn escape_goes_up_from_nested_pages_only() {
        let mut went = false;
        assert!(back_to(&key(Key::Escape), true, || went = true));
        assert!(went);
        let mut went = false;
        assert!(!back_to(&key(Key::Escape), false, || went = true));
        assert!(!back_to(&key(Key::Enter), true, || went = true));
        assert!(!went);
    }
}
