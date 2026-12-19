//! End-to-end flows through the headless Rune runtime: real clicks and key presses against the
//! rendered Workbench, checked through element keys, presented geometry and the accessibility
//! tree.

use crate::backend::MockBackend;
use crate::model::{App, RAIL_COLLAPSED, RAIL_EXPANDED, RAIL_PREF, Screen};
use crate::{keys, spec};
use arc_workbench_rune::tokens::{lede_max_w, margin, pad, size, stroke, type_};
use rune::prefs::Prefs;
use rune::rune_json::Value;
use rune::{AppSpec, ElementInfo, Env, Key, KeyEvent, Runtime, SecretInput};

const DT: f64 = 1.0 / 60.0;
const WIDE: (f32, f32) = (1280.0, 800.0);

/// A fresh app over the mock backend and in-memory preferences (never the on-disk store).
fn fresh() -> App {
    App::with(Box::new(MockBackend::default()), Prefs::memory())
}

/// The real `spec()` (fonts, families, view), started from `init`, after its first frame.
fn boot_first_frame(init: fn() -> App, size: (f32, f32)) -> Runtime<App> {
    let s = AppSpec::<App> { init, ..spec() };
    let mut rt = rune::App::new(s).headless_runtime(size, Env::new(false, 1.0));
    rt.frame(0.0);
    rt
}

/// [`boot_first_frame`] from [`fresh`] state, settled one more frame.
fn boot_at(size: (f32, f32)) -> Runtime<App> {
    let mut rt = boot_first_frame(fresh, size);
    rt.frame(DT);
    rt
}

fn boot() -> Runtime<App> {
    boot_at(WIDE)
}

/// Re-render after mutating `rt.state` directly.
fn refresh(rt: &mut Runtime<App>) {
    rt.invalidate();
    rt.frame(DT);
    rt.settle_all();
    rt.frame(DT);
}

fn click(rt: &mut Runtime<App>, key: &str) {
    assert!(rt.find(key).is_some(), "missing element keyed {key:?}");
    rt.click(key);
    rt.frame(DT);
    rt.settle_all();
    rt.frame(DT);
}

fn press(rt: &mut Runtime<App>, key: Key) {
    rt.key(KeyEvent {
        key,
        mods: Default::default(),
    });
    rt.frame(DT);
    rt.frame(DT);
}

fn type_text(rt: &mut Runtime<App>, s: &str) {
    press(rt, Key::Text(s.to_string()));
}

fn info(rt: &Runtime<App>, key: &str) -> ElementInfo {
    rt.elements()
        .into_iter()
        .find(|e| e.key.as_deref() == Some(key) && !e.exiting)
        .unwrap_or_else(|| panic!("no live element keyed {key:?}"))
}

/// The text an element shows, or its label when it has no text of its own.
fn shown(rt: &Runtime<App>, key: &str) -> String {
    let e = info(rt, key);
    e.text.or(e.label).unwrap_or_default()
}

fn rect(rt: &Runtime<App>, key: &str) -> [f32; 4] {
    rt.presented(key)
        .unwrap_or_else(|| panic!("{key:?} not presented"))
        .0
}

fn signed_in() -> Runtime<App> {
    let mut rt = boot();
    rt.state.email.replace_text("admin@example.com");
    rt.state.password.replace_str("password");
    refresh(&mut rt);
    click(&mut rt, keys::SIGNIN_SUBMIT);
    assert_eq!(rt.state.screen, Screen::Dashboard);
    rt
}

fn secret_text(s: &SecretInput) -> String {
    s.expose_secret(str::to_string)
}

fn press_mods(rt: &mut Runtime<App>, key: Key, shift: bool) {
    let mods = rune::Mods {
        shift,
        ..Default::default()
    };
    let ev = KeyEvent { key, mods };
    rt.key(ev.clone());
    rt.frame(DT);
    // Buttons activate like the web: Enter on press, Space on release.
    rt.key_up(ev);
    rt.frame(DT);
    rt.settle_all();
    rt.frame(DT);
}

fn focused_key(rt: &Runtime<App>) -> Option<String> {
    rt.elements()
        .into_iter()
        .find(|e| e.focused && !e.exiting)
        .and_then(|e| e.key)
}

fn a11y_node<'a>(tree: &'a Value, key: &str) -> Option<&'a Value> {
    if tree.get("key").and_then(|k| k.as_str()) == Some(key) {
        return Some(tree);
    }
    tree.get("children")?
        .as_array()?
        .iter()
        .find_map(|c| a11y_node(c, key))
}

fn a11y_current(rt: &Runtime<App>, key: &str) -> Option<String> {
    let tree = rt.accessibility_json();
    let node = a11y_node(&tree, key).unwrap_or_else(|| panic!("no a11y node keyed {key:?}"));
    node.get("current")
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

fn near(actual: f32, expected: f32, tol: f32, what: &str) {
    assert!(
        (actual - expected).abs() <= tol,
        "{what}: expected {expected} (+/- {tol}), got {actual}"
    );
}

// 1
#[test]
fn starts_on_sign_in_and_guards_pages_without_a_session() {
    let mut rt = boot();
    assert_eq!(rt.state.screen, Screen::SignIn);
    assert!(rt.find("focused-panel").is_some());
    assert!(rt.find(keys::SIGNIN_SUBMIT).is_some());
    assert!(rt.find(keys::RAIL).is_none(), "no rail before sign in");
    for screen in [Screen::Profile, Screen::Settings, Screen::Dashboard] {
        rt.state.go(screen);
        refresh(&mut rt);
        assert_eq!(
            rt.state.screen,
            Screen::SignIn,
            "{screen:?} without a session"
        );
        assert!(rt.find(keys::SIGNIN_SUBMIT).is_some());
    }
}

// 2
#[test]
fn wrong_credentials_show_the_error_and_correct_ones_reach_the_dashboard() {
    let mut rt = boot();
    rt.state.email.replace_text("admin@example.com");
    rt.state.password.replace_str("wrong");
    refresh(&mut rt);
    click(&mut rt, keys::SIGNIN_SUBMIT);
    assert_eq!(rt.state.screen, Screen::SignIn);
    assert!(rt.find(keys::SIGNIN_ERROR).is_some(), "error alert shown");
    assert_eq!(shown(&rt, keys::SIGNIN_ERROR), "Invalid credentials");
    assert!(
        rt.state.password.is_empty(),
        "the rejected password is dropped"
    );

    rt.state.password.replace_str("password");
    refresh(&mut rt);
    click(&mut rt, keys::SIGNIN_SUBMIT);
    assert_eq!(rt.state.screen, Screen::Dashboard);
    assert!(rt.find(keys::SIGNIN_ERROR).is_none());
    assert!(rt.find("page-head").is_some() && rt.find("metric-grid").is_some());
    assert_eq!(shown(&rt, keys::USER_NAME), "Jekyll Hyde");
}

// 3
#[test]
fn return_in_the_password_field_submits() {
    let mut rt = boot();
    click(&mut rt, keys::SIGNIN_EMAIL);
    type_text(&mut rt, "admin@example.com");
    assert_eq!(
        rt.state.email.text, "admin@example.com",
        "typing reaches the email field"
    );
    click(&mut rt, keys::SIGNIN_PASSWORD);
    type_text(&mut rt, "password");
    assert_eq!(
        secret_text(&rt.state.password),
        "password",
        "typing reaches the password field"
    );
    assert!(
        info(&rt, keys::SIGNIN_PASSWORD).focused,
        "password field has focus"
    );
    press(&mut rt, Key::Enter);
    rt.settle_all();
    rt.frame(DT);
    assert_eq!(rt.state.screen, Screen::Dashboard, "Return submitted");
    assert!(
        rt.state.password.is_empty(),
        "the password is dropped after use"
    );
    assert!(rt.find(keys::RAIL).is_some());
}

// 4
#[test]
fn rail_links_switch_screens_and_mark_the_current_page() {
    let mut rt = signed_in();
    assert_eq!(
        a11y_current(&rt, keys::NAV_DASHBOARD).as_deref(),
        Some("page")
    );
    assert_eq!(a11y_current(&rt, keys::NAV_PROFILE), None);

    click(&mut rt, keys::NAV_PROFILE);
    assert_eq!(rt.state.screen, Screen::Profile);
    assert!(rt.find(keys::PROFILE_SAVE).is_some());
    assert_eq!(
        a11y_current(&rt, keys::NAV_PROFILE).as_deref(),
        Some("page")
    );
    assert_eq!(a11y_current(&rt, keys::NAV_DASHBOARD), None);

    click(&mut rt, keys::NAV_SETTINGS);
    assert_eq!(rt.state.screen, Screen::Settings);
    assert!(rt.find("settings-panel").is_some());
    assert_eq!(
        a11y_current(&rt, keys::NAV_SETTINGS).as_deref(),
        Some("page")
    );

    click(&mut rt, keys::NAV_DASHBOARD);
    assert_eq!(rt.state.screen, Screen::Dashboard);
    assert!(rt.find("metric-grid").is_some());
}

// 5
#[test]
fn rail_toggle_collapses_persists_and_relabels() {
    let mut rt = signed_in();
    assert!(!rt.state.rail_collapsed);
    near(rect(&rt, keys::RAIL)[2], 240.0, 1.0, "expanded rail width");
    assert_eq!(
        info(&rt, keys::RAIL_TOGGLE).label.as_deref(),
        Some("Collapse navigation")
    );

    click(&mut rt, keys::RAIL_TOGGLE);
    assert!(rt.state.rail_collapsed);
    assert_eq!(
        rt.state.prefs.get::<String>(RAIL_PREF).as_deref(),
        Some(RAIL_COLLAPSED)
    );
    near(rect(&rt, keys::RAIL)[2], 72.0, 1.0, "collapsed rail width");
    assert_eq!(
        info(&rt, keys::RAIL_TOGGLE).label.as_deref(),
        Some("Expand navigation")
    );

    click(&mut rt, keys::RAIL_TOGGLE);
    assert!(!rt.state.rail_collapsed);
    assert_eq!(
        rt.state.prefs.get::<String>(RAIL_PREF).as_deref(),
        Some(RAIL_EXPANDED)
    );
    near(
        rect(&rt, keys::RAIL)[2],
        240.0,
        1.0,
        "re-expanded rail width",
    );
}

// 6
#[test]
fn compact_and_narrow_windows_stack_the_layout() {
    let mut rt = signed_in();
    rt.set_viewport((800.0, 900.0), 1.0);
    refresh(&mut rt);
    assert!(
        rt.find(keys::RAIL_TOGGLE).is_none(),
        "no rail toggle when compact"
    );
    let rail = rect(&rt, keys::RAIL);
    let ws = rect(&rt, "workspace");
    assert!(
        rail[1] + rail[3] <= ws[1] + 0.5,
        "rail {rail:?} above workspace {ws:?}"
    );
    near(rail[2], 800.0, 1.0, "compact rail width");

    rt.set_viewport((480.0, 900.0), 1.0);
    refresh(&mut rt);
    let m0 = rect(&rt, "metric-0");
    let m1 = rect(&rt, "metric-1");
    assert!(
        m1[1] >= m0[1] + m0[3] - 0.5,
        "metric-1 {m1:?} below metric-0 {m0:?}"
    );
    near(m1[0], m0[0], 0.5, "single metric column x");
}

// 7
#[test]
fn profile_validates_then_saves_and_updates_the_topbar() {
    let mut rt = signed_in();
    click(&mut rt, keys::NAV_PROFILE);
    assert_eq!(rt.state.profile_name.text, "Jekyll Hyde");

    rt.state.profile_name.replace_text("Al");
    refresh(&mut rt);
    click(&mut rt, keys::PROFILE_SAVE);
    assert!(rt.find("profile-name-error").is_some(), "name error shown");
    assert_eq!(
        shown(&rt, "profile-name-error"),
        "Name must be 3 to 45 characters."
    );
    assert!(rt.find(keys::PROFILE_NOTICE).is_none());
    assert_eq!(shown(&rt, keys::USER_NAME), "Jekyll Hyde");

    rt.state.profile_name.replace_text("Henry Jekyll");
    refresh(&mut rt);
    click(&mut rt, keys::PROFILE_SAVE);
    assert!(rt.find("profile-name-error").is_none());
    assert!(
        rt.find(keys::PROFILE_NOTICE).is_some(),
        "success notice shown"
    );
    assert_eq!(shown(&rt, keys::PROFILE_NOTICE), "Profile saved.");
    assert_eq!(shown(&rt, keys::USER_NAME), "Henry Jekyll");
}

// 8
#[test]
fn password_change_rejects_a_wrong_old_password_then_succeeds() {
    let mut rt = signed_in();
    // Tall enough that the password panel is on screen without scrolling.
    rt.set_viewport((1280.0, 1400.0), 1.0);
    refresh(&mut rt);
    click(&mut rt, keys::NAV_PROFILE);
    rt.state.old_password.replace_str("not-it");
    rt.state.new_password.replace_str("secret1");
    refresh(&mut rt);
    click(&mut rt, keys::PASSWORD_CHANGE);
    assert!(rt.find("password-failure").is_some(), "failure shown");
    assert_eq!(shown(&rt, "password-failure"), "Invalid credentials");
    assert!(rt.find(keys::PASSWORD_NOTICE).is_none());

    rt.state.old_password.replace_str("password");
    rt.state.new_password.replace_str("secret1");
    refresh(&mut rt);
    click(&mut rt, keys::PASSWORD_CHANGE);
    assert!(rt.find("password-failure").is_none());
    assert_eq!(shown(&rt, keys::PASSWORD_NOTICE), "Password changed.");
    assert!(rt.state.old_password.is_empty());
    assert!(rt.state.new_password.is_empty());
}

// 9
#[test]
fn sign_out_returns_to_sign_in_and_clears_passwords() {
    let mut rt = signed_in();
    click(&mut rt, keys::NAV_PROFILE);
    rt.state.old_password.replace_str("typed-old");
    rt.state.new_password.replace_str("typed-new");
    refresh(&mut rt);
    click(&mut rt, keys::SIGN_OUT);
    assert_eq!(rt.state.screen, Screen::SignIn);
    assert!(rt.state.user.is_none());
    assert!(rt.find(keys::SIGNIN_SUBMIT).is_some() && rt.find(keys::RAIL).is_none());
    assert!(rt.state.password.is_empty());
    assert!(rt.state.old_password.is_empty());
    assert!(rt.state.new_password.is_empty());
    rt.state.go(Screen::Profile);
    assert_eq!(rt.state.screen, Screen::SignIn, "the session really ended");
}

// 10
#[test]
fn breadcrumbs_lead_home_from_nested_pages_only() {
    let mut rt = signed_in();
    assert!(
        rt.find("breadcrumbs").is_none(),
        "dashboard has no breadcrumbs"
    );
    click(&mut rt, keys::NAV_PROFILE);
    assert!(rt.find("breadcrumbs").is_some());
    assert!(rt.find(keys::CRUMB_HOME).is_some() && rt.find("crumb-profile").is_some());
    assert_eq!(a11y_current(&rt, "crumb-profile").as_deref(), Some("page"));
    click(&mut rt, keys::CRUMB_HOME);
    assert_eq!(rt.state.screen, Screen::Dashboard);
    assert!(rt.find("breadcrumbs").is_none());

    click(&mut rt, keys::NAV_SETTINGS);
    assert!(rt.find(keys::CRUMB_HOME).is_some() && rt.find("crumb-settings").is_some());
}

// 11 (T6)
#[test]
fn every_scene_renders_and_passes_the_accessibility_audit_at_every_size() {
    let mut failures = Vec::new();
    for size in [WIDE, (800.0, 900.0), (480.0, 900.0)] {
        for (name, apply) in spec().scenes {
            let mut rt = boot_at(size);
            apply(&mut rt.state);
            refresh(&mut rt);
            let at = format!("{name} at {}x{}", size.0, size.1);
            assert!(rt.find("root").is_some(), "scene {at} renders");
            for issue in rt.a11y_audit() {
                failures.push(format!(
                    "{at}: {:?} {:?} {} ({})",
                    issue.rule, issue.key, issue.role, issue.detail
                ));
            }
            for dup in rt.take_duplicate_keys() {
                failures.push(format!("{at}: duplicate key {dup:?}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "accessibility audit and key issues:\n{}",
        failures.join("\n")
    );
}

// 12 (T9)
#[test]
fn presented_sizes_match_the_design_tokens() {
    let rt = boot();
    // `.button` (border-box): .72rem padding top and bottom, the 15 pt line, 2 pt borders.
    let button_h = 2.0 * pad::BUTTON_Y + type_::BUTTON.line_height + 2.0 * stroke::BORDER;
    near(button_h, 42.04, 1e-3, "computed button height");
    near(
        rect(&rt, keys::SIGNIN_SUBMIT)[3],
        button_h,
        0.5,
        "sign-in button height",
    );
    // `.lede { max-width: 42ch }`.
    let lede = rect(&rt, keys::SIGNIN_LEDE);
    assert!(
        lede[2] <= lede_max_w() + 0.5,
        "lede width {} exceeds 42ch ({})",
        lede[2],
        lede_max_w()
    );
    let rt = signed_in();
    near(rect(&rt, "topbar")[3], 56.0, 0.5, "topbar height");
}

#[test]
fn filter_bar_buttons_are_the_filter_height() {
    let mut rt = signed_in();
    rt.set_viewport((1280.0, 2400.0), 1.0);
    rt.state.go(Screen::Gallery);
    refresh(&mut rt);
    near(
        rect(&rt, "filter-apply")[3],
        size::FILTER_H,
        0.5,
        "filter-apply height",
    );
    near(
        rect(&rt, "filter-clear")[3],
        size::FILTER_H,
        0.5,
        "filter-clear height",
    );
    near(
        rect(&rt, "filter-input")[3],
        size::FILTER_H,
        0.5,
        "filter-input height",
    );
}

#[test]
fn stacked_gallery_alerts_collapse_to_one_gap() {
    let mut rt = signed_in();
    rt.set_viewport((1280.0, 2400.0), 1.0);
    rt.state.go(Screen::Gallery);
    refresh(&mut rt);
    let a = rect(&rt, "alert-success");
    let b = rect(&rt, "alert-error");
    near(
        b[1] - (a[1] + a[3]),
        margin::ALERT,
        0.5,
        "gap between stacked alerts",
    );
}

// F2
#[test]
fn reselecting_profile_drops_stale_errors_and_notices() {
    let mut rt = signed_in();
    click(&mut rt, keys::NAV_PROFILE);
    rt.state.profile_name.replace_text("Al");
    refresh(&mut rt);
    click(&mut rt, keys::PROFILE_SAVE);
    assert!(rt.find("profile-name-error").is_some(), "name error shown");
    click(&mut rt, keys::NAV_PROFILE);
    assert!(
        rt.find("profile-name-error").is_none(),
        "stale error cleared"
    );
    assert!(rt.find(keys::PROFILE_NOTICE).is_none());
    assert_eq!(rt.state.profile_name.text, "Jekyll Hyde", "form reloaded");

    click(&mut rt, keys::PROFILE_SAVE);
    assert!(
        rt.find(keys::PROFILE_NOTICE).is_some(),
        "saved notice shown"
    );
    click(&mut rt, keys::NAV_PROFILE);
    assert!(
        rt.find(keys::PROFILE_NOTICE).is_none(),
        "stale notice cleared"
    );
}

// F3
#[test]
fn leaving_profile_drops_typed_passwords() {
    let mut rt = signed_in();
    rt.set_viewport((1280.0, 1400.0), 1.0);
    refresh(&mut rt);
    click(&mut rt, keys::NAV_PROFILE);
    click(&mut rt, keys::PASSWORD_OLD);
    type_text(&mut rt, "typed-old");
    click(&mut rt, keys::PASSWORD_NEW);
    type_text(&mut rt, "typed-new");
    assert_eq!(secret_text(&rt.state.old_password), "typed-old");
    assert_eq!(secret_text(&rt.state.new_password), "typed-new");
    click(&mut rt, keys::NAV_DASHBOARD);
    click(&mut rt, keys::NAV_PROFILE);
    assert!(rt.state.old_password.is_empty(), "old password cleared");
    assert!(rt.state.new_password.is_empty(), "new password cleared");
}

// F4
#[test]
fn password_fields_hold_secret_inputs() {
    fn secret(_: &SecretInput) {}
    let rt = boot();
    // Compile-time proof: the three password fields are `SecretInput`, not `TextEdit`.
    secret(&rt.state.password);
    secret(&rt.state.old_password);
    secret(&rt.state.new_password);
    assert!(rt.state.password.is_single_line());
    let tree = rt.accessibility_json();
    let node = a11y_node(&tree, keys::SIGNIN_PASSWORD).expect("password node");
    let role = node.get("role").and_then(|v| v.as_str()).unwrap_or("");
    assert!(
        role.to_ascii_lowercase().contains("password"),
        "password field role is {role:?}: {node:?}"
    );
}

// T1
#[test]
fn collapsed_rail_survives_a_compact_resize() {
    let mut rt = signed_in();
    click(&mut rt, keys::RAIL_TOGGLE);
    near(
        rect(&rt, keys::RAIL)[2],
        size::RAIL_COLLAPSED_W,
        1.0,
        "collapsed",
    );
    rt.set_viewport((800.0, 900.0), 1.0);
    refresh(&mut rt);
    near(
        rect(&rt, keys::RAIL)[2],
        800.0,
        1.0,
        "compact rail spans the window",
    );
    rt.set_viewport(WIDE, 1.0);
    refresh(&mut rt);
    assert!(rt.state.rail_collapsed);
    near(
        rect(&rt, keys::RAIL)[2],
        size::RAIL_COLLAPSED_W,
        1.0,
        "still collapsed",
    );
}

// T2
#[test]
fn a_stored_collapsed_rail_applies_on_the_first_frame() {
    fn collapsed_app() -> App {
        let mut prefs = Prefs::memory();
        prefs.set(RAIL_PREF, RAIL_COLLAPSED).expect("memory prefs");
        let mut app = App::with(Box::new(MockBackend::default()), prefs);
        app.sign_in_sample();
        app
    }
    let rt = boot_first_frame(collapsed_app, WIDE);
    assert!(rt.state.rail_collapsed);
    near(
        rect(&rt, keys::RAIL)[2],
        size::RAIL_COLLAPSED_W,
        1.0,
        "first-frame rail",
    );
}

// T3
#[test]
fn keyboard_tab_order_activation_and_escape() {
    let mut rt = boot();
    press(&mut rt, Key::Tab);
    assert_eq!(focused_key(&rt).as_deref(), Some(keys::SIGNIN_EMAIL));
    type_text(&mut rt, "admin@example.com");
    press(&mut rt, Key::Tab);
    assert_eq!(focused_key(&rt).as_deref(), Some(keys::SIGNIN_PASSWORD));
    type_text(&mut rt, "wrong");
    press(&mut rt, Key::Tab);
    assert_eq!(focused_key(&rt).as_deref(), Some(keys::SIGNIN_SUBMIT));
    press_mods(&mut rt, Key::Tab, true);
    assert_eq!(
        focused_key(&rt).as_deref(),
        Some(keys::SIGNIN_PASSWORD),
        "Shift+Tab goes back"
    );
    press(&mut rt, Key::Tab);

    // Enter on the focused button submits (wrong password: the error shows).
    press_mods(&mut rt, Key::Enter, false);
    assert_eq!(rt.state.screen, Screen::SignIn);
    assert!(
        rt.find(keys::SIGNIN_ERROR).is_some(),
        "Enter activated submit"
    );

    // Space on the focused button submits too.
    rt.state.password.replace_str("password");
    refresh(&mut rt);
    assert_eq!(focused_key(&rt).as_deref(), Some(keys::SIGNIN_SUBMIT));
    press_mods(&mut rt, Key::Text(" ".into()), false);
    assert_eq!(rt.state.screen, Screen::Dashboard, "Space activated submit");

    // Escape closes the toast.
    rt.state.go(Screen::Gallery);
    refresh(&mut rt);
    assert!(rt.find("toast").is_some());
    press_mods(&mut rt, Key::Escape, false);
    assert!(!rt.state.gallery_toast, "Escape dismissed the toast");
    assert!(rt.find("toast").is_none());
}

// T7
#[test]
fn narrow_sign_in_fits_the_window() {
    let rt = boot_at((480.0, 900.0));
    let panel = rect(&rt, "focused-panel");
    assert!(
        panel[2] <= 480.0 - size::FOCUSED_GUTTER + 0.5,
        "focused panel {} wider than the window minus its 2rem gutter",
        panel[2]
    );
    assert!(panel[0] >= 0.0 && panel[0] + panel[2] <= 480.0);
}

// T8
#[test]
fn signing_out_and_in_again_starts_a_clean_profile() {
    let mut rt = signed_in();
    click(&mut rt, keys::NAV_PROFILE);
    rt.state.profile_name.replace_text("Al");
    refresh(&mut rt);
    click(&mut rt, keys::PROFILE_SAVE);
    assert!(rt.find("profile-name-error").is_some());
    click(&mut rt, keys::SIGN_OUT);
    rt.state.email.replace_text("admin@example.com");
    rt.state.password.replace_str("password");
    refresh(&mut rt);
    click(&mut rt, keys::SIGNIN_SUBMIT);
    assert_eq!(rt.state.screen, Screen::Dashboard);
    assert!(
        rt.state.profile_errors.is_empty(),
        "no stale profile errors"
    );
    assert!(rt.state.profile_notice.is_none() && rt.state.password_notice.is_none());
    click(&mut rt, keys::NAV_PROFILE);
    assert!(rt.find("profile-name-error").is_none());
    assert!(rt.find(keys::PROFILE_NOTICE).is_none());
    assert_eq!(rt.state.profile_name.text, "Jekyll Hyde", "fields reloaded");
    assert_eq!(rt.state.profile_email.text, "admin@example.com");
}

/// Presses Tab until `key` has focus (at most 60 stops).
fn tab_to(rt: &mut Runtime<App>, key: &str) {
    for _ in 0..60 {
        if focused_key(rt).as_deref() == Some(key) {
            return;
        }
        press(rt, Key::Tab);
    }
    panic!("Tab never reached {key:?}");
}

// F-A
#[test]
fn return_presses_the_rail_toggle_and_the_toast_dismiss() {
    let mut rt = signed_in();
    tab_to(&mut rt, keys::RAIL_TOGGLE);
    press_mods(&mut rt, Key::Enter, false);
    assert!(rt.state.rail_collapsed, "Return collapsed the rail");

    rt.state.go(Screen::Gallery);
    refresh(&mut rt);
    tab_to(&mut rt, "toast-dismiss");
    press_mods(&mut rt, Key::Enter, false);
    assert!(!rt.state.gallery_toast, "Return dismissed the toast");
    assert!(rt.find("toast").is_none());
}
