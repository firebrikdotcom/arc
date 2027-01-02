//! Phone-size flows through the headless Rune runtime: touch taps, safe-area and keyboard
//! insets, Android Back, touch-target sizes and the accessibility audit.

use crate::backend::MockBackend;
use crate::model::{App, Screen};
use crate::{keys, spec};
use arc_mobile_rune::shell::{SCROLL_KEY, SHELL_KEY};
use arc_mobile_rune::touch::MIN_TARGET;
use arc_mobile_rune::workbench::Palette;
use rune::prefs::Prefs;
use rune::{
    A11yAuditOptions, AppSpec, ElementInfo, Env, Key, KeyEvent, Runtime, SecretInput, TouchPhase,
    Tx,
};

const DT: f64 = 1.0 / 60.0;
/// An iPhone-size portrait screen, with its status bar / notch and home indicator insets.
const PHONE: (f32, f32) = (390.0, 844.0);
const PHONE_SAFE: [f32; 4] = [59.0, 0.0, 34.0, 0.0];
/// The same phone in landscape: cutouts on both sides.
const LANDSCAPE: (f32, f32) = (844.0, 390.0);
const LANDSCAPE_SAFE: [f32; 4] = [0.0, 47.0, 21.0, 47.0];
/// A small Android phone.
const SMALL: (f32, f32) = (360.0, 800.0);
const SMALL_SAFE: [f32; 4] = [24.0, 0.0, 48.0, 0.0];
const TABLET: (f32, f32) = (1024.0, 1366.0);
const TABLET_SAFE: [f32; 4] = [24.0, 0.0, 20.0, 0.0];
/// A typical soft keyboard height on a 390 pt phone.
const KEYBOARD: f32 = 336.0;

fn fresh() -> App {
    App::with(Box::new(MockBackend::default()), Prefs::memory())
}

/// The real `spec()` (fonts, view, Back handler) from fresh state, with touch input.
fn boot_with(size: (f32, f32), safe: [f32; 4]) -> Runtime<App> {
    let s = AppSpec::<App> {
        init: fresh,
        ..spec()
    };
    let mut rt = rune::App::new(s).headless_runtime(size, Env::new(false, 1.0));
    rt.set_safe_area(safe);
    rt.set_touch_controls(true);
    rt.frame(0.0);
    rt.frame(DT);
    rt
}

fn boot() -> Runtime<App> {
    boot_with(PHONE, PHONE_SAFE)
}

fn settle(rt: &mut Runtime<App>) {
    rt.frame(DT);
    rt.settle_all();
    rt.frame(DT);
}

fn refresh(rt: &mut Runtime<App>) {
    rt.invalidate();
    settle(rt);
}

/// A finger tap at the centre of the element keyed `key`.
fn tap(rt: &mut Runtime<App>, key: &str) {
    let (x, y) = rt
        .find(key)
        .unwrap_or_else(|| panic!("missing element keyed {key:?}"));
    let t = next_touch_time();
    rt.touch(1, TouchPhase::Started, x, y, t);
    rt.frame(DT);
    // A short tap: well under the long-press delay.
    rt.touch(1, TouchPhase::Ended, x, y, t + 0.05);
    settle(rt);
}

/// Touch timestamps in seconds, increasing across taps (and far apart, so no two taps read as
/// a double tap).
fn next_touch_time() -> f64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(1);
    N.fetch_add(1, Ordering::Relaxed) as f64 * 10.0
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

fn shown(rt: &Runtime<App>, key: &str) -> String {
    let e = info(rt, key);
    e.text.or(e.label).unwrap_or_default()
}

fn rect(rt: &Runtime<App>, key: &str) -> [f32; 4] {
    rt.presented(key)
        .unwrap_or_else(|| panic!("{key:?} not presented"))
        .0
}

fn focused_key(rt: &Runtime<App>) -> Option<String> {
    rt.elements()
        .into_iter()
        .find(|e| e.focused && !e.exiting)
        .and_then(|e| e.key)
}

fn secret_text(s: &SecretInput) -> String {
    s.expose_secret(str::to_string)
}

fn near(actual: f32, expected: f32, tol: f32, what: &str) {
    assert!(
        (actual - expected).abs() <= tol,
        "{what}: expected {expected} (+/- {tol}), got {actual}"
    );
}

fn signed_in() -> Runtime<App> {
    let mut rt = boot();
    rt.state.sign_in_sample();
    refresh(&mut rt);
    assert_eq!(rt.state.screen, Screen::Dashboard);
    rt
}

#[test]
fn touch_sign_in_shows_the_error_then_reaches_the_dashboard() {
    let mut rt = boot();
    assert!(rt.find("focused-panel").is_some());
    tap(&mut rt, keys::SIGNIN_EMAIL);
    assert_eq!(focused_key(&rt).as_deref(), Some(keys::SIGNIN_EMAIL));
    type_text(&mut rt, "admin@example.com");
    tap(&mut rt, keys::SIGNIN_PASSWORD);
    type_text(&mut rt, "wrong");
    tap(&mut rt, keys::SIGNIN_SUBMIT);
    assert_eq!(rt.state.screen, Screen::SignIn);
    assert_eq!(shown(&rt, keys::SIGNIN_ERROR), "Invalid credentials");
    assert!(
        rt.state.password.is_empty(),
        "the rejected password is dropped"
    );

    tap(&mut rt, keys::SIGNIN_PASSWORD);
    type_text(&mut rt, "password");
    tap(&mut rt, keys::SIGNIN_SUBMIT);
    assert_eq!(rt.state.screen, Screen::Dashboard);
    assert!(rt.find("metric-grid").is_some());
    assert_eq!(shown(&rt, keys::USER_NAME), "Jekyll Hyde");
}

#[test]
fn next_on_the_email_field_moves_to_the_password_and_go_submits() {
    let mut rt = boot();
    tap(&mut rt, keys::SIGNIN_EMAIL);
    type_text(&mut rt, "admin@example.com");
    press(&mut rt, Key::Enter);
    assert_eq!(focused_key(&rt).as_deref(), Some(keys::SIGNIN_PASSWORD));
    assert_eq!(rt.state.screen, Screen::SignIn, "Next does not submit");
    type_text(&mut rt, "password");
    assert_eq!(secret_text(&rt.state.password), "password");
    press(&mut rt, Key::Enter);
    settle(&mut rt);
    assert_eq!(rt.state.screen, Screen::Dashboard, "Go submitted");
}

#[test]
fn the_shell_pads_the_safe_area_with_the_light_canvas() {
    for (size, safe) in [(PHONE, PHONE_SAFE), (LANDSCAPE, LANDSCAPE_SAFE)] {
        for signed in [false, true] {
            let mut rt = boot_with(size, safe);
            if signed {
                rt.state.sign_in_sample();
                refresh(&mut rt);
            }
            let shell = info(&rt, SHELL_KEY);
            assert_eq!(
                shell.fill,
                Palette::get().canvas,
                "status bar band is the canvas"
            );
            near(shell.rect[3], size.1, 0.5, "root fills the screen");
            let s = rect(&rt, SCROLL_KEY);
            near(s[0], safe[3], 0.5, "viewport left");
            near(s[1], safe[0], 0.5, "viewport top");
            near(s[0] + s[2], size.0 - safe[1], 0.5, "viewport right");
            near(s[1] + s[3], size.1 - safe[2], 0.5, "viewport bottom");
        }
    }
}

#[test]
fn phones_stack_the_rail_above_the_topbar() {
    for (size, safe) in [(PHONE, PHONE_SAFE), (LANDSCAPE, LANDSCAPE_SAFE)] {
        let mut rt = boot_with(size, safe);
        rt.state.sign_in_sample();
        refresh(&mut rt);
        assert!(
            rt.find("rail-toggle").is_none(),
            "no rail toggle on a phone"
        );
        let rail = rect(&rt, "rail");
        let top = rect(&rt, "topbar");
        assert!(
            rail[1] + rail[3] <= top[1] + 0.5,
            "rail {rail:?} above topbar {top:?}"
        );
        near(
            rail[2],
            size.0 - safe[1] - safe[3],
            1.0,
            "rail spans the usable width",
        );
        let d = rect(&rt, keys::NAV_DASHBOARD);
        let p = rect(&rt, keys::NAV_PROFILE);
        near(d[1], p[1], 0.5, "two navigation columns");
        assert!(p[0] > d[0] + d[2] - 0.5);
    }
    let rt = signed_in();
    let m0 = rect(&rt, "metric-0");
    let m1 = rect(&rt, "metric-1");
    near(m1[0], m0[0], 0.5, "one metric column on a portrait phone");
    assert!(m1[1] >= m0[1] + m0[3] - 0.5);
}

#[test]
fn tablets_keep_the_wide_workbench() {
    let mut rt = boot_with(TABLET, TABLET_SAFE);
    rt.state.sign_in_sample();
    refresh(&mut rt);
    assert!(rt.find("rail-toggle").is_some());
    assert!(rt.find(SCROLL_KEY).is_none());
    let rail = rect(&rt, "rail");
    near(rail[1], TABLET_SAFE[0], 0.5, "rail below the status bar");
    let toggle = rect(&rt, "rail-toggle");
    assert!(toggle[2] >= MIN_TARGET - 0.01 && toggle[3] >= MIN_TARGET - 0.01);
}

/// Every screen size the touch audits run at.
const TOUCH_SIZES: [((f32, f32), [f32; 4]); 4] = [
    (PHONE, PHONE_SAFE),
    (SMALL, SMALL_SAFE),
    (LANDSCAPE, LANDSCAPE_SAFE),
    (TABLET, TABLET_SAFE),
];

/// Every control a finger can press is at least `MIN_TARGET` in both directions, in every scene
/// at every size. Rune's own audit (`SmallTarget`) checks every enabled, visible focusable or
/// pressable hit box (it skips disabled controls itself); the second check walks every focusable
/// element, on screen or scrolled out of view.
#[test]
fn every_control_is_touch_sized_in_every_scene() {
    let audit = A11yAuditOptions::new().min_target_size(MIN_TARGET);
    let mut failures = Vec::new();
    for (size, safe) in TOUCH_SIZES {
        for (name, apply) in spec().scenes {
            let mut rt = boot_with(size, safe);
            apply(&mut rt.state);
            refresh(&mut rt);
            let at = format!("{name} at {}x{}", size.0, size.1);
            for issue in rt.a11y_audit_with(&audit) {
                failures.push(format!(
                    "{at}: {:?} {:?} {} ({})",
                    issue.rule, issue.key, issue.role, issue.detail
                ));
            }
            let mut checked = 0;
            for e in rt.elements() {
                if !e.focusable || e.disabled || e.exiting || e.inert {
                    continue;
                }
                checked += 1;
                let [_, _, w, h] = e.rect;
                if w < MIN_TARGET - 0.01 || h < MIN_TARGET - 0.01 {
                    failures.push(format!("{at}: {:?} ({}) is {w}x{h}", e.key, e.role));
                }
            }
            assert!(checked > 0, "{at}: no controls found");
        }
    }
    assert!(
        failures.is_empty(),
        "controls below {MIN_TARGET} pt:\n{}",
        failures.join("\n")
    );
}

#[test]
fn the_home_crumb_starts_at_the_content_edge() {
    let mut rt = signed_in();
    tap(&mut rt, keys::NAV_PROFILE);
    let head = rect(&rt, "page-head");
    let home = rt
        .elements()
        .into_iter()
        .find(|e| e.text.as_deref() == Some("Home") && !e.exiting)
        .expect("the Home crumb's text");
    near(home.rect[0], head[0], 0.5, "Home text x vs page head x");
    let target = rect(&rt, keys::CRUMB_HOME);
    assert!(target[2] >= MIN_TARGET - 0.01, "Home target {target:?}");
}

#[test]
fn a_focused_field_stays_above_the_keyboard() {
    let mut rt = signed_in();
    tap(&mut rt, keys::NAV_PROFILE);
    assert_eq!(rt.state.screen, Screen::Profile);
    // The keyboard opens after the tap that focuses the field, as on a device.
    tap(&mut rt, keys::PROFILE_EMAIL);
    assert_eq!(focused_key(&rt).as_deref(), Some(keys::PROFILE_EMAIL));
    let before = rect(&rt, keys::PROFILE_EMAIL);
    assert!(
        before[1] + before[3] > PHONE.1 - KEYBOARD,
        "precondition: the field {before:?} starts where the keyboard will cover it"
    );
    rt.set_keyboard_inset(KEYBOARD);
    settle(&mut rt);
    let s = rect(&rt, SCROLL_KEY);
    near(
        s[1] + s[3],
        PHONE.1 - KEYBOARD,
        0.5,
        "viewport ends at the keyboard",
    );
    let f = rect(&rt, keys::PROFILE_EMAIL);
    assert!(
        f[1] + f[3] <= PHONE.1 - KEYBOARD + 0.5,
        "email field {f:?} is under the keyboard"
    );
    assert!(
        f[1] >= PHONE_SAFE[0] - 0.5,
        "email field {f:?} is under the status bar"
    );
}

/// With the keyboard open, a drag that starts outside the fields scrolls the sign-in form and
/// leaves the keyboard open, so everything under it can be reached.
#[test]
fn sign_in_scrolls_under_an_open_keyboard() {
    let mut rt = boot();
    tap(&mut rt, keys::SIGNIN_EMAIL);
    rt.set_keyboard_inset(KEYBOARD);
    settle(&mut rt);
    let visible_bottom = PHONE.1 - KEYBOARD;
    let mark = |rt: &Runtime<App>| {
        let e = rt
            .elements()
            .into_iter()
            .find(|e| !e.exiting && e.text.as_deref().is_some_and(|t| t.contains("INSTRUMENT")));
        e.expect("the build mark").rect
    };
    let before = mark(&rt);
    assert!(
        before[1] + before[3] > visible_bottom,
        "precondition: the end of the form {before:?} starts under the keyboard"
    );

    // Drag up from the lede: plain text, outside both fields.
    let (x, y) = rt.find(keys::SIGNIN_LEDE).expect("lede");
    let t = next_touch_time();
    rt.touch(1, TouchPhase::Started, x, y, t);
    rt.frame(DT);
    for i in 1..=20 {
        let i = i as f32;
        rt.touch(
            1,
            TouchPhase::Moved,
            x,
            y - 15.0 * i,
            t + 0.016 * f64::from(i),
        );
        rt.frame(DT);
    }
    rt.touch(1, TouchPhase::Ended, x, y - 300.0, t + 0.5);
    settle(&mut rt);

    assert!(
        !rt.take_keyboard_dismiss_request(),
        "the drag asked to close the keyboard"
    );
    assert_eq!(
        focused_key(&rt).as_deref(),
        Some(keys::SIGNIN_EMAIL),
        "the field keeps focus"
    );
    let after = mark(&rt);
    assert!(
        after[1] + after[3] <= visible_bottom + 0.5,
        "the end of the form {after:?} is still under the keyboard"
    );
}

/// Runs the app's real `on_key` with Back (Escape) on the current state: `true` keeps the app.
fn back_consumed(rt: &mut Runtime<App>) -> bool {
    let on_key = spec().on_key.expect("the app handles Back");
    let back = KeyEvent {
        key: Key::Escape,
        mods: Default::default(),
    };
    on_key(&mut rt.state, &back, &mut Tx::default())
}

#[test]
fn back_blurs_a_field_then_returns_to_the_dashboard() {
    let mut rt = signed_in();
    tap(&mut rt, keys::NAV_PROFILE);
    tap(&mut rt, keys::PROFILE_NAME);
    assert_eq!(focused_key(&rt).as_deref(), Some(keys::PROFILE_NAME));
    press(&mut rt, Key::Escape);
    assert_eq!(
        rt.state.screen,
        Screen::Profile,
        "the first Back only blurs the field"
    );
    assert!(focused_key(&rt).is_none() || !info(&rt, keys::PROFILE_NAME).focused);
    press(&mut rt, Key::Escape);
    settle(&mut rt);
    assert_eq!(rt.state.screen, Screen::Dashboard, "Back from Profile");

    tap(&mut rt, keys::NAV_SETTINGS);
    press(&mut rt, Key::Escape);
    settle(&mut rt);
    assert_eq!(rt.state.screen, Screen::Dashboard, "Back from Settings");

    // The gallery's toast takes the first Back; the second returns to the dashboard.
    rt.state.go(Screen::Gallery);
    refresh(&mut rt);
    assert!(rt.find("toast").is_some());
    press(&mut rt, Key::Escape);
    settle(&mut rt);
    assert!(
        !rt.state.gallery_toast,
        "the first Back dismissed the toast"
    );
    assert_eq!(rt.state.screen, Screen::Gallery);
    press(&mut rt, Key::Escape);
    settle(&mut rt);
    assert_eq!(rt.state.screen, Screen::Dashboard, "Back from the gallery");

    // Through the app's handler: nested pages consume Back, top-level pages do not, so
    // Android leaves the app from the dashboard and sign in.
    for (screen, consumed) in [
        (Screen::Profile, true),
        (Screen::Settings, true),
        (Screen::Gallery, true),
        (Screen::Dashboard, false),
    ] {
        rt.state.go(screen);
        refresh(&mut rt);
        assert_eq!(back_consumed(&mut rt), consumed, "Back on {screen:?}");
        if consumed {
            assert_eq!(rt.state.screen, Screen::Dashboard, "Back from {screen:?}");
        }
    }
    rt.state.sign_out();
    refresh(&mut rt);
    assert!(!back_consumed(&mut rt), "Back on sign in");
    assert_eq!(rt.state.screen, Screen::SignIn);
    press(&mut rt, Key::Escape);
    assert_eq!(rt.state.screen, Screen::SignIn);
}

/// Preview insets are for `--snap` only: with the variables set, a test run of the shell
/// checks sees the runtime's insets, not the environment's.
#[test]
fn preview_env_vars_do_not_reach_tests() {
    if std::env::var_os("ARC_MOBILE_PREVIEW_INSETS").is_some() {
        return; // the child run below
    }
    let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "flows::the_shell_pads_the_safe_area_with_the_light_canvas",
            "--test-threads=1",
            "--quiet",
        ])
        .env("ARC_MOBILE_PREVIEW_INSETS", "100,30,200,30")
        .env("ARC_MOBILE_PREVIEW_KEYBOARD", "400")
        .status()
        .expect("run the shell test again");
    assert!(status.success(), "the preview variables changed a test run");
}

#[test]
fn profile_validates_saves_and_changes_the_password_at_phone_size() {
    let mut rt = signed_in();
    tap(&mut rt, keys::NAV_PROFILE);
    rt.state.profile_name.replace_text("Al");
    refresh(&mut rt);
    tap(&mut rt, keys::PROFILE_SAVE);
    assert_eq!(
        shown(&rt, "profile-name-error"),
        "Name must be 3 to 45 characters."
    );
    rt.state.profile_name.replace_text("Henry Jekyll");
    refresh(&mut rt);
    tap(&mut rt, keys::PROFILE_SAVE);
    assert_eq!(shown(&rt, keys::PROFILE_NOTICE), "Profile saved.");
    assert_eq!(shown(&rt, keys::USER_NAME), "Henry Jekyll");

    rt.state.old_password.replace_str("not-it");
    rt.state.new_password.replace_str("secret1");
    refresh(&mut rt);
    rt.state.change_password();
    refresh(&mut rt);
    assert_eq!(shown(&rt, "password-failure"), "Invalid credentials");
    rt.state.old_password.replace_str("password");
    rt.state.new_password.replace_str("secret1");
    rt.state.change_password();
    refresh(&mut rt);
    assert_eq!(shown(&rt, keys::PASSWORD_NOTICE), "Password changed.");
    assert!(rt.state.old_password.is_empty() && rt.state.new_password.is_empty());
}

#[test]
fn sign_out_clears_passwords_and_ends_the_session() {
    let mut rt = signed_in();
    tap(&mut rt, keys::NAV_PROFILE);
    rt.state.old_password.replace_str("typed-old");
    rt.state.new_password.replace_str("typed-new");
    refresh(&mut rt);
    tap(&mut rt, keys::SIGN_OUT);
    assert_eq!(rt.state.screen, Screen::SignIn);
    assert!(rt.state.user.is_none());
    assert!(rt.state.old_password.is_empty() && rt.state.new_password.is_empty());
    assert!(rt.find(keys::SIGNIN_SUBMIT).is_some() && rt.find("rail").is_none());
    rt.state.go(Screen::Profile);
    assert_eq!(rt.state.screen, Screen::SignIn, "the session really ended");
}

#[test]
fn every_scene_passes_the_accessibility_audit_on_phones_and_tablets() {
    let mut failures = Vec::new();
    for (size, safe) in [
        (PHONE, PHONE_SAFE),
        (LANDSCAPE, LANDSCAPE_SAFE),
        (TABLET, TABLET_SAFE),
    ] {
        for (name, apply) in spec().scenes {
            let mut rt = boot_with(size, safe);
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

#[test]
fn the_android_manifest_matches_the_library() {
    let manifest = include_str!("../AndroidManifest.xml");
    for needle in [
        r#"package="com.firebrik.arc.mobile""#,
        r#"android:minSdkVersion="26""#,
        r#"android:theme="@android:style/Theme.DeviceDefault.NoActionBar""#,
        r#"android:windowSoftInputMode="adjustNothing""#,
        r#"android:name="dev.rune.RuneActivity""#,
        r#"android:name="dev.rune.lib_name""#,
        r#"android:value="arc_mobile_workbench""#,
    ] {
        assert!(
            manifest.contains(needle),
            "AndroidManifest.xml lacks {needle}"
        );
    }
    assert!(
        !manifest.contains("android.permission.INTERNET"),
        "the mock backend needs no network"
    );
    assert_eq!(crate::PREFS_APP_ID, "com.firebrik.arc.mobile");
}
