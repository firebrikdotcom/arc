# Workbench on Mobile (Rune, preview)

`crates/arc-mobile-rune` brings the admin Workbench design system to Android and iOS apps built with [Rune](https://github.com/anomalyco/rune). It is a thin layer over [`arc-desktop-rune`](desktop-rune.md): the tokens, components and layouts are that crate's, so a phone shows the same square corners, dark borders, amber primary and ink rail as the web and desktop Workbench. `arc-desktop-rune` holds the shared Workbench tokens and components; the name reflects its first target.

This is a preview. The crate is a library of mobile shells and helpers. A sample app in `app/` uses it for sign in, the dashboard, profile and settings against the same in-memory mock backend as the desktop sample. It does not talk to a running Arc server and does not sync. It stores two things on the device: the rail preference and, on Android and iOS only, the session (a token, the sign-in time and the account email) in the platform's credential store. The password is never stored; see [Staying signed in](#staying-signed-in).

## Layout

`crates/arc-mobile-rune` is its own Cargo workspace; the root workspace excludes it, so Rune is never part of the main workspace build or the server image. The `arc-mobile-rune` CI job builds, lints and tests it, and the Security workflow audits its lockfile.

| Path | Purpose |
|---|---|
| `crates/arc-mobile-rune/src` | The library: `MobileUi`, `Insets`, the touch target, the shells and Back handling |
| `crates/arc-mobile-rune/tests/rune_pin.rs` | Fails when the Rune revision differs from `arc-desktop-rune`'s |
| `crates/arc-mobile-rune/app` | Sample app (package `arc-mobile-workbench`): Android `cdylib`, desktop preview binary, `AndroidManifest.xml`, phone-size flow tests |
| `crates/arc-mobile-rune/app/ios` | How to bundle the sample for iOS |

The library depends on `../arc-desktop-rune` by path and re-exports it (`arc_mobile_rune::workbench`, plus `components`, `data`, `layout`, `tokens`, `Ui`, `FONTS`, `FAMILIES` and the rest), so an app needs one dependency. Both crates pin the same Rune revision; two revisions would put two `rune` crates in one build. The crate needs Rust 1.99 or newer.

The sample's state, validation, mock backend, element keys and the dashboard, profile, settings and gallery pages are the desktop sample's files, included with `#[path]`. The mobile sample owns only its shell, sign in, root view, session handling (`app/src/session.rs`) and tests, so a change to the desktop sample also reaches the mobile build, and the `arc-mobile-rune` CI job checks it.

## What it adds

- **`MobileUi::frame(cx)`**: call it at the top of the root view instead of `Ui::frame`. It sets the Workbench focus ring and returns a `Ui` sized to the usable area (the window minus the safe area), plus the `Insets`.
- **Touch targets**: `touch::MIN_TARGET` is 48 pt on Android (Material) and 44 pt on iOS (Apple); host builds use 48, so tests check the stricter value. `MobileUi` puts it in `Ui::min_target`, and buttons, links, breadcrumbs, rail links, the rail toggle, fields and the toast's Dismiss grow to it. Rune has no hit slop, so the control itself is that large.
- **Safe area and keyboard**: `Insets` reads `Cx::safe_area()` and `Cx::keyboard_inset()`. The shells keep content clear of the status bar, cutouts and home indicator, and end the scroll viewport above the soft keyboard. When the keyboard opens, Rune scrolls the focused field's caret into view, and the viewport's scroll margin keeps the whole field above the keyboard. On a tablet the wide shell shrinks above the keyboard too, but has no drag to dismiss it.
- **Shells**: `shell::mobile_workbench` (signed in) and `shell::mobile_focused` (sign in). The status bar band is the light canvas on every screen; apps must ask for dark bar icons, as the sample does in `app()`: iOS takes `StatusBarStyle::Dark`, and Android takes `AppHandle::set_color_scheme(ColorScheme::Light)`, because it otherwise shows white icons when the phone is in dark mode. With the keyboard open, a drag scrolls the page and the keyboard stays; dragging down across the keyboard's top edge pulls it away.
- **Android Back**: Rune maps Back to Escape. It first blurs a focused field, and on the sample's gallery page it first dismisses the toast; `back::back_to` in `AppSpec::on_key` then returns from a nested page to the dashboard. On the dashboard and sign in, Back leaves the app.
- **Virtual keyboard hints**: email fields show the email keyboard, and `FieldSpec::enter_key` sets the Enter key label. The sample's sign in shows Next on the email field (it moves to the password) and Go on the password field. Rune does not expose these hints to headless tests, so the tests cover only what Next and Go do.

Touch target size and the safe-area behaviour have no stylesheet counterpart, so `token_parity.rs` does not guard them.

| Usable width | Layout |
|---|---|
| 520 pt and below (a phone in portrait) | Rail stacked above the topbar with two navigation columns, one metric column, stacked page head, 3 pt panel shadow |
| 521 to 850 pt (most phones in landscape) | Rail stacked above the topbar, two metric columns |
| Over 850 pt (tablets, and large phones in landscape) | Desktop layout: the rail beside the content, with the collapse toggle |

## Use it from git

The crate is not on crates.io: it is `publish = false`, and crates.io refuses crates with git-only dependencies such as Rune. An app outside this repository depends on it through git:

```toml
[lib]
crate-type = ["cdylib", "rlib"]   # Android loads the cdylib

[dependencies]
arc-mobile-rune = { git = "https://github.com/firebrikdotcom/arc", tag = "vX.Y.Z" }
# or pin an exact commit instead:
# arc-mobile-rune = { git = "https://github.com/firebrikdotcom/arc", rev = "<commit>" }
rune = { git = "https://github.com/anomalyco/rune", rev = "770d5997031ed8b092f0b4903035e06f94d26528" }
```

```rust
use arc_mobile_rune::{FAMILIES, FONTS, MobileUi};

pub fn start() {
    rune::App::new(spec()).run();
}

rune::android_main!(start);   // expands to nothing off Android
```

- Pin a `tag` or `rev`. No tag up to `v0.13.1` contains the crate: until the next tag, pin a `rev`.
- `arc-desktop-rune` comes from the same checkout, and Rune at the revision pinned in both crates. Pin your own `rune` dependency to that revision too. The crate's `Cargo.lock` does not apply: the app's lockfile resolves the other dependencies.
- The app needs Rust 1.99 or newer. The first build downloads the Arc repository and compiles Rune from source.
- `rune android build` finds Rune's Kotlin host through `cargo metadata`, so it works with Rune as a git dependency. `app/src/lib.rs` shows the whole entry point, including the iOS embedding function.

## Run, snapshot and test

```sh
cd crates/arc-mobile-rune
cargo fetch                                        # once, online
cargo run --offline -p arc-mobile-workbench        # 390 x 844 preview window; admin@example.com / password
cargo build --offline -p arc-mobile-workbench
ARC_MOBILE_PREVIEW_INSETS=59,0,34,0 target/debug/arc-mobile-workbench --snap dashboard.png --scene dashboard --settle --size 390x844 --scale 3
cargo test --offline --workspace
```

Scenes: `signin`, `signin-error`, `dashboard`, `dashboard-collapsed` (the collapsed rail; wide layout only, so use `--size 1024x1366`), `profile`, `profile-saved`, `profile-invalid`, `settings` and `gallery`. A desktop host has no safe area or keyboard, so in headless renders on desktop builds (`--snap`, `--tree`) `ARC_MOBILE_PREVIEW_INSETS="top,right,bottom,left"` and `ARC_MOBILE_PREVIEW_KEYBOARD=<pt>` stand in for them (for example `59,0,34,0` for a notched phone in portrait, `0,47,21,47` in landscape). Tests and windowed runs ignore the variables; tests set insets with `Runtime::set_safe_area` and `Runtime::set_keyboard_inset`. Preferences stay in memory in headless runs or with `ARC_MOBILE_MEMORY_PREFS=1`; otherwise they use the namespace `com.firebrik.arc.mobile`.

The flow tests use touch input: sign in with taps, Next and Go, the stacked layout (390 x 844 and 844 x 390), safe-area padding, a focused field above a 336 pt keyboard, a drag that scrolls the sign-in form under that keyboard without closing it or moving focus, Back, profile and password forms and sign out at 390 x 844; the wide layout at 1024 x 1366; an accessibility audit of every scene at 390 x 844, 844 x 390 and 1024 x 1366; and a touch-target audit of every scene at 390 x 844, 360 x 800, 844 x 390 and 1024 x 1366. The touch audit runs Rune's `a11y_audit_with` with a 48 pt minimum (every enabled, visible focusable or pressable control; Rune skips disabled ones) and also checks every focusable element, scrolled out of view or not.

The session tests in `app/src/session.rs` use an in-memory credential store and build the app again over it to stand in for a relaunch. They check that a session survives closing the app and ends at sign out, that the stored value holds the token and not the password, that a refused token or a malformed entry is erased, and that a session has no time limit unless a lifetime is set.

## Android

Prerequisites (from Rune's `ANDROID.md`): the Android SDK (`ANDROID_HOME`, a platform and build-tools with `aapt2`, `d8`, `zipalign` and `apksigner`), the NDK (`ANDROID_NDK_LATEST_HOME` or `$ANDROID_HOME/ndk/*`), `kotlinc` and `keytool`, and the Rust targets. Rune packages the APK itself; there is no Gradle project.

```sh
rustup target add aarch64-linux-android x86_64-linux-android
cargo install --git https://github.com/anomalyco/rune --rev 770d5997031ed8b092f0b4903035e06f94d26528 rune-cli --locked
cd crates/arc-mobile-rune/app
rune android build --abi x86_64                    # emulator; --abi arm64-v8a for a device
rune android run --abi x86_64 && adb logcat -s Rune
```

`app/AndroidManifest.xml` follows Rune's `android-hello` example: package `com.firebrik.arc.mobile`, `minSdkVersion` 26, `targetSdkVersion` 35, a NoActionBar theme, `adjustNothing` (Rune handles the keyboard) and `dev.rune.lib_name` = `arc_mobile_workbench`. It has no `INTERNET` permission while the backend is the mock; an HTTP backend adds it, and on the emulator reaches the host at `10.0.2.2`.

## iOS

iOS builds need macOS and Xcode, and Rune's scripts, which are in the Rune repository rather than in the crate Cargo downloads. From a Rune checkout at the pinned revision:

```sh
rustup target add aarch64-apple-ios aarch64-apple-ios-sim
CARGO_TARGET_DIR=/path/to/arc/crates/arc-mobile-rune/target \
  scripts/ios-app --manifest-path /path/to/arc/crates/arc-mobile-rune/Cargo.toml \
  -p arc-mobile-workbench --bundle-id com.firebrik.arc.mobile --target sim --install
```

Not verified: no macOS machine was available. `CARGO_TARGET_DIR` matters because the script otherwise looks for the binary under the Rune checkout's `target/`. The deployment target defaults to iOS 15. To embed the app in a SwiftUI or UIKit host instead, add `staticlib` to the sample's `crate-type`, build an XCFramework with Rune's `scripts/ios-lib` and call `arc_mobile_workbench_create_view` from Rune's `RuneView` Swift package (see Rune's `IOS.md`). Call it on the main thread (otherwise Rune panics, which aborts across the C boundary). It returns an owned `UIView *` (+1 retain): take it with `Unmanaged<UIView>.fromOpaque(ptr).takeRetainedValue()` or release it with `rune_ios_view_destroy`.

## Verification status

| Check | Where | Result |
|---|---|---|
| Format, locked build, Clippy, tests on the host (Linux) | Locally on Rust 1.100.1 and 1.99.1; CI on 1.99 | Pass |
| `arc-desktop-rune` format, build, Clippy, tests (token parity included); desktop snapshots unchanged | Locally | Pass |
| Headless phone snapshots | Locally | Rendered and reviewed |
| `cargo clippy` of the library and the sample for `aarch64-linux-android` and `x86_64-linux-android` | Locally without an NDK; CI with the runner's NDK | Pass locally |
| Release APK for `arm64-v8a`: `rune android build --release --abi arm64-v8a`, install with `adb` | Locally, 2027-01-02 | Pass |
| Android device, by hand: the app opens; sign in by typing; with the keyboard open, a drag scrolls the sign-in form and the keyboard stays; dark status-bar icons; the session survives a force stop; after sign out it does not (checked on a build just before the final one) | Nothing Phone 3 (A024) in dark mode, 2027-01-02 | Pass |
| Android emulator, `x86_64` APK, tablet or landscape on a device | Not run | Not verified |
| iOS compile, Simulator or device | Not run (needs macOS and Xcode) | Not verified |

The device check covered only what the table lists, on one phone. Rotation, IME composition, autofill, TalkBack and the profile, settings and gallery pages were not checked on a device, and session expiry is covered by host tests only. The headless runtime cannot show device-only behaviour such as IME composition, autofill, real keyboard animation, edge-to-edge insets on a real cutout, rotation, TalkBack and VoiceOver, GPU backends or status-bar icon contrast. Further device runs may find issues that need a Rune update, which also moves `arc-desktop-rune`, since they share a pin.

## Staying signed in

The sample keeps the operator signed in when the app is closed and reopened. This is part of the sample (`app/src/session.rs`), not of the library: an app that wants it copies or adapts that file.

Signing in saves the session token and the sign-in time through `rune::credentials`, under the account's email. On iOS they go in the Keychain. On Android they are encrypted with a key held in the Android Keystore, and the result is kept in the app's private `SharedPreferences`; the email is part of the entry's name and is not encrypted. The app never stores the password. The desktop preview and headless runs do not persist the session.

Launch resumes the session. Signing out erases it, and so does a launch that finds it expired, malformed or refused by the backend. If the store fails or takes more than 2 seconds, the app opens on sign in and keeps the entry for the next launch.

A session lasts until sign out. To limit it, set `SESSION_LIFETIME` in `app/src/lib.rs`, for example `Some(Duration::from_secs(30 * 24 * 60 * 60))` for 30 days from sign in. Only launch checks the limit, so it does not sign out an app that is already open.

The manifest does not turn off Android Auto Backup, so a backup can include the encrypted entry and the account email, but not the Keystore key. Restored on another phone, the entry cannot be read and the app opens on sign in. A real app should exclude `dev.rune.credentials.v1.xml` from backup or set `android:allowBackup="false"`. On iOS, Keychain items can outlive the app, so a reinstall may resume the session (not tested).

A backend takes part by implementing `ResumableBackend` (`token` and `resume`). The mock uses a fixed token and starts each launch with the sample operator, so edits to the profile or password are lost when the app closes. An HTTP backend would return Arc's JWT and check it with `GET /api/v1/protected/profile`, and needs more than the trait offers today:

- `resume` answers only yes or no, and no erases the session, so it cannot tell a refused token from a server it could not reach. It also blocks launch.
- The token is saved only at sign in, so one renewed later is not kept.
- The server's own expiry applies too: Arc's JWT lasts 24 hours unless `JWT_EXPIRY_HOURS` changes it. The sample does not return a running app to sign in when its token expires.

## How this relates to `arc new --android`

[Your first Android app](android.md) is a different path. `arc new --android` creates a Kotlin app (Gradle, `cargo-ndk`) that owns its UI and calls an event store on the device (`arc-core`, `arc-stack`) through UniFFI bindings from [`arc-ffi`](ffi.md). `arc-mobile-rune` is a UI drawn in Rust by Rune, with no Gradle project and no Kotlin UI of its own, behind the same `Backend` seam as the desktop sample, meant to talk to an Arc server's JSON API. Neither depends on the other, and neither syncs data between a device and a server.

Use `arc new --android` for a native Android app with Arc's event store on the device. Use `arc-mobile-rune` for the Workbench look in one Rust codebase for Android and iOS. The toolchains overlap: the Android SDK, NDK and JDK serve both, and Rune also needs `kotlinc`.

## Backend seam

The sample uses the desktop sample's `Backend` trait and `MockBackend` (`crates/arc-desktop-rune/examples/workbench/backend.rs`): the mock signs in `admin@example.com` / `password`. The mobile sample wraps it in `RememberingBackend`, which also needs `ResumableBackend`; see [Staying signed in](#staying-signed-in). `backend.rs` documents how the calls map to Arc's JSON API (`POST /api/v1/login`, `GET` and `PATCH /api/v1/protected/profile`, `POST /api/v1/protected/logout`). Changing the password has no API yet, so an HTTP backend must report it as unsupported. An HTTP backend, or one over an on-device `arc-stack`, is not part of this preview.
