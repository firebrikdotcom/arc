# arc-mobile-rune

Arc's Workbench design system on Android and iOS apps built with
[Rune](https://github.com/anomalyco/rune). The tokens, components and layouts are
[`arc-desktop-rune`](../arc-desktop-rune)'s, which holds the shared Workbench design system (the
name reflects its first target). This crate adds what a phone needs: the safe area, the soft
keyboard, touch-sized targets, mobile shells and Android Back.

The library is `src/`. `app/` is a sample consumer (package `arc-mobile-workbench`: sign in,
dashboard, profile and settings over the desktop sample's mock backend); it is not part of the
library.

## Layout

```
crates/arc-mobile-rune/
  Cargo.toml              package plus its own [workspace] (members: ".", "app")
  src/
    lib.rs                re-exports of arc-desktop-rune, module list
    ui.rs                 MobileUi: the Ui for the usable area, touch-sized
    insets.rs             Insets: safe area and keyboard (+ desktop preview env vars)
    touch.rs              MIN_TARGET: 48 pt Android, 44 pt iOS, 48 on host builds
    shell.rs              mobile_workbench, mobile_focused
    back.rs               back_to, for AppSpec::on_key (Android Back is Escape)
  tests/rune_pin.rs       the Rune rev must equal arc-desktop-rune's
  app/
    Cargo.toml            cdylib + rlib (Android), bin (preview, --snap, iOS bundle)
    AndroidManifest.xml   com.firebrik.arc.mobile, minSdk 26, dev.rune.lib_name
    src/lib.rs            spec(), view(), app(), start(), android_main!, iOS factory
    src/main.rs           desktop entry point
    src/session.rs        keeps the session in the platform's credential store
    src/screens/          mobile shell and sign in; dashboard, profile, settings and gallery
                          are the desktop sample's files (#[path])
    src/flows.rs          phone-size headless flow tests
    ios/README.md         bundling for iOS
```

The sample's `backend.rs`, `model.rs`, `keys.rs` and content screens are included from
`../arc-desktop-rune/examples/workbench` with `#[path]`, so they exist once.

## Using the library

Set `fonts: FONTS` and `families: FAMILIES` on the `AppSpec`, start the root view with
`let m = MobileUi::frame(cx);`, build pages from `m.ui` with the `components` and `layout`
modules, and wrap them in `shell::mobile_workbench` or `shell::mobile_focused`. Give the app a
`cdylib` and `rune::android_main!`. `app/src/lib.rs` shows all of it. See
[docs/mobile-rune.md](../../docs/mobile-rune.md).

## Commands

Rust 1.99 or newer. Run from this directory; `cargo fetch` once (online) first:

```sh
cargo fetch
cargo run --offline -p arc-mobile-workbench        # 390 x 844 preview; admin@example.com / password
cargo build --offline -p arc-mobile-workbench
ARC_MOBILE_PREVIEW_INSETS=59,0,34,0 target/debug/arc-mobile-workbench --snap dashboard.png --scene dashboard --settle --size 390x844 --scale 3
cargo test --offline --workspace
```

Scenes: `signin`, `signin-error`, `dashboard`, `dashboard-collapsed` (tablet sizes), `profile`,
`profile-saved`, `profile-invalid`, `settings`, `gallery`. `ARC_MOBILE_PREVIEW_INSETS`
(`top,right,bottom,left`) and `ARC_MOBILE_PREVIEW_KEYBOARD` (points) stand in for a device's safe
area and keyboard in headless renders (`--snap`, `--tree`) on desktop builds only; tests ignore
them.

Android (`rune android build`) and iOS (Rune's `scripts/ios-app`) packaging are described in
[docs/mobile-rune.md](../../docs/mobile-rune.md#android). The Android APK has been checked by
hand on one phone; no emulator, and nothing on iOS, has been run yet. See
[Verification status](../../docs/mobile-rune.md#verification-status).
