# arc-desktop-rune

Arc's Workbench design system for [Rune](https://github.com/anomalyco/rune): the same tokens,
square corners, 2 pt dark borders, hard offset shadows, amber primary, dark ink rail and mono
uppercase labels as the web Workbench, as native Rune elements.

The library is `src/`. `examples/workbench` is a sample consumer (a desktop Workbench with sign
in, dashboard, profile and settings over a mock backend); it is not part of the library.

This crate holds the shared Workbench tokens and components; the name reflects its first target.
`crates/arc-mobile-rune` builds the Android and iOS Workbench on it, and its sample app includes
`examples/workbench`'s backend, model, keys and content screens. `Ui::min_target` (24 pt here)
is how mobile raises every control to touch size.

## Layout

```
crates/arc-desktop-rune/
  Cargo.toml              package plus its own [workspace] (the root workspace excludes it)
  src/
    lib.rs                FONTS, re-exports
    tokens.rs             colours, spacing, strokes, shadows, sizes, breakpoints, type ramp
    ui.rs                 per-frame Ui context, Tone, Variant
    components.rs         buttons, fields, alerts, badges, panels, metrics, breadcrumbs, flow, ...
    layout.rs             rail, rail toggle, topbar, workspace, workbench and focused shells
    data.rs               FieldSpec, Metric, Crumb, RailItem
  assets/fonts/           Inter and IBM Plex Mono (SIL OFL 1.1, licenses alongside)
  tests/token_parity.rs   fails when tokens drift from the web stylesheet
  examples/workbench/     sample app
    main.rs               spec(), view(), main()
    keys.rs               element keys (shared with the mobile sample)
    model.rs              App state, Screen, every transition
    backend.rs            Backend trait and MockBackend
    screens/              signin, dashboard, profile, settings, gallery, shared shell
    flows.rs              headless end-to-end flow tests
```

## Source of truth

The web design system stays canonical: `crates/arc-cli/templates/public/styles.css` and
`workbench.js`. Change a token there first, then mirror it in
`crates/arc-desktop-rune/src/tokens.rs`; `tests/token_parity.rs` parses the stylesheet and
fails when a guarded value drifts (its module doc lists exactly what is compared;
`ARC_STYLES_CSS` points it at another copy). It runs with `cargo test` here and in the
`arc-desktop-rune` CI job. 1 CSS px is 1 Rune point and 1 rem is 16 points.

## Using the library

Set `fonts: FONTS` and `families: FAMILIES` on the `AppSpec`, and start the root view with
`let ui = Ui::frame(cx);`. It returns the frame context and sets the Workbench keyboard focus
ring (3 pt `--primary`, 3 pt offset), which Rune keeps per frame, so call it on every run.
`examples/workbench/main.rs` shows both. See [docs/desktop-rune.md](../../docs/desktop-rune.md).

## Commands

Rust 1.99 or newer is required. Run from this directory; `cargo fetch` once (online) first,
then every command works `--offline`:

```sh
cargo fetch
cargo run --offline --example workbench     # sign in with admin@example.com / password
cargo build --offline --examples
target/debug/examples/workbench --snap dashboard.png --scene dashboard --settle --size 1280x800
target/debug/examples/workbench --tree dashboard.json --scene dashboard
cargo test --offline
```

Scenes: `signin`, `signin-error`, `dashboard`, `dashboard-collapsed`, `profile`,
`profile-saved`, `profile-invalid`, `settings`, `gallery`. Use `--size 800x900` or
`--size 480x900` for the compact and narrow layouts.

## Behaviour notes

- Breakpoints follow the stylesheet: over 850 pt the rail sits beside the content and
  collapses to 72 pt; at 850 pt and below it stacks above the topbar with a two-column
  navigation; at 520 pt and below metrics go single-column and the page head stacks.
- The sample app remembers the collapsed rail in Rune preferences
  (`com.firebrik.arc.desktop`, key `rail`, values `collapsed` / `expanded`, the same values as
  the web `arc:rail`). Headless runs and `ARC_DESKTOP_MEMORY_PREFS=1` keep them in memory.
- The sample backend is a mock. `examples/workbench/backend.rs` documents how each call maps
  to Arc's JSON API; there is no change-password API yet.
