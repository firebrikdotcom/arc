# Workbench Design System (Rune, preview)

Arc ships an early native version of the admin Workbench design system in `crates/arc-desktop-rune`. It is built with [Rune](https://github.com/anomalyco/rune), a GPU-rendered Rust UI framework, and uses the same design system as the web Workbench described in [Add a UI Page](ui.md).

This is a preview. The crate is a library of tokens, components and shells. A sample desktop app in `examples/workbench` uses it for sign in, the dashboard, profile and settings against an in-memory mock backend. It does not talk to a running Arc server yet.

## Layout

`crates/arc-desktop-rune` is its own Cargo workspace under `crates/`; the root workspace excludes it, so Rune is never part of the main workspace build or the server image. The separate `arc-desktop-rune` CI job builds, lints and tests it, and the Security workflow audits its lockfile.

| Path | Purpose |
|---|---|
| `crates/arc-desktop-rune/src` | The library: tokens, type ramp, components and shells |
| `crates/arc-desktop-rune/tests/token_parity.rs` | Fails when a guarded token drifts from the web stylesheet |
| `crates/arc-desktop-rune/examples/workbench` | Sample app: screens, state, the backend seam and its flow tests |

Rune is pre-release, so it is pinned to one git revision in `crates/arc-desktop-rune/Cargo.toml`. The crate needs Rust 1.99 or newer (`rust-version = "1.99"`).

## One design system, two renderers

The web stylesheet stays canonical: `crates/arc-cli/templates/public/styles.css` and `workbench.js`. The Rune crate mirrors it:

- Colours, spacing, strokes, shadows, shell sizes, breakpoints, the type ramp and every padding, margin and gap the components use are named constants in `crates/arc-desktop-rune/src/tokens.rs` (`hex`, `space`, `stroke`, `shadow`, `size`, `pad`, `gap`, `margin`, `type_`), plus the fluid `clamp()` helpers. Components type no design numbers of their own. 1 CSS pixel is 1 Rune point and 1 rem is 16 points; `.lede`'s `42ch` uses the width of Inter's `0` (1292/2048 em).
- Components keep the web names: `button`, `field`, `alert`, `badge`, `panel`, `setting_row`, `metric_grid`, `page_head`, `breadcrumbs`, `rail`, `topbar`, `empty_state`, `data_table`, `filter_bar`, plus the workbench and focused (sign-in) shells. `flow` lays form blocks out with CSS margin collapsing.
- Fonts are Inter and IBM Plex Mono, bundled with their OFL licenses.
- Password fields use Rune's `SecretInput` (masked, zeroized, no copy or undo) through `password_field`, with the `current-password` or `new-password` autofill hint; email fields carry the `email` hint, as in the web forms.
- Focused buttons activate with Return and Space, as HTML buttons do.
- The topbar follows `arc-app`'s `admin/index.html` (rail toggle, operator name, Sign out). It omits the `ENV` and `ONLINE` items of the CLI scaffold's layout.
- The breakpoints match the stylesheet: above 850 pt the rail sits beside the content and collapses to 72 pt; at 850 pt and below it stacks above the topbar; at 520 pt and below metrics become one column and the page head stacks.
- The collapsed rail is remembered under the key `rail` with the values `collapsed` and `expanded`, the same values the web stores in `arc:rail`.

To change the design, edit `styles.css` first, then mirror the change in `tokens.rs`. `token_parity.rs` reads the stylesheet and fails when one of these differs from it: the `:root` variables (both directions), the alert backgrounds, button hover and shadows, the workbench grid sizes and breakpoints, the type ramp (size, weight, caps tracking, `h1` and `.lede` line height and tracking, uppercase classes), the fixed control sizes, the `clamp()` arguments of the fluid helpers, all four sides of padding, margin and border width for the component classes in its `box_table` plus their gaps, the colour role of the main surfaces (stylesheet side only), and the metric and compact rail-nav column counts and compact topbar height. Not guarded: values with no stylesheet counterpart (such as the desktop toast), rules the desktop does not mirror (`.rail__signout`, `.skip-link`, transitions), other colours, and other layout properties such as alignment and display. Set `ARC_STYLES_CSS=/path/to/styles.css` to check another copy; self-checks prove that a changed `.button` font size or one-sided `.button` padding fails, and that the review's mutations (field border, rail background and padding, compact topbar height and nav columns, glyph and badge sizes) are caught. The guard runs with `cargo test` in this crate and in the `arc-desktop-rune` CI job, which also checks formatting, Clippy and the locked build, so a `styles.css` change that is not mirrored in `tokens.rs` fails CI.

Known difference: IBM Plex Mono is bundled in Regular and Medium only, so bold mono labels render slightly lighter than in a browser.

## Using the library

Give the app the bundled fonts and families, and start the root view with `Ui::frame`, which returns the frame context and sets the Workbench keyboard focus ring (3 pt `--primary` outline, 3 pt offset). Rune keeps that ring per frame, so call it on every run of the view:

```rust
AppSpec { fonts: arc_desktop_rune::FONTS, families: arc_desktop_rune::FAMILIES, ..AppSpec::new("App", (1280.0, 800.0), App::new, view) }

fn view(s: &App, cx: &mut Cx<App>) -> El {
    let ui = arc_desktop_rune::Ui::frame(cx);
    // build the screen from `ui` and the components / layout modules
}
```

Without `Ui::frame` the app draws the system focus ring instead of the Workbench one.

## Shared with mobile

The library is also the design system of [Workbench on Mobile (Rune)](mobile-rune.md): `arc-mobile-rune` depends on it by path and adds the safe area, the soft keyboard, touch targets and mobile shells. The crate keeps its name, which reflects its first target. Three additions serve touch screens and leave the desktop rendering unchanged:

- `Ui::min_target` is the smallest side of a pressable control: 24 pt (`size::MIN_TARGET`) by default. `Ui::with_min_target` raises it, and buttons, text links, breadcrumbs, rail links, the rail toggle, fields, the filter bar and the toast's Dismiss grow to it. The collapsed rail widens past 72 pt only when its links would not fit (`layout::collapsed_rail_w`), and the first breadcrumb keeps its text at the content edge inside a wider target. `hit_target_min` is `hit_target` with an explicit minimum; `components::MIN_TARGET` stays the 24 pt desktop floor. `Ui` has a new public field, so code that builds a `Ui { .. }` literal needs it; `Ui::new`, `Ui::frame` and `Ui::sized` set it.
- Email fields also set the email keyboard (`InputMode::Email`), and `FieldSpec::enter_key` sets the label of a virtual keyboard's Enter key, such as Next or Go. Hardware keyboards ignore both. `FieldSpec` has a new public field, `enter_key`, which `FieldSpec::new` and `FieldSpec::password` set to `None`.
- `layout::focused_body` and `layout::stacked_body` are the sign-in and compact workbench columns without their scroll viewports. `focused_shell` and `workbench_shell` wrap them as before.

## Use it from git

The crate is not on crates.io: it is `publish = false`, and crates.io refuses crates with git-only dependencies such as Rune. A Rust app outside this repository depends on it through git instead. Cargo finds the package by name anywhere in the repository, so no path is needed:

```toml
[dependencies]
arc-desktop-rune = { git = "https://github.com/firebrikdotcom/arc", tag = "vX.Y.Z" }
# or pin an exact commit instead:
# arc-desktop-rune = { git = "https://github.com/firebrikdotcom/arc", rev = "<commit>" }
```

```rust
use arc_desktop_rune::{FAMILIES, FONTS, Ui};
```

- Pin a `tag` or `rev`. `branch = "master"` follows every change on the next `cargo update`. Arc's `v*` tags cover the whole repository, so they also pin this crate, but no tag up to `v0.13.1` contains it: until the next tag, pin a `rev`.
- Rune comes along at the revision pinned in this crate's `Cargo.toml`, and the bundled fonts come with the checkout. The crate's own `Cargo.lock` does not apply: the app's lockfile resolves the other dependencies.
- The app needs Rust 1.99 or newer. The first build downloads the Arc repository and compiles Rune from source.
- Commits before the rename call the crate `arc-workbench-rune` (library `arc_workbench_rune`); a `rev` that old needs the old name.

## Run, snapshot and test

```sh
cd crates/arc-desktop-rune
cargo fetch                                 # once, online: downloads Rune and its dependencies
cargo run --offline --example workbench     # sign in with admin@example.com / password
cargo build --offline --examples
target/debug/examples/workbench --snap dashboard.png --scene dashboard --settle --size 1280x800
cargo test --offline
```

Scenes: `signin`, `signin-error`, `dashboard`, `dashboard-collapsed`, `profile`, `profile-saved`, `profile-invalid`, `settings` and `gallery` (every component and tone). Pass `--size 800x900` or `--size 480x900` to see the compact and narrow layouts. The first build compiles Rune and takes several minutes.

On Linux, windowed runs need `libxkbcommon` and `wayland-client`. Headless snapshots and tests do not.

## Backend seam

`examples/workbench/backend.rs` defines a `Backend` trait with a `MockBackend`. The mock signs in `admin@example.com` / `password` and validates fields the same way the HTML forms do. The planned HTTP backend maps to `POST /api/v1/login`, `GET` and `PATCH /api/v1/protected/profile` and `POST /api/v1/protected/logout`. Arc has no change-password API yet, so the mock owns that flow.
