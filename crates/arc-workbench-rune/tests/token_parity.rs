//! Token parity drift guard.
//!
//! The Rune design system in `arc_workbench_rune::tokens` must stay identical to the
//! web Workbench design in `crates/arc-cli/templates/public/styles.css`. These
//! tests parse that stylesheet at test time (std only, no regex) and compare:
//!
//! - every `:root` custom property (colours, spacing steps, font families, hard shadow), in
//!   both directions;
//! - the alert backgrounds, button hover, button and narrow focused-panel shadows, the
//!   workbench grid sizes and the media-query breakpoints;
//! - the type ramp: size and weight (`font` shorthand or longhands) of every `type_` style,
//!   the `.06em` caps tracking of `.mono, .eyebrow, .badge, .build-mark, .error-code`, the `h1`
//!   and `.lede` line heights and tracking, and `text-transform: uppercase` on every class the
//!   components render uppercase;
//! - the fixed `size::*` controls (brand mark, rail glyph and toggle, status dot, focused shell
//!   width and gutter, filter height and input width, focus ring and offset) and `.lede`'s
//!   `42ch`;
//! - the `clamp()` arguments behind every fluid helper;
//! - all four sides of padding, margin and border width for the classes in [`box_table`] (each
//!   side against the token the component uses there, unset sides as `0`), and the gaps in
//!   [`gap_table`];
//! - the colour role (`var(--...)`) of the surfaces in [`COLOR_ROLES`] (the stylesheet side
//!   only: which palette field a component reads is reviewed by hand);
//! - the metric and compact rail-nav column counts and the compact topbar height.
//!
//! Not guarded: anything not listed, including desktop-only values (toast width, hit-target
//! minimum), rules the desktop does not mirror (`.rail__signout`, `.skip-link`, transitions,
//! `prefers-reduced-motion`), colours other than those roles, and layout properties other than
//! the counts above (display, alignment, `grid-template` in other bands). Set `ARC_STYLES_CSS` to check another stylesheet. The tests run with `cargo test`
//! in this crate and in the `arc-workbench-rune` CI job.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use arc_workbench_rune::tokens::{self, gap, hex, margin, pad, shadow, size, space, stroke, type_};
use rune::TextStyle;

// ---------------------------------------------------------------------------
// Stylesheet loading and a tiny std-only CSS parser
// ---------------------------------------------------------------------------

/// The stylesheet under test: `ARC_STYLES_CSS` when set, else the CLI template's copy.
fn css_path() -> PathBuf {
    match std::env::var_os(STYLES_ENV) {
        Some(path) => PathBuf::from(path),
        None => default_css_path(),
    }
}

const STYLES_ENV: &str = "ARC_STYLES_CSS";

fn default_css_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../arc-cli/templates/public/styles.css")
}

fn load_css() -> String {
    let path = css_path();
    std::fs::read_to_string(&path).unwrap_or_else(|err| {
        panic!(
            "token parity: cannot read the web design system stylesheet at {}: {err}",
            path.display()
        )
    })
}

fn strip_comments(css: &str) -> String {
    let mut out = String::with_capacity(css.len());
    let mut rest = css;
    while let Some(start) = rest.find("/*") {
        out.push_str(&rest[..start]);
        match rest[start + 2..].find("*/") {
            Some(end) => rest = &rest[start + 2 + end + 2..],
            None => {
                rest = "";
                break;
            }
        }
    }
    out.push_str(rest);
    out
}

/// One style rule. `media` is the enclosing at-rule prelude (for example
/// `@media (max-width: 850px)`), or `None` for top-level rules.
#[derive(Debug, Clone)]
struct Rule {
    media: Option<String>,
    selectors: Vec<String>,
    body: String,
}

impl Rule {
    fn has_selector(&self, selector: &str) -> bool {
        self.selectors.iter().any(|s| s == selector)
    }

    fn decl(&self, prop: &str) -> Option<String> {
        declarations(&self.body)
            .into_iter()
            .rev()
            .find(|(name, _)| name == prop)
            .map(|(_, value)| value)
    }
}

fn normalize_ws(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Parses a stylesheet into flat rules, recording the enclosing at-rule.
/// Supports one level of nesting (at-rule blocks containing style rules),
/// which is all the Workbench stylesheet uses.
fn parse_rules(css: &str) -> Vec<Rule> {
    let css = strip_comments(css);
    let mut rules = Vec::new();
    let mut media_stack: Vec<String> = Vec::new();
    let mut prelude = String::new();
    let mut chars = css.chars();
    while let Some(c) = chars.next() {
        match c {
            '{' => {
                let head = normalize_ws(&prelude);
                prelude.clear();
                if head.starts_with('@') {
                    media_stack.push(head);
                    continue;
                }
                let mut body = String::new();
                let mut depth = 1usize;
                for b in chars.by_ref() {
                    match b {
                        '{' => depth += 1,
                        '}' => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                        }
                        _ => {}
                    }
                    body.push(b);
                }
                rules.push(Rule {
                    media: media_stack.last().cloned(),
                    selectors: head
                        .split(',')
                        .map(normalize_ws)
                        .filter(|s| !s.is_empty())
                        .collect(),
                    body,
                });
            }
            '}' => {
                media_stack.pop();
                prelude.clear();
            }
            ';' => prelude.clear(),
            _ => prelude.push(c),
        }
    }
    rules
}

fn declarations(body: &str) -> Vec<(String, String)> {
    body.split(';')
        .filter_map(|decl| {
            let (name, value) = decl.split_once(':')?;
            let name = name.trim();
            if name.is_empty() {
                return None;
            }
            Some((name.to_string(), normalize_ws(value)))
        })
        .collect()
}

/// The custom properties declared in the top-level `:root` block, without the
/// leading `--`.
fn root_vars(css: &str) -> BTreeMap<String, String> {
    let rules = parse_rules(css);
    let root = rules
        .iter()
        .find(|r| r.media.is_none() && r.has_selector(":root"))
        .expect("token parity: the stylesheet has no top-level `:root { ... }` block");
    declarations(&root.body)
        .into_iter()
        .filter_map(|(name, value)| name.strip_prefix("--").map(|n| (n.to_string(), value)))
        .collect()
}

/// The single top-level rule for `selector` (outside any media query).
fn base_rule(rules: &[Rule], selector: &str) -> Rule {
    let matches: Vec<&Rule> = rules
        .iter()
        .filter(|r| r.media.is_none() && r.has_selector(selector))
        .collect();
    assert!(
        !matches.is_empty(),
        "token parity: no top-level rule for `{selector}` in {}",
        css_path().display()
    );
    // Later rules win in the cascade; merge in source order.
    let body = matches
        .iter()
        .map(|r| r.body.as_str())
        .collect::<Vec<_>>()
        .join(";");
    Rule {
        media: None,
        selectors: vec![selector.to_string()],
        body,
    }
}

fn base_decl(rules: &[Rule], selector: &str, prop: &str) -> String {
    base_rule(rules, selector)
        .decl(prop)
        .unwrap_or_else(|| panic!("token parity: `{selector}` has no `{prop}` declaration"))
}

fn parse_hex(value: &str) -> Option<u32> {
    let digits = value.trim().strip_prefix('#')?;
    let expanded: String = match digits.len() {
        3 => digits.chars().flat_map(|c| [c, c]).collect(),
        6 => digits.to_string(),
        _ => return None,
    };
    u32::from_str_radix(&expanded, 16).ok()
}

/// A CSS length in Rune points: `px` as is, `rem` times `tokens::REM`, a bare `0`.
fn parse_len(value: &str) -> Option<f64> {
    let v = value.trim();
    if v == "0" {
        return Some(0.0);
    }
    if let Some(n) = v.strip_suffix("rem") {
        return n
            .trim()
            .parse::<f64>()
            .ok()
            .map(|n| n * f64::from(tokens::REM));
    }
    if let Some(n) = v.strip_suffix("px") {
        return n.trim().parse::<f64>().ok();
    }
    None
}

fn num(v: impl Into<f64>) -> f64 {
    v.into()
}

fn assert_close(what: &str, css: f64, rune: f64) {
    assert!(
        (css - rune).abs() < 1e-4,
        "token parity: {what}: CSS gives {css} pt but Rune token is {rune} pt"
    );
}

// ---------------------------------------------------------------------------
// Token tables: CSS custom property name -> Rune token
// ---------------------------------------------------------------------------

fn color_table() -> Vec<(&'static str, u32)> {
    vec![
        ("canvas", hex::CANVAS),
        ("panel", hex::PANEL),
        ("raised", hex::RAISED),
        ("ink", hex::INK),
        ("ink-muted", hex::INK_MUTED),
        ("border", hex::BORDER),
        ("border-subtle", hex::BORDER_SUBTLE),
        ("primary", hex::PRIMARY),
        ("primary-hover", hex::PRIMARY_HOVER),
        ("danger", hex::DANGER),
        ("success", hex::SUCCESS),
        ("warning", hex::WARNING),
        ("error", hex::ERROR),
    ]
}

fn space_table() -> Vec<(&'static str, f64)> {
    vec![
        ("space-1", num(space::S1)),
        ("space-2", num(space::S2)),
        ("space-3", num(space::S3)),
        ("space-4", num(space::S4)),
        ("space-6", num(space::S6)),
        ("space-8", num(space::S8)),
        ("space-12", num(space::S12)),
    ]
}

/// Non-color, non-space custom properties checked by dedicated tests below.
const OTHER_VARS: &[&str] = &["body", "mono", "shadow-hard"];

fn known_var_names() -> BTreeSet<String> {
    color_table()
        .iter()
        .map(|(n, _)| n.to_string())
        .chain(space_table().iter().map(|(n, _)| n.to_string()))
        .chain(OTHER_VARS.iter().map(|n| n.to_string()))
        .collect()
}

/// CSS custom properties that no Rune token accounts for.
fn unknown_tokens(vars: &BTreeMap<String, String>, known: &BTreeSet<String>) -> Vec<String> {
    vars.keys()
        .filter(|name| !known.contains(*name))
        .map(|n| format!("--{n}"))
        .collect()
}

// ---------------------------------------------------------------------------
// :root tokens
// ---------------------------------------------------------------------------

#[test]
fn rem_is_sixteen_points() {
    assert_eq!(
        tokens::REM,
        16.0,
        "token parity: tokens::REM must be 16.0 (1 CSS px = 1 Rune pt)"
    );
}

#[test]
fn every_css_root_token_has_a_rune_token() {
    let vars = root_vars(&load_css());
    let unknown = unknown_tokens(&vars, &known_var_names());
    assert!(
        unknown.is_empty(),
        "token parity: {} declares custom properties with no Rune token: {}. \
         Add them to arc_workbench_rune::tokens and to the tables in tests/token_parity.rs.",
        css_path().display(),
        unknown.join(", ")
    );
}

#[test]
fn every_rune_token_exists_in_css_root() {
    let vars = root_vars(&load_css());
    let missing: Vec<String> = known_var_names()
        .into_iter()
        .filter(|n| !vars.contains_key(n))
        .map(|n| format!("--{n}"))
        .collect();
    assert!(
        missing.is_empty(),
        "token parity: Rune tokens map to CSS custom properties that no longer exist in :root: {}",
        missing.join(", ")
    );
}

#[test]
fn every_css_color_var_is_a_mapped_color() {
    let vars = root_vars(&load_css());
    let mapped: BTreeSet<&str> = color_table().iter().map(|(n, _)| *n).collect();
    let unmapped: Vec<String> = vars
        .iter()
        .filter(|(name, value)| value.starts_with('#') && !mapped.contains(name.as_str()))
        .map(|(name, value)| format!("--{name}: {value}"))
        .collect();
    assert!(
        unmapped.is_empty(),
        "token parity: CSS colors without a tokens::hex entry: {}",
        unmapped.join(", ")
    );
}

#[test]
fn color_tokens_match_css() {
    let vars = root_vars(&load_css());
    let mut mismatches = Vec::new();
    for (name, rune) in color_table() {
        let Some(value) = vars.get(name) else {
            mismatches.push(format!("--{name}: missing from CSS :root"));
            continue;
        };
        match parse_hex(value) {
            Some(css) if css == rune => {}
            Some(css) => mismatches.push(format!("--{name}: CSS #{css:06X}, Rune 0x{rune:06X}")),
            None => mismatches.push(format!("--{name}: CSS value `{value}` is not a hex color")),
        }
    }
    assert!(
        mismatches.is_empty(),
        "token parity: color drift:\n  {}",
        mismatches.join("\n  ")
    );
}

#[test]
fn every_css_space_var_is_a_mapped_space() {
    let vars = root_vars(&load_css());
    let mapped: BTreeSet<&str> = space_table().iter().map(|(n, _)| *n).collect();
    let unmapped: Vec<String> = vars
        .keys()
        .filter(|name| name.starts_with("space-") && !mapped.contains(name.as_str()))
        .map(|name| format!("--{name}"))
        .collect();
    assert!(
        unmapped.is_empty(),
        "token parity: CSS spacing steps without a tokens::space entry: {}",
        unmapped.join(", ")
    );
}

#[test]
fn space_tokens_match_css() {
    let vars = root_vars(&load_css());
    let mut mismatches = Vec::new();
    for (name, rune) in space_table() {
        let Some(value) = vars.get(name) else {
            mismatches.push(format!("--{name}: missing from CSS :root"));
            continue;
        };
        match parse_len(value) {
            Some(css) if (css - rune).abs() < 1e-4 => {}
            Some(css) => mismatches.push(format!(
                "--{name}: CSS `{value}` = {css} pt, Rune {rune} pt"
            )),
            None => mismatches.push(format!(
                "--{name}: CSS value `{value}` is not a px/rem length"
            )),
        }
    }
    assert!(
        mismatches.is_empty(),
        "token parity: spacing drift:\n  {}",
        mismatches.join("\n  ")
    );
}

#[test]
fn font_families_match_css() {
    let vars = root_vars(&load_css());
    let first_family = |name: &str| -> String {
        let value = vars
            .get(name)
            .unwrap_or_else(|| panic!("token parity: --{name} missing from CSS :root"));
        value
            .split(',')
            .next()
            .unwrap_or("")
            .trim()
            .trim_matches('"')
            .trim_matches('\'')
            .to_string()
    };
    let (sans, mono) = tokens::FAMILIES;
    assert_eq!(
        first_family("body"),
        sans,
        "token parity: --body primary family vs tokens::FAMILIES.0"
    );
    assert_eq!(
        first_family("mono"),
        mono,
        "token parity: --mono primary family vs tokens::FAMILIES.1"
    );
    assert!(
        vars["mono"].starts_with("\"IBM Plex Mono\""),
        "token parity: --mono must start with \"IBM Plex Mono\", got `{}`",
        vars["mono"]
    );
    assert!(
        vars["body"].starts_with("Inter"),
        "token parity: --body must start with Inter, got `{}`",
        vars["body"]
    );
}

#[test]
fn hard_shadow_matches_css() {
    let vars = root_vars(&load_css());
    let value = vars
        .get("shadow-hard")
        .expect("token parity: --shadow-hard missing from CSS :root");
    assert!(
        value.contains("5px 5px 0"),
        "token parity: --shadow-hard is `{value}`, expected a `5px 5px 0` offset"
    );
    assert_close(
        "shadow::HARD vs --shadow-hard offset",
        5.0,
        num(shadow::HARD),
    );
    assert!(
        value.contains("var(--border)"),
        "token parity: --shadow-hard color is no longer var(--border): `{value}`"
    );
}

// ---------------------------------------------------------------------------
// Literals outside :root
// ---------------------------------------------------------------------------

#[test]
fn alert_backgrounds_match_css() {
    let rules = parse_rules(&load_css());
    let cases = [
        (
            ".alert--success",
            hex::ALERT_SUCCESS_BG,
            "hex::ALERT_SUCCESS_BG",
            "var(--success)",
        ),
        (
            ".alert--error",
            hex::ALERT_ERROR_BG,
            "hex::ALERT_ERROR_BG",
            "var(--error)",
        ),
        (
            ".alert--warning",
            hex::ALERT_WARNING_BG,
            "hex::ALERT_WARNING_BG",
            "var(--warning)",
        ),
    ];
    for (selector, rune, token, border) in cases {
        let bg = base_decl(&rules, selector, "background");
        let css = parse_hex(&bg).unwrap_or_else(|| {
            panic!("token parity: `{selector}` background `{bg}` is not a hex color")
        });
        assert_eq!(
            css, rune,
            "token parity: `{selector}` background #{css:06X} vs {token} 0x{rune:06X}"
        );
        assert_eq!(
            base_decl(&rules, selector, "border-color"),
            border,
            "token parity: `{selector}` border color changed"
        );
    }
}

#[test]
fn button_hover_is_white() {
    let rules = parse_rules(&load_css());
    let bg = base_decl(&rules, ".button:hover", "background");
    assert_eq!(
        bg, "white",
        "token parity: `.button:hover` background is `{bg}`, Rune uses hex::WHITE"
    );
    assert_eq!(
        hex::WHITE,
        0xFFFFFF,
        "token parity: hex::WHITE must be CSS `white` (#FFFFFF)"
    );
}

#[test]
fn primary_button_shadow_matches_css() {
    let rules = parse_rules(&load_css());
    let value = base_decl(&rules, ".button--primary", "box-shadow");
    assert!(
        value.starts_with("3px 3px 0"),
        "token parity: `.button--primary` box-shadow is `{value}`, expected `3px 3px 0 ...`"
    );
    assert_close(
        "shadow::BUTTON vs .button--primary box-shadow",
        3.0,
        num(shadow::BUTTON),
    );
}

#[test]
fn focused_panel_border_and_narrow_shadow_match_css() {
    let rules = parse_rules(&load_css());
    let border = base_decl(&rules, ".focused-panel", "border");
    let width = border.split_whitespace().next().and_then(parse_len);
    assert_eq!(
        width,
        Some(num(stroke::BORDER)),
        "token parity: `.focused-panel` border `{border}` vs stroke::BORDER"
    );
    assert_eq!(
        base_decl(&rules, ".focused-panel", "box-shadow"),
        "var(--shadow-hard)",
        "token parity: `.focused-panel` no longer uses --shadow-hard"
    );
    let narrow = rules
        .iter()
        .find(|r| {
            r.media.as_deref() == Some("@media (max-width: 520px)")
                && r.has_selector(".focused-panel")
        })
        .and_then(|r| r.decl("box-shadow"))
        .expect("token parity: no `.focused-panel` box-shadow inside `@media (max-width: 520px)`");
    assert!(
        narrow.starts_with("3px 3px 0"),
        "token parity: narrow focused-panel shadow is `{narrow}`"
    );
    assert_close(
        "shadow::HARD_NARROW vs narrow .focused-panel",
        3.0,
        num(shadow::HARD_NARROW),
    );
}

#[test]
fn workbench_grid_matches_shell_sizes() {
    let rules = parse_rules(&load_css());
    let template = base_decl(&rules, ".workbench", "grid-template");
    let (rows, cols) = template.split_once('/').unwrap_or_else(|| {
        panic!("token parity: `.workbench` grid-template `{template}` has no `/`")
    });
    let topbar = rows.split_whitespace().next().and_then(parse_len);
    let rail = cols.split_whitespace().next().and_then(parse_len);
    assert_eq!(
        topbar,
        Some(num(size::TOPBAR_H)),
        "token parity: `.workbench` row 1 (`{rows}`) vs size::TOPBAR_H"
    );
    assert_eq!(
        rail,
        Some(num(size::RAIL_W)),
        "token parity: `.workbench` column 1 (`{cols}`) vs size::RAIL_W"
    );

    let collapsed = rules
        .iter()
        .find(|r| r.has_selector(".rail-collapsed .workbench"))
        .and_then(|r| r.decl("grid-template-columns"))
        .expect("token parity: no `.rail-collapsed .workbench` grid-template-columns rule");
    let collapsed_w = collapsed.split_whitespace().next().and_then(parse_len);
    assert_eq!(
        collapsed_w,
        Some(num(size::RAIL_COLLAPSED_W)),
        "token parity: collapsed rail column `{collapsed}` vs size::RAIL_COLLAPSED_W"
    );
}

#[test]
fn breakpoints_match_css_media_queries() {
    let rules = parse_rules(&load_css());
    let max_widths: BTreeSet<i64> = rules
        .iter()
        .filter_map(|r| r.media.as_deref())
        .filter_map(|m| {
            let rest = m.split_once("max-width:")?.1;
            let len = rest.split(')').next()?;
            parse_len(len).map(|v| v.round() as i64)
        })
        .collect();
    let rune: BTreeSet<i64> = [
        num(size::COMPACT),
        num(size::NARROW),
        num(size::FILTER_STACK),
    ]
    .into_iter()
    .map(|v| v.round() as i64)
    .collect();
    assert_eq!(
        max_widths, rune,
        "token parity: CSS max-width breakpoints (pt) vs size::COMPACT/NARROW/FILTER_STACK"
    );
    assert!(
        rules
            .iter()
            .any(|r| r.media.as_deref() == Some("@media (max-width: 40rem)")
                && r.has_selector(".filter-bar")),
        "token parity: the filter-bar stacking query is no longer `@media (max-width: 40rem)`"
    );
    let wide_min = rules
        .iter()
        .filter_map(|r| r.media.as_deref())
        .find_map(|m| {
            m.split_once("min-width:")
                .and_then(|(_, r)| r.split(')').next())
                .and_then(parse_len)
        })
        .expect("token parity: no min-width media query for the wide (collapsible rail) layout");
    assert_close(
        "wide min-width vs size::COMPACT + 1",
        wide_min,
        num(size::COMPACT) + 1.0,
    );
}

// ---------------------------------------------------------------------------
// Rule lookup helpers for the class-level checks
// ---------------------------------------------------------------------------

/// The merged declarations for `selector`, top level (`media: None`) or inside the at-rule
/// whose prelude is `media`. `None` when no such rule exists.
fn find_rule(rules: &[Rule], media: Option<&str>, selector: &str) -> Option<Rule> {
    let bodies: Vec<&str> = rules
        .iter()
        .filter(|r| r.media.as_deref() == media && r.has_selector(selector))
        .map(|r| r.body.as_str())
        .collect();
    (!bodies.is_empty()).then(|| Rule {
        media: media.map(str::to_string),
        selectors: vec![selector.to_string()],
        body: bodies.join(";"),
    })
}

fn where_(media: Option<&str>, selector: &str) -> String {
    match media {
        Some(m) => format!("`{selector}` in `{m}`"),
        None => format!("`{selector}`"),
    }
}

/// A length in em (`.06em`, `-.055em`).
fn parse_em(value: &str) -> Option<f64> {
    value.trim().strip_suffix("em")?.trim().parse().ok()
}

#[derive(Clone, Copy, Debug)]
enum Side {
    Top,
    Right,
    Bottom,
    Left,
}

/// One side of `padding` or `margin` for a rule, resolving the shorthand (1 to 4 values) and
/// the `-top`/`-right`/`-bottom`/`-left`/`-inline`/`-block` longhands in source order.
fn box_side(rule: &Rule, prop: &str, side: Side) -> Option<f64> {
    let mut sides: [Option<f64>; 4] = [None; 4];
    for (name, value) in declarations(&rule.body) {
        if name == prop {
            let v: Vec<Option<f64>> = value.split_whitespace().map(parse_len).collect();
            let [t, r, b, l] = match v.as_slice() {
                [a] => [*a, *a, *a, *a],
                [a, b] => [*a, *b, *a, *b],
                [a, b, c] => [*a, *b, *c, *b],
                [a, b, c, d] => [*a, *b, *c, *d],
                _ => [None; 4],
            };
            sides = [t, r, b, l];
        } else if let Some(suffix) = name.strip_prefix(prop).and_then(|n| n.strip_prefix('-')) {
            let v = parse_len(&value);
            match suffix {
                "top" => sides[0] = v,
                "right" => sides[1] = v,
                "bottom" => sides[2] = v,
                "left" => sides[3] = v,
                "inline" => {
                    sides[1] = v;
                    sides[3] = v;
                }
                "block" => {
                    sides[0] = v;
                    sides[2] = v;
                }
                _ => {}
            }
        }
    }
    sides[side as usize]
}

/// `(weight, size)` from a rule's `font` shorthand and `font-weight`/`font-size` longhands
/// (later declarations win).
fn font_of(rule: &Rule) -> (Option<f64>, Option<f64>) {
    let (mut weight, mut size) = (None, None);
    for (name, value) in declarations(&rule.body) {
        match name.as_str() {
            "font" => {
                for part in value.split_whitespace() {
                    if let Ok(w) = part.parse::<f64>() {
                        weight = Some(w);
                    } else if let Some(len) = parse_len(part) {
                        size = Some(len);
                        break;
                    }
                }
            }
            "font-size" => size = parse_len(&value),
            "font-weight" => weight = value.parse().ok(),
            _ => {}
        }
    }
    (weight, size)
}

/// `(min, preferred fraction of the viewport, max)` from the `clamp()` in a value.
fn parse_clamp(value: &str) -> Option<(f64, f64, f64)> {
    let inner = value.split_once("clamp(")?.1.split(')').next()?;
    let parts: Vec<&str> = inner.split(',').map(str::trim).collect();
    let [min, pref, max] = parts.as_slice() else {
        return None;
    };
    let vw = pref
        .strip_suffix("vw")
        .or_else(|| pref.strip_suffix("vh"))?
        .trim()
        .parse::<f64>()
        .ok()?;
    Some((parse_len(min)?, vw / 100.0, parse_len(max)?))
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-3
}

// ---------------------------------------------------------------------------
// Type ramp
// ---------------------------------------------------------------------------

/// One `type_` style and where the stylesheet defines it.
struct TypeRow {
    name: &'static str,
    style: TextStyle,
    selector: &'static str,
    media: Option<&'static str>,
    /// Size and weight when the rule inherits them (body 16 pt, user-agent bold headings).
    inherited: (f64, f64),
    /// Carries the `.06em` caps tracking (a `.mono, .eyebrow, ...` class).
    caps: bool,
    /// The class that makes the text uppercase, when the components render it uppercase.
    uppercase: Option<&'static str>,
}

const WIDE_ONLY: Option<&str> = Some("@media (min-width: 851px)");

fn type_table() -> Vec<TypeRow> {
    let row = |name, style, selector, caps, uppercase| TypeRow {
        name,
        style,
        selector,
        media: None,
        inherited: (16.0, 400.0),
        caps,
        uppercase,
    };
    vec![
        row(
            "EYEBROW",
            type_::EYEBROW,
            ".eyebrow",
            true,
            Some(".eyebrow"),
        ),
        TypeRow {
            inherited: (16.0, 700.0),
            ..row("H2", type_::H2, "h2", false, None)
        },
        row("BODY", type_::BODY, "body", false, None),
        row("LEDE", type_::LEDE, ".lede", false, None),
        row("BUTTON", type_::BUTTON, ".button", false, Some(".button")),
        row(
            "LABEL",
            type_::LABEL,
            ".field label",
            false,
            Some(".field label"),
        ),
        row(
            "FIELD_ERROR",
            type_::FIELD_ERROR,
            ".field__error",
            false,
            None,
        ),
        row(
            "CRUMB",
            type_::CRUMB,
            ".breadcrumbs",
            false,
            Some(".breadcrumbs"),
        ),
        row("BADGE", type_::BADGE, ".badge", true, Some(".badge")),
        row(
            "METRIC_VALUE",
            type_::METRIC_VALUE,
            ".metric-grid strong",
            false,
            None,
        ),
        row(
            "METRIC_LABEL",
            type_::METRIC_LABEL,
            ".metric-grid span",
            false,
            None,
        ),
        row(
            "RAIL_LINK",
            type_::RAIL_LINK,
            ".rail nav a",
            false,
            Some(".rail nav a"),
        ),
        row("GLYPH", type_::GLYPH, ".rail__glyph", false, None),
        row("BRAND", type_::BRAND, ".brand", false, Some(".brand")),
        row(
            "TOPBAR_MONO",
            type_::TOPBAR_MONO,
            ".topbar",
            true,
            Some(".mono"),
        ),
        row("STATUS", type_::STATUS, ".status-dot", false, None),
        TypeRow {
            media: WIDE_ONLY,
            ..row("TOGGLE", type_::TOGGLE, ".rail-toggle::before", false, None)
        },
        row(
            "MONO_INLINE",
            type_::MONO_INLINE,
            ".mono",
            true,
            Some(".mono"),
        ),
        row(
            "BUILD_MARK",
            type_::BUILD_MARK,
            ".build-mark",
            true,
            Some(".build-mark"),
        ),
        row(
            "ERROR_CODE",
            type_::ERROR_CODE,
            ".error-code",
            true,
            Some(".error-code"),
        ),
        row(
            "EMPTY_INDEX",
            type_::EMPTY_INDEX,
            ".empty__index",
            false,
            None,
        ),
        row(
            "TH",
            type_::TH,
            ".data-table th",
            false,
            Some(".data-table th"),
        ),
        row("TEXT_LINKS", type_::TEXT_LINKS, ".text-links", false, None),
    ]
}

/// Every type-ramp difference between `css` and the `type_` tokens.
fn type_ramp_mismatches(css: &str) -> Vec<String> {
    let rules = parse_rules(css);
    let mut out = Vec::new();
    for row in type_table() {
        let at = where_(row.media, row.selector);
        let Some(rule) = find_rule(&rules, row.media, row.selector) else {
            out.push(format!("type_::{}: no rule {at}", row.name));
            continue;
        };
        let (weight, size) = font_of(&rule);
        let size = size.unwrap_or(row.inherited.0);
        let weight = weight.unwrap_or(row.inherited.1);
        if !close(size, num(row.style.size)) {
            out.push(format!(
                "type_::{}: {at} font size {size} pt, token {} pt",
                row.name, row.style.size
            ));
        }
        if !close(weight, num(row.style.weight)) {
            out.push(format!(
                "type_::{}: {at} font weight {weight}, token {}",
                row.name, row.style.weight
            ));
        }
        let tracking = if row.caps {
            num(type_::CAPS_TRACKING_EM) * num(row.style.size)
        } else {
            0.0
        };
        if !close(tracking, num(row.style.tracking)) {
            out.push(format!(
                "type_::{}: tracking {} pt, expected {tracking} pt",
                row.name, row.style.tracking
            ));
        }
        if let Some(sel) = row.uppercase {
            let upper = find_rule(&rules, None, sel)
                .and_then(|r| r.decl("text-transform"))
                .is_some_and(|v| v == "uppercase");
            if !upper {
                out.push(format!(
                    "type_::{}: `{sel}` is no longer `text-transform: uppercase`",
                    row.name
                ));
            }
        }
    }
    match find_rule(&rules, None, ".mono") {
        Some(caps) => {
            let em = caps.decl("letter-spacing").as_deref().and_then(parse_em);
            if em.is_none_or(|em| !close(em, num(type_::CAPS_TRACKING_EM))) {
                out.push(format!(
                    "type_::CAPS_TRACKING_EM: `.mono` letter-spacing {em:?} em, token {}",
                    type_::CAPS_TRACKING_EM
                ));
            }
        }
        None => out.push("type_::CAPS_TRACKING_EM: no `.mono` rule".into()),
    }
    match find_rule(&rules, None, "h1") {
        Some(h1) => {
            let line = h1.decl("line-height").and_then(|v| v.parse::<f64>().ok());
            if line.is_none_or(|l| !close(l, num(type_::H1_LINE))) {
                out.push(format!(
                    "type_::H1_LINE: `h1` line-height {line:?}, token {}",
                    type_::H1_LINE
                ));
            }
            let em = h1.decl("letter-spacing").as_deref().and_then(parse_em);
            if em.is_none_or(|e| !close(e, num(type_::H1_TRACKING_EM))) {
                out.push(format!(
                    "type_::H1_TRACKING_EM: `h1` letter-spacing {em:?} em, token {}",
                    type_::H1_TRACKING_EM
                ));
            }
            let style = type_::h1(1280.0);
            if !close(
                num(style.tracking),
                num(type_::H1_TRACKING_EM) * num(style.size),
            ) || !close(
                num(style.line_height),
                num(type_::H1_LINE) * num(style.size),
            ) {
                out.push("type_::h1: tracking or line height not derived from its size".into());
            }
        }
        None => out.push("type_::h1: no `h1` rule".into()),
    }
    let lede_line = find_rule(&rules, None, ".lede")
        .and_then(|r| r.decl("line-height"))
        .and_then(|v| v.parse::<f64>().ok());
    if lede_line.is_none_or(|l| !close(l * num(type_::LEDE.size), num(type_::LEDE.line_height))) {
        out.push(format!(
            "type_::LEDE: `.lede` line-height {lede_line:?} vs token {} pt",
            type_::LEDE.line_height
        ));
    }
    out
}

#[test]
fn type_ramp_matches_css() {
    let bad = type_ramp_mismatches(&load_css());
    assert!(
        bad.is_empty(),
        "token parity: type ramp drift in {}:\n  {}",
        css_path().display(),
        bad.join("\n  ")
    );
}

// ---------------------------------------------------------------------------
// Fixed sizes
// ---------------------------------------------------------------------------

fn size_mismatches(css: &str) -> Vec<String> {
    let rules = parse_rules(css);
    let mut out = Vec::new();
    let mut check = |media: Option<&str>, selector: &str, prop: &str, token: &str, rune: f32| {
        let value = find_rule(&rules, media, selector).and_then(|r| r.decl(prop));
        let css = value.as_deref().and_then(|v| {
            let v = v
                .strip_prefix("min(")
                .map_or(v, |inner| inner.split(',').next().unwrap_or(""));
            parse_len(v.split_whitespace().next().unwrap_or(""))
        });
        if css.is_none_or(|c| !close(c, num(rune))) {
            out.push(format!(
                "{token}: {} `{prop}` is {value:?}, token {rune} pt",
                where_(media, selector)
            ));
        }
    };
    check(
        None,
        ".brand__mark",
        "width",
        "size::BRAND_MARK",
        size::BRAND_MARK,
    );
    check(
        None,
        ".rail__glyph",
        "width",
        "size::RAIL_GLYPH",
        size::RAIL_GLYPH,
    );
    check(
        WIDE_ONLY,
        ".rail-toggle",
        "width",
        "size::RAIL_TOGGLE",
        size::RAIL_TOGGLE,
    );
    check(
        None,
        ".status-dot::before",
        "width",
        "size::STATUS_DOT",
        size::STATUS_DOT,
    );
    check(
        None,
        ".focused-shell",
        "width",
        "size::FOCUSED_MAX_W",
        size::FOCUSED_MAX_W,
    );
    check(
        None,
        ".filter-bar input",
        "height",
        "size::FILTER_H",
        size::FILTER_H,
    );
    check(
        None,
        ".filter-bar .button",
        "height",
        "size::FILTER_H",
        size::FILTER_H,
    );
    check(
        None,
        ".filter-bar input",
        "width",
        "size::FILTER_INPUT_MAX_W",
        size::FILTER_INPUT_MAX_W,
    );
    check(
        None,
        ":focus-visible",
        "outline",
        "size::FOCUS_RING",
        size::FOCUS_RING,
    );
    check(
        None,
        ":focus-visible",
        "outline-offset",
        "size::FOCUS_OFFSET",
        size::FOCUS_OFFSET,
    );
    let shell = find_rule(&rules, None, ".focused-shell").and_then(|r| r.decl("width"));
    let gutter = shell
        .as_deref()
        .and_then(|v| v.split_once("calc(100% - "))
        .and_then(|(_, rest)| parse_len(rest.split(')').next().unwrap_or("")));
    if gutter.is_none_or(|g| !close(g, num(size::FOCUSED_GUTTER))) {
        out.push(format!(
            "size::FOCUSED_GUTTER: `.focused-shell` width {shell:?}, token {} pt",
            size::FOCUSED_GUTTER
        ));
    }
    let lede = find_rule(&rules, None, ".lede").and_then(|r| r.decl("max-width"));
    let ch = lede
        .as_deref()
        .and_then(|v| v.strip_suffix("ch"))
        .and_then(|n| n.trim().parse::<f64>().ok());
    let rune = num(tokens::lede_max_w());
    let css = ch.map(|n| n * num(type_::LEDE.size) * num(tokens::INTER_CH_EM));
    if css.is_none_or(|c| !close(c, rune)) {
        out.push(format!(
            "tokens::lede_max_w: `.lede` max-width {lede:?} gives {css:?} pt, token {rune} pt"
        ));
    }
    out
}

#[test]
fn fixed_sizes_match_css() {
    let bad = size_mismatches(&load_css());
    assert!(
        bad.is_empty(),
        "token parity: size drift in {}:\n  {}",
        css_path().display(),
        bad.join("\n  ")
    );
}

// ---------------------------------------------------------------------------
// Fluid clamp() helpers
// ---------------------------------------------------------------------------

/// `(selector, property, helper name, helper)`.
type Fluid = (&'static str, &'static str, &'static str, fn(f32) -> f32);

fn fluid_mismatches(css: &str) -> Vec<String> {
    let rules = parse_rules(css);
    let helpers: [Fluid; 6] = [
        (
            ".workspace",
            "padding",
            "workspace_pad",
            tokens::workspace_pad,
        ),
        (
            ".panel__body",
            "padding",
            "panel_body_pad",
            tokens::panel_body_pad,
        ),
        (
            ".focused-panel",
            "padding",
            "focused_panel_pad",
            tokens::focused_panel_pad,
        ),
        (
            ".focused-shell",
            "padding",
            "focused_shell_pad",
            tokens::focused_shell_pad,
        ),
        ("h1", "font-size", "h1_size", tokens::h1_size),
        (
            ".page-head h1",
            "font-size",
            "page_h1_size",
            tokens::page_h1_size,
        ),
    ];
    let mut out = Vec::new();
    for (selector, prop, name, helper) in helpers {
        let value = find_rule(&rules, None, selector).and_then(|r| r.decl(prop));
        let Some((min, frac, max)) = value.as_deref().and_then(parse_clamp) else {
            out.push(format!(
                "tokens::{name}: `{selector}` {prop} {value:?} has no clamp()"
            ));
            continue;
        };
        for viewport in [
            100.0_f32, 400.0, 600.0, 800.0, 1000.0, 1280.0, 1600.0, 4000.0,
        ] {
            let css = (frac * num(viewport)).max(min).min(max);
            let rune = num(helper(viewport));
            if !close(css, rune) {
                out.push(format!(
                    "tokens::{name}({viewport}): `{selector}` {prop} gives {css} pt, helper {rune} pt"
                ));
            }
        }
    }
    out
}

#[test]
fn fluid_helpers_match_css_clamps() {
    let bad = fluid_mismatches(&load_css());
    assert!(
        bad.is_empty(),
        "token parity: fluid drift in {}:\n  {}",
        css_path().display(),
        bad.join("\n  ")
    );
}

// ---------------------------------------------------------------------------
// Padding, margin and gap of the component classes
// ---------------------------------------------------------------------------

/// Which box property a [`BoxRow`] checks.
#[derive(Clone, Copy, Debug)]
enum BoxProp {
    Padding,
    Margin,
    /// Border width, from `border`, `border-<side>` or `border-width`.
    Border,
}

/// All four resolved sides (top, right, bottom, left) of one property of one class, against
/// the token the component uses on each side. A side the stylesheet leaves unset counts as
/// `0` (the initial value for these classes).
struct BoxRow {
    selector: &'static str,
    /// The enclosing at-rule; its declarations cascade over the top-level `base` rule.
    media: Option<&'static str>,
    /// The top-level rule the media rule overrides (usually `selector` itself).
    base: &'static str,
    prop: BoxProp,
    sides: [(f32, &'static str); 4],
}

const ZERO: (f32, &str) = (0.0, "0");

fn all4(t: (f32, &'static str)) -> [(f32, &'static str); 4] {
    [t, t, t, t]
}

fn yx(y: (f32, &'static str), x: (f32, &'static str)) -> [(f32, &'static str); 4] {
    [y, x, y, x]
}

fn top(t: (f32, &'static str)) -> [(f32, &'static str); 4] {
    [t, ZERO, ZERO, ZERO]
}

fn bottom(b: (f32, &'static str)) -> [(f32, &'static str); 4] {
    [ZERO, ZERO, b, ZERO]
}

macro_rules! tok {
    ($t:expr) => {
        ($t, stringify!($t))
    };
}

fn box_table() -> Vec<BoxRow> {
    use BoxProp::{Border, Margin, Padding};
    let row = |selector, prop, sides| BoxRow {
        selector,
        media: None,
        base: selector,
        prop,
        sides,
    };
    vec![
        // Padding.
        row(
            ".button",
            Padding,
            yx(tok!(pad::BUTTON_Y), tok!(pad::BUTTON_X)),
        ),
        row(".field input", Padding, all4(tok!(pad::FIELD_INPUT))),
        row(
            ".badge",
            Padding,
            yx(tok!(pad::BADGE_Y), tok!(pad::BADGE_X)),
        ),
        row(".rail", Padding, all4(tok!(pad::RAIL))),
        BoxRow {
            media: WIDE_ONLY,
            base: ".rail",
            ..row(
                ".rail-collapsed .rail",
                Padding,
                yx(tok!(pad::RAIL), tok!(pad::RAIL_COLLAPSED_X)),
            )
        },
        row(".rail nav a", Padding, all4(tok!(pad::RAIL_LINK))),
        BoxRow {
            media: WIDE_ONLY,
            base: ".rail nav a",
            ..row(
                ".rail-collapsed .rail nav a",
                Padding,
                yx(tok!(pad::RAIL_LINK), tok!(pad::RAIL_LINK_COLLAPSED_X)),
            )
        },
        row(".topbar", Padding, yx(ZERO, tok!(pad::TOPBAR_X))),
        row(
            ".metric-grid article",
            Padding,
            all4(tok!(pad::METRIC_CELL)),
        ),
        row(".filter-bar", Padding, all4(tok!(pad::FILTER_BAR))),
        row(
            ".filter-bar input",
            Padding,
            yx(ZERO, tok!(pad::FILTER_INPUT_X)),
        ),
        row(".data-table th", Padding, all4(tok!(pad::TABLE_CELL))),
        row(".data-table td", Padding, all4(tok!(pad::TABLE_CELL))),
        row(
            ".empty",
            Padding,
            yx(tok!(pad::EMPTY_Y), tok!(pad::EMPTY_X)),
        ),
        row(".alert", Padding, all4(tok!(pad::ALERT))),
        row(".panel__head", Padding, all4(tok!(pad::PANEL_HEAD))),
        row(".setting-row", Padding, all4(tok!(pad::SETTING_ROW))),
        // Margin.
        row(".field", Margin, yx(tok!(margin::FIELD), ZERO)),
        row(".field label", Margin, bottom(tok!(margin::LABEL_BOTTOM))),
        row(".field__error", Margin, top(tok!(margin::FIELD_ERROR_TOP))),
        row(".alert", Margin, yx(tok!(margin::ALERT), ZERO)),
        row(".brand", Margin, bottom(tok!(margin::BRAND_BOTTOM))),
        row(
            ".brand--rail",
            Margin,
            bottom(tok!(margin::BRAND_RAIL_BOTTOM)),
        ),
        row(
            ".status-dot::before",
            Margin,
            [ZERO, tok!(gap::STATUS_DOT), ZERO, ZERO],
        ),
        row(
            ".metric-grid",
            Margin,
            bottom(tok!(margin::METRIC_GRID_BOTTOM)),
        ),
        row(
            ".metric-grid strong",
            Margin,
            yx(tok!(margin::METRIC_VALUE_Y), ZERO),
        ),
        row(
            ".filter-bar",
            Margin,
            bottom(tok!(margin::FILTER_BAR_BOTTOM)),
        ),
        row(".eyebrow", Margin, bottom(tok!(margin::EYEBROW_BOTTOM))),
        row(
            ".breadcrumbs",
            Margin,
            bottom(tok!(margin::BREADCRUMBS_BOTTOM)),
        ),
        row(
            ".breadcrumbs li:not(:last-child)::after",
            Margin,
            [ZERO, ZERO, ZERO, tok!(gap::CRUMB)],
        ),
        row(
            ".setting-row p",
            Margin,
            top(tok!(margin::SETTING_DETAIL_TOP)),
        ),
        row(".actions", Margin, top(tok!(margin::ACTIONS_TOP))),
        row(".text-links", Margin, top(tok!(margin::TEXT_LINKS_TOP))),
        row(".panel", Margin, bottom(tok!(margin::PANEL_BOTTOM))),
        row(".page-head", Margin, bottom(tok!(margin::PAGE_HEAD_BOTTOM))),
        row(".build-mark", Margin, top(tok!(margin::BUILD_MARK_TOP))),
        // Border widths.
        row(".button", Border, all4(tok!(stroke::BORDER))),
        row(".field input", Border, all4(tok!(stroke::BORDER))),
        row(".panel", Border, all4(tok!(stroke::BORDER))),
        row(".focused-panel", Border, all4(tok!(stroke::BORDER))),
        row(".badge", Border, all4(tok!(stroke::HAIR))),
        row(".metric-grid", Border, all4(tok!(stroke::BORDER))),
        row(
            ".metric-grid article",
            Border,
            [ZERO, tok!(stroke::HAIR), ZERO, ZERO],
        ),
        row(".alert", Border, all4(tok!(stroke::BORDER))),
        row(".rail", Border, [ZERO, tok!(stroke::BORDER), ZERO, ZERO]),
        row(".topbar", Border, bottom(tok!(stroke::BORDER))),
        row(".filter-bar", Border, all4(tok!(stroke::BORDER))),
        row(".filter-bar input", Border, all4(tok!(stroke::BORDER))),
        row(".panel__head", Border, bottom(tok!(stroke::HAIR))),
        row(".setting-row", Border, bottom(tok!(stroke::HAIR))),
        row(".rail__glyph", Border, all4(tok!(stroke::HAIR))),
        row(".rail nav a", Border, all4(tok!(stroke::HAIR))),
        row(".brand__mark", Border, all4(tok!(stroke::BORDER))),
    ]
}

/// One border side's width from `border`, `border-<side>` and `border-width` (source order).
fn border_side(rule: &Rule, side: Side) -> Option<f64> {
    let width = |v: &str| {
        if v == "0" || v == "none" {
            return Some(0.0);
        }
        v.split_whitespace().find_map(parse_len)
    };
    let name = ["top", "right", "bottom", "left"][side as usize];
    let mut out = None;
    for (prop, value) in declarations(&rule.body) {
        if prop == "border" || prop == format!("border-{name}") {
            out = width(&value);
        } else if prop == "border-width" {
            let v: Vec<Option<f64>> = value.split_whitespace().map(parse_len).collect();
            out = match v.as_slice() {
                [a] => *a,
                [a, b] => [*a, *b, *a, *b][side as usize],
                [a, b, c] => [*a, *b, *c, *b][side as usize],
                [a, b, c, d] => [*a, *b, *c, *d][side as usize],
                _ => None,
            };
        }
    }
    out
}

/// The rule for a [`BoxRow`]: the top-level `base` declarations, then the media rule's.
fn cascaded(rules: &[Rule], row: &BoxRow) -> Option<Rule> {
    let base = find_rule(rules, None, row.base);
    let Some(media) = row.media else {
        return base;
    };
    let over = find_rule(rules, Some(media), row.selector)?;
    let body = match base {
        Some(b) => format!("{};{}", b.body, over.body),
        None => over.body,
    };
    Some(Rule {
        media: Some(media.to_string()),
        selectors: vec![row.selector.to_string()],
        body,
    })
}

/// `(selector, gap token value, token name)`.
fn gap_table() -> Vec<(&'static str, (f32, &'static str))> {
    vec![
        (".rail nav", tok!(gap::RAIL_NAV)),
        (".rail nav a", tok!(gap::RAIL_LINK)),
        (".brand", tok!(gap::BRAND)),
        (".filter-bar", tok!(gap::FILTER_BAR)),
        (".breadcrumbs ol", tok!(gap::CRUMB)),
        (".panel__head", tok!(gap::PANEL_HEAD)),
        (".setting-row", tok!(gap::SETTING_ROW)),
        (".actions", tok!(gap::ACTIONS)),
        (".text-links", tok!(gap::TEXT_LINKS)),
        (".page-head", tok!(gap::PAGE_HEAD)),
        (".topbar", tok!(gap::TOPBAR)),
    ]
}

fn spacing_mismatches(css: &str) -> Vec<String> {
    let rules = parse_rules(css);
    let mut out = Vec::new();
    for row in box_table() {
        let at = where_(row.media, row.selector);
        let Some(rule) = cascaded(&rules, &row) else {
            out.push(format!("{:?}: no rule {at}", row.prop));
            continue;
        };
        for (side, (rune, token)) in [Side::Top, Side::Right, Side::Bottom, Side::Left]
            .into_iter()
            .zip(row.sides)
        {
            let css = match row.prop {
                BoxProp::Padding => box_side(&rule, "padding", side),
                BoxProp::Margin => box_side(&rule, "margin", side),
                BoxProp::Border => border_side(&rule, side),
            }
            .unwrap_or(0.0);
            if !close(css, num(rune)) {
                out.push(format!(
                    "{token}: {at} {:?} {side:?} is {css} pt, token {rune} pt",
                    row.prop
                ));
            }
        }
    }
    for (selector, (rune, token)) in gap_table() {
        let css = find_rule(&rules, None, selector)
            .and_then(|r| r.decl("gap"))
            .as_deref()
            .and_then(parse_len);
        if css.is_none_or(|c| !close(c, num(rune))) {
            out.push(format!(
                "{token}: `{selector}` gap is {css:?} pt, token {rune} pt"
            ));
        }
    }
    out
}

#[test]
fn component_spacing_matches_css() {
    let bad = spacing_mismatches(&load_css());
    assert!(
        bad.is_empty(),
        "token parity: padding, margin, border or gap drift in {}:\n  {}",
        css_path().display(),
        bad.join("\n  ")
    );
}

// ---------------------------------------------------------------------------
// Colour roles and the compact and narrow bands
// ---------------------------------------------------------------------------

/// `(selector, property, custom property)`: the colour role each surface takes. The
/// components were written to these roles (`ui.p.<role>`); this table pins the stylesheet
/// side, so a role swap in `styles.css` fails here and must be mirrored by hand.
const COLOR_ROLES: &[(&str, &str, &str)] = &[
    ("html", "background", "--canvas"),
    (".rail", "background", "--ink"),
    (".rail", "color", "--panel"),
    (".topbar", "background", "--panel"),
    (".panel", "background", "--panel"),
    (".focused-panel", "background", "--panel"),
    (".metric-grid article", "background", "--panel"),
    (".filter-bar", "background", "--panel"),
    (".button", "background", "--raised"),
    (".button--primary", "background", "--primary"),
    (".button--primary:hover", "background", "--primary-hover"),
    (".field input", "background", "--raised"),
    (".field input:disabled", "background", "--canvas"),
    (".badge", "background", "--raised"),
    (".eyebrow", "color", "--ink-muted"),
    (".lede", "color", "--ink-muted"),
    (".field__error", "color", "--error"),
    (".error-code", "color", "--error"),
    (".status-dot", "color", "--success"),
    (".empty__index", "color", "--border-subtle"),
    (".data-table th", "border-bottom", "--border-subtle"),
];

fn color_role_mismatches(css: &str) -> Vec<String> {
    let rules = parse_rules(css);
    COLOR_ROLES
        .iter()
        .filter_map(|(selector, prop, var)| {
            let value = find_rule(&rules, None, selector).and_then(|r| r.decl(prop));
            let ok = value
                .as_deref()
                .is_some_and(|v| v.contains(&format!("var({var})")));
            (!ok).then(|| format!("`{selector}` {prop} is {value:?}, Rune uses {var}"))
        })
        .collect()
}

#[test]
fn color_roles_match_css() {
    let bad = color_role_mismatches(&load_css());
    assert!(
        bad.is_empty(),
        "token parity: colour role drift in {}:\n  {}",
        css_path().display(),
        bad.join("\n  ")
    );
}

const COMPACT: Option<&str> = Some("@media (max-width: 850px)");
const NARROW: Option<&str> = Some("@media (max-width: 520px)");

/// Columns in a `grid-template-columns` value: `repeat(N, ...)` or a track list.
fn grid_cols(value: &str) -> Option<usize> {
    match value.strip_prefix("repeat(") {
        Some(rest) => rest.split(',').next()?.trim().parse().ok(),
        None => Some(value.split_whitespace().count()),
    }
}

fn band_mismatches(css: &str) -> Vec<String> {
    let rules = parse_rules(css);
    let mut out = Vec::new();
    let cols = |media, selector| {
        find_rule(&rules, media, selector)
            .and_then(|r| r.decl("grid-template-columns"))
            .as_deref()
            .and_then(grid_cols)
    };
    for (media, selector, rune, token) in [
        (
            None,
            ".metric-grid",
            size::METRIC_COLS_WIDE,
            "size::METRIC_COLS_WIDE",
        ),
        (
            COMPACT,
            ".metric-grid",
            size::METRIC_COLS_COMPACT,
            "size::METRIC_COLS_COMPACT",
        ),
        (
            NARROW,
            ".metric-grid",
            size::METRIC_COLS_NARROW,
            "size::METRIC_COLS_NARROW",
        ),
        (
            COMPACT,
            ".rail nav",
            size::RAIL_NAV_COLS_COMPACT,
            "size::RAIL_NAV_COLS_COMPACT",
        ),
    ] {
        let css = cols(media, selector);
        if css != Some(rune) {
            out.push(format!(
                "{token}: {} columns {css:?}, token {rune}",
                where_(media, selector)
            ));
        }
    }
    let h = find_rule(&rules, COMPACT, ".topbar")
        .and_then(|r| r.decl("height"))
        .as_deref()
        .and_then(parse_len);
    if h.is_none_or(|h| !close(h, num(size::TOPBAR_H))) {
        out.push(format!(
            "size::TOPBAR_H: compact `.topbar` height {h:?} pt, token {} pt",
            size::TOPBAR_H
        ));
    }
    out
}

#[test]
fn compact_and_narrow_bands_match_css() {
    let bad = band_mismatches(&load_css());
    assert!(
        bad.is_empty(),
        "token parity: compact or narrow layout drift in {}:\n  {}",
        css_path().display(),
        bad.join("\n  ")
    );
}

// ---------------------------------------------------------------------------
// Self-checks: prove the guard fires
// ---------------------------------------------------------------------------

#[test]
fn self_check_unknown_token_detector_fires() {
    let css = ":root { --canvas: #e8e1d4; --new-token: #000000; }\n.x { color: red; }";
    let vars = root_vars(css);
    let unknown = unknown_tokens(&vars, &known_var_names());
    assert_eq!(
        unknown,
        vec!["--new-token".to_string()],
        "the unknown-token detector must report --new-token"
    );
}

#[test]
fn self_check_parser_handles_media_and_comments() {
    let css = "/* a { b } */ .a, .b:hover { background: white; }\n@media (max-width: 40rem) { .a { width: 1px; } }";
    let rules = parse_rules(css);
    assert_eq!(rules.len(), 2);
    assert!(rules[0].has_selector(".b:hover") && rules[0].media.is_none());
    assert_eq!(rules[1].media.as_deref(), Some("@media (max-width: 40rem)"));
    assert_eq!(parse_len("40rem"), Some(640.0));
    assert_eq!(parse_hex("#fff"), Some(0xFFFFFF));
}

#[test]
fn self_check_box_and_font_parsers() {
    let rules = parse_rules(
        ".a { padding: 1rem 2px; margin: 0 0 .5rem; margin-bottom: 3px; padding-inline: 4px; font: 800 .75rem var(--mono); }",
    );
    let a = find_rule(&rules, None, ".a").unwrap();
    assert_eq!(box_side(&a, "padding", Side::Top), Some(16.0));
    assert_eq!(box_side(&a, "padding", Side::Left), Some(4.0));
    assert_eq!(box_side(&a, "margin", Side::Bottom), Some(3.0));
    assert_eq!(font_of(&a), (Some(800.0), Some(12.0)));
    assert_eq!(
        parse_clamp("clamp(2rem, 8vh, 6rem) 0"),
        Some((32.0, 0.08, 96.0))
    );
}

/// The real stylesheet with the first `from` replaced by `to` (which must change it).
fn mutated(from: &str, to: &str) -> String {
    let css = std::fs::read_to_string(default_css_path()).expect("read styles.css");
    assert!(
        css.contains(from),
        "self-check: `{from}` is no longer in styles.css; update the self-check"
    );
    css.replacen(from, to, 1)
}

/// Runs one test of this binary with `ARC_STYLES_CSS` pointing at `css` (written to `file`).
fn run_with_styles(test: &str, file: &str, css: &str) -> std::process::Output {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(file);
    std::fs::write(&path, css).expect("write stylesheet copy");
    std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([test, "--exact", "--test-threads=1"])
        .env(STYLES_ENV, &path)
        .output()
        .expect("run the test binary")
}

/// A copy of the real stylesheet with `.button`'s font size changed from `.75rem` to `.8rem`.
fn modified_css() -> String {
    let from = "font: 800 .75rem var(--mono); text-decoration: none; text-transform: uppercase; cursor: pointer;";
    mutated(from, &from.replace(".75rem", ".8rem"))
}

/// `.button` with a different bottom padding only (`.72rem 1rem .5rem`).
fn one_sided_button_padding() -> String {
    mutated(
        "color: var(--ink); padding: .72rem 1rem; font: 800 .75rem",
        "color: var(--ink); padding: .72rem 1rem .5rem; font: 800 .75rem",
    )
}

#[test]
fn self_check_one_sided_padding_fails_through_the_env_override() {
    let bad = spacing_mismatches(&one_sided_button_padding());
    assert!(
        bad.iter()
            .any(|m| m.contains("pad::BUTTON_Y") && m.contains("Bottom")),
        "a changed `.button` bottom padding must fail, got {bad:?}"
    );
    let out = run_with_styles(
        "component_spacing_matches_css",
        "styles-button-padding.css",
        &one_sided_button_padding(),
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        !out.status.success() && stdout.contains("pad::BUTTON_Y") && stdout.contains("1 failed"),
        "component_spacing_matches_css must fail on the one-sided padding copy:\n{stdout}"
    );
}

#[test]
fn self_check_review_mutations_are_caught() {
    type Check = fn(&str) -> Vec<String>;
    let cases: [(&str, &str, &str, Check, &str); 8] = [
        (
            "border: 2px solid var(--border); border-radius: 0; background: var(--raised); padding: .8rem;",
            "border: 3px solid var(--border); border-radius: 0; background: var(--raised); padding: .8rem;",
            "field input border 3px",
            spacing_mismatches,
            "stroke::BORDER",
        ),
        (
            "background: var(--ink); color: var(--panel); padding: 1.2rem;",
            "background: var(--panel); color: var(--panel); padding: 1.2rem;",
            "rail background",
            color_role_mismatches,
            "--ink",
        ),
        (
            "background: var(--ink); color: var(--panel); padding: 1.2rem;",
            "background: var(--ink); color: var(--panel); padding: 1.4rem;",
            "rail padding",
            spacing_mismatches,
            "pad::RAIL",
        ),
        (
            ".topbar { height: 3.5rem; }",
            ".topbar { height: 4rem; }",
            "compact topbar height",
            band_mismatches,
            "size::TOPBAR_H",
        ),
        (
            ".rail nav { grid-template-columns: repeat(2, 1fr); }",
            ".rail nav { grid-template-columns: repeat(3, 1fr); }",
            "compact nav columns",
            band_mismatches,
            "RAIL_NAV_COLS_COMPACT",
        ),
        (
            "font: 800 .7rem var(--mono); }",
            "font: 800 .8rem var(--mono); }",
            "glyph font",
            type_ramp_mismatches,
            "type_::GLYPH",
        ),
        (
            "font-size: .62rem; font-weight: 800; }",
            "font-size: .7rem; font-weight: 800; }",
            "badge size",
            type_ramp_mismatches,
            "type_::BADGE",
        ),
        (
            "padding: .72rem 1rem; font: 800 .75rem",
            "padding: .72rem 1rem .5rem; font: 800 .75rem",
            "button bottom padding",
            spacing_mismatches,
            "pad::BUTTON_Y",
        ),
    ];
    for (from, to, what, check, token) in cases {
        let bad = check(&mutated(from, to));
        assert!(
            bad.iter().any(|m| m.contains(token)),
            "mutation `{what}` must report {token}, got {bad:?}"
        );
    }
}

#[test]
fn self_check_a_modified_stylesheet_fails() {
    // In process: the type ramp check reports the changed `.button` size.
    let bad = type_ramp_mismatches(&modified_css());
    assert!(
        bad.iter()
            .any(|m| m.contains("type_::BUTTON") && m.contains("`.button`")),
        "a `.button` font of .8rem must fail the type ramp check, got {bad:?}"
    );

    // Through ARC_STYLES_CSS: rerun this binary's `type_ramp_matches_css` against the
    // modified copy (must fail) and an unmodified copy (must pass).
    let failed = run_with_styles(
        "type_ramp_matches_css",
        "styles-modified.css",
        &modified_css(),
    );
    let stdout = String::from_utf8_lossy(&failed.stdout);
    assert!(
        !failed.status.success() && stdout.contains("type_::BUTTON") && stdout.contains("1 failed"),
        "ARC_STYLES_CSS pointing at a modified stylesheet must fail on type_::BUTTON:\n{stdout}"
    );
    let original = std::fs::read_to_string(default_css_path()).expect("read styles.css");
    let passed = run_with_styles("type_ramp_matches_css", "styles-original.css", &original);
    assert!(
        passed.status.success(),
        "an unmodified copy must pass:\n{}",
        String::from_utf8_lossy(&passed.stdout)
    );
}
