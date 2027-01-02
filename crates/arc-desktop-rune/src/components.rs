//! Workbench components on Rune primitives.
//!
//! Each builder mirrors one class in `crates/arc-cli/templates/public/styles.css` (named in its
//! doc) and takes every length, colour and type style from [`Ui`] and the token modules; no
//! design number is typed here. `tests/token_parity.rs` compares those tokens with the
//! stylesheet (the `:root` variables, the type ramp, the fixed sizes, the fluid `clamp()`
//! helpers and the padding, margin and gap of the classes listed there). It runs with
//! `cargo test` here and in the `arc-desktop-rune` CI job. Rules that hold everywhere:
//!
//! - every corner is square (no radius anywhere);
//! - Rune borders take no layout space, so padding is the CSS padding plus the border width;
//! - press handlers are `Fn(&mut S)` closures, so builders work with any app state;
//! - builders that can appear more than once among siblings (alerts, badges, toasts, empty
//!   states, tables, grids, page heads, brands) take an explicit element key.

use rune::{
    Align, Autofill, Current, El, GridTrack, InputMode, LiveRegion, SecretInput, TextDecoration,
    TextEdit, Tx, col, el, row, secret_input, text, text_input,
};

use crate::data::{Crumb, FieldKind, FieldSpec, FieldValue, Metric};
use crate::tokens::{
    Breakpoint, gap, h1_margin_bottom, lede_max_w, margin, pad, panel_body_pad, shadow, size,
    space, stroke, type_,
};
use crate::ui::{Tone, Ui, Variant, upper};

// ---------------------------------------------------------------------------------------------
// Type

/// `.eyebrow`: mono uppercase kicker above a heading.
pub fn eyebrow(ui: &Ui, s: &str) -> El {
    upper(s, type_::EYEBROW, ui.p.ink_muted).mb(margin::EYEBROW_BOTTOM)
}

/// Focused-page `h1` (sign in): fluid 35.2 to 70.4 pt, bottom margin `.67em` of that size.
pub fn h1(ui: &Ui, s: &str) -> El {
    text(s.to_string())
        .font(type_::h1(ui.width))
        .color(ui.p.ink)
        .role("heading")
        .level(1)
        .mb(h1_margin_bottom(ui.width))
}

/// `.page-head h1`: fluid 32 to 56 pt, no bottom margin.
pub fn page_h1(ui: &Ui, s: &str) -> El {
    text(s.to_string())
        .font(type_::page_h1(ui.width))
        .color(ui.p.ink)
        .role("heading")
        .level(1)
}

/// `h2`: 16 pt bold.
pub fn h2(ui: &Ui, s: &str) -> El {
    text(s.to_string())
        .font(type_::H2)
        .color(ui.p.ink)
        .role("heading")
        .level(2)
}

/// `.lede`: muted intro paragraph, at most `42ch` wide ([`lede_max_w`]).
pub fn lede(ui: &Ui, s: &str) -> El {
    text(s.to_string())
        .font(type_::LEDE)
        .color(ui.p.ink_muted)
        .wrap()
        .max_w(lede_max_w())
        .mb(margins::LEDE.bottom)
}

/// Body paragraph.
pub fn body(ui: &Ui, s: &str) -> El {
    text(s.to_string()).font(type_::BODY).color(ui.p.ink).wrap()
}

/// Muted body paragraph (`.muted`).
pub fn muted(ui: &Ui, s: &str) -> El {
    text(s.to_string())
        .font(type_::BODY)
        .color(ui.p.ink_muted)
        .wrap()
}

/// Inline mono uppercase text (`.mono`).
pub fn mono(ui: &Ui, s: &str) -> El {
    upper(s, type_::TOPBAR_MONO, ui.p.ink)
}

/// Inline `.mono` inheriting body size (16 pt, 400, .06em): panel-head trailing text.
pub fn mono_inline(ui: &Ui, s: &str) -> El {
    upper(s, type_::MONO_INLINE, ui.p.ink)
}

/// `.build-mark`: the footer under the focused panel.
pub fn build_mark(ui: &Ui, s: &str) -> El {
    upper(s, type_::BUILD_MARK, ui.p.ink_muted).mt(margin::BUILD_MARK_TOP)
}

/// `.error-code`.
pub fn error_code(ui: &Ui, s: &str) -> El {
    upper(s, type_::ERROR_CODE, ui.p.error)
}

// ---------------------------------------------------------------------------------------------
// Brand

/// `.brand`: the 32 pt amber mark and the app name. On the rail the name is white and the
/// brand sits 32 pt above the navigation; collapsed, only the centred mark remains.
pub fn brand(ui: &Ui, key: impl Into<String>, name: &str, on_rail: bool, collapsed: bool) -> El {
    let p = ui.p;
    let mark = el()
        .size(size::BRAND_MARK, size::BRAND_MARK)
        .fill(p.primary)
        .border(stroke::BORDER, p.border)
        .center()
        .child(upper("A", type_::BRAND, p.ink))
        .a11y_hidden();
    let mut r = row()
        .key(key.into())
        .role("img")
        .label(name.to_string())
        .items_center()
        .gap(gap::BRAND)
        .child(mark);
    if on_rail && collapsed {
        r = r.w_full().justify_center();
    } else {
        r = r.child(upper(name, type_::BRAND, if on_rail { p.white } else { p.ink }).a11y_hidden());
    }
    r.mb(if on_rail {
        margin::BRAND_RAIL_BOTTOM
    } else {
        margin::BRAND_BOTTOM
    })
}

// ---------------------------------------------------------------------------------------------
// Buttons

/// `.button` / `.button--primary`. Use `.w_full()` on the result for `.button--wide`.
pub fn button<S: 'static>(
    ui: &Ui,
    key: impl Into<String>,
    label: &str,
    variant: Variant,
    on_press: impl Fn(&mut S) + 'static,
) -> El {
    button_state(ui, key, label, variant, false, on_press)
}

/// [`button`] that can be disabled (canvas fill, muted text, no hover, not pressable).
pub fn button_state<S: 'static>(
    ui: &Ui,
    key: impl Into<String>,
    label: &str,
    variant: Variant,
    disabled: bool,
    on_press: impl Fn(&mut S) + 'static,
) -> El {
    let p = ui.p;
    let (fill, hover) = match variant {
        Variant::Default => (p.raised, p.white),
        Variant::Primary => (p.primary, p.primary_hover),
    };
    let b = row()
        .key(key.into())
        .role("button")
        .label(label.to_string())
        .focusable(!disabled)
        .justify_center()
        .items_center()
        .px(pad::BUTTON_X + stroke::BORDER)
        .py(pad::BUTTON_Y + stroke::BORDER)
        .min_h(ui.min_target)
        .min_w(ui.min_target)
        .border(stroke::BORDER, p.border);
    if disabled {
        return b
            .disabled(true)
            .fill(p.canvas)
            .child(upper(label, type_::BUTTON, p.ink_muted).a11y_hidden());
    }
    let b = press(b.fill(fill).hover(hover), on_press)
        .child(upper(label, type_::BUTTON, p.ink).a11y_hidden());
    match variant {
        Variant::Primary => b.box_shadow(ui.hard_shadow(shadow::BUTTON)),
        Variant::Default => b,
    }
}

/// Makes `el` a button-like control: `on_press` runs on click, Space and Return (HTML
/// `<button>` behaviour; Rune's native default leaves Return to links and rows). Every
/// button the library builds goes through this.
pub fn press<S: 'static>(el: El, on_press: impl Fn(&mut S) + 'static) -> El {
    el.press_on_return().on_press(on_press)
}

/// `.actions`: a wrapping row of buttons 32 pt below a form.
pub fn actions(children: Vec<El>) -> El {
    row()
        .flex_wrap()
        .items_center()
        .gap(gap::ACTIONS)
        .mt(margin::ACTIONS_TOP)
        .children(children)
}

/// `.text-links`: links spread across a row (stacked on narrow windows).
pub fn text_links(ui: &Ui, children: Vec<El>) -> El {
    let base = if ui.bp == Breakpoint::Narrow {
        col().gap(gap::TEXT_LINKS)
    } else {
        row().justify_between().gap(gap::TEXT_LINKS)
    };
    base.w_full().mt(margin::TEXT_LINKS_TOP).children(children)
}

/// A text link (underlined, inherits ink).
pub fn text_link<S: 'static>(
    ui: &Ui,
    key: impl Into<String>,
    label: &str,
    on_press: impl Fn(&mut S) + 'static,
) -> El {
    hit_target_min(
        text(label.to_string())
            .font(type_::TEXT_LINKS)
            .color(ui.p.ink)
            .text_decoration(TextDecoration::underline(0..label.len()))
            .a11y_hidden(),
        type_::TEXT_LINKS.line_height,
        ui.min_target,
    )
    .key(key.into())
    .role("link")
    .label(label.to_string())
    .focusable(true)
    .on_press(on_press)
}

/// The desktop floor for a pointer target (WCAG 2.5.8): 24 x 24 pt, used by [`hit_target`].
/// The builders read the frame's value, [`Ui::min_target`], which touch apps raise (see
/// `arc_mobile_rune::touch::MIN_TARGET`: 48 pt on Android, 44 pt on iOS).
pub const MIN_TARGET: f32 = size::MIN_TARGET;

/// Wraps inline text of line height `line` in a box at least [`MIN_TARGET`] tall and wide,
/// centred, with negative vertical margins so the text keeps its place in the flow.
pub fn hit_target(content: El, line: f32) -> El {
    hit_target_min(content, line, MIN_TARGET)
}

/// [`hit_target`] with an explicit minimum side (the builders pass [`Ui::min_target`]).
pub fn hit_target_min(content: El, line: f32, min: f32) -> El {
    let bleed = ((min - line) / 2.0).max(0.0);
    row()
        .min_h(min)
        .min_w(min)
        .my(-bleed)
        .items_center()
        .justify_center()
        .child(content)
}

// ---------------------------------------------------------------------------------------------
// Fields

/// The `<input>` of a `.field`, without its handlers. Password values render as Rune's
/// [`secret_input`] (always masked, zeroized, no copy or undo).
fn field_input(ui: &Ui, spec: &FieldSpec<'_>) -> El {
    let p = ui.p;
    let invalid = spec.error.is_some();
    let base = match spec.value {
        FieldValue::Text(edit, kind) => {
            let input = text_input(edit, type_::BODY).single_line();
            match kind {
                // `inputmode="email"`: the email keyboard, no autocapitalize or autocorrect.
                FieldKind::Email => input.autofill(Autofill::Email).input_mode(InputMode::Email),
                FieldKind::Text => input,
            }
        }
        FieldValue::Secret(secret, kind) => secret_input(secret, type_::BODY)
            .single_line()
            .autofill(kind.autofill()),
    };
    let mut input = base
        .key(spec.key.to_string())
        .label(spec.label.to_string())
        .w_full()
        .padding(pad::FIELD_INPUT + stroke::BORDER)
        .fill(if spec.disabled { p.canvas } else { p.raised })
        .border(stroke::BORDER, if invalid { p.error } else { p.border })
        .color(if spec.disabled { p.ink_muted } else { p.ink })
        .caret_color(p.ink)
        .min_h(ui.min_target)
        .invalid(invalid)
        .required(spec.required);
    if let Some(hint) = spec.enter_key {
        input = input.enter_key_hint(hint);
    }
    if !spec.placeholder.is_empty() {
        input = input.placeholder(spec.placeholder.to_string(), p.ink_muted);
    }
    if let Some(err) = spec.error {
        input = input.description(err.to_string());
    }
    if spec.disabled {
        input = input.disabled(true).read_only(true);
    }
    input
}

/// Wraps an input with its label, error and help lines.
fn field_frame(ui: &Ui, spec: &FieldSpec<'_>, input: El) -> El {
    let p = ui.p;
    let mut c = col()
        .key(format!("{}-field", spec.key))
        .w_full()
        .my(margin::FIELD)
        .child(
            upper(spec.label, type_::LABEL, p.ink)
                .mb(margin::LABEL_BOTTOM)
                .a11y_hidden(),
        )
        .child(input);
    if let Some(err) = spec.error {
        c = c.child(
            text(err.to_string())
                .key(format!("{}-error", spec.key))
                .font(type_::FIELD_ERROR)
                .color(p.error)
                .wrap()
                .w_full()
                .mt(margin::FIELD_ERROR_TOP),
        );
    }
    if let Some(help) = spec.help {
        c = c.child(
            text(help.to_string())
                .font(type_::FIELD_ERROR)
                .color(p.ink_muted)
                .wrap()
                .w_full()
                .mt(margin::FIELD_ERROR_TOP),
        );
    }
    c
}

/// `.field`: label, full-width input bound to `on_edit`, and the error line (`.field--invalid`).
///
/// # Panics
///
/// If `spec` is a [`FieldSpec::password`]; render those with [`password_field`].
pub fn field<S: 'static>(
    ui: &Ui,
    spec: FieldSpec<'_>,
    on_edit: impl for<'a> Fn(&'a mut S) -> &'a mut TextEdit + 'static,
) -> El {
    let input = text_field_input(ui, &spec).on_edit(on_edit);
    field_frame(ui, &spec, input)
}

/// [`field`] whose Return key runs `on_submit` (a form's submit button).
pub fn field_submit<S: 'static>(
    ui: &Ui,
    spec: FieldSpec<'_>,
    on_edit: impl for<'a> Fn(&'a mut S) -> &'a mut TextEdit + 'static,
    on_submit: impl Fn(&mut S, &mut Tx) + 'static,
) -> El {
    let input = text_field_input(ui, &spec)
        .on_edit(on_edit)
        .on_submit(on_submit);
    field_frame(ui, &spec, input)
}

/// A password `.field` over a [`SecretInput`] bound to `on_edit`. Read the value at submit
/// with [`SecretInput::expose_secret`] instead of copying it into a `String`.
///
/// # Panics
///
/// If `spec` is a plain [`FieldSpec::new`]; render those with [`field`].
pub fn password_field<S: 'static>(
    ui: &Ui,
    spec: FieldSpec<'_>,
    on_edit: impl for<'a> Fn(&'a mut S) -> &'a mut SecretInput + 'static,
) -> El {
    let input = secret_field_input(ui, &spec).on_secret_edit(on_edit);
    field_frame(ui, &spec, input)
}

/// [`password_field`] whose Return key runs `on_submit`.
pub fn password_field_submit<S: 'static>(
    ui: &Ui,
    spec: FieldSpec<'_>,
    on_edit: impl for<'a> Fn(&'a mut S) -> &'a mut SecretInput + 'static,
    on_submit: impl Fn(&mut S, &mut Tx) + 'static,
) -> El {
    let input = secret_field_input(ui, &spec)
        .on_secret_edit(on_edit)
        .on_submit(on_submit);
    field_frame(ui, &spec, input)
}

fn text_field_input(ui: &Ui, spec: &FieldSpec<'_>) -> El {
    assert!(
        matches!(spec.value, FieldValue::Text(..)),
        "field {:?}: a password FieldSpec needs password_field",
        spec.key
    );
    field_input(ui, spec)
}

fn secret_field_input(ui: &Ui, spec: &FieldSpec<'_>) -> El {
    assert!(
        matches!(spec.value, FieldValue::Secret(..)),
        "field {:?}: a text FieldSpec needs field",
        spec.key
    );
    field_input(ui, spec)
}

// ---------------------------------------------------------------------------------------------
// Feedback

/// `.alert--*`: a 2 pt toned box. Errors are announced at once (`role="alert"`), the rest
/// politely.
pub fn alert(ui: &Ui, key: impl Into<String>, tone: Tone, msg: &str) -> El {
    let p = ui.p;
    let mut a = col()
        .key(key.into())
        .w_full()
        .padding(pad::ALERT + stroke::BORDER)
        .my(margin::ALERT)
        .border(stroke::BORDER, tone.color(p))
        .label(msg.to_string())
        .child(
            text(msg.to_string())
                .font(type_::BODY)
                .color(p.ink)
                .wrap()
                .w_full()
                .a11y_hidden(),
        );
    if let Some(bg) = tone.alert_bg(p) {
        a = a.fill(bg);
    }
    if tone == Tone::Error {
        a.role("alert").live_region(LiveRegion::Assertive)
    } else {
        a.role("status").live_region(LiveRegion::Polite)
    }
}

/// `.badge` / `.badge--*`: a small bordered mono label.
pub fn badge(ui: &Ui, key: impl Into<String>, label: &str, tone: Tone) -> El {
    let p = ui.p;
    el().key(key.into())
        .role("status")
        .label(label.to_string())
        .px(pad::BADGE_X + stroke::HAIR)
        .py(pad::BADGE_Y + stroke::HAIR)
        .fill(p.raised)
        .border(stroke::HAIR, tone.color(p))
        .child(upper(label, type_::BADGE, tone.text(p)).a11y_hidden())
}

/// `.status-dot`: an 8.8 pt success square and a mono label.
pub fn status_dot(ui: &Ui, label: &str) -> El {
    let p = ui.p;
    row()
        .role("status")
        .label(label.to_string())
        .items_center()
        .gap(gap::STATUS_DOT)
        .child(
            el().size(size::STATUS_DOT, size::STATUS_DOT)
                .fill(p.success)
                .a11y_hidden(),
        )
        .child(
            text(label.to_string())
                .font(type_::STATUS)
                .color(p.success)
                .a11y_hidden(),
        )
}

/// A transient toast pinned to the bottom-right corner; Escape or its Dismiss button (keyed
/// `"{key}-dismiss"`) closes it. Desktop only: the web design system has no toast, so it reuses
/// the alert padding and the button shadow.
pub fn toast<S: 'static>(
    ui: &Ui,
    key: impl Into<String>,
    tone: Tone,
    msg: &str,
    on_dismiss: impl Fn(&mut S) + Clone + 'static,
) -> El {
    let p = ui.p;
    let dismiss = on_dismiss.clone();
    let key = key.into();
    let dismiss_key = format!("{key}-dismiss");
    let mut t = row()
        .key(key)
        .role(if tone == Tone::Error {
            "alert"
        } else {
            "status"
        })
        .live_region(if tone == Tone::Error {
            LiveRegion::Assertive
        } else {
            LiveRegion::Polite
        })
        .label(msg.to_string())
        .items_center()
        .gap(space::S4)
        .max_w(size::TOAST_MAX_W)
        .padding(pad::ALERT + stroke::BORDER)
        .border(stroke::BORDER, tone.color(p))
        .box_shadow(ui.hard_shadow(shadow::BUTTON))
        .pin(None, None, Some(space::S6), Some(space::S6))
        .on_escape(move |s: &mut S, _| dismiss(s))
        .child(
            text(msg.to_string())
                .font(type_::BODY)
                .color(p.ink)
                .wrap()
                .shrink()
                .a11y_hidden(),
        )
        .child(press(
            hit_target_min(
                upper("Dismiss", type_::BUTTON, p.ink).a11y_hidden(),
                type_::BUTTON.line_height,
                ui.min_target,
            )
            .key(dismiss_key)
            .role("button")
            .label("Dismiss")
            .focusable(true)
            .px(space::S1),
            on_dismiss,
        ));
    t = t.fill(tone.alert_bg(p).unwrap_or(p.raised));
    t
}

// ---------------------------------------------------------------------------------------------
// Panels

/// `.panel`: a 2 pt bordered panel surface, optionally with a `.panel__head`.
pub fn panel(ui: &Ui, key: impl Into<String>, head: Option<El>, body: El) -> El {
    let mut c = col()
        .key(key.into())
        .w_full()
        .padding(stroke::BORDER)
        .fill(ui.p.panel)
        .border(stroke::BORDER, ui.p.border)
        .mb(margin::PANEL_BOTTOM);
    if let Some(h) = head {
        c = c.child(h);
    }
    c.child(body)
}

/// `.panel__head`: title left, optional trailing content right, hairline below.
pub fn panel_head(ui: &Ui, title: &str, trailing: Option<El>) -> El {
    let mut r = row()
        .w_full()
        .items_center()
        .justify_between()
        .gap(gap::PANEL_HEAD)
        .padding(pad::PANEL_HEAD)
        .pb(pad::PANEL_HEAD + stroke::HAIR)
        .border_sides([0.0, 0.0, stroke::HAIR, 0.0], ui.p.border)
        .child(h2(ui, title));
    if let Some(t) = trailing {
        r = r.child(t);
    }
    r
}

/// `.panel__body`: fluid padding (16 to 24 pt).
pub fn panel_body(ui: &Ui, children: Vec<El>) -> El {
    col()
        .w_full()
        .padding(panel_body_pad(ui.width))
        .children(children)
}

/// `.setting-row`: title and muted detail on the left, a control on the right. Pass
/// `last = true` for the final row (no hairline).
pub fn setting_row(ui: &Ui, title: &str, detail: &str, control: El, last: bool) -> El {
    let p = ui.p;
    let mut r = row()
        .w_full()
        .items_center()
        .justify_between()
        .gap(gap::SETTING_ROW)
        .padding(pad::SETTING_ROW)
        .child(
            col()
                .grow(1.0)
                .shrink()
                .min_w(0.0)
                .child(h2(ui, title))
                .child(muted(ui, detail).mt(margin::SETTING_DETAIL_TOP).w_full()),
        )
        .child(control);
    if !last {
        r = r
            .pb(pad::SETTING_ROW + stroke::HAIR)
            .border_sides([0.0, 0.0, stroke::HAIR, 0.0], p.border);
    }
    r
}

/// `.metric-grid`: 4, 2 or 1 columns by breakpoint, hairlines between cells (keyed
/// `"metric-{i}"` inside the grid).
pub fn metric_grid(ui: &Ui, key: impl Into<String>, metrics: &[Metric<'_>]) -> El {
    let p = ui.p;
    let cols = match ui.bp {
        Breakpoint::Wide => size::METRIC_COLS_WIDE,
        Breakpoint::Compact => size::METRIC_COLS_COMPACT,
        Breakpoint::Narrow => size::METRIC_COLS_NARROW,
    };
    let n = metrics.len();
    let cells = metrics.iter().enumerate().map(|(i, m)| {
        let last = i + 1 == n;
        // Wide: right hairline except the last; Compact: also none at the end of each row;
        // Narrow: bottom hairlines instead (none on the last).
        let (right, bottom) = match ui.bp {
            Breakpoint::Wide => (!last, false),
            Breakpoint::Compact => (!last && (i + 1) % cols != 0, false),
            Breakpoint::Narrow => (false, !last),
        };
        let r = if right { stroke::HAIR } else { 0.0 };
        let b = if bottom { stroke::HAIR } else { 0.0 };
        col()
            .key(format!("metric-{i}"))
            .role("group")
            .label(format!("{}: {}", m.label, m.value))
            .min_w(0.0)
            .padding(pad::METRIC_CELL)
            .pr(pad::METRIC_CELL + r)
            .pb(pad::METRIC_CELL + b)
            .fill(p.panel)
            .border_sides([0.0, r, b, 0.0], p.border)
            .child(
                text(m.label.to_string())
                    .font(type_::METRIC_LABEL)
                    .color(p.ink_muted)
                    .wrap()
                    .w_full(),
            )
            .child(
                text(m.value.to_string())
                    .font(type_::METRIC_VALUE)
                    .color(p.ink)
                    .my(margin::METRIC_VALUE_Y),
            )
            .child(
                text(m.note.to_string())
                    .font(type_::METRIC_LABEL)
                    .color(p.ink_muted)
                    .wrap()
                    .w_full(),
            )
    });
    let tracks = vec![GridTrack::new(0.0, 1.0); cols];
    el().key(key.into())
        .w_full()
        .grid_columns(&tracks)
        .padding(stroke::BORDER)
        .border(stroke::BORDER, p.border)
        .mb(margin::METRIC_GRID_BOTTOM)
        .children(cells)
}

/// `.page-head`: eyebrow and page title, optional trailing status; stacks when narrow.
pub fn page_head(
    ui: &Ui,
    key: impl Into<String>,
    eyebrow_text: &str,
    title: &str,
    trailing: Option<El>,
) -> El {
    let lead = col()
        .shrink()
        .min_w(0.0)
        .child(eyebrow(ui, eyebrow_text))
        .child(page_h1(ui, title));
    let mut r = if ui.bp == Breakpoint::Narrow {
        col().items_start().gap(space::S1)
    } else {
        row().items_start().justify_between().gap(gap::PAGE_HEAD)
    };
    r = r
        .key(key.into())
        .w_full()
        .mb(margin::PAGE_HEAD_BOTTOM)
        .child(lead);
    if let Some(t) = trailing {
        r = r.child(t);
    }
    r
}

/// `.breadcrumbs`: links separated by "/", the current page last (`aria-current="page"`).
pub fn breadcrumbs<S: 'static, R: Clone + 'static>(
    ui: &Ui,
    crumbs: &[Crumb<R>],
    go: impl Fn(&mut S, R) + Clone + 'static,
) -> El {
    let p = ui.p;
    let n = crumbs.len();
    let mut r = row()
        .key("breadcrumbs")
        .role("navigation")
        .label("Breadcrumb")
        .flex_wrap()
        .items_center()
        .gap(gap::CRUMB)
        .mb(margin::BREADCRUMBS_BOTTOM);
    for (i, c) in crumbs.iter().enumerate() {
        let item = match &c.route {
            Some(route) => {
                let route = route.clone();
                let go = go.clone();
                let target = hit_target_min(
                    upper(c.label.clone(), type_::CRUMB, p.ink_muted)
                        .text_decoration(TextDecoration::underline(0..c.label.len()))
                        .a11y_hidden(),
                    type_::CRUMB.line_height,
                    ui.min_target,
                );
                // The first crumb starts at the content edge even when its target is wider than
                // its text (touch screens); on desktop the text is wider than 24 pt anyway.
                let target = if i == 0 {
                    target.justify_start()
                } else {
                    target
                };
                target
                    .key(c.key.clone())
                    .role("link")
                    .label(c.label.clone())
                    .focusable(true)
                    .on_press(move |s: &mut S| go(s, route.clone()))
            }
            None => upper(c.label.clone(), type_::CRUMB, p.ink)
                .key(c.key.clone())
                .current(Current::Page),
        };
        r = r.child(item);
        if i + 1 < n {
            r = r.child(
                text("/")
                    .font(type_::CRUMB)
                    .color(p.border_subtle)
                    .a11y_hidden(),
            );
        }
    }
    r
}

/// `.empty`: a big muted index, a title and a muted explanation, centred.
pub fn empty_state(ui: &Ui, key: impl Into<String>, index: &str, title: &str, detail: &str) -> El {
    let p = ui.p;
    col()
        .key(key.into())
        .w_full()
        .items_center()
        .py(pad::EMPTY_Y)
        .px(pad::EMPTY_X)
        .child(
            text(index.to_string())
                .font(type_::EMPTY_INDEX)
                .color(p.border_subtle)
                .a11y_hidden(),
        )
        .child(h2(ui, title).mb(margin::H2_EM * type_::H2.size))
        .child(
            text(detail.to_string())
                .font(type_::BODY)
                .color(p.ink_muted)
                .align(Align::Center)
                .wrap()
                .w_full()
                .mb(margins::P.bottom),
        )
}

/// `.data-table`: a header row and rows sharing one column track list; `empty` replaces the
/// rows when there are none.
pub fn data_table(
    ui: &Ui,
    key: impl Into<String>,
    cols: &[&str],
    rows: &[Vec<String>],
    empty: El,
) -> El {
    let p = ui.p;
    let tracks = vec![GridTrack::new(0.0, 1.0); cols.len().max(1)];
    let cell = |content: El| {
        el().min_w(0.0)
            .padding(pad::TABLE_CELL)
            .pb(pad::TABLE_CELL + stroke::HAIR)
            .border_sides([0.0, 0.0, stroke::HAIR, 0.0], p.border_subtle)
            .child(content)
    };
    let header = el()
        .key("thead")
        .role("row")
        .w_full()
        .grid_columns(&tracks)
        .children(cols.iter().map(|c| {
            cell(upper(*c, type_::TH, p.ink))
                .role("columnheader")
                .label(c.to_string())
        }));
    let mut table = col().key(key.into()).role("table").w_full().child(header);
    if rows.is_empty() {
        return table.child(empty);
    }
    for (i, r) in rows.iter().enumerate() {
        table = table.child(
            el().key(format!("row-{i}"))
                .role("row")
                .w_full()
                .grid_columns(&tracks)
                .children(r.iter().map(|v| {
                    cell(
                        text(v.clone())
                            .font(type_::BODY)
                            .color(p.ink)
                            .wrap()
                            .w_full(),
                    )
                    .role("cell")
                })),
        );
    }
    table
}

/// `.filter-bar`: a label, a search input and Apply / Clear buttons; stacks at 640 pt and below.
pub fn filter_bar<S: 'static>(
    ui: &Ui,
    label: &str,
    edit: &TextEdit,
    on_edit: impl for<'a> Fn(&'a mut S) -> &'a mut TextEdit + 'static,
    on_apply: impl Fn(&mut S) + Clone + 'static,
    on_clear: impl Fn(&mut S) + 'static,
) -> El {
    let p = ui.p;
    let stacked = ui.width <= size::FILTER_STACK;
    // Never below the frame's touch target (equal to `FILTER_H` on desktop).
    let filter_h = size::FILTER_H.max(ui.min_target);
    let submit = on_apply.clone();
    let mut input = text_input(edit, type_::BODY)
        .single_line()
        .key("filter-input")
        .label(label.to_string())
        .h(filter_h)
        .px(pad::FILTER_INPUT_X + stroke::BORDER)
        .fill(p.raised)
        .border(stroke::BORDER, p.border)
        .color(p.ink)
        .caret_color(p.ink)
        .on_edit(on_edit)
        .on_submit(move |s: &mut S, _| submit(s));
    input = if stacked {
        input.w_full()
    } else {
        input.w(size::FILTER_INPUT_MAX_W).shrink()
    };
    // `.filter-bar .button { height: 2.7rem }` overrides the button's padding-derived height.
    let apply = button(ui, "filter-apply", "Apply", Variant::Primary, on_apply).h(filter_h);
    let clear = button(ui, "filter-clear", "Clear", Variant::Default, on_clear).h(filter_h);
    let base = if stacked {
        col().items_stretch()
    } else {
        row().items_end()
    };
    base.key("filter-bar")
        .role("search")
        .w_full()
        .gap(gap::FILTER_BAR)
        .padding(pad::FILTER_BAR + stroke::BORDER)
        .mb(margin::FILTER_BAR_BOTTOM)
        .fill(p.panel)
        .border(stroke::BORDER, p.border)
        .child(
            upper(label, type_::LABEL, p.ink)
                .self_center()
                .a11y_hidden(),
        )
        .child(input)
        .child(apply)
        .child(clear)
}

// ---------------------------------------------------------------------------------------------
// Vertical flow with CSS margin collapsing

/// A block's vertical margins in a normal-flow column.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Margins {
    pub top: f32,
    pub bottom: f32,
}

/// The CSS margins of each flow component, for [`flow`], built from the token modules.
pub mod margins {
    use super::Margins;
    use crate::tokens::{h1_margin_bottom, margin, type_};

    const fn m(top: f32, bottom: f32) -> Margins {
        Margins { top, bottom }
    }

    /// No margins (buttons, wrappers).
    pub const NONE: Margins = m(0.0, 0.0);
    /// `.eyebrow`: 0 0 .7rem.
    pub const EYEBROW: Margins = m(0.0, margin::EYEBROW_BOTTOM);
    /// `.lede` (a `p`): 0 0 1em at the lede size.
    pub const LEDE: Margins = m(0.0, margin::P_EM * type_::LEDE.size);
    /// `p` body copy: 0 0 1em.
    pub const P: Margins = m(0.0, margin::P_EM * type_::BODY.size);
    /// `.alert`: 1rem 0.
    pub const ALERT: Margins = m(margin::ALERT, margin::ALERT);
    /// `.field`: 1.2rem 0.
    pub const FIELD: Margins = m(margin::FIELD, margin::FIELD);
    /// `.actions`: margin-top 2rem.
    pub const ACTIONS: Margins = m(margin::ACTIONS_TOP, 0.0);
    /// `.text-links`: margin-top 1.2rem.
    pub const TEXT_LINKS: Margins = m(margin::TEXT_LINKS_TOP, 0.0);

    /// Focused `h1` (top reset to 0, bottom `.67em` of the fluid size at window width `w`).
    pub fn h1(w: f32) -> Margins {
        m(0.0, h1_margin_bottom(w))
    }
}

/// Lays blocks out as a CSS normal flow: adjacent vertical margins collapse to the larger
/// one (`max(previous bottom, next top)`), as the web forms do. Each block's own margins are
/// replaced, so components keep their standalone defaults and still collapse here. The first
/// block keeps its top margin and the last its bottom margin (a padded container does not
/// collapse them).
pub fn flow(blocks: Vec<(El, Margins)>) -> Vec<El> {
    let n = blocks.len();
    let mut prev_bottom: Option<f32> = None;
    blocks
        .into_iter()
        .enumerate()
        .map(|(i, (el, m))| {
            let top = prev_bottom.map_or(m.top, |b| b.max(m.top));
            prev_bottom = Some(m.bottom);
            el.mt(top).mb(if i + 1 == n { m.bottom } else { 0.0 })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rune::{Env, Runtime};

    #[test]
    fn same_label_siblings_have_distinct_keys() {
        let mut rt = Runtime::new(
            (),
            |_: &(), _| {
                let ui = Ui::sized(800.0, 600.0);
                col()
                    .key("list")
                    .child(badge(&ui, "badge-a", "On", Tone::Success))
                    .child(badge(&ui, "badge-b", "On", Tone::Success))
                    .child(alert(&ui, "alert-a", Tone::Error, "One"))
                    .child(alert(&ui, "alert-b", Tone::Error, "Two"))
                    .child(empty_state(&ui, "empty-a", "00", "A", "a"))
                    .child(empty_state(&ui, "empty-b", "00", "B", "b"))
                    .child(brand(&ui, "brand-a", "Arc", false, false))
                    .child(brand(&ui, "brand-b", "Arc", false, false))
                    .child(page_head(&ui, "head-a", "E", "A", None))
                    .child(page_head(&ui, "head-b", "E", "B", None))
            },
            (800.0, 600.0),
            Env::default(),
        )
        .strict_keys(true);
        rt.frame(0.0);
        assert!(
            rt.duplicate_keys().is_empty(),
            "duplicate keys: {:?}",
            rt.duplicate_keys()
        );
    }
}
