//! Plain data the components render: fields, metrics, breadcrumbs and rail items.

use rune::{Autofill, EnterKeyHint, SecretInput, TextEdit};

/// Input type of a plain [`FieldSpec`] (`type="text"`, `"email"`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FieldKind {
    Text,
    /// `type="email" autocomplete="email"`.
    Email,
}

/// Which password a [`FieldSpec::password`] field holds (its OS autofill hint).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PasswordKind {
    /// `autocomplete="current-password"`: sign in, old password.
    Current,
    /// `autocomplete="new-password"`: a password being set.
    New,
}

impl PasswordKind {
    /// The autofill hint the field carries.
    pub fn autofill(self) -> Autofill {
        match self {
            PasswordKind::Current => Autofill::CurrentPassword,
            PasswordKind::New => Autofill::NewPassword,
        }
    }
}

/// What a field edits: plain text, or a password held in a non-`Clone`, zeroizing
/// [`SecretInput`] (always masked, no copy, cut, undo or IME).
#[derive(Clone, Copy)]
pub enum FieldValue<'a> {
    Text(&'a TextEdit, FieldKind),
    Secret(&'a SecretInput, PasswordKind),
}

/// One `.field`: a label, an input, and an optional error. Build plain fields with
/// [`FieldSpec::new`] and render them with `components::field`; build password fields with
/// [`FieldSpec::password`] and render them with `components::password_field`.
pub struct FieldSpec<'a> {
    /// Element key of the input (the field wrapper is keyed `"{key}-field"`).
    pub key: &'a str,
    pub label: &'a str,
    pub value: FieldValue<'a>,
    pub placeholder: &'a str,
    /// Shown under the input in `--error`; also marks the input invalid.
    pub error: Option<&'a str>,
    /// Muted helper line under the input.
    pub help: Option<&'a str>,
    pub disabled: bool,
    pub required: bool,
    /// The label of a virtual keyboard's Enter key (`enterkeyhint`), such as `Next` or `Go`.
    /// `None` leaves the platform default. Hardware keyboards ignore it.
    pub enter_key: Option<EnterKeyHint>,
}

impl<'a> FieldSpec<'a> {
    /// A required, enabled text field without placeholder, error or help.
    pub fn new(key: &'a str, label: &'a str, edit: &'a TextEdit, kind: FieldKind) -> Self {
        Self::with_value(key, label, FieldValue::Text(edit, kind))
    }

    /// A required, enabled password field over a [`SecretInput`].
    pub fn password(
        key: &'a str,
        label: &'a str,
        secret: &'a SecretInput,
        kind: PasswordKind,
    ) -> Self {
        Self::with_value(key, label, FieldValue::Secret(secret, kind))
    }

    fn with_value(key: &'a str, label: &'a str, value: FieldValue<'a>) -> Self {
        Self {
            key,
            label,
            value,
            placeholder: "",
            error: None,
            help: None,
            disabled: false,
            required: true,
            enter_key: None,
        }
    }

    pub fn placeholder(mut self, placeholder: &'a str) -> Self {
        self.placeholder = placeholder;
        self
    }

    pub fn error(mut self, error: Option<&'a str>) -> Self {
        self.error = error;
        self
    }

    pub fn help(mut self, help: &'a str) -> Self {
        self.help = Some(help);
        self
    }

    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }

    pub fn required(mut self, required: bool) -> Self {
        self.required = required;
        self
    }

    pub fn enter_key(mut self, hint: EnterKeyHint) -> Self {
        self.enter_key = Some(hint);
        self
    }
}

/// One `.metric-grid article`: label, value, note.
#[derive(Clone, Copy, Debug)]
pub struct Metric<'a> {
    pub label: &'a str,
    pub value: &'a str,
    pub note: &'a str,
}

/// One breadcrumb. `route: None` marks the current page (the last crumb).
#[derive(Clone, Debug)]
pub struct Crumb<R> {
    pub key: String,
    pub label: String,
    pub route: Option<R>,
}

impl<R> Crumb<R> {
    pub fn link(key: impl Into<String>, label: impl Into<String>, route: R) -> Self {
        Self {
            key: key.into(),
            label: label.into(),
            route: Some(route),
        }
    }

    pub fn current(key: impl Into<String>, label: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            label: label.into(),
            route: None,
        }
    }
}

/// One rail navigation link.
#[derive(Clone, Debug)]
pub struct RailItem<R> {
    pub key: String,
    pub label: String,
    /// The one-letter `.rail__glyph`.
    pub glyph: String,
    pub route: R,
}

impl<R> RailItem<R> {
    /// An item whose glyph is the label's first letter (as the web layout's `truncate(1)`).
    pub fn new(key: impl Into<String>, label: impl Into<String>, route: R) -> Self {
        let label = label.into();
        let glyph = label
            .chars()
            .next()
            .map(|c| c.to_uppercase().to_string())
            .unwrap_or_default();
        Self {
            key: key.into(),
            label,
            glyph,
            route,
        }
    }
}
