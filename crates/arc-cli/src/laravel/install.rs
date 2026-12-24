//! `arc laravel install`: set up `arc-laravel` in an existing Laravel for Rust application.
//!
//! Every edit is computed and checked in memory first. A problem in any file refuses the whole
//! install, so the application is either set up or untouched.

use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use toml_edit::{Array, DocumentMut, InlineTable, Item, Value};

use super::source::{code_only, find_all};
use super::{dependencies, LaravelApp, LARAVEL_VERSION};
use crate::resource::{atomic_write, GeneratedFile};

const MANIFEST: &str = "Cargo.toml";
const APP: &str = "src/app.rs";
const PROVIDER: &str = "ArcServiceProvider";
const CONFIGURE: &str = "Application::configure()";
const GUIDE: &str = "https://github.com/firebrikdotcom/arc/blob/master/docs/laravel.md";

/// The settings a new user may want, each with its comment. All are optional, so they are
/// written commented out; docs/laravel.md lists the others.
const SETTINGS: [(&str, &str); 2] = [
    (
        "ARC_EVENT_DELIVERY",
        "# When listeners of Arc events run: after_response (the default, in the background) or\n\
         # before_response.\n\
         # ARC_EVENT_DELIVERY=after_response\n",
    ),
    (
        "ARC_EVENT_INTEGRITY_KEY",
        "# Signs events so that changes to them are detected. A secret of at least 32 bytes, set\n\
         # before the first event is saved: events saved without a key can't be loaded with one.\n\
         # ARC_EVENT_INTEGRITY_KEY=\n",
    ),
];

/// What the install did to one file.
#[derive(Debug, PartialEq)]
enum Outcome {
    Changed(String),
    Unchanged,
    Missing,
}

/// Set up `arc-laravel` in the application at `root`. Returns the report to print.
pub fn install(root: &Path) -> Result<String, String> {
    let app = LaravelApp::open(root).map_err(refusal)?;
    let root = app.root.as_path();
    let mut writes = Vec::new();
    let mut outcomes = Vec::new();
    let mut problems = Vec::new();
    let mut record = |file: &'static str, edit: Result<Option<Edit>, String>| match edit {
        Ok(Some(edit)) => {
            if let Err(problem) = check_writable(root, file) {
                problems.push(problem);
            }
            writes.push(GeneratedFile {
                relative: file.into(),
                contents: edit.contents,
            });
            outcomes.push((file, Outcome::Changed(edit.summary)));
        }
        Ok(None) => outcomes.push((file, Outcome::Unchanged)),
        Err(problem) => problems.push(problem),
    };

    record(MANIFEST, edit_manifest(&app));
    record(APP, edit_app(root));
    let mut missing = Vec::new();
    for file in [".env.example", ".env"] {
        match read(root, file) {
            Ok(Some(text)) => record(file, Ok(edit_env(&text))),
            Ok(None) => missing.push(file),
            Err(problem) => record(file, Err(problem)),
        }
    }
    if !problems.is_empty() {
        return Err(refusal(problems.join("\n\n")));
    }
    outcomes.extend(missing.into_iter().map(|file| (file, Outcome::Missing)));
    if !writes.is_empty() {
        atomic_write(root, &writes).map_err(|error| format!("could not install: {error}"))?;
    }
    Ok(report(&outcomes))
}

fn refusal(problem: String) -> String {
    format!("{problem}\n\nNothing was changed. Guide: {GUIDE}")
}

fn report(outcomes: &[(&str, Outcome)]) -> String {
    let mut lines = Vec::new();
    let changed = outcomes
        .iter()
        .any(|(_, outcome)| matches!(outcome, Outcome::Changed(_)));
    if !changed {
        lines.push("arc-laravel is already installed. Nothing to change.".to_owned());
    } else {
        lines.push("Installed arc-laravel.\n".to_owned());
        for (file, outcome) in outcomes {
            let text = match outcome {
                Outcome::Changed(summary) => summary,
                Outcome::Unchanged => "already set up",
                Outcome::Missing => "not found, skipped",
            };
            lines.push(format!("  {file:<13} {text}"));
        }
        let missing = |file| outcomes.contains(&(file, Outcome::Missing));
        let first = match (missing(".env"), missing(".env.example")) {
            (false, _) => "With your database running,",
            (true, false) => {
                "Create .env from .env.example and set DATABASE_URL and APP_KEY. Then, with your\n     \
                 database running,"
            }
            (true, true) => {
                "Set DATABASE_URL and APP_KEY in the app's environment. Then, with your database\n     \
                 running,"
            }
        };
        lines.push(format!(
            "\nNext:\n  \
             1. {first} run `laravel migrate` to create Arc's event tables.\n  \
             2. Add an aggregate and its command bus:\n     {GUIDE}#wire-it-up\n  \
             3. Schedule the relay that redelivers missed events:\n     \
             {GUIDE}#reacting-to-events"
        ));
    }
    lines.join("\n")
}

/// The new contents of a file, and what changed in it.
#[derive(Debug)]
struct Edit {
    contents: String,
    summary: String,
}

/// The text of `file`, or `None` when there is no such file.
fn read(root: &Path, file: &str) -> Result<Option<String>, String> {
    match fs::read_to_string(root.join(file)) {
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("could not read {file}: {error}")),
    }
}

/// Replacing a symbolic link would detach it from its target, and replacing a read-only file
/// would ignore its owner's wish.
fn check_writable(root: &Path, file: &str) -> Result<(), String> {
    let mut path = root.to_path_buf();
    for part in Path::new(file) {
        path.push(part);
        let metadata = fs::symlink_metadata(&path)
            .map_err(|error| format!("could not read {file}: {error}"))?;
        if metadata.file_type().is_symlink() {
            return Err(format!(
                "{file} is, or is inside, a symbolic link, which this command doesn't edit."
            ));
        }
        if metadata.is_file() && metadata.permissions().readonly() {
            return Err(format!("{file} is read-only."));
        }
    }
    Ok(())
}

fn newline(text: &str) -> &'static str {
    if text.contains("\r\n") {
        "\r\n"
    } else {
        "\n"
    }
}

// Cargo.toml

/// The database backends the application's `laravel-rust` enables.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Backends {
    sqlite: bool,
    postgres: bool,
}

fn edit_manifest(app: &LaravelApp) -> Result<Option<Edit>, String> {
    let text = &app.manifest_text;
    let crlf = text.matches("\r\n").count();
    if crlf != 0 && crlf != text.matches('\n').count() {
        return Err("Cargo.toml mixes Windows and Unix line endings. Use one kind.".into());
    }
    let laravel = app
        .dependency("laravel-rust")
        .ok_or("Cargo.toml has no `laravel-rust` entry in [dependencies].")?;
    let pinned = check_laravel(laravel)?;
    let backends = backends(laravel)?;

    let mut additions = Vec::new();
    for (name, entry) in [
        ("arc-core", arc_entry("arc-core", None)),
        ("arc-laravel", arc_entry("arc-laravel", Some(backends))),
    ] {
        match app.dependency(name) {
            Some(existing) => check_arc_entry(name, existing, &entry, backends)?,
            None => additions.push((name, entry)),
        }
    }
    if pinned && additions.is_empty() {
        return Ok(None);
    }

    let mut manifest = app.manifest.clone();
    let table = manifest["dependencies"]
        .as_table_like_mut()
        .ok_or("[dependencies] in Cargo.toml is not a table.")?;
    let mut summary = Vec::new();
    if !pinned {
        let entry = table.get_mut("laravel-rust");
        let version = entry.and_then(|entry| {
            if entry.is_str() {
                entry.as_value_mut()
            } else {
                entry
                    .as_table_like_mut()?
                    .get_mut("version")?
                    .as_value_mut()
            }
        });
        let version = version.ok_or("laravel-rust in Cargo.toml has no version.")?;
        let decor = version.decor().clone();
        *version = Value::from(format!("={LARAVEL_VERSION}"));
        *version.decor_mut() = decor;
        summary.push(format!("pinned laravel-rust to ={LARAVEL_VERSION}"));
    }
    for (name, entry) in &additions {
        table.insert(name, Item::Value(entry.clone()));
    }
    if !additions.is_empty() {
        let names: Vec<_> = additions.iter().map(|(name, _)| *name).collect();
        summary.push(format!("added {}", names.join(" and ")));
    }

    let mut contents = manifest.to_string();
    check_edited(&contents, &additions)?;
    if crlf != 0 {
        contents = contents.replace("\r\n", "\n").replace('\n', "\r\n");
    }
    if text.starts_with('\u{feff}') {
        contents.insert(0, '\u{feff}');
    }
    Ok(Some(Edit {
        contents,
        summary: summary.join(", "),
    }))
}

/// The edited manifest must read back with the entries that were written.
fn check_edited(contents: &str, additions: &[(&str, Value)]) -> Result<(), String> {
    let failed = || "Cargo.toml has a [dependencies] layout this command can't edit.".to_owned();
    let edited: DocumentMut = contents.parse().map_err(|_| failed())?;
    let table = dependencies(&edited).ok_or_else(failed)?;
    let pinned = table.get("laravel-rust").and_then(version_of);
    let added = additions.iter().all(|(name, _)| table.contains_key(name));
    if pinned != Some(&format!("={LARAVEL_VERSION}")) || !added {
        return Err(failed());
    }
    Ok(())
}

fn version_of(entry: &Item) -> Option<&str> {
    entry
        .as_str()
        .or_else(|| entry.as_table_like()?.get("version")?.as_str())
}

/// Whether `laravel-rust` is already pinned. Fails when it is another version, or comes from
/// somewhere other than crates.io.
fn check_laravel(entry: &Item) -> Result<bool, String> {
    if let Some(table) = entry.as_table_like() {
        let known = [
            "version",
            "features",
            "default-features",
            "default_features",
        ];
        if let Some((key, _)) = table.iter().find(|(key, _)| !known.contains(key)) {
            return Err(format!(
                "laravel-rust in Cargo.toml uses `{key}`, which this command can't check or edit. \
                 Set `version = \"={LARAVEL_VERSION}\"` in this package's own [dependencies]."
            ));
        }
    }
    let version = version_of(entry).ok_or("laravel-rust in Cargo.toml has no version.")?;
    if version.trim() == format!("={LARAVEL_VERSION}") {
        return Ok(true);
    }
    let minor = LARAVEL_VERSION
        .rsplit_once('.')
        .map_or(LARAVEL_VERSION, |(minor, _)| minor);
    let any_patch = format!("{minor}.*");
    let accepted = [minor, LARAVEL_VERSION, any_patch.as_str()];
    if accepted.contains(&without_operator(version)) {
        return Ok(false);
    }
    Err(format!(
        "this app requires laravel-rust {version}, and arc-laravel {} runs on {LARAVEL_VERSION} \
         only.\n\nFor a new app, start from Laravel's {LARAVEL_VERSION} starter, then install Arc \
         in it:\n\n    \
         git clone --branch v{LARAVEL_VERSION} https://github.com/laravel/rust my-app\n    \
         cd my-app\n    cp .env.example .env\n    laravel key:generate\n    \
         arc laravel install\n\n\
         To keep this app, first make it build and run on laravel-rust {LARAVEL_VERSION}.",
        env!("CARGO_PKG_VERSION")
    ))
}

fn without_operator(version: &str) -> &str {
    let version = version.trim();
    version
        .strip_prefix(['^', '~', '='])
        .unwrap_or(version)
        .trim_start()
}

fn features(entry: &Item) -> Vec<&str> {
    entry
        .as_table_like()
        .and_then(|table| table.get("features")?.as_array())
        .map(|features| features.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

fn backends(laravel: &Item) -> Result<Backends, String> {
    let features = features(laravel);
    let backends = Backends {
        sqlite: features.contains(&"database-sqlite"),
        postgres: features.contains(&"database-postgres"),
    };
    if backends.sqlite || backends.postgres {
        return Ok(backends);
    }
    Err(
        "laravel-rust in Cargo.toml enables neither `database-sqlite` nor `database-postgres`, \
         and arc-laravel needs one of them. It doesn't support MySQL or MariaDB. Add the one \
         your app's database uses to `features`, for example:\n\n    \
         features = [\"database-sqlite\"]"
            .into(),
    )
}

/// The entry this command writes for an Arc crate.
fn arc_entry(package: &str, backends: Option<Backends>) -> Value {
    let mut table = InlineTable::new();
    match std::env::var("ARC_CLI_TEST_LOCAL_ROOT") {
        Ok(root) => table.insert("path", format!("{root}/crates/{package}").into()),
        Err(_) => table.insert("version", env!("CARGO_PKG_VERSION").into()),
    };
    if let Some(backends) = backends.filter(|backends| backends.postgres) {
        // `sqlite` is arc-laravel's default feature.
        if !backends.sqlite {
            table.insert("default-features", false.into());
        }
        table.insert("features", Value::Array(Array::from_iter(["postgres"])));
    }
    match table.get("version") {
        Some(version) if table.len() == 1 => version.clone(),
        _ => Value::InlineTable(table),
    }
}

/// An Arc crate that is already there must be this release, with the application's database.
fn check_arc_entry(
    name: &str,
    existing: &Item,
    wanted: &Value,
    backends: Backends,
) -> Result<(), String> {
    let table = existing.as_table_like();
    let value = |key: &str| table.and_then(|table| table.get(key));
    let same_source = match wanted.as_inline_table().and_then(|table| table.get("path")) {
        Some(path) => value("path").and_then(Item::as_str) == path.as_str(),
        None => {
            let elsewhere = [
                "path",
                "git",
                "workspace",
                "registry",
                "package",
                "optional",
            ];
            elsewhere.iter().all(|key| value(key).is_none())
                && version_of(existing).is_some_and(is_this_release)
        }
    };
    let enabled = features(existing);
    let defaults = value("default-features").and_then(Item::as_bool) != Some(false);
    let sqlite = defaults || enabled.contains(&"sqlite");
    let covered = name != "arc-laravel"
        || ((sqlite || !backends.sqlite) && (enabled.contains(&"postgres") || !backends.postgres));
    if same_source && covered {
        return Ok(());
    }
    Err(format!(
        "{name} is already in Cargo.toml, but not as this command would add it. Change it to:\n\n    \
         {name} = {wanted}"
    ))
}

/// Whether a requirement names this CLI's minor release: `0.13` or `0.13.N`.
fn is_this_release(version: &str) -> bool {
    let minor = concat!(
        env!("CARGO_PKG_VERSION_MAJOR"),
        ".",
        env!("CARGO_PKG_VERSION_MINOR")
    );
    match without_operator(version).strip_prefix(minor) {
        Some("") => true,
        Some(rest) => rest
            .strip_prefix('.')
            .is_some_and(|patch| !patch.is_empty() && patch.bytes().all(|b| b.is_ascii_digit())),
        None => false,
    }
}

// src/app.rs

fn edit_app(root: &Path) -> Result<Option<Edit>, String> {
    let Some(source) = read(root, APP)? else {
        return Err(by_hand(
            "there is no src/app.rs, where a Laravel for Rust app configures itself.",
        ));
    };
    let edit = register_provider(&source)?;
    if edit.is_some() {
        if let Some(file) = find_provider(root, &root.join("src"))? {
            return Err(by_hand(&format!(
                "{file} mentions {PROVIDER}. Registering it twice would run it twice, so check \
                 that file first."
            )));
        }
    }
    Ok(edit)
}

fn by_hand(problem: &str) -> String {
    format!(
        "{problem}\n\nIf {PROVIDER} is not registered yet, add this right after the \
         `{CONFIGURE}` that builds your app in {APP}, and run the command again:\n\n    \
         .with_providers(|providers| {{\n        \
         providers.add(arc_laravel::{PROVIDER});\n    }})"
    )
}

/// Register the provider in the source of `src/app.rs`; `None` when it already is.
fn register_provider(source: &str) -> Result<Option<Edit>, String> {
    let code = code_only(source);
    let mentions = find_all(&code, PROVIDER);
    if mentions.iter().any(|&at| is_registration(&code, at)) {
        return Ok(None);
    }
    if !mentions.is_empty() {
        return Err(by_hand(&format!(
            "{APP} mentions {PROVIDER}, but not as `providers.add({PROVIDER})`, so this command \
             can't tell whether it is registered."
        )));
    }
    let calls = find_all(&code, CONFIGURE);
    let [call] = calls[..] else {
        return Err(by_hand(&format!(
            "{APP} should have one `{CONFIGURE}`, but it has {}.",
            calls.len()
        )));
    };
    let line = source[..call].rfind('\n').map_or(0, |at| at + 1);
    let indent: String = source[line..]
        .chars()
        .take_while(|c| matches!(c, ' ' | '\t'))
        .collect();
    let step = if indent.starts_with('\t') {
        "\t"
    } else {
        "    "
    };
    let eol = newline(source);
    let at = call + CONFIGURE.len();
    let contents = format!(
        "{}{eol}{indent}{step}.with_providers(|providers| {{\
         {eol}{indent}{step}{step}providers.add(arc_laravel::{PROVIDER});\
         {eol}{indent}{step}}}){}",
        &source[..at],
        &source[at..]
    );
    Ok(Some(Edit {
        contents,
        summary: format!("registered {PROVIDER}"),
    }))
}

/// Whether the provider named at `at` is the argument of an `.add(..)` call.
fn is_registration(code: &str, at: usize) -> bool {
    let before = code[..at].trim_end();
    let before = match before.strip_suffix("::") {
        Some(path) => {
            let path = path.trim_end();
            let path = path.strip_suffix("arc_laravel").unwrap_or(path).trim_end();
            path.strip_suffix("::").unwrap_or(path).trim_end()
        }
        None => before,
    };
    let called = before
        .strip_suffix('(')
        .map(str::trim_end)
        .and_then(|before| before.strip_suffix("add"))
        .is_some_and(|before| before.trim_end().ends_with('.'));
    let after = code[at + PROVIDER.len()..].trim_start();
    let after = after.strip_prefix(',').unwrap_or(after).trim_start();
    called && after.starts_with(')')
}

/// The first Rust file under `directory`, other than `src/app.rs`, whose code names the
/// provider. Links are not followed.
fn find_provider(root: &Path, directory: &Path) -> Result<Option<String>, String> {
    let failed = |path: &Path, error| format!("could not read {}: {error}", path.display());
    let mut entries = fs::read_dir(directory)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|error| failed(directory, error))?;
    entries.sort_by_key(fs::DirEntry::path);
    for entry in entries {
        let path = entry.path();
        let kind = entry.file_type().map_err(|error| failed(&path, error))?;
        if kind.is_dir() {
            if let Some(found) = find_provider(root, &path)? {
                return Ok(Some(found));
            }
        } else if kind.is_file() && path.extension().is_some_and(|extension| extension == "rs") {
            let source = fs::read_to_string(&path).map_err(|error| failed(&path, error))?;
            if !find_all(&code_only(&source), PROVIDER).is_empty() {
                let relative = path.strip_prefix(root).unwrap_or(&path);
                return Ok(Some(relative.display().to_string()));
            }
        }
    }
    Ok(None)
}

// .env and .env.example

/// Append the settings the file doesn't name yet, set or commented out.
fn edit_env(text: &str) -> Option<Edit> {
    let named: Vec<&str> = text
        .trim_start_matches('\u{feff}')
        .lines()
        .filter_map(setting_name)
        .collect();
    let missing: Vec<_> = SETTINGS
        .iter()
        .filter(|(name, _)| !named.contains(name))
        .collect();
    if missing.is_empty() {
        return None;
    }
    let mut block = String::from("# Arc event sourcing. Every setting is optional.\n");
    for (_, lines) in &missing {
        block.push_str(lines);
    }
    let eol = newline(text);
    let mut contents = text.to_owned();
    if !text.is_empty() {
        if !text.ends_with('\n') {
            contents.push_str(eol);
        }
        contents.push_str(eol);
    }
    contents.push_str(&block.replace('\n', eol));
    Some(Edit {
        contents,
        summary: "added optional ARC_* settings, commented out".into(),
    })
}

/// The name a line sets, also when the line is commented out.
fn setting_name(line: &str) -> Option<&str> {
    let line = line.trim_start().trim_start_matches('#').trim_start();
    let line = line.strip_prefix("export ").unwrap_or(line);
    Some(line.split_once('=')?.0.trim())
}

#[cfg(test)]
mod tests;
