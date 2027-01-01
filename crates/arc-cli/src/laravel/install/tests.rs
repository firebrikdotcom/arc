use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use super::*;

fn core() -> &'static str {
    arc_version("arc-core")
}

fn laravel() -> &'static str {
    arc_version("arc-laravel")
}

/// The shape of Laravel's v0.7.0 starter.
const STARTER_MANIFEST: &str = r#"[package]
name = "laravel-rust-skeleton"
version = "0.1.0"
edition = "2024"

# Keep `app` as the library name when renaming the package.
[lib]
name = "app"

[dependencies]
laravel-rust = { version = "0.7", features = ["database-postgres", "redis", "sqs"] }
tracing = "0.1" # logs

# Line tables keep panic locations.
[profile.dev]
debug = "line-tables-only"
"#;

const STARTER_APP: &str = r#"use laravel::Application;
use laravel::foundation::ApplicationBuilder;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_migrations(migrations())
}

pub fn create() -> Application {
    configure().create()
}
"#;

struct TempApp(PathBuf);

impl TempApp {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let root = std::env::temp_dir().join(format!(
            "arc-laravel-install-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let app = Self(root);
        app.write(MANIFEST, STARTER_MANIFEST);
        app.write(APP, STARTER_APP);
        app.write(".env.example", "APP_KEY=\n");
        app.write(".env", "APP_KEY=base64:c2VjcmV0\n");
        app
    }

    fn write(&self, file: &str, contents: impl AsRef<[u8]>) {
        let path = self.0.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, contents).unwrap();
    }

    fn read(&self, file: &str) -> String {
        fs::read_to_string(self.0.join(file)).unwrap()
    }

    fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        fn visit(directory: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
            for entry in fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    files.insert(path.clone(), Vec::new());
                    visit(&path, files);
                } else {
                    files.insert(path.clone(), fs::read(&path).unwrap_or_default());
                }
            }
        }
        let mut files = BTreeMap::new();
        visit(&self.0, &mut files);
        files
    }

    /// Install, expecting a refusal that leaves every file as it was.
    #[track_caller]
    fn refused(&self) -> String {
        let before = self.files();
        let error = install(&self.0).unwrap_err();
        assert!(self.files() == before, "a refusal changed files: {error}");
        error
    }

    /// Install, and check that a second install changes nothing.
    #[track_caller]
    fn installed(&self) -> String {
        let output = install(&self.0).unwrap();
        let after = self.files();
        let again = install(&self.0).unwrap();
        assert!(again.contains("already installed"), "{again}");
        assert!(self.files() == after, "a second install changed files");
        output
    }
}

impl Drop for TempApp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn manifest_with(laravel: &str) -> String {
    STARTER_MANIFEST.replace(
        r#"laravel-rust = { version = "0.7", features = ["database-postgres", "redis", "sqs"] }"#,
        laravel,
    )
}

#[test]
fn installs_into_the_starter() {
    let app = TempApp::new();
    let output = app.installed();

    let expected = STARTER_MANIFEST
        .replace(r#"version = "0.7", "#, r#"version = "=0.7.0", "#)
        .replace(
            "# logs\n",
            &format!(
                "# logs\narc-core = \"{}\"\narc-laravel = {{ version = \"{}\", \
                 default-features = false, features = [\"postgres\"] }}\n",
                core(),
                laravel()
            ),
        );
    assert_eq!(app.read(MANIFEST), expected);
    let expected = STARTER_APP.replace(
        "Application::configure()\n",
        "Application::configure()\n        .with_providers(|providers| {\n            \
         providers.add(arc_laravel::ArcServiceProvider);\n        })\n",
    );
    assert_eq!(app.read(APP), expected);
    let env = app.read(".env");
    assert!(env.starts_with("APP_KEY=base64:c2VjcmV0\n\n# Arc event sourcing."));
    assert!(env.contains("\n# ARC_EVENT_DELIVERY=after_response\n"));
    assert!(env.ends_with("\n# ARC_EVENT_INTEGRITY_KEY=\n"));
    // Only comments were added, so no setting changes and there is no secret to leak.
    let example = app.read(".env.example");
    assert!(example
        .lines()
        .skip(1)
        .all(|line| line.is_empty() || line.starts_with('#')));
    assert!(!example.contains("c2VjcmV0") && !output.contains("c2VjcmV0"));
    for text in [
        MANIFEST,
        APP,
        ".env",
        ".env.example",
        "#wire-it-up",
        "#reacting-to-events",
    ] {
        assert!(output.contains(text), "{output}");
    }
    assert!(!output.contains("Create .env"), "{output}");
}

#[test]
fn keeps_every_supported_form_of_the_laravel_entry() {
    let version = laravel();
    let sqlite = format!("arc-laravel = \"{version}\"");
    let postgres = format!(
        "arc-laravel = {{ version = \"{version}\", default-features = false, features = [\"postgres\"] }}"
    );
    let both = format!("arc-laravel = {{ version = \"{version}\", features = [\"postgres\"] }}");
    for (entry, pinned, arc) in [
        (
            r#"laravel-rust = { version = "0.7.0", features = ["database-sqlite"] } # keep"#,
            r#"laravel-rust = { version = "=0.7.0", features = ["database-sqlite"] } # keep"#,
            &sqlite,
        ),
        (
            "laravel-rust = { features = [\n    \"database-postgres\", # main\n    \"database-sqlite\",\n], version = '^0.7' }",
            "laravel-rust = { features = [\n    \"database-postgres\", # main\n    \"database-sqlite\",\n], version = \"=0.7.0\" }",
            &both,
        ),
        (
            r#"laravel-rust = { version = "~0.7.0", default-features = false, features = ["database-postgres"] }"#,
            r#"laravel-rust = { version = "=0.7.0", default-features = false, features = ["database-postgres"] }"#,
            &postgres,
        ),
        (
            "laravel-rust.version = \"0.7\"\nlaravel-rust.features = [\"database-sqlite\"]",
            "laravel-rust.version = \"=0.7.0\"\nlaravel-rust.features = [\"database-sqlite\"]",
            &sqlite,
        ),
    ] {
        let app = TempApp::new();
        app.write(MANIFEST, manifest_with(entry));
        app.installed();
        let manifest = app.read(MANIFEST);
        assert!(manifest.contains(pinned), "{manifest}");
        assert!(manifest.contains(arc.as_str()), "{manifest}");
    }
}

#[test]
fn edits_a_dependency_written_as_its_own_table() {
    for (before, after) in [
        ("[dependencies]\ntracing = \"0.1\"\n\n", ""),
        ("", "\n[dependencies.tracing]\nversion = \"0.1\"\n"),
        ("", ""),
    ] {
        let app = TempApp::new();
        app.write(
            MANIFEST,
            format!(
                "[package]\nname = \"app\"\n\n{before}[dependencies.laravel-rust]\n\
                 version = \"0.7\" # laravel\nfeatures = [\"database-sqlite\"]\n{after}"
            ),
        );
        app.installed();
        let manifest: DocumentMut = app.read(MANIFEST).parse().unwrap();
        let dependencies = &manifest["dependencies"];
        assert_eq!(
            dependencies["laravel-rust"]["version"].as_str(),
            Some("=0.7.0")
        );
        assert_eq!(dependencies["arc-core"].as_str(), Some(core()));
        assert_eq!(dependencies["arc-laravel"].as_str(), Some(laravel()));
        assert!(app.read(MANIFEST).contains("# laravel"));
    }
}

#[test]
fn refuses_other_laravel_versions_and_sources() {
    for version in [
        "0.8",
        "0.6",
        "0.5",
        "0.4",
        "=0.4.0",
        "=0.7.1",
        "0.7.1",
        ">=0.7",
        "*",
        "0.70",
        "1",
        "0.7, <0.7.1",
    ] {
        let app = TempApp::new();
        app.write(
            MANIFEST,
            manifest_with(&format!(
                r#"laravel-rust = {{ version = "{version}", features = ["database-sqlite"] }}"#
            )),
        );
        let error = app.refused();
        assert!(
            error.contains(version) && error.contains("0.7.0 only"),
            "{error}"
        );
        // The provider needs a database, so the key comes before the install.
        let steps = [
            "--branch v0.7.0",
            "cd my-app",
            "cp .env.example .env",
            "key:generate",
            "arc laravel install",
        ];
        let positions: Vec<_> = steps.iter().map(|step| error.find(step)).collect();
        assert!(
            positions.iter().all(Option::is_some) && positions.is_sorted(),
            "{error}"
        );
        assert!(error.contains("Nothing was changed."), "{error}");
    }
    for (entry, reason) in [
        (
            r#"laravel-rust = { git = "https://example.com/l" }"#,
            "`git`",
        ),
        (
            r#"laravel-rust = { path = "../l", version = "0.7" }"#,
            "`path`",
        ),
        ("laravel-rust.workspace = true", "`workspace`"),
        (
            r#"laravel-rust = { version = "0.7", optional = true }"#,
            "`optional`",
        ),
        (
            r#"laravel-rust = { features = ["database-sqlite"] }"#,
            "no version",
        ),
        (r#"laravel-rust = "0.7""#, "neither `database-sqlite`"),
        (
            r#"laravel-rust = { version = "0.7", features = ["database-mysql"] }"#,
            "doesn't support MySQL",
        ),
    ] {
        let app = TempApp::new();
        app.write(MANIFEST, manifest_with(entry));
        let error = app.refused();
        assert!(error.contains(reason), "{entry}: {error}");
    }
}

#[test]
fn refuses_a_directory_that_is_not_a_laravel_app() {
    for (manifest, reason) in [
        ("[package]\nname = \"app\"\n", "no `laravel-rust` entry"),
        ("[workspace]\nmembers = []\n", "no `laravel-rust` entry"),
        ("[package]\nname = \"app\"\n[dev-dependencies]\nlaravel-rust = \"0.7\"\n", "no `laravel-rust` entry"),
        ("[package]\nname = \"app\"\n[dependencies]\nlaravel = { package = \"laravel-rust\", version = \"0.7\" }\n", "no `laravel-rust` entry"),
        ("[package]\nname = \"shop\"\n[dependencies]\nlaravel-rust = \"0.7\"\n", "not named `app`"),
        ("not toml", "could not read Cargo.toml"),
    ] {
        let app = TempApp::new();
        app.write(MANIFEST, manifest);
        let error = app.refused();
        assert!(error.contains(reason), "{manifest}: {error}");
    }
    let app = TempApp::new();
    fs::remove_file(app.0.join(MANIFEST)).unwrap();
    assert!(app.refused().contains("there is no Cargo.toml here"));
}

#[test]
fn keeps_matching_arc_entries_and_refuses_others() {
    let (major_minor, _) = core().rsplit_once('.').unwrap();
    let (laravel_minor, _) = laravel().rsplit_once('.').unwrap();
    for entry in [
        format!("arc-core = \"{major_minor}\"\n"),
        format!("arc-core = \"={}\"\n", core()),
        format!("arc-laravel = {{ version = \"{laravel_minor}\", features = [\"postgres\"] }}\n"),
    ] {
        let app = TempApp::new();
        let manifest = STARTER_MANIFEST.replace("tracing =", &format!("{entry}tracing ="));
        app.write(MANIFEST, manifest);
        app.installed();
        assert!(app.read(MANIFEST).contains(&entry));
    }
    for (entry, name) in [
        ("arc-core = \"0.1\"\n".to_owned(), "arc-core"),
        (format!("arc-core = \"{major_minor}9\"\n"), "arc-core"),
        (
            "arc-core = { path = \"../arc-core\" }\n".to_owned(),
            "arc-core",
        ),
        // Built for SQLite only, in a PostgreSQL app.
        (format!("arc-laravel = \"{}\"\n", laravel()), "arc-laravel"),
    ] {
        let app = TempApp::new();
        let manifest = STARTER_MANIFEST.replace("tracing =", &format!("{entry}tracing ="));
        app.write(MANIFEST, manifest);
        let error = app.refused();
        assert!(
            error.contains(&format!("{name} is already in Cargo.toml")),
            "{error}"
        );
        assert!(error.contains(&format!("\n    {name} = ")), "{error}");
    }
}

#[test]
fn keeps_windows_line_endings_and_byte_order_marks() {
    let app = TempApp::new();
    for file in [MANIFEST, APP, ".env", ".env.example"] {
        let text = app.read(file).replace('\n', "\r\n");
        app.write(file, format!("\u{feff}{text}"));
    }
    app.installed();
    for file in [MANIFEST, APP, ".env", ".env.example"] {
        let text = app.read(file);
        assert!(text.starts_with('\u{feff}'), "{file}");
        assert_eq!(
            text.matches("\r\n").count(),
            text.matches('\n').count(),
            "{file}"
        );
        assert!(text.contains("arc") || text.contains("ARC"), "{file}");
    }

    let app = TempApp::new();
    app.write(MANIFEST, STARTER_MANIFEST.replacen('\n', "\r\n", 3));
    assert!(app.refused().contains("line endings"));
}

#[test]
fn registers_the_provider_in_code_only() {
    for source in [
        STARTER_APP.replace(
            "pub fn configure",
            "// Application::configure() ArcServiceProvider\npub fn configure",
        ),
        STARTER_APP.replace(
            "pub fn configure",
            "const X: &str = \"Application::configure()\";\npub fn configure",
        ),
        STARTER_APP.replace(
            "Application::configure()\n",
            "laravel::Application::configure() // start\n",
        ),
        STARTER_APP.replace(
            ".with_migrations(migrations())",
            ".with_providers(|p| p.add(Other))",
        ),
        STARTER_APP.replace(
            "Application::configure()\n        .with_migrations(migrations())",
            "Application::configure().with_migrations(migrations())",
        ),
    ] {
        let edit = register_provider(&source).unwrap().unwrap();
        let code = code_only(&edit.contents);
        assert_eq!(find_all(&code, PROVIDER).len(), 1, "{}", edit.contents);
        let call = find_all(&code, CONFIGURE)[0] + CONFIGURE.len();
        assert!(
            code[call..].trim_start().starts_with(".with_providers("),
            "{code}"
        );
        assert!(register_provider(&edit.contents).unwrap().is_none());
    }
}

#[test]
fn recognises_a_registered_provider() {
    for call in [
        "providers.add(ArcServiceProvider);",
        "providers.add(arc_laravel::ArcServiceProvider);",
        "providers.add(::arc_laravel::ArcServiceProvider);",
        "p\n.add(\n    ArcServiceProvider,\n);",
    ] {
        let source =
            format!("use arc_laravel::ArcServiceProvider;\nfn f() {{ {call} }}\n{STARTER_APP}");
        assert!(register_provider(&source).unwrap().is_none(), "{call}");
    }
}

#[test]
fn refuses_an_app_file_it_cannot_edit_safely() {
    let two = format!("{STARTER_APP}\nfn other() {{ Application::configure(); }}\n");
    for (source, reason) in [
        (two.as_str(), "but it has 2"),
        ("pub fn configure() {}", "but it has 0"),
        ("fn f() { MyApplication::configure(); }", "but it has 0"),
        (
            "use arc_laravel::ArcServiceProvider;\nfn f() { Application::configure(); }",
            "can't tell",
        ),
        (
            "fn f() { Application::configure().x(vec![ArcServiceProvider]); }",
            "can't tell",
        ),
    ] {
        let app = TempApp::new();
        app.write(APP, source);
        let error = app.refused();
        assert!(error.contains(reason), "{source}: {error}");
        assert!(error.contains("providers.add(arc_laravel::ArcServiceProvider);"));
    }
    let app = TempApp::new();
    fs::remove_file(app.0.join(APP)).unwrap();
    assert!(app.refused().contains("no src/app.rs"));

    let app = TempApp::new();
    app.write(APP, b"\xff\xfe");
    assert!(app.refused().contains("could not read src/app.rs"));

    // Registered from another file: a second registration would run the provider twice.
    let app = TempApp::new();
    app.write(
        "src/providers/arc.rs",
        "fn f(p: P) { p.add(ArcServiceProvider); }",
    );
    assert!(app.refused().contains("src/providers/arc.rs mentions"));
}

#[test]
fn reports_every_problem_at_once() {
    let app = TempApp::new();
    app.write(MANIFEST, manifest_with(r#"laravel-rust = "0.5""#));
    app.write(APP, "");
    let error = app.refused();
    assert!(
        error.contains("laravel-rust 0.5") && error.contains("but it has 0"),
        "{error}"
    );
}

#[test]
fn adds_only_settings_the_env_file_does_not_name() {
    for named in [
        "ARC_EVENT_DELIVERY=before_response",
        "export ARC_EVENT_DELIVERY=before_response",
        "ARC_EVENT_DELIVERY = \"\"",
        "  # ARC_EVENT_DELIVERY=",
        "#ARC_EVENT_DELIVERY=x",
    ] {
        let edit = edit_env(&format!("A=1\n{named}")).unwrap();
        // The last line had no line break.
        assert!(edit.contents.starts_with(&format!("A=1\n{named}\n\n# Arc")));
        assert_eq!(edit.contents.matches("ARC_EVENT_DELIVERY").count(), 1);
        assert!(edit.contents.contains("ARC_EVENT_INTEGRITY_KEY="));
        assert!(edit_env(&edit.contents).is_none());
    }
    // Another name that contains a setting's name is not that setting.
    let edit = edit_env("EVENT_INTEGRITY_KEY=x\nMY_ARC_EVENT_DELIVERY=x\n").unwrap();
    assert!(edit.contents.contains("\n# ARC_EVENT_DELIVERY="));
    assert!(edit.contents.contains("\n# ARC_EVENT_INTEGRITY_KEY="));
    assert!(edit_env("").unwrap().contents.starts_with("# Arc"));
}

#[test]
fn skips_missing_env_files_and_finishes_a_partial_install() {
    let app = TempApp::new();
    fs::remove_file(app.0.join(".env")).unwrap();
    let output = app.installed();
    assert!(output.contains("not found, skipped"), "{output}");
    assert!(output.contains("Create .env from .env.example"), "{output}");
    assert!(!app.0.join(".env").exists());

    let neither = TempApp::new();
    fs::remove_file(neither.0.join(".env")).unwrap();
    fs::remove_file(neither.0.join(".env.example")).unwrap();
    let output = neither.installed();
    assert!(output.contains("Set DATABASE_URL and APP_KEY"), "{output}");
    assert!(!output.contains("from .env.example"), "{output}");

    app.write(APP, STARTER_APP);
    app.write(".env", "A=1\n");
    let output = app.installed();
    assert!(output.contains("already set up"), "{output}");
    assert!(app.read(APP).contains(PROVIDER));
    assert!(app.read(".env").contains("ARC_EVENT_DELIVERY"));
}

#[cfg(unix)]
mod unix {
    use std::os::unix::fs::{symlink, PermissionsExt};

    use super::*;

    fn mode(path: &Path) -> u32 {
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    fn set_mode(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn keeps_file_permissions() {
        let app = TempApp::new();
        set_mode(&app.0.join(".env"), 0o600);
        set_mode(&app.0.join(APP), 0o664);
        app.installed();
        assert_eq!(mode(&app.0.join(".env")), 0o600);
        assert_eq!(mode(&app.0.join(APP)), 0o664);
    }

    #[test]
    fn refuses_symbolic_links_and_read_only_files() {
        let app = TempApp::new();
        fs::rename(app.0.join(".env"), app.0.join("shared.env")).unwrap();
        symlink("shared.env", app.0.join(".env")).unwrap();
        assert!(app
            .refused()
            .contains(".env is, or is inside, a symbolic link"));

        let app = TempApp::new();
        set_mode(&app.0.join(MANIFEST), 0o444);
        assert!(app.refused().contains("Cargo.toml is read-only"));
    }

    #[test]
    fn restores_every_file_when_a_write_fails() {
        let app = TempApp::new();
        let src = app.0.join("src");
        set_mode(&src, 0o555);
        // Root ignores the permissions, so there is nothing to test.
        if fs::write(src.join("probe"), "").is_ok() {
            return;
        }
        // Cargo.toml is replaced before src/app.rs fails.
        let error = app.refused();
        set_mode(&src, 0o755);
        assert!(error.contains("could not install"), "{error}");
        assert!(error.contains("every file was restored"), "{error}");
    }
}
