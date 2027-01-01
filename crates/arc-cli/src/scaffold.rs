use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::versions::arc_version;

pub struct NewProject {
    pub name: String,
    pub destination: PathBuf,
    pub ui: bool,
    pub api: bool,
    pub git: bool,
    pub database: Database,
}

/// The one database backend of a generated web application (ADR 0005).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Database {
    #[default]
    Sqlite,
    Postgres,
}

impl Database {
    /// Parse the `arc new --database` value: exactly `sqlite` or `postgres`.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "sqlite" => Ok(Database::Sqlite),
            "postgres" => Ok(Database::Postgres),
            _ => Err(DATABASE_VALUE_ERROR.to_string()),
        }
    }

    /// The backend a generated application's `Cargo.toml` records: arc-web's
    /// `postgres` feature marks a PostgreSQL application, anything else is
    /// SQLite.
    pub fn of_manifest(manifest: &str) -> Self {
        let Ok(manifest) = manifest.parse::<toml::Table>() else {
            return Database::Sqlite;
        };
        let postgres = manifest
            .get("dependencies")
            .and_then(|dependencies| dependencies.get("arc-web"))
            .and_then(|arc_web| arc_web.get("features"))
            .and_then(toml::Value::as_array)
            .is_some_and(|features| {
                features
                    .iter()
                    .any(|feature| feature.as_str() == Some("postgres"))
            });
        if postgres {
            Database::Postgres
        } else {
            Database::Sqlite
        }
    }

    fn variant(self) -> &'static str {
        match self {
            Database::Sqlite => "Sqlite",
            Database::Postgres => "Postgres",
        }
    }
}

/// `arc new --database` without `sqlite` or `postgres`.
pub const DATABASE_VALUE_ERROR: &str = "--database requires `sqlite` or `postgres`";

/// Which generated applications receive a template file.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Only {
    All,
    Ui,
    Sqlite,
    Postgres,
}

struct TemplateFile {
    path: &'static str,
    contents: &'static str,
    only: Only,
}

const FILES: &[TemplateFile] = &[
    TemplateFile {
        path: "Cargo.toml",
        contents: include_str!("../templates/Cargo.toml.tpl"),
        only: Only::All,
    },
    TemplateFile {
        path: "Makefile",
        contents: include_str!("../templates/Makefile"),
        only: Only::All,
    },
    TemplateFile {
        path: ".env.example",
        contents: include_str!("../templates/env.example.tpl"),
        only: Only::All,
    },
    TemplateFile {
        path: ".gitignore",
        contents: include_str!("../templates/gitignore.tpl"),
        only: Only::All,
    },
    TemplateFile {
        path: "README.md",
        contents: include_str!("../templates/README.md.tpl"),
        only: Only::All,
    },
    TemplateFile {
        path: "src/main.rs",
        contents: include_str!("../templates/src/main.rs"),
        only: Only::All,
    },
    TemplateFile {
        path: "src/domain.rs",
        contents: include_str!("../templates/src/domain.rs"),
        only: Only::All,
    },
    TemplateFile {
        path: "src/routes.rs",
        contents: include_str!("../templates/src/routes.rs.tpl"),
        only: Only::All,
    },
    TemplateFile {
        path: "src/ui.rs",
        contents: include_str!("../templates/src/ui.rs"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "resources/views/home.html",
        contents: include_str!("../templates/resources/views/home.html"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "resources/views/layouts/public.html",
        contents: include_str!("../templates/resources/views/layouts/public.html"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "resources/views/layouts/admin.html",
        contents: include_str!("../templates/resources/views/layouts/admin.html"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "resources/views/components/ui.html",
        contents: include_str!("../templates/resources/views/components/ui.html"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "resources/views/admin/dashboard.html",
        contents: include_str!("../templates/resources/views/admin/dashboard.html"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "resources/views/errors/403.html",
        contents: include_str!("../templates/resources/views/errors/403.html"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "resources/views/errors/404.html",
        contents: include_str!("../templates/resources/views/errors/404.html"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "resources/views/errors/500.html",
        contents: include_str!("../templates/resources/views/errors/500.html"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "public/styles.css",
        contents: include_str!("../templates/public/styles.css"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "public/workbench.js",
        contents: include_str!("../templates/public/workbench.js"),
        only: Only::Ui,
    },
    TemplateFile {
        path: "migrations/00000000000000_arc_base/up.sql",
        contents: include_str!("../templates/migrations/arc_base/up.sql"),
        only: Only::Sqlite,
    },
    TemplateFile {
        path: "migrations/00000000000000_arc_base/down.sql",
        contents: include_str!("../templates/migrations/arc_base/down.sql"),
        only: Only::Sqlite,
    },
    TemplateFile {
        path: "migrations/00000000000000_users_view/up.sql",
        contents: include_str!("../templates/migrations/postgres_users_view/up.sql"),
        only: Only::Postgres,
    },
    TemplateFile {
        path: "migrations/00000000000000_users_view/down.sql",
        contents: include_str!("../templates/migrations/postgres_users_view/down.sql"),
        only: Only::Postgres,
    },
    TemplateFile {
        path: "compose.yaml",
        contents: include_str!("../templates/compose.yaml.tpl"),
        only: Only::Postgres,
    },
];

/// Makefile targets added to PostgreSQL applications.
const POSTGRES_MAKE_TARGETS: &str = "
# Development PostgreSQL from compose.yaml (requires Docker).
db-up:
\tdocker compose up -d --wait postgres

db-down:
\tdocker compose down
";

const POSTGRES_README: &str =
    "This application stores everything in PostgreSQL (`arc new --database postgres`).
Building it needs the libpq client library (for example `libpq-dev` or `postgresql-libs`).
`make db-up` starts the development database from `compose.yaml` (Docker) on port 5433,
matching `DATABASE_URL` in `.env.example`; point `DATABASE_URL` at your own server otherwise.

";

pub fn create_project(project: &NewProject) -> Result<PathBuf, String> {
    validate_name(&project.name)?;
    let root = project.destination.join(&project.name);
    if root.exists() {
        return Err(format!(
            "destination `{}` already exists; Arc will not overwrite it",
            root.display()
        ));
    }

    fs::create_dir_all(&root)
        .map_err(|error| format!("could not create `{}`: {error}", root.display()))?;

    let result = write_project(project, &root);
    if result.is_err() {
        let _ = fs::remove_dir_all(&root);
    }
    result?;

    if project.git {
        initialize_git(&root)?;
    }

    Ok(root)
}

fn write_project(project: &NewProject, root: &Path) -> Result<(), String> {
    for file in FILES {
        let wanted = match file.only {
            Only::All => true,
            Only::Ui => project.ui,
            Only::Sqlite => project.database == Database::Sqlite,
            Only::Postgres => project.database == Database::Postgres,
        };
        if !wanted {
            continue;
        }
        let path = root.join(file.path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(|error| format!("could not create `{}`: {error}", parent.display()))?;
        }
        let mut contents = render(file.contents, project);
        if file.path == "Makefile" && project.database == Database::Postgres {
            contents = contents.replacen(".PHONY: setup", ".PHONY: db-up db-down setup", 1);
            contents.push_str(POSTGRES_MAKE_TARGETS);
        }
        fs::write(&path, contents)
            .map_err(|error| format!("could not write `{}`: {error}", path.display()))?;
    }
    Ok(())
}

fn render(template: &str, project: &NewProject) -> String {
    let _api_requested = project.api;
    let crate_name = project.name.replace('-', "_");
    let rendered = render_database(template, project.database, &crate_name);
    let rendered = rendered
        .replace("{{project-name}}", &project.name)
        .replace("{{crate-name}}", &project.name.replace('-', "_"))
        .replace("{{arc-core-version}}", arc_version("arc-core"))
        .replace("{{arc-web-version}}", arc_version("arc-web"))
        .replace(
            "// {{ui-module}}\n",
            if project.ui { "mod ui;\n" } else { "" },
        )
        .replace(
            "        // {{ui-host-registration}}\n",
            if project.ui { "        // arc:ui-host-registration\n        .register_ui_host(ui::host())\n        .register_ui(ui::contribution())\n" } else { "" },
        )
        .replace(
            "{{ui-routes}}",
            if project.ui {
                ".configure(crate::ui::config).service(actix_files::Files::new(\"/public\", \"public\"))"
            } else {
                ""
            },
        );

    match std::env::var("ARC_CLI_TEST_LOCAL_ROOT") {
        Ok(root) => rendered
            .replace(
                &format!("arc-core = \"{}\"", arc_version("arc-core")),
                &format!("arc-core = {{ path = \"{root}/crates/arc-core\" }}"),
            )
            .replace(
                &format!("arc-web = \"{}\"", arc_version("arc-web")),
                &format!("arc-web = {{ path = \"{root}/crates/arc-web\" }}"),
            )
            .replace(
                &format!(
                    "arc-web = {{ version = \"{}\", features",
                    arc_version("arc-web")
                ),
                &format!("arc-web = {{ path = \"{root}/crates/arc-web\", features"),
            ),
        Err(_) => rendered,
    }
}

/// Backend-specific text of the generated application.
fn render_database(template: &str, database: Database, crate_name: &str) -> String {
    let rendered = template.replace("{{database-variant}}", database.variant());
    match database {
        Database::Sqlite => rendered
            .replace(
                "    // {{migrate-connection}}",
                "    if let Some(parent) = database.sqlite_path().as_deref().and_then(Path::parent) {\n        fs::create_dir_all(parent)?;\n    }\n    let mut connection = SqliteConnection::establish(&database.url)?;",
            )
            .replace("{{database-section}}", "")
            .replace("{{database-setup-steps}}", ""),
        Database::Postgres => rendered
            .replace(
                "    // {{migrate-connection}}",
                "    let mut connection = PgConnection::establish(&database.url)?;",
            )
            .replace(
                "arc-web = \"{{arc-web-version}}\"",
                "arc-web = { version = \"{{arc-web-version}}\", features = [\"postgres\"] }",
            )
            .replace(
                "diesel = { version = \"2.2\", features = [\"sqlite\", \"r2d2\"] }",
                "diesel = { version = \"2.2\", features = [\"postgres\", \"r2d2\"] }",
            )
            .replace("DATABASE_DRIVER=sqlite", "DATABASE_DRIVER=postgres")
            .replace(
                "DATABASE_URL=database/database.sqlite",
                &format!("DATABASE_URL=postgres://arc:arc@127.0.0.1:5433/{crate_name}"),
            )
            .replace("{{database-section}}", POSTGRES_README)
            .replace("{{database-setup-steps}}", "make db-up\n"),
    }
}

pub(crate) fn validate_name(name: &str) -> Result<(), String> {
    let mut chars = name.chars();
    let valid_first = chars
        .next()
        .is_some_and(|character| character.is_ascii_alphabetic());
    let valid_rest = chars.all(|character| character.is_ascii_alphanumeric() || character == '-');
    if !valid_first || !valid_rest {
        return Err(
            "project name must start with an ASCII letter and contain only letters, numbers, or hyphens"
                .to_string(),
        );
    }
    Ok(())
}

/// Variables that make Git pick a repository other than the working directory, or inject
/// per-invocation config from a parent `git -c` / hook. User and system config
/// (`GIT_CONFIG_GLOBAL`, `GIT_CONFIG_SYSTEM`) and `GIT_CEILING_DIRECTORIES` are kept on purpose:
/// they cannot redirect `git init` to another repository.
const GIT_REPOSITORY_ENV: [&str; 10] = [
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_COMMON_DIR",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_NAMESPACE",
    "GIT_PREFIX",
    "GIT_CONFIG_PARAMETERS",
    "GIT_CONFIG_COUNT",
];

/// Builds a `git` command that cannot be redirected to a caller's repository.
/// `inherited` simulates variables of the parent environment (used by tests).
fn isolated_git_command(root: &Path, inherited: &[(&str, &Path)]) -> Command {
    let mut command = Command::new("git");
    for (name, value) in inherited {
        command.env(name, value);
    }
    for name in GIT_REPOSITORY_ENV {
        command.env_remove(name);
    }
    // `GIT_CONFIG_COUNT` pairs with numbered GIT_CONFIG_KEY_n / GIT_CONFIG_VALUE_n entries.
    for (name, _) in std::env::vars_os() {
        if let Some(name) = name.to_str() {
            if name.starts_with("GIT_CONFIG_KEY_") || name.starts_with("GIT_CONFIG_VALUE_") {
                command.env_remove(name);
            }
        }
    }
    command.current_dir(root);
    command
}

pub(crate) fn initialize_git(root: &Path) -> Result<(), String> {
    git_init(root, &[])
}

fn git_init(root: &Path, inherited: &[(&str, &Path)]) -> Result<(), String> {
    let status = isolated_git_command(root, inherited)
        .args(["init", "--quiet"])
        .status()
        .map_err(|error| format!("could not run `git init`: {error}; retry with --no-git"))?;
    if !status.success() {
        return Err("`git init` failed; retry with --no-git".to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_root() -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("arc-cli-test-{}-{nonce}", std::process::id()))
    }

    /// `RUST_LOG` of a new application drops the log lines of every crate that it does not name.
    #[test]
    fn generated_log_filter_shows_every_arc_crate_that_logs() {
        fn logs(path: &Path) -> bool {
            if path.is_dir() {
                return fs::read_dir(path)
                    .unwrap()
                    .any(|entry| logs(&entry.unwrap().path()));
            }
            path.extension().is_some_and(|extension| extension == "rs")
                && fs::read_to_string(path).unwrap().contains("tracing::")
        }
        let filter = include_str!("../templates/env.example.tpl")
            .lines()
            .find_map(|line| line.strip_prefix("RUST_LOG="))
            .unwrap();
        let names: Vec<_> = filter
            .split(',')
            .filter_map(|directive| directive.strip_suffix("=info"))
            .collect();
        let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let mut checked = 0;
        for entry in fs::read_dir(crates).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().replace('-', "_");
            // Not libraries of a generated web application.
            if ["arc_app", "arc_cli", "arc_ffi", "arc_laravel"].contains(&name.as_str())
                || !logs(&entry.path().join("src"))
            {
                continue;
            }
            checked += 1;
            assert!(
                names.iter().any(|listed| name.starts_with(listed)),
                "{name} logs, but RUST_LOG={filter} hides it"
            );
        }
        assert!(checked >= 5, "only {checked} crates found");
    }

    #[test]
    fn git_init_ignores_inherited_repository_environment() {
        struct Cleanup(Vec<PathBuf>);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                for path in &self.0 {
                    let _ = fs::remove_dir_all(path);
                }
            }
        }
        let outer = temp_root();
        let project = temp_root().with_extension("project");
        let _cleanup = Cleanup(vec![outer.clone(), project.clone()]);
        fs::create_dir_all(&outer).unwrap();
        fs::create_dir_all(&project).unwrap();
        assert!(isolated_git_command(&outer, &[])
            .args(["init", "--quiet"])
            .status()
            .unwrap()
            .success());
        let outer_git = outer.join(".git");
        git_init(&project, &[("GIT_DIR", outer_git.as_path())]).unwrap();
        assert!(project.join(".git").is_dir());
        let bare = isolated_git_command(&outer, &[])
            .args(["config", "--get", "core.bare"])
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&bare.stdout).trim(), "false");
    }

    #[test]
    fn creates_minimal_project_without_ui_files() {
        let destination = temp_root();
        let project = NewProject {
            api: false,
            name: "hello-arc".to_string(),
            destination: destination.clone(),
            ui: false,
            git: false,
            database: crate::scaffold::Database::Sqlite,
        };
        let root = create_project(&project).unwrap();
        assert!(root.join("src/main.rs").is_file());
        assert!(root
            .join("migrations/00000000000000_arc_base/up.sql")
            .is_file());
        assert!(!root.join("src/ui.rs").exists());
        // No line is left behind for the UI host, so `cargo fmt --check`
        // passes on a fresh project.
        let main = fs::read_to_string(root.join("src/main.rs")).unwrap();
        assert!(!main.contains("ui-host-registration"));
        assert!(
            main.contains(
                "        .register_aggregate::<AppAggregate>()\n        // arc:resource-registrations\n"
            ),
            "{main}"
        );
        assert!(fs::read_to_string(root.join("Cargo.toml"))
            .unwrap()
            .contains(&format!("arc-web = \"{}\"", arc_version("arc-web"))));
        fs::remove_dir_all(destination).unwrap();
    }

    /// Fails when a template links to a page no generated app serves. Add new routes here.
    #[test]
    fn template_links_lead_to_served_routes() {
        const SERVED: &[&str] = &[
            "/",
            "/admin",
            "/admin/profile",
            "/admin/profile/password",
            "/health",
            "/public/styles.css",
            "/public/workbench.js",
            "/signin",
        ];
        assert!(include_str!("../templates/src/ui.rs").contains(r#"#[get("/")]"#));
        let templates = Path::new(env!("CARGO_MANIFEST_DIR")).join("templates");
        let mut pending = vec![templates.join("resources/views")];
        let mut links = Vec::new();
        while let Some(path) = pending.pop() {
            if path.is_dir() {
                pending.extend(
                    fs::read_dir(path)
                        .unwrap()
                        .map(|entry| entry.unwrap().path()),
                );
                continue;
            }
            let html = fs::read_to_string(path).unwrap();
            for attribute in [r#"href="/"#, r#"src="/"#, r#"action="/"#] {
                for rest in html.split(attribute).skip(1) {
                    links.push(format!("/{}", rest.split('"').next().unwrap()));
                }
            }
        }
        // The generated README names its pages in backticks.
        let readme = include_str!("../templates/README.md.tpl");
        let quoted = readme.split('`').skip(1).step_by(2);
        links.extend(
            quoted
                .filter(|text| text.starts_with('/') && !text.starts_with("/api/"))
                .map(str::to_owned),
        );
        assert!(!links.is_empty());
        for link in links {
            assert!(SERVED.contains(&link.as_str()), "`{link}` is not served");
        }
    }

    #[test]
    fn ui_flag_adds_web_files_and_routes() {
        let destination = temp_root();
        let project = NewProject {
            api: false,
            name: "hello-ui".to_string(),
            destination: destination.clone(),
            ui: true,
            git: false,
            database: crate::scaffold::Database::Sqlite,
        };
        let root = create_project(&project).unwrap();
        assert!(root.join("src/ui.rs").is_file());
        assert!(root.join("resources/views/home.html").is_file());
        assert!(root.join("resources/views/layouts/admin.html").is_file());
        assert!(root.join("resources/views/errors/500.html").is_file());
        assert!(root.join("public/workbench.js").is_file());
        assert!(!root.join("resources/views/auth/signin.html").exists());
        assert!(!root.join("src/domain/user/aggregate.rs").exists());
        assert!(!root.join("resources/views/admin/settings.html").exists());
        let main = fs::read_to_string(root.join("src/main.rs")).unwrap();
        assert!(main.contains(
            "        .register_ui(ui::contribution())\n        // arc:resource-registrations\n"
        ));
        let routes = fs::read_to_string(root.join("src/routes.rs")).unwrap();
        assert!(routes.contains("crate::ui::config"));
        assert!(routes.contains("fn api_config(_cfg: &mut web::ServiceConfig)"));
        assert!(!routes.contains("JwtMiddleware"));
        let ui_source = fs::read_to_string(root.join("src/ui.rs")).unwrap();
        assert!(ui_source.contains("pub fn host()->UiHost"));
        assert!(ui_source.contains("HOST_TEMPLATES"));
        assert!(ui_source.contains("TemplateName(\"errors/403.html\")"));
        let mut tera = tera::Tera::default();
        tera.add_raw_templates([
            (
                "home.html",
                fs::read_to_string(root.join("resources/views/home.html")).unwrap(),
            ),
            (
                "layouts/public.html",
                fs::read_to_string(root.join("resources/views/layouts/public.html")).unwrap(),
            ),
            (
                "layouts/admin.html",
                fs::read_to_string(root.join("resources/views/layouts/admin.html")).unwrap(),
            ),
            (
                "components/ui.html",
                fs::read_to_string(root.join("resources/views/components/ui.html")).unwrap(),
            ),
            (
                "errors/403.html",
                fs::read_to_string(root.join("resources/views/errors/403.html")).unwrap(),
            ),
            (
                "admin/dashboard.html",
                fs::read_to_string(root.join("resources/views/admin/dashboard.html")).unwrap(),
            ),
        ])
        .expect("generated templates must resolve inheritance regardless of declaration order");
        assert!(
            !fs::read_to_string(root.join("resources/views/layouts/admin.html"))
                .unwrap()
                .contains("/admin/settings")
        );
        fs::remove_dir_all(destination).unwrap();
    }

    fn read(root: &Path, path: &str) -> String {
        fs::read_to_string(root.join(path)).unwrap_or_else(|e| panic!("{path}: {e}"))
    }

    fn project(name: &str, destination: &Path, database: Database) -> NewProject {
        NewProject {
            api: false,
            name: name.to_string(),
            destination: destination.to_path_buf(),
            ui: true,
            git: false,
            database,
        }
    }

    #[test]
    fn database_values_and_manifest_marker() {
        assert_eq!(Database::default(), Database::Sqlite);
        assert_eq!(Database::parse("sqlite").unwrap(), Database::Sqlite);
        assert_eq!(Database::parse("postgres").unwrap(), Database::Postgres);
        for value in ["", "pg", "postgresql", "SQLite", "mysql"] {
            assert_eq!(Database::parse(value).unwrap_err(), DATABASE_VALUE_ERROR);
        }
        assert_eq!(
            Database::of_manifest("[dependencies]\narc-web = \"0.10.0\"\n"),
            Database::Sqlite
        );
        assert_eq!(
            Database::of_manifest(
                "[dependencies]\narc-web = { version = \"0.10.0\", features = [\"postgres\"] }\n"
            ),
            Database::Postgres
        );
        assert_eq!(
            Database::of_manifest(
                "[dependencies]\narc-web = { path = \"/x/crates/arc-web\", features = [\"nats\", \"postgres\"] }\n"
            ),
            Database::Postgres
        );
        assert_eq!(Database::of_manifest("not toml ["), Database::Sqlite);
    }

    #[test]
    fn sqlite_is_the_default_backend_and_pins_main() {
        let destination = temp_root();
        let root =
            create_project(&project("hello-sqlite", &destination, Database::default())).unwrap();
        let manifest = read(&root, "Cargo.toml");
        assert!(manifest.contains(&format!("arc-core = \"{}\"", arc_version("arc-core"))));
        assert!(manifest.contains(&format!("arc-web = \"{}\"", arc_version("arc-web"))));
        assert!(manifest.contains("features = [\"sqlite\", \"r2d2\"]"));
        assert_eq!(Database::of_manifest(&manifest), Database::Sqlite);
        let env = read(&root, ".env.example");
        assert!(env.contains("DATABASE_DRIVER=sqlite\nDATABASE_URL=database/database.sqlite\n"));
        let main = read(&root, "src/main.rs");
        assert!(main.contains("const DATABASE: DatabaseDriver = DatabaseDriver::Sqlite;"));
        assert!(main.contains(".database(DATABASE)"));
        assert!(main.contains("SqliteConnection::establish(&database.url)"));
        assert!(!main.contains("{{"));
        assert!(root
            .join("migrations/00000000000000_arc_base/up.sql")
            .is_file());
        assert!(!root.join("migrations/00000000000000_users_view").exists());
        assert!(!root.join("compose.yaml").exists());
        assert!(!read(&root, "Makefile").contains("db-up"));
        let readme = read(&root, "README.md");
        assert!(readme.contains("```sh\nmake setup\nmake dev\n```"));
        assert!(!readme.contains("{{"));
        fs::remove_dir_all(destination).unwrap();
    }

    #[test]
    fn postgres_backend_writes_the_postgres_variant() {
        let destination = temp_root();
        let root = create_project(&project("hello-pg", &destination, Database::Postgres)).unwrap();
        let manifest = read(&root, "Cargo.toml");
        assert!(manifest.contains(&format!(
            "arc-web = {{ version = \"{}\", features = [\"postgres\"] }}",
            arc_version("arc-web")
        )));
        assert!(manifest
            .contains("diesel = { version = \"2.2\", features = [\"postgres\", \"r2d2\"] }"));
        assert!(!manifest.contains("sqlite"));
        assert_eq!(Database::of_manifest(&manifest), Database::Postgres);
        let env = read(&root, ".env.example");
        assert!(env.contains(
            "DATABASE_DRIVER=postgres\nDATABASE_URL=postgres://arc:arc@127.0.0.1:5433/hello_pg\n"
        ));
        assert!(!env.contains("sqlite"));
        let main = read(&root, "src/main.rs");
        assert!(main.contains("const DATABASE: DatabaseDriver = DatabaseDriver::Postgres;"));
        assert!(main.contains(".database(DATABASE)"));
        assert!(main.contains("PgConnection::establish(&database.url)"));
        assert!(!main.contains("Sqlite") && !main.contains("database.sqlite"));
        assert!(!main.contains("{{"));
        assert!(!root.join("migrations/00000000000000_arc_base").exists());
        let users_view = read(&root, "migrations/00000000000000_users_view/up.sql");
        assert!(users_view.contains("CREATE TABLE IF NOT EXISTS users_view"));
        assert!(users_view.contains("data    JSONB"));
        let compose = read(&root, "compose.yaml");
        assert!(compose.contains("image: postgres:16-alpine"));
        assert!(compose.contains("container_name: hello_pg-postgres"));
        assert!(compose.contains("\"127.0.0.1:5433:5432\""));
        assert!(compose.contains("POSTGRES_DB: hello_pg"));
        let makefile = read(&root, "Makefile");
        assert!(makefile.contains(".PHONY: db-up db-down setup"));
        assert!(makefile.contains("db-up:\n\tdocker compose up -d --wait postgres"));
        assert!(makefile.contains("db-down:\n\tdocker compose down"));
        let readme = read(&root, "README.md");
        assert!(readme.contains("libpq"));
        assert!(readme.contains("make db-up\nmake setup"));
        fs::remove_dir_all(destination).unwrap();
    }

    #[test]
    fn refuses_to_overwrite_existing_destination() {
        let destination = temp_root();
        fs::create_dir_all(destination.join("taken")).unwrap();
        let project = NewProject {
            api: false,
            name: "taken".to_string(),
            destination: destination.clone(),
            ui: false,
            git: false,
            database: crate::scaffold::Database::Sqlite,
        };
        assert!(create_project(&project)
            .unwrap_err()
            .contains("will not overwrite"));
        fs::remove_dir_all(destination).unwrap();
    }
}
