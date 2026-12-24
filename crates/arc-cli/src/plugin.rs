use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use crate::versions::{arc_version, is_supported};

const IMPORT: &str = "// arc:plugin-imports";
const REGISTER: &str = "        // arc:plugin-registrations";

/// Migrate an untouched pre-registry generated UI. Customized shells are
/// deliberately rejected with precise manual instructions.
pub fn migrate_auth_ui(root: PathBuf) -> Result<(), String> {
    let main_path = root.join("src/main.rs");
    let ui_path = root.join("src/ui.rs");
    let layout_path = root.join("resources/views/layouts/admin.html");
    let mut main = fs::read_to_string(&main_path).map_err(|e| e.to_string())?;
    let ui = fs::read_to_string(&ui_path).map_err(|_| {
        "auth UI migration requires an application created with `arc new --ui`".to_string()
    })?;
    let layout = fs::read_to_string(&layout_path).map_err(|e| e.to_string())?;
    if main.contains(".register_ui_host(ui::host())") {
        return Ok(());
    }
    if !ui.contains("fn templates() -> Tera")
        || !layout.contains("<!-- arc:capability-navigation -->")
    {
        return Err(format!("customized UI detected; no files changed. Manually register ui::host() and ui::contribution() in {}, convert {} to UiRegistry handlers, and render admin_navigation/admin_actions in {}",main_path.display(),ui_path.display(),layout_path.display()));
    }
    if !main.contains("        // arc:resource-registrations") {
        return Err(
            "generated application lacks the resource registration marker; no files changed".into(),
        );
    }
    main = main.replace("        .register_aggregate::<AppAggregate>()", "        .register_aggregate::<AppAggregate>()\n        // arc:ui-host-registration\n        .register_ui_host(ui::host())\n        .register_ui(ui::contribution())");
    fs::write(&main_path, main).map_err(|e| e.to_string())?;
    fs::write(&ui_path, include_str!("../templates/src/ui.rs")).map_err(|e| e.to_string())?;
    fs::write(
        &layout_path,
        include_str!("../templates/resources/views/layouts/admin.html"),
    )
    .map_err(|e| e.to_string())?;
    // The layout loads the rail script; older generated apps do not have it yet.
    let rail_script = root.join("public/workbench.js");
    if !rail_script.exists() {
        fs::create_dir_all(root.join("public")).map_err(|e| e.to_string())?;
        fs::write(
            &rail_script,
            include_str!("../templates/public/workbench.js"),
        )
        .map_err(|e| e.to_string())?;
    }
    protect_admin_dashboard(&root)?;
    Ok(())
}

pub fn add_plugin(root: PathBuf, requested: &str) -> Result<(), String> {
    let capabilities: &[&str] = match requested {
        "auth-db-session" => &["auth-db", "auth-session", "auth-admin", "auth-rbac"],
        "auth-db-jwt" => &["auth-db", "auth-jwt", "auth-rbac"],
        "auth-db" | "auth-session" | "auth-admin" | "auth-jwt" | "auth-rbac" => &[requested],
        _ => return Err(format!("unknown plugin `{requested}`")),
    };
    let manifest_path = root.join("Cargo.toml");
    let main_path = root.join("src/main.rs");
    let mut manifest = fs::read_to_string(&manifest_path)
        .map_err(|e| format!("{}: {e}", manifest_path.display()))?;
    let mut main =
        fs::read_to_string(&main_path).map_err(|e| format!("{}: {e}", main_path.display()))?;
    if !main.contains(IMPORT) || !main.contains(REGISTER) {
        return Err("generated application lacks Arc plugin markers".into());
    }
    check_arc_versions(&manifest, capabilities)?;
    let database = crate::scaffold::Database::of_manifest(&manifest);
    for capability in capabilities {
        let crate_name = capability.replace('-', "_");
        let package = format!("arc-{capability}");
        if !manifest
            .lines()
            .any(|line| line.starts_with(&format!("{package} =")))
        {
            let dependency = dependency(&package, database);
            manifest = manifest.replace(
                "[dependencies]\n",
                &format!("[dependencies]\n{dependency}\n"),
            );
        }
        let (import, registration, registration_marker) = match *capability {
            "auth-db" => (
                "use arc_auth_db::DbIdentityPlugin;",
                ".register_plugin(DbIdentityPlugin::new(arc_web::helpers::config::database_url()))",
                ".register_plugin(DbIdentityPlugin::new(",
            ),
            "auth-session" => (
                "use arc_auth_session::SessionAuthPlugin;",
                ".register_plugin(SessionAuthPlugin)",
                ".register_plugin(SessionAuthPlugin)",
            ),
            "auth-admin" => (
                "use arc_auth_admin::AuthAdminPlugin;",
                ".register_plugin(AuthAdminPlugin)",
                ".register_plugin(AuthAdminPlugin)",
            ),
            "auth-jwt" => (
                "use arc_auth_jwt::JwtAuthPlugin;",
                ".register_plugin(JwtAuthPlugin)",
                ".register_plugin(JwtAuthPlugin)",
            ),
            "auth-rbac" => (
                "use arc_auth_rbac::RbacPlugin;",
                ".register_plugin(RbacPlugin)",
                ".register_plugin(RbacPlugin)",
            ),
            _ => unreachable!(),
        };
        if !main.contains(import) {
            main = main.replace(IMPORT, &format!("{IMPORT}\n{import}"));
        }
        if !main.contains(registration_marker) {
            main = main.replace(REGISTER, &format!("        {registration}\n{REGISTER}"));
        }
        let _ = crate_name;
    }
    for marker in [
        ".register_plugin(DbIdentityPlugin::new(",
        ".register_plugin(SessionAuthPlugin)",
        ".register_plugin(AuthAdminPlugin)",
        ".register_plugin(JwtAuthPlugin)",
        ".register_plugin(RbacPlugin)",
    ] {
        main = remove_duplicate_registration(main, marker);
    }
    fs::write(manifest_path, manifest).map_err(|e| e.to_string())?;
    fs::write(main_path, main).map_err(|e| e.to_string())?;
    if capabilities.contains(&"auth-session") {
        protect_admin_dashboard(&root)?;
    }
    let status = Command::new("cargo")
        .arg("fmt")
        .current_dir(&root)
        .status()
        .map_err(|e| format!("could not run cargo fmt: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err("cargo fmt failed after plugin installation".into())
    }
}

/// Refuse an application on another Arc release line: its plugins would bring a second copy of
/// `arc-web` that the application's own one does not accept. Path and git sources are left alone.
fn check_arc_versions(manifest: &str, capabilities: &[&str]) -> Result<(), String> {
    let manifest: toml::Table = manifest
        .parse()
        .map_err(|error| format!("invalid Cargo.toml: {error}"))?;
    let Some(dependencies) = manifest.get("dependencies").and_then(|d| d.as_table()) else {
        return Ok(());
    };
    for (name, entry) in dependencies {
        // Only what the new plugins share types with; other `arc-*` crates may be anyone's.
        let installed = name
            .strip_prefix("arc-")
            .is_some_and(|name| capabilities.contains(&name));
        if !(installed || matches!(name.as_str(), "arc-core" | "arc-web" | "arc-auth-core"))
            || entry.get("path").is_some()
            || entry.get("git").is_some()
        {
            continue;
        }
        let version = entry.as_str().or_else(|| entry.get("version")?.as_str());
        if let Some(version) = version.filter(|version| !is_supported(name, version)) {
            if version.contains([',', '<', '>', '*']) {
                return Err(format!(
                    "this command can't tell which release line `{name} = \"{version}\"` is on. \
                     No files were changed. If it is the line of {0}, write it as one version: \
                     `{name} = \"{0}\"`.",
                    arc_version(name)
                ));
            }
            return Err(format!(
                "this application uses {name} {version}, but this CLI installs plugins for {name} {}. \
                 No files were changed. Upgrade the application's arc-* crates together \
                 (https://github.com/firebrikdotcom/arc/blob/master/docs/upgrading.md), or install \
                 the arc-web-cli release that matches the application.",
                arc_version(name)
            ));
        }
    }
    Ok(())
}

fn remove_duplicate_registration(mut source: String, marker: &str) -> String {
    let Some(first) = source.find(marker) else {
        return source;
    };
    let mut search_from = first + marker.len();
    while let Some(relative) = source[search_from..].find(marker) {
        let start = search_from + relative;
        let Some(open_relative) = source[start..].find('(') else {
            break;
        };
        let open = start + open_relative;
        let mut depth = 0_usize;
        let mut end = None;
        for (offset, character) in source[open..].char_indices() {
            match character {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(open + offset + character.len_utf8());
                        break;
                    }
                }
                _ => {}
            }
        }
        let Some(end) = end else {
            break;
        };
        source.replace_range(start..end, "");
        search_from = first + marker.len();
    }
    source
}

fn protect_admin_dashboard(root: &Path) -> Result<(), String> {
    let path = root.join("src/ui.rs");
    let mut source = fs::read_to_string(&path).map_err(|_| {
        "browser session auth requires an application created with `arc new --ui`".to_string()
    })?;
    if !source.contains("use arc_auth_session::RequireSession;") {
        source = format!("use arc_auth_session::RequireSession;\n{source}");
    }
    if !source.contains("IdleTimeoutMiddleware") {
        source = source.replace(
            "use arc_auth_session::RequireSession;",
            "use arc_auth_session::RequireSession;\nuse arc_web::http::middlewares::idle_timeout_middleware::IdleTimeoutMiddleware;",
        );
    }
    source = source.replace(
        "/* arc:admin-scope-middleware */",
        "/* arc:admin-scope-middleware */.wrap(RequireSession).wrap(IdleTimeoutMiddleware::from_env())",
    );
    source = source.replace("#[get(\"/admin\")]\n", "");
    source = source.replace(
        "web::scope(\"\").wrap(RequireSession).service(dashboard)",
        "web::scope(\"/admin\").wrap(RequireSession).route(\"\", web::get().to(dashboard))",
    );
    source = source.replace(
        "web::scope(\"/admin\").route(\"\", web::get().to(dashboard))",
        "web::scope(\"/admin\").wrap(RequireSession).route(\"\", web::get().to(dashboard))",
    );
    source = source.replace(
        "cfg.service(home).service(dashboard);",
        "cfg.service(home).service(web::scope(\"/admin\").wrap(RequireSession).route(\"\", web::get().to(dashboard)));",
    );
    source = source.replace(
        ".wrap(RequireSession).route(\"\", web::get().to(dashboard))",
        ".wrap(RequireSession).wrap(IdleTimeoutMiddleware::from_env()).route(\"\", web::get().to(dashboard))",
    );
    fs::write(path, source).map_err(|e| e.to_string())?;

    Ok(())
}

/// The `[dependencies]` line for an Arc capability package. `arc-auth-db` in a
/// PostgreSQL application enables its `postgres` feature.
fn dependency(package: &str, database: crate::scaffold::Database) -> String {
    let features = if package == "arc-auth-db" && database == crate::scaffold::Database::Postgres {
        ", features = [\"postgres\"]"
    } else {
        ""
    };
    let version = arc_version(package);
    match std::env::var("ARC_CLI_TEST_LOCAL_ROOT") {
        Ok(root) => format!("{package} = {{ path = \"{root}/crates/{package}\"{features} }}"),
        Err(_) if features.is_empty() => format!("{package} = \"{version}\""),
        Err(_) => format!("{package} = {{ version = \"{version}\"{features} }}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scaffold::{create_project, NewProject};

    #[test]
    fn session_capability_protects_generated_admin_dashboard() {
        let destination =
            std::env::temp_dir().join(format!("arc-plugin-test-{}", std::process::id()));
        let root = create_project(&NewProject {
            name: "protected-ui".into(),
            destination: destination.clone(),
            ui: true,
            api: false,
            git: false,
            database: crate::scaffold::Database::Sqlite,
        })
        .unwrap();
        let read = |path: &str| fs::read_to_string(root.join(path)).unwrap();
        let (manifest, main) = (read("Cargo.toml"), read("src/main.rs"));
        let older = manifest.replace(arc_version("arc-web"), "0.1.0");
        fs::write(root.join("Cargo.toml"), &older).unwrap();
        let refused = add_plugin(root.clone(), "auth-db-session").unwrap_err();
        assert!(refused.contains("arc-web 0.1.0"), "{refused}");
        assert_eq!((read("Cargo.toml"), read("src/main.rs")), (older, main));
        fs::write(root.join("Cargo.toml"), manifest).unwrap();

        add_plugin(root.clone(), "auth-db-session").unwrap();
        add_plugin(root.clone(), "auth-db-session").unwrap();
        let ui = fs::read_to_string(root.join("src/ui.rs")).unwrap();
        assert!(ui.contains("wrap(RequireSession)"));
        assert!(ui.contains("IdleTimeoutMiddleware::from_env()"));
        assert!(ui.contains("scope(\"/admin\")"));
        assert!(!ui.contains("scope(\"\")"));
        assert!(ui.contains("use arc_auth_session::RequireSession;"));
        let admin_layout =
            fs::read_to_string(root.join("resources/views/layouts/admin.html")).unwrap();
        assert!(admin_layout.contains("admin_navigation"));
        let main = fs::read_to_string(root.join("src/main.rs")).unwrap();
        assert_eq!(
            main.matches(".register_plugin(DbIdentityPlugin::new(")
                .count(),
            1
        );
        assert_eq!(
            main.matches(".register_plugin(SessionAuthPlugin)").count(),
            1
        );
        assert_eq!(main.matches(".register_plugin(AuthAdminPlugin)").count(), 1);
        assert_eq!(main.matches(".register_plugin(RbacPlugin)").count(), 1);
        assert!(main.split_whitespace().collect::<String>().contains(
            ".register_plugin(DbIdentityPlugin::new(arc_web::helpers::config::database_url()"
        ));
        assert!(!main.contains("database/database.sqlite"));
        let manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();
        assert!(manifest.contains(&format!("arc-auth-db = \"{}\"", arc_version("arc-auth-db"))));
        fs::remove_dir_all(destination).unwrap();
    }

    #[test]
    fn plugins_are_refused_for_another_arc_release_line() {
        let check =
            |line: &str| check_arc_versions(&format!("[dependencies]\n{line}\n"), &["auth-db"]);
        let web = arc_version("arc-web");
        for accepted in [
            format!("arc-web = \"{web}\""),
            format!("arc-web = {{ version = \"{web}\", features = [\"postgres\"] }}"),
            "arc-web = { path = \"../arc-web\", version = \"0.1.0\" }".into(),
            // Someone else's crate, and a plugin that is not being installed.
            "arc-auth-oidc = \"0.1\"".into(),
            "arc-auth-jwt = \"0.1.0\"".into(),
        ] {
            assert_eq!(check(&accepted), Ok(()), "{accepted}");
        }
        for (refused, reason) in [
            ("arc-web = \"0.1.0\"", "arc-web 0.1.0"),
            ("arc-web = { version = \"0.99\" }", "arc-web 0.99"),
            ("arc-auth-db = \"0.99.0\"", "arc-auth-db 0.99.0"),
            ("arc-web = \">=0.1, <0.2\"", "write it as one version"),
        ] {
            let error = check(refused).unwrap_err();
            assert!(error.contains(reason), "{error}");
            assert!(error.contains("No files were changed"), "{error}");
        }
    }

    #[test]
    fn auth_db_in_a_postgres_application_enables_the_postgres_feature() {
        use crate::scaffold::Database;
        let version = arc_version("arc-auth-db");
        assert_eq!(
            dependency("arc-auth-db", Database::Postgres),
            format!("arc-auth-db = {{ version = \"{version}\", features = [\"postgres\"] }}")
        );
        assert_eq!(
            dependency("arc-auth-db", Database::Sqlite),
            format!("arc-auth-db = \"{version}\"")
        );
        assert_eq!(
            dependency("arc-auth-session", Database::Postgres),
            format!("arc-auth-session = \"{}\"", arc_version("arc-auth-session"))
        );
        let destination =
            std::env::temp_dir().join(format!("arc-plugin-pg-test-{}", std::process::id()));
        let root = create_project(&NewProject {
            name: "pg-auth".into(),
            destination: destination.clone(),
            ui: true,
            api: false,
            git: false,
            database: Database::Postgres,
        })
        .unwrap();
        add_plugin(root.clone(), "auth-db-session").unwrap();
        let manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();
        assert!(manifest.contains(&format!(
            "arc-auth-db = {{ version = \"{version}\", features = [\"postgres\"] }}"
        )));
        assert_eq!(Database::of_manifest(&manifest), Database::Postgres);
        let main = fs::read_to_string(root.join("src/main.rs")).unwrap();
        assert!(main
            .split_whitespace()
            .collect::<String>()
            .contains("DbIdentityPlugin::new(arc_web::helpers::config::database_url()"));
        assert!(!main.contains("sqlite"));
        fs::remove_dir_all(destination).unwrap();
    }
}
