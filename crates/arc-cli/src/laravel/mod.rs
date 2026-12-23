//! `arc laravel`: commands for a Laravel for Rust application that uses `arc-laravel`.

mod install;
mod source;

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use toml_edit::{DocumentMut, Item, TableLike};

pub use install::install;

/// The `laravel-rust` version `arc-laravel` is pinned to. A test compares it with
/// `crates/arc-laravel/Cargo.toml`.
pub const LARAVEL_VERSION: &str = "0.4.0";

/// A Laravel for Rust application, found by its `Cargo.toml`.
///
/// Opening one doesn't check its Laravel version: a command that needs a version checks it.
#[derive(Debug)]
pub struct LaravelApp {
    pub root: PathBuf,
    /// `Cargo.toml` as written on disk.
    pub manifest_text: String,
    pub manifest: DocumentMut,
}

impl LaravelApp {
    /// The application whose root is `root`: a package with a library named `app` and a
    /// `laravel-rust` dependency, the rule of Laravel's own CLI.
    pub fn open(root: &Path) -> Result<Self, String> {
        let not_an_app = |reason: &str| {
            format!(
                "this directory is not a Laravel for Rust app: {reason}\n\nRun this command from \
                 the app's root, the directory with Cargo.toml and src/app.rs."
            )
        };
        let path = root.join("Cargo.toml");
        let manifest_text = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Err(not_an_app("there is no Cargo.toml here."))
            }
            Err(error) => return Err(format!("could not read Cargo.toml: {error}")),
        };
        let manifest: DocumentMut = manifest_text
            .trim_start_matches('\u{feff}')
            .parse()
            .map_err(|error| format!("could not read Cargo.toml: {error}"))?;
        let app = Self {
            root: root.to_path_buf(),
            manifest_text,
            manifest,
        };
        if app.dependency("laravel-rust").is_none() {
            return Err(not_an_app(
                "Cargo.toml has no `laravel-rust` entry in [dependencies].",
            ));
        }
        if app.library_name() != Some("app") {
            return Err(not_an_app(
                "its library is not named `app`. Laravel needs `name = \"app\"` under [lib].",
            ));
        }
        Ok(app)
    }

    /// The entry of `name` in `[dependencies]`.
    pub fn dependency(&self, name: &str) -> Option<&Item> {
        dependencies(&self.manifest)?.get(name)
    }

    fn library_name(&self) -> Option<&str> {
        let name = |table: &str| self.manifest.get(table)?.get("name")?.as_str();
        name("lib").or_else(|| name("package"))
    }
}

fn dependencies(manifest: &DocumentMut) -> Option<&dyn TableLike> {
    manifest.get("dependencies")?.as_table_like()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `arc laravel install` writes the version `arc-laravel` needs, and both ship together.
    #[test]
    fn versions_match_the_arc_laravel_crate() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../arc-laravel/Cargo.toml");
        let manifest: DocumentMut = fs::read_to_string(path).unwrap().parse().unwrap();
        for name in ["laravel-rust", "laravel-core"] {
            assert_eq!(
                manifest["dependencies"][name]["version"].as_str(),
                Some(format!("={LARAVEL_VERSION}").as_str()),
                "{name}"
            );
        }
        assert_eq!(
            manifest["package"]["version"].as_str(),
            Some(env!("CARGO_PKG_VERSION"))
        );
    }
}
