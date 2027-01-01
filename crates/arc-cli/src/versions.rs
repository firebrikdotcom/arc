//! The Arc crate versions this CLI writes into projects. Arc's crates are released
//! independently, so none of them follows from the CLI's own version.

#[cfg(not(test))]
const TABLE: &str = PUBLISHED;
const PUBLISHED: &str = include_str!("../arc-versions.toml");

/// Unit tests give every crate a different version, so that writing the CLI's own version, or
/// another crate's, fails them.
#[cfg(test)]
const TABLE: &str = r#"
arc-auth-admin = "0.21.1"
arc-auth-core = "0.22.2"
arc-auth-db = "0.23.3"
arc-auth-jwt = "0.24.4"
arc-auth-rbac = "0.25.5"
arc-auth-session = "0.26.6"
arc-core = "0.27.7"
arc-ffi = "0.28.8"
arc-laravel = "0.29.9"
arc-stack = "0.30.10"
arc-web = "0.31.11"
"#;

/// The version of an Arc crate that generated code is tested with.
pub fn arc_version(package: &str) -> &'static str {
    TABLE
        .lines()
        .filter_map(|line| line.split_once(" = "))
        .find(|(name, _)| *name == package)
        .map(|(_, version)| version.trim().trim_matches('"'))
        .unwrap_or_else(|| panic!("arc-versions.toml does not list {package}"))
}

/// Whether a Cargo requirement is on the release line this CLI writes: `0.13`, `0.13.N` or
/// `0.13.*`, and from 1.0 any `1`, `1.N` or `1.N.N`.
pub fn is_supported(package: &str, requirement: &str) -> bool {
    on_line_of(arc_version(package), requirement)
}

fn on_line_of(version: &str, requirement: &str) -> bool {
    let requirement = without_operator(requirement);
    let requirement = requirement.strip_suffix(".*").unwrap_or(requirement);
    let numeric = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    let parts: Vec<&str> = requirement.split('.').collect();
    if parts.len() > 3 || !parts.iter().all(|part| numeric(part)) {
        return false;
    }
    let mut version = version.split('.');
    let major = version.next();
    parts.first().copied() == major
        && (major != Some("0") || parts.get(1).copied() == version.next())
}

/// A single-version requirement without its `^`, `~` or `=`.
pub fn without_operator(requirement: &str) -> &str {
    let requirement = requirement.trim();
    requirement
        .strip_prefix(['^', '~', '='])
        .unwrap_or(requirement)
        .trim_start()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_published_table_lists_every_crate_the_cli_writes() {
        let published: toml::Table = PUBLISHED.parse().unwrap();
        let tested: toml::Table = TABLE.parse().unwrap();
        assert!(published.keys().eq(tested.keys()));
        for (name, version) in &tested {
            assert_eq!(version.as_str(), Some(arc_version(name)), "{name}");
        }
    }

    #[test]
    fn a_requirement_is_supported_on_the_same_release_line() {
        for requirement in ["0.13", "0.13.0", "^0.13.9", "= 0.13.2", " ~0.13 ", "0.13.*"] {
            assert!(on_line_of("0.13.2", requirement), "{requirement}");
        }
        for requirement in ["0", "0.1", "0.130", "0.14.0", "1", "*", "0.*", ">=0.13", ""] {
            assert!(!on_line_of("0.13.2", requirement), "{requirement}");
        }
        assert!(on_line_of("1.4.0", "1") && on_line_of("1.4.0", "1.2.3"));
        assert!(!on_line_of("1.4.0", "2.0") && !on_line_of("1.4.0", "0.13"));
    }
}
