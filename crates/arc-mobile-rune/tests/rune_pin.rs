//! arc-mobile-rune and arc-desktop-rune must pin the same Rune: two revisions would put two
//! `rune` crates in one build, and their `El` types would not match.

fn rune_line(manifest: &str) -> String {
    manifest
        .lines()
        .map(str::trim)
        .find(|l| l.starts_with("rune = "))
        .unwrap_or_else(|| panic!("no `rune = ` dependency line in:\n{manifest}"))
        .to_string()
}

fn field<'a>(line: &'a str, name: &str) -> &'a str {
    let start = line
        .find(&format!("{name} = \""))
        .unwrap_or_else(|| panic!("no {name} in {line}"))
        + name.len()
        + 4;
    let end = line[start..].find('"').expect("closing quote") + start;
    &line[start..end]
}

#[test]
fn rune_is_pinned_to_the_same_git_rev_as_arc_desktop_rune() {
    let mobile = rune_line(include_str!("../Cargo.toml"));
    let desktop = rune_line(include_str!("../../arc-desktop-rune/Cargo.toml"));
    let app = rune_line(include_str!("../app/Cargo.toml"));
    for (name, line) in [("arc-mobile-rune", &mobile), ("arc-mobile-workbench", &app)] {
        assert_eq!(
            field(line, "git"),
            field(&desktop, "git"),
            "{name} takes Rune from another repository than arc-desktop-rune"
        );
        assert_eq!(
            field(line, "rev"),
            field(&desktop, "rev"),
            "{name} pins another Rune rev than arc-desktop-rune; change both Cargo.toml files together"
        );
    }
}

/// `name -> versions` of every `[[package]]` in a Cargo.lock (a name can be locked at several).
fn locked(lock: &str) -> std::collections::BTreeMap<String, std::collections::BTreeSet<String>> {
    let mut out = std::collections::BTreeMap::<_, std::collections::BTreeSet<_>>::new();
    let mut name = None;
    for line in lock.lines() {
        if let Some(n) = line.strip_prefix("name = \"") {
            name = Some(n.trim_end_matches('"').to_string());
        } else if let (Some(v), Some(n)) = (line.strip_prefix("version = \""), name.take()) {
            out.entry(n)
                .or_default()
                .insert(v.trim_end_matches('"').to_string());
        }
    }
    out
}

/// The two lockfiles resolve one Rune graph; a `cargo update` in one crate only would let them
/// drift apart.
#[test]
fn shared_packages_are_locked_at_the_same_versions_as_arc_desktop_rune() {
    let mobile = locked(include_str!("../Cargo.lock"));
    let desktop = locked(include_str!("../../arc-desktop-rune/Cargo.lock"));
    assert!(mobile.contains_key("rune") && desktop.contains_key("rune"));
    let drift: Vec<String> = mobile
        .iter()
        .filter_map(|(name, m)| {
            let d = desktop.get(name)?;
            (m != d).then(|| format!("{name}: mobile {m:?}, desktop {d:?}"))
        })
        .collect();
    assert!(
        drift.is_empty(),
        "lockfiles differ; update both crates together:\n{}",
        drift.join("\n")
    );
}
