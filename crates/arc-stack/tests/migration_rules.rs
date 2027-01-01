//! CONVENTIONS.md, "Migrations that change stored events": a SQLite migration that updates or
//! deletes rows of `events` first drops the append-only triggers, or it fails on a database that
//! has `ARC_EVENTS_APPEND_ONLY` on. The next start puts them back.
use std::path::{Path, PathBuf};

/// The last migration written before the triggers existed. Arc does not install them on a
/// database that still has to run the older one that updates `events`.
const BEFORE_THE_RULE: &str = "2026-12-20-000001_create_projection_checkpoints";

/// What can stand between `UPDATE` or `DELETE` and the table.
const BEFORE_THE_TABLE: [&str; 8] = [
    "from", "or", "ignore", "replace", "abort", "fail", "rollback", "main",
];

/// Why `sql` breaks the rule, if it does.
fn broken_rule(sql: &str) -> Option<String> {
    let mut dropped = Vec::new();
    let code: Vec<_> = sql
        .lines()
        .map(|line| line.split("--").next().unwrap_or_default())
        .collect();
    for statement in code.join(" ").to_lowercase().split(';') {
        let words: Vec<_> = statement
            .split(|c: char| c.is_whitespace() || "\"`[]().".contains(c))
            .filter(|word| !word.is_empty())
            .collect();
        if let ["drop", "trigger", "if", "exists", name] = words[..] {
            dropped.push(name.to_string());
        }
        for (verb, trigger) in [
            ("update", "arc_events_no_update"),
            ("delete", "arc_events_no_delete"),
        ] {
            let target = words
                .iter()
                .skip(1)
                .find(|word| !BEFORE_THE_TABLE.contains(word));
            let changes = words.first() == Some(&verb) && target == Some(&"events");
            if changes && !dropped.iter().any(|name| name == trigger) {
                return Some(format!(
                    "`{}` needs `DROP TRIGGER IF EXISTS {trigger};` before it",
                    words.join(" ")
                ));
            }
        }
    }
    None
}

fn sql_files(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sql_files(&path, found);
        } else if path.extension().is_some_and(|extension| extension == "sql") {
            found.push(path);
        }
    }
}

#[test]
fn migrations_that_change_events_drop_the_triggers_first() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut files = Vec::new();
    sql_files(&root.join("migrations"), &mut files);
    sql_files(&root.join("crates/arc-cli/templates"), &mut files);
    assert!(files.len() > 30, "{files:?}");
    for file in files {
        let name = file.parent().unwrap().file_name().unwrap();
        let name = name.to_str().unwrap();
        // Arc's own are dated; the templates of new applications always follow the rule.
        if name.starts_with("20") && name <= BEFORE_THE_RULE {
            continue;
        }
        if let Some(problem) = broken_rule(&std::fs::read_to_string(&file).unwrap()) {
            panic!("{}: {problem}", file.display());
        }
    }
}

#[test]
fn the_check_finds_statements_that_change_events() {
    let drops = "DROP TRIGGER IF EXISTS arc_events_no_update;\n\
                 DROP TRIGGER IF EXISTS arc_events_no_delete;\n";
    for sql in [
        "UPDATE events SET a = 1;",
        "-- note\nupdate or ignore\n  \"events\" SET a = 1",
        "SELECT 1; DELETE FROM events WHERE a = 1;",
        "DELETE FROM main.events",
    ] {
        assert!(broken_rule(sql).is_some(), "{sql}");
        assert_eq!(broken_rule(&format!("{drops}{sql}")), None);
        assert!(broken_rule(&format!("{sql};{drops}")).is_some(), "{sql}");
    }
    for sql in [
        "UPDATE snapshots SET events = 1",
        "-- UPDATE events SET a = 1",
        "DROP TABLE events; INSERT INTO events SELECT * FROM old",
        "DELETE FROM event_publications",
    ] {
        assert_eq!(broken_rule(sql), None, "{sql}");
    }
}
