//! CLAUDE.md and docs/configuration.md must name every `-- pqflow:` header key in
//! backticks, so a new key can't ship undocumented. `doc_links.rs` checks the links.

use pqflow::internals::settings::header_keys;
use std::path::Path;

/// One message per key that `text` doesn't name in backticks. `file` names the
/// document and picks the place the message tells the author to edit.
fn missing_keys(file: &str, text: &str, keys: &[&str]) -> Vec<String> {
    keys.iter()
        .filter(|key| !text.contains(&format!("`{key}`")))
        .map(|key| format!("{file} does not name `{key}`; {}", where_to_add(file)))
        .collect()
}

/// The `models/<name>.sql` bullet, where CLAUDE.md lists the header keys. The
/// rest of CLAUDE.md names some of them elsewhere, which would hide a key
/// missing from that list.
fn models_bullet(text: &str) -> &str {
    text.lines()
        .find(|line| line.starts_with("- `models/<name>.sql`"))
        .unwrap_or("")
}

fn where_to_add(file: &str) -> &'static str {
    match file {
        "CLAUDE.md" => "add it to the header key list in CLAUDE.md (the models/<name>.sql bullet)",
        "docs/configuration.md" => "add it to the model settings table in docs/configuration.md",
        _ => "add it to the header key list",
    }
}

#[test]
fn claude_and_configuration_name_every_header_key() {
    assert!(!header_keys().is_empty());
    for file in ["CLAUDE.md", "docs/configuration.md"] {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(file);
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
        let scope = if file == "CLAUDE.md" {
            models_bullet(&text)
        } else {
            text.as_str()
        };
        let missing = missing_keys(file, scope, &header_keys());
        assert!(missing.is_empty(), "{}", missing.join("\n"));
    }
}

#[test]
fn claude_check_reads_only_the_models_bullet() {
    let text = "- `src/x.rs` — `lookback`\n- `models/<name>.sql` — header `partition_by`\n";
    assert!(models_bullet(text).contains("`partition_by`"));
    assert!(!models_bullet(text).contains("lookback"));
}

/// Every key in `keys`, each in backticks, separated by commas.
fn naming(keys: &[&str]) -> String {
    keys.iter()
        .map(|key| format!("`{key}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn keys_except(skip: &str) -> Vec<&'static str> {
    header_keys()
        .into_iter()
        .filter(|key| *key != skip)
        .collect()
}

#[test]
fn missing_key_is_reported_with_its_file_and_name() {
    let text = naming(&keys_except("lookback"));
    let missing = missing_keys("CLAUDE.md", &text, &header_keys());
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert!(missing[0].contains("CLAUDE.md"), "{}", missing[0]);
    assert!(missing[0].contains("`lookback`"), "{}", missing[0]);
}

#[test]
fn complete_document_reports_nothing() {
    let text = naming(&header_keys());
    assert!(missing_keys("docs/configuration.md", &text, &header_keys()).is_empty());
}

#[test]
fn prefix_of_another_key_does_not_count() {
    let text = format!("{} `partition_by_x`", naming(&keys_except("partition_by")));
    let missing = missing_keys("docs/configuration.md", &text, &header_keys());
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert!(missing[0].contains("`partition_by`"), "{}", missing[0]);
}

#[test]
fn key_in_prose_without_backticks_does_not_count() {
    let text = format!("{} statistics", naming(&keys_except("statistics")));
    let missing = missing_keys("docs/configuration.md", &text, &header_keys());
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert!(missing[0].contains("`statistics`"), "{}", missing[0]);
}
