//! docs/configuration.md must name every `-- pqflow:` header key in backticks, so a new
//! key can't ship undocumented. `doc_links.rs` checks the links.

use pqflow::internals::settings::header_keys;
use std::path::Path;

const FILE: &str = "docs/configuration.md";

/// One message per key that `text` doesn't name in backticks.
fn missing_keys(text: &str, keys: &[&str]) -> Vec<String> {
    keys.iter()
        .filter(|key| !text.contains(&format!("`{key}`")))
        .map(|key| format!("{FILE} does not name `{key}`; add it to the model settings table"))
        .collect()
}

#[test]
fn configuration_names_every_header_key() {
    assert!(!header_keys().is_empty());
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(FILE);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
    let missing = missing_keys(&text, &header_keys());
    assert!(missing.is_empty(), "{}", missing.join("\n"));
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
    let missing = missing_keys(&text, &header_keys());
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert!(missing[0].contains(FILE), "{}", missing[0]);
    assert!(missing[0].contains("`lookback`"), "{}", missing[0]);
}

#[test]
fn complete_document_reports_nothing() {
    let text = naming(&header_keys());
    assert!(missing_keys(&text, &header_keys()).is_empty());
}

#[test]
fn prefix_of_another_key_does_not_count() {
    let text = format!("{} `partition_by_x`", naming(&keys_except("partition_by")));
    let missing = missing_keys(&text, &header_keys());
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert!(missing[0].contains("`partition_by`"), "{}", missing[0]);
}

#[test]
fn key_in_prose_without_backticks_does_not_count() {
    let text = format!("{} statistics", naming(&keys_except("statistics")));
    let missing = missing_keys(&text, &header_keys());
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert!(missing[0].contains("`statistics`"), "{}", missing[0]);
}
