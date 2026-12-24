//! CLAUDE.md and docs/configuration.md must name every `-- pqflow:` header key in
//! backticks, so a new key can't ship undocumented, and links between the
//! documents must lead somewhere.

use pqflow::settings::header_keys;
use std::path::{Path, PathBuf};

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

/// The lines of a Markdown text outside its code blocks.
fn prose(text: &str) -> Vec<&str> {
    let mut in_code = false;
    text.lines()
        .filter(|line| {
            let fence = line.trim_start().starts_with("```");
            in_code ^= fence;
            !in_code && !fence
        })
        .collect()
}

/// The anchor GitHub gives a heading.
fn anchor(heading: &str) -> String {
    heading
        .to_lowercase()
        .chars()
        .filter(|c| c.is_alphanumeric() || matches!(c, ' ' | '-' | '_'))
        .map(|c| if c == ' ' { '-' } else { c })
        .collect()
}

fn has_anchor(text: &str, wanted: &str) -> bool {
    prose(text)
        .iter()
        .filter(|line| line.starts_with('#'))
        .any(|line| anchor(line.trim_start_matches('#').trim()) == wanted)
}

/// One message per relative link in `file` whose file or heading isn't there.
fn broken_links(file: &Path, text: &str) -> Vec<String> {
    let mut broken = Vec::new();
    for line in prose(text) {
        for link in line.split("](").skip(1) {
            let target = link.split(')').next().unwrap_or("");
            if target.contains("://") {
                continue;
            }
            let (path, heading) = target.split_once('#').unwrap_or((target, ""));
            let linked = match path {
                "" => file.to_path_buf(),
                path => file.with_file_name("").join(path),
            };
            let found = linked.exists()
                && (heading.is_empty()
                    || std::fs::read_to_string(&linked).is_ok_and(|t| has_anchor(&t, heading)));
            if !found {
                broken.push(format!("{}: {target}", file.display()));
            }
        }
    }
    broken
}

#[test]
fn links_between_documents_resolve() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = vec![root.join("README.md")];
    for dir in ["docs", "deploy", "examples/production"] {
        let entries = std::fs::read_dir(root.join(dir)).unwrap();
        let paths = entries.map(|e| e.unwrap().path());
        files.extend(paths.filter(|p: &PathBuf| p.extension().is_some_and(|e| e == "md")));
    }
    assert!(files.len() > 10, "{files:?}");
    let broken: Vec<String> = files
        .iter()
        .flat_map(|f| broken_links(f, &std::fs::read_to_string(f).unwrap()))
        .collect();
    assert!(broken.is_empty(), "{}", broken.join("\n"));
}

#[test]
fn a_link_to_a_missing_file_or_heading_is_reported() {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("README.md");
    let text = "[a](#quick-start) [b](#gone) [c](docs/none.md) [d](https://x.y/#z)\n";
    let broken = broken_links(&file, text);
    assert_eq!(broken.len(), 2, "{broken:?}");
}
