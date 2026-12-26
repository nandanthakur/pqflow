//! Links between the documents must lead somewhere.
//!
//! This uses the standard library alone: `.github/workflows/docs-checks.yml` compiles it with
//! rustc, so that a change to the documents doesn't build DataFusion.

use std::path::{Path, PathBuf};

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
    let mut files = vec![root.join("README.md"), root.join("AGENTS.md")];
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
