//! Links between the documents must lead somewhere, also from and to the pages of the wiki, which
//! are in `wiki/`.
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

const REPOSITORY: &str = "https://github.com/nandanthakur/pqflow/";

/// The file here that a link leads to, or `None` for another site and pages such as the issues.
fn linked_file(file: &Path, path: &str) -> Option<PathBuf> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    if let Some(page) = path.strip_prefix(REPOSITORY) {
        let main = ["blob/main/", "tree/main/"];
        if let Some(path) = main.iter().find_map(|start| page.strip_prefix(start)) {
            return Some(root.join(path));
        }
        let page = page.strip_prefix("wiki/")?;
        return Some(root.join("wiki").join(format!("{page}.md")));
    }
    match path {
        path if path.contains("://") => None,
        "" => Some(file.to_path_buf()),
        path => Some(file.with_file_name("").join(path)),
    }
}

/// The targets of the links in a line. `[[A Page]]` and `[[text|A Page]]` are links in the wiki.
fn targets(line: &str) -> Vec<String> {
    let links = line.split("](").skip(1);
    let links = links.map(|link| link.split(')').next().unwrap_or("").to_string());
    let pages = line.split("[[").skip(1).filter_map(|link| {
        let link = link.split("]]").next()?;
        let page = link.rsplit('|').next()?.replace(' ', "-");
        Some(format!("{REPOSITORY}wiki/{page}"))
    });
    links.chain(pages).collect()
}

/// One message per link in `file` whose file or heading isn't there.
fn broken_links(file: &Path, text: &str) -> Vec<String> {
    let mut broken = Vec::new();
    for line in prose(text) {
        for target in targets(line) {
            let (path, heading) = target.split_once('#').unwrap_or((&target, ""));
            let Some(linked) = linked_file(file, path) else {
                continue;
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
    let mut files = ["README.md", "AGENTS.md", "CHANGELOG.md", "SECURITY.md"]
        .map(|name| root.join(name))
        .to_vec();
    for dir in [
        "docs",
        "wiki",
        "deploy",
        "deploy/terraform/aws",
        "examples/production",
    ] {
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

#[test]
fn a_link_from_or_to_the_wiki_is_checked() {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("wiki/Home.md");
    let good = format!("[[Tutorial]] [[words|Coming from dbt]] [a]({REPOSITORY}issues) ")
        + &format!("[b]({REPOSITORY}blob/main/docs/outputs.md#compaction)");
    assert!(broken_links(&file, &good).is_empty());
    let bad = format!("[[No Page]] [a]({REPOSITORY}blob/main/src/gone.rs) ")
        + &format!("[b]({REPOSITORY}wiki/Gone) [c]({REPOSITORY}blob/main/docs/outputs.md#gone)");
    let broken = broken_links(&file, &bad);
    assert_eq!(broken.len(), 4, "{broken:?}");
}
