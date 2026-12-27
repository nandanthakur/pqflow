//! What was put in order in the structure of the code stays so, and what is written in two places
//! stays the same in both. A message names the issue that says where the code belongs.
//!
//! This uses the standard library alone: `scripts/docs-test.sh` compiles it with rustc.

use std::collections::BTreeSet;
use std::path::Path;

const ISSUES: &str = "https://github.com/nandanthakur/pqflow/issues";

/// The one file outside `connectors/` that imports it: it lists pqflow's own types.
const IMPORT_CONNECTORS: [&str; 1] = ["engine/load.rs"];

/// Lines of a file before its tests.
const LONGEST_FILE: usize = 750;

fn read(path: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

/// Every Rust file under `src/`, as its path from there and its text before its tests.
fn sources() -> Vec<(String, String)> {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut todo = vec![src.clone()];
    let mut files = Vec::new();
    while let Some(path) = todo.pop() {
        if path.is_dir() {
            todo.extend(std::fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
        } else if path.extension().is_some_and(|e| e == "rs") {
            let text = std::fs::read_to_string(&path).unwrap();
            let name = path.strip_prefix(&src).unwrap().to_str().unwrap();
            files.push((name.to_string(), before_tests(&text)));
        }
    }
    files.sort();
    assert!(files.len() > 50, "{}", files.len());
    files
}

fn before_tests(text: &str) -> String {
    text.lines()
        .take_while(|line| *line != "#[cfg(test)]")
        .map(|line| format!("{line}\n"))
        .collect()
}

/// The arguments of each `fn` in `text`, as they are written.
fn arguments(text: &str) -> Vec<&str> {
    let mut found = Vec::new();
    for item in text.split("fn ").skip(1) {
        let Some(open) = item.find('(') else { continue };
        let mut depth = 0;
        let end = item[open..].find(|c| {
            depth += match c {
                '(' => 1,
                ')' => -1,
                _ => 0,
            };
            depth == 0
        });
        found.extend(end.map(|end| &item[open + 1..open + end]));
    }
    found
}

fn takes_a_loose_project(arguments: &str) -> bool {
    let names: BTreeSet<&str> = arguments
        .split(',')
        .filter_map(|argument| argument.split_once(':'))
        .map(|(name, _)| name.trim())
        .collect();
    ["project", "cfg", "dag"].iter().all(|n| names.contains(n))
}

/// Compares what the code has with the list that says what it may have.
fn same_as_listed(found: &BTreeSet<String>, listed: &[&str], list: &str, issue: u32) {
    let listed: BTreeSet<String> = listed.iter().map(|name| name.to_string()).collect();
    let new: Vec<_> = found.difference(&listed).collect();
    assert!(
        new.is_empty(),
        "{new:?} would add to a known problem; {ISSUES}/{issue} says where it belongs"
    );
    let gone: Vec<_> = listed.difference(found).collect();
    assert!(gone.is_empty(), "solved: take {gone:?} out of {list}");
}

#[test]
fn no_function_takes_a_project_in_pieces() {
    let count = sources()
        .iter()
        .flat_map(|(_, text)| arguments(text))
        .filter(|arguments| takes_a_loose_project(arguments))
        .count();
    assert_eq!(
        count, 0,
        "take a `&Loaded`, or a `&Work` to open sources, in place of `project`, `cfg` and `dag`; \
         see {ISSUES}/221"
    );
}

#[test]
fn no_more_modules_import_the_connectors() {
    let importing = sources()
        .into_iter()
        .filter(|(name, _)| !name.starts_with("connectors") && name != "lib.rs")
        .filter(|(_, text)| {
            let mut code = text.lines().filter(|l| !l.trim_start().starts_with("//"));
            code.any(|line| line.contains("crate::connectors"))
        })
        .map(|(name, _)| name)
        .collect();
    same_as_listed(&importing, &IMPORT_CONNECTORS, "IMPORT_CONNECTORS", 220);
}

#[test]
fn files_stay_short_enough_to_review() {
    for (name, text) in sources() {
        let lines = text.lines().count();
        assert!(
            lines <= LONGEST_FILE,
            "src/{name} has {lines} lines before its tests, more than {LONGEST_FILE}; split it by \
             what it does, as {ISSUES}/222 did for the state"
        );
    }
}

/// A feature that isn't in the list is never compiled or tested by `dev/run`.
#[test]
fn the_docker_build_has_every_feature() {
    let manifest = read("Cargo.toml");
    let table = manifest.split("\n[features]\n").nth(1).unwrap();
    let table = table.split("\n[").next().unwrap();
    let declared: BTreeSet<&str> = table
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.split_once(" = "))
        .map(|(name, _)| name)
        // `database-…` are what several types share, and add nothing on their own.
        .filter(|name| *name != "default" && !name.starts_with("database-"))
        .collect();
    let compose = read("dev/compose.yml");
    let line = compose
        .lines()
        .find_map(|l| l.trim().strip_prefix("FEATURES: "));
    let built: BTreeSet<&str> = line.unwrap().split(',').collect();
    assert_eq!(built, declared, "FEATURES in dev/compose.yml, Cargo.toml");
}

/// The lines of a map such as `dev/affected.map`: a pattern and names.
fn map(file: &str) -> Vec<(String, Vec<String>)> {
    read(file)
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let mut words = line.split_whitespace().map(String::from);
            (words.next().unwrap(), words.collect())
        })
        .collect()
}

/// Whether `pattern` matches `path` as in bash, where `*` matches any characters.
fn matches(pattern: &str, path: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern == path,
        Some((start, rest)) => path.strip_prefix(start).is_some_and(|path| {
            (0..=path.len())
                .filter(|at| path.is_char_boundary(*at))
                .any(|at| matches(rest, &path[at..]))
        }),
    }
}

/// The files of the repository, without what isn't committed.
fn files() -> Vec<String> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut todo = vec![root.to_path_buf()];
    let mut files = Vec::new();
    while let Some(folder) = todo.pop() {
        for entry in std::fs::read_dir(&folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.strip_prefix(root).unwrap().to_str().unwrap();
            if [".git", "target", "data", ".claude/worktrees"].contains(&name) {
                continue;
            }
            if path.is_dir() {
                todo.push(path);
            } else {
                files.push(name.to_string());
            }
        }
    }
    files
}

/// A pattern that matches nothing was left behind when a file moved, and a test that doesn't exist
/// would look like a pass.
#[test]
fn a_change_is_tested_by_what_exists() {
    let files = files();
    let modules = read("tests/it/main.rs");
    let module = |name: &str| modules.lines().any(|line| line == format!("mod {name};"));
    let run = read("dev/run");
    let suites = |list: &str| {
        let line = run.lines().find_map(|l| l.strip_prefix(list)).unwrap();
        line.trim_matches('"').replace('$', "")
    };
    let names = [
        "everything tests check docs features google_sheets cached_rows storage databases odbc adbc cluster upgrade",
        &suites("readonly STORAGE="),
        &suites("readonly DATABASES="),
    ]
    .join(" ");
    let names: BTreeSet<&str> = names.split(' ').collect();
    let mut unmatched: BTreeSet<&String> = files.iter().collect();
    for (pattern, targets) in map("dev/affected.map") {
        assert!(!targets.is_empty(), "{pattern} has nothing to test");
        let before = unmatched.len();
        let mine: Vec<&String> = unmatched
            .iter()
            .filter(|file| matches(&pattern, file))
            .copied()
            .collect();
        unmatched.retain(|file| !matches(&pattern, file));
        assert!(
            unmatched.len() < before,
            "{pattern} in dev/affected.map matches no file that an earlier line doesn't"
        );
        for target in targets {
            match target.strip_suffix("::") {
                Some("@") => {
                    for file in &mine {
                        let name = file.rsplit('/').next().unwrap().trim_end_matches(".rs");
                        assert!(module(name), "{file}: no module {name} in tests/it/main.rs");
                    }
                }
                Some(name) => assert!(module(name), "{pattern}: no module {name} in tests/it"),
                None => assert!(
                    names.contains(target.as_str()),
                    "{pattern}: dev/run has no {target}"
                ),
            }
        }
    }
}

/// The words that `text` has in backticks.
fn code_words(text: &str) -> BTreeSet<&str> {
    text.split('`')
        .skip(1)
        .step_by(2)
        .flat_map(|code| code.split(|c: char| !c.is_alphanumeric() && c != '_'))
        .collect()
}

/// A module that is new or has moved belongs on the map of the code.
#[test]
fn the_architecture_page_names_every_module() {
    let page = read("docs/architecture.md");
    let named = code_words(&page);
    let missing: Vec<String> = sources()
        .into_iter()
        .map(|(file, _)| file)
        .filter(|file| {
            let name = file.rsplit('/').next().unwrap().trim_end_matches(".rs");
            !named.contains(name)
        })
        .collect();
    assert!(
        missing.is_empty(),
        "give each a line in docs/architecture.md: {missing:?}"
    );
}

/// The `….rs` that a document has in backticks.
fn named_files(text: &str) -> Vec<&str> {
    text.split('`')
        .skip(1)
        .step_by(2)
        .filter(|code| code.ends_with(".rs"))
        .filter(|code| {
            code.chars()
                .all(|c| c.is_alphanumeric() || "/_.".contains(c))
        })
        .collect()
}

/// The roadmap tells what was done, with the names of that time.
#[test]
fn documents_name_files_that_exist() {
    let files = files();
    let documents = files.iter().filter(|file| {
        let mine = file.starts_with("docs/") || file.starts_with("wiki/") || !file.contains('/');
        let past = file.starts_with("docs/superpowers/") || *file == "docs/roadmap.md";
        mine && !past && file.ends_with(".md")
    });
    let mut gone = Vec::new();
    for document in documents {
        let text = read(document);
        for name in named_files(&text) {
            let exists = |file: &String| *file == name || file.ends_with(&format!("/{name}"));
            if !files.iter().any(exists) {
                gone.push(format!("{document}: {name}"));
            }
        }
    }
    assert!(gone.is_empty(), "no such files: {gone:?}");
}

/// `scripts/docs-needed.sh` asks for a page of `dev/docs.map` when code changes.
#[test]
fn every_module_has_a_page() {
    let files = files();
    let map = map("dev/docs.map");
    for (pattern, pages) in &map {
        assert!(
            files.iter().any(|file| matches(pattern, file)),
            "{pattern} in dev/docs.map matches no file"
        );
        assert!(!pages.is_empty(), "{pattern} has no page");
        for page in pages {
            assert!(files.contains(page), "{pattern}: there is no {page}");
        }
    }
    let without: Vec<&String> = files
        .iter()
        .filter(|file| file.starts_with("src/"))
        .filter(|file| !map.iter().any(|(pattern, _)| matches(pattern, file)))
        .collect();
    assert!(without.is_empty(), "no page in dev/docs.map: {without:?}");
}

#[test]
fn patterns_match_as_in_bash() {
    assert!(matches("src/a*/b.rs", "src/a_x/y/b.rs"));
    assert!(matches("*.md", "docs/x.md"));
    assert!(matches("src/x*", "src/x"));
    assert!(!matches("src/a*/b.rs", "src/a/c.rs"));
    assert!(!matches("LICENSE", "LICENSE.txt"));
}

/// The value after `key` where it is first written in `file`, without quotes.
fn version(file: &str, key: &str) -> String {
    let text = read(file);
    let rest = text
        .split_once(key)
        .unwrap_or_else(|| panic!("{file} has no {key}"));
    let value = rest.1.split_whitespace().next().unwrap();
    value.trim_matches('"').to_string()
}

#[test]
fn tools_have_one_version_everywhere() {
    let ballista = version("dev/ballista.Dockerfile", "ARG BALLISTA_VERSION=");
    let minio = version("dev/Dockerfile", "ARG MINIO_RELEASE=");
    let rust = version("dev/Dockerfile", "ARG RUST_VERSION=");
    for (wanted, file, key) in [
        (
            &ballista,
            "docker-compose.yml",
            "datafusion-ballista-scheduler:",
        ),
        (
            &ballista,
            "docker-compose.yml",
            "datafusion-ballista-executor:",
        ),
        (&minio, "docker-compose.yml", "minio/minio:"),
        (&rust, "Dockerfile", "ARG RUST_VERSION="),
    ] {
        assert_eq!(
            &version(file, key),
            wanted,
            "{key} in {file}, dev/Dockerfile"
        );
    }
    // Which patch release a user builds with is up to them.
    let (minor, _) = rust
        .rsplit_once('.')
        .filter(|(minor, _)| minor.contains('.'))
        .unwrap_or_else(|| panic!("RUST_VERSION {rust} of dev/Dockerfile has no patch release"));
    assert_eq!(version("Cargo.toml", "rust-version = "), minor);
}

/// A check that `main` requires has to report on every pull request, or that one can never be merged: its
/// workflow starts for all of them, and its job runs whatever became of the others.
#[test]
fn required_checks_always_report() {
    for (file, check) in [
        ("tests.yml", "checks"),
        ("docs-checks.yml", "links"),
        ("image.yml", "image"),
        ("codeql-rust.yml", "codeql-rust"),
    ] {
        let workflow = read(&format!(".github/workflows/{file}"));
        let (_, trigger) = workflow
            .split_once("\n  pull_request:\n")
            .unwrap_or_else(|| panic!("{file} doesn't start for pull requests"));
        let filter = trigger
            .lines()
            .take_while(|line| line.starts_with("    "))
            .find(|line| line.trim_start().starts_with("paths"));
        assert_eq!(filter, None, "{file} leaves out pull requests");
        let (_, job) = workflow
            .split_once(&format!("\n  {check}:\n"))
            .unwrap_or_else(|| panic!("{file} has no job {check}"));
        let job: Vec<&str> = job
            .lines()
            .take_while(|line| line.is_empty() || line.starts_with("    "))
            .collect();
        let waits = job.iter().any(|line| line.starts_with("    needs:"));
        assert!(
            !waits || job.contains(&"    if: always()"),
            "{check} of {file} is skipped when another job fails"
        );
    }
}

/// A program is released with the compiler that the tests ran with.
#[test]
fn the_macos_program_is_built_with_the_tested_rust() {
    let workflow = read(".github/workflows/image.yml");
    assert!(
        workflow.contains("s/^ARG RUST_VERSION=//p' dev/Dockerfile"),
        "image.yml doesn't read RUST_VERSION of dev/Dockerfile"
    );
    let named: Vec<&str> = workflow
        .lines()
        .filter(|line| line.contains("rustup ") || line.contains("cargo "))
        .filter(|line| !line.contains("$rust"))
        .collect();
    assert!(named.is_empty(), "not with that version: {named:?}");
}

#[test]
fn a_function_that_takes_the_three_is_found() {
    let text = "async fn a(\n    project: &Path,\n    cfg: &Config,\n    dag: &Dag,\n) {}\n\
                fn b(cfg: &Config, dag: &Dag) {}\n\
                fn c(f: impl Fn(&str) -> bool, project: &Path, cfg: &Config, dag: &Dag) {}\n";
    let found: Vec<bool> = arguments(text)
        .into_iter()
        .map(takes_a_loose_project)
        .collect();
    assert_eq!(found, [true, false, true]);
}
