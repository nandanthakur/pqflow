//! `pqflow clean`: what a model that was deleted has left is listed, and removed when asked to.
//! Dropping its table is in `publish_databases.rs`.

use crate::common::TempProject;
use std::process::Command;

const CONFIG: &str = "output_dir = \"out\"\n[sources]\npeople = \"data/people.csv\"\n";
const CITIES: &str = "SELECT city FROM people";

fn project(config: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir(p.path().join("data")).unwrap();
    p.write("pqflow.toml", config);
    p.write("data/people.csv", "id,city\n1,Berlin\n");
    p.write("models/report.sql", CITIES);
    p.write("models/old_report.sql", CITIES);
    p
}

fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = [out.stdout, out.stderr].concat();
    (out.status.success(), String::from_utf8(text).unwrap())
}

fn ok(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(ok, "{args:?}: {text}");
    text
}

fn remove_model(p: &TempProject, name: &str) {
    std::fs::remove_file(p.path().join(format!("models/{name}.sql"))).unwrap();
}

/// Everything in `out`, but the lock and the state.
fn files(p: &TempProject) -> Vec<String> {
    let out = p.path().join("out");
    let (mut found, mut todo) = (Vec::new(), vec![out.clone()]);
    while let Some(dir) = todo.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                todo.push(path);
                continue;
            }
            let path = path.strip_prefix(&out).unwrap().display().to_string();
            if !path.starts_with(".pqflow") {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

#[test]
fn removes_all_files_of_a_deleted_model_and_no_others() {
    let p = project(&format!(
        "keep_snapshots = 1\n{CONFIG}[tests.old_report]\n\
         city = [{{ check = \"not_null\", severity = \"quarantine\" }}]\n"
    ));
    ok(&p, &["run"]);
    p.write("data/people.csv", "id,city\n1,Hamburg\n2,\n");
    ok(&p, &["run"]);
    p.write("pqflow.toml", &format!("keep_snapshots = 1\n{CONFIG}"));
    remove_model(&p, "old_report");
    p.write("out/stray.parquet", "of somebody else");
    p.write("out/notes.txt", "no output");
    let before = files(&p);

    // Also right after the model went, without a run in between.
    let text = ok(&p, &["clean"]);
    for left in [
        "old_report.parquet",
        ".snapshots/old_report/",
        ".quarantine/old_report.parquet",
        "pqflow clean --yes",
    ] {
        assert!(text.contains(left), "{text}");
    }
    let stray = text.lines().find(|l| l.contains("stray.parquet")).unwrap();
    assert!(stray.contains("doesn't know it"), "{text}");
    assert!(!text.contains("notes.txt"), "{text}");
    assert_eq!(files(&p), before, "nothing is removed");
    let (succeeded, _) = cli(&p, &["clean", "--tables"]);
    assert!(!succeeded, "--tables needs --yes");

    ok(&p, &["run"]);
    let text = ok(&p, &["clean", "--yes"]);
    assert!(
        text.contains("removed file old_report.parquet of old_report"),
        "{text}"
    );
    let left: Vec<String> = before
        .into_iter()
        .filter(|path| !path.contains("old_report"))
        .collect();
    assert_eq!(files(&p), left);
    assert!(left.contains(&"stray.parquet".to_string()));
    let text = ok(&p, &["run"]);
    assert!(text.contains("- report  up to date"), "{text}");
    std::fs::remove_file(p.path().join("out/stray.parquet")).unwrap();
    assert_eq!(
        ok(&p, &["clean"]).trim(),
        "nothing is left of models that are gone"
    );
}

#[test]
fn a_file_that_was_published_is_only_named() {
    let publish = "[models.old_report]\npublish = { type = \"file\", path = \"sent/old.csv\" }\n";
    let p = project(&format!("{CONFIG}{publish}"));
    ok(&p, &["run"]);
    p.write("pqflow.toml", CONFIG);
    remove_model(&p, "old_report");
    for args in [&["clean"][..], &["clean", "--yes", "--tables"]] {
        let text = ok(&p, args);
        let line = text.lines().find(|l| l.contains("sent/old.csv")).unwrap();
        assert!(line.contains("delete it yourself"), "{text}");
    }
    assert!(p.path().join("sent/old.csv").exists());
    // It was named a last time.
    let text = ok(&p, &["clean"]);
    assert_eq!(text.trim(), "nothing is left of models that are gone");
}

#[test]
fn a_model_that_is_back_is_not_cleaned() {
    let p = project(CONFIG);
    ok(&p, &["run"]);
    remove_model(&p, "old_report");
    ok(&p, &["run"]);
    p.write("models/old_report.sql", CITIES);
    let text = ok(&p, &["clean", "--yes"]);
    assert!(text.contains("nothing is left"), "{text}");
    assert!(files(&p).contains(&"old_report.parquet".to_string()));
}

#[test]
fn waits_for_a_rename_that_was_killed() {
    let p = project(CONFIG);
    ok(&p, &["run"]);
    let state = p.path().join("out/.pqflow-state.toml");
    let text = std::fs::read_to_string(&state).unwrap();
    let text = format!("{text}\n[renaming]\nfrom = \"a\"\nto = \"b\"\n");
    std::fs::write(&state, text).unwrap();
    for args in [&["clean"][..], &["clean", "--yes"]] {
        let (succeeded, text) = cli(&p, args);
        assert!(!succeeded && text.contains("`pqflow rename a b`"), "{text}");
    }
}
