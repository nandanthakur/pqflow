//! `publish` as a list: one model copied to several places, each of which succeeds or fails by
//! itself.

use crate::common::TempProject;
use std::process::Command;

const SOURCES: &str = "output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n";
const MERGE: &str = "materialized = \"incremental\"\nupdated_at = \"at\"\nunique_key = [\"id\"]\n";
const A: &str = "{ type = \"sqlite\", connection = \"a.db\", table = \"m\" }";
const B: &str = "{ type = \"sqlite\", connection = \"b.db\", table = \"m\" }";
const CSV: &str = "{ type = \"file\", path = \"sent/m.csv\" }";

fn config(settings: &str, publish: &str) -> String {
    format!("{SOURCES}[models.m]\n{settings}publish = {publish}\n")
}

fn project(config: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir(p.path().join("data")).unwrap();
    p.write("pqflow.toml", config);
    p.write(
        "data/t.csv",
        "id,n,at\n1,10,2026-01-01T00:00:00\n2,20,2026-01-02T00:00:00\n",
    );
    p.write("models/m.sql", "SELECT id, n, at FROM t");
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

fn fails(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(!ok, "{args:?}: {text}");
    text
}

fn rows(p: &TempProject, db: &str) -> String {
    let out = Command::new("sqlite3")
        .arg(p.path().join(db))
        .arg("SELECT id || '=' || n FROM m ORDER BY id")
        .output()
        .expect("sqlite3 must be installed");
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout)
        .unwrap()
        .trim()
        .replace('\n', " ")
}

/// The lines of `text` that say what was published.
fn published(text: &str) -> Vec<&str> {
    let lines = text.lines().filter(|l| l.starts_with('→'));
    lines
        .map(|l| l.split("  ").nth(1).unwrap().trim())
        .collect()
}

fn fix_sent(p: &TempProject) {
    std::fs::remove_file(p.path().join("sent")).unwrap();
}

#[test]
fn every_destination_gets_the_rows_once() {
    let p = project(&config("", &format!("[{A}, {CSV}]")));
    let text = ok(&p, &["run"]);
    assert_eq!(
        published(&text),
        ["published 2 rows to m", "published 2 rows to sent/m.csv"],
        "{text}"
    );
    assert_eq!(rows(&p, "a.db"), "1=10 2=20");
    let sent = std::fs::read_to_string(p.path().join("sent/m.csv")).unwrap();
    assert!(sent.starts_with("id,n,at\n1,10,"), "{sent}");
    assert!(published(&ok(&p, &["run"])).is_empty());
}

#[test]
fn only_the_one_that_failed_is_sent_again() {
    let p = project(&config("", &format!("[{CSV}, {A}]")));
    // Its folder can't be made.
    p.write("sent", "a file");
    let text = fails(&p, &["run", "--results", "results.json"]);
    assert_eq!(published(&text), ["published 2 rows to m"], "{text}");
    let results = std::fs::read_to_string(p.path().join("results.json"));
    let results = results.or_else(|_| std::fs::read_to_string("results.json"));
    assert!(results.unwrap().contains("sent/m.csv"));
    fix_sent(&p);
    let text = ok(&p, &["run"]);
    assert_eq!(published(&text), ["published 2 rows to sent/m.csv"]);
    assert!(text.contains("- m  up to date"), "{text}");
}

#[test]
fn both_errors_are_in_the_results() {
    let other = "{ type = \"file\", path = \"sent/m.parquet\" }";
    let p = project(&config("", &format!("[{CSV}, {other}]")));
    p.write("sent", "a file");
    let file = p.path().join("results.json");
    fails(&p, &["run", "--results", file.to_str().unwrap()]);
    let results = std::fs::read_to_string(file).unwrap();
    let results: serde_json::Value = serde_json::from_str(&results).unwrap();
    let error = results["models"][0]["error"].as_str().unwrap();
    assert!(
        error.contains("sent/m.csv") && error.contains("sent/m.parquet"),
        "{error}"
    );
}

#[test]
fn what_changed_is_counted_for_each() {
    let both = config(MERGE, &format!("[{A}, {B}]"));
    let p = project(&config(MERGE, A));
    ok(&p, &["run"]);
    p.write("pqflow.toml", &both);
    p.write(
        "data/t.csv",
        "id,n,at\n1,10,2026-01-01T00:00:00\n2,20,2026-01-02T00:00:00\n3,30,2026-01-03T00:00:00\n",
    );
    let text = ok(&p, &["run"]);
    let [a, b] = published(&text)[..] else {
        panic!("{text}");
    };
    // The merge reads the rows at the watermark again.
    assert_eq!(a, "updated 2 rows in m", "{text}");
    assert_eq!(b, "published 3 rows to m", "{text}");
    assert_eq!(rows(&p, "a.db"), rows(&p, "b.db"));
}

#[test]
fn a_new_entry_leaves_the_others_as_they_are() {
    let p = project(&config("", A));
    ok(&p, &["run"]);
    // In front of the one that the state knows.
    p.write("pqflow.toml", &config("", &format!("[{CSV}, {A}]")));
    let text = ok(&p, &["run"]);
    assert_eq!(published(&text), ["published 2 rows to sent/m.csv"]);
    assert!(text.contains("- m  up to date"), "{text}");
}

#[test]
fn clean_finds_what_a_removed_entry_has_left() {
    let other = A.replace("\"m\"", "\"old_m\"");
    let p = project(&config("", &format!("[{A}, {other}, {CSV}]")));
    ok(&p, &["run"]);
    p.write("pqflow.toml", &config("", A));
    assert!(published(&ok(&p, &["run"])).is_empty());
    let text = ok(&p, &["clean"]);
    assert!(
        text.contains("old_m") && text.contains("sent/m.csv"),
        "{text}"
    );
    let text = ok(&p, &["clean", "--yes", "--tables"]);
    assert!(text.contains("removed table old_m of m"), "{text}");
    assert_eq!(rows(&p, "a.db"), "1=10 2=20");
    assert!(ok(&p, &["clean"]).contains("nothing is left"));
    assert!(published(&ok(&p, &["run"])).is_empty());
}

#[test]
fn an_entry_that_is_back_is_not_cleaned() {
    let p = project(&config("", &format!("[{A}, {B}]")));
    ok(&p, &["run"]);
    p.write("pqflow.toml", &config("", A));
    ok(&p, &["run"]);
    p.write("pqflow.toml", &config("", &format!("[{A}, {B}]")));
    assert!(ok(&p, &["clean", "--yes", "--tables"]).contains("nothing is left"));
    assert_eq!(rows(&p, "b.db"), "1=10 2=20");
}

#[test]
fn a_deleted_model_has_left_all_of_its_tables() {
    let p = project(&config("", &format!("[{A}, {CSV}]")));
    ok(&p, &["run"]);
    p.write("models/n.sql", "SELECT 1 AS id");
    std::fs::remove_file(p.path().join("models/m.sql")).unwrap();
    let used = A.replace("\"m\"", "\"n\"");
    p.write("pqflow.toml", &config("", &used).replace(".m]", ".n]"));
    let text = ok(&p, &["clean", "--yes", "--tables"]);
    assert!(text.contains("removed table m of m"), "{text}");
    assert!(text.contains("sent/m.csv"), "{text}");
    assert!(ok(&p, &["clean"]).contains("nothing is left"));
}

#[test]
fn a_renamed_model_keeps_all_of_its_tables() {
    let list = config("", &format!("[{A}, {B}]"));
    let p = project(&list);
    ok(&p, &["run"]);
    let models = p.path().join("models");
    std::fs::rename(models.join("m.sql"), models.join("new_m.sql")).unwrap();
    p.write("pqflow.toml", &list.replace("[models.m]", "[models.new_m]"));
    ok(&p, &["rename", "m", "new_m"]);
    p.write("data/t.csv", "id,n,at\n4,40,2026-01-01T00:00:00\n");
    assert_eq!(published(&ok(&p, &["run"])).len(), 2);
    assert_eq!(rows(&p, "b.db"), "4=40");
}

#[test]
fn an_entry_can_name_a_connection() {
    let list = "[{ connection = \"bi\", table = \"m\" }, { connection = \"bi\", table = \"n\" }]";
    let connections = "[connections]\nbi = { type = \"sqlite\", connection = \"a.db\" }\n";
    let p = project(&format!("{}{connections}", config("", list)));
    assert_eq!(published(&ok(&p, &["run"])).len(), 2);
    let wrong = list.replacen("\"bi\", table = \"n\"", "\"no\", table = \"n\"", 1);
    p.write(
        "pqflow.toml",
        &format!("{}{connections}", config("", &wrong)),
    );
    let text = fails(&p, &["run"]);
    assert!(text.contains("model 'm': publish entry 2"), "{text}");
}

#[test]
fn says_what_is_wrong_with_a_list() {
    let together = |entry: &str| entry.replace(" }", ", together = \"bi\" }");
    let same_db = A.replace("\"m\"", "\"n\"");
    for (list, wanted) in [
        ("[]".to_string(), "the list is empty"),
        (format!("[{A}, {A}]"), "the list has the table m twice"),
        (format!("[{CSV}, {CSV}]"), "the list has sent/m.csv twice"),
        (format!("[{A}, {{ type = \"no\" }}]"), "entry 2 of the list"),
        (format!("[{A}, \"b.db\"]"), "entry 2 of the list"),
        (
            format!("[{}, {}]", together(A), together(&same_db)),
            "two entries of the list have together = \"bi\"",
        ),
    ] {
        let p = project(&config("", &list));
        let text = fails(&p, &["run"]);
        assert!(text.contains(wanted), "{list}: {text}");
    }
}

#[test]
fn together_is_of_one_entry() {
    let with = A.replace(" }", ", together = \"bi\" }");
    let n = with.replace("\"m\"", "\"n\"");
    let p = project(&format!(
        "{}[models.n]\npublish = {n}\n",
        config("", &format!("[{with}, {CSV}]"))
    ));
    p.write("models/n.sql", "SELECT id FROM t");
    p.write("sent", "a file");
    let text = fails(&p, &["run"]);
    assert_eq!(published(&text).len(), 2, "{text}");
    fix_sent(&p);
    let text = ok(&p, &["run"]);
    assert_eq!(published(&text), ["published 2 rows to sent/m.csv"]);
}

#[test]
fn the_catalog_has_every_destination() {
    let p = project(&config("", &format!("[{A}, {CSV}]")));
    ok(&p, &["run"]);
    let text = ok(&p, &["catalog"]);
    let catalog: serde_json::Value = serde_json::from_str(&text).unwrap();
    let settings = &catalog["models"][0]["settings"];
    assert_eq!(settings["publish"]["table"], "m");
    assert_eq!(settings["destinations"][1]["table"], "sent/m.csv");
    assert_eq!(settings["destinations"][1]["type"], "file");
}
