//! What somebody meets in the first hour with a project of their own.

use crate::common::TempProject;
use std::process::Command;

/// Whether it exits 0, and what it prints.
fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = [o.stdout, o.stderr].concat();
    (o.status.success(), String::from_utf8(text).unwrap())
}

fn project(config: &str, models: &[(&str, &str)]) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("pqflow.toml", config);
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    p
}

/// As programs on Windows write it: lines, one array, and a folder in which only one file has it.
#[test]
fn a_json_file_can_start_with_a_byte_order_mark() {
    let config = |path: &str| {
        format!("output_dir = \"out\"\n[sources]\ns = {{ path = \"{path}\", format = \"json\" }}\n")
    };
    let count = [("m", "SELECT count(*) AS n, sum(id) AS ids FROM s")];
    for text in ["{\"id\":1}\n{\"id\":2}\n", "[{\"id\":1},{\"id\":2}]"] {
        let p = project(&config("data/s.json"), &count);
        p.write("data/s.json", &format!("\u{feff}{text}"));
        let (ok, text) = cli(&p, &["run"]);
        assert!(ok, "{text}");
        let (_, text) = cli(&p, &["query", "SELECT concat(n, ' ', ids) AS v FROM m"]);
        assert!(text.contains("| 2 3 "), "{text}");
    }
    let p = project(&config("data/s"), &count);
    std::fs::create_dir_all(p.path().join("data/s")).unwrap();
    p.write("data/s/a.json", "{\"id\":1}\n");
    p.write("data/s/b.json", "\u{feff}{\"id\":2}\n");
    let (ok, text) = cli(&p, &["run"]);
    assert!(ok, "{text}");
    let (_, text) = cli(&p, &["query", "SELECT concat(n, ' ', ids) AS v FROM m"]);
    assert!(text.contains("| 2 3 "), "{text}");
}

#[test]
fn a_project_can_have_no_sources() {
    let p = project("output_dir = \"out\"\n", &[("m", "SELECT 1 AS id")]);
    let (ok, text) = cli(&p, &["run"]);
    assert!(ok, "{text}");
}

#[test]
fn accepted_values_can_be_numbers_and_booleans() {
    let config = |values: &str| {
        format!(
            "output_dir = \"out\"\n[tests.m]\nid = [{{ accepted_values = [1, 2] }}]\n\
             is_new = [{{ accepted_values = [{values}] }}]\n"
        )
    };
    let model = "SELECT * FROM (VALUES (1, true), (2, true)) AS t(id, is_new)";
    let p = project(&config("true"), &[("m", model)]);
    let (ok, text) = cli(&p, &["run", "--test"]);
    assert!(ok, "{text}");
    p.write("pqflow.toml", &config("false"));
    let (ok, text) = cli(&p, &["test"]);
    assert!(!ok && text.contains("is_new"), "{text}");
    p.write("pqflow.toml", &config("1.5"));
    let (ok, text) = cli(&p, &["test"]);
    assert!(
        !ok && text.contains("1.5 is not a text, a whole number"),
        "{text}"
    );
}

/// Each model's first mistake, in the order of their names, and then what is about them all.
#[test]
fn the_mistakes_of_all_models_are_named_at_once() {
    let p = project(
        "output_dir = \"out\"\n[models.c]\nlookback = \"never\"\n[models.gone]\ntags = [\"x\"]\n",
        &[
            ("a", "SELEC 1 AS id"),
            ("b", "-- pqflow: materialized=tabel\nSELECT 1 AS id"),
            ("c", "SELECT id FROM a"),
            ("d", "SELECT 1 AS id"),
        ],
    );
    let (ok, text) = cli(&p, &["run"]);
    assert!(!ok, "{text}");
    let at = |part: &str| text.find(part).unwrap_or_else(|| panic!("{part}: {text}"));
    let places = [
        "parsing model 'a'",
        "model 'b'",
        "model 'c'",
        "[models.gone]",
    ]
    .map(at);
    assert!(places.is_sorted(), "{text}");
    assert!(!text.contains("model 'd'"), "{text}");
}

#[test]
fn the_mistakes_in_what_checks_a_project_are_named_at_once() {
    let p = project(
        "output_dir = \"out\"\n[metrics.x]\ntable = \"nope\"\nexpression = \"count(*)\"\n\
         [metrics.y]\nexpression = \"count(*)\"\n[unit_tests.u]\nmodel = \"none\"\n",
        &[("m", "SELECT 1 AS id")],
    );
    let (ok, text) = cli(&p, &["run"]);
    assert!(!ok, "{text}");
    for part in ["metric 'x'", "metric 'y' has no table", "unit test 'u'"] {
        assert!(text.contains(part), "{part}: {text}");
    }
}

/// A table that isn't there is found when the SQL is planned: a run stops at the first, and
/// `compile` names all.
#[test]
fn compile_names_every_table_that_is_not_there() {
    let p = project(
        "output_dir = \"out\"\n",
        &[("a", "SELECT * FROM nope"), ("b", "SELECT * FROM neither")],
    );
    let (ok, text) = cli(&p, &["compile"]);
    assert!(
        !ok && text.contains("nope") && text.contains("neither"),
        "{text}"
    );
}
