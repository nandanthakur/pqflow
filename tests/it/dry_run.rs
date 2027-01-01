//! `run --dry-run`: what a run would do with each model, and why. It writes nothing.

use crate::common::TempProject;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

const CONFIG: &str = "output_dir = \"out\"\n[sources]\norders = \"data/orders.csv\"\n\
                      events = { path = \"data/events\", format = \"csv\" }\n[vars]\nland = \"SE\"\n";

/// `report` reads the table `stg`; `daily` reads the incremental `log` through a view.
fn project() -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data/events")).unwrap();
    p.write("pqflow.toml", CONFIG);
    p.write("data/orders.csv", "id,land\n1,SE\n2,DK\n");
    p.write("data/events/1.csv", "id,ts\n1,10\n");
    p.write("models/stg.sql", "SELECT id, land FROM orders");
    p.write(
        "models/report.sql",
        "SELECT count(*) AS n FROM stg WHERE land = $land",
    );
    p.write(
        "models/log.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\nSELECT id, ts FROM events",
    );
    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT id FROM log",
    );
    p.write("models/daily.sql", "SELECT count(*) AS n FROM v");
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

fn run(p: &TempProject) {
    let (ok, text) = cli(p, &["run"]);
    assert!(ok, "{text}");
}

fn files(folder: &Path, found: &mut BTreeMap<PathBuf, Vec<u8>>) {
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        match path.is_dir() {
            true => files(&path, found),
            false => drop(found.insert(path.clone(), std::fs::read(&path).unwrap())),
        }
    }
}

/// The plan as `model: action, why`, after a look that nothing was written.
fn plan(p: &TempProject, args: &[&str]) -> Vec<String> {
    let (mut before, mut after) = (BTreeMap::new(), BTreeMap::new());
    files(p.path(), &mut before);
    let (ok, text) = cli(p, &[&["run", "--dry-run"], args].concat());
    files(p.path(), &mut after);
    assert!(ok, "{text}");
    assert!(before == after, "{args:?} wrote something");
    let lines = text.lines().filter(|line| !line.starts_with("dry run"));
    let words = |line: &str| line.split_whitespace().collect::<Vec<_>>().join(" ");
    lines.map(words).collect()
}

/// The line of one model.
fn of(p: &TempProject, model: &str) -> String {
    let lines = plan(p, &[]);
    let line = lines.iter().find(|l| l.split(' ').nth(1) == Some(model));
    line.unwrap_or_else(|| panic!("{model}: {lines:?}")).clone()
}

#[test]
fn says_what_a_run_would_build_and_why() {
    let p = project();
    assert_eq!(of(&p, "stg"), "build stg no build of it is recorded");
    assert!(!p.path().join("out").exists());
    run(&p);
    let mut lines = plan(&p, &[]);
    lines.sort();
    assert_eq!(
        lines,
        [
            "skip daily up to date",
            "skip log up to date",
            "skip report up to date",
            "skip stg up to date",
            "view v planned by every run"
        ]
    );

    p.write("models/stg.sql", "SELECT id, land FROM orders WHERE id > 0");
    assert_eq!(of(&p, "stg"), "build stg its SQL has changed");
    // Its rows could be the same.
    assert_eq!(of(&p, "report"), "maybe report reads 'stg', which is built");
    p.write("models/stg.sql", "SELECT id, land FROM orders -- all");
    assert_eq!(of(&p, "stg"), "skip stg up to date");
    p.write("data/orders.csv", "id,land\n1,SE\n2,DK\n3,SE\n");
    assert_eq!(of(&p, "report"), "build report reads 'stg', which is built");
    run(&p);

    p.write("data/events/2.csv", "id,ts\n2,20\n");
    assert_eq!(of(&p, "log"), "build log source 'events' has changed");
    // The run could find no new row.
    assert_eq!(of(&p, "daily"), "maybe daily reads 'log', which is built");
    run(&p);

    std::fs::remove_file(p.path().join("out/report.parquet")).unwrap();
    assert_eq!(of(&p, "report"), "build report its output is gone");
    run(&p);
}

#[test]
fn names_a_changed_setting_and_variable() {
    let p = project();
    run(&p);
    p.write(
        "pqflow.toml",
        &format!("{CONFIG}[models.stg]\nsort_by = [\"id\"]\npartition_by = [\"land\"]\n"),
    );
    assert_eq!(
        of(&p, "stg"),
        "build stg the setting 'partition_by' has changed; the setting 'sort_by' has changed"
    );
    p.write("pqflow.toml", &CONFIG.replace("SE", "DK"));
    assert_eq!(of(&p, "stg"), "skip stg up to date");
    assert_eq!(
        of(&p, "report"),
        "build report variable 'land' has a new value"
    );
}

#[test]
fn some_models_are_due_whatever_changed() {
    let p = project();
    p.write(
        "models/clock.sql",
        "SELECT id FROM orders WHERE now() > TIMESTAMP '2020-01-01'",
    );
    run(&p);
    assert_eq!(of(&p, "clock"), "build clock it asks for the time");
    let full = plan(&p, &["--full"]);
    assert!(full.contains(&"build stg --full".to_string()), "{full:?}");
    let refresh = plan(&p, &["--full-refresh"]);
    assert!(
        refresh.contains(&"build log --full-refresh".to_string()),
        "{refresh:?}"
    );
    assert!(
        refresh.contains(&"skip stg up to date".to_string()),
        "{refresh:?}"
    );
}

/// The state of an older pqflow has only one hash for the whole definition.
#[test]
fn a_state_without_the_parts_still_says_something() {
    let p = project();
    run(&p);
    let state = p.path().join("out/.pqflow-state.toml");
    let text = std::fs::read_to_string(&state).unwrap();
    let mut saved: toml::Table = text.parse().unwrap();
    for (_, model) in saved["models"].as_table_mut().unwrap() {
        assert!(model.as_table_mut().unwrap().remove("parts").is_some());
    }
    std::fs::write(&state, toml::to_string(&saved).unwrap()).unwrap();
    assert_eq!(of(&p, "stg"), "skip stg up to date");
    p.write(
        "pqflow.toml",
        &format!("{CONFIG}[models.stg]\nsort_by = [\"id\"]\n"),
    );
    assert_eq!(of(&p, "stg"), "build stg its definition has changed");
    // A run that skips a model learns them.
    p.write("pqflow.toml", CONFIG);
    run(&p);
    p.write(
        "pqflow.toml",
        &format!("{CONFIG}[models.stg]\nsort_by = [\"id\"]\n"),
    );
    assert_eq!(of(&p, "stg"), "build stg the setting 'sort_by' has changed");
}

#[test]
fn a_selection_says_when_it_reads_something_out_of_date() {
    let p = project();
    run(&p);
    p.write("data/orders.csv", "id,land\n3,SE\n");
    let lines = plan(&p, &["--select", "report"]);
    assert!(
        lines.contains(&"skip report up to date".to_string()),
        "{lines:?}"
    );
    let warning = "warning: 'stg', which 'report' reads, is not selected and out of date: \
                   source 'orders' has changed";
    assert!(lines.contains(&warning.to_string()), "{lines:?}");
}

#[test]
fn a_run_has_the_same_reasons_in_its_results_and_events() {
    let p = project();
    run(&p);
    p.write("models/stg.sql", "SELECT id, land FROM orders WHERE id > 1");
    let (results, events) = (p.path().join("r.json"), p.path().join("e.json"));
    let (results, events) = (results.to_str().unwrap(), events.to_str().unwrap());
    let (ok, text) = cli(&p, &["run", "--results", results, "--events", events]);
    assert!(ok, "{text}");
    let saved: Value = serde_json::from_str(&std::fs::read_to_string(results).unwrap()).unwrap();
    let why = |name: &str| {
        let mut models = saved["models"].as_array().unwrap().iter();
        models.find(|m| m["name"] == name).unwrap()["why"].to_string()
    };
    assert_eq!(why("stg"), "[\"its SQL has changed\"]");
    assert_eq!(why("report"), "[\"reads 'stg', which is built\"]");
    assert_eq!(why("log"), "[]");
    let lines = std::fs::read_to_string(events).unwrap();
    let decided =
        r#""event":"decided","model":"stg","action":"build","why":["its SQL has changed"]"#;
    assert!(lines.contains(decided), "{lines}");
}

#[test]
fn stops_where_a_run_would_before_it_starts() {
    let p = project();
    let (ok, text) = cli(&p, &["run", "--dry-run", "--select", "report"]);
    assert!(!ok && text.contains("has not been built"), "{text}");
    for other in ["--watch", "--explain", "--analyze"] {
        let (ok, text) = cli(&p, &["run", "--dry-run", other]);
        assert!(!ok && text.contains("cannot be used with"), "{text}");
    }
}

#[test]
fn leaves_standard_output_to_the_events() {
    let p = project();
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(["run", "--dry-run", "--events", "-"])
        .output()
        .unwrap();
    let lines = String::from_utf8(out.stdout).unwrap();
    let events = lines
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    let events: Vec<String> = events.map(|e| e["event"].to_string()).collect();
    let mut expected = vec!["\"decided\""; 5];
    expected.push("\"finished\"");
    assert_eq!(events, expected);
    let plan = String::from_utf8(out.stderr).unwrap();
    assert!(plan.contains("build  stg"), "{plan}");
}
