//! `keep_runs`: what the last runs did, as tables for queries and SQL tests.

use crate::common::TempProject;
use datafusion::arrow::util::pretty::pretty_format_batches;
use object_store::memory::InMemory;
use pqflow::event::Event;
use pqflow::internals::load_project;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::{Project, RunOptions, TestOptions};
use std::sync::{Arc, Mutex};

const ORDERS: &str = "id,amount\n1,10\n2,20\n";

fn project(config: &str) -> TempProject {
    project_in("out", config)
}

fn project_in(output_dir: &str, config: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{output_dir}\"\n{config}\n[sources]\norders = \"orders.csv\"\n\
             [tests.report]\nid = [\"unique\"]\n"
        ),
    );
    p.write("orders.csv", ORDERS);
    p.write(
        "models/report.sql",
        "SELECT id, CAST(amount AS INT) AS amount FROM orders",
    );
    p
}

fn load(p: &TempProject) -> Project {
    Project::load(p.path()).unwrap()
}

async fn run(p: &TempProject, test: bool) -> bool {
    let mut options = RunOptions::default();
    options.test = test;
    load(p).run(&options).await.is_ok()
}

async fn rows(p: &TempProject, sql: &str) -> String {
    let rows = load(p).query(sql).await.unwrap().collect().await.unwrap();
    pretty_format_batches(&rows).unwrap().to_string()
}

fn files(p: &TempProject) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(p.path().join("out/.runs")) else {
        return Vec::new();
    };
    let names = entries.map(|e| e.unwrap().file_name().into_string().unwrap());
    let mut names: Vec<String> = names.collect();
    names.sort();
    names
}

/// A run that builds, one that fails on a value, and the tests.
async fn three_commands(p: &TempProject) {
    assert!(run(p, true).await);
    p.write("orders.csv", "id,amount\n1,10\n2,anna@example.com\n");
    assert!(!run(p, false).await);
    assert!(load(p).test(&TestOptions::default()).await.is_ok());
}

async fn check_three_commands(p: &TempProject) {
    let found = rows(
        p,
        "SELECT command, success, error_kind, started_at <= now() AS past, elapsed_ms >= 0 AS took \
         FROM pqflow.runs ORDER BY run_id",
    )
    .await;
    let lines: Vec<&str> = found.lines().collect();
    assert!(lines[3].starts_with("| run     | true    |  "), "{found}");
    assert!(lines[4].starts_with("| run     | false   | "), "{found}");
    assert!(!lines[4].contains("|            |"), "{found}");
    assert!(lines[5].starts_with("| test    | true    |  "), "{found}");
    assert!(lines[3..6].iter().all(|l| l.ends_with("| true | true |")));

    let found = rows(
        p,
        "SELECT m.name, m.status, m.rows, m.error_kind IS NULL AS fine FROM pqflow.run_models m \
         JOIN pqflow.runs r ON r.run_id = m.run_id ORDER BY m.started_at",
    )
    .await;
    assert!(
        found.contains("| report | built  | 2    | true "),
        "{found}"
    );
    assert!(
        found.contains("| report | failed |      | false"),
        "{found}"
    );

    let found = rows(
        p,
        "SELECT kind, name, status, failing_rows, count(*) AS n FROM pqflow.run_tests GROUP BY ALL",
    )
    .await;
    assert!(
        found.contains("| column | report.id unique | passed | 0            | 2 |"),
        "{found}"
    );
}

#[tokio::test]
async fn each_run_and_test_is_kept_without_the_text_of_an_error() {
    let p = project("keep_runs = 10");
    three_commands(&p).await;
    check_three_commands(&p).await;
    let files = files(&p);
    assert_eq!(files.len(), 3, "{files:?}");
    for file in files {
        let text = std::fs::read_to_string(p.path().join("out/.runs").join(file)).unwrap();
        assert!(!text.contains("example.com"), "{text}");
    }
}

#[tokio::test]
async fn a_remote_output_dir_has_its_history_too() {
    use_store(Scheme::S3, "run-history", Arc::new(InMemory::new()));
    let p = project_in("s3://run-history/out", "keep_runs = 10");
    three_commands(&p).await;
    check_three_commands(&p).await;
    let p = project_in("s3://run-history/out", "keep_runs = 1");
    assert!(run(&p, false).await);
    let found = rows(&p, "SELECT count(*) AS n FROM pqflow.runs").await;
    assert!(found.contains("| 1 |"), "{found}");
}

#[tokio::test]
async fn only_the_newest_are_kept_and_none_unless_asked() {
    let p = project("");
    assert!(run(&p, false).await);
    assert!(files(&p).is_empty());
    let error = load(&p).query("SELECT * FROM pqflow.runs").await;
    let error = format!("{:#}", error.unwrap_err());
    assert!(error.contains("set keep_runs"), "{error}");

    let p = project("keep_runs = 2");
    assert!(run(&p, false).await);
    let first = files(&p);
    for _ in 0..2 {
        assert!(run(&p, false).await);
    }
    let left = files(&p);
    assert_eq!(left.len(), 2, "{left:?}");
    assert!(!left.contains(&first[0]));
    let error = load(&p).query("SELECT * FROM pqflow.models").await;
    let error = format!("{:#}", error.unwrap_err());
    assert!(error.contains("pqflow.run_models"), "{error}");
}

#[tokio::test]
async fn the_id_is_the_one_that_the_run_shows() {
    let p = project("keep_runs = 2");
    let shown = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&shown);
    let loader = Project::loader(p.path()).on_event(move |event| {
        if let Event::RunStarted { run_id, .. } = event {
            seen.lock().unwrap().push(format!("{run_id}.json"));
        }
    });
    let project = loader.load().unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    assert_eq!(files(&p), *shown.lock().unwrap());
}

#[tokio::test]
async fn a_history_that_cannot_be_written_is_a_warning() {
    let p = project("keep_runs = 2");
    std::fs::create_dir_all(p.path().join("out")).unwrap();
    p.write("out/.runs", "a file where the folder goes");
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&warnings);
    let loader = Project::loader(p.path()).on_event(move |event| {
        if let Event::Warning(text) = event {
            seen.lock().unwrap().push(text);
        }
    });
    let project = loader.load().unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    let warnings = warnings.lock().unwrap();
    assert!(
        warnings[0].starts_with("not added to the history of runs: "),
        "{warnings:?}"
    );
}

/// The example of docs/testing.md.
#[tokio::test]
async fn a_sql_test_compares_with_the_runs_before() {
    let p = project("keep_runs = 30");
    std::fs::create_dir_all(p.path().join("data_tests")).unwrap();
    p.write(
        "data_tests/report_is_not_half_empty.sql",
        "WITH before AS (\n  SELECT median(rows) AS usual FROM pqflow.run_models\n  \
         WHERE name = 'report' AND status = 'built'\n)\n\
         SELECT now.found, usual\nFROM (SELECT count(*) AS found FROM report) AS now, before\n\
         WHERE now.found < 0.5 * usual",
    );
    for id in [10, 11, 12] {
        p.write("orders.csv", &format!("{ORDERS}3,30\n4,40\n{id},5\n"));
        assert!(run(&p, true).await);
    }
    p.write("orders.csv", "id,amount\n1,10\n");
    assert!(!run(&p, true).await);
}

#[test]
fn keep_runs_is_a_whole_number() {
    for bad in ["-1", "\"many\"", "1.5"] {
        let p = project(&format!("keep_runs = {bad}"));
        let error = format!("{:#}", load_project(p.path()).unwrap_err());
        assert!(
            error.contains("keep_runs must be a whole number of 0 or more"),
            "{error}"
        );
    }
}
