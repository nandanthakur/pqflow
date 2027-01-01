//! `run --sample`: a project is tried with the last days of its data, in an `output_dir` that has
//! nothing else, so that a sample is never taken for the whole.

use crate::common::TempProject;
use crate::http_server::Server;
use std::process::Command;

const CLICKS: &str = "id,day\n1,2026-01-01\n2,2026-03-01\n3,2026-03-02\n";
const STG: &str = "SELECT id, day FROM clicks";
const REPORT: &str = "SELECT day, count(*) AS clicks FROM stg_clicks GROUP BY day";

fn config(p: &TempProject, output_dir: &str, more: &str) {
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"{output_dir}\"\n[sources]\nclicks = \"data/clicks.csv\"\n{more}"),
    );
}

fn project(clicks: &str, models: &[(&str, &str)]) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("data/clicks.csv", clicks);
    config(&p, "out", "");
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    p
}

fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = String::from_utf8([o.stdout, o.stderr].concat()).unwrap();
    (o.status.success(), text)
}

fn succeeds(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(ok, "{args:?}: {text}");
    text
}

fn fails(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(!ok, "{args:?}: {text}");
    text
}

fn sample(p: &TempProject, last: &str) -> String {
    succeeds(p, &["run", "--sample", last])
}

/// The values of the column `v` of a query.
fn values(p: &TempProject, sql: &str) -> Vec<String> {
    let text = succeeds(p, &["query", sql]);
    let lines = text.lines().filter(|l| l.starts_with('|')).skip(1);
    lines
        .map(|l| l.trim_matches(['|', ' ']).to_string())
        .collect()
}

fn ids(p: &TempProject, model: &str) -> Vec<String> {
    values(p, &format!("SELECT id AS v FROM {model} ORDER BY id"))
}

/// Case H08 of pqflow-testbed.
#[test]
fn counts_only_the_last_days_before_the_newest_row() {
    let p = project(CLICKS, &[("stg_clicks", STG), ("report", REPORT)]);
    let text = sample(&p, "3 days");
    assert!(
        text.contains("sampling clicks: day > 2026-02-27\n"),
        "{text}"
    );
    let days = "SELECT concat(day, ' ', clicks) AS v FROM report ORDER BY v";
    assert_eq!(values(&p, days), ["2026-03-01 1", "2026-03-02 1"]);
    // Another length is another sample, whatever was there before.
    sample(&p, "1 day");
    assert_eq!(values(&p, days), ["2026-03-02 1"]);
    sample(&p, "90 days");
    assert_eq!(ids(&p, "stg_clicks"), ["1", "2", "3"]);
}

#[test]
fn hours_count_from_the_newest_time() {
    let clicks = "id,ts\n1,2026-03-02T09:59:59\n2,2026-03-02T10:00:01\n3,2026-03-02T12:00:00\n4,\n";
    let p = project(clicks, &[("stg", "SELECT id FROM clicks")]);
    sample(&p, "2h");
    assert_eq!(ids(&p, "stg"), ["2", "3"]);
}

/// A placeholder such as 9999-12-31 isn't the newest row.
#[test]
fn a_date_far_in_the_future_does_not_count() {
    let clicks = format!("{CLICKS}4,9999-12-31\n");
    let p = project(&clicks, &[("stg_clicks", STG)]);
    sample(&p, "3 days");
    assert_eq!(ids(&p, "stg_clicks"), ["2", "3"]);
}

#[test]
fn a_source_names_its_column_when_that_is_not_clear() {
    let clicks = "id,day,paid,note\n1,2026-01-01,2026-03-05,2026-03-01\n\
                  2,2026-03-02,2026-03-02,2026-01-01\n";
    let p = project(clicks, &[("stg", "SELECT id FROM clicks")]);
    let text = sample(&p, "3 days");
    assert!(
        text.contains("reading all of clicks: it has several columns of dates or times"),
        "{text}"
    );
    assert_eq!(ids(&p, "stg"), ["1", "2"]);
    let by = |column: &str, columns: &str| {
        let source = format!(
            "output_dir = \"out\"\n[sources]\nclicks = {{ path = \"data/clicks.csv\", \
             sample_by = \"{column}\"{columns} }}\n"
        );
        p.write("pqflow.toml", &source);
    };
    by("paid", "");
    sample(&p, "3 days");
    assert_eq!(ids(&p, "stg"), ["1"]);
    // A text is read as a time.
    by("note", ", columns = { note = \"text\" }");
    sample(&p, "3 days");
    assert_eq!(ids(&p, "stg"), ["1"]);
    by("nope", "");
    let text = fails(&p, &["run", "--sample", "3 days"]);
    assert!(
        text.contains("source 'clicks'") && text.contains("no column 'nope'"),
        "{text}"
    );
    by("id", "");
    let text = fails(&p, &["run", "--sample", "3 days"]);
    assert!(text.contains("it must hold dates or times"), "{text}");
}

#[test]
fn a_source_without_a_time_is_read_whole() {
    let p = project("id,name\n1,a\n2,b\n", &[("stg", "SELECT id FROM clicks")]);
    let text = sample(&p, "3 days");
    assert!(
        text.contains("reading all of clicks: it has no column of dates or times"),
        "{text}"
    );
    assert_eq!(ids(&p, "stg"), ["1", "2"]);
}

/// A list that the others are joined to is needed whole, also if it has a time.
#[test]
fn a_source_can_ask_to_be_read_whole() {
    let p = project(CLICKS, &[("stg_clicks", STG)]);
    let sources = |sample_by: &str| {
        let source = format!("{{ path = \"data/clicks.csv\", sample_by = {sample_by} }}");
        p.write(
            "pqflow.toml",
            &format!("output_dir = \"out\"\n[sources]\nclicks = {source}\n"),
        );
    };
    sources("false");
    let text = sample(&p, "3 days");
    assert!(
        text.contains("reading all of clicks: its sample_by is false"),
        "{text}"
    );
    assert_eq!(ids(&p, "stg_clicks"), ["1", "2", "3"]);
    for wrong in ["true", "\"\"", "3"] {
        sources(wrong);
        let text = fails(&p, &["run", "--sample", "3 days"]);
        assert!(text.contains("the name of a column, or false"), "{text}");
    }
}

/// The column of a source's `freshness` needs no second name, and its rows are asked for once.
#[test]
fn a_source_with_a_type_goes_by_its_freshness() {
    let server = Server::start();
    let rows = r#"[{"id":1,"made":"2026-03-09","at":"2026-01-01T10:00:00Z"},
                   {"id":2,"made":"2026-01-01","at":"2026-03-02T10:00:00Z"}]"#;
    server.send(200, "", rows);
    let p = project(CLICKS, &[("stg", "SELECT id FROM items")]);
    let source = format!(
        "output_dir = \"out\"\n[sources.items]\ntype = \"http_api\"\nurl = \"{}/items\"\n\
         columns = {{ id = \"bigint\", made = \"date\", at = \"timestamp\" }}\n\
         freshness = {{ column = \"at\", within = \"24h\" }}\n",
        server.origin()
    );
    p.write("pqflow.toml", &source);
    let text = sample(&p, "3 days");
    assert!(
        text.contains("sampling items: at > 2026-02-27T10:00:00"),
        "{text}"
    );
    assert_eq!(ids(&p, "stg"), ["2"]);
    assert_eq!(server.take().len(), 1);
}

/// Neither takes the place of the other.
#[test]
fn a_sample_and_whole_outputs_are_kept_apart() {
    let p = project(CLICKS, &[("stg_clicks", STG)]);
    succeeds(&p, &["run"]);
    for more in [&[][..], &["--dry-run"]] {
        let text = fails(&p, &[&["run", "--sample", "3 days"], more].concat());
        assert!(text.contains("has outputs that are no sample"), "{text}");
    }
    assert_eq!(ids(&p, "stg_clicks"), ["1", "2", "3"]);

    config(&p, "try", "");
    sample(&p, "3 days");
    for more in [&[][..], &["--dry-run"], &["--full"], &["--full-refresh"]] {
        let text = fails(&p, &[&["run"], more].concat());
        assert!(text.contains("has a sample of 3 days"), "{text}");
    }
    assert_eq!(ids(&p, "stg_clicks"), ["2", "3"]);

    config(&p, "other", "");
    let text = fails(&p, &["run", "--defer", "try"]);
    assert!(text.contains("has a sample of 3 days"), "{text}");
}

/// An incremental model starts again too, also one that keeps what its source has forgotten.
#[test]
fn nothing_is_left_of_an_earlier_sample() {
    let log = |more: &str| {
        format!("-- pqflow: materialized=incremental\n-- pqflow: updated_at=day\n{more}{STG}")
    };
    let p = project(
        CLICKS,
        &[
            ("log", &log("")),
            ("kept", &log("-- pqflow: full_refresh=false\n")),
        ],
    );
    sample(&p, "90 days");
    assert_eq!(ids(&p, "log"), ["1", "2", "3"]);
    sample(&p, "1 day");
    assert_eq!(ids(&p, "log"), ["3"]);
    assert_eq!(ids(&p, "kept"), ["3"]);
}

/// A run that is killed halfway has said before its first output that this is a sample.
#[tokio::test]
async fn the_folder_is_marked_before_anything_is_built() {
    use pqflow::internals::{load_project, remote_output::Stop, runner, Work};
    let p = project(CLICKS, &[("stg_clicks", STG)]);
    let loaded = load_project(p.path()).unwrap();
    let loaded = loaded.sampled("3 days").unwrap();
    let options = runner::RunOptions {
        stop: Some(Stop::AfterForget),
        reset_state: true,
        ..Default::default()
    };
    let stopped = runner::run_with(&Work::on(&loaded), &options).await;
    assert!(stopped.is_err());
    let text = fails(&p, &["run"]);
    assert!(text.contains("has a sample of 3 days"), "{text}");
    sample(&p, "3 days");
}

#[test]
fn a_sample_is_neither_published_nor_kept_as_a_snapshot() {
    let p = project(CLICKS, &[("stg_clicks", STG)]);
    let publish = "[models.stg_clicks]\nkeep_snapshots = 2\n\
                   publish = { type = \"file\", path = \"exports/clicks.csv\" }\n";
    config(&p, "out", publish);
    for _ in 0..2 {
        let text = sample(&p, "3 days");
        assert!(!text.contains("published"), "{text}");
        assert!(!text.contains("snapshot"), "{text}");
    }
    assert!(!p.path().join("exports/clicks.csv").exists());
}

#[test]
fn the_results_say_that_it_is_a_sample() {
    let p = project(CLICKS, &[("stg_clicks", STG)]);
    let results = p.path().join("results.json");
    let path = results.to_str().unwrap();
    let read = || -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(&results).unwrap()).unwrap()
    };
    let args = ["run", "--sample", "3 days", "--results", path];
    let events = succeeds(&p, &[&args[..], &["--events", "-"]].concat());
    assert_eq!(read()["sample"], "3 days");
    let sampled = events.lines().find(|l| l.contains("\"event\":\"sampled\""));
    let sampled: serde_json::Value = serde_json::from_str(sampled.unwrap()).unwrap();
    assert_eq!(sampled["source"], "clicks");
    assert_eq!(sampled["column"], "day");
    assert_eq!(sampled["after"], "2026-02-27");
    config(&p, "whole", "");
    succeeds(&p, &["run", "--results", path]);
    assert!(read().get("sample").is_none());
}

#[test]
fn a_wrong_length_or_another_folder_to_read_is_an_error() {
    let p = project(CLICKS, &[("stg_clicks", STG)]);
    let text = fails(&p, &["run", "--sample", "3 weeks"]);
    assert!(text.contains("such as \"24h\" or \"3 days\""), "{text}");
    let text = fails(&p, &["run", "--sample", "3 days", "--defer", "prod"]);
    assert!(text.contains("cannot be used with"), "{text}");
}
