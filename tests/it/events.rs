//! `--events`: a line of JSON for each thing that happens. The form of each line is tested in
//! `src/events/json.rs`.

use crate::common::TempProject;
use serde_json::Value;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

fn project(models: &[(&str, &str)], toml: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n{toml}"),
    );
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    p
}

fn command(p: &TempProject, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
    command.arg("-p").arg(p.path()).args(args);
    command
}

/// The output of the command with `--events` to a file, and what is in the file.
fn listened(p: &TempProject, args: &[&str]) -> (Output, Vec<Value>) {
    let file = events_file(p);
    let mut command = command(p, args);
    let out = command.arg("--events").arg(&file).output().unwrap();
    (out, lines(&std::fs::read_to_string(file).unwrap()))
}

fn events_file(p: &TempProject) -> PathBuf {
    p.path().join("events.jsonl")
}

fn lines(text: &str) -> Vec<Value> {
    let lines = text.lines().map(|l| serde_json::from_str(l).unwrap());
    lines.collect()
}

fn names(events: &[Value]) -> Vec<&str> {
    events
        .iter()
        .map(|e| e["event"].as_str().unwrap())
        .collect()
}

#[test]
fn a_run_writes_what_it_does_and_prints_what_it_always_did() {
    let p = project(&[("a", "SELECT 1 AS c"), ("b", "SELECT c FROM a")], "");
    let (out, events) = listened(&p, &["run"]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        names(&events),
        [
            "run_started",
            "decided",
            "decided",
            "building",
            "built",
            "building",
            "built",
            "run_finished",
            "finished"
        ]
    );
    assert_eq!(events[0]["models"], serde_json::json!(["a", "b"]));
    assert_eq!(
        (&events[3]["model"], &events[5]["model"]),
        (&"a".into(), &"b".into())
    );
    assert!(events.iter().all(|e| e["v"] == 1));
    let printed = String::from_utf8(out.stdout).unwrap();
    let starts = printed.lines().map(|l| l.split(' ').next().unwrap());
    assert_eq!(
        starts.collect::<Vec<_>>(),
        ["run", "✓", "✓", "done:"],
        "{printed}"
    );

    // The file is that of the last command.
    let (_, events) = listened(&p, &["run"]);
    assert_eq!(
        names(&events),
        [
            "run_started",
            "decided",
            "decided",
            "skipped",
            "skipped",
            "run_finished",
            "finished"
        ]
    );
}

#[test]
fn a_model_that_fails_is_an_event_with_its_kind() {
    let p = project(&[("a", "SELECT 1 AS c"), ("b", "SELECT nope FROM a")], "");
    let (out, events) = listened(&p, &["run"]);
    assert!(!out.status.success());
    assert_eq!(
        names(&events),
        [
            "run_started",
            "decided",
            "decided",
            "building",
            "built",
            "building",
            "model_failed",
            "finished"
        ]
    );
    let (failed, finished) = (&events[6], &events[7]);
    assert_eq!(
        (&failed["model"], &failed["error_kind"]),
        (&"b".into(), &"sql".into())
    );
    assert!(failed["error"].as_str().unwrap().contains("nope"));
    assert_eq!(finished["success"], false);
    assert_eq!(finished["error"], failed["error"]);
    assert_eq!(finished["error_kind"], "sql");
}

#[test]
fn a_failed_publish_is_an_event_after_the_model_was_built() {
    let publish = "[models.a]\npublish = { type = \"file\", path = \"blocked/a.csv\" }\n";
    let p = project(&[("a", "SELECT 1 AS c")], publish);
    p.write("blocked", "a file where the folder would be");
    let (_, events) = listened(&p, &["run"]);
    assert_eq!(
        names(&events),
        [
            "run_started",
            "decided",
            "building",
            "built",
            "model_failed",
            "run_finished",
            "finished"
        ]
    );
    assert_eq!(events[4]["error_kind"], "publish");
}

#[test]
fn a_project_that_does_not_load_still_ends_the_file() {
    let p = project(&[("a", "SELECT 1 AS c")], "");
    p.write("pqflow.toml", "output_dir = [");
    for command in ["run", "test", "compact"] {
        let (out, events) = listened(&p, &[command]);
        assert!(!out.status.success());
        assert_eq!(names(&events), ["finished"], "{command}");
        assert_eq!(events[0]["error_kind"], "invalid_project");
    }
}

#[test]
fn test_and_compact_write_events_too() {
    let p = project(&[("a", "SELECT 1 AS c")], "[tests.a]\nc = [\"unique\"]\n");
    listened(&p, &["run"]);
    let (_, events) = listened(&p, &["test"]);
    assert_eq!(names(&events), ["tested", "tests_finished", "finished"]);
    assert_eq!(events[0]["status"], "passed");
    let (_, events) = listened(&p, &["compact"]);
    assert_eq!(names(&events).last(), Some(&"finished"));
}

#[test]
fn a_dash_writes_the_events_to_standard_output_alone() {
    let p = project(&[("a", "SELECT 1 AS c")], "");
    let out = command(&p, &["run", "--events", "-"]).output().unwrap();
    let events = lines(&String::from_utf8(out.stdout).unwrap());
    assert_eq!(names(&events).last(), Some(&"finished"));
    let people = String::from_utf8(out.stderr).unwrap();
    assert!(people.contains("done: 1 model"), "{people}");
}

#[test]
fn a_file_that_can_not_be_made_stops_the_command_before_it_starts() {
    let p = project(&[("a", "SELECT 1 AS c")], "");
    let file = p.path().join("no/such/folder.jsonl");
    let out = command(&p, &["run", "--events"])
        .arg(file)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(!p.path().join("out").exists());
}

/// A model that takes longer than any test waits. It is there while the run goes on, and what
/// was written stays when the run is killed.
#[test]
fn a_killed_run_leaves_the_lines_up_to_then() {
    let endless =
        "SELECT count(*) AS n FROM range(1, 1000000) AS a(x), range(1, 100000000) AS b(y) \
                   WHERE (a.x * b.y) % 7 = 3";
    let p = project(&[("a", "SELECT 1 AS c"), ("b", endless)], "");
    let file = events_file(&p);
    let mut command = command(&p, &["run", "-j", "1", "--events"]);
    let quiet = command.stdout(Stdio::null()).stderr(Stdio::null());
    let mut run = quiet.arg(&file).spawn().unwrap();
    let started = Instant::now();
    let is_building = || {
        let text = std::fs::read_to_string(&file).unwrap_or_default();
        text.contains(r#""event":"building","model":"b""#)
    };
    while !is_building() && started.elapsed() < Duration::from_secs(60) {
        std::thread::sleep(Duration::from_millis(20));
    }
    let ended = run.try_wait().unwrap();
    run.kill().unwrap();
    run.wait().unwrap();
    assert!(ended.is_none(), "the run ended by itself: {ended:?}");
    let events = lines(&std::fs::read_to_string(&file).unwrap());
    assert!(!names(&events).contains(&"finished"));
    assert_eq!(names(&events).last(), Some(&"building"));
}
