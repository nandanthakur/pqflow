use crate::common::{write_events, TempProject};
use serde_json::Value;
use std::path::Path;
use std::process::Command;

struct Out {
    code: i32,
    stdout: String,
    stderr: String,
}

fn pqflow(project: &TempProject, args: &[&str]) -> Out {
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .args(args)
        .output()
        .unwrap();
    Out {
        code: out.status.code().unwrap(),
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    }
}

fn results_path(project: &TempProject) -> String {
    project
        .path()
        .join("results.json")
        .to_str()
        .unwrap()
        .to_string()
}

fn read(path: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn model<'a>(doc: &'a Value, name: &str) -> &'a Value {
    doc["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == name)
        .unwrap()
}

fn project(models: &[(&str, &str)], toml: &str) -> TempProject {
    let p = TempProject::new();
    p.write("pqflow.toml", &format!("output_dir = \"out\"\n{toml}"));
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    p
}

/// The first line of a failure, which stderr prints inside `Error: ...`.
fn headline(error: &Value) -> &str {
    error.as_str().unwrap().split(": ").next().unwrap()
}

fn parquet_rows(path: &Path) -> u64 {
    let file = std::fs::File::open(path).unwrap();
    let builder =
        datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap();
    u64::try_from(builder.metadata().file_metadata().num_rows()).unwrap()
}

#[test]
fn successful_run_writes_built_models() {
    let p = project(
        &[
            ("a", "SELECT * FROM (VALUES (1), (2), (3)) AS t(c)"),
            ("b", "SELECT c FROM a WHERE c > 1"),
            ("v", "-- pqflow: materialized=view\nSELECT c FROM b"),
        ],
        "[sources]\n",
    );
    let path = results_path(&p);
    let out = pqflow(&p, &["run", "--results", &path]);
    assert_eq!(out.code, 0, "{}", out.stderr);
    let doc = read(&path);
    assert_eq!(doc["version"], 1);
    assert_eq!(doc["command"], "run");
    let at = doc["started_at"].as_str().unwrap();
    assert_eq!(at.len(), 20, "{at}");
    assert!(at.ends_with('Z') && at.as_bytes()[10] == b'T', "{at}");
    assert!(doc["elapsed_ms"].is_u64());
    assert_eq!(doc["success"], true);
    assert!(doc["error"].is_null());
    assert_eq!(doc.get("error_kind"), Some(&Value::Null));
    assert!(doc.get("tests").is_none());
    let names: Vec<_> = doc["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["a", "b", "v"]);
    for name in ["a", "b"] {
        let m = model(&doc, name);
        assert_eq!(m["status"], "built");
        let file = p.path().join(format!("out/{name}.parquet"));
        assert_eq!(m["rows"], parquet_rows(&file));
        assert_eq!(m["bytes"], std::fs::metadata(&file).unwrap().len());
        assert!(m["elapsed_ms"].is_u64());
        assert!(m["error"].is_null());
        assert_eq!(m.get("warning"), Some(&Value::Null));
    }
    let v = model(&doc, "v");
    assert_eq!(v["status"], "built");
    assert!(v["rows"].is_null() && v["bytes"].is_null());
}

#[test]
fn second_run_reports_skipped_models() {
    let p = project(
        &[("a", "SELECT 1 AS c"), ("b", "SELECT c FROM a")],
        "[sources]\n",
    );
    let path = results_path(&p);
    assert_eq!(pqflow(&p, &["run"]).code, 0);
    assert_eq!(pqflow(&p, &["run", "--results", &path]).code, 0);
    let doc = read(&path);
    for name in ["a", "b"] {
        let m = model(&doc, name);
        assert_eq!(m["status"], "skipped");
        for key in ["rows", "bytes", "elapsed_ms", "error", "warning"] {
            assert!(m[key].is_null(), "{name}.{key}");
        }
    }
}

#[test]
fn failed_model_marks_dependents_not_run() {
    let p = project(
        &[
            ("a", "SELECT 1 AS c"),
            ("bad", "SELECT * FROM a, nowhere"),
            ("after", "SELECT * FROM bad"),
        ],
        "[sources]\n",
    );
    let path = results_path(&p);
    let out = pqflow(&p, &["run", "--results", &path]);
    assert_eq!(out.code, 1);
    let doc = read(&path);
    assert_eq!(doc["success"], false);
    assert_eq!(model(&doc, "a")["status"], "built");
    let bad = model(&doc, "bad");
    assert_eq!(bad["status"], "failed");
    assert!(bad["rows"].is_null() && bad["bytes"].is_null());
    assert!(
        out.stderr.contains(headline(&bad["error"])),
        "{}",
        out.stderr
    );
    assert!(bad["error"].as_str().unwrap().contains("nowhere"));
    assert_eq!(doc["error"], bad["error"]);
    assert_eq!(doc["error_kind"], "sql");
    assert_eq!(bad["error_kind"], "sql");
    let after = model(&doc, "after");
    assert_eq!(after["status"], "not_run");
    for key in ["rows", "bytes", "elapsed_ms", "error", "error_kind"] {
        assert!(after[key].is_null(), "after.{key}");
    }
}

#[test]
fn two_failures_in_one_stage_are_both_recorded() {
    let p = project(
        &[
            ("x", "SELECT * FROM nowhere_x"),
            ("y", "SELECT * FROM nowhere_y"),
        ],
        "[sources]\n",
    );
    let path = results_path(&p);
    let out = pqflow(&p, &["run", "-j", "2", "--results", &path]);
    assert_ne!(out.code, 0);
    let doc = read(&path);
    let (x, y) = (model(&doc, "x"), model(&doc, "y"));
    assert_eq!(x["status"], "failed");
    assert_eq!(y["status"], "failed");
    assert!(doc["error"] == x["error"] || doc["error"] == y["error"]);
    assert!(
        out.stderr.contains(headline(&doc["error"])),
        "{}",
        out.stderr
    );
}

#[tokio::test]
async fn early_failure_writes_file() {
    let p = project(
        &[("m", "SELECT * FROM events"), ("n", "SELECT * FROM m")],
        "",
    );
    p.write(
        "pqflow.toml",
        "output_dir = \"data\"\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    write_events(&p, &[(1, 1, "SE")]).await;
    let path = results_path(&p);
    let out = pqflow(&p, &["run", "--results", &path]);
    assert_ne!(out.code, 0);
    assert!(out.stderr.contains("overlaps"), "{}", out.stderr);
    let doc = read(&path);
    assert_eq!(doc["success"], false);
    assert!(doc["error"].as_str().unwrap().contains("overlaps"));
    assert_eq!(doc["error_kind"], "invalid_project");
    let models = doc["models"].as_array().unwrap();
    assert_eq!(models.len(), 2);
    assert!(models.iter().all(|m| m["status"] == "not_run"));
}

#[test]
fn config_error_writes_no_file() {
    let p = project(&[("a", "SELECT 1 AS c")], "");
    p.write("pqflow.toml", "output_dir = [");
    let path = results_path(&p);
    for cmd in ["run", "test"] {
        let out = pqflow(&p, &[cmd, "--results", &path]);
        assert_ne!(out.code, 0);
        assert!(!out.stderr.is_empty());
        assert!(!Path::new(&path).exists());
    }
}

#[test]
fn bad_selection_writes_empty_models() {
    let p = project(&[("a", "SELECT 1 AS c")], "[sources]\n");
    let path = results_path(&p);
    let out = pqflow(&p, &["run", "--select", "nope", "--results", &path]);
    assert_ne!(out.code, 0);
    let doc = read(&path);
    assert_eq!(doc["models"].as_array().unwrap().len(), 0);
    assert_eq!(doc["success"], false);
    assert!(doc["error"].as_str().unwrap().contains("nope"));
}

/// A project with a unit test that fails, a freshness source `events`
/// (written unless `missing`) and a `not_null` check that finds two rows.
async fn failing_test_project(missing: bool) -> TempProject {
    let p = project(
        &[("m", "SELECT * FROM (VALUES (1), (NULL), (NULL)) AS t(c)")],
        "[sources]\nevents = { path = \"data/events.parquet\", freshness = \"24h\" }\n\
         [tests.m]\nc = [\"not_null\"]\n\
         [unit_tests.u]\nmodel = \"m\"\nexpect = [{ c = 5 }]\n",
    );
    write_events(&p, &[(1, 1, "SE")]).await;
    let built = pqflow(&p, &["run"]);
    assert_eq!(built.code, 0, "{}", built.stderr);
    if missing {
        std::fs::remove_file(p.path().join("data/events.parquet")).unwrap();
    }
    p
}

#[tokio::test]
async fn test_results_order_and_fields() {
    let p = failing_test_project(false).await;
    let path = results_path(&p);
    let out = pqflow(&p, &["test", "--results", &path]);
    assert_ne!(out.code, 0);
    let doc = read(&path);
    assert_eq!(doc["command"], "test");
    assert!(doc.get("models").is_none());
    let tests = doc["tests"].as_array().unwrap();
    let kinds: Vec<_> = tests.iter().map(|t| t["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, ["unit", "freshness", "column"], "{}", out.stderr);
    let (unit, fresh, col) = (&tests[0], &tests[1], &tests[2]);
    assert_eq!(unit["name"], "u");
    assert_eq!(unit["status"], "failed");
    assert!(unit["failing_rows"].is_null());
    let detail = unit["error"].as_str().unwrap();
    assert!(!detail.is_empty());
    for line in detail.lines() {
        assert!(out.stdout.contains(line), "{line}\n{}", out.stdout);
    }
    assert_eq!(fresh["name"], "events");
    assert_eq!(fresh["status"], "passed");
    assert!(fresh["error"].is_null());
    assert_eq!(col["name"], "m.c not_null");
    assert_eq!(col["status"], "failed");
    assert_eq!(col["failing_rows"], 2);
    assert!(col["error"].is_null());
    assert_eq!(doc["success"], false);
    let error = doc["error"].as_str().unwrap();
    assert_eq!(error, "2 of 3 tests failed");
    assert!(out.stderr.contains(error), "{}", out.stderr);
}

#[tokio::test]
async fn a_missing_source_only_freshness_looks_at_does_not_stop_the_checks() {
    let p = failing_test_project(true).await;
    let path = results_path(&p);
    let out = pqflow(&p, &["test", "--results", &path]);
    assert_ne!(out.code, 0);
    let doc = read(&path);
    let kinds: Vec<_> = doc["tests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["unit", "freshness", "column"], "{doc}");
    assert_eq!(doc["error"], "3 of 3 tests failed");
}

/// A missing source that a column check reads stops the column checks (the command
/// errors, as it does without `--results`), so the file holds the groups that finished.
#[tokio::test]
async fn missing_freshness_source_is_recorded_before_the_error() {
    let p = failing_test_project(true).await;
    let toml = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    p.write(
        "pqflow.toml",
        &format!("{toml}[tests.events]\nid = [\"not_null\"]\n"),
    );
    let path = results_path(&p);
    let out = pqflow(&p, &["test", "--results", &path]);
    assert_ne!(out.code, 0);
    let doc = read(&path);
    let tests = doc["tests"].as_array().unwrap();
    assert_eq!(tests.len(), 2, "{doc}");
    assert_eq!(tests[0]["kind"], "unit");
    assert_eq!(tests[1]["status"], "failed");
    assert!(tests[1]["error"]
        .as_str()
        .unwrap()
        .starts_with("missing at"));
    assert_eq!(doc["success"], false);
    assert!(doc["error"].as_str().unwrap().contains("not found"));
}

#[test]
fn passing_tests_write_success() {
    let p = project(
        &[("m", "SELECT 1 AS c")],
        "[sources]\n[tests.m]\nc = [\"not_null\"]\n",
    );
    let built = pqflow(&p, &["run"]);
    assert_eq!(built.code, 0, "{}", built.stderr);
    let path = results_path(&p);
    let out = pqflow(&p, &["test", "--results", &path]);
    assert_eq!(out.code, 0, "{}", out.stderr);
    let doc = read(&path);
    assert_eq!(doc["success"], true);
    assert!(doc["error"].is_null());
    let t = &doc["tests"][0];
    assert_eq!(
        (t["status"].as_str(), t["failing_rows"].as_u64()),
        (Some("passed"), Some(0))
    );
}

#[test]
fn unit_only_without_units() {
    let p = project(&[("m", "SELECT 1 AS c")], "[sources]\n");
    let path = results_path(&p);
    let out = pqflow(&p, &["test", "--unit", "--results", &path]);
    assert_eq!(out.code, 0, "{}", out.stderr);
    assert!(out.stdout.contains("no unit tests defined"));
    let doc = read(&path);
    assert_eq!(doc["tests"].as_array().unwrap().len(), 0);
    assert_eq!(doc["success"], true);
    assert!(doc["error"].is_null());
}

#[test]
fn results_rejected_with_watch_and_remote_paths() {
    let p = project(&[("m", "SELECT 1 AS c")], "[sources]\n");
    let path = results_path(&p);
    let out = pqflow(&p, &["run", "--watch", "--results", &path]);
    assert_eq!(out.code, 2);
    assert!(!out.stdout.contains("run id:"));
    assert!(!Path::new(&path).exists());
    let out = pqflow(&p, &["run", "--results", "s3://bucket/r.json"]);
    assert_eq!(out.code, 2);
    assert!(!out.stdout.contains("run id:"));
    assert!(!p.path().join("out").exists());
}

#[test]
fn unwritable_results_path_fails() {
    let p = project(&[("m", "SELECT 1 AS c")], "[sources]\n");
    let path = p
        .path()
        .join("missing/r.json")
        .to_str()
        .unwrap()
        .to_string();
    let out = pqflow(&p, &["run", "--results", &path]);
    assert_ne!(out.code, 0);
    assert!(out.stderr.contains(&path), "{}", out.stderr);
    assert!(out.stderr.contains("could not write results file"));

    let p = project(&[("bad", "SELECT * FROM nowhere")], "[sources]\n");
    let path = p
        .path()
        .join("missing/r.json")
        .to_str()
        .unwrap()
        .to_string();
    let out = pqflow(&p, &["run", "--results", &path]);
    assert_ne!(out.code, 0);
    assert!(out.stderr.contains("nowhere"), "{}", out.stderr);
    assert!(out.stderr.contains("could not write results file"));
}

#[test]
fn results_replaces_existing_file() {
    let p = project(&[("m", "SELECT 1 AS c")], "[sources]\n");
    let path = results_path(&p);
    std::fs::write(&path, "stale").unwrap();
    assert_eq!(pqflow(&p, &["run", "--results", &path]).code, 0);
    assert_eq!(read(&path)["command"], "run");
    assert!(!p.path().join("results.json.tmp").exists());
}

#[test]
fn no_results_flag_writes_no_file() {
    let p = project(&[("m", "SELECT 1 AS c")], "[sources]\n");
    assert_eq!(pqflow(&p, &["run"]).code, 0);
    assert!(!p.path().join("results.json").exists());
}

fn dir_rows(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .map(|p| parquet_rows(&p))
        .sum()
}

#[tokio::test]
async fn incremental_append_reports_rows_the_output_holds() {
    let p = project(
        &[(
            "m",
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\nSELECT * FROM events",
        )],
        "[sources]\nevents = \"data/events.parquet\"\n",
    );
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    assert_eq!(pqflow(&p, &["run"]).code, 0);
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK"), (3, 3, "NO")]).await;
    let path = results_path(&p);
    let out = pqflow(&p, &["run", "--results", &path]);
    assert_eq!(out.code, 0, "{}", out.stderr);
    let m = read(&path)["models"][0].clone();
    assert_eq!(m["status"], "built");
    assert_eq!(m["rows"], 3);
    assert_eq!(m["rows"], dir_rows(&p.path().join("out/m")));
}

#[test]
fn results_path_without_a_file_name_is_refused_before_running() {
    let p = project(&[("m", "SELECT 1 AS c")], "[sources]\n");
    for value in ["", "/", "dir/..", "res/", "res/.", "x.json/."] {
        let out = pqflow(&p, &["run", "--results", value]);
        assert_eq!(out.code, 2, "{value:?}: {}", out.stderr);
        assert!(!out.stdout.contains("run id:"));
    }
    assert_eq!(pqflow(&p, &["test", "--results", "res/."]).code, 2);
    assert!(!p.path().join("out").exists());
}
