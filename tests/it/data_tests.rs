//! `data_tests/<name>.sql`: SQL tests that pass when they return no rows.

use crate::common::TempProject;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::{load_project, Work};
use serde_json::{json, Value};

/// Model `m` with ids 1 to 3 (view `v` over it), and each `(name, sql)` test.
fn project(tests: &[(&str, &str)]) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\n[vars]\nlow = 1\n",
    );
    p.write(
        "models/m.sql",
        "SELECT * FROM (VALUES (1), (2), (3)) AS t(id)",
    );
    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT id FROM m WHERE id > 1",
    );
    if !tests.is_empty() {
        std::fs::create_dir(p.path().join("data_tests")).unwrap();
    }
    for (name, sql) in tests {
        p.write(&format!("data_tests/{name}.sql"), sql);
    }
    p
}

fn built(tests: &[(&str, &str)]) -> TempProject {
    let p = project(tests);
    assert!(cli(&p, &["run"]).0);
    p
}

fn cli(p: &TempProject, args: &[&str]) -> (bool, String, String) {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn a_test_passes_when_it_returns_no_rows() {
    let p = built(&[
        ("on_a_model", "SELECT * FROM m WHERE id < 1"),
        ("on_a_view", "SELECT * FROM v WHERE id = 1"),
    ]);
    let (ok, stdout, stderr) = cli(&p, &["test"]);
    assert!(ok, "{stdout}{stderr}");
    assert_eq!(
        stdout,
        "✓ sql  on_a_model\n✓ sql  on_a_view\nall 2 tests passed\n"
    );
}

#[test]
fn a_test_that_returns_rows_fails_and_names_its_file() {
    let p = built(&[("high", "SELECT * FROM m WHERE id > 1")]);
    let (ok, stdout, stderr) = cli(&p, &["test"]);
    assert!(!ok);
    assert!(
        stdout.contains("✗ sql  high  2 failing rows\n    data_tests/high.sql\n"),
        "{stdout}"
    );
    assert!(stderr.contains("1 of 1 tests failed"), "{stderr}");
}

#[test]
fn a_warn_test_that_returns_rows_does_not_fail_the_command() {
    let sql = "-- pqflow: severity=warn\nSELECT * FROM m WHERE id > 2";
    let p = built(&[("high", sql)]);
    let (ok, stdout, _) = cli(&p, &["test"]);
    assert!(ok, "{stdout}");
    assert!(
        stdout.contains("⚠ sql  high  1 failing row (warn)\n"),
        "{stdout}"
    );
    assert!(
        stdout.ends_with("all 1 tests passed, 1 warning\n"),
        "{stdout}"
    );
}

#[test]
fn a_test_that_cannot_run_fails_whatever_its_severity_and_the_others_still_run() {
    let p = built(&[
        (
            "a_unknown",
            "-- pqflow: severity=warn\nSELECT * FROM nowhere",
        ),
        ("b_header", "-- pqflow: severity=loud\nSELECT 1"),
        (
            "c_runtime",
            "SELECT * FROM m WHERE CAST(CONCAT('x', id) AS INT) > 0",
        ),
        ("d_good", "SELECT * FROM m WHERE id > 9"),
    ]);
    let (ok, stdout, stderr) = cli(&p, &["test"]);
    assert!(!ok);
    for part in [
        "✗ sql  a_unknown  could not run",
        "nowhere",
        "✗ sql  b_header  could not run",
        "'loud'",
        "✗ sql  c_runtime  could not run",
        "✓ sql  d_good",
    ] {
        assert!(stdout.contains(part), "{part}: {stdout}");
    }
    assert!(stderr.contains("3 of 4 tests failed"), "{stderr}");
}

#[test]
fn a_statement_that_is_not_a_select_is_never_run() {
    let p = built(&[("placeholder", "SELECT * FROM m WHERE id > 9")]);
    let target = p.path().join("written.parquet");
    p.write(
        "data_tests/copy.sql",
        &format!("COPY (SELECT 1) TO '{}'", target.display()),
    );
    let (ok, stdout, _) = cli(&p, &["test"]);
    assert!(!ok);
    assert!(stdout.contains("exactly one SELECT"), "{stdout}");
    assert!(!target.exists());
}

#[test]
fn variables_are_bound_from_defaults_and_the_command_line() {
    let p = built(&[("low", "SELECT * FROM m WHERE id < $low")]);
    assert!(cli(&p, &["test"]).0);
    let (ok, stdout, stderr) = cli(&p, &["test", "--vars", "low=3"]);
    assert!(!ok);
    assert!(stdout.contains("low  2 failing rows"), "{stdout}");
    assert!(!stderr.contains("not used"), "{stderr}");
}

#[test]
fn a_variable_without_a_value_fails_the_test() {
    let p = built(&[("v", "SELECT * FROM m WHERE id < $missing")]);
    let (ok, stdout, _) = cli(&p, &["test"]);
    assert!(!ok);
    assert!(stdout.contains("$missing"), "{stdout}");
}

#[test]
fn an_unbuilt_model_is_named() {
    let p = project(&[("t", "SELECT * FROM m")]);
    let (ok, stdout, _) = cli(&p, &["test"]);
    assert!(!ok);
    assert!(stdout.contains("model 'm' has not been built"), "{stdout}");
}

#[test]
fn unit_runs_no_sql_tests_and_other_files_are_ignored() {
    let p = built(&[("bad", "SELECT * FROM m")]);
    p.write("data_tests/notes.md", "not a test");
    let (ok, stdout, _) = cli(&p, &["test", "--unit"]);
    assert!(ok, "{stdout}");
    assert!(!stdout.contains("sql"), "{stdout}");
    assert!(!cli(&p, &["test"]).1.contains("notes"));
}

#[tokio::test]
async fn a_test_in_a_subfolder_runs_and_its_file_is_named() {
    for folder in ["data_tests/more", "data_tests/more/orders"] {
        let p = built(&[("passes", "SELECT * FROM m WHERE id < 1")]);
        std::fs::create_dir_all(p.path().join(folder)).unwrap();
        p.write(&format!("{folder}/high.sql"), "SELECT * FROM m");
        let (ok, stdout, _) = cli(&p, &["test"]);
        assert!(!ok, "{stdout}");
        assert!(
            stdout.contains(&format!(
                "✗ sql  high  3 failing rows\n    {folder}/high.sql\n"
            )),
            "{stdout}"
        );
        let loaded = load_project(p.path()).unwrap();
        let listed = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
        let listed: Value = serde_json::from_str(&listed).unwrap();
        assert_eq!(
            listed["data_tests"][0]["path"],
            format!("{folder}/high.sql")
        );
        assert_eq!(listed["models"][0]["path"], "models/m.sql");
    }
}

#[test]
fn two_tests_with_one_name_are_an_error_that_names_both() {
    let p = built(&[("high", "SELECT * FROM m WHERE id < 1")]);
    std::fs::create_dir(p.path().join("data_tests/more")).unwrap();
    p.write("data_tests/more/high.sql", "SELECT * FROM m");
    let (ok, _, stderr) = cli(&p, &["test"]);
    assert!(!ok);
    let both = "data_tests/high.sql and data_tests/more/high.sql both have the name 'high'";
    assert!(stderr.contains(both), "{stderr}");
    // The other commands don't read the tests.
    assert!(cli(&p, &["run"]).0);
    assert!(cli(&p, &["test", "--unit"]).0);
}

#[cfg(unix)]
#[test]
fn a_linked_folder_with_sql_files_is_a_warning() {
    let p = project(&[("passes", "SELECT * FROM m WHERE id < 1")]);
    let elsewhere = p.path().join("elsewhere");
    std::fs::create_dir_all(elsewhere.join("empty")).unwrap();
    p.write("elsewhere/other.sql", "SELECT 1 AS x");
    for (to, link) in [
        ("elsewhere", "models/linked"),
        ("elsewhere", "data_tests/linked"),
        ("elsewhere/empty", "models/empty"),
    ] {
        std::os::unix::fs::symlink(p.path().join(to), p.path().join(link)).unwrap();
    }
    let (ok, stdout, stderr) = cli(&p, &["run"]);
    assert!(ok, "{stdout}{stderr}");
    assert!(!stdout.contains("other"), "{stdout}");
    let expected = |link| {
        format!("warning: {link} is a link to a folder, so the .sql files in it are not read\n")
    };
    assert_eq!(
        stderr,
        expected("models/linked") + &expected("data_tests/linked")
    );
}

#[test]
fn a_subfolder_of_data_tests_without_sql_files_is_allowed() {
    let p = built(&[("passes", "SELECT * FROM m WHERE id < 1")]);
    std::fs::create_dir(p.path().join("data_tests/docs")).unwrap();
    p.write("data_tests/docs/notes.md", "not a test");
    let (ok, stdout, stderr) = cli(&p, &["test"]);
    assert!(ok, "{stdout}{stderr}");
    assert!(stdout.contains("all 1 tests passed"), "{stdout}");
}

#[test]
fn results_list_sql_tests_with_their_rows_or_error() {
    let p = built(&[
        ("broken", "SELECT * FROM nowhere"),
        ("high", "SELECT * FROM m WHERE id > 1"),
    ]);
    let path = p.path().join("results.json");
    cli(&p, &["test", "--results", path.to_str().unwrap()]);
    let doc: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let tests = doc["tests"].as_array().unwrap();
    assert_eq!(tests.len(), 2);
    assert_eq!(tests[0]["kind"], "sql");
    assert_eq!(tests[0]["failing_rows"], Value::Null);
    assert!(tests[0]["error"].as_str().unwrap().contains("nowhere"));
    assert_eq!(
        tests[1],
        json!({
            "kind": "sql", "name": "high", "status": "failed", "failing_rows": 2, "error": null
        })
    );
}

#[tokio::test]
async fn catalog_lists_sql_tests() {
    let warn = "-- pqflow: severity=warn\nSELECT * FROM m WHERE id < $low";
    let p = project(&[("bad", "SELECT 1; SELECT 2"), ("low", warn)]);
    let loaded = load_project(p.path()).unwrap();
    let text = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
    let doc: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        doc["data_tests"][1],
        json!({
            "name": "low", "path": "data_tests/low.sql", "sql": warn, "severity": "warn",
            "reads": ["m"], "variables": ["low"], "reason": null
        })
    );
    assert!(doc["data_tests"][0]["reason"]
        .as_str()
        .unwrap()
        .contains("exactly one SELECT"));
}
