use crate::common::TempProject;
use pqflow::internals::{load_project, runner};

/// A built model `m` with a NULL `c`, and `tests` as the `[tests.m]` body.
async fn project(tests: &str, build: bool) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n[tests.m]\n{tests}\n"),
    );
    p.write("models/m.sql", "SELECT * FROM (VALUES (1), (NULL)) AS t(c)");
    if build {
        let (cfg, dag) = load_project(p.path()).unwrap();
        runner::run(p.path(), &cfg, &dag, None).await.unwrap();
    }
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

#[tokio::test]
async fn warn_failure_exits_zero_with_a_warning_summary() {
    let p = project(r#"c = [{ check = "not_null", severity = "warn" }]"#, true).await;
    let (ok, stdout, _) = cli(&p, &["test"]);
    assert!(ok, "{stdout}");
    assert!(
        stdout.contains("⚠ not_null  m.c  1 failing row (warn)\n"),
        "{stdout}"
    );
    assert!(
        stdout.ends_with("all 1 tests passed, 1 warning\n"),
        "{stdout}"
    );
}

#[tokio::test]
async fn error_failure_still_exits_non_zero() {
    for entry in [
        r#""not_null""#,
        r#"{ check = "not_null", severity = "error" }"#,
    ] {
        let p = project(&format!("c = [{entry}]"), true).await;
        let (ok, stdout, stderr) = cli(&p, &["test"]);
        assert!(!ok);
        assert!(stdout.contains("✗ not_null"), "{stdout}");
        assert!(stderr.contains("1 of 1 tests failed"), "{stderr}");
        assert!(!stderr.contains("warning"), "{stderr}");
    }
}

#[tokio::test]
async fn warnings_and_failures_are_both_counted() {
    let p = project(
        r#"c = ["not_null", { check = "not_null", severity = "warn" }, { check = "unique", severity = "warn" }]"#,
        true,
    )
    .await;
    let (ok, _, stderr) = cli(&p, &["test"]);
    assert!(!ok);
    assert!(
        stderr.contains("1 of 3 tests failed, 1 warning"),
        "{stderr}"
    );
}

#[tokio::test]
async fn several_warnings_use_the_plural() {
    let p = project(
        r#"c = [{ check = "not_null", severity = "warn" }, { check = { accepted_values = ["9"] }, severity = "warn" }]"#,
        true,
    )
    .await;
    let (ok, stdout, _) = cli(&p, &["test"]);
    assert!(ok);
    assert!(
        stdout.ends_with("all 2 tests passed, 2 warnings\n"),
        "{stdout}"
    );
}

#[tokio::test]
async fn warn_check_that_cannot_run_fails() {
    let p = project(
        r#"nope = [{ check = "not_null", severity = "warn" }]"#,
        true,
    )
    .await;
    let (ok, _, stderr) = cli(&p, &["test"]);
    assert!(!ok);
    assert!(stderr.contains("not_null test on m.nope"), "{stderr}");

    let p = project(r#"c = [{ check = "not_null", severity = "warn" }]"#, false).await;
    let (ok, _, stderr) = cli(&p, &["test"]);
    assert!(!ok);
    assert!(stderr.contains("model 'm' has not been built"), "{stderr}");
}

#[tokio::test]
async fn unit_runs_no_column_checks() {
    let p = project(
        r#"c = [{ check = { relationships = { table = "m", column = "c" } }, severity = "warn" }, "not_null"]"#,
        false,
    )
    .await;
    let (ok, stdout, _) = cli(&p, &["test", "--unit"]);
    assert!(ok, "{stdout}");
    assert!(!stdout.contains("relationships"), "{stdout}");
}
