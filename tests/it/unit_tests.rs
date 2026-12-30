use crate::common::TempProject;
use datafusion::prelude::SessionContext;
use pqflow::internals::{load_project, unit_tests, Loading};
use std::path::Path;
use std::process::{Command, Output};

fn project(toml: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\norders = \"data/orders.parquet\"\n{toml}"),
    );
    project.write(
        "models/stg.sql",
        "SELECT id, CAST(amount AS DECIMAL(10, 2)) AS amount, CAST(day AS DATE) AS day FROM orders WHERE id > 0",
    );
    project
}

const GIVEN: &str = "given.orders = [{ id = 1, amount = 12.5, day = 2026-01-05 }, { id = 2, amount = 3.0, day = 2026-01-06 }, { id = -1, amount = 1.0, day = 2026-01-07 }]\n";

async fn run(project: &TempProject) -> Vec<unit_tests::Outcome> {
    run_with(project, &[]).await
}

async fn run_with(project: &TempProject, vars: &[String]) -> Vec<unit_tests::Outcome> {
    let loaded = Loading::of(project.path()).with_vars(vars).load().unwrap();
    unit_tests::run(&loaded).await.unwrap()
}

async fn write_orders(p: &TempProject) {
    let file = p.path().join("data/orders.parquet");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    SessionContext::new()
        .sql(&format!(
            "COPY (SELECT CAST(1 AS BIGINT) AS id, CAST(1.5 AS DECIMAL(10, 2)) AS amount, CAST('2026-01-01' AS DATE) AS day) TO '{}' STORED AS PARQUET",
            file.display()
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

fn cli(project: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .args(args)
        .output()
        .unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn failure(o: &unit_tests::Outcome) -> &str {
    o.failure.as_deref().unwrap_or("")
}

#[tokio::test]
async fn passes_and_reports_two_cases_for_one_model() {
    let p = project(&format!(
        "[unit_tests.a]\nmodel = \"stg\"\n{GIVEN}expect = [{{ id = 1, amount = \"12.50\", day = 2026-01-05 }}, {{ id = 2, amount = 3, day = 2026-01-06 }}]\n\
         [unit_tests.b]\nmodel = \"stg\"\n{GIVEN}expect = [{{ id = 2, amount = \"3.00\", day = 2026-01-06 }}, {{ id = 1, amount = 12.5, day = 2026-01-05 }}]\n"
    ));
    let outcomes = run(&p).await;
    assert_eq!(outcomes.len(), 2);
    assert!(outcomes.iter().all(|o| o.passed()), "{outcomes:?}");
    let out = unit_tests::lines(&outcomes).join("\n");
    assert!(out.contains("✓ unit  a  (stg)"), "{out}");
    assert!(!p.path().join("out").exists());
}

/// The types come from the TOML values, as they do for a source that isn't there.
#[tokio::test]
async fn a_source_folder_with_nothing_to_read_needs_no_files() {
    let p = project(&format!(
        "[unit_tests.a]\nmodel = \"stg\"\n{GIVEN}expect = [{{ id = 1, amount = \"12.50\", day = 2026-01-05 }}, {{ id = 2, amount = 3, day = 2026-01-06 }}]\n"
    ));
    std::fs::create_dir_all(p.path().join("data/orders.parquet")).unwrap();
    p.write("data/orders.parquet/.DS_Store", "x");
    let outcomes = run(&p).await;
    assert!(outcomes[0].passed(), "{outcomes:?}");
}

#[tokio::test]
async fn failing_case_shows_differing_rows() {
    let p = project(&format!(
        "[unit_tests.bad]\nmodel = \"stg\"\n{GIVEN}expect = [{{ id = 1, amount = 99, day = 2026-01-05 }}, {{ id = 2, amount = 3, day = 2026-01-06 }}]\n"
    ));
    let outcomes = run(&p).await;
    let out = unit_tests::lines(&outcomes).join("\n");
    assert!(!outcomes[0].passed());
    assert!(out.contains("✗ unit  bad  (stg)"), "{out}");
    assert!(
        out.contains("expected, not produced: {id: 1, amount: 99.00"),
        "{out}"
    );
    assert!(
        out.contains("produced, not expected: {id: 1, amount: 12.50, day: 2026-01-05}"),
        "{out}"
    );
}

#[tokio::test]
async fn order_matters_only_when_ordered() {
    let rows = "expect = [{ id = 2, amount = 3, day = 2026-01-06 }, { id = 1, amount = 12.5, day = 2026-01-05 }]\n";
    let p = project(&format!(
        "[unit_tests.loose]\nmodel = \"stg\"\n{GIVEN}{rows}[unit_tests.strict]\nmodel = \"stg\"\nordered = true\n{GIVEN}{rows}"
    ));
    let outcomes = run(&p).await;
    let by = |n: &str| outcomes.iter().find(|o| o.name == n).unwrap();
    assert!(by("loose").passed());
    assert!(!by("strict").passed());
    assert!(failure(by("strict")).contains("first difference at row 0"));
}

#[tokio::test]
async fn source_file_types_the_given_table() {
    let p = project(
        "[unit_tests.typed]\nmodel = \"stg\"\ngiven.orders = [{ id = 1, amount = 12.5, day = 2026-01-05 }]\nexpect = [{ id = 1, amount = \"12.50\", day = 2026-01-05 }]\n"
    );
    write_orders(&p).await;
    let outcomes = run(&p).await;
    assert!(outcomes[0].passed(), "{outcomes:?}");
    // A key the file does not have fails the case.
    p.write(
        "pqflow.toml",
        &std::fs::read_to_string(p.path().join("pqflow.toml"))
            .unwrap()
            .replace(", day = 2026-01-05 }]\nexpect", " }]\nexpect"),
    );
    let outcomes = run(&p).await;
    assert!(
        failure(&outcomes[0]).contains("given table 'orders'"),
        "{outcomes:?}"
    );
}

#[tokio::test]
async fn file_schema_types_the_given_table() {
    let p = project(
        "[unit_tests.t]\nmodel = \"ty\"\ngiven.orders = [{ id = 1, amount = 12.5, day = 2026-01-05 }]\nexpect = [{ t = \"Decimal128(10, 2)\" }]\n",
    );
    p.write(
        "models/ty.sql",
        "SELECT arrow_typeof(amount) AS t FROM orders",
    );
    write_orders(&p).await;
    let outcomes = run(&p).await;
    assert!(outcomes[0].passed(), "{outcomes:?}");
}

#[tokio::test]
async fn null_output_does_not_match_empty_text() {
    let p = project(
        "[unit_tests.n]\nmodel = \"nul\"\ngiven.orders = [{ id = 1 }]\nexpect = [{ s = \"\" }]\n",
    );
    p.write(
        "models/nul.sql",
        "SELECT CAST(NULL AS VARCHAR) AS s FROM orders",
    );
    let outcomes = run(&p).await;
    assert!(!outcomes[0].passed(), "{outcomes:?}");
    assert!(failure(&outcomes[0]).contains("NULL"));
}

#[tokio::test]
async fn expected_columns_must_match_output() {
    let p = project(&format!(
        "[unit_tests.cols]\nmodel = \"stg\"\n{GIVEN}expect = [{{ id = 1, amount = 12.5 }}]\n"
    ));
    let outcomes = run(&p).await;
    assert!(failure(&outcomes[0]).contains("'day'"), "{outcomes:?}");
}

#[tokio::test]
async fn unreadable_source_fails_the_case() {
    let p = project(&format!(
        "[unit_tests.u]\nmodel = \"stg\"\n{GIVEN}expect = []\n"
    ));
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("data/orders.parquet", "not parquet");
    let outcomes = run(&p).await;
    assert!(
        failure(&outcomes[0]).contains("source 'orders'"),
        "{outcomes:?}"
    );
}

#[tokio::test]
async fn upstream_model_is_not_run() {
    let p = project(
        "[unit_tests.down]\nmodel = \"down\"\ngiven.stg = [{ id = 1 }, { id = 2 }]\nexpect = [{ n = 2 }]\n"
    );
    p.write("models/stg.sql", "SELECT id FROM missing_table");
    p.write("models/down.sql", "SELECT COUNT(*) AS n FROM stg");
    let outcomes = run(&p).await;
    assert!(outcomes[0].passed(), "{outcomes:?}");
}

#[tokio::test]
async fn missing_given_and_bad_values_fail_only_their_case() {
    let p = project(&format!(
        "[unit_tests.a_missing]\nmodel = \"stg\"\nexpect = []\n\
         [unit_tests.b_bad]\nmodel = \"stg\"\ngiven.orders = [{{ id = \"abc\", amount = 1, day = 2026-01-05 }}]\nexpect = []\n\
         [unit_tests.c_ok]\nmodel = \"stg\"\n{GIVEN}expect = [{{ id = 1, amount = 12.5, day = 2026-01-05 }}, {{ id = 2, amount = 3, day = 2026-01-06 }}]\n"
    ));
    write_orders(&p).await;
    let outcomes = run(&p).await;
    assert!(
        failure(&outcomes[0]).contains("a_missing") && failure(&outcomes[0]).contains("'orders'")
    );
    assert!(
        failure(&outcomes[1]).contains("b_bad") && failure(&outcomes[1]).contains("column 'id'")
    );
    assert!(outcomes[2].passed());
}

#[test]
fn load_errors_name_the_test_and_tables() {
    let p = project("[unit_tests.t]\nmodel = \"nope\"\nexpect = []\n");
    let err = format!("{:#}", load_project(p.path()).unwrap_err());
    assert!(err.contains("'t'") && err.contains("'nope'"), "{err}");
    let out = cli(&p, &["dag"]);
    assert!(!out.status.success());

    let p = project("[unit_tests.t]\nmodel = \"stg\"\nexpect = []\ngiven.other = [{ a = 1 }]\n");
    let err = format!("{:#}", load_project(p.path()).unwrap_err());
    assert!(
        err.contains("'t'") && err.contains("'other'") && err.contains("'stg'"),
        "{err}"
    );

    let p = project("[unit_tests.t]\nmodel = \"stg\"\nexpect = [{ a = [1] }]\n");
    let err = format!("{:#}", load_project(p.path()).unwrap_err());
    assert!(err.contains("'t'") && err.contains("'a'"), "{err}");
}

#[tokio::test]
async fn variables_bind_from_vars() {
    let p = project(
        "[unit_tests.v]\nmodel = \"stg\"\ngiven.orders = [{ id = 1, amount = 1, day = 2026-01-05 }, { id = 5, amount = 1, day = 2026-01-05 }]\nexpect = [{ id = 5, amount = 1, day = 2026-01-05 }]\n",
    );
    p.write(
        "models/stg.sql",
        "SELECT id, amount, day FROM orders WHERE id > $min_id",
    );
    let outcomes = run_with(&p, &["min_id=3".to_string()]).await;
    assert!(outcomes[0].passed(), "{outcomes:?}");
    let outcomes = run(&p).await;
    assert!(failure(&outcomes[0]).contains("min_id") && failure(&outcomes[0]).contains("'v'"));
}

#[tokio::test]
async fn repo_unit_tests_pass() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let loaded = load_project(root).unwrap();
    let outcomes = unit_tests::run(&loaded).await.unwrap();
    assert!(!outcomes.is_empty());
    assert!(outcomes.iter().all(|o| o.passed()), "{outcomes:?}");
}

#[test]
fn cli_exit_codes_and_unit_only() {
    let p = project(&format!(
        "[unit_tests.ok]\nmodel = \"stg\"\n{GIVEN}expect = [{{ id = 1, amount = 12.5, day = 2026-01-05 }}, {{ id = 2, amount = 3, day = 2026-01-06 }}]\n\
         [tests.stg]\nid = [\"not_null\"]\n"
    ));
    let out = cli(&p, &["test", "--unit"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stdout).contains("✓ unit  ok"));
    // Plain `test` runs the column check too, and that model is unbuilt.
    let plain = cli(&p, &["test"]);
    assert!(!plain.status.success());
    assert!(text(&plain.stdout).starts_with("✓ unit  ok"));

    p.write(
        "pqflow.toml",
        &std::fs::read_to_string(p.path().join("pqflow.toml"))
            .unwrap()
            .replace("amount = 3, day", "amount = 4, day"),
    );
    let out = cli(&p, &["test", "--unit"]);
    assert!(!out.status.success());
    assert!(text(&out.stdout).contains("✗ unit  ok"));
    assert!(text(&out.stderr).contains("1 of 1 tests failed"));
}

#[test]
fn unit_flag_without_tests_says_so() {
    let p = project("");
    let out = cli(&p, &["test", "--unit"]);
    assert!(out.status.success());
    assert!(text(&out.stdout).contains("no unit tests defined"));
}
