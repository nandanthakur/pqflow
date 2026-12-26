use crate::common::TempProject;
use pqflow::internals::checks::{self, FreshnessOutcome};
use pqflow::internals::config::Freshness;
use pqflow::internals::{load_project, Loading};
use std::fs::File;
use std::time::{Duration, SystemTime};

const HOUR: Duration = Duration::from_secs(3600);

fn touch(project: &TempProject, rel: &str, age: Duration) {
    let path = project.path().join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "x").unwrap();
    let file = File::options().write(true).open(&path).unwrap();
    file.set_modified(SystemTime::now() - age).unwrap();
}

fn project(sources: &str, tests: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n{sources}\n{tests}"),
    );
    project
}

async fn freshness(project: &TempProject) -> Vec<FreshnessOutcome> {
    let cfg = Loading::of(project.path()).config().unwrap();
    checks::run_freshness(project.path(), &cfg, SystemTime::now())
        .await
        .unwrap()
}

fn lines(project_outcomes: &[FreshnessOutcome]) -> String {
    checks::freshness_lines(project_outcomes).join("\n")
}

fn load_err(toml: &str) -> String {
    let p = TempProject::new();
    p.write("pqflow.toml", toml);
    let error = Loading::of(p.path()).config().unwrap_err();
    error.root_cause().to_string()
}

#[test]
fn plain_and_table_sources_load() {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "[sources]\norders = \"data/orders.parquet\"\n\
         customers = { path = \"data/customers.parquet\", freshness = \"24h\" }\n\
         [sources.items]\npath = \"data/items.parquet\"\n",
    );
    let cfg = Loading::of(p.path()).config().unwrap();
    assert_eq!(cfg.sources["orders"].path().unwrap(), "data/orders.parquet");
    assert_eq!(cfg.sources["orders"].file().unwrap().freshness, None);
    assert_eq!(
        cfg.sources["customers"].path().unwrap(),
        "data/customers.parquet"
    );
    let f = cfg.sources["customers"]
        .file()
        .unwrap()
        .freshness
        .as_ref()
        .unwrap();
    assert_eq!((f.limit, f.text.as_str()), (24 * HOUR, "24h"));
    assert_eq!(cfg.sources["items"].file().unwrap().freshness, None);
}

#[test]
fn parses_the_duration_grammar() {
    let secs = |t: &str| Freshness::parse(t).map(|f| f.limit.as_secs());
    assert_eq!(secs("24h"), Some(24 * 3600));
    assert_eq!(secs("1 hour"), Some(3600));
    assert_eq!(secs("6 hours"), Some(6 * 3600));
    assert_eq!(secs("1 day"), Some(86400));
    assert_eq!(secs("3 days"), Some(3 * 86400));
    assert_eq!(secs("1 days"), Some(86400));
    for bad in [
        "soon",
        "0h",
        "24 weeks",
        "24 h",
        "2 day",
        "-1h",
        "1.5h",
        "",
        "2  days",
        "3 days ",
        "3 days\t",
        " 3 days",
        "99999999999999999999h",
        "18446744073709551615h",
        "18446744073709551615 days",
    ] {
        assert_eq!(secs(bad), None, "{bad:?}");
    }
}

#[test]
fn rejects_a_bad_duration() {
    for bad in ["soon", "0h", "24 weeks"] {
        let err = load_err(&format!(
            "[sources]\norders = {{ path = \"o.parquet\", freshness = \"{bad}\" }}\n"
        ));
        assert!(err.contains("source 'orders'"), "{err}");
        assert!(err.contains(&format!("freshness \"{bad}\"")), "{err}");
    }
}

#[test]
fn rejects_an_unknown_key() {
    let err = load_err("[sources]\ncustomers = { path = \"c.parquet\", freshnes = \"24h\" }\n");
    assert!(err.contains("source 'customers'"), "{err}");
    assert!(err.contains("freshnes"), "{err}");
}

#[test]
fn rejects_a_table_without_a_path() {
    let err = load_err("[sources]\ncustomers = { freshness = \"24h\" }\n");
    assert!(
        err.contains("source 'customers': a source table needs a path"),
        "{err}"
    );
}

#[test]
fn rejects_non_string_values() {
    let err = load_err("[sources]\nc = { path = \"c.parquet\", freshness = 24 }\n");
    assert!(
        err.contains("source 'c'") && err.contains("freshness"),
        "{err}"
    );
    let err = load_err("[sources]\nc = { path = 3 }\n");
    assert!(err.contains("source 'c'") && err.contains("path"), "{err}");
    let err = load_err("[sources]\nc = 3\n");
    assert!(err.contains("source 'c'"), "{err}");
}

#[test]
fn config_load_error_names_the_source() {
    let p = project("c = { path = \"c.parquet\", freshness = \"soon\" }", "");
    let err = format!("{:#}", Loading::of(p.path()).config().unwrap_err());
    assert!(err.contains("source 'c'"), "{err}");
}

#[tokio::test]
async fn a_recent_file_passes() {
    let p = project(
        "orders = { path = \"data/orders.parquet\", freshness = \"24h\" }",
        "",
    );
    touch(&p, "data/orders.parquet", 2 * HOUR);
    let out = freshness(&p).await;
    assert!(out[0].passed());
    assert_eq!(lines(&out), "✓ freshness  orders  age 2h, limit 24h");
}

#[tokio::test]
async fn an_old_file_fails() {
    let p = project(
        "customers = { path = \"data/c.parquet\", freshness = \"24h\" }",
        "",
    );
    touch(&p, "data/c.parquet", 48 * HOUR);
    let out = freshness(&p).await;
    assert!(!out[0].passed());
    assert_eq!(lines(&out), "✗ freshness  customers  age 48h, limit 24h");
}

#[tokio::test]
async fn a_missing_source_fails_without_tests_or_run() {
    let p = project(
        "customers = { path = \"data/c.parquet\", freshness = \"24h\" }",
        "",
    );
    let out = freshness(&p).await;
    assert!(!out[0].passed());
    let text = lines(&out);
    assert!(
        text.contains("missing at") && text.contains("customers"),
        "{text}"
    );
}

#[tokio::test]
async fn a_directory_uses_its_newest_file() {
    let p = project("e = { path = \"data/e\", freshness = \"24h\" }", "");
    touch(&p, "data/e/old.parquet", 48 * HOUR);
    touch(&p, "data/e/sub/new.parquet", HOUR);
    assert!(freshness(&p).await[0].passed());
    touch(&p, "data/e/sub/new.parquet", 48 * HOUR);
    assert!(!freshness(&p).await[0].passed());
}

#[tokio::test]
async fn an_empty_directory_has_no_files() {
    let p = project("e = { path = \"data/e\", freshness = \"24h\" }", "");
    std::fs::create_dir_all(p.path().join("data/e")).unwrap();
    let out = freshness(&p).await;
    assert!(!out[0].passed());
    assert!(lines(&out).contains("no files at"), "{}", lines(&out));
}

#[tokio::test]
async fn a_future_mtime_counts_as_age_zero() {
    let p = project("e = { path = \"data/e.parquet\", freshness = \"1h\" }", "");
    touch(&p, "data/e.parquet", Duration::ZERO);
    let path = p.path().join("data/e.parquet");
    File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(SystemTime::now() + 5 * HOUR)
        .unwrap();
    let out = freshness(&p).await;
    assert!(out[0].passed());
    assert_eq!(lines(&out), "✓ freshness  e  age 0h, limit 1h");
}

#[tokio::test]
async fn sources_without_freshness_are_not_checked() {
    let p = project("o = \"data/o.parquet\"", "");
    assert!(freshness(&p).await.is_empty());
}

fn cli_test(p: &TempProject) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .arg("test")
        .output()
        .unwrap()
}

#[tokio::test]
async fn pqflow_test_counts_freshness_with_column_checks() {
    let p = project(
        "orders = { path = \"data/orders.parquet\", freshness = \"24h\" }\n\
         customers = { path = \"data/customers.parquet\", freshness = \"24h\" }",
        "[tests.m]\ncustomer_id = [\"not_null\"]\n",
    );
    pqflow::internals::gen::generate(p.path(), 10, 8)
        .await
        .unwrap();
    for (file, age) in [("orders", HOUR), ("customers", 48 * HOUR)] {
        File::options()
            .write(true)
            .open(p.path().join(format!("data/{file}.parquet")))
            .unwrap()
            .set_modified(SystemTime::now() - age)
            .unwrap();
    }
    p.write("models/m.sql", "SELECT customer_id FROM customers");
    let (cfg, dag) = load_project(p.path()).unwrap();
    pqflow::internals::runner::run(p.path(), &cfg, &dag, None)
        .await
        .unwrap();

    let out = cli_test(&p);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(
        stdout.starts_with("✗ freshness  customers  age 48h, limit 24h\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains("✓ freshness  orders  age 1h, limit 24h\n"),
        "{stdout}"
    );
    assert!(stdout.ends_with("✓ not_null  m.customer_id\n"), "{stdout}");
    assert!(stderr.contains("1 of 3 tests failed"), "{stderr}");
}

#[test]
fn pqflow_test_reports_a_missing_source_without_tests() {
    let p = project("c = { path = \"data/c.parquet\", freshness = \"24h\" }", "");
    let out = cli_test(&p);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(!out.status.success());
    assert!(stdout.contains("✗ freshness  c  missing at"), "{stdout}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("1 of 1 tests failed"));
}

#[test]
fn pqflow_test_passes_a_fresh_source() {
    let p = project("c = { path = \"data/c.parquet\", freshness = \"24h\" }", "");
    touch(&p, "data/c.parquet", HOUR);
    let out = cli_test(&p);
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.ends_with("all 1 tests passed\n"), "{stdout}");
}

/// The column checks can't run before the models are built; the freshness lines still show.
#[tokio::test]
async fn freshness_is_printed_when_the_column_checks_cannot_run() {
    let p = TempProject::new();
    pqflow::internals::gen::generate(p.path(), 10, 8)
        .await
        .unwrap();
    p.write(
        "pqflow.toml",
        "[sources]\norders = { path = \"data/orders.parquet\", freshness = \"24h\" }\n\
         [tests.m]\ncustomer_id = [\"not_null\"]\n",
    );
    p.write("models/m.sql", "SELECT customer_id FROM orders");
    let out = cli_test(&p);
    assert!(!out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert_eq!(stdout, "✓ freshness  orders  age 0h, limit 24h\n");
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("has not been built"), "{stderr}");
}
