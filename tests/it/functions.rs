//! `[functions]`: SQL that models, tests, metrics and queries share.

use crate::common::TempProject;
use datafusion::arrow::util::pretty::pretty_format_batches;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, query, Work};
use std::process::{Command, Output};

const FUNCTIONS: &str = r#"
[functions]
net = { args = ["gross", "rate"], sql = "round(gross / (1 + rate), 2)" }
is_large = { args = ["amount"], sql = "amount > $limit" }

[functions.tax]
args = ["gross", "rate"]
sql = """
gross - net(gross, rate)  -- what is left
"""
"#;

fn project(more: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data_tests")).unwrap();
    p.write("t.csv", "id,gross\n1,119\n2,11.9\n");
    configure(&p, FUNCTIONS, more);
    p.write("models/plain.sql", "SELECT id FROM t");
    p.write(
        "models/bills.sql",
        "-- pqflow: sort_by = [\"id\"]\nSELECT id, net(gross, 0.19) AS net, Tax(gross, 0.19) FROM t",
    );
    p.write(
        "models/total.sql",
        "SELECT sum(net(gross, 0.19)) AS net FROM t",
    );
    p
}

fn configure(p: &TempProject, functions: &str, more: &str) {
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nt = \"t.csv\"\n[vars]\nlimit = 50\n{functions}{more}"
        ),
    );
}

/// The models that a run built, which skips what is up to date.
async fn run(p: &TempProject) -> anyhow::Result<Vec<String>> {
    let loaded = load_project(p.path())?;
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let built = runner::run_with(&Work::on(&loaded), &options).await?;
    let mut built: Vec<String> = built.into_iter().map(|r| r.name).collect();
    built.sort();
    Ok(built)
}

fn pqflow(p: &TempProject, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
    command
        .arg("--project")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap()
}

async fn rows(p: &TempProject, sql: &str) -> String {
    let loaded = load_project(p.path()).unwrap();
    let rows = query::query(&Work::on(&loaded), sql).await.unwrap();
    let rows = rows.collect().await.unwrap();
    pretty_format_batches(&rows).unwrap().to_string()
}

#[tokio::test]
async fn a_changed_function_rebuilds_the_models_that_use_it() {
    let p = project("");
    assert_eq!(run(&p).await.unwrap(), ["bills", "plain", "total"]);
    let bills = rows(&p, "SELECT * FROM bills ORDER BY id").await;
    for wanted in [
        "| id | net   | tax ",
        "| 1  | 100.0 | 19.0 ",
        "| 2  | 10.0  |",
    ] {
        assert!(bills.contains(wanted), "{bills}");
    }
    assert!(run(&p).await.unwrap().is_empty());

    // Another way to write the same, and one that no model uses.
    let same = FUNCTIONS.replace("  -- what is left", "");
    configure(&p, &same.replace("amount >", "amount >="), "");
    assert!(run(&p).await.unwrap().is_empty());

    configure(&p, &FUNCTIONS.replace("gross - net(", "0 - net("), "");
    assert_eq!(run(&p).await.unwrap(), ["bills"]);
    configure(&p, &FUNCTIONS.replace(", 2)", ", 1)"), "");
    assert_eq!(run(&p).await.unwrap(), ["bills", "total"]);
}

#[tokio::test]
async fn queries_metrics_and_tests_use_them_too() {
    let p = project("[metrics.net]\ntable = \"t\"\nexpression = \"sum(net(gross, 0.19))\"\n");
    run(&p).await.unwrap();
    let found = rows(&p, "SELECT id FROM t WHERE is_large(gross)").await;
    assert!(
        found.contains("| 1  |") && !found.contains("| 2  |"),
        "{found}"
    );

    let metric = pqflow(&p, &["metric", "net"]);
    assert!(metric.status.success(), "{metric:?}");
    assert!(
        String::from_utf8_lossy(&metric.stdout).contains("110"),
        "{metric:?}"
    );

    p.write(
        "data_tests/large.sql",
        "SELECT * FROM t WHERE is_large(gross)",
    );
    let tested = pqflow(&p, &["test"]);
    let text = String::from_utf8_lossy(&tested.stdout);
    assert!(text.contains("large") && text.contains('1'), "{tested:?}");
    assert!(!tested.status.success());
    // One that is set for a function only is not unknown.
    let asked = pqflow(
        &p,
        &[
            "query",
            "SELECT id FROM t WHERE is_large(gross)",
            "--vars",
            "limit=5",
        ],
    );
    let warned = String::from_utf8_lossy(&asked.stderr);
    assert!(!warned.contains("not used"), "{asked:?}");

    p.write("data_tests/large.sql", "SELECT * FROM t WHERE is_large()");
    let tested = pqflow(&p, &["test"]);
    let text = format!("{tested:?}");
    assert!(
        text.contains("is_large of [functions] takes 1 argument, not 0"),
        "{text}"
    );
}

#[tokio::test]
async fn errors_name_the_function_and_the_model() {
    let p = project("");
    p.write("models/bills.sql", "SELECT net(id) AS n FROM t");
    let e = format!("{:#}", run(&p).await.unwrap_err());
    assert!(e.contains("model 'bills'"), "{e}");
    assert!(
        e.contains("net of [functions] takes 2 arguments, not 1"),
        "{e}"
    );

    p.write("models/bills.sql", "SELECT net('a', true) AS n FROM t");
    let e = format!("{:#}", run(&p).await.unwrap_err());
    assert!(
        e.contains("model 'bills', with net of [functions] in its SQL"),
        "{e}"
    );

    for (functions, wanted) in [
        (
            "[functions]\nround = { sql = \"1\" }\n",
            "[functions] round: SQL has a function",
        ),
        (
            "[functions]\nhmac = { sql = \"1\" }\n",
            "[functions] hmac: SQL has a function",
        ),
        (
            "[functions]\na = { sql = \"b\" }\n",
            "[functions] a: sql has the name \"b\"",
        ),
    ] {
        configure(&p, functions, "");
        let e = format!("{:#}", run(&p).await.unwrap_err());
        assert!(e.contains(wanted), "{e}");
    }
}

#[tokio::test]
async fn the_catalog_has_the_sql_as_it_was_written() {
    let p = project("");
    run(&p).await.unwrap();
    let catalog = pqflow(&p, &["catalog"]);
    assert!(catalog.status.success(), "{catalog:?}");
    let text = String::from_utf8(catalog.stdout).unwrap();
    assert!(text.contains("net(gross, 0.19) AS net"), "{text}");
    // The lineage sees through it.
    let catalog: serde_json::Value = serde_json::from_str(&text).unwrap();
    let bills = catalog["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == "bills");
    assert!(
        bills.unwrap()["columns"][1].to_string().contains("gross"),
        "{text}"
    );
}
