use crate::common::TempProject;
use datafusion::prelude::*;
use pqflow::internals::event::Events;
use pqflow::internals::{
    config::Config,
    dag::{Dag, Selector},
    gen, runner,
};
use std::collections::BTreeSet;
use std::time::SystemTime;

const SOURCES: &str = r#"
output_dir = "out"

[sources]
orders    = "data/orders.parquet"
customers = "data/customers.parquet"
"#;

/// Alphabetical order is the reverse of the run order, so this only passes
/// when the runner follows the DAG.
fn write_models(project: &TempProject) {
    project.write(
        "models/a_top.sql",
        "SELECT country, SUM(revenue) AS revenue FROM b_revenue GROUP BY country",
    );
    project.write(
        "models/b_revenue.sql",
        "SELECT c.country, SUM(o.amount) AS revenue
         FROM c_stg o JOIN customers c USING (customer_id) GROUP BY c.country",
    );
    project.write(
        "models/c_stg.sql",
        "SELECT customer_id, amount FROM orders WHERE status <> 'CANCELLED'",
    );
}

async fn row_count(path: &std::path::Path) -> usize {
    let ctx = SessionContext::new();
    let df = ctx
        .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    df.count().await.unwrap()
}

async fn build(project: &TempProject) -> (Config, Dag) {
    gen::generate(project.path(), 200, 8).await.unwrap();
    write_models(project);
    let cfg = Config::load(project.path(), &Events::default()).unwrap();
    let dag = Dag::load(project.path(), &cfg.source_names()).unwrap();
    (cfg, dag)
}

#[tokio::test]
async fn runs_models_in_dependency_order() {
    let project = TempProject::new();
    project.write("pqflow.toml", SOURCES);
    let (cfg, dag) = build(&project).await;

    runner::run(project.path(), &cfg, &dag, None).await.unwrap();

    let out = project.path().join("out");
    for name in ["a_top", "b_revenue", "c_stg"] {
        assert!(
            out.join(format!("{name}.parquet")).exists(),
            "{name} missing"
        );
    }
    // 8 customers spread over 4 countries.
    assert_eq!(row_count(&out.join("a_top.parquet")).await, 4);
}

#[tokio::test]
async fn legacy_order_is_ignored() {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("{SOURCES}\n[models]\norder = [\"a_top\", \"b_revenue\", \"c_stg\"]\n"),
    );
    let (cfg, dag) = build(&project).await;
    assert!(cfg.has_legacy_order());

    runner::run(project.path(), &cfg, &dag, None).await.unwrap();
    assert!(project.path().join("out/a_top.parquet").exists());
}

#[test]
fn renders_dag_in_run_order() {
    let project = TempProject::new();
    project.write("pqflow.toml", SOURCES);
    write_models(&project);
    let cfg = Config::load(project.path(), &Events::default()).unwrap();
    let dag = Dag::load(project.path(), &cfg.source_names()).unwrap();

    assert_eq!(
        runner::render_dag(&dag),
        "c_stg      <- orders (source)\n\
         b_revenue  <- customers (source), c_stg\n\
         a_top      <- b_revenue\n"
    );
}

fn select(dag: &Dag, selector: &str) -> BTreeSet<String> {
    dag.select(&selector.parse::<Selector>().unwrap()).unwrap()
}

fn modified(project: &TempProject, name: &str) -> SystemTime {
    std::fs::metadata(project.path().join(format!("out/{name}.parquet")))
        .unwrap()
        .modified()
        .unwrap()
}

#[tokio::test]
async fn downstream_selection_rebuilds_everything_below() {
    let project = TempProject::new();
    project.write("pqflow.toml", SOURCES);
    let (cfg, dag) = build(&project).await;

    let picked = select(&dag, "c_stg+");
    runner::run(project.path(), &cfg, &dag, Some(&picked))
        .await
        .unwrap();

    for name in ["a_top", "b_revenue", "c_stg"] {
        assert!(project.path().join(format!("out/{name}.parquet")).exists());
    }
}

#[tokio::test]
async fn plain_selection_rebuilds_only_that_model() {
    let project = TempProject::new();
    project.write("pqflow.toml", SOURCES);
    let (cfg, dag) = build(&project).await;
    runner::run(project.path(), &cfg, &dag, None).await.unwrap();
    let before: Vec<_> = ["a_top", "b_revenue", "c_stg"]
        .iter()
        .map(|n| modified(&project, n))
        .collect();

    std::thread::sleep(std::time::Duration::from_millis(20));
    let picked = select(&dag, "a_top");
    runner::run(project.path(), &cfg, &dag, Some(&picked))
        .await
        .unwrap();

    assert!(
        modified(&project, "a_top") > before[0],
        "a_top was not rebuilt"
    );
    assert_eq!(modified(&project, "b_revenue"), before[1]);
    assert_eq!(modified(&project, "c_stg"), before[2]);
}

#[tokio::test]
async fn missing_upstream_fails_before_running() {
    let project = TempProject::new();
    project.write("pqflow.toml", SOURCES);
    let (cfg, dag) = build(&project).await;

    let picked = select(&dag, "a_top");
    let err = runner::run(project.path(), &cfg, &dag, Some(&picked))
        .await
        .unwrap_err();

    assert_eq!(
        err.to_string(),
        "model 'a_top' reads 'b_revenue', which is not selected and has not been built; \
         try --select +a_top"
    );
    assert!(!project.path().join("out/a_top.parquet").exists());
}

#[tokio::test]
async fn upstream_selection_builds_from_scratch() {
    let project = TempProject::new();
    project.write("pqflow.toml", SOURCES);
    let (cfg, dag) = build(&project).await;

    let picked = select(&dag, "+a_top");
    runner::run(project.path(), &cfg, &dag, Some(&picked))
        .await
        .unwrap();

    assert_eq!(
        row_count(&project.path().join("out/a_top.parquet")).await,
        4
    );
}
