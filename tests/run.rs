mod common;

use common::TempProject;
use datafusion::prelude::*;
use pqflow::{config::Config, dag::Dag, gen, runner};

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
    let cfg = Config::load(project.path()).unwrap();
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
    let cfg = Config::load(project.path()).unwrap();
    let dag = Dag::load(project.path(), &cfg.source_names()).unwrap();

    assert_eq!(
        runner::render_dag(&dag),
        "c_stg      <- orders (source)\n\
         b_revenue  <- customers (source), c_stg\n\
         a_top      <- b_revenue\n"
    );
}
