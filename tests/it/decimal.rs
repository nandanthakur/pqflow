use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::internals::{gen, load_project, runner};

const TOML: &str = r#"
output_dir = "out"
[sources]
orders = "data/orders.parquet"
customers = "data/customers.parquet"
"#;

/// The sample data and the project's own staging and revenue models.
async fn project() -> TempProject {
    let project = TempProject::new();
    gen::generate(project.path(), 500, 20).await.unwrap();
    project.write("pqflow.toml", TOML);
    project.write(
        "models/stg_orders.sql",
        include_str!("../../models/stg_orders.sql"),
    );
    project.write(
        "models/customer_revenue.sql",
        include_str!("../../models/customer_revenue.sql"),
    );
    let (cfg, dag) = load_project(project.path()).unwrap();
    runner::run(project.path(), &cfg, &dag, None).await.unwrap();
    project
}

/// One string per row of a single-column query over the given Parquet files.
async fn strings(project: &TempProject, tables: &[(&str, &str)], sql: &str) -> Vec<String> {
    let ctx = SessionContext::new();
    for (name, rel) in tables {
        let path = project.path().join(rel);
        ctx.register_parquet(*name, path.to_str().unwrap(), ParquetReadOptions::default())
            .await
            .unwrap();
    }
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows())
                .map(|i| array_value_to_string(b.column(0), i).unwrap())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn money_columns_are_decimal() {
    let project = project().await;
    let types = strings(
        &project,
        &[
            ("orders", "data/orders.parquet"),
            ("stg", "out/stg_orders.parquet"),
            ("rev", "out/customer_revenue.parquet"),
        ],
        "SELECT arrow_typeof(amount) FROM (SELECT amount FROM orders LIMIT 1) \
         UNION ALL SELECT arrow_typeof(amount) FROM (SELECT amount FROM stg LIMIT 1) \
         UNION ALL SELECT arrow_typeof(revenue) FROM (SELECT revenue FROM rev LIMIT 1)",
    )
    .await;
    assert_eq!(types.len(), 3);
    for t in types {
        assert!(t.starts_with("Decimal128("), "{t}");
    }
}

#[tokio::test]
async fn revenue_sums_exactly() {
    let project = project().await;
    let tables = [
        ("stg", "out/stg_orders.parquet"),
        ("rev", "out/customer_revenue.parquet"),
    ];
    let totals = strings(
        &project,
        &tables,
        "SELECT CAST(SUM(revenue) AS VARCHAR) FROM rev \
         UNION ALL SELECT CAST(SUM(amount) AS VARCHAR) FROM stg",
    )
    .await;
    assert_eq!(totals[0], totals[1]);

    // Every revenue prints with exactly two decimals: no float noise.
    let revenues = strings(
        &project,
        &tables,
        "SELECT CAST(revenue AS VARCHAR) FROM rev",
    )
    .await;
    assert!(!revenues.is_empty());
    for r in revenues {
        let decimals = r.split('.').nth(1).map_or(0, str::len);
        assert_eq!(decimals, 2, "{r}");
    }
}
