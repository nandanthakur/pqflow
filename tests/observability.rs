mod common;

use common::TempProject;
use pqflow::location::Location;
use pqflow::report::{disk_size, duration, human_bytes, summary, thousands, ModelStats};
use pqflow::runner::{self, RunOptions};
use pqflow::{dag::Selector, gen, load_project};
use std::path::PathBuf;
use std::time::Duration;

#[test]
fn formats_thousands() {
    for (n, expected) in [
        (0, "0"),
        (999, "999"),
        (1_000, "1,000"),
        (99_006, "99,006"),
        (1_234_567, "1,234,567"),
    ] {
        assert_eq!(thousands(n), expected);
    }
}

#[test]
fn formats_bytes() {
    for (n, expected) in [
        (0, "0 B"),
        (512, "512 B"),
        (1_024, "1.0 KB"),
        (1_572_864, "1.5 MB"),
        (3 * 1024 * 1024 * 1024, "3.0 GB"),
    ] {
        assert_eq!(human_bytes(n), expected);
    }
}

#[test]
fn formats_durations() {
    assert_eq!(duration(Duration::from_millis(133)), "133ms");
    assert_eq!(duration(Duration::from_millis(1_234)), "1.23s");
}

fn stats(name: &str, rows: u64, total: Option<u64>, bytes: u64, ms: u64) -> ModelStats {
    ModelStats {
        name: name.into(),
        location: Location::Local(PathBuf::from(format!("out/{name}"))),
        rows_written: rows,
        total_rows: total,
        bytes,
        elapsed: Duration::from_millis(ms),
        view: false,
        partitions: None,
        refresh: None,
        cluster: false,
    }
}

#[test]
fn formats_lines_and_summary() {
    assert_eq!(
        stats("stg_orders", 97_994, None, 2_000_000, 133).line(12),
        "✓ stg_orders             97,994 rows     1.9 MB    133ms  -> out/stg_orders"
    );
    assert_eq!(
        stats("inc", 146, Some(1_146), 22_528, 50).line(3),
        "✓ inc    +146 of 1,146 rows    22.0 KB     50ms  -> out/inc"
    );
    let all = [stats("a", 1_000, None, 1_024, 5), stats("b", 6, None, 0, 5)];
    assert_eq!(
        summary(&all, 0, Duration::from_millis(190)),
        "done: 2 models, 1,006 rows written, 1.0 KB, 190ms"
    );
    assert_eq!(
        summary(&all[..1], 0, Duration::from_secs(2)),
        "done: 1 model, 1,000 rows written, 1.0 KB, 2.00s"
    );
}

const TOML: &str = "output_dir = \"out\"\n[sources]\ncustomers = \"data/customers.parquet\"\n";

async fn project() -> TempProject {
    let project = TempProject::new();
    gen::generate(project.path(), 10, 8).await.unwrap();
    project.write("pqflow.toml", TOML);
    project.write("models/all_customers.sql", "SELECT * FROM customers");
    project.write(
        "models/by_country.sql",
        "-- pqflow: partition_by=country\nSELECT customer_id, country FROM all_customers",
    );
    project
}

#[tokio::test]
async fn returns_stats_for_selected_models() {
    let project = project().await;
    let (cfg, dag) = load_project(project.path()).unwrap();

    let all = runner::run(project.path(), &cfg, &dag, None).await.unwrap();
    let names: Vec<&str> = all.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["all_customers", "by_country"]);
    for s in &all {
        assert_eq!(s.rows_written, 8, "{}", s.name);
        assert_eq!(s.total_rows, None);
        let path = s.location.local_path().unwrap();
        assert_eq!(s.bytes, disk_size(path).unwrap());
        assert!(s.bytes > 0);
    }
    // The partitioned model's size covers every partition file.
    assert!(all[1].location.local_path().unwrap().is_dir());

    let picked = dag
        .select(&"by_country".parse::<Selector>().unwrap())
        .unwrap();
    let one = runner::run(project.path(), &cfg, &dag, Some(&picked))
        .await
        .unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].name, "by_country");
}

#[tokio::test]
async fn reports_rows_added_and_total_for_incremental_appends() {
    let project = project().await;
    project.write(
        "models/inc.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=customer_id\n\
         SELECT customer_id, name FROM customers",
    );
    let (cfg, dag) = load_project(project.path()).unwrap();
    let picked = dag.select(&"inc".parse::<Selector>().unwrap()).unwrap();
    let options = RunOptions {
        selected: Some(&picked),
        ..RunOptions::default()
    };

    let first = runner::run_with(project.path(), &cfg, &dag, &options)
        .await
        .unwrap();
    assert_eq!((first[0].rows_written, first[0].total_rows), (8, None));

    gen::generate(project.path(), 10, 11).await.unwrap();
    let second = runner::run_with(project.path(), &cfg, &dag, &options)
        .await
        .unwrap();
    assert_eq!(
        (second[0].rows_written, second[0].total_rows),
        (3, Some(11))
    );
}

#[tokio::test]
async fn explains_a_model() {
    let project = project().await;
    let (cfg, dag) = load_project(project.path()).unwrap();
    runner::run(project.path(), &cfg, &dag, None).await.unwrap();

    let plan = runner::explain(project.path(), &cfg, &dag, "by_country")
        .await
        .unwrap();
    assert!(
        plan.contains("DataSourceExec") || plan.contains("ParquetExec"),
        "{plan}"
    );

    let err = runner::explain(project.path(), &cfg, &dag, "nope")
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "unknown model 'nope'");
}
