//! Partition values that differ only by case: two partitions, or an error that keeps
//! the old output where the file system has one directory for both.

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use object_store::memory::InMemory;
use pqflow::internals::event::Events;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::{compact, load_project, runner};
use std::path::Path;
use std::sync::Arc;

/// `id` and the partition columns `c` and `d`: row 1 has `a` and `x`, row 2 `A` and `y`,
/// row 3 `b` and `x`.
const MODEL: &str = "SELECT id, CASE id WHEN 1 THEN 'a' WHEN 2 THEN 'A' ELSE 'b' END AS c, \
                     CASE id WHEN 2 THEN 'y' ELSE 'x' END AS d FROM one";
const APPEND: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=id\n";

fn project(output_dir: &str, header: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"{output_dir}\"\n[sources]\none = \"one.csv\"\n"),
    );
    p.write("models/m.sql", &format!("{header}{MODEL}"));
    p
}

fn set_ids(p: &TempProject, ids: &[i64]) {
    let lines: String = ids.iter().map(|id| format!("{id},0\n")).collect();
    p.write("one.csv", &format!("id,v\n{lines}"));
}

async fn run(p: &TempProject) -> anyhow::Result<()> {
    let (cfg, dag) = load_project(p.path())?;
    runner::run(p.path(), &cfg, &dag, None).await?;
    Ok(())
}

/// Each row of the output as `id|c|d`.
async fn rows(p: &TempProject) -> Vec<String> {
    let (cfg, dag) = load_project(p.path()).unwrap();
    let ctx = runner::context_with_models(p.path(), &cfg, &dag)
        .await
        .unwrap();
    let sql = "SELECT concat_ws('|', id, c, d) FROM m ORDER BY id";
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let text = |b: &datafusion::arrow::array::RecordBatch, row| {
        array_value_to_string(b.column(0), row).unwrap()
    };
    batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows())
                .map(|row| text(b, row))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn ignores_case(dir: &Path) -> bool {
    std::fs::write(dir.join("case-probe"), "").unwrap();
    dir.join("CASE-PROBE").exists()
}

/// Run with `ids`, whose rows need the partitions `a` and `A`. On a disk that ignores
/// case the run fails and the output still has the rows `before`.
async fn check_run(p: &TempProject, ids: &[i64], before: &[&str], after: &[&str]) {
    set_ids(p, ids);
    let result = run(p).await;
    if !ignores_case(p.path()) {
        result.unwrap();
        assert_eq!(rows(p).await, after);
        return;
    }
    let error = format!("{:#}", result.unwrap_err());
    for part in ["model 'm'", "'c'", "'a'", "'A'", "ignores case"] {
        assert!(error.contains(part), "{part}: {error}");
    }
    assert_eq!(rows(p).await, before);
    assert!(!p.path().join("out/.m.staging").exists());
}

#[tokio::test]
async fn a_rebuild_never_merges_two_values() {
    for header in [
        "-- pqflow: partition_by=c\n",
        "-- pqflow: partition_by=c,d\n",
        "-- pqflow: partition_by=c\n-- pqflow: target_rows_per_file=1\n",
    ] {
        let p = project("out", header);
        set_ids(&p, &[1, 3]);
        run(&p).await.unwrap();
        check_run(
            &p,
            &[1, 2, 3],
            &["1|a|x", "3|b|x"],
            &["1|a|x", "2|A|y", "3|b|x"],
        )
        .await;
    }
}

#[tokio::test]
async fn an_append_never_joins_the_partition_of_another_value() {
    for columns in ["c", "c,d"] {
        let p = project(
            "out",
            &format!("{APPEND}-- pqflow: partition_by={columns}\n"),
        );
        set_ids(&p, &[1]);
        run(&p).await.unwrap();
        check_run(&p, &[1, 2], &["1|a|x"], &["1|a|x", "2|A|y"]).await;
    }
}

#[tokio::test]
async fn values_in_different_parents_are_written() {
    let p = project("out", "-- pqflow: partition_by=d,c\n");
    set_ids(&p, &[1, 2, 3]);
    run(&p).await.unwrap();
    assert_eq!(rows(&p).await, ["1|a|x", "2|A|y", "3|b|x"]);
}

#[tokio::test]
async fn a_rebuild_may_change_the_case_of_a_value() {
    let p = project("out", "-- pqflow: partition_by=c\n");
    set_ids(&p, &[1]);
    run(&p).await.unwrap();
    set_ids(&p, &[2]);
    run(&p).await.unwrap();
    assert_eq!(rows(&p).await, ["2|A|y"]);
}

#[tokio::test]
async fn remote_storage_keeps_both_values() {
    use_store(Scheme::S3, "partition-case", Arc::new(InMemory::new()));
    let header = format!("{APPEND}-- pqflow: partition_by=c\n");
    let p = project("s3://partition-case/out", &header);
    set_ids(&p, &[1, 2]);
    run(&p).await.unwrap();
    assert_eq!(rows(&p).await, ["1|a|x", "2|A|y"]);

    set_ids(&p, &[1, 2, 3]);
    run(&p).await.unwrap();
    let (cfg, dag) = load_project(p.path()).unwrap();
    compact::compact(p.path(), &cfg, &dag, None, &Events::default())
        .await
        .unwrap();
    assert_eq!(rows(&p).await, ["1|a|x", "2|A|y", "3|b|x"]);
}
