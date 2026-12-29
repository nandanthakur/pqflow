//! A model whose SELECT ends with `ORDER BY` is written in that order, whatever its columns are
//! converted to on the way.

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::prelude::*;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::path::{Path, PathBuf};

const ROWS: usize = 100_000;
/// The order of the rows was lost in most builds, not in each.
const BUILDS: usize = 3;

/// A source of `ROWS` rows whose columns all sort as `n` does, in several row groups that aren't
/// sorted. `text`, `bytes`, `at` and `tags` are converted when a model is written.
async fn project(model: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n",
    );
    project.write("models/m.sql", model);
    std::fs::create_dir_all(project.path().join("data")).unwrap();
    let sql = format!(
        "COPY (SELECT n, n % 2 AS half, text, arrow_cast(text, 'Binary') AS bytes, \
         to_timestamp_seconds(n) AS at, make_array(text) AS tags \
         FROM (SELECT n, lpad(CAST(n AS VARCHAR), 8, '0') AS text \
         FROM (SELECT (value * 7919) % {ROWS} AS n FROM range(0, {ROWS})))) TO '{}' \
         STORED AS PARQUET OPTIONS ('format.max_row_group_size' 20000)",
        project.path().join("data/src.parquet").display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    project
}

fn parquet_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(parquet_files(&path));
        } else if path.extension().is_some_and(|e| e == "parquet") {
            files.push(path);
        }
    }
    files
}

/// The column `name` of one file, from its first row to its last.
fn column(file: &Path, name: &str) -> Vec<String> {
    let file = std::fs::File::open(file).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    reader
        .build()
        .unwrap()
        .flat_map(|batch| {
            let batch = batch.unwrap();
            let column = batch.column_by_name(name).unwrap();
            (0..batch.num_rows())
                .map(|row| array_value_to_string(column, row).unwrap())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Builds `model` several times, and checks that it has `rows` rows, sorted by `text` in each of
/// its files.
async fn assert_sorted(model: &str, rows: usize, descending: bool) {
    let project = project(model).await;
    for build in 1..=BUILDS {
        let _ = std::fs::remove_dir_all(project.path().join("out"));
        let loaded = load_project(project.path()).unwrap();
        runner::run_with(&Work::on(&loaded), &RunOptions::default())
            .await
            .unwrap_or_else(|e| panic!("{model}: {e:?}"));
        let mut written = 0;
        for file in parquet_files(&project.path().join("out")) {
            let texts = column(&file, "text");
            written += texts.len();
            let unsorted = texts
                .windows(2)
                .filter(|w| w[0] != w[1] && (w[0] < w[1]) == descending)
                .count();
            assert_eq!(unsorted, 0, "build {build} of {model}: {}", file.display());
        }
        assert_eq!(written, rows, "build {build} of {model}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_keeps_the_order_of_a_text_column() {
    assert_sorted("SELECT n, text FROM src ORDER BY text", ROWS, false).await;
    assert_sorted("SELECT n, text FROM src ORDER BY text DESC", ROWS, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_keeps_the_order_of_each_type_that_is_converted() {
    for key in ["n", "bytes", "at", "tags"] {
        let model = format!("SELECT text, {key} FROM src ORDER BY {key}");
        assert_sorted(&model, ROWS, false).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_keeps_an_order_that_its_columns_do_not_show() {
    // By a column that isn't selected, by an expression, and by one under another name.
    for select in [
        "SELECT text FROM src ORDER BY n",
        "SELECT text, at FROM src ORDER BY upper(text), n + 1",
        "SELECT upper(text) AS text, n FROM src ORDER BY 1",
        "SELECT text, count(*) AS rows FROM src GROUP BY text ORDER BY text",
    ] {
        assert_sorted(select, ROWS, false).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_keeps_the_order_under_a_limit() {
    for (key, limit, rows) in [
        ("text", "LIMIT 60000", 60_000),
        ("text", "LIMIT 60000 OFFSET 10000", 60_000),
        ("n", "LIMIT 60000 OFFSET 10000", 60_000),
        ("n", "OFFSET 10000", 90_000),
    ] {
        let model = format!("SELECT text FROM src ORDER BY {key} {limit}");
        assert_sorted(&model, rows, false).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_file_of_a_folder_keeps_the_order() {
    for header in [
        "-- pqflow: partition_by=half\n",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n-- pqflow: partition_by=half\n",
    ] {
        let model = format!("{header}SELECT n, text, half FROM src ORDER BY text");
        assert_sorted(&model, ROWS, false).await;
    }
}
