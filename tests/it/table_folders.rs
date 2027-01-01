//! A source folder that is a Delta or Iceberg table is refused: its files also have the rows
//! that were changed or deleted, and only the table's own log says which files count.

use crate::common::fake_store::FakeStore;
use crate::common::{arrow_file, ids, TempProject};
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::{Project, RunOptions};
use std::sync::Arc;

const DELTA_LOG: &str = "_delta_log/00000000000000000000.json";
const ICEBERG_LIST: &str = "metadata/00001-5f2a.metadata.json";

/// A project whose model has the ids of the source `stock`, CSV at `path` with `options`.
fn project(path: &str, options: &str) -> TempProject {
    let p = TempProject::new();
    let source = format!("{{ path = \"{path}\", format = \"csv\"{options} }}");
    let config = format!("output_dir = \"out\"\n[sources]\nstock = {source}\n");
    p.write("pqflow.toml", &config);
    p.write("models/m.sql", "SELECT CAST(id AS BIGINT) AS id FROM stock");
    p
}

fn save(p: &TempProject, path: &str, text: &str) {
    let path = p.path().join("data").join(path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

/// `project` of the folder `data` with the CSV files `read`, and `others`.
fn folder(options: &str, read: &[&str], others: &[&str]) -> TempProject {
    let p = project("data", options);
    for (i, file) in read.iter().enumerate() {
        save(&p, file, &format!("id\n{}\n", i + 1));
    }
    for file in others {
        save(&p, file, "{}\n");
    }
    p
}

async fn run(p: &TempProject) -> Result<Vec<i64>, String> {
    let project = Project::load(p.path()).unwrap();
    match project.run(&RunOptions::default()).await {
        Ok(_) => Ok(ids(&p.path().join("out/m.parquet")).await),
        Err(e) => Err(format!("{e:#}")),
    }
}

fn assert_refused(result: Result<Vec<i64>, String>, parts: &[&str]) {
    let error = result.expect_err("the folder is a table");
    for part in ["source 'stock'", "all_files = true"].iter().chain(parts) {
        assert!(error.contains(part), "no {part:?} in: {error}");
    }
}

#[tokio::test]
async fn a_delta_table_is_refused() {
    for files in [&["a.csv", "b.csv"][..], &["country=DE/a.csv"]] {
        let p = folder("", files, &[DELTA_LOG]);
        let result = run(&p).await;
        let is_plain = result.as_ref().is_err_and(|e| !e.contains("file:"));
        assert!(is_plain, "{result:?}");
        assert_refused(result, &["/data is a Delta table", "_delta_log"]);
    }
}

#[tokio::test]
async fn an_iceberg_table_is_refused() {
    for list in [ICEBERG_LIST, "metadata/v2.metadata.json.gz"] {
        let p = folder("", &["data/a.csv"], &[list]);
        assert_refused(run(&p).await, &["/data is an Iceberg table", "issues/243"]);
    }
}

#[tokio::test]
async fn every_way_to_open_a_folder_refuses() {
    let options = [
        ", compression = \"none\"",
        ", encoding = \"latin-1\"",
        ", file_name = \"file\"",
        ", has_header = false",
    ];
    for options in options {
        let p = folder(options, &["a.csv", "b.csv"], &[DELTA_LOG]);
        assert_refused(run(&p).await, &["Delta"]);
    }
    for format in ["parquet", "arrow", "json", "excel"] {
        let p = folder("", &[], &[DELTA_LOG]);
        let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
        p.write("pqflow.toml", &config.replace("csv", format));
        let extension = if format == "excel" { "xlsx" } else { format };
        let file = p.path().join(format!("data/a.{extension}"));
        std::fs::write(file, arrow_file(8, 1..2)).unwrap();
        assert_refused(run(&p).await, &["Delta"]);
    }
}

#[tokio::test]
async fn a_table_below_the_folder_is_refused_when_its_files_are_read() {
    let p = folder(
        "",
        &["a.csv", "x/stock/b.csv"],
        &["x/stock/_delta_log/0.json"],
    );
    assert_refused(run(&p).await, &["/data/x/stock is a Delta table"]);

    let p = folder("", &["a.csv"], &["x/b.parquet", "x/_delta_log/0.json"]);
    assert_eq!(run(&p).await.unwrap(), [1], "a table of another format");
    let p = folder("", &["a.csv"], &["_old/b.csv", "_old/_delta_log/0.json"]);
    assert_eq!(run(&p).await.unwrap(), [1], "a folder that is left out");
}

#[tokio::test]
async fn a_folder_with_such_a_name_is_no_table() {
    for other in ["metadata/notes.json", "x.metadata.json", "_delta_log"] {
        let p = folder("", &["a.csv", "metadata/b.csv"], &[other]);
        assert_eq!(run(&p).await.unwrap(), [1, 2], "{other}");
    }
}

#[tokio::test]
async fn all_files_reads_a_table_as_a_folder() {
    for list in [DELTA_LOG, ICEBERG_LIST] {
        let p = folder(", all_files = true", &["a.csv", "b.csv"], &[list]);
        assert_eq!(run(&p).await.unwrap(), [1, 2], "{list}");
        let p = folder(", all_files = false", &["a.csv", "b.csv"], &[list]);
        assert_refused(run(&p).await, &[]);
    }
}

#[tokio::test]
async fn a_table_in_a_bucket_is_refused() {
    let store = FakeStore::default();
    for (name, text) in [("a.csv", "id\n1\n"), (DELTA_LOG, "{}\n")] {
        let path = ObjectPath::from(format!("data/{name}"));
        store.put(&path, text.into()).await.unwrap();
    }
    use_store(Scheme::S3, "table-folder", Arc::new(store));
    let p = project("s3://table-folder/data", "");
    let parts = ["s3://table-folder/data is a Delta table"];
    assert_refused(run(&p).await, &parts);
}
