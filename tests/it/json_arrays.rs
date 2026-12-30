//! JSON files that are one array instead of a line for each row.

use crate::common::fake_store::FakeStore;
use crate::common::{ids, TempProject};
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::sync::Arc;

/// A project whose source `t` is `source`, and whose model `m` is `sql`.
fn project(source: &str, sql: &str, files: &[(&str, &str)]) -> TempProject {
    let p = TempProject::new();
    let config = format!("output_dir = \"out\"\n[sources]\nt = {source}\n");
    p.write("pqflow.toml", &config);
    p.write("models/m.sql", sql);
    for (file, text) in files {
        let path = p.path().join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    p
}

async fn run(p: &TempProject) -> anyhow::Result<Vec<i64>> {
    let loaded = load_project(p.path())?;
    runner::run_with(&Work::on(&loaded), &RunOptions::default()).await?;
    Ok(ids(&p.path().join("out/m.parquet")).await)
}

async fn run_error(p: &TempProject) -> String {
    format!("{:#}", run(p).await.unwrap_err())
}

const FILE: &str = "\"data/t.json\"";
const FOLDER: &str = "{ path = \"data/t\", format = \"json\" }";

#[tokio::test]
async fn an_array_is_read_like_lines() {
    let array = "\n[{\"id\": 1, \"reason\": \"a, ]\"},\n {\"id\": 2, \"items\": [{\"n\": 5}, {\"n\": 6}]}]\n";
    let pretty = "[\n  {\n    \"id\": 1,\n    \"reason\": \"a, ]\"\n  },\n  {\n    \"id\": 2,\n    \
                  \"items\": [\n      {\n        \"n\": 5\n      },\n      {\"n\": 6}\n    ]\n  }\n]";
    let sql = "SELECT id FROM t WHERE reason = 'a, ]' OR items[2]['n'] = 6";
    for text in [array, pretty] {
        let one = project(FILE, sql, &[("data/t.json", text)]);
        assert_eq!(run(&one).await.unwrap(), [1, 2], "{text}");
        let folder = project(FOLDER, sql, &[("data/t/a.json", text)]);
        assert_eq!(run(&folder).await.unwrap(), [1, 2], "{text}");
    }
}

#[tokio::test]
async fn a_folder_of_arrays_matches_the_columns_by_name() {
    let files = [
        ("data/t/a.json", "[{\"id\": 1, \"n\": 1}]"),
        ("data/t/b.json", "[]"),
        (
            "data/t/c.json",
            "[{\"n\": 2.5, \"new\": \"x\", \"id\": 2}, {\"id\": 3}]",
        ),
    ];
    let sql = "SELECT id FROM t WHERE n > 0.5 OR new IS NULL";
    assert_eq!(run(&project(FOLDER, sql, &files)).await.unwrap(), [1, 2, 3]);
    let named = "{ path = \"data/t\", format = \"json\", file_name = \"file\" }";
    let sql = "SELECT id FROM t WHERE file = 'c.json'";
    assert_eq!(run(&project(named, sql, &files)).await.unwrap(), [2, 3]);
}

#[tokio::test]
async fn rows_that_would_be_lost_are_an_error() {
    for (text, expected) in [
        (
            "[{\"id\": 1}]\n[{\"id\": 2}]\n",
            "more after the end of the JSON array",
        ),
        (
            "[{\"id\": 1}]{\"id\": 2}",
            "more after the end of the JSON array",
        ),
        (
            "[{\"id\": 1},",
            "the JSON array has no end; the file may be cut off",
        ),
        (
            "[{\"id\": 1}",
            "the JSON array has no end; the file may be cut off",
        ),
        ("[1, 2]", "Expected JSON record to be an object"),
    ] {
        let one = project(FILE, "SELECT id FROM t", &[("data/t.json", text)]);
        let folder = project(FOLDER, "SELECT id FROM t", &[("data/t/a.json", text)]);
        for (p, file) in [(one, "data/t.json"), (folder, "data/t/a.json")] {
            let error = run_error(&p).await;
            assert!(error.contains(expected), "{text}: {error}");
            assert!(error.contains(file), "{text}: {error}");
        }
    }
}

#[tokio::test]
async fn a_folder_has_one_kind_of_files() {
    let files = [
        ("data/t/a.json", "{\"id\": 1}\n"),
        ("data/t/b.json", "[{\"id\": 2}]"),
    ];
    let error = run_error(&project(FOLDER, "SELECT id FROM t", &files)).await;
    assert!(error.contains("has files of two kinds: "), "{error}");
    assert!(error.contains("data/t/b.json is one JSON array"), "{error}");
    assert!(
        error.contains("data/t/a.json has a line for each row"),
        "{error}"
    );
}

/// DataFusion splits files of more than 10 MB, and refuses that for an array.
#[tokio::test]
async fn large_arrays_are_read() {
    let rows = |ids: std::ops::Range<i64>| {
        let text = "x".repeat(60);
        let rows = ids.map(|id| format!("{{\"id\": {id}, \"text\": \"{text}\"}}"));
        format!("[{}]", rows.collect::<Vec<_>>().join(","))
    };
    let sql = "SELECT count(DISTINCT id) AS id FROM t";
    let whole = rows(0..160_000);
    assert!(whole.len() > 11 << 20);
    let one = project(FILE, sql, &[("data/t.json", &whole)]);
    assert_eq!(run(&one).await.unwrap(), [160_000]);
    let (first, second) = (rows(0..80_000), rows(80_000..160_000));
    let files = [("data/t/a.json", &*first), ("data/t/b.json", &*second)];
    assert_eq!(run(&project(FOLDER, sql, &files)).await.unwrap(), [160_000]);

    let store = FakeStore::default();
    let path = ObjectPath::from("t.json");
    store.put(&path, whole.into_bytes().into()).await.unwrap();
    use_store(Scheme::S3, "large-json-array", Arc::new(store));
    let remote = project("\"s3://large-json-array/t.json\"", sql, &[]);
    assert_eq!(run(&remote).await.unwrap(), [160_000]);
}
