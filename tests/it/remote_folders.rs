//! A folder in remote storage as a source, in each format, whether its files agree or not.

use crate::common::fake_store::FakeStore;
use crate::common::{arrow_file, ids, TempProject};
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::{Project, RunOptions};
use std::sync::Arc;

/// The ids that a model reads from a bucket with `files` in the folder `data`.
async fn read(format: &str, files: &[(&str, Vec<u8>)]) -> Vec<i64> {
    let bucket = format!("folder-{format}-{}", files[0].0.replace('.', "-"));
    let store = FakeStore::default();
    for (name, bytes) in files {
        let path = ObjectPath::from(format!("data/{name}"));
        store.put(&path, bytes.clone().into()).await.unwrap();
    }
    use_store(Scheme::S3, &bucket, Arc::new(store));
    let p = TempProject::new();
    let source = format!("{{ path = \"s3://{bucket}/data\", format = \"{format}\" }}");
    let config = format!("output_dir = \"out\"\n[sources]\nt = {source}\n");
    p.write("pqflow.toml", &config);
    p.write("models/m.sql", "SELECT CAST(id AS BIGINT) AS id FROM t");
    let project = Project::load(p.path()).unwrap();
    project.catalog().await.unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    ids(&p.path().join("out/m.parquet")).await
}

#[tokio::test]
async fn files_that_agree() {
    let csv = [("1.csv", "id\n1\n".into()), ("2.csv", "id\n2\n".into())];
    assert_eq!(read("csv", &csv).await, [1, 2]);
    let json = [
        ("1.json", "{\"id\": 1}\n".into()),
        ("2.json", "{\"id\": 2}\n".into()),
    ];
    assert_eq!(read("json", &json).await, [1, 2]);
    let arrow = [
        ("1.arrow", arrow_file(8, 1..2)),
        ("2.arrow", arrow_file(8, 2..3)),
    ];
    assert_eq!(read("arrow", &arrow).await, [1, 2]);
}

#[tokio::test]
async fn files_that_differ() {
    let csv = [
        ("a.csv", "id,n\n1,1\n".into()),
        ("b.csv", "n,id\n1,2\n".into()),
    ];
    assert_eq!(read("csv", &csv).await, [1, 2]);
    let json = [
        ("a.json", "{\"id\": 1}\n".into()),
        ("b.json", "{\"n\": 1, \"id\": 2}\n".into()),
    ];
    assert_eq!(read("json", &json).await, [1, 2]);
}

#[tokio::test]
async fn files_in_subfolders() {
    let csv = [
        ("top.csv", "id\n1\n".into()),
        ("x y/2.csv", "id\n2\n".into()),
        ("_old/3.csv", "id\n3\n".into()),
    ];
    assert_eq!(read("csv", &csv).await, [1, 2]);
    let json = [
        ("top.json", "{\"id\": 1}\n".into()),
        ("x/2.json", "{\"id\": 2, \"n\": 1}\n".into()),
        ("_old/3.json", "{\"id\": 3}\n".into()),
    ];
    assert_eq!(read("json", &json).await, [1, 2]);
    let arrow = [
        ("top.arrow", arrow_file(8, 1..2)),
        ("x/2.arrow", arrow_file(8, 2..3)),
        ("_old/3.arrow", arrow_file(8, 3..4)),
    ];
    assert_eq!(read("arrow", &arrow).await, [1, 2]);
}
