//! A folder in remote storage as a source, in each format, whether its files agree or not.

use crate::common::fake_store::FakeStore;
use crate::common::{arrow_file, ids, TempProject};
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::{checks, load_project, runner, Loaded, Work};
use pqflow::{Project, RunOptions};
use std::sync::Arc;
use std::time::SystemTime;

/// The ids that a model reads from a bucket with `files` in the folder `data`.
async fn read(format: &str, files: &[(&str, Vec<u8>)]) -> Vec<i64> {
    read_with("", format, files).await
}

async fn read_with(keys: &str, format: &str, files: &[(&str, Vec<u8>)]) -> Vec<i64> {
    let bucket = format!("folder-{format}-{}", files[0].0.replace('.', "-"));
    let store = FakeStore::default();
    for (name, bytes) in files {
        let path = ObjectPath::from(format!("data/{name}"));
        store.put(&path, bytes.clone().into()).await.unwrap();
    }
    use_store(Scheme::S3, &bucket, Arc::new(store));
    let p = TempProject::new();
    let source = format!("{{ path = \"s3://{bucket}/data\", format = \"{format}\"{keys} }}");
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

#[tokio::test]
async fn files_of_a_pattern() {
    let keys = ", files = \"bill-*\"";
    for second in ["id\n2\n", "n,id\n1,2\n"] {
        let files = [
            ("bill-1.txt", "id\n1\n".into()),
            ("x y/bill-2", second.into()),
            ("notes.csv", "id\n3\n".into()),
        ];
        assert_eq!(read_with(keys, "csv", &files).await, [1, 2]);
    }
}

/// Whether a run builds the model, and whether the source is fresh.
async fn state_of(loaded: &Loaded) -> (bool, bool) {
    let outcomes = checks::run_freshness(loaded, SystemTime::now()).await;
    let options = runner::RunOptions {
        skip_up_to_date: true,
        ..Default::default()
    };
    let stats = runner::run_with(&Work::on(loaded), &options).await;
    // Without a file to read, the run fails.
    let is_built = stats.is_ok_and(|stats| !stats.is_empty());
    (is_built, outcomes.unwrap()[0].passed())
}

#[tokio::test]
async fn objects_that_are_not_read_count_for_nothing() {
    let store = Arc::new(FakeStore::default());
    use_store(Scheme::S3, "folder-others", store.clone());
    let put = |name: &str, text: &'static str| {
        let (store, path) = (Arc::clone(&store), ObjectPath::from(name));
        async move { store.put(&path, text.into()).await.unwrap() }
    };
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\n\
         t = { path = \"s3://folder-others/data\", format = \"csv\", freshness = \"24h\" }\n",
    );
    p.write("models/m.sql", "SELECT id FROM t");
    let loaded = load_project(p.path()).unwrap();

    put("data/notes.txt", "x").await;
    assert_eq!(state_of(&loaded).await, (false, false));
    put("data/a.csv", "id\n1\n").await;
    assert_eq!(state_of(&loaded).await, (true, true));
    put("data/notes.txt", "longer").await;
    put("data/_old/a.csv", "id\n2\n").await;
    assert_eq!(state_of(&loaded).await, (false, true));
    put("data/x/a.csv", "id\n3\n").await;
    assert_eq!(state_of(&loaded).await, (true, true));
}
