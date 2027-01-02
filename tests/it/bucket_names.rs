//! Names in a bucket with letters that aren't ASCII: what pqflow writes is where DataFusion reads it.

use crate::common::{fake_store::FakeStore, TempProject};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::location::{use_store, Scheme};
use pqflow::{Project, RunOptions};
use std::sync::Arc;
use std::time::Duration;

const ROWS: &str = "id,city\n1,Köln\n2,Ulm\n";

/// The names of the objects in the bucket, sorted, without those of pqflow's own.
async fn objects(store: &FakeStore) -> Vec<String> {
    let listed = store.list_with_delimiter(None).await.unwrap();
    let mut names = Vec::new();
    let mut folders = listed.common_prefixes;
    while let Some(folder) = folders.pop() {
        let listed = store.list_with_delimiter(Some(&folder)).await.unwrap();
        folders.extend(listed.common_prefixes);
        names.extend(listed.objects.iter().map(|o| o.location.to_string()));
    }
    names.retain(|name| !name.contains("/."));
    names.sort();
    names
}

#[tokio::test]
async fn a_published_file_and_an_output_are_there_under_their_names() {
    let store = Arc::new(FakeStore::slow(Duration::ZERO));
    use_store(Scheme::S3, "bucket-names", store.clone());
    let p = TempProject::new();
    p.write("t.csv", ROWS);
    p.write(
        "pqflow.toml",
        "output_dir = \"s3://bucket-names/Büro\"\n[sources]\nt = \"t.csv\"\n\
         [models.m]\npublish = { type = \"file\", path = \"s3://bucket-names/für/Köln.csv\" }\n",
    );
    p.write("models/m.sql", "SELECT * FROM t ORDER BY id");
    p.write("models/n.sql", "SELECT count(*) AS n FROM m");
    for _ in 0..2 {
        let project = Project::load(p.path()).unwrap();
        project.run(&RunOptions::default()).await.unwrap();
        assert_eq!(
            objects(&store).await,
            ["Büro/m.parquet", "Büro/n.parquet", "für/Köln.csv"]
        );
        p.write("t.csv", &format!("{ROWS}3,Graz\n"));
    }
    let file = ObjectPath::parse("für/Köln.csv").unwrap();
    let text = store.get(&file).await.unwrap().bytes().await.unwrap();
    assert_eq!(text, format!("{ROWS}3,Graz\n"));
}
