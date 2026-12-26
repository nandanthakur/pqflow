//! Arrow sources on object storage. arrow-rs pads a file's header to 64 bytes,
//! which DataFusion's own schema inference can't read from a remote store.
//! Against an in-memory store.

use crate::common::{arrow_file, arrow_stream, ids, TempProject};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::ipc::writer::FileWriter;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{catalog, load_project};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

/// A project whose model `m` copies the source `t`: `path` in a bucket that
/// holds `files`.
async fn project(path: &str, files: &[(&str, Vec<u8>)]) -> TempProject {
    project_on(Scheme::S3, path, files).await
}

async fn project_on(scheme: Scheme, path: &str, files: &[(&str, Vec<u8>)]) -> TempProject {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let bucket = format!("arrow-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for (key, body) in files {
        let key = ObjectPath::from(*key);
        store.put(&key, body.clone().into()).await.unwrap();
    }
    use_store(scheme, &bucket, store);
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\n\
             t = {{ path = \"{}://{bucket}/{path}\", format = \"arrow\" }}\n",
            scheme.as_str()
        ),
    );
    project.write("models/m.sql", "SELECT * FROM t");
    project
}

async fn try_run(project: &TempProject) -> anyhow::Result<()> {
    let (cfg, dag) = load_project(project.path())?;
    runner::run_with(project.path(), &cfg, &dag, &RunOptions::default()).await?;
    Ok(())
}

async fn output_ids(project: &TempProject) -> Vec<i64> {
    try_run(project).await.unwrap();
    ids(&project.path().join("out/m.parquet")).await
}

#[tokio::test]
async fn reads_a_file_with_either_padding() {
    for alignment in [8, 64] {
        let p = project("t.arrow", &[("t.arrow", arrow_file(alignment, 1..4))]).await;
        assert_eq!(output_ids(&p).await, [1, 2, 3], "{alignment}");
    }
}

#[tokio::test]
async fn reads_a_folder_whose_files_agree() {
    let files = [
        ("t/a.arrow", arrow_file(64, 1..3)),
        ("t/b.arrow", arrow_file(8, 3..5)),
        ("t/notes.txt", b"not arrow".to_vec()),
    ];
    let p = project("t", &files).await;
    assert_eq!(output_ids(&p).await, [1, 2, 3, 4]);
}

#[tokio::test]
async fn reads_the_stream_format() {
    let p = project("t.arrow", &[("t.arrow", arrow_stream(1..4))]).await;
    assert_eq!(output_ids(&p).await, [1, 2, 3]);
}

/// Above 10 MB DataFusion splits a file and reads its parts in parallel.
#[tokio::test]
async fn reads_every_row_of_a_file_big_enough_to_split() {
    let body = arrow_file(64, 0..400_000);
    assert!(body.len() > 10 * 1024 * 1024, "{}", body.len());
    let p = project("t.arrow", &[("t.arrow", body)]).await;
    assert_eq!(output_ids(&p).await, (0..400_000).collect::<Vec<_>>());
}

/// Reading part of an Arrow file takes a range request Azure refuses. The
/// in-memory store doesn't, so this looks at the plan.
#[tokio::test]
async fn a_big_file_on_azure_is_not_split() {
    let files = [("t.arrow", arrow_file(64, 0..400_000))];
    let mut scans = Vec::new();
    for scheme in [Scheme::S3, Scheme::Azure] {
        let p = project_on(scheme, "t.arrow", &files).await;
        let (cfg, dag) = load_project(p.path()).unwrap();
        let plan = runner::explain(p.path(), &cfg, &dag, "m").await.unwrap();
        // A part of a file is printed as `<path>:<start>..<end>`.
        scans.push(plan.contains("t.arrow:0.."));
        assert_eq!(output_ids(&p).await.len(), 400_000);
    }
    let has_cores = std::thread::available_parallelism().unwrap().get() > 1;
    assert_eq!(scans, [has_cores, false]);
}

/// The footer is longer than the part of the file that is read first.
#[tokio::test]
async fn reads_a_file_with_thousands_of_columns() {
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let columns = (0..3000).map(|i| (format!("column_{i:04}"), ids.clone()));
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let mut writer = FileWriter::try_new(Vec::new(), &batch.schema()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    let p = project("t.arrow", &[("t.arrow", writer.into_inner().unwrap())]).await;
    p.write("models/m.sql", "SELECT column_2999 AS id FROM t");
    assert_eq!(output_ids(&p).await, [1, 2]);
}

#[tokio::test]
async fn catalog_lists_the_columns() {
    let p = project("t.arrow", &[("t.arrow", arrow_file(64, 1..4))]).await;
    let (cfg, dag) = load_project(p.path()).unwrap();
    let json = catalog::catalog(p.path(), &cfg, &dag).await.unwrap();
    let json = serde_json::to_string(&json).unwrap();
    assert!(json.contains("\"label\""), "{json}");
}

#[tokio::test]
async fn a_truncated_file_fails_and_names_the_source() {
    let mut body = arrow_file(64, 1..4);
    body.truncate(body.len() / 2);
    let p = project("t.arrow", &[("t.arrow", body)]).await;
    let error = format!("{:#}", try_run(&p).await.unwrap_err());
    assert!(
        error.contains("source 't'") && error.contains("t.arrow"),
        "{error}"
    );
}
