//! Sources are opened, and measured, several at the same time, and each once in a run. The
//! errors stay in the project's order, whichever source answers first.

use crate::common::fake_store::FakeStore;
use crate::common::{ids, write_events, TempProject};
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;
use pqflow::connector::{BoxFuture, Opening, Place, Settings, Source, SourceType};
use pqflow::datafusion::catalog::TableProvider;
use pqflow::datafusion::datasource::MemTable;
use pqflow::event::{Event, ModelResult, ModelStatus};
use pqflow::internals::location::{use_store, Scheme};
use pqflow::{Project, RunOptions};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Barrier;

const DELAY: Duration = Duration::from_millis(5);

/// The bucket `name`, whose requests take a while, with the same two events at each of `paths`.
async fn slow_bucket(name: &str, paths: impl IntoIterator<Item = String>) -> Arc<FakeStore> {
    let made = TempProject::new();
    write_events(&made, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    let bytes = std::fs::read(made.path().join("data/events.parquet")).unwrap();
    let store = Arc::new(FakeStore::slow(DELAY));
    for path in paths {
        let rows = bytes.clone().into();
        store.put(&ObjectPath::from(path), rows).await.unwrap();
    }
    use_store(Scheme::S3, name, store.clone());
    store.take_requests();
    store.take_requests_at_once();
    store
}

/// A project with a model `m<n>` for each of `reads`: the name of the source that it reads.
fn project(sources: &[(String, String)], reads: &[&str]) -> TempProject {
    let p = TempProject::new();
    let sources: Vec<String> = (sources.iter())
        .map(|(name, path)| format!("{name} = {path}"))
        .collect();
    let config = format!("output_dir = \"out\"\n[sources]\n{}\n", sources.join("\n"));
    p.write("pqflow.toml", &config);
    for (n, source) in reads.iter().enumerate() {
        let sql = format!("SELECT COUNT(*) AS n FROM {source}");
        p.write(&format!("models/m{n}.sql"), &sql);
    }
    p
}

fn on_s3(bucket: &str, names: &[String]) -> Vec<(String, String)> {
    let path = |name: &String| format!("\"s3://{bucket}/{name}.parquet\"");
    names.iter().map(|n| (n.clone(), path(n))).collect()
}

/// How many models a run builds.
async fn run(p: &TempProject) -> usize {
    let project = Project::load(p.path()).unwrap();
    let report = project.run(&RunOptions::default()).await.unwrap();
    let built = |m: &&ModelResult| m.status == ModelStatus::Built;
    report.models.iter().filter(built).count()
}

#[tokio::test]
async fn eight_sources_are_opened_and_measured_at_a_time() {
    let names: Vec<String> = (0..12).map(|n| format!("s{n}")).collect();
    let bucket = "parallel-sources";
    let store = slow_bucket(bucket, names.iter().map(|n| format!("{n}.parquet"))).await;
    let reads: Vec<&str> = names.iter().map(String::as_str).collect();
    let p = project(&on_s3(bucket, &names), &reads);
    assert_eq!(run(&p).await, 12);
    store.take_requests_at_once();
    // Nothing is built: all that is left is to open them and to see that they are the same.
    assert_eq!(run(&p).await, 0);
    assert_eq!(store.take_requests_at_once(), 8);
}

#[tokio::test]
async fn a_source_that_three_models_read_is_measured_once() {
    let bucket = "one-source";
    let names = ["events".to_string()];
    let store = slow_bucket(bucket, ["events.parquet".to_string()]).await;
    let mut requests = Vec::new();
    for reads in [&["events"][..], &["events"; 3]] {
        let p = project(&on_s3(bucket, &names), reads);
        // Read after another model too, in a later stage.
        p.write("models/last.sql", "SELECT m0.n FROM m0, events");
        assert_eq!(run(&p).await, reads.len() + 1);
        store.take_requests();
        assert_eq!(run(&p).await, 0);
        requests.push(store.take_requests());
    }
    assert_eq!(requests[0], requests[1]);
}

#[tokio::test]
async fn the_files_of_a_folder_are_read_together() {
    let bucket = "parallel-files";
    let files = (0..12).map(|n| format!("events/{n:02}.json"));
    let store = Arc::new(FakeStore::slow(DELAY));
    for (n, path) in files.enumerate() {
        let row = format!("{{\"c{n}\": {n}}}\n");
        store
            .put(&ObjectPath::from(path), row.into())
            .await
            .unwrap();
    }
    use_store(Scheme::S3, bucket, store.clone());
    store.take_requests_at_once();
    let source = format!("{{ path = \"s3://{bucket}/events/\", format = \"json\" }}");
    let p = project(&[("events".into(), source)], &[]);
    p.write("models/all.sql", "SELECT * FROM events");
    let project = Project::load(p.path()).unwrap();
    let catalog = serde_json::to_value(project.catalog().await.unwrap()).unwrap();
    assert_eq!(store.take_requests_at_once(), 8);
    // The columns are still in the order of the files.
    let events = &catalog["sources"][0];
    let columns = events["columns"]
        .as_array()
        .unwrap_or_else(|| panic!("{events}"));
    let names: Vec<&str> = columns
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    let expected: Vec<String> = (0..12).map(|n| format!("c{n}")).collect();
    assert_eq!(names, expected);
}

#[tokio::test]
async fn the_first_of_two_missing_sources_is_named_whichever_answers_first() {
    slow_bucket("slow-and-missing", []).await;
    let sources = [
        ("a".into(), "\"s3://slow-and-missing/a.parquet\"".into()),
        ("b".into(), "\"data/b.parquet\"".into()),
    ];
    let p = project(&sources, &["b", "a"]);
    for _ in 0..3 {
        let project = Project::load(p.path()).unwrap();
        let failed = project.run(&RunOptions::default()).await.unwrap_err();
        let error = format!("{failed:#}");
        assert!(error.contains("source 'a' not found"), "{error}");
    }
}

/// `last` reads the source after `m0` was built, by then with other rows.
#[tokio::test]
async fn a_source_that_changes_during_a_run_is_read_again_by_the_next() {
    let p = project(&[("events".into(), "\"data/events.parquet\"".into())], &[]);
    p.write("models/first.sql", "SELECT id FROM events");
    p.write(
        "models/last.sql",
        "SELECT e.id FROM events e LEFT JOIN first f ON e.id = f.id",
    );
    let data = p.path().join("data");
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK"), (3, 3, "NO")]).await;
    std::fs::rename(data.join("events.parquet"), data.join("later")).unwrap();
    write_events(&p, &[(1, 1, "SE")]).await;
    let replace = move |event| {
        let is_first = matches!(&event, Event::Built(stats) if stats.name == "first");
        if is_first && data.join("later").exists() {
            std::fs::rename(data.join("later"), data.join("events.parquet")).unwrap();
        }
    };
    let loader = Project::loader(p.path()).on_event(replace);
    let project = loader.load().unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    assert_eq!(run(&p).await, 2);
    for model in ["first", "last"] {
        let output = p.path().join(format!("out/{model}.parquet"));
        assert_eq!(ids(&output).await, [1, 2, 3], "{model}");
    }
    assert_eq!(run(&p).await, 0);
}

/// `{ type = "meeting" }`: opens only when another one is being opened at the same time.
struct Meeting(Arc<Barrier>);

struct Seat(Arc<Barrier>);

impl SourceType for Meeting {
    fn name(&self) -> &str {
        "meeting"
    }

    fn parse(&self, settings: &Settings) -> anyhow::Result<Arc<dyn Source>> {
        settings.only(&[])?;
        Ok(Arc::new(Seat(self.0.clone())))
    }
}

impl Source for Seat {
    fn open<'a>(&'a self, _: Opening<'a>) -> BoxFuture<'a, anyhow::Result<Arc<dyn TableProvider>>> {
        Box::pin(async move {
            tokio::time::timeout(Duration::from_secs(10), self.0.wait()).await?;
            let ids = pqflow::datafusion::arrow::array::Int64Array::from(vec![1]);
            let rows = pqflow::datafusion::arrow::array::RecordBatch::try_from_iter([(
                "id",
                Arc::new(ids) as _,
            )])?;
            let table = MemTable::try_new(rows.schema(), vec![vec![rows]])?;
            Ok(Arc::new(table) as Arc<dyn TableProvider>)
        })
    }

    fn place(&self) -> Place {
        Place::Table("room".to_string())
    }

    fn reads_on_open(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn two_sources_that_read_all_their_rows_are_opened_together() {
    let source = |name: &str| (name.to_string(), "{ type = \"meeting\" }".to_string());
    let p = project(&[source("a"), source("b")], &["a", "b", "a"]);
    let both = Arc::new(Barrier::new(2));
    let loader = Project::loader(p.path()).source_type(Meeting(both));
    let project = loader.load().unwrap();
    project.run(&RunOptions::default()).await.unwrap();
}
