//! Remote outputs with a file that the store refuses to copy because of its size (on
//! S3, more than 5 GB): it is sent in parts instead. Against a store in memory whose
//! limit is a few bytes.

use crate::common::fake_store::FakeStore;
use crate::common::{write_events, TempProject};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::location::{register_object_stores, use_store, Location, Scheme};
use pqflow::internals::query::Reader;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

const MB: usize = 1024 * 1024;

/// A project whose output is in a bucket of its own, `large-copies-<name>`: `single` is one
/// file, `parts` a directory with a file for each of three countries.
struct Remote {
    project: TempProject,
    store: Arc<FakeStore>,
}

impl Remote {
    async fn new(name: &str) -> Self {
        Self::on(FakeStore::default(), name).await
    }

    async fn on(store: FakeStore, name: &str) -> Self {
        let store = Arc::new(store);
        let bucket = format!("large-copies-{name}");
        use_store(Scheme::S3, &bucket, store.clone());
        let project = TempProject::new();
        write_events(&project, &[(1, 1, "SE"), (2, 2, "DK"), (3, 3, "NO")]).await;
        project.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"s3://{bucket}/out\"\n[sources]\nevents = \"data/events.parquet\"\n"
            ),
        );
        let remote = Self { project, store };
        remote.write_models(1);
        remote
    }

    fn write_models(&self, factor: u32) {
        self.project.write(
            "models/single.sql",
            &format!("SELECT id * {factor} AS id FROM events"),
        );
        self.project.write(
            "models/parts.sql",
            &format!(
                "-- pqflow: partition_by=country\nSELECT id * {factor} AS id, country FROM events"
            ),
        );
    }

    async fn run(&self, model: &str) -> anyhow::Result<()> {
        let loaded = load_project(self.project.path())?;
        let selected = loaded.dag().select(&model.parse().unwrap()).unwrap();
        let options = RunOptions {
            selected: Some(&selected),
            ..RunOptions::default()
        };
        runner::run_with(&Work::on(&loaded), &options).await?;
        Ok(())
    }

    async fn ids(&self, model: &str) -> String {
        let loaded = load_project(self.project.path()).unwrap();
        let work = Work::on(&loaded);
        let mut reader = Reader::new(&work);
        let ctx = reader
            .context(&BTreeSet::from([model.to_string()]))
            .await
            .unwrap();
        let sql = format!("SELECT id FROM {model} ORDER BY id");
        let rows = ctx.sql(&sql).await.unwrap().collect().await;
        pretty_format_batches(&rows.unwrap()).unwrap().to_string()
    }

    async fn keys(&self) -> Vec<String> {
        let objects: Vec<_> = self.store.list(None).try_collect().await.unwrap();
        objects.iter().map(|o| o.location.to_string()).collect()
    }
}

#[tokio::test]
async fn outputs_with_files_too_large_to_copy_are_built() {
    let remote = Remote::new("built").await;
    remote.store.refuse_copies_over(10);
    for factor in [1, 10] {
        remote.write_models(factor);
        for model in ["single", "parts"] {
            remote.run(model).await.unwrap();
            let ids = remote.ids(model).await;
            for id in 1..=3 {
                assert!(ids.contains(&format!("| {} ", id * factor)), "{ids}");
            }
        }
    }
    assert_eq!(remote.store.take_copies(), 0);
    assert_eq!(remote.store.unfinished_uploads(), 0);
    let keys = remote.keys().await;
    assert!(!keys.iter().any(|key| key.contains("staging")), "{keys:?}");
}

/// Each of them holds eight parts in memory. The store still copies the others by itself.
#[tokio::test]
async fn files_too_large_to_copy_are_sent_one_after_the_other() {
    let remote = Remote::on(FakeStore::slow(Duration::from_millis(2)), "in-turn").await;
    let rows = |ids: Range<i64>, country| ids.map(move |id| (id, 1, country));
    let events: Vec<_> = rows(1..2, "SE")
        .chain(rows(2..3, "DK"))
        .chain(rows(1000..3000, "NO"))
        .chain(rows(3000..5000, "FI"))
        .chain(rows(5000..7000, "IS"))
        .collect();
    write_events(&remote.project, &events).await;
    remote.store.refuse_copies_over(4000);

    remote.run("parts").await.unwrap();

    assert_eq!(remote.store.take_copies(), 2);
    assert_eq!(remote.store.take_uploads_at_once(), 1);
    assert_eq!(remote.store.unfinished_uploads(), 0);
    let ids = remote.ids("parts").await;
    let expected = events.iter().map(|(id, ..)| format!("| {id} "));
    assert!(expected.into_iter().all(|id| ids.contains(&id)));
    assert_eq!(ids.lines().count(), events.len() + 4);
}

#[tokio::test]
async fn an_upload_that_fails_leaves_the_previous_output() {
    let remote = Remote::new("fails").await;
    for model in ["single", "parts"] {
        remote.run(model).await.unwrap();
    }
    remote.write_models(10);
    remote.store.refuse_copies_over(10);
    // `parts` fails at its second file.
    for (model, parts) in [("single", 0), ("parts", 1)] {
        let before = remote.ids(model).await;
        remote.store.fail_after_parts(parts);
        let err = format!("{:#}", remote.run(model).await.unwrap_err());
        assert!(err.contains(&format!("model '{model}'")), "{err}");
        assert!(err.contains("the connection was lost"), "{err}");
        assert!(err.contains("larger than the maximum allowable"), "{err}");
        assert_eq!(remote.ids(model).await, before);
        assert_eq!(remote.store.unfinished_uploads(), 0);
    }

    remote.store.fail_after_parts(u32::MAX);
    for model in ["single", "parts"] {
        remote.run(model).await.unwrap();
        assert!(remote.ids(model).await.contains("| 30 "));
    }
}

/// Bytes that differ from part to part, in more parts than are sent at once.
fn large_object() -> Vec<u8> {
    (0..70 * MB / 4)
        .flat_map(|n| u32::try_from(n).unwrap().to_le_bytes())
        .collect()
}

/// `from` and `to` in a bucket of `store`.
fn two_locations(store: &Arc<FakeStore>, name: &str) -> (SessionContext, Location, Location) {
    let bucket = format!("large-copies-{name}");
    use_store(Scheme::S3, &bucket, store.clone());
    let at = |key| Location::parse(".".as_ref(), &format!("s3://{bucket}/{key}")).unwrap();
    let (from, to) = (at("from"), at("to"));
    let ctx = SessionContext::new();
    register_object_stores(&ctx, [&from]).unwrap();
    (ctx, from, to)
}

#[tokio::test]
async fn a_large_object_keeps_its_bytes_and_is_sent_in_parts() {
    let store = Arc::new(FakeStore::default());
    let (ctx, from, to) = two_locations(&store, "parts");
    let bytes = large_object();
    let key = ObjectPath::from("from");
    store.put(&key, bytes.clone().into()).await.unwrap();
    store.refuse_copies_over(MB as u64);

    from.rename_to(&ctx, &to).await.unwrap();

    let moved = store.get(&ObjectPath::from("to")).await.unwrap();
    assert!(moved.bytes().await.unwrap() == bytes);
    assert!(store.head(&key).await.is_err());
    assert_eq!(store.largest_part(), 8 * MB);
    assert_eq!(store.unfinished_uploads(), 0);
}

#[tokio::test]
async fn a_large_object_whose_upload_fails_halfway_changes_nothing() {
    let store = Arc::new(FakeStore::default());
    let (ctx, from, to) = two_locations(&store, "halfway");
    let (source, target) = (ObjectPath::from("from"), ObjectPath::from("to"));
    store.put(&source, large_object().into()).await.unwrap();
    store.put(&target, b"old".to_vec().into()).await.unwrap();
    store.refuse_copies_over(MB as u64);
    store.fail_after_parts(4);

    let err = from.rename_to(&ctx, &to).await.unwrap_err();
    assert!(format!("{err:#}").contains("the connection was lost"));

    let kept = store.get(&target).await.unwrap().bytes().await.unwrap();
    assert_eq!(kept.as_ref(), b"old");
    assert!(store.head(&source).await.is_ok());
    assert_eq!(store.unfinished_uploads(), 0);
}

/// The answer to another failed copy is the store's, and nothing is sent again.
#[tokio::test]
async fn a_small_object_is_copied_by_the_store() {
    let store = Arc::new(FakeStore::default());
    let (ctx, from, to) = two_locations(&store, "small");
    let key = ObjectPath::from("from");
    store.put(&key, b"rows".to_vec().into()).await.unwrap();
    from.rename_to(&ctx, &to).await.unwrap();
    assert_eq!(store.take_copies(), 1);
    assert_eq!(store.take(), (0, 0));
    assert_eq!(store.largest_part(), 0);
}
