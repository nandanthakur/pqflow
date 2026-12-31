//! Snapshots with an `output_dir` in object storage: what `--as-of` and `rollback` read,
//! and what a run that dies leaves. Against an in-memory store.

use crate::common::{self, TempProject};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::event::Events;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::remote_output::Stop;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{as_of, load_project, snapshot, Work};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

const FILE: &str = "SELECT id, country FROM events";
const FOLDER: &str = "-- pqflow: partition_by=country\nSELECT id, country FROM events";

struct Remote {
    project: TempProject,
    store: Arc<dyn ObjectStore>,
}

impl Remote {
    fn new(model: &str, keep: u32) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let bucket = format!("snapshots-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        use_store(Scheme::S3, &bucket, store.clone());
        let project = TempProject::new();
        project.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"s3://{bucket}/out\"\nkeep_snapshots = {keep}\n\
                 [sources]\nevents = \"data/events.parquet\"\n"
            ),
        );
        project.write("models/m.sql", model);
        Self { project, store }
    }

    /// Build `m` with the rows `ids`, and die at `stop`.
    async fn try_build(&self, ids: &[i64], stop: Option<Stop>) -> anyhow::Result<()> {
        let countries = ["DE", "SE", "10% [x]"];
        let rows: Vec<common::Row> = ids
            .iter()
            .enumerate()
            .map(|(n, id)| (*id, 1, countries[n % 3]))
            .collect();
        common::write_events(&self.project, &rows).await;
        let options = RunOptions {
            stop,
            ..RunOptions::default()
        };
        let loaded = load_project(self.project.path())?;
        runner::run_with(&Work::on(&loaded), &options).await?;
        Ok(())
    }

    async fn build(&self, ids: &[i64]) {
        self.try_build(ids, None).await.unwrap();
    }

    async fn rollback(&self) -> anyhow::Result<String> {
        let loaded = load_project(self.project.path())?;
        snapshot::rollback(&loaded, "m", &Events::default()).await
    }

    async fn ids(&self) -> Vec<i64> {
        let loaded = load_project(self.project.path()).unwrap();
        let ctx = runner::context_with_models(&Work::on(&loaded)).await;
        ids_in(&ctx.unwrap()).await
    }

    async fn ids_as_of(&self, run_id: &str) -> anyhow::Result<Vec<i64>> {
        let loaded = load_project(self.project.path()).unwrap();
        let ctx = as_of::context_as_of(&Work::on(&loaded), run_id).await?;
        Ok(ids_in(&ctx).await)
    }

    async fn paths(&self, prefix: &str) -> Vec<String> {
        let prefix = ObjectPath::parse(prefix).unwrap();
        let found: Vec<_> = self.store.list(Some(&prefix)).try_collect().await.unwrap();
        let mut found: Vec<String> = found.into_iter().map(|o| o.location.to_string()).collect();
        found.sort();
        found
    }

    /// The run ids that have anything in `.snapshots`, oldest first.
    async fn snapshots(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.paths("out/.snapshots/m").await;
        ids.iter_mut()
            .for_each(|path| *path = path.split('/').nth(3).unwrap().to_string());
        ids.dedup();
        ids
    }

    /// What each snapshot has, oldest first.
    async fn kept(&self) -> Vec<Vec<i64>> {
        let mut kept = Vec::new();
        for id in self.snapshots().await {
            kept.push(self.ids_as_of(&id).await.unwrap());
        }
        kept
    }

    async fn put(&self, path: &str) {
        let key = ObjectPath::parse(path).unwrap();
        self.store.put(&key, "x".into()).await.unwrap();
    }
}

async fn ids_in(ctx: &SessionContext) -> Vec<i64> {
    let rows = ctx.sql("SELECT id FROM m ORDER BY id").await.unwrap();
    let batches = rows.collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

#[tokio::test]
async fn the_newest_replaced_outputs_are_kept() {
    for model in [FILE, FOLDER] {
        let remote = Remote::new(model, 2);
        remote.build(&[1, 2, 3]).await;
        assert!(remote.kept().await.is_empty(), "a first build");
        remote.build(&[1, 2, 4]).await;
        assert_eq!(remote.kept().await, [[1, 2, 3]], "{model}");
        remote.build(&[1, 2, 5]).await;
        remote.build(&[1, 2, 6]).await;
        assert_eq!(remote.kept().await, [[1, 2, 4], [1, 2, 5]], "{model}");
        assert_eq!(remote.ids().await, [1, 2, 6], "{model}");
    }
}

#[tokio::test]
async fn nothing_is_kept_unless_it_is_asked_for() {
    let remote = Remote::new(FOLDER, 0);
    remote.build(&[1]).await;
    remote.build(&[2]).await;
    assert!(remote.snapshots().await.is_empty());
}

#[tokio::test]
async fn rollback_swaps_the_output_with_its_newest_snapshot() {
    for model in [FILE, FOLDER] {
        let remote = Remote::new(model, 2);
        for ids in [[1, 2], [3, 4], [5, 6]] {
            remote.build(&ids).await;
        }
        let newest = remote.snapshots().await.pop().unwrap();
        assert_eq!(remote.rollback().await.unwrap(), newest, "{model}");
        assert_eq!(remote.ids().await, [3, 4], "{model}");
        assert_eq!(remote.kept().await, [[1, 2], [5, 6]], "{model}");
        remote.rollback().await.unwrap();
        assert_eq!(remote.ids().await, [5, 6], "{model}");
        // The next run builds on what the rollback left.
        remote.build(&[7]).await;
        assert_eq!(remote.ids().await, [7], "{model}");
        assert_eq!(remote.kept().await, [[3, 4], [5, 6]], "{model}");
    }
}

#[tokio::test]
async fn rollback_brings_back_an_output_in_its_old_layout() {
    for (before, after) in [(FILE, FOLDER), (FOLDER, FILE)] {
        let remote = Remote::new(before, 1);
        remote.build(&[1, 2]).await;
        remote.project.write("models/m.sql", after);
        remote.build(&[3, 4]).await;
        assert_eq!(remote.kept().await, [[1, 2]], "{after}");
        remote.rollback().await.unwrap();
        remote.project.write("models/m.sql", before);
        assert_eq!(remote.ids().await, [1, 2], "{after}");
        assert_eq!(remote.kept().await, [[3, 4]], "{after}");
    }
}

#[tokio::test]
async fn a_model_that_keeps_none_any_more_can_still_be_rolled_back() {
    let remote = Remote::new(FOLDER, 1);
    remote.build(&[1]).await;
    remote.build(&[2]).await;
    let header = FOLDER.replacen("-- pqflow:", "-- pqflow: keep_snapshots=0\n-- pqflow:", 1);
    remote.project.write("models/m.sql", &header);
    remote.rollback().await.unwrap();
    assert_eq!(remote.ids().await, [1]);
    assert!(remote.snapshots().await.is_empty());
    let error = remote.rollback().await.unwrap_err();
    assert!(
        format!("{error:#}").contains("has no snapshots"),
        "{error:#}"
    );
}

/// Whenever a run dies, the snapshots and the output together have the old rows, and a
/// snapshot of rows that were never replaced doesn't push out another.
#[tokio::test]
async fn a_run_that_dies_loses_no_snapshot() {
    for stop in [
        Stop::AfterUpload,
        Stop::AfterStateSave,
        Stop::AfterDeletes(1),
    ] {
        let remote = Remote::new(FOLDER, 2);
        remote.build(&[1, 2]).await;
        remote.build(&[3, 4]).await;
        for _ in 0..3 {
            remote.try_build(&[5, 6], Some(stop)).await.unwrap_err();
        }
        remote.build(&[7, 8]).await;
        let expected = match stop {
            Stop::AfterUpload => [[1, 2], [3, 4]],
            _ => [[5, 6], [5, 6]],
        };
        assert_eq!(remote.kept().await, expected, "{stop:?}");
    }
}

/// The run died before the output changed, so its snapshot is of what is there: rolling
/// back to that would change nothing.
#[tokio::test]
async fn rollback_after_a_run_that_died_goes_back_to_an_earlier_output() {
    let remote = Remote::new(FOLDER, 2);
    remote.build(&[1, 2]).await;
    remote.build(&[3, 4]).await;
    let died = remote.try_build(&[5, 6], Some(Stop::AfterUpload)).await;
    died.unwrap_err();
    assert_eq!(remote.ids().await, [3, 4]);
    remote.rollback().await.unwrap();
    assert_eq!(remote.ids().await, [1, 2]);
}

#[tokio::test]
async fn a_copy_that_did_not_get_to_its_end_is_no_snapshot() {
    let remote = Remote::new(FILE, 1);
    remote.build(&[1]).await;
    remote.build(&[2]).await;
    let unfinished = "20990101T000000000000";
    remote
        .put(&format!("out/.snapshots/m/{unfinished}/m.parquet"))
        .await;
    let error = remote.ids_as_of(unfinished).await.unwrap_err();
    assert!(
        format!("{error:#}").contains("no model has a snapshot"),
        "{error:#}"
    );
    remote.rollback().await.unwrap();
    assert_eq!(remote.ids().await, [1]);

    // One from an earlier run is deleted with the next snapshot.
    let old = "20200101T000000000000";
    remote
        .put(&format!("out/.snapshots/m/{old}/m.parquet"))
        .await;
    remote.build(&[3]).await;
    assert!(!remote.snapshots().await.contains(&old.to_string()));
}

#[tokio::test]
async fn a_snapshot_with_a_missing_object_is_not_restored() {
    let remote = Remote::new(FOLDER, 1);
    remote.build(&[1, 2]).await;
    remote.build(&[3, 4]).await;
    let kept = remote.paths("out/.snapshots/m").await;
    let lost = kept.iter().find(|path| path.contains("country=SE"));
    let lost = ObjectPath::parse(lost.unwrap()).unwrap();
    remote.store.delete(&lost).await.unwrap();
    let error = format!("{:#}", remote.rollback().await.unwrap_err());
    assert!(error.contains("is missing"), "{error}");
    assert_eq!(remote.ids().await, [3, 4]);
}

#[tokio::test]
async fn an_object_that_is_not_of_the_output_is_not_copied() {
    let remote = Remote::new(FOLDER, 1);
    remote.build(&[1]).await;
    remote.put("out/m/notes.txt").await;
    remote.put("out/m/country=DE/other.parquet").await;
    remote.build(&[2]).await;
    let kept = remote.paths("out/.snapshots/m").await;
    assert_eq!(kept.len(), 2, "one object and the manifest: {kept:?}");
    remote.rollback().await.unwrap();
    assert_eq!(remote.ids().await, [1]);
    assert_eq!(remote.paths("out/m").await.len(), 3);
}
