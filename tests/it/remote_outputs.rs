//! Directory outputs on remote storage: replaced all at once through the
//! object list in the run state, whatever moment a run dies at, and never
//! touching objects pqflow did not write. Against an in-memory store.

use crate::common::{self, TempProject};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::prelude::*;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::event::Events;
use pqflow::internals::location::{register_object_stores, use_store, Location, Scheme};
use pqflow::internals::remote_output::{is_pqflow_object, Stop};
use pqflow::internals::report::ModelStats;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::state::{read_saved, State, STATE_FILE};
use pqflow::internals::{catalog, compact, inspect, load_project};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

/// Partitioned by country: replaced whole by every run.
const WHOLE: &str = "-- pqflow: partition_by=country\nSELECT id, country FROM events";
/// One file per run.
const APPEND: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                      SELECT id, ts FROM events";
const LOOKBACK: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=day\n\
                        -- pqflow: partition_by=day\n-- pqflow: lookback=1 day\n\
                        SELECT id, CAST(ts AS DATE) AS day FROM events";
const MERGE: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                     -- pqflow: unique_key=country\nSELECT id, country, ts FROM events";

const STOPS: [Stop; 3] = [
    Stop::AfterUpload,
    Stop::AfterStateSave,
    Stop::AfterDeletes(1),
];

/// A project with one model `m` in its own bucket, and a view-like table
/// `total` downstream of it.
struct Remote {
    project: TempProject,
    bucket: String,
    store: Arc<dyn ObjectStore>,
}

impl Remote {
    fn new(model: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let bucket = format!("outputs-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        use_store(Scheme::S3, &bucket, store.clone());
        let project = TempProject::new();
        project.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"s3://{bucket}/out\"\n[sources]\n\
                 events = \"data/events.parquet\"\n\
                 [metrics.rows]\ntable = \"m\"\nexpression = \"COUNT(*)\"\n"
            ),
        );
        project.write("models/m.sql", model);
        project.write("models/total.sql", "SELECT SUM(id) AS s FROM m");
        Self {
            project,
            bucket,
            store,
        }
    }

    async fn events(&self, rows: &[common::Row]) {
        common::write_events(&self.project, rows).await;
    }

    async fn try_run(&self, options: RunOptions<'_>) -> anyhow::Result<Vec<ModelStats>> {
        let (cfg, dag) = load_project(self.project.path())?;
        runner::run_with(self.project.path(), &cfg, &dag, &options).await
    }

    async fn run(&self) -> Vec<ModelStats> {
        self.try_run(RunOptions::default()).await.unwrap()
    }

    /// Run until `stop`, as if the process died there.
    async fn crash(&self, stop: Stop) {
        let options = RunOptions {
            stop: Some(stop),
            ..RunOptions::default()
        };
        let error = self.try_run(options).await.unwrap_err();
        assert!(format!("{error:#}").contains("stopped"), "{error:#}");
    }

    async fn put(&self, path: &str, bytes: Vec<u8>) {
        let key = ObjectPath::parse(format!("out/{path}")).unwrap();
        self.store.put(&key, bytes.into()).await.unwrap();
    }

    async fn exists(&self, path: &str) -> bool {
        let key = ObjectPath::parse(format!("out/{path}")).unwrap();
        self.store.head(&key).await.is_ok()
    }

    /// The objects under the output of `m`, relative to it.
    async fn objects(&self) -> BTreeSet<String> {
        let mut found = BTreeSet::new();
        let mut todo = vec![ObjectPath::from("out/m")];
        while let Some(dir) = todo.pop() {
            let listing = self.store.list_with_delimiter(Some(&dir)).await.unwrap();
            found.extend(
                listing
                    .objects
                    .iter()
                    .map(|o| o.location.as_ref()["out/m/".len()..].to_string()),
            );
            todo.extend(listing.common_prefixes);
        }
        found
    }

    async fn state(&self) -> State {
        let ctx = SessionContext::new();
        let url = format!("s3://{}/out", self.bucket);
        let root = Location::parse(self.project.path(), &url).unwrap();
        register_object_stores(&ctx, [&root]).unwrap();
        read_saved(&ctx, &root).await.unwrap()
    }

    /// The recorded objects of `m`.
    async fn list(&self) -> BTreeSet<String> {
        let state = self.state().await;
        let list = state.output_list("m").expect("m has a list");
        list.iter().cloned().collect()
    }

    /// The ids in `m`, as `query` reads them.
    async fn ids(&self) -> Vec<i64> {
        let (cfg, dag) = load_project(self.project.path()).unwrap();
        let ctx = runner::context_with_models(self.project.path(), &cfg, &dag)
            .await
            .unwrap();
        let sql = "SELECT id FROM m ORDER BY id";
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect()
    }

    /// Every reader sees exactly `ids`, and the output is only what is recorded.
    async fn assert_settled(&self, ids: &[i64]) {
        assert_eq!(self.ids().await, ids);
        assert_eq!(self.objects().await, self.list().await);
        assert!(self.list().await.iter().all(|path| is_pqflow_object(path)));
    }
}

const OLD: &[common::Row] = &[(1, 1, "DE"), (2, 2, "SE"), (3, 3, "10% [x]")];
/// `OLD` with id 3 corrected to 30 and one more row.
const NEW: &[common::Row] = &[(1, 1, "DE"), (2, 2, "SE"), (30, 3, "10% [x]"), (4, 4, "SE")];

#[tokio::test]
async fn an_output_is_the_objects_its_list_names() {
    for model in [WHOLE, APPEND, LOOKBACK, MERGE] {
        let remote = Remote::new(model);
        remote.events(OLD).await;
        let stats = remote.run().await;
        let m = stats.iter().find(|s| s.name == "m").unwrap();
        assert!(m.bytes > 0);
        remote.run().await;
        remote.run().await;
        let ids = remote.ids().await;
        assert!(!ids.is_empty());
        remote.assert_settled(&ids).await;
    }
}

/// Each way a directory output changes, with what readers see before and
/// after: the whole output, a window of partitions, a merge and an append.
#[tokio::test]
async fn a_run_that_dies_leaves_the_old_rows_or_the_new_ones() {
    let cases: [(&str, &[i64], &[i64]); 4] = [
        (WHOLE, &[1, 2, 3], &[1, 2, 4, 30]),
        (LOOKBACK, &[1, 2, 3], &[1, 2, 4, 30]),
        (MERGE, &[1, 2, 3], &[1, 4, 30]),
        (APPEND, &[1, 2, 3], &[1, 2, 3, 4]),
    ];
    for (model, old, new) in cases {
        for stop in STOPS {
            if model == APPEND && stop == Stop::AfterDeletes(1) {
                continue; // an append deletes nothing
            }
            let remote = Remote::new(model);
            remote.events(OLD).await;
            remote.run().await;
            remote.assert_settled(old).await;

            remote.events(NEW).await;
            remote.crash(stop).await;
            let seen = if stop == Stop::AfterUpload { old } else { new };
            assert_eq!(remote.ids().await, seen, "{stop:?}\n{model}");
            if stop != Stop::AfterDeletes(1) && model != APPEND {
                let there = remote.objects().await;
                assert!(there.len() > remote.list().await.len(), "{stop:?}\n{model}");
            }

            remote.run().await;
            remote.assert_settled(new).await;
        }
    }
}

#[tokio::test]
async fn every_reader_follows_the_list_after_a_crash() {
    let remote = Remote::new(WHOLE);
    remote.events(OLD).await;
    remote.run().await;
    remote.events(NEW).await;
    remote.crash(Stop::AfterStateSave).await;

    let project = remote.project.path();
    let (cfg, dag) = load_project(project).unwrap();
    // A downstream model built alone reads the output as it was left.
    let options = RunOptions {
        selected: Some(&["total".to_string()].into()),
        ..RunOptions::default()
    };
    runner::run_with(project, &cfg, &dag, &options)
        .await
        .unwrap();
    let ctx = runner::context_with_models(project, &cfg, &dag)
        .await
        .unwrap();
    let total = ctx.sql("SELECT s FROM total").await.unwrap();
    let total = total.collect().await.unwrap();
    assert_eq!(total[0].column(0).as_primitive::<Int64Type>().value(0), 37);

    let totals = inspect::inspect(project, &cfg, &dag, "m").await.unwrap();
    assert_eq!(totals.totals.rows, 4);
    let catalog = catalog::catalog(project, &cfg, &dag).await.unwrap();
    let json: serde_json::Value =
        serde_json::from_str(&catalog::to_json(&catalog).unwrap()).unwrap();
    let m = &json["models"][0];
    assert_eq!((&m["name"], &m["built"]), (&"m".into(), &true.into()));

    let outcomes = compact::compact(project, &cfg, &dag, Some("m"), &Events::default())
        .await
        .unwrap();
    assert!(outcomes[0].line().contains("4 rows"), "{outcomes:?}");
    remote.assert_settled(&[1, 2, 4, 30]).await;
}

#[tokio::test]
async fn a_crash_during_the_first_build_leaves_no_output() {
    for model in [WHOLE, APPEND, LOOKBACK] {
        let remote = Remote::new(model);
        remote.events(OLD).await;
        remote.crash(Stop::AfterUpload).await;
        assert!(remote.list().await.is_empty());
        assert!(!remote.objects().await.is_empty());

        let (cfg, dag) = load_project(remote.project.path()).unwrap();
        let options = RunOptions {
            selected: Some(&["total".to_string()].into()),
            ..RunOptions::default()
        };
        let error = runner::run_with(remote.project.path(), &cfg, &dag, &options)
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("has not been built"));

        remote.run().await;
        remote.assert_settled(&[1, 2, 3]).await;
    }
}

#[tokio::test]
async fn objects_pqflow_did_not_write_are_neither_read_nor_deleted() {
    let foreign = [
        "m/notes.txt",
        "m/other.parquet",
        "m/country=DE/other.parquet",
        "m/day=2026-01-03/other.parquet",
        "m_x/part-0.parquet",
    ];
    for model in [WHOLE, APPEND, LOOKBACK, MERGE] {
        let remote = Remote::new(model);
        remote.events(OLD).await;
        remote.run().await;
        // A real output file under another name: reading it would double rows.
        let list = remote.list().await;
        let copy = ObjectPath::parse(format!("out/m/{}", list.first().unwrap())).unwrap();
        let bytes = remote.store.get(&copy).await.unwrap().bytes().await;
        let bytes = bytes.unwrap().to_vec();
        for path in foreign {
            remote.put(path, bytes.clone()).await;
        }
        let ids = remote.ids().await;
        assert_eq!(ids.len(), 3);

        remote.events(NEW).await;
        remote.run().await;
        let after = remote.ids().await;
        assert!(after.contains(&4) && after.len() <= 4, "{after:?}\n{model}");
        let (cfg, dag) = load_project(remote.project.path()).unwrap();
        compact::compact(remote.project.path(), &cfg, &dag, None, &Events::default())
            .await
            .unwrap();
        assert_eq!(remote.ids().await, after);
        for path in foreign {
            assert!(remote.exists(path).await, "{path} was deleted\n{model}");
        }
    }
}

/// An output from before the list existed: named by DataFusion, one name
/// shared by every partition, and no `outputs` in the state.
async fn older_output(remote: &Remote) {
    remote.run().await;
    for path in remote.objects().await {
        let key = ObjectPath::parse(format!("out/m/{path}")).unwrap();
        let directory = path.rsplit_once('/').map_or("", |(dir, _)| dir);
        let renamed = ObjectPath::parse(format!("out/m/{directory}/Xy[1]_0.parquet")).unwrap();
        remote.store.rename(&key, &renamed).await.unwrap();
    }
    let key = ObjectPath::parse(format!("out/{STATE_FILE}")).unwrap();
    let text = remote.store.get(&key).await.unwrap().bytes().await.unwrap();
    let text = String::from_utf8(text.to_vec()).unwrap();
    let mut table: toml::Table = text.parse().unwrap();
    assert!(table.remove("outputs").is_some());
    let text = table.to_string();
    remote.store.put(&key, text.into()).await.unwrap();
}

#[tokio::test]
async fn an_older_output_is_read_and_replaced_safely_from_the_first_run() {
    for model in [WHOLE, LOOKBACK] {
        for stop in STOPS {
            let remote = Remote::new(model);
            remote.events(OLD).await;
            older_output(&remote).await;
            assert_eq!(remote.ids().await, [1, 2, 3]);

            remote.events(NEW).await;
            remote.crash(stop).await;
            let seen: &[i64] = match stop {
                Stop::AfterUpload => &[1, 2, 3],
                _ => &[1, 2, 4, 30],
            };
            assert_eq!(remote.ids().await, seen, "{stop:?}\n{model}");
            remote.run().await;
            assert_eq!(remote.ids().await, [1, 2, 4, 30], "{stop:?}\n{model}");
        }
    }
}

#[tokio::test]
async fn a_full_run_keeps_the_lists() {
    let remote = Remote::new(APPEND);
    remote.events(OLD).await;
    remote.run().await;
    remote.events(NEW).await;
    remote.crash(Stop::AfterUpload).await;
    // With the lists gone, the crashed upload would count as output.
    let full = RunOptions {
        reset_state: true,
        ..RunOptions::default()
    };
    remote.try_run(full).await.unwrap();
    remote.assert_settled(&[1, 2, 3, 4]).await;
}

#[tokio::test]
async fn an_object_deleted_by_hand_is_only_missing_rows() {
    let remote = Remote::new(WHOLE);
    remote.events(OLD).await;
    remote.run().await;
    let list = remote.list().await;
    let sweden = list.iter().find(|p| p.starts_with("country=SE")).unwrap();
    let key = ObjectPath::parse(format!("out/m/{sweden}")).unwrap();
    remote.store.delete(&key).await.unwrap();
    assert_eq!(remote.ids().await, [1, 3]);
    remote.run().await;
    remote.assert_settled(&[1, 2, 3]).await;
}

#[tokio::test]
async fn a_lookback_run_can_remove_every_partition() {
    let remote = Remote::new(LOOKBACK);
    remote.events(&OLD[2..]).await;
    remote.run().await;
    remote.project.write(
        "models/m.sql",
        &format!("{LOOKBACK} WHERE country = 'none'"),
    );
    remote.project.write("models/total.sql", "SELECT 1 AS s");
    remote.run().await;
    assert!(remote.list().await.is_empty());
    assert!(remote.objects().await.is_empty());
}

#[tokio::test]
async fn changing_the_layout_there_and_back_leaves_one_output() {
    let remote = Remote::new(WHOLE);
    remote.events(OLD).await;
    remote.run().await;
    remote
        .project
        .write("models/m.sql", "SELECT id, country FROM events");
    remote.run().await;
    assert!(remote.objects().await.is_empty());
    assert!(remote.exists("m.parquet").await);
    assert_eq!(remote.ids().await, [1, 2, 3]);

    remote.project.write("models/m.sql", WHOLE);
    remote.run().await;
    assert!(!remote.exists("m.parquet").await);
    remote.assert_settled(&[1, 2, 3]).await;
}

#[tokio::test]
async fn a_built_remote_table_claims_its_sort_order() {
    let remote = Remote::new("-- pqflow: sort_by=[\"id\"]\nSELECT id FROM events");
    remote.events(OLD).await;
    remote.run().await;
    let project = remote.project.path();
    let (cfg, dag) = load_project(project).unwrap();
    let ctx = runner::context_with_models(project, &cfg, &dag)
        .await
        .unwrap();
    let plan = ctx.sql("SELECT id FROM m ORDER BY id").await.unwrap();
    let plan = plan.create_physical_plan().await.unwrap();
    let plan = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(false)
        .to_string();
    assert!(!plan.contains("SortExec"), "{plan}");
}

#[tokio::test]
async fn an_output_without_rows_is_an_empty_table() {
    for model in [WHOLE, APPEND, LOOKBACK, MERGE] {
        let remote = Remote::new(&format!("{model} WHERE id > 0"));
        remote.events(&[(0, 1, "SE")]).await;
        remote.run().await;
        remote.assert_settled(&[]).await;
        assert_eq!(remote.objects().await.len(), 1);
        remote.run().await;
        remote.assert_settled(&[]).await;

        remote.events(OLD).await;
        remote.run().await;
        remote.assert_settled(&[1, 2, 3]).await;
        let left = remote.objects().await;
        assert!(!left.iter().any(|path| path.contains("__HIVE_DEFAULT")));
    }
}

#[tokio::test]
async fn a_remote_table_that_loses_its_rows_is_emptied_at_once() {
    for stop in STOPS {
        let remote = Remote::new(&format!("{WHOLE} WHERE id > 0"));
        remote.events(OLD).await;
        remote.run().await;
        remote.events(&[(0, 1, "SE")]).await;
        remote.crash(stop).await;
        let saved = stop != Stop::AfterUpload;
        assert_eq!(remote.ids().await.is_empty(), saved, "{stop:?}");
        remote.run().await;
        remote.assert_settled(&[]).await;
    }
}

#[tokio::test]
async fn an_append_finds_the_rows_in_a_single_escaped_partition() {
    let header = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                  -- pqflow: partition_by=country\n";
    let remote = Remote::new(&format!("{header}SELECT id, country, ts FROM events"));
    remote.events(&OLD[2..]).await;
    remote.run().await;
    assert_eq!(remote.objects().await.len(), 1);
    remote.events(&[(4, 4, "SE")]).await;
    remote.run().await;
    remote.assert_settled(&[3, 4]).await;
}

/// The same rows delivered again: `total` has nothing new to read.
#[tokio::test]
async fn a_run_that_adds_nothing_skips_the_reader_of_a_remote_output() {
    let skipping = || RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    for model in [APPEND, LOOKBACK] {
        let remote = Remote::new(model);
        let rows = [(1, 1, "SE"), (2, 2, "NO")];
        remote.events(&rows).await;
        assert_eq!(remote.try_run(skipping()).await.unwrap().len(), 2);
        remote.events(&rows).await;
        let stats = remote.try_run(skipping()).await.unwrap();
        let names: Vec<&str> = stats.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["m"], "{model}");
    }
}
