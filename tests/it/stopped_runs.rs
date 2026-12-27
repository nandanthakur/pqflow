//! A run that dies between two models, at each point where the outputs, the state and the
//! published tables may disagree: the next run repairs it. The points inside one write to a
//! remote directory are in `remote_outputs`.

use crate::common::fake_store::FakeStore;
use crate::common::{write_events, Row, TempProject};
use pqflow::datafusion::arrow::util::display::array_value_to_string;
use pqflow::internals::dag::Selector;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::remote_output::Stop;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

const STOPS: [Stop; 5] = [
    Stop::BeforeBuild,
    Stop::AfterForget,
    Stop::AfterBuild,
    Stop::AfterSave,
    Stop::AfterPublish,
];

/// `NEW` has only later rows on top, as an incremental model needs them.
const OLD: [Row; 2] = [(1, 1, "SE"), (2, 2, "DK")];
const NEW: [Row; 4] = [(1, 1, "SE"), (2, 2, "DK"), (3, 3, "DK"), (4, 4, "NO")];

/// One model of each way to write, two levels deep, with a view between them.
const MODELS: [(&str, &str); 6] = [
    ("whole", "SELECT id, country FROM events"),
    (
        "days",
        "-- pqflow: partition_by=day\nSELECT id, CAST(ts AS DATE) AS day FROM events",
    ),
    (
        "added",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         SELECT id, ts FROM events",
    ),
    (
        "merged",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         -- pqflow: unique_key=id\nSELECT id, ts FROM events",
    ),
    (
        "seen",
        "-- pqflow: materialized=view\n\
         SELECT d.id FROM days d JOIN added a ON d.id = a.id JOIN merged m ON d.id = m.id",
    ),
    (
        "last",
        "SELECT s.id, w.country FROM seen s JOIN whole w ON s.id = w.id",
    ),
];

struct Project {
    dir: TempProject,
}

impl Project {
    async fn new(is_remote: bool) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let dir = TempProject::new();
        let output = if is_remote {
            let bucket = format!("stopped-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
            use_store(Scheme::S3, &bucket, Arc::new(FakeStore::default()));
            format!("s3://{bucket}/out")
        } else {
            "out".to_string()
        };
        dir.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"{output}\"\n[sources]\nevents = \"data/events.parquet\"\n\
                 [models.whole]\npublish = {{ type = \"file\", path = \"whole.csv\" }}\n\
                 [models.last]\npublish = {{ type = \"file\", path = \"last.csv\" }}\n\
                 [tests.whole]\nid = [\"unique\"]\n[tests.last]\nid = [\"unique\"]\n"
            ),
        );
        for (name, sql) in MODELS {
            dir.write(&format!("models/{name}.sql"), sql);
        }
        write_events(&dir, &OLD).await;
        Self { dir }
    }

    /// The models with an output that a run builds, sorted.
    async fn run(&self, select: Option<&str>, stop: Option<Stop>) -> anyhow::Result<Vec<String>> {
        let loaded = load_project(self.dir.path())?;
        let selector = select.map(str::parse::<Selector>).transpose()?;
        let selected: Option<BTreeSet<String>> = selector
            .map(|selector| loaded.dag().select(&selector))
            .transpose()?;
        let options = RunOptions {
            selected: selected.as_ref(),
            skip_up_to_date: true,
            test: true,
            stop,
            ..RunOptions::default()
        };
        let stats = runner::run_with(&Work::on(&loaded), &options).await?;
        let built = stats.into_iter().filter(|s| !s.view);
        let mut names: Vec<String> = built.map(|s| s.name).collect();
        names.sort();
        Ok(names)
    }

    async fn crash(&self, select: Option<&str>, stop: Stop) {
        let error = self.run(select, Some(stop)).await.unwrap_err();
        assert!(format!("{error:#}").contains("stopped"), "{error:#}");
    }

    async fn ids(&self, model: &str) -> Vec<String> {
        let loaded = load_project(self.dir.path()).unwrap();
        let sql = format!("SELECT id FROM {model} ORDER BY id");
        let rows = runner::query(&Work::on(&loaded), &sql).await.unwrap();
        let batches = rows.collect().await.unwrap();
        let ids = batches.iter().flat_map(|b| {
            let text = |row| array_value_to_string(b.column(0), row).unwrap();
            (0..b.num_rows()).map(text)
        });
        ids.collect()
    }

    fn published(&self, model: &str) -> usize {
        let path = self.dir.path().join(format!("{model}.csv"));
        std::fs::read_to_string(path).unwrap().lines().count() - 1
    }

    /// Every output and every published table has the rows of `NEW`, each once, and
    /// there is nothing left to do.
    async fn is_whole(&self, what: &str) {
        for (model, _) in MODELS {
            assert_eq!(
                self.ids(model).await,
                ["1", "2", "3", "4"],
                "{what}: {model}"
            );
        }
        for model in ["whole", "last"] {
            assert_eq!(self.published(model), 4, "{what}: published {model}");
        }
        let again = self.run(None, None).await.unwrap();
        assert!(again.is_empty(), "{what}: built again: {again:?}");
    }
}

#[tokio::test]
async fn the_next_run_repairs_one_that_died_after_its_first_models() {
    for is_remote in [false, true] {
        for stop in STOPS {
            let what = format!("{stop:?}, remote: {is_remote}");
            let project = Project::new(is_remote).await;
            project.run(None, None).await.unwrap();
            write_events(&project.dir, &NEW).await;
            project.crash(None, stop).await;
            project.run(None, None).await.unwrap();
            project.is_whole(&what).await;
        }
    }
}

/// The model that reads the others dies, and the next run may only have that one left.
#[tokio::test]
async fn the_next_run_repairs_one_that_died_at_its_last_model() {
    for is_remote in [false, true] {
        for stop in STOPS {
            let what = format!("{stop:?}, remote: {is_remote}");
            let project = Project::new(is_remote).await;
            project.run(None, None).await.unwrap();
            write_events(&project.dir, &NEW).await;
            for model in ["whole", "days", "added", "merged"] {
                project.run(Some(model), None).await.unwrap();
            }
            project.crash(Some("last"), stop).await;
            let built = project.run(None, None).await.unwrap();
            let is_saved = matches!(stop, Stop::AfterSave | Stop::AfterPublish);
            let left: &[&str] = if is_saved { &[] } else { &["last"] };
            assert_eq!(built, left, "{what}");
            project.is_whole(&what).await;
        }
    }
}

/// A first run has no outputs and no state yet.
#[tokio::test]
async fn the_next_run_repairs_a_first_run_that_died() {
    for is_remote in [false, true] {
        for stop in STOPS {
            let project = Project::new(is_remote).await;
            write_events(&project.dir, &NEW).await;
            project.crash(None, stop).await;
            project.run(None, None).await.unwrap();
            project
                .is_whole(&format!("{stop:?}, remote: {is_remote}"))
                .await;
        }
    }
}
