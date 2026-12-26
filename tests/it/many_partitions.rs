//! `lookback` and `refresh` runs that change more partitions than one write takes: the
//! output is the one a first build of the same rows gives.

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::load_project;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::report::ModelStats;
use pqflow::internals::runner::{self, RunOptions};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

const BUCKET: &str = "many-partitions";

/// The days (counted from 2026-01-01) of the first build and of the second run, which
/// has 29 changed, 4 new and 4 removed ones: a write takes at most 16 of 16 columns.
const BEFORE: std::ops::Range<i64> = 0..40;
const AFTER: std::ops::Range<i64> = 0..44;
fn removed(day: i64) -> bool {
    BEFORE.contains(&day) && day % 11 == 5
}
fn unchanged(day: i64) -> bool {
    BEFORE.contains(&day) && !removed(day) && day % 6 == 0
}

/// Seven rows a day, not in the order of any column.
async fn write_events(project: &TempProject, second: bool) {
    let rows = |day: i64| {
        (0..7).map(move |i| {
            let id = day * 7 + i;
            let more = if second && !unchanged(day) { 1000 } else { 0 };
            format!("({id}, {day}, {})", (id * 5) % 13 + more)
        })
    };
    let days = if second { AFTER } else { BEFORE };
    let values: Vec<String> = days
        .filter(|day| !second || !removed(*day))
        .flat_map(rows)
        .collect();
    let path = project.path().join("data/events.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let sql = format!(
        "COPY (SELECT id, DATE '2026-01-01' + CAST(day AS INT) AS day, amount, \
         TIMESTAMP '2026-01-01 00:00:00' AS ts \
         FROM (VALUES {}) AS t(id, day, amount)) TO '{}' STORED AS PARQUET",
        values.join(", "),
        path.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
}

fn project(output: &str, settings: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{output}\"\n[sources]\nevents = \"data/events.parquet\"\n\
             [models.m]\nmaterialized = \"incremental\"\nupdated_at = \"ts\"\n\
             partition_by = [\"day\"]\n{settings}\n"
        ),
    );
    let more: Vec<String> = (0..12).map(|n| format!("amount + {n} AS a{n}")).collect();
    let sql = format!(
        "SELECT id, day, amount, ts, {} FROM events",
        more.join(", ")
    );
    project.write("models/m.sql", &sql);
    project
}

async fn run(project: &TempProject) -> ModelStats {
    let (cfg, dag) = load_project(project.path()).unwrap();
    let stats = runner::run_with(project.path(), &cfg, &dag, &RunOptions::default()).await;
    stats.unwrap().remove(0)
}

/// Partition directory -> each file's name and rows, in the file's order.
type Partitions = BTreeMap<String, Vec<(String, Vec<String>)>>;

async fn partitions(out: &Path) -> Partitions {
    let ctx = SessionContext::new();
    let mut found = Partitions::new();
    for dir in std::fs::read_dir(out).unwrap().map(|e| e.unwrap().path()) {
        let mut files = Vec::new();
        for file in std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()) {
            let read = ctx.read_parquet(file.to_str().unwrap(), ParquetReadOptions::default());
            let batches = read.await.unwrap().collect().await.unwrap();
            let rows = batches.iter().flat_map(|b| {
                (0..b.num_rows()).map(move |row| {
                    let values = b.columns().iter();
                    let texts = values.map(|c| array_value_to_string(c, row).unwrap());
                    texts.collect::<Vec<_>>().join("|")
                })
            });
            let name = file.file_name().unwrap().to_string_lossy().into_owned();
            files.push((name, rows.collect::<Vec<_>>()));
        }
        files.sort_by(|a, b| a.1.cmp(&b.1));
        let name = dir.file_name().unwrap().to_string_lossy().into_owned();
        found.insert(name, files);
    }
    found
}

fn rows(partitions: &Partitions) -> BTreeMap<&String, Vec<&Vec<String>>> {
    partitions
        .iter()
        .map(|(dir, files)| (dir, files.iter().map(|(_, rows)| rows).collect()))
        .collect()
}

/// The same project built once from the second run's rows.
async fn built_whole(settings: &str) -> Partitions {
    let project = project("out", settings);
    write_events(&project, true).await;
    run(&project).await;
    partitions(&project.path().join("out/m")).await
}

/// `lookback` and `refresh`, alone and with the settings that decide the files.
fn all_settings() -> Vec<String> {
    let refresh = "refresh = [{ within = \"400 days\", every = \"run\" }]";
    let files = "sort_by = [\"amount DESC\", \"id\"]\ntarget_rows_per_file = 3";
    ["lookback = \"400 days\"", refresh]
        .iter()
        .flat_map(|kind| [kind.to_string(), format!("{kind}\n{files}")])
        .collect()
}

fn check(before: &Partitions, after: &Partitions, whole: &Partitions, settings: &str) {
    if settings.contains("sort_by") {
        assert_eq!(rows(after), rows(whole), "{settings}");
        assert!(after.values().all(|files| files.len() == 3), "{settings}");
    } else {
        // Without `sort_by` a file's rows are in no set order.
        let sorted = |all: &Partitions| -> BTreeMap<String, BTreeSet<String>> {
            let rows = |files: &Vec<(String, Vec<String>)>| {
                files.iter().flat_map(|(_, rows)| rows.clone()).collect()
            };
            all.iter().map(|(d, f)| (d.clone(), rows(f))).collect()
        };
        assert_eq!(sorted(after), sorted(whole), "{settings}");
        assert!(after.values().all(|files| files.len() == 1), "{settings}");
    }
    let kept = after
        .iter()
        .filter(|(dir, files)| before.get(*dir).is_some_and(|old| old == *files));
    let expected = BEFORE.filter(|day| unchanged(*day)).count();
    assert_eq!(kept.count(), expected, "{settings}");
}

#[tokio::test]
async fn a_local_output_is_the_one_a_whole_build_gives() {
    for settings in all_settings() {
        let project = project("out", &settings);
        let out = project.path().join("out/m");
        write_events(&project, false).await;
        run(&project).await;
        let before = partitions(&out).await;
        write_events(&project, true).await;
        run(&project).await;
        check(
            &before,
            &partitions(&out).await,
            &built_whole(&settings).await,
            &settings,
        );
        assert!(!project.path().join("out/.m.staging").exists());
    }
}

/// The objects of the output, as files in a directory.
async fn download(store: &Arc<dyn ObjectStore>, prefix: &str) -> TempProject {
    let copy = TempProject::new();
    let key = ObjectPath::from(prefix);
    let objects: Vec<_> = store.list(Some(&key)).try_collect().await.unwrap();
    for object in objects {
        let bytes = store.get(&object.location).await.unwrap().bytes().await;
        let relative = object.location.as_ref()[prefix.len() + 1..].to_string();
        let path = copy.path().join("out").join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes.unwrap()).unwrap();
    }
    copy
}

#[tokio::test]
async fn a_remote_output_is_the_one_a_whole_build_gives() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    use_store(Scheme::S3, BUCKET, store.clone());
    for (n, settings) in all_settings().iter().enumerate() {
        let project = project(&format!("s3://{BUCKET}/{n}"), settings);
        let out = format!("{n}/m");
        write_events(&project, false).await;
        run(&project).await;
        let before = partitions(&download(&store, &out).await.path().join("out")).await;
        write_events(&project, true).await;
        run(&project).await;
        let after = partitions(&download(&store, &out).await.path().join("out")).await;
        check(&before, &after, &built_whole(settings).await, settings);
        let staging = ObjectPath::from(format!("{n}/.m.staging"));
        let left: Vec<_> = store.list(Some(&staging)).try_collect().await.unwrap();
        assert!(left.is_empty(), "{left:?}");
    }
}
