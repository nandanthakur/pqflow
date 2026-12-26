use crate::common::{ids, write_events, Row, TempProject};
use datafusion::arrow::array::Int64Array;
use datafusion::prelude::*;
use pqflow::internals::as_of;
use pqflow::internals::event::Events;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::snapshot;
use pqflow::internals::{load_project, state};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

const V1: [Row; 1] = [(1, 1, "SE")];
const V2: [Row; 2] = [(1, 1, "SE"), (2, 2, "DK")];
const V3: [Row; 3] = [(1, 1, "SE"), (2, 2, "DK"), (3, 3, "NO")];
const V4: [Row; 4] = [(1, 1, "SE"), (2, 2, "DK"), (3, 3, "NO"), (4, 4, "FI")];
const V5: [Row; 5] = [
    (1, 1, "SE"),
    (2, 2, "DK"),
    (3, 3, "NO"),
    (4, 4, "FI"),
    (5, 5, "IS"),
];

const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";

/// A project with the source `events` and a model `m`, plus `top` lines before
/// `[sources]` in pqflow.toml and `extra` after it.
async fn project(top: &str, model: &str, extra: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n{top}\n[sources]\nevents = \"data/events.parquet\"\n{extra}"
        ),
    );
    project.write("models/m.sql", model);
    write_events(&project, &V1).await;
    project
}

async fn table(top: &str) -> TempProject {
    project(top, "SELECT id, country FROM events", "").await
}

/// Runs every model again, even one whose inputs did not change.
async fn run(project: &TempProject) -> anyhow::Result<Vec<String>> {
    run_with(project, RunOptions::default()).await
}

async fn run_with(project: &TempProject, options: RunOptions<'_>) -> anyhow::Result<Vec<String>> {
    let (cfg, dag) = load_project(project.path())?;
    let stats = runner::run_with(project.path(), &cfg, &dag, &options).await?;
    Ok(stats.into_iter().map(|s| s.name).collect())
}

fn out(project: &TempProject) -> PathBuf {
    project.path().join("out")
}

/// The run ids of `model`'s snapshots, oldest first.
fn snapshots(project: &TempProject, model: &str) -> Vec<String> {
    let dir = out(project).join(".snapshots").join(model);
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut found: Vec<String> = entries
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    found.sort();
    found
}

fn snapshot_dir(project: &TempProject, model: &str, id: &str) -> PathBuf {
    out(project).join(".snapshots").join(model).join(id)
}

/// Rebuild after the source changed, and the id of the snapshot that made.
async fn rebuild(project: &TempProject, rows: &[Row]) -> String {
    let before = snapshots(project, "m");
    write_events(project, rows).await;
    run(project).await.unwrap();
    let after = snapshots(project, "m");
    after
        .into_iter()
        .find(|id| !before.contains(id))
        .expect("the rebuild made a snapshot")
}

/// Rows of the first column of `sql`, in the context of `ctx`.
async fn first_column(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

/// The ids `model` has now, as `pqflow query` sees them.
async fn current_ids(project: &TempProject, model: &str) -> Vec<i64> {
    let (cfg, dag) = load_project(project.path()).unwrap();
    let ctx = runner::context_with_models(project.path(), &cfg, &dag)
        .await
        .unwrap();
    first_column(&ctx, &format!("SELECT id FROM {model} ORDER BY id")).await
}

async fn ids_as_of(project: &TempProject, model: &str, run_id: &str) -> Vec<i64> {
    let (cfg, dag) = load_project(project.path()).unwrap();
    let ctx = as_of::context_as_of(project.path(), &cfg, &dag, run_id)
        .await
        .unwrap();
    first_column(&ctx, &format!("SELECT id FROM {model} ORDER BY id")).await
}

async fn rollback(project: &TempProject, model: &str) -> anyhow::Result<String> {
    let (cfg, dag) = load_project(project.path())?;
    snapshot::rollback(project.path(), &cfg, &dag, model, &Events::default()).await
}

async fn as_of_error(project: &TempProject, run_id: &str) -> String {
    let (cfg, dag) = load_project(project.path()).unwrap();
    let err = as_of::context_as_of(project.path(), &cfg, &dag, run_id)
        .await
        .err()
        .expect("--as-of should fail");
    format!("{err:#}")
}

fn load_err(project: &TempProject) -> String {
    format!("{:#}", load_project(project.path()).unwrap_err())
}

/// Every file under `dir` with its bytes, plus every directory.
fn tree(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn walk(dir: &Path, found: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                found.insert(path.clone(), None);
                walk(&path, found);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                found.insert(path, Some(bytes));
            }
        }
    }
    let mut found = BTreeMap::new();
    walk(dir, &mut found);
    found
}

#[tokio::test]
async fn a_rebuild_moves_the_old_output_into_a_snapshot() {
    let p = table("keep_snapshots = 3").await;
    run(&p).await.unwrap();
    assert!(
        snapshots(&p, "m").is_empty(),
        "a first build has nothing to keep"
    );

    write_events(&p, &V2).await;
    run(&p).await.unwrap();

    let found = snapshots(&p, "m");
    assert_eq!(found.len(), 1);
    assert_eq!(
        ids(&snapshot_dir(&p, "m", &found[0]).join("m.parquet")).await,
        vec![1]
    );
    assert_eq!(ids(&out(&p).join("m.parquet")).await, vec![1, 2]);
}

#[tokio::test]
async fn only_the_newest_snapshots_are_kept() {
    let p = table("keep_snapshots = 3").await;
    run(&p).await.unwrap();
    let first = rebuild(&p, &V2).await;
    rebuild(&p, &V3).await;
    rebuild(&p, &V4).await;
    assert_eq!(snapshots(&p, "m").len(), 3);
    rebuild(&p, &V5).await;

    let found = snapshots(&p, "m");
    assert_eq!(found.len(), 3, "{found:?}");
    assert!(!found.contains(&first), "the oldest snapshot is pruned");
    let ids: Vec<Vec<i64>> = {
        let mut all = Vec::new();
        for id in &found {
            all.push(ids(&snapshot_dir(&p, "m", id).join("m.parquet")).await);
        }
        all
    };
    assert_eq!(ids, vec![vec![1, 2], vec![1, 2, 3], vec![1, 2, 3, 4]]);
}

#[tokio::test]
async fn without_keep_snapshots_nothing_is_kept() {
    for top in ["", "keep_snapshots = 0"] {
        let p = table(top).await;
        run(&p).await.unwrap();
        rebuild_without_snapshot(&p, &V2).await;
        rebuild_without_snapshot(&p, &V3).await;
        assert!(!out(&p).join(".snapshots").exists(), "{top}");
        assert_eq!(ids(&out(&p).join("m.parquet")).await, vec![1, 2, 3]);
    }
}

async fn rebuild_without_snapshot(project: &TempProject, rows: &[Row]) {
    write_events(project, rows).await;
    run(project).await.unwrap();
}

#[tokio::test]
async fn a_model_setting_overrides_the_project_default() {
    // [models.m] with 0 under a top-level 3.
    let p = project(
        "keep_snapshots = 3",
        "SELECT id, country FROM events",
        "[models.m]\nkeep_snapshots = 0\n",
    )
    .await;
    run(&p).await.unwrap();
    rebuild_without_snapshot(&p, &V2).await;
    assert!(!out(&p).join(".snapshots").exists());

    // The header does the same, and a model can ask for more than the default.
    let p = project(
        "keep_snapshots = 3",
        "-- pqflow: keep_snapshots=0\nSELECT id, country FROM events",
        "",
    )
    .await;
    run(&p).await.unwrap();
    rebuild_without_snapshot(&p, &V2).await;
    assert!(!out(&p).join(".snapshots").exists());

    let p = project(
        "",
        "-- pqflow: keep_snapshots=1\nSELECT id, country FROM events",
        "",
    )
    .await;
    run(&p).await.unwrap();
    rebuild(&p, &V2).await;
    rebuild(&p, &V3).await;
    assert_eq!(snapshots(&p, "m").len(), 1);
}

#[tokio::test]
async fn keep_snapshots_in_config_and_header_is_an_error() {
    let p = project(
        "",
        "-- pqflow: keep_snapshots=1\nSELECT id FROM events",
        "[models.m]\nkeep_snapshots = 2\n",
    )
    .await;
    let err = load_err(&p);
    assert!(
        err.contains("keep_snapshots") && err.contains("'m'"),
        "{err}"
    );
}

#[tokio::test]
async fn a_bad_keep_snapshots_is_a_load_error_naming_the_key() {
    for value in ["-1", "\"3\"", "1.5", "true"] {
        let top = project(
            &format!("keep_snapshots = {value}"),
            "SELECT id FROM events",
            "",
        )
        .await;
        let model = project(
            "",
            "SELECT id FROM events",
            &format!("[models.m]\nkeep_snapshots = {value}\n"),
        )
        .await;
        for p in [top, model] {
            let err = load_err(&p);
            assert!(err.contains("keep_snapshots"), "{value}: {err}");
        }
    }
    for value in ["-1", "x", "1.5", "\"2\""] {
        let p = project(
            "",
            &format!("-- pqflow: keep_snapshots={value}\nSELECT id FROM events"),
            "",
        )
        .await;
        let err = load_err(&p);
        assert!(err.contains("keep_snapshots"), "{value}: {err}");
    }
}

#[tokio::test]
async fn a_view_cannot_set_keep_snapshots_but_takes_the_default() {
    let p = project(
        "",
        "-- pqflow: materialized=view\n-- pqflow: keep_snapshots=2\nSELECT id FROM events",
        "",
    )
    .await;
    let err = load_err(&p);
    assert!(
        err.contains("keep_snapshots") && err.contains("view"),
        "{err}"
    );

    let p = project(
        "keep_snapshots = 2",
        "-- pqflow: materialized=view\nSELECT id FROM events",
        "",
    )
    .await;
    load_project(p.path()).unwrap();
}

#[tokio::test]
async fn a_failed_rebuild_keeps_the_output_and_the_snapshots() {
    let p = project(
        "keep_snapshots = 2",
        "SELECT id, CAST(country AS INT) AS c FROM events",
        "",
    )
    .await;
    write_events(&p, &[(1, 1, "10")]).await;
    run(&p).await.unwrap();
    write_events(&p, &[(1, 1, "10"), (2, 2, "20")]).await;
    run(&p).await.unwrap();
    assert_eq!(snapshots(&p, "m").len(), 1);

    write_events(&p, &[(1, 1, "10"), (2, 2, "20"), (3, 3, "oops")]).await;
    let snapshots_before = tree(&out(&p).join(".snapshots"));
    let output_before = std::fs::read(out(&p).join("m.parquet")).unwrap();
    run(&p).await.expect_err("the cast fails");
    assert_eq!(tree(&out(&p).join(".snapshots")), snapshots_before);
    assert_eq!(
        std::fs::read(out(&p).join("m.parquet")).unwrap(),
        output_before
    );
    assert_eq!(ids(&out(&p).join("m.parquet")).await, vec![1, 2]);
}

#[tokio::test]
async fn a_snapshot_that_cannot_be_made_keeps_the_output_and_leaves_no_staging() {
    let p = table("keep_snapshots = 2").await;
    run(&p).await.unwrap();
    // A file where the snapshots directory belongs.
    std::fs::write(out(&p).join(".snapshots"), "in the way").unwrap();
    let output_before = std::fs::read(out(&p).join("m.parquet")).unwrap();

    write_events(&p, &V2).await;
    let err = format!("{:#}", run(&p).await.unwrap_err());
    assert!(err.contains("'m'") && err.contains("snapshot"), "{err}");
    assert_eq!(
        std::fs::read(out(&p).join("m.parquet")).unwrap(),
        output_before
    );
    assert!(!out(&p).join(".m.staging").exists());
}

#[tokio::test]
async fn views_make_no_snapshots_and_a_table_turned_view_loses_its_output() {
    let p = table("keep_snapshots = 2").await;
    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT id FROM m",
    );
    run(&p).await.unwrap();
    rebuild(&p, &V2).await;
    assert!(snapshots(&p, "v").is_empty());
    assert!(!out(&p).join(".snapshots/v").exists());

    let before = snapshots(&p, "m");
    p.write(
        "models/m.sql",
        "-- pqflow: materialized=view\nSELECT id, country FROM events",
    );
    run(&p).await.unwrap();
    assert!(!out(&p).join("m.parquet").exists());
    assert_eq!(
        snapshots(&p, "m"),
        before,
        "no snapshot for the removed output"
    );
}

#[tokio::test]
async fn appends_and_lookback_make_no_snapshots_but_full_refresh_does() {
    let p = project(
        "keep_snapshots = 3",
        &format!("{INCREMENTAL}SELECT id, ts, country FROM events"),
        "",
    )
    .await;
    run(&p).await.unwrap();
    write_events(&p, &V2).await;
    run(&p).await.unwrap();
    assert!(
        !out(&p).join(".snapshots").exists(),
        "an append is no replacement"
    );

    let options = RunOptions {
        full_refresh: true,
        ..RunOptions::default()
    };
    write_events(&p, &V3).await;
    run_with(&p, options).await.unwrap();
    let found = snapshots(&p, "m");
    assert_eq!(found.len(), 1);
    let old = snapshot_dir(&p, "m", &found[0]).join("m");
    assert!(
        old.is_dir(),
        "the old directory output is kept as a directory"
    );
    assert_eq!(ids(&old).await, vec![1, 2]);
    assert_eq!(current_ids(&p, "m").await, vec![1, 2, 3]);

    let p = project(
        "keep_snapshots = 3",
        &format!(
            "{INCREMENTAL}-- pqflow: partition_by=day\n-- pqflow: lookback=\"3 days\"\n\
             SELECT id, ts, CAST(ts AS DATE) AS day, country FROM events"
        ),
        "",
    )
    .await;
    run(&p).await.unwrap();
    write_events(&p, &V3).await;
    run(&p).await.unwrap();
    write_events(&p, &V4).await;
    run(&p).await.unwrap();
    assert!(
        !out(&p).join(".snapshots").exists(),
        "a lookback run keeps none"
    );
}

#[tokio::test]
async fn a_layout_change_snapshots_the_old_layout() {
    let p = table("keep_snapshots = 3").await;
    run(&p).await.unwrap();

    p.write(
        "models/m.sql",
        "-- pqflow: partition_by=country\nSELECT id, country FROM events",
    );
    write_events(&p, &V2).await;
    run(&p).await.unwrap();
    let found = snapshots(&p, "m");
    assert_eq!(found.len(), 1);
    let file = snapshot_dir(&p, "m", &found[0]).join("m.parquet");
    assert!(file.is_file());
    assert_eq!(ids(&file).await, vec![1]);
    assert!(out(&p).join("m").is_dir());
    assert!(!out(&p).join("m.parquet").exists());

    p.write("models/m.sql", "SELECT id, country FROM events");
    write_events(&p, &V3).await;
    run(&p).await.unwrap();
    let found = snapshots(&p, "m");
    assert_eq!(found.len(), 2);
    let dir = snapshot_dir(&p, "m", &found[1]).join("m");
    assert!(dir.is_dir());
    assert_eq!(ids_in_directory(&dir).await, vec![1, 2]);
    assert!(!out(&p).join("m").exists());
}

/// Ids in a Hive-partitioned directory; the partition column comes back as text.
async fn ids_in_directory(dir: &Path) -> Vec<i64> {
    let ctx = SessionContext::new();
    let df = ctx
        .read_parquet(
            format!("{}/", dir.display()),
            ParquetReadOptions::default().table_partition_cols(vec![(
                "country".to_string(),
                datafusion::arrow::datatypes::DataType::Utf8,
            )]),
        )
        .await
        .unwrap();
    ctx.register_table("t", df.into_view()).unwrap();
    first_column(&ctx, "SELECT id FROM t ORDER BY id").await
}

#[tokio::test]
async fn rollback_restores_the_newest_snapshot() {
    let p = table("keep_snapshots = 3").await;
    run(&p).await.unwrap();
    rebuild(&p, &V2).await;
    let newest = rebuild(&p, &V3).await;
    assert_eq!(current_ids(&p, "m").await, vec![1, 2, 3]);

    let restored = rollback(&p, "m").await.unwrap();
    assert_eq!(restored, newest);
    assert_eq!(current_ids(&p, "m").await, vec![1, 2]);
    assert!(!snapshot_dir(&p, "m", &newest).exists());
}

#[tokio::test]
async fn rollback_keeps_the_replaced_output_as_a_newer_snapshot() {
    let p = table("keep_snapshots = 3").await;
    run(&p).await.unwrap();
    let old = rebuild(&p, &V2).await;
    assert_eq!(current_ids(&p, "m").await, vec![1, 2]);

    rollback(&p, "m").await.unwrap();
    assert_eq!(current_ids(&p, "m").await, vec![1]);
    let found = snapshots(&p, "m");
    assert_eq!(found.len(), 1);
    assert!(found[0] > old, "{} should be newer than {old}", found[0]);

    // A second rollback undoes the first.
    rollback(&p, "m").await.unwrap();
    assert_eq!(current_ids(&p, "m").await, vec![1, 2]);
}

#[tokio::test]
async fn rollback_deletes_the_replaced_output_without_keep_snapshots() {
    let p = table("keep_snapshots = 2").await;
    run(&p).await.unwrap();
    rebuild(&p, &V2).await;
    // The project stops keeping snapshots; the old one can still be restored.
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    rollback(&p, "m").await.unwrap();
    assert_eq!(current_ids(&p, "m").await, vec![1]);
    assert!(snapshots(&p, "m").is_empty());
}

#[tokio::test]
async fn rollback_restores_a_directory_snapshot_as_a_directory() {
    let p = project(
        "keep_snapshots = 2",
        &format!("{INCREMENTAL}SELECT id, ts, country FROM events"),
        "",
    )
    .await;
    run(&p).await.unwrap();
    write_events(&p, &V2).await;
    run(&p).await.unwrap();
    write_events(&p, &V3).await;
    run_with(
        &p,
        RunOptions {
            full_refresh: true,
            ..RunOptions::default()
        },
    )
    .await
    .unwrap();

    rollback(&p, "m").await.unwrap();
    assert!(out(&p).join("m").is_dir());
    assert_eq!(current_ids(&p, "m").await, vec![1, 2]);
}

#[tokio::test]
async fn rollback_drops_the_state_so_only_that_model_rebuilds() {
    let p = table("keep_snapshots = 2").await;
    p.write("models/peer.sql", "SELECT id FROM events");
    run(&p).await.unwrap();
    rebuild(&p, &V2).await;
    // Everything is up to date now.
    let up_to_date = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    assert!(run_with(&p, up_to_date.clone()).await.unwrap().is_empty());

    rollback(&p, "m").await.unwrap();
    let state_text = std::fs::read_to_string(out(&p).join(state::STATE_FILE)).unwrap();
    assert!(!state_text.contains("[models.m]"), "{state_text}");
    assert!(state_text.contains("[models.peer]"), "{state_text}");

    let rebuilt = run_with(&p, up_to_date).await.unwrap();
    assert_eq!(rebuilt, vec!["m".to_string()]);
}

#[tokio::test]
async fn rollback_failures_name_the_model_and_change_nothing() {
    let p = table("keep_snapshots = 2").await;
    run(&p).await.unwrap();
    let before = tree(p.path());

    let err = format!("{:#}", rollback(&p, "m").await.unwrap_err());
    assert!(err.contains("'m'") && err.contains("no snapshots"), "{err}");
    let err = format!("{:#}", rollback(&p, "nope").await.unwrap_err());
    assert!(err.contains("nope"), "{err}");
    assert_eq!(tree(p.path()), before);

    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT id FROM m",
    );
    let err = format!("{:#}", rollback(&p, "v").await.unwrap_err());
    assert!(err.contains("'v'") && err.contains("view"), "{err}");
}

#[tokio::test]
async fn as_of_reads_the_snapshot_where_there_is_one() {
    let p = table("keep_snapshots = 2").await;
    p.write("models/peer.sql", "SELECT id FROM events");
    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT id FROM m",
    );
    run(&p).await.unwrap();
    let id = rebuild(&p, &V2).await;

    assert_eq!(ids_as_of(&p, "m", &id).await, vec![1]);
    assert_eq!(ids_as_of(&p, "v", &id).await, vec![1], "views follow");
    assert_eq!(current_ids(&p, "m").await, vec![1, 2]);
}

#[tokio::test]
async fn as_of_reads_current_rows_for_a_model_without_that_snapshot() {
    let p = table("keep_snapshots = 2").await;
    p.write(
        "models/other.sql",
        "-- pqflow: keep_snapshots=0\nSELECT id FROM events",
    );
    run(&p).await.unwrap();
    let id = rebuild(&p, &V2).await;
    assert_eq!(ids_as_of(&p, "m", &id).await, vec![1]);
    assert_eq!(ids_as_of(&p, "other", &id).await, vec![1, 2]);
}

#[tokio::test]
async fn as_of_with_an_unknown_run_id_names_it() {
    let p = table("keep_snapshots = 2").await;
    run(&p).await.unwrap();
    rebuild(&p, &V2).await;
    let err = as_of_error(&p, "20000101T000000000000").await;
    assert!(err.contains("20000101T000000000000"), "{err}");
}

#[tokio::test]
async fn as_of_reads_a_snapshot_from_before_a_layout_change() {
    let p = table("keep_snapshots = 2").await;
    run(&p).await.unwrap();
    p.write(
        "models/m.sql",
        "-- pqflow: partition_by=country\nSELECT id, country FROM events",
    );
    let id = rebuild(&p, &V2).await;
    assert_eq!(ids_as_of(&p, "m", &id).await, vec![1]);
}

#[tokio::test]
async fn unsafe_names_are_refused_before_any_file_is_touched() {
    let p = table("keep_snapshots = 2").await;
    run(&p).await.unwrap();
    rebuild(&p, &V2).await;
    let before = tree(p.path());
    for bad in ["../x", "a/b", "a\\b", "..", "x..y", "", "a\0b"] {
        let err = as_of_error(&p, bad).await;
        assert!(err.contains("invalid run id"), "{bad:?}: {err}");
        let err = format!("{:#}", rollback(&p, bad).await.unwrap_err());
        assert!(err.contains("invalid model name"), "{bad:?}: {err}");
        assert_eq!(tree(p.path()), before, "{bad:?} changed files");
    }
}

#[tokio::test]
async fn a_source_inside_the_snapshots_is_refused_before_anything_is_written() {
    for source in [
        "out/.snapshots",
        "out/.snapshots/m",
        "out/.snapshots/m/x/y.parquet",
    ] {
        let p = project("keep_snapshots = 2", "SELECT id FROM events", "").await;
        p.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"out\"\nkeep_snapshots = 2\n[sources]\nevents = \"{source}\"\n"
            ),
        );
        let before = tree(p.path());
        let (cfg, dag) = load_project(p.path()).unwrap();
        let err = runner::run_with(p.path(), &cfg, &dag, &RunOptions::default())
            .await
            .expect_err("the run should be refused");
        let err = format!("{err:#}");
        assert!(
            err.contains("overlaps") && err.contains("snapshots"),
            "{source}: {err}"
        );
        assert!(err.contains("nothing was written"), "{err}");
        assert_eq!(tree(p.path()), before, "{source}");
    }
}

#[tokio::test]
async fn snapshots_on_remote_output_dirs_fail_before_anything_is_written() {
    let p = project("keep_snapshots = 2", "SELECT id FROM events", "").await;
    for scheme in ["s3", "gs", "az"] {
        p.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"{scheme}://bucket/out\"\nkeep_snapshots = 2\n\
                 [sources]\nevents = \"data/events.parquet\"\n"
            ),
        );
        let before = tree(p.path());
        let (cfg, dag) = load_project(p.path()).unwrap();
        let err = runner::run_with(p.path(), &cfg, &dag, &RunOptions::default())
            .await
            .expect_err("a run keeping snapshots on remote storage should fail");
        let err = format!("{err:#}");
        let prefix = format!("{scheme}://");
        assert!(
            err.contains("'m'") && err.contains("local") && err.contains(&prefix),
            "{err}"
        );

        let err = format!("{:#}", rollback(&p, "m").await.unwrap_err());
        assert!(err.contains("local") && err.contains(&prefix), "{err}");
        let err = as_of_error(&p, "20260101T000000000000").await;
        assert!(err.contains("local") && err.contains(&prefix), "{err}");
        assert_eq!(tree(p.path()), before, "{scheme}");
    }
}

fn pqflow(project: &TempProject, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .args(args)
        .output()
        .unwrap()
}

fn stdout(output: &std::process::Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[tokio::test]
async fn the_run_prints_its_id_and_a_line_per_snapshot_kept() {
    let p = table("keep_snapshots = 2").await;
    let first = stdout(&pqflow(&p, &["run", "--full"]));
    let id_line = first
        .lines()
        .find(|l| l.starts_with("run id: "))
        .unwrap_or_else(|| panic!("no run id in {first}"));
    assert!(!first.contains("snapshot m"), "{first}");
    assert!(!id_line.is_empty());

    write_events(&p, &V2).await;
    let second = stdout(&pqflow(&p, &["run", "--full"]));
    let run_id = second
        .lines()
        .find_map(|l| l.strip_prefix("run id: "))
        .unwrap()
        .to_string();
    assert!(
        second
            .lines()
            .any(|l| l == format!("snapshot m -> .snapshots/m/{run_id}")),
        "{second}"
    );
    assert!(snapshot_dir(&p, "m", &run_id).is_dir());

    // The CLI reads it back, and rolls it back.
    let queried = stdout(&pqflow(
        &p,
        &["query", "--as-of", &run_id, "SELECT COUNT(*) AS n FROM m"],
    ));
    assert!(queried.contains("| 1 "), "{queried}");
    let rolled = stdout(&pqflow(&p, &["rollback", "m"]));
    assert!(rolled.contains("m") && rolled.contains(&run_id), "{rolled}");
    assert_eq!(current_ids(&p, "m").await, vec![1]);

    let plain = table("").await;
    let output = stdout(&pqflow(&plain, &["run", "--full"]));
    assert!(output.contains("run id: "), "{output}");
    assert!(!output.contains("snapshot m"), "{output}");
}

#[test]
fn run_ids_are_fixed_width_path_safe_and_increasing() {
    assert_eq!(snapshot::utc_stamp(0), "19700101T000000000000");
    assert_eq!(
        snapshot::utc_stamp(1_700_000_000_123_456),
        "20231114T221320123456"
    );
    // A leap day.
    assert_eq!(
        snapshot::utc_stamp(1_709_210_096_000_001),
        "20240229T123456000001"
    );
    let ids: Vec<String> = (0..50).map(|_| snapshot::new_run_id()).collect();
    for id in &ids {
        assert_eq!(id.len(), 21, "{id}");
        assert!(
            id.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'),
            "{id}"
        );
    }
    let sorted: BTreeSet<&String> = ids.iter().collect();
    assert_eq!(sorted.len(), ids.len(), "ids repeat");
    assert!(ids.windows(2).all(|w| w[0] < w[1]), "ids do not increase");
}
