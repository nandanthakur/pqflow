//! `unique_key`: an incremental model merges changed rows into its output.

use crate::common::TempProject;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::parquet::basic::Compression;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::config::Config;
use pqflow::internals::dag::Dag;
use pqflow::internals::event::Events;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, snapshot, Loading, Work};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::{Path, PathBuf};

pub const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
pub const KEY: &str = "-- pqflow: unique_key=id\n";
pub const SELECT: &str = "SELECT id, sub, ts, val FROM src";

/// One source row: `id` is SQL text so a test can pass `NULL`; the timestamp
/// is that day of January 2026.
pub fn t(id: &str, sub: &str, day: u32, val: &str) -> String {
    format!("({id}, '{sub}', TIMESTAMP '2026-01-{day:02} 00:00:00', '{val}')")
}

pub async fn write_src(project: &TempProject, rows: &[String]) {
    let path = project.path().join("data/src.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let sql = format!(
        "COPY (SELECT * FROM (VALUES {}) AS v(id, sub, ts, val)) TO '{}' STORED AS PARQUET",
        rows.join(", "),
        path.display()
    );
    SessionContext::new()
        .sql(&sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

/// A project with the source `src` and a model `m` with the given text.
pub async fn project(model: &str, rows: &[String]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n",
    );
    project.write("models/m.sql", model);
    write_src(&project, rows).await;
    project
}

fn merge_model(header: &str) -> String {
    format!("{INCREMENTAL}{KEY}{header}{SELECT}")
}

pub async fn run_with(
    project: &TempProject,
    options: &RunOptions<'_>,
) -> anyhow::Result<Vec<String>> {
    let loaded = load_project(project.path())?;
    let stats = runner::run_with(&Work::on(&loaded), options).await?;
    Ok(stats.into_iter().map(|s| s.name).collect())
}

pub async fn run(project: &TempProject) -> anyhow::Result<Vec<String>> {
    run_with(project, &RunOptions::default()).await
}

pub async fn run_full(project: &TempProject) -> anyhow::Result<Vec<String>> {
    let options = RunOptions {
        full_refresh: true,
        ..RunOptions::default()
    };
    run_with(project, &options).await
}

pub fn out(project: &TempProject) -> PathBuf {
    project.path().join("out/m")
}

/// `id|sub|val` of every row of the output, sorted. `sub` is a partition
/// column when `partitioned`.
pub async fn rows(project: &TempProject, partitioned: bool) -> Vec<String> {
    let ctx = SessionContext::new();
    let mut options = ParquetReadOptions::default();
    if partitioned {
        options = options.table_partition_cols(vec![("sub".to_string(), DataType::Utf8)]);
    }
    let dir = format!("{}/", out(project).display());
    ctx.register_parquet("o", &dir, options).await.unwrap();
    let batches = ctx
        .sql("SELECT id, sub, val FROM o ORDER BY id, sub, val")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut found = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = (0..3)
                .map(|c| array_value_to_string(batch.column(c), row).unwrap())
                .collect();
            found.push(cells.join("|"));
        }
    }
    found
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
                found.insert(path.clone(), Some(std::fs::read(&path).unwrap()));
            }
        }
    }
    let mut found = BTreeMap::new();
    walk(dir, &mut found);
    found
}

fn parquet_files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(parquet_files(&path));
        } else if path.extension().is_some_and(|e| e == "parquet") {
            found.push(path);
        }
    }
    found.sort();
    found
}

pub fn dag_error(sql: &str) -> String {
    let models = BTreeMap::from([("m".to_string(), sql.to_string())]);
    format!("{:#}", Dag::from_sql(models, &BTreeSet::new()).unwrap_err())
}

#[test]
fn header_and_config_each_set_unique_key_but_not_both() {
    let header = format!("{INCREMENTAL}{KEY}{SELECT}");
    let from_header = Dag::from_sql(
        BTreeMap::from([("m".to_string(), header.clone())]),
        &BTreeSet::new(),
    )
    .unwrap();
    assert_eq!(from_header.get("m").unwrap().unique_key, ["id"]);

    let cfg: Config = toml::from_str(
        "[sources]\n[models.m]\nunique_key = [\"id\", \"sub\"]\n\
         materialized = \"incremental\"\nupdated_at = \"ts\"\n",
    )
    .unwrap();
    let from_config = Dag::from_sql(
        BTreeMap::from([("m".to_string(), SELECT.to_string())]),
        &BTreeSet::new(),
    )
    .unwrap()
    .with_settings(&cfg.models.settings)
    .unwrap();
    assert_eq!(from_config.get("m").unwrap().unique_key, ["id", "sub"]);

    let cfg: Config = toml::from_str("[sources]\n[models.m]\nunique_key = [\"id\"]\n").unwrap();
    let err = Dag::from_sql(
        BTreeMap::from([("m".to_string(), header)]),
        &BTreeSet::new(),
    )
    .unwrap()
    .with_settings(&cfg.models.settings)
    .unwrap_err();
    assert!(err.to_string().contains("sets unique_key in both"), "{err}");

    let twice = format!("{KEY}{KEY}{SELECT}");
    assert!(dag_error(&twice).contains("unique_key is set twice"));
}

#[test]
fn rejects_unique_key_without_incremental_or_with_lookback_or_refresh_or_empty() {
    for (sql, expected) in [
        (
            "-- pqflow: unique_key=id\nSELECT 1 AS id".to_string(),
            "model 'm' sets unique_key but is not materialized = incremental",
        ),
        (
            "-- pqflow: materialized=view\n-- pqflow: unique_key=id\nSELECT 1 AS id".to_string(),
            "model 'm' sets unique_key but is not materialized = incremental",
        ),
        (
            format!("{INCREMENTAL}{KEY}-- pqflow: partition_by=sub\n-- pqflow: lookback=\"3 days\"\n{SELECT}"),
            "model 'm' sets both lookback and unique_key",
        ),
        (
            format!(
                "{INCREMENTAL}{KEY}-- pqflow: partition_by=day\n\
                 -- pqflow: refresh=[{{ within = \"3 days\", every = \"run\" }}]\n{SELECT}"
            ),
            "model 'm' sets both refresh and unique_key",
        ),
        (
            format!("{INCREMENTAL}-- pqflow: unique_key=[]\n{SELECT}"),
            "model 'm': unique_key '[]' has an empty column name",
        ),
    ] {
        let err = dag_error(&sql);
        assert!(err.contains(expected), "{sql}: {err}");
    }

    let cfg: Config = toml::from_str(
        "[sources]\n[models.m]\nunique_key = []\nmaterialized = \"incremental\"\n\
         updated_at = \"ts\"\n",
    )
    .unwrap();
    let err = Dag::from_sql(
        BTreeMap::from([("m".to_string(), SELECT.to_string())]),
        &BTreeSet::new(),
    )
    .unwrap()
    .with_settings(&cfg.models.settings)
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("model 'm' sets unique_key with no columns"),
        "{err}"
    );
}

#[tokio::test]
async fn updates_a_changed_row_adds_a_new_key_and_keeps_the_rest() {
    let first = [t("1", "a", 1, "one"), t("2", "a", 2, "two")];
    let project = project(&merge_model(""), &first).await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|one", "2|a|two"]);

    write_src(
        &project,
        &[
            t("1", "a", 1, "one"),
            t("2", "a", 3, "two-new"),
            t("3", "a", 4, "three"),
        ],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(
        rows(&project, false).await,
        ["1|a|one", "2|a|two-new", "3|a|three"]
    );
    assert_eq!(parquet_files(&out(&project)).len(), 1);

    // Nothing new: the same rows.
    run(&project).await.unwrap();
    assert_eq!(
        rows(&project, false).await,
        ["1|a|one", "2|a|two-new", "3|a|three"]
    );
}

#[tokio::test]
async fn a_composite_key_matches_only_when_every_column_does() {
    let header = "-- pqflow: unique_key=[\"id\", \"sub\"]\n";
    let model = format!("{INCREMENTAL}{header}{SELECT}");
    let project = project(&model, &[t("1", "a", 1, "1a"), t("1", "b", 1, "1b")]).await;
    run(&project).await.unwrap();

    write_src(
        &project,
        &[
            t("1", "a", 1, "1a"),
            t("1", "b", 1, "1b"),
            t("1", "a", 2, "1a-new"),
            t("2", "b", 2, "2b"),
        ],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(
        rows(&project, false).await,
        ["1|a|1a-new", "1|b|1b", "2|b|2b"]
    );
}

#[tokio::test]
async fn a_key_column_named_n_merges_and_reports_a_tie() {
    let header = "-- pqflow: unique_key=n\n";
    let model = format!("{INCREMENTAL}{header}SELECT id AS n, id, sub, ts, val FROM src");
    let project = project(&model, &[t("1", "a", 1, "one"), t("2", "a", 2, "two")]).await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|one", "2|a|two"]);

    write_src(&project, &[t("2", "a", 3, "two-new")]).await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|one", "2|a|two-new"]);

    write_src(&project, &[t("2", "a", 4, "x"), t("2", "a", 4, "y")]).await;
    let err = format!("{:#}", run(&project).await.unwrap_err());
    assert!(
        err.contains("different rows with the same unique_key (n)"),
        "{err}"
    );
}

#[tokio::test]
async fn a_row_at_the_watermark_replaces_its_copy_and_an_older_correction_is_missed() {
    let project = project(
        &merge_model(""),
        &[t("1", "a", 1, "one"), t("2", "a", 2, "two")],
    )
    .await;
    run(&project).await.unwrap();

    write_src(
        &project,
        &[t("1", "a", 1, "one-corrected"), t("2", "a", 2, "two-again")],
    )
    .await;
    run(&project).await.unwrap();
    // Row 2 is at the watermark and is re-read; row 1 is older and is not.
    assert_eq!(rows(&project, false).await, ["1|a|one", "2|a|two-again"]);
}

#[tokio::test]
async fn a_key_that_changes_partition_has_one_row_in_the_new_partition() {
    let model = merge_model("-- pqflow: partition_by=sub\n");
    let project = project(&model, &[t("1", "a", 1, "one"), t("2", "b", 1, "two")]).await;
    run(&project).await.unwrap();
    assert!(out(&project).join("sub=a").is_dir());

    write_src(
        &project,
        &[t("1", "b", 2, "one-moved"), t("2", "b", 1, "two")],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, true).await, ["1|b|one-moved", "2|b|two"]);
    assert!(!out(&project).join("sub=a").exists());
    assert!(out(&project).join("sub=b").is_dir());
}

#[tokio::test]
async fn the_newest_of_several_versions_of_a_key_wins() {
    let versions = [
        t("1", "a", 2, "middle"),
        t("1", "a", 3, "newest"),
        t("1", "a", 1, "oldest"),
    ];
    let project = project(&merge_model(""), &versions).await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|newest"]);

    // The same inside one later run, next to a new key.
    write_src(
        &project,
        &[
            t("1", "a", 3, "newest"),
            t("2", "a", 4, "v1"),
            t("2", "a", 6, "v3"),
            t("2", "a", 5, "v2"),
        ],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|newest", "2|a|v3"]);
}

#[tokio::test]
async fn identical_duplicate_rows_count_once() {
    let project = project(
        &merge_model(""),
        &[
            t("1", "a", 1, "one"),
            t("1", "a", 1, "one"),
            t("2", "a", 1, "two"),
        ],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|one", "2|a|two"]);

    write_src(
        &project,
        &[t("2", "a", 2, "two-new"), t("2", "a", 2, "two-new")],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|one", "2|a|two-new"]);
}

#[tokio::test]
async fn different_rows_with_the_same_key_and_newest_timestamp_fail_the_model() {
    let project = project(&merge_model(""), &[t("1", "a", 1, "one")]).await;
    let conflict = [
        t("1", "a", 1, "one"),
        t("2", "a", 2, "x"),
        t("2", "a", 2, "y"),
    ];

    // First build: nothing is written.
    write_src(&project, &conflict).await;
    let err = format!("{:#}", run(&project).await.unwrap_err());
    assert!(
        err.contains("model 'm'") && err.contains("unique_key (id)"),
        "{err}"
    );
    assert!(!out(&project).exists());

    // A later run and a full refresh leave the old output as it was.
    write_src(&project, &[t("1", "a", 1, "one")]).await;
    run(&project).await.unwrap();
    let before = tree(&out(&project));
    write_src(&project, &conflict).await;
    for full in [false, true] {
        let result = if full {
            run_full(&project).await
        } else {
            run(&project).await
        };
        let err = format!("{:#}", result.unwrap_err());
        assert!(
            err.contains("model 'm'") && err.contains("unique_key (id)"),
            "{err}"
        );
        assert_eq!(tree(&out(&project)), before);
        assert_eq!(rows(&project, false).await, ["1|a|one"]);
    }
    assert!(!project.path().join("out/.m.staging").exists());
}

#[tokio::test]
async fn a_tie_that_is_not_the_newest_timestamp_is_not_a_conflict() {
    let project = project(
        &merge_model(""),
        &[
            t("1", "a", 1, "x"),
            t("1", "a", 1, "y"),
            t("1", "a", 2, "z"),
        ],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|z"]);
}

#[tokio::test]
async fn a_null_key_in_a_row_the_run_reads_fails_the_model() {
    let project = project(&merge_model(""), &[t("1", "a", 1, "one")]).await;
    let with_null = [t("1", "a", 1, "one"), t("NULL", "a", 2, "bad")];

    write_src(&project, &with_null).await;
    let err = format!("{:#}", run(&project).await.unwrap_err());
    assert!(
        err.contains("model 'm'") && err.contains("NULL in unique_key (id)"),
        "{err}"
    );
    assert!(!out(&project).exists());

    write_src(&project, &[t("1", "a", 1, "one")]).await;
    run(&project).await.unwrap();
    let before = tree(&out(&project));
    write_src(&project, &with_null).await;
    for full in [false, true] {
        let result = if full {
            run_full(&project).await
        } else {
            run(&project).await
        };
        let err = format!("{:#}", result.unwrap_err());
        assert!(err.contains("NULL in unique_key (id)"), "{err}");
        assert_eq!(tree(&out(&project)), before);
    }
}

#[tokio::test]
async fn a_null_key_in_an_old_row_that_is_not_read_again_does_not_fail() {
    // Built as an append model, which allows NULL ids.
    let project = project(
        &format!("{INCREMENTAL}{SELECT}"),
        &[t("NULL", "a", 1, "old"), t("1", "a", 2, "one")],
    )
    .await;
    run(&project).await.unwrap();

    project.write("models/m.sql", &merge_model(""));
    write_src(
        &project,
        &[
            t("NULL", "a", 1, "old"),
            t("1", "a", 2, "one"),
            t("1", "a", 3, "one-new"),
        ],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|one-new", "|a|old"]);
}

#[tokio::test]
async fn full_refresh_rebuilds_from_the_select() {
    let project = project(
        &merge_model(""),
        &[t("1", "a", 1, "one"), t("2", "a", 2, "two")],
    )
    .await;
    run(&project).await.unwrap();

    write_src(
        &project,
        &[t("2", "a", 2, "two"), t("3", "a", 1, "old-three")],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|one", "2|a|two"]);

    run_full(&project).await.unwrap();
    // Row 1 is gone from the source; row 3 is older than the watermark but is read.
    assert_eq!(rows(&project, false).await, ["2|a|two", "3|a|old-three"]);
}

#[tokio::test]
async fn keep_snapshots_keeps_the_pre_merge_output_for_rollback() {
    let project = project(
        &merge_model("-- pqflow: keep_snapshots=1\n"),
        &[t("1", "a", 1, "one")],
    )
    .await;
    run(&project).await.unwrap();
    write_src(
        &project,
        &[t("1", "a", 2, "one-new"), t("2", "a", 2, "two")],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|one-new", "2|a|two"]);

    let loaded = load_project(project.path()).unwrap();
    snapshot::rollback(&loaded, "m", &Events::default())
        .await
        .unwrap();
    assert_eq!(rows(&project, false).await, ["1|a|one"]);
}

#[tokio::test]
async fn sort_by_options_and_target_rows_per_file_apply_to_the_merged_output() {
    let header = "-- pqflow: sort_by=[\"id DESC\"]\n-- pqflow: compression=zstd(3)\n";
    let project = project(&merge_model(header), &[t("1", "a", 1, "one")]).await;
    run(&project).await.unwrap();
    write_src(
        &project,
        &[
            t("1", "a", 1, "one"),
            t("2", "a", 2, "two"),
            t("3", "a", 2, "three"),
        ],
    )
    .await;
    run(&project).await.unwrap();

    let files = parquet_files(&out(&project));
    assert_eq!(files.len(), 1);
    let ctx = SessionContext::new();
    let batches = ctx
        .read_parquet(files[0].to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap()
        .select_columns(&["id"])
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids: Vec<String> = batches
        .iter()
        .flat_map(|b| (0..b.num_rows()).map(|r| array_value_to_string(b.column(0), r).unwrap()))
        .collect();
    assert_eq!(ids, ["3", "2", "1"]);
    let reader = SerializedFileReader::new(File::open(&files[0]).unwrap()).unwrap();
    for group in reader.metadata().row_groups() {
        for column in group.columns() {
            assert!(
                matches!(column.compression(), Compression::ZSTD(_)),
                "{:?}",
                column.compression()
            );
        }
    }

    // Chunks of two rows inside a partition.
    let header = "-- pqflow: partition_by=sub\n-- pqflow: target_rows_per_file=2\n";
    let rows_a = [
        t("1", "a", 1, "1"),
        t("2", "a", 1, "2"),
        t("3", "a", 1, "3"),
    ];
    let project = self::project(&merge_model(header), &rows_a).await;
    run(&project).await.unwrap();
    write_src(
        &project,
        &[
            t("3", "a", 1, "3"),
            t("4", "a", 2, "4"),
            t("5", "b", 2, "5"),
        ],
    )
    .await;
    run(&project).await.unwrap();
    // Four rows in `a` make two files; the `b` row makes one.
    assert_eq!(parquet_files(&out(&project).join("sub=a")).len(), 2);
    assert_eq!(parquet_files(&out(&project).join("sub=b")).len(), 1);
    assert_eq!(rows(&project, true).await.len(), 5);
}

#[tokio::test]
async fn an_added_column_is_null_for_untouched_rows_under_append_new_columns() {
    let model = |select: &str, header: &str| format!("{INCREMENTAL}{KEY}{header}{select}");
    let old_select = "SELECT id, ts, val FROM src";
    let new_select = "SELECT id, ts, val, 'x' || val AS extra FROM src";
    let project = project(
        &model(
            old_select,
            "-- pqflow: on_schema_change=append_new_columns\n",
        ),
        &[t("1", "a", 1, "one"), t("2", "a", 2, "two")],
    )
    .await;
    run(&project).await.unwrap();

    project.write(
        "models/m.sql",
        &model(
            new_select,
            "-- pqflow: on_schema_change=append_new_columns\n",
        ),
    );
    write_src(
        &project,
        &[
            t("2", "a", 3, "two-new"),
            t("3", "a", 4, "three"),
            t("1", "a", 1, "one"),
        ],
    )
    .await;
    run(&project).await.unwrap();
    let ctx = SessionContext::new();
    let dir = format!("{}/", out(&project).display());
    let batches = ctx
        .read_parquet(&dir, ParquetReadOptions::default())
        .await
        .unwrap()
        .sort(vec![col("id").sort(true, false)])
        .unwrap()
        .select_columns(&["id", "extra"])
        .unwrap()
        .collect()
        .await
        .unwrap();
    let cells: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|r| {
                format!(
                    "{}|{}",
                    array_value_to_string(b.column(0), r).unwrap(),
                    array_value_to_string(b.column(1), r).unwrap()
                )
            })
        })
        .collect();
    assert_eq!(cells, ["1|", "2|xtwo-new", "3|xthree"]);
}

#[tokio::test]
async fn an_added_column_fails_under_the_default_and_keeps_the_old_output() {
    let old_select = "SELECT id, ts, val FROM src";
    let new_select = "SELECT id, ts, val, 1 AS extra FROM src";
    let project = project(
        &format!("{INCREMENTAL}{KEY}{old_select}"),
        &[t("1", "a", 1, "one")],
    )
    .await;
    run(&project).await.unwrap();
    let before = tree(&out(&project));

    project.write("models/m.sql", &format!("{INCREMENTAL}{KEY}{new_select}"));
    write_src(&project, &[t("2", "a", 2, "two")]).await;
    let err = format!("{:#}", run(&project).await.unwrap_err());
    assert!(err.contains("--full-refresh"), "{err}");
    assert_eq!(tree(&out(&project)), before);
}

#[tokio::test]
async fn a_unique_key_column_that_is_not_selected_fails_before_anything_is_written() {
    let model = format!("{INCREMENTAL}-- pqflow: unique_key=nope\n{SELECT}");
    let project = project(&model, &[t("1", "a", 1, "one")]).await;
    let err = format!("{:#}", run(&project).await.unwrap_err());
    assert!(
        err.contains("model 'm'")
            && err.contains("'nope'")
            && err.contains("not one of its columns"),
        "{err}"
    );
    assert!(!out(&project).exists());
}

#[tokio::test]
async fn unique_key_changes_the_fingerprint_and_shows_in_the_catalog() {
    let project = project(&format!("{INCREMENTAL}{SELECT}"), &[t("1", "a", 1, "one")]).await;
    project.write("models/n.sql", "SELECT id FROM src");
    let skipping = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let built = |names: Vec<String>| names.iter().filter(|n| *n == "m").count();
    assert_eq!(built(run_with(&project, &skipping).await.unwrap()), 1);
    assert_eq!(built(run_with(&project, &skipping).await.unwrap()), 0);

    // Only the settings change, not the SQL.
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n\
         [models.m]\nunique_key = [\"id\"]\n",
    );
    assert_eq!(built(run_with(&project, &skipping).await.unwrap()), 1);
    assert_eq!(built(run_with(&project, &skipping).await.unwrap()), 0);

    let loaded = load_project(project.path()).unwrap();
    let doc: serde_json::Value =
        serde_json::from_str(&to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap())
            .unwrap();
    let setting = |name: &str| {
        doc["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["name"] == name)
            .unwrap()["settings"]["unique_key"]
            .clone()
    };
    assert_eq!(setting("m"), serde_json::json!(["id"]));
    assert!(setting("n").is_null());
}

#[tokio::test]
async fn a_model_without_unique_key_still_appends_only_strictly_newer_rows() {
    let project = project(
        &format!("{INCREMENTAL}{SELECT}"),
        &[t("1", "a", 1, "one"), t("2", "a", 2, "two")],
    )
    .await;
    run(&project).await.unwrap();
    write_src(
        &project,
        &[t("2", "a", 2, "two-changed"), t("3", "a", 3, "three")],
    )
    .await;
    run(&project).await.unwrap();
    assert_eq!(
        rows(&project, false).await,
        ["1|a|one", "2|a|two", "3|a|three"]
    );
}

#[tokio::test]
async fn a_changed_variable_rebuilds_the_whole_output_from_the_select() {
    let model = merge_model("").replace("FROM src", "FROM src WHERE id >= $min_id");
    let project = project(
        &model,
        &[
            t("1", "a", 1, "one"),
            t("2", "a", 2, "two"),
            t("3", "a", 3, "three"),
        ],
    )
    .await;
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n[vars]\nmin_id = 1\n",
    );
    // The state, which records the variables, is only kept by skipping runs.
    let run_vars = |vars: &'static [&'static str]| {
        let project = &project;
        async move {
            let vars: Vec<String> = vars.iter().map(|v| v.to_string()).collect();
            let loaded = Loading::of(project.path()).with_vars(vars).load()?;
            let options = RunOptions {
                skip_up_to_date: true,
                ..RunOptions::default()
            };
            runner::run_with(&Work::on(&loaded), &options).await
        }
    };
    run_vars(&[]).await.unwrap();
    assert_eq!(
        rows(&project, false).await,
        ["1|a|one", "2|a|two", "3|a|three"]
    );

    // Row 1 leaves the source and row 4 arrives older than the watermark. A
    // merge would keep row 1 and miss row 4; the restart reads the SELECT.
    write_src(
        &project,
        &[
            t("2", "a", 2, "two"),
            t("3", "a", 3, "three"),
            t("4", "a", 1, "four"),
        ],
    )
    .await;
    run_vars(&["min_id=2"]).await.unwrap();
    assert_eq!(
        rows(&project, false).await,
        ["2|a|two", "3|a|three", "4|a|four"]
    );
}

/// A run that fails keeps the rows of the old value, and the next one must still know it.
#[tokio::test]
async fn a_changed_variable_rebuilds_also_after_a_failed_run() {
    let select = merge_model("").replace("FROM src", "FROM src WHERE id >= $min_id");
    let source = [t("1", "a", 1, "one"), t("2", "a", 2, "two")];
    let project = project(&select, &source).await;
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n[vars]\nmin_id = 1\n",
    );
    let run_vars = |vars: &'static str| {
        let project = &project;
        async move {
            let vars = vec![vars.to_string()];
            let loaded = Loading::of(project.path()).with_vars(vars).load()?;
            let options = RunOptions {
                skip_up_to_date: true,
                ..RunOptions::default()
            };
            runner::run_with(&Work::on(&loaded), &options).await
        }
    };
    run_vars("min_id=1").await.unwrap();
    project.write(
        "models/m.sql",
        &select.replace("SELECT ", "SELECT no_such_column, "),
    );
    run_vars("min_id=2").await.unwrap_err();
    project.write("models/m.sql", &select);
    run_vars("min_id=2").await.unwrap();
    assert_eq!(rows(&project, false).await, ["2|a|two"]);
}
