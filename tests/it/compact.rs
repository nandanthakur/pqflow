use crate::common::TempProject;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::prelude::*;
use pqflow::internals::config::Config;
use pqflow::internals::dag::Dag;
use pqflow::internals::event::Events;
use pqflow::internals::load_project;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{compact::compact, outcomes::Compaction};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
const PARTITIONED: &str = "-- pqflow: partition_by=country\n";
const SELECT: &str = "SELECT id, ts, day, country FROM src";

/// (id, day of January 2026, country). `ts` and `day` are that day.
type Row = (i64, u32, Option<&'static str>);

async fn write_src(project: &TempProject, rows: &[Row]) {
    let path = project.path().join("data/src.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let values = rows
        .iter()
        .map(|(id, day, country)| {
            let country = country.map_or("NULL".to_string(), |c| format!("'{c}'"));
            format!(
                "({id}, TIMESTAMP '2026-01-{day:02} 00:00:00', DATE '2026-01-{day:02}', {country})"
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "COPY (SELECT * FROM (VALUES {values}) AS t(id, ts, day, country)) TO '{}' \
         STORED AS PARQUET",
        path.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
}

/// A project over the source `src` with the given (model name, SQL) pairs.
async fn project(models: &[(&str, String)], rows: &[Row]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n",
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    write_src(&project, rows).await;
    project
}

async fn run(project: &TempProject) -> anyhow::Result<Vec<pqflow::internals::report::ModelStats>> {
    let (cfg, dag) = load_project(project.path())?;
    runner::run_with(project.path(), &cfg, &dag, &RunOptions::default()).await
}

async fn compact_models(
    project: &TempProject,
    only: Option<&str>,
) -> anyhow::Result<Vec<Compaction>> {
    let (cfg, dag) = load_project(project.path())?;
    compact(project.path(), &cfg, &dag, only, &Events::default()).await
}

/// Every file under `dir` as (path relative to it, bytes), sorted.
fn listing(dir: &Path) -> Vec<(String, Vec<u8>)> {
    fn walk(dir: &Path, root: &Path, out: &mut Vec<(String, Vec<u8>)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, root, out);
            } else {
                let rel = path.strip_prefix(root).unwrap().display().to_string();
                out.push((rel, std::fs::read(&path).unwrap()));
            }
        }
    }
    let mut files = Vec::new();
    if dir.exists() {
        walk(dir, dir, &mut files);
    }
    files.sort();
    files
}

fn parquet_files(dir: &Path) -> Vec<PathBuf> {
    let root = dir.to_path_buf();
    listing(dir)
        .into_iter()
        .map(|(rel, _)| root.join(rel))
        .collect()
}

async fn rows_in(path: &Path) -> usize {
    SessionContext::new()
        .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap()
        .count()
        .await
        .unwrap()
}

/// `id` of every row in an output, sorted.
async fn ids(dir: &Path) -> Vec<i64> {
    let ctx = SessionContext::new();
    let df = ctx
        .read_parquet(
            format!("{}/", dir.display()),
            ParquetReadOptions::default().table_partition_cols(vec![]),
        )
        .await
        .unwrap();
    let batches = df.select_columns(&["id"]).unwrap().collect().await.unwrap();
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    ids.sort();
    ids
}

fn dirs(dir: &Path) -> BTreeSet<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect()
}

fn failure(err: &anyhow::Error) -> String {
    format!("{err:#}")
}

const SE: Option<&str> = Some("SE");
const DK: Option<&str> = Some("DK");

#[tokio::test]
async fn compact_all_skips_single_file_tables() {
    let project = project(
        &[
            ("tbl", SELECT.to_string()),
            ("part", format!("{PARTITIONED}{SELECT}")),
            ("inc", format!("{INCREMENTAL}{SELECT}")),
        ],
        &[(1, 1, SE), (2, 1, DK)],
    )
    .await;
    run(&project).await.unwrap();
    write_src(&project, &[(1, 1, SE), (2, 1, DK), (3, 2, SE)]).await;
    run(&project).await.unwrap();
    let tbl = project.path().join("out/tbl.parquet");
    let before = std::fs::read(&tbl).unwrap();

    let outcomes = compact_models(&project, None).await.unwrap();

    assert_eq!(outcomes.len(), 3);
    assert!(matches!(&outcomes[2], Compaction::Skipped { name, .. } if name == "tbl"));
    assert!(outcomes[2]
        .line()
        .starts_with("- tbl  nothing to compact ("));
    assert!(matches!(&outcomes[0], Compaction::Compacted { name, .. } if name == "inc"));
    assert_eq!(std::fs::read(&tbl).unwrap(), before);
}

#[tokio::test]
async fn compact_named_model_touches_only_that_model() {
    let project = project(
        &[
            ("a", format!("{INCREMENTAL}{SELECT}")),
            ("b", format!("{INCREMENTAL}{SELECT}")),
        ],
        &[(1, 1, SE)],
    )
    .await;
    run(&project).await.unwrap();
    write_src(&project, &[(1, 1, SE), (2, 2, SE)]).await;
    run(&project).await.unwrap();
    let out = project.path().join("out");
    let (a_before, b_before) = (listing(&out.join("a")), listing(&out.join("b")));
    assert_eq!(a_before.len(), 2);

    compact_models(&project, Some("a")).await.unwrap();

    assert_eq!(listing(&out.join("a")).len(), 1);
    assert_eq!(listing(&out.join("b")), b_before);
}

#[tokio::test]
async fn compact_merges_incremental_files() {
    let project = project(&[("m", format!("{INCREMENTAL}{SELECT}"))], &[(1, 1, SE)]).await;
    run(&project).await.unwrap();
    write_src(&project, &[(1, 1, SE), (2, 2, SE)]).await;
    run(&project).await.unwrap();
    write_src(&project, &[(1, 1, SE), (2, 2, SE), (3, 3, DK)]).await;
    run(&project).await.unwrap();
    let out = project.path().join("out/m");
    assert_eq!(parquet_files(&out).len(), 3);
    let before = ids(&out).await;

    let outcomes = compact_models(&project, Some("m")).await.unwrap();

    assert_eq!(parquet_files(&out).len(), 1);
    assert_eq!(ids(&out).await, before);
    assert_eq!(before, [1, 2, 3]);
    assert_eq!(
        outcomes[0],
        Compaction::Compacted {
            name: "m".into(),
            files_before: 3,
            files_after: 1,
            rows: 3
        }
    );
    assert!(!project.path().join("out/.m.staging").exists());
}

#[tokio::test]
async fn compact_line_shows_files_and_rows() {
    let outcome = Compaction::Compacted {
        name: "m".into(),
        files_before: 3,
        files_after: 1,
        rows: 75,
    };
    assert_eq!(outcome.line(), "✓ m  3 -> 1 files  75 rows");
}

#[tokio::test]
async fn compact_keeps_partitions() {
    let sql = format!("{INCREMENTAL}{PARTITIONED}{SELECT}");
    let project = project(&[("m", sql)], &[(1, 1, SE), (2, 1, DK)]).await;
    run(&project).await.unwrap();
    write_src(&project, &[(1, 1, SE), (2, 1, DK), (3, 2, SE), (4, 2, DK)]).await;
    run(&project).await.unwrap();
    let out = project.path().join("out/m");
    assert_eq!(parquet_files(&out).len(), 4);

    compact_models(&project, Some("m")).await.unwrap();

    assert_eq!(
        dirs(&out),
        BTreeSet::from(["country=DK".to_string(), "country=SE".to_string()])
    );
    for country in ["DK", "SE"] {
        let partition = out.join(format!("country={country}"));
        assert_eq!(parquet_files(&partition).len(), 1);
        assert_eq!(rows_in(&parquet_files(&partition)[0]).await, 2);
    }
}

#[tokio::test]
async fn compact_single_file_is_a_note() {
    let project = project(&[("t", SELECT.to_string())], &[(1, 1, SE)]).await;
    run(&project).await.unwrap();
    let out = project.path().join("out");
    let before = listing(&out);

    let outcomes = compact_models(&project, Some("t")).await.unwrap();

    assert!(matches!(outcomes[0], Compaction::Skipped { .. }));
    assert_eq!(listing(&out), before);
}

#[tokio::test]
async fn compact_unbuilt_model_fails() {
    let project = project(&[("m", format!("{INCREMENTAL}{SELECT}"))], &[(1, 1, SE)]).await;

    let err = compact_models(&project, Some("m")).await.unwrap_err();

    let text = failure(&err);
    assert!(
        text.contains("model 'm'") && text.contains("pqflow run"),
        "{text}"
    );
    // Without a name, an unbuilt model is a note.
    let outcomes = compact_models(&project, None).await.unwrap();
    assert!(matches!(outcomes[0], Compaction::Skipped { .. }));
}

#[tokio::test]
async fn compact_unknown_model_fails() {
    let project = project(&[("m", SELECT.to_string())], &[(1, 1, SE)]).await;
    let err = compact_models(&project, Some("nope")).await.unwrap_err();
    assert!(failure(&err).contains("unknown model 'nope'"));
}

#[tokio::test]
async fn failed_compaction_keeps_files() {
    let project = project(&[("m", format!("{INCREMENTAL}{SELECT}"))], &[(1, 1, SE)]).await;
    run(&project).await.unwrap();
    write_src(&project, &[(1, 1, SE), (2, 2, SE)]).await;
    run(&project).await.unwrap();
    let out = project.path().join("out/m");
    std::fs::write(&parquet_files(&out)[0], b"not parquet").unwrap();
    let before = listing(&project.path().join("out"));

    let err = compact_models(&project, Some("m")).await.unwrap_err();

    assert!(failure(&err).contains("model 'm'"), "{err:#}");
    assert_eq!(listing(&project.path().join("out")), before);
    assert!(!project.path().join("out/.m.staging").exists());
}

/// 25 rows, all in one country, one run.
fn rows_25() -> Vec<Row> {
    (1..=25).map(|id| (id, 1, SE)).collect()
}

async fn assert_capped(dir: &Path, cap: usize, total: usize) {
    let files = parquet_files(dir);
    assert!(files.len() >= 3, "{} files", files.len());
    let mut rows = 0;
    for file in &files {
        let n = rows_in(file).await;
        assert!(n <= cap, "{} holds {n} rows", file.display());
        rows += n;
    }
    assert_eq!(rows, total);
}

#[tokio::test]
async fn target_caps_rows_per_file_on_run() {
    let sql = format!("{PARTITIONED}-- pqflow: target_rows_per_file=10\n{SELECT}");
    let project = project(&[("m", sql)], &rows_25()).await;
    run(&project).await.unwrap();
    let partition = project.path().join("out/m/country=SE");
    assert_capped(&partition, 10, 25).await;
    assert!(!project.path().join("out/.m.staging").exists());
}

#[tokio::test]
async fn target_from_config_caps_rows() {
    let project = project(&[("m", format!("{PARTITIONED}{SELECT}"))], &rows_25()).await;
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n\
         [models.m]\ntarget_rows_per_file = 10\n",
    );
    run(&project).await.unwrap();
    assert_capped(&project.path().join("out/m/country=SE"), 10, 25).await;
}

#[tokio::test]
async fn target_caps_an_unpartitioned_incremental_append() {
    let sql = format!("{INCREMENTAL}-- pqflow: target_rows_per_file=10\n{SELECT}");
    let project = project(&[("m", sql)], &rows_25()).await;
    run(&project).await.unwrap();
    let out = project.path().join("out/m");
    assert_capped(&out, 10, 25).await;
    assert_eq!(ids(&out).await, (1..=25).collect::<Vec<_>>());
}

#[test]
fn target_in_both_places_is_an_error() {
    let models = BTreeMap::from([(
        "m".to_string(),
        format!("{PARTITIONED}-- pqflow: target_rows_per_file=5\nSELECT 1 AS country"),
    )]);
    let cfg: Config = toml::from_str("[sources]\n[models.m]\ntarget_rows_per_file = 10\n").unwrap();
    let err = Dag::from_sql(models, &BTreeSet::new())
        .unwrap()
        .with_settings(&cfg.models.settings)
        .unwrap_err();
    let text = failure(&err);
    assert!(
        text.contains("target_rows_per_file") && text.contains("both"),
        "{text}"
    );
}

#[tokio::test]
async fn target_on_single_file_table_is_rejected() {
    let sql = format!("-- pqflow: target_rows_per_file=10\n{SELECT}");
    let project = project(&[("m", sql)], &[(1, 1, SE)]).await;
    let err = load_project(project.path()).unwrap_err();
    let text = failure(&err);
    assert!(
        text.contains("model 'm'") && text.contains("target_rows_per_file"),
        "{text}"
    );

    let project = self::project(&[("m", SELECT.to_string())], &[(1, 1, SE)]).await;
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n\
         [models.m]\ntarget_rows_per_file = 10\n",
    );
    let text = failure(&load_project(project.path()).unwrap_err());
    assert!(
        text.contains("model 'm'") && text.contains("target_rows_per_file"),
        "{text}"
    );
}

#[test]
fn invalid_target_is_rejected() {
    for value in ["0", "-1", "\"ten\"", "1.5"] {
        let header = format!("{PARTITIONED}-- pqflow: target_rows_per_file={value}\nSELECT 1");
        let models = BTreeMap::from([("m".to_string(), header)]);
        let err = Dag::from_sql(models, &BTreeSet::new()).unwrap_err();
        assert!(
            failure(&err).contains("target_rows_per_file"),
            "{value}: {err:#}"
        );

        let toml = format!("[sources]\n[models.m]\ntarget_rows_per_file = {value}\n");
        let err = toml::from_str::<Config>(&toml).unwrap_err();
        assert!(
            err.to_string().contains("target_rows_per_file"),
            "{value}: {err}"
        );
    }
}

#[tokio::test]
async fn compact_respects_target() {
    let sql = format!("{INCREMENTAL}{PARTITIONED}{SELECT}");
    let project = project(&[("m", sql)], &[(1, 1, SE)]).await;
    run(&project).await.unwrap();
    let newer: Vec<Row> = (2..=25).map(|id| (id, 2, SE)).collect();
    write_src(&project, &[&[(1, 1, SE)], newer.as_slice()].concat()).await;
    run(&project).await.unwrap();
    let out = project.path().join("out/m");
    let before = ids(&out).await;
    assert_eq!(parquet_files(&out).len(), 2);

    let sql = format!("{INCREMENTAL}{PARTITIONED}-- pqflow: target_rows_per_file=10\n{SELECT}");
    project.write("models/m.sql", &sql);
    compact_models(&project, Some("m")).await.unwrap();

    assert_capped(&out.join("country=SE"), 10, 25).await;
    assert_eq!(ids(&out).await, before);
}

#[tokio::test]
async fn append_after_compaction() {
    let project = project(&[("m", format!("{INCREMENTAL}{SELECT}"))], &[(1, 1, SE)]).await;
    run(&project).await.unwrap();
    write_src(&project, &[(1, 1, SE), (2, 2, SE)]).await;
    run(&project).await.unwrap();
    compact_models(&project, Some("m")).await.unwrap();

    write_src(&project, &[(1, 1, SE), (2, 2, SE), (3, 3, SE)]).await;
    let stats = run(&project).await.unwrap();

    assert_eq!(stats[0].rows_written, 1);
    assert_eq!(ids(&project.path().join("out/m")).await, [1, 2, 3]);
}

#[tokio::test]
async fn lookback_after_compaction() {
    let sql = format!(
        "{INCREMENTAL}-- pqflow: partition_by=day\n-- pqflow: lookback=\"3 days\"\n{SELECT}"
    );
    let project = project(&[("m", sql)], &[(1, 1, SE), (2, 2, SE), (3, 3, SE)]).await;
    run(&project).await.unwrap();
    compact_models(&project, Some("m")).await.unwrap();

    write_src(&project, &[(1, 1, SE), (2, 2, SE), (3, 3, SE), (4, 3, DK)]).await;
    let stats = run(&project).await.unwrap();

    assert_eq!(stats[0].partitions, Some((1, 3)));
    assert_eq!(ids(&project.path().join("out/m")).await, [1, 2, 3, 4]);
}

#[tokio::test]
async fn header_target_with_config_partitioning_loads_and_caps() {
    let project = project(
        &[("m", format!("-- pqflow: target_rows_per_file=10\n{SELECT}"))],
        &rows_25(),
    )
    .await;
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n\
         [models.m]\npartition_by = [\"country\"]\n",
    );
    run(&project).await.unwrap();
    assert_capped(&project.path().join("out/m/country=SE"), 10, 25).await;
}

#[tokio::test]
async fn unpartitioned_target_writes_one_file_per_pass() {
    let project = project(&[("m", format!("{INCREMENTAL}{SELECT}"))], &[(1, 1, SE)]).await;
    for last in [5, 10, 25] {
        let rows: Vec<Row> = (1..=last).map(|id| (id, id as u32, SE)).collect();
        write_src(&project, &rows).await;
        run(&project).await.unwrap();
    }
    let out = project.path().join("out/m");
    assert_eq!(parquet_files(&out).len(), 3);
    let sql = format!("{INCREMENTAL}-- pqflow: target_rows_per_file=10\n{SELECT}");
    project.write("models/m.sql", &sql);

    compact_models(&project, Some("m")).await.unwrap();

    // 25 rows at 10 per file: exactly three passes, one file each.
    let files = parquet_files(&out);
    assert_eq!(files.len(), 3);
    for file in &files {
        assert!(rows_in(file).await <= 10);
    }
    assert_eq!(ids(&out).await, (1..=25).collect::<Vec<_>>());
}

#[test]
fn oversized_target_is_rejected() {
    let value = "9223372036854775808";
    let header = format!("{PARTITIONED}-- pqflow: target_rows_per_file={value}\nSELECT 1");
    let models = BTreeMap::from([("m".to_string(), header)]);
    let err = Dag::from_sql(models, &BTreeSet::new()).unwrap_err();
    assert!(failure(&err).contains("target_rows_per_file"), "{err:#}");
    let toml = format!("[sources]\n[models.m]\ntarget_rows_per_file = {value}\n");
    assert!(toml::from_str::<Config>(&toml).is_err());
}

#[test]
fn compact_line_uses_thousands_separators() {
    let outcome = Compaction::Compacted {
        name: "m".into(),
        files_before: 14,
        files_after: 3,
        rows: 98_214,
    };
    assert_eq!(outcome.line(), "✓ m  14 -> 3 files  98,214 rows");
}

#[tokio::test]
async fn compact_rejects_a_column_named_like_the_chunk_column() {
    let sql = format!("{INCREMENTAL}SELECT id, ts, 7 AS __pqflow_chunk FROM src");
    let project = project(&[("m", sql.clone())], &[(1, 1, SE)]).await;
    run(&project).await.unwrap();
    write_src(&project, &[(1, 1, SE), (2, 2, SE)]).await;
    run(&project).await.unwrap();
    let out = project.path().join("out");
    let before = listing(&out);
    project.write(
        "models/m.sql",
        &format!("-- pqflow: target_rows_per_file=10\n{sql}"),
    );

    let err = compact_models(&project, Some("m")).await.unwrap_err();

    let text = failure(&err);
    assert!(
        text.contains("model 'm'") && text.contains("__pqflow_chunk"),
        "{text}"
    );
    assert_eq!(listing(&out), before);
}

#[tokio::test]
async fn empty_unpartitioned_target_output_is_still_readable() {
    let header = format!("{INCREMENTAL}-- pqflow: target_rows_per_file=10\n");
    let project = project(
        &[
            (
                "m",
                format!("{header}SELECT id, ts FROM src WHERE id < 100"),
            ),
            ("d", "SELECT id FROM m".to_string()),
        ],
        &[(1, 1, SE), (2, 2, SE)],
    )
    .await;
    run(&project).await.unwrap();
    project.write(
        "models/m.sql",
        &format!("{header}SELECT id, ts FROM src WHERE id > 100"),
    );
    let (cfg, dag) = load_project(project.path()).unwrap();
    let options = RunOptions {
        full_refresh: true,
        ..RunOptions::default()
    };

    runner::run_with(project.path(), &cfg, &dag, &options)
        .await
        .unwrap();

    assert_eq!(parquet_files(&project.path().join("out/m")).len(), 1);
    assert_eq!(rows_in(&project.path().join("out/d.parquet")).await, 0);
}

#[tokio::test]
async fn compacting_an_empty_output_keeps_its_files() {
    let header = format!("{INCREMENTAL}-- pqflow: target_rows_per_file=10\n");
    let project = project(
        &[
            (
                "m",
                format!("{header}SELECT id, ts FROM src WHERE id < 100"),
            ),
            ("d", "SELECT id FROM m".to_string()),
        ],
        &[(1, 1, SE)],
    )
    .await;
    run(&project).await.unwrap();
    let empty = "SELECT id, ts FROM src WHERE id > 100";
    project.write("models/m.sql", &format!("{header}{empty}"));
    let (cfg, dag) = load_project(project.path()).unwrap();
    let options = RunOptions {
        full_refresh: true,
        ..RunOptions::default()
    };
    runner::run_with(project.path(), &cfg, &dag, &options)
        .await
        .unwrap();
    let out = project.path().join("out/m");
    let before = listing(&out);
    project.write("models/m.sql", &format!("{INCREMENTAL}{empty}"));

    let outcomes = compact_models(&project, Some("m")).await.unwrap();

    assert!(matches!(outcomes[0], Compaction::Skipped { .. }));
    assert_eq!(listing(&out), before);
    run(&project).await.unwrap();
    assert_eq!(rows_in(&project.path().join("out/d.parquet")).await, 0);
}
