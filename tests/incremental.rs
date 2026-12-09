mod common;

use common::TempProject;
use datafusion::prelude::*;
use pqflow::config::{Config, Materialized};
use pqflow::runner::{self, RunOptions};
use pqflow::settings::{materialization, parse_header, Materialization};
use pqflow::{dag::Dag, load_project};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[test]
fn parses_incremental_header() {
    let s = parse_header(
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at = \"ts\"\nSELECT 1",
    )
    .unwrap();
    assert_eq!(s.materialized, Some(Materialized::Incremental));
    assert_eq!(s.updated_at.as_deref(), Some("ts"));
    assert_eq!(
        materialization("m", &s).unwrap(),
        Materialization::Incremental {
            updated_at: "ts".into()
        }
    );
}

#[test]
fn reads_incremental_from_config() {
    let cfg: Config = toml::from_str(
        "[sources]\n[models.m]\nmaterialized = \"incremental\"\nupdated_at = \"ts\"\n",
    )
    .unwrap();
    let s = &cfg.models.settings["m"];
    assert_eq!(s.materialized, Some(Materialized::Incremental));
    assert!(toml::from_str::<Config>("[sources]\n[models.m]\nmaterialized = \"view\"\n").is_err());
}

fn dag_error(sql: &str) -> String {
    let models = BTreeMap::from([("m".to_string(), sql.to_string())]);
    format!("{:#}", Dag::from_sql(models, &BTreeSet::new()).unwrap_err())
}

#[test]
fn rejects_inconsistent_settings() {
    for (sql, expected) in [
        (
            "-- pqflow: materialized=incremental\nSELECT 1",
            "model 'm' is incremental but sets no updated_at column",
        ),
        (
            "-- pqflow: updated_at=ts\nSELECT 1",
            "model 'm' sets updated_at but is not materialized = incremental",
        ),
        (
            "-- pqflow: materialized=view\nSELECT 1",
            "materialized must be table or incremental, got 'view'",
        ),
    ] {
        let err = dag_error(sql);
        assert!(err.contains(expected), "{sql}: {err}");
    }
}

#[test]
fn rejects_setting_in_header_and_config() {
    let models = BTreeMap::from([(
        "m".to_string(),
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\nSELECT 1 AS ts".to_string(),
    )]);
    let cfg: Config = toml::from_str("[sources]\n[models.m]\nupdated_at = \"ts\"\n").unwrap();
    let err = Dag::from_sql(models, &BTreeSet::new())
        .unwrap()
        .with_settings(&cfg.models.settings)
        .unwrap_err();
    assert!(err.to_string().contains("sets updated_at in both"), "{err}");
}

const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
const MODEL: &str = "SELECT id, ts, country FROM events";

/// (id, day of January 2026, country)
type Row = (i64, u32, &'static str);
const FIRST: [Row; 3] = [(1, 1, "SE"), (2, 2, "SE"), (3, 3, "DK")];

async fn write_events(project: &TempProject, rows: &[Row]) {
    let path = project.path().join("data/events.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let values = rows
        .iter()
        .map(|(id, day, c)| format!("({id}, TIMESTAMP '2026-01-{day:02} 00:00:00', '{c}')"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "COPY (SELECT * FROM (VALUES {values}) AS t(id, ts, country)) TO '{}' STORED AS PARQUET",
        path.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
}

async fn project(header: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    project.write("models/events_clean.sql", &format!("{header}{MODEL}"));
    project.write(
        "models/per_country.sql",
        "SELECT country, COUNT(*) AS n FROM events_clean GROUP BY country",
    );
    write_events(&project, &FIRST).await;
    project
}

async fn run(project: &TempProject, full_refresh: bool) -> anyhow::Result<()> {
    let (cfg, dag) = load_project(project.path())?;
    let options = RunOptions {
        full_refresh,
        ..RunOptions::default()
    };
    runner::run_with(project.path(), &cfg, &dag, &options).await?;
    Ok(())
}

async fn ids(path: &Path) -> Vec<i64> {
    let ctx = SessionContext::new();
    let df = ctx
        .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    ctx.register_table("t", df.into_view()).unwrap();
    let batches = ctx
        .sql("SELECT id FROM t ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

fn parquet_files(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .map(|p| {
            if p.is_dir() {
                parquet_files(&p)
            } else {
                usize::from(p.extension().is_some_and(|e| e == "parquet"))
            }
        })
        .sum()
}

#[tokio::test]
async fn appends_only_newer_rows() {
    let project = project(INCREMENTAL).await;
    let out = project.path().join("out/events_clean");

    run(&project, false).await.unwrap();
    assert!(out.is_dir());
    assert_eq!(ids(&out).await, [1, 2, 3]);

    // One newer row (4) and one older row (5) that the watermark skips.
    let mut rows = FIRST.to_vec();
    rows.extend([(4, 4, "NO"), (5, 1, "FI")]);
    write_events(&project, &rows).await;
    run(&project, false).await.unwrap();
    assert_eq!(ids(&out).await, [1, 2, 3, 4]);

    // Downstream models see the appended row.
    let per_country = project.path().join("out/per_country.parquet");
    let ctx = SessionContext::new();
    let df = ctx
        .read_parquet(per_country.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    assert_eq!(df.count().await.unwrap(), 3); // SE, DK, NO

    // Nothing new: same rows, and no extra files.
    let files = parquet_files(&out);
    run(&project, false).await.unwrap();
    assert_eq!(ids(&out).await, [1, 2, 3, 4]);
    assert_eq!(parquet_files(&out), files);

    // A full refresh rebuilds from the source, including the older row.
    run(&project, true).await.unwrap();
    assert_eq!(ids(&out).await, [1, 2, 3, 4, 5]);
    assert_eq!(parquet_files(&out), 1);
}

#[tokio::test]
async fn appends_into_partitions() {
    let header = format!("{INCREMENTAL}-- pqflow: partition_by=country\n");
    let project = project(&header).await;
    let out = project.path().join("out/events_clean");
    run(&project, false).await.unwrap();

    let mut rows = FIRST.to_vec();
    rows.push((4, 4, "NO"));
    write_events(&project, &rows).await;
    run(&project, false).await.unwrap();

    assert!(out.join("country=NO").is_dir());
    assert_eq!(ids(&out).await, [1, 2, 3, 4]);
}

#[tokio::test]
async fn rejects_missing_updated_at_column() {
    let project =
        project("-- pqflow: materialized=incremental\n-- pqflow: updated_at=changed\n").await;
    let err = run(&project, false).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "model 'events_clean' uses updated_at 'changed', which is not one of its columns \
         (id, ts, country)"
    );
}

#[tokio::test]
async fn switching_to_incremental_replaces_the_table_file() {
    let project = project("").await;
    run(&project, false).await.unwrap();
    let out = project.path().join("out");
    assert!(out.join("events_clean.parquet").is_file());

    project.write("models/events_clean.sql", &format!("{INCREMENTAL}{MODEL}"));
    run(&project, false).await.unwrap();
    assert!(!out.join("events_clean.parquet").exists());
    assert_eq!(ids(&out.join("events_clean")).await, [1, 2, 3]);

    project.write("models/events_clean.sql", MODEL);
    run(&project, false).await.unwrap();
    assert!(out.join("events_clean.parquet").is_file());
    assert!(!out.join("events_clean").exists());
}
