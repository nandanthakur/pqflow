use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::compact::compact;
use pqflow::internals::config::Config;
use pqflow::internals::dag::Dag;
use pqflow::internals::event::Events;
use pqflow::internals::load_project;
use pqflow::internals::runner::{self, RunOptions};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
const APPEND_NEW: &str = "-- pqflow: on_schema_change=append_new_columns\n";
const OLD_SELECT: &str = "SELECT id, ts, country FROM src";
const NEW_SELECT: &str = "SELECT id, ts, country, extra FROM src";

/// (id, day of January 2026, country, extra)
type Row = (i64, u32, &'static str, i32);
const FIRST: [Row; 2] = [(1, 1, "SE", 10), (2, 2, "DK", 20)];
const SECOND: [Row; 2] = [(3, 3, "SE", 30), (4, 4, "NO", 40)];

fn all_rows(extra: &[Row]) -> Vec<Row> {
    FIRST.iter().chain(extra).copied().collect()
}

async fn write_src(project: &TempProject, rows: &[Row]) {
    let path = project.path().join("data/src.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let values = rows
        .iter()
        .map(|(id, day, c, extra)| {
            format!(
                "({id}, TIMESTAMP '2026-01-{day:02} 00:00:00', DATE '2026-01-{day:02}', '{c}', \
                 {extra})"
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "COPY (SELECT * FROM (VALUES {values}) AS t(id, ts, day, country, extra)) TO '{}' \
         STORED AS PARQUET",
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

/// A project over the source `src` with the given (model name, file text) pairs.
async fn project(models: &[(&str, String)]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n",
    );
    for (name, text) in models {
        project.write(&format!("models/{name}.sql"), text);
    }
    write_src(&project, &FIRST).await;
    project
}

async fn run(project: &TempProject, full_refresh: bool) -> anyhow::Result<Vec<String>> {
    let (cfg, dag) = load_project(project.path())?;
    let options = RunOptions {
        full_refresh,
        ..RunOptions::default()
    };
    let stats = runner::run_with(project.path(), &cfg, &dag, &options).await?;
    Ok(stats.iter().map(|s| s.line(0)).collect())
}

/// Run `sql` against the sources and built models and format every row as
/// comma-separated text, with NULL shown as `NULL`.
async fn select(project: &TempProject, sql: &str) -> Vec<String> {
    let (cfg, dag) = load_project(project.path()).unwrap();
    let ctx = runner::context_with_models(project.path(), &cfg, &dag)
        .await
        .unwrap();
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(move |row| {
                b.columns()
                    .iter()
                    .map(|c| {
                        if c.is_null(row) {
                            "NULL".to_string()
                        } else {
                            array_value_to_string(c, row).unwrap()
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(",")
            })
        })
        .collect()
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
    walk(dir, dir, &mut files);
    files.sort();
    files
}

fn failure(err: &anyhow::Error) -> String {
    format!("{err:#}")
}

fn dag_error(sql: &str) -> String {
    let models = BTreeMap::from([("m".to_string(), sql.to_string())]);
    format!("{:#}", Dag::from_sql(models, &BTreeSet::new()).unwrap_err())
}

/// An incremental model `m` built once from the old SELECT, with the source
/// then extended by `SECOND` and the model changed to `sql`.
async fn evolved(header: &str, old: &str, new: &str, build: &str) -> TempProject {
    let project = project(&[("m", format!("{INCREMENTAL}{header}{old}"))]).await;
    run(&project, false).await.unwrap();
    write_src(&project, &all_rows(&SECOND)).await;
    project.write("models/m.sql", &format!("{INCREMENTAL}{header}{new}"));
    if !build.is_empty() {
        run(&project, false).await.unwrap();
    }
    project
}

#[test]
fn header_and_config_both_set_the_policy() {
    let models = BTreeMap::from([("m".to_string(), format!("{APPEND_NEW}SELECT 1 AS c"))]);
    let dag = Dag::from_sql(models, &BTreeSet::new()).unwrap();
    assert_eq!(
        dag.get("m").unwrap().on_schema_change,
        pqflow::internals::config::OnSchemaChange::AppendNewColumns
    );

    let cfg: Config =
        toml::from_str("[sources]\n[models.m]\non_schema_change = \"append_new_columns\"\n")
            .unwrap();
    let models = BTreeMap::from([("m".to_string(), "SELECT 1 AS c".to_string())]);
    let dag = Dag::from_sql(models, &BTreeSet::new())
        .unwrap()
        .with_settings(&cfg.models.settings)
        .unwrap();
    assert_eq!(
        dag.get("m").unwrap().on_schema_change,
        pqflow::internals::config::OnSchemaChange::AppendNewColumns
    );

    let models = BTreeMap::from([("m".to_string(), "SELECT 1 AS c".to_string())]);
    let dag = Dag::from_sql(models, &BTreeSet::new()).unwrap();
    assert_eq!(
        dag.get("m").unwrap().on_schema_change,
        pqflow::internals::config::OnSchemaChange::Fail
    );
}

#[test]
fn setting_the_policy_twice_names_the_model() {
    let cfg: Config =
        toml::from_str("[sources]\n[models.m]\non_schema_change = \"fail\"\n").unwrap();
    let models = BTreeMap::from([("m".to_string(), format!("{APPEND_NEW}SELECT 1 AS c"))]);
    let err = Dag::from_sql(models, &BTreeSet::new())
        .unwrap()
        .with_settings(&cfg.models.settings)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("model 'm' sets on_schema_change in both its header and [models.m]"),
        "{err}"
    );
}

#[test]
fn rejects_an_unknown_policy() {
    let err = dag_error("-- pqflow: on_schema_change=bogus\nSELECT 1 AS c");
    assert!(
        err.contains("model 'm'") && err.contains("fail") && err.contains("append_new_columns"),
        "{err}"
    );
    let err = toml::from_str::<Config>("[sources]\n[models.m]\non_schema_change = \"bogus\"\n")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("fail") && err.contains("append_new_columns") && err.contains("models.m"),
        "{err}"
    );
}

#[tokio::test]
async fn an_added_column_fails_without_the_setting() {
    for header in ["", "-- pqflow: on_schema_change=fail\n"] {
        let project = project(&[("m", format!("{INCREMENTAL}{header}{OLD_SELECT}"))]).await;
        run(&project, false).await.unwrap();
        let out = project.path().join("out/m");
        let before = listing(&out);

        write_src(&project, &all_rows(&SECOND)).await;
        project.write(
            "models/m.sql",
            &format!("{INCREMENTAL}{header}{NEW_SELECT}"),
        );
        let err = failure(&run(&project, false).await.unwrap_err());
        assert!(
            err.contains("column 'extra' is not in the existing output"),
            "{err}"
        );
        assert!(err.contains("--full-refresh"), "{err}");
        assert_eq!(listing(&out), before);
    }
}

#[tokio::test]
async fn an_added_column_is_appended_and_old_rows_read_null() {
    let project = evolved(APPEND_NEW, OLD_SELECT, NEW_SELECT, "build").await;
    assert_eq!(
        select(&project, "SELECT id, extra FROM m ORDER BY id").await,
        ["1,NULL", "2,NULL", "3,30", "4,40"]
    );
    assert_eq!(
        select(&project, "SELECT COUNT(*) FROM m WHERE extra IS NULL").await,
        ["2"]
    );
}

#[tokio::test]
async fn a_second_append_sees_the_evolved_schema() {
    let project = evolved(APPEND_NEW, OLD_SELECT, NEW_SELECT, "build").await;
    let more: Vec<Row> = all_rows(&SECOND)
        .into_iter()
        .chain([(5, 5, "DK", 50)])
        .collect();
    write_src(&project, &more).await;
    run(&project, false).await.unwrap();
    assert_eq!(
        select(&project, "SELECT id, extra FROM m ORDER BY id").await,
        ["1,NULL", "2,NULL", "3,30", "4,40", "5,50"]
    );

    // Going back to the old SELECT now drops a column that is in the output.
    project.write(
        "models/m.sql",
        &format!("{INCREMENTAL}{APPEND_NEW}{OLD_SELECT}"),
    );
    write_src(&project, &[more.clone(), vec![(6, 6, "SE", 60)]].concat()).await;
    let err = failure(&run(&project, false).await.unwrap_err());
    assert!(
        err.contains("column 'extra' is missing from the new rows"),
        "{err}"
    );
}

#[tokio::test]
async fn a_later_model_reads_the_added_column() {
    let project = project(&[("m", format!("{INCREMENTAL}{APPEND_NEW}{OLD_SELECT}"))]).await;
    run(&project, false).await.unwrap();
    write_src(&project, &all_rows(&SECOND)).await;
    project.write(
        "models/m.sql",
        &format!("{INCREMENTAL}{APPEND_NEW}{NEW_SELECT}"),
    );
    project.write("models/later.sql", "SELECT id, extra FROM m");
    run(&project, false).await.unwrap();
    assert_eq!(
        select(&project, "SELECT id, extra FROM later ORDER BY id").await,
        ["1,NULL", "2,NULL", "3,30", "4,40"]
    );
}

#[tokio::test]
async fn query_and_catalog_show_the_added_column() {
    let project = evolved(APPEND_NEW, OLD_SELECT, NEW_SELECT, "build").await;
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .args([
            "--project",
            project.path().to_str().unwrap(),
            "query",
            "SELECT * FROM m ORDER BY id",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stdout).contains("extra"));

    let (cfg, dag) = load_project(project.path()).unwrap();
    let doc: serde_json::Value = serde_json::from_str(
        &to_json(&catalog(project.path(), &cfg, &dag).await.unwrap()).unwrap(),
    )
    .unwrap();
    let columns: Vec<&str> = doc["models"][0]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert!(columns.contains(&"extra"), "{columns:?}");
    assert!(doc["models"][0]["settings"]
        .get("on_schema_change")
        .is_none());
}

#[tokio::test]
async fn a_dropped_or_retyped_column_still_fails() {
    // Dropped column.
    let project = project(&[("m", format!("{INCREMENTAL}{APPEND_NEW}{OLD_SELECT}"))]).await;
    run(&project, false).await.unwrap();
    let out = project.path().join("out/m");
    let before = listing(&out);
    write_src(&project, &all_rows(&SECOND)).await;
    project.write(
        "models/m.sql",
        &format!("{INCREMENTAL}{APPEND_NEW}SELECT id, ts FROM src"),
    );
    let err = failure(&run(&project, false).await.unwrap_err());
    assert!(
        err.contains("column 'country' is missing from the new rows"),
        "{err}"
    );
    assert!(err.contains("--full-refresh"), "{err}");
    assert_eq!(listing(&out), before);

    // Retyped column, together with an added one.
    project.write(
        "models/m.sql",
        &format!(
            "{INCREMENTAL}{APPEND_NEW}SELECT CAST(id AS VARCHAR) AS id, ts, country, extra FROM src"
        ),
    );
    let err = failure(&run(&project, false).await.unwrap_err());
    assert!(err.contains("column 'id' changed type"), "{err}");
    assert!(err.contains("--full-refresh"), "{err}");
    assert_eq!(listing(&out), before);
}

#[tokio::test]
async fn a_not_null_added_column_still_reads_null_for_old_rows() {
    let project = evolved(
        APPEND_NEW,
        OLD_SELECT,
        "SELECT id, ts, country, CAST(7 AS INT) AS x FROM src",
        "build",
    )
    .await;
    assert_eq!(
        select(&project, "SELECT id, x FROM m ORDER BY id").await,
        ["1,NULL", "2,NULL", "3,7", "4,7"]
    );
    // Filters must see the NULLs too, so the column cannot read as required.
    assert_eq!(
        select(&project, "SELECT COUNT(*) FROM m WHERE x IS NULL").await,
        ["2"]
    );
    assert_eq!(
        select(&project, "SELECT COUNT(*) FROM m WHERE x IS NOT NULL").await,
        ["2"]
    );
}

#[tokio::test]
async fn partitioned_appends_carry_the_added_column() {
    let header = format!("{APPEND_NEW}-- pqflow: partition_by=country\n");
    let project = evolved(
        &header,
        "SELECT id, ts, extra AS older, country FROM src",
        "SELECT id, ts, extra AS older, extra, country FROM src",
        "build",
    )
    .await;
    assert_eq!(
        select(&project, "SELECT id, extra, country FROM m ORDER BY id").await,
        ["1,NULL,SE", "2,NULL,DK", "3,30,SE", "4,40,NO"]
    );
}

/// Lookback model over days 1 to 3, then a run that adds `extra` and a row for day 4.
async fn lookback_project(days: u32) -> TempProject {
    let unit = if days == 1 { "day" } else { "days" };
    let header =
        format!("{APPEND_NEW}-- pqflow: partition_by=day\n-- pqflow: lookback={days} {unit}\n");
    let project = project(&[(
        "m",
        format!("{INCREMENTAL}{header}SELECT id, ts, day FROM src"),
    )])
    .await;
    let three = [FIRST.to_vec(), vec![(3, 3, "SE", 30)]].concat();
    write_src(&project, &three).await;
    run(&project, false).await.unwrap();
    write_src(&project, &[three, vec![(4, 4, "NO", 40)]].concat()).await;
    project.write(
        "models/m.sql",
        &format!("{INCREMENTAL}{header}SELECT id, ts, day, extra FROM src"),
    );
    project
}

#[tokio::test]
async fn lookback_rewrites_the_window_with_the_added_column() {
    // The window starts one day before the newest existing day (3), so day 1 is outside it.
    let project = lookback_project(1).await;
    let line = run(&project, false).await.unwrap().remove(0);
    assert!(line.contains("rewrote 3 of 4 partitions"), "{line}");
    assert_eq!(
        select(&project, "SELECT id, extra FROM m ORDER BY id").await,
        ["1,NULL", "2,20", "3,30", "4,40"]
    );
}

#[tokio::test]
async fn lookback_window_covering_every_day_rewrites_them_all() {
    let project = lookback_project(3).await;
    let line = run(&project, false).await.unwrap().remove(0);
    assert!(line.contains("rewrote 4 of 4 partitions"), "{line}");
    assert_eq!(
        select(&project, "SELECT id, extra FROM m ORDER BY id").await,
        ["1,10", "2,20", "3,30", "4,40"]
    );
}

/// The rows look the same, but models may read the new column from now on.
#[tokio::test]
async fn lookback_writes_an_added_column_that_is_all_null() {
    let project = lookback_project(3).await;
    let sql = std::fs::read_to_string(project.path().join("models/m.sql")).unwrap();
    project.write(
        "models/m.sql",
        &sql.replace("extra FROM", "CAST(NULL AS BIGINT) AS extra FROM"),
    );
    let line = run(&project, false).await.unwrap().remove(0);
    assert!(line.contains("rewrote 4 of 4 partitions"), "{line}");
    assert_eq!(
        select(&project, "SELECT DISTINCT extra FROM m").await,
        ["NULL"]
    );
    let line = run(&project, false).await.unwrap().remove(0);
    assert!(line.contains("rewrote 0 of 4 partitions"), "{line}");
}

#[tokio::test]
async fn compact_keeps_every_row_and_column() {
    for partitioned in [false, true] {
        let header = if partitioned {
            format!("{APPEND_NEW}-- pqflow: partition_by=country\n")
        } else {
            APPEND_NEW.to_string()
        };
        let (old, new) = if partitioned {
            (
                "SELECT id, ts, country FROM src",
                "SELECT id, ts, country, extra FROM src",
            )
        } else {
            (OLD_SELECT, NEW_SELECT)
        };
        let project = evolved(&header, old, new, "build").await;
        let before = select(&project, "SELECT id, extra FROM m ORDER BY id").await;
        assert_eq!(before, ["1,NULL", "2,NULL", "3,30", "4,40"]);

        let (cfg, dag) = load_project(project.path()).unwrap();
        compact(project.path(), &cfg, &dag, Some("m"), &Events::default())
            .await
            .unwrap();
        assert_eq!(
            select(&project, "SELECT id, extra FROM m ORDER BY id").await,
            before
        );
        assert_eq!(select(&project, "SELECT COUNT(*) FROM m").await, ["4"]);
    }
}

#[tokio::test]
async fn full_refresh_rebuilds_with_the_new_schema() {
    for header in ["", APPEND_NEW] {
        let project = evolved(header, OLD_SELECT, NEW_SELECT, "").await;
        run(&project, true).await.unwrap();
        assert_eq!(
            select(&project, "SELECT id, extra FROM m ORDER BY id").await,
            ["1,10", "2,20", "3,30", "4,40"]
        );
    }
}
