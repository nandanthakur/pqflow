mod common;

use common::TempProject;
use datafusion::arrow::array::Int64Array;
use datafusion::prelude::*;
use pqflow::load_project;
use pqflow::runner::{self, RunOptions};
use std::path::Path;

const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";

/// (id, day of January 2026, v, country). A `v` that is not a number makes
/// `CAST(v AS INT)` fail while the model is being written.
type Row = (i64, u32, &'static str, &'static str);
const GOOD: [Row; 3] = [(1, 1, "10", "SE"), (2, 2, "20", "SE"), (3, 3, "30", "DK")];
const BAD: Row = (4, 4, "oops", "NO");

async fn write_src(project: &TempProject, rows: &[Row]) {
    let path = project.path().join("data/src.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let values = rows
        .iter()
        .map(|(id, day, v, c)| {
            format!("({id}, TIMESTAMP '2026-01-{day:02} 00:00:00', '{v}', '{c}')")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "COPY (SELECT * FROM (VALUES {values}) AS t(id, ts, v, country)) TO '{}' STORED AS PARQUET",
        path.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
}

/// A project with one model `m` over the source `src`.
async fn project(sql: &str, rows: &[Row]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n",
    );
    project.write("models/m.sql", sql);
    write_src(&project, rows).await;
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
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

/// Every file under `dir` as (path relative to it, size), sorted.
fn listing(dir: &Path) -> Vec<(String, u64)> {
    fn walk(dir: &Path, root: &Path, out: &mut Vec<(String, u64)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, root, out);
            } else {
                let rel = path.strip_prefix(root).unwrap().display().to_string();
                out.push((rel, path.metadata().unwrap().len()));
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

#[tokio::test]
async fn failed_rebuild_keeps_the_previous_output() {
    let project = project("SELECT id, CAST(v AS INT) AS n FROM src", &GOOD).await;
    let out = project.path().join("out/m.parquet");
    run(&project, false).await.unwrap();
    let before = std::fs::read(&out).unwrap();

    let mut rows = GOOD.to_vec();
    rows.push(BAD);
    write_src(&project, &rows).await;
    let err = run(&project, false).await.unwrap_err();

    assert!(failure(&err).contains("writing model 'm'"), "{err:#}");
    assert_eq!(std::fs::read(&out).unwrap(), before);
    assert_eq!(ids(&out).await, [1, 2, 3]);
    assert!(!project.path().join("out/.m.staging").exists());
}

#[tokio::test]
async fn failed_first_write_leaves_no_output() {
    let project = project("SELECT id, CAST(v AS INT) AS n FROM src", &[BAD]).await;
    run(&project, false).await.unwrap_err();

    let out = project.path().join("out");
    assert!(!out.join("m.parquet").exists());
    assert!(!out.join("m").exists());
    assert!(!out.join(".m.staging").exists());
}

#[tokio::test]
async fn failed_partitioned_rebuild_keeps_every_partition() {
    let sql = "-- pqflow: partition_by=country\nSELECT id, CAST(v AS INT) AS n, country FROM src";
    let project = project(sql, &GOOD).await;
    let out = project.path().join("out/m");
    run(&project, false).await.unwrap();
    let before = listing(&out);
    assert!(before.iter().any(|(p, _)| p.starts_with("country=SE")));
    assert!(before.iter().any(|(p, _)| p.starts_with("country=DK")));

    let mut rows = GOOD.to_vec();
    rows.push(BAD);
    write_src(&project, &rows).await;
    run(&project, false).await.unwrap_err();

    assert_eq!(listing(&out), before);
    assert!(!project.path().join("out/.m.staging").exists());
}

#[tokio::test]
async fn successful_rebuild_drops_the_old_rows() {
    let sql = "-- pqflow: partition_by=country\nSELECT id, CAST(v AS INT) AS n, country FROM src";
    for sql in ["SELECT id, CAST(v AS INT) AS n, country FROM src", sql] {
        let project = project(sql, &GOOD).await;
        run(&project, false).await.unwrap();

        write_src(&project, &[(7, 1, "70", "NO"), (8, 2, "80", "NO")]).await;
        run(&project, false).await.unwrap();

        let out = project.path().join("out");
        let output = if sql.contains("partition_by") {
            out.join("m")
        } else {
            out.join("m.parquet")
        };
        assert_eq!(ids(&output).await, [7, 8]);
        assert!(!out.join(".m.staging").exists());
    }
}

const APPEND_MODEL: &str = "SELECT id, ts, CAST(v AS INT) AS n, country FROM src";

async fn incremental() -> TempProject {
    let project = project(&format!("{INCREMENTAL}{APPEND_MODEL}"), &GOOD).await;
    run(&project, false).await.unwrap();
    project
}

#[tokio::test]
async fn append_with_a_changed_schema_fails_before_writing() {
    for (sql, column) in [
        // A renamed column is a missing one and a new one.
        (
            "SELECT id, ts, CAST(v AS INT) AS renamed, country FROM src",
            "renamed",
        ),
        (
            "SELECT id, ts, CAST(v AS BIGINT) AS n, country FROM src",
            "'n' changed type from Int32 to Int64",
        ),
    ] {
        let project = incremental().await;
        let out = project.path().join("out/m");
        let before = listing(&out);

        let mut rows = GOOD.to_vec();
        rows.push((5, 5, "50", "SE"));
        write_src(&project, &rows).await;
        project.write("models/m.sql", &format!("{INCREMENTAL}{sql}"));
        let err = failure(&run(&project, false).await.unwrap_err());

        assert!(err.contains(column), "{err}");
        assert!(err.contains("--full-refresh"), "{err}");
        assert_eq!(listing(&out), before);
        assert_eq!(ids(&out).await, [1, 2, 3]);
    }
}

#[tokio::test]
async fn append_names_the_column_missing_from_the_new_rows() {
    let project = incremental().await;
    project.write(
        "models/m.sql",
        &format!("{INCREMENTAL}SELECT id, ts, country FROM src"),
    );
    let err = failure(&run(&project, false).await.unwrap_err());
    assert!(
        err.contains("column 'n' is missing from the new rows"),
        "{err}"
    );
    assert!(err.contains("--full-refresh"), "{err}");
}

#[tokio::test]
async fn failed_append_leaves_the_output_unchanged() {
    let project = incremental().await;
    let out = project.path().join("out/m");
    let before = listing(&out);

    let mut rows = GOOD.to_vec();
    rows.push(BAD);
    write_src(&project, &rows).await;
    let err = run(&project, false).await.unwrap_err();

    assert!(failure(&err).contains("writing model 'm'"), "{err:#}");
    assert_eq!(listing(&out), before);
    assert_eq!(ids(&out).await, [1, 2, 3]);
    assert!(!project.path().join("out/.m.staging").exists());
}

#[tokio::test]
async fn full_refresh_applies_a_schema_change() {
    let project = incremental().await;
    project.write(
        "models/m.sql",
        &format!("{INCREMENTAL}SELECT id, ts, CAST(v AS BIGINT) AS big FROM src"),
    );
    run(&project, false).await.unwrap_err();
    run(&project, true).await.unwrap();

    let ctx = SessionContext::new();
    let out = project.path().join("out/m");
    let df = ctx
        .read_parquet(out.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let columns: Vec<&str> = df
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(columns, ["id", "ts", "big"]);
    assert_eq!(ids(&out).await, [1, 2, 3]);
}

#[tokio::test]
async fn append_ignores_column_order_and_string_flavours() {
    let project = incremental().await;
    let mut rows = GOOD.to_vec();
    rows.push((5, 5, "50", "SE"));
    write_src(&project, &rows).await;
    project.write(
        "models/m.sql",
        &format!("{INCREMENTAL}SELECT country, CAST(v AS INT) AS n, ts, id FROM src"),
    );
    run(&project, false).await.unwrap();
    assert_eq!(ids(&project.path().join("out/m")).await, [1, 2, 3, 5]);

    // A string literal is `Utf8` in the plan but is read back as a view type.
    let project = project_with_tag().await;
    write_src(&project, &[GOOD[0], GOOD[1], GOOD[2], (5, 5, "50", "SE")]).await;
    run(&project, false).await.unwrap();
    assert_eq!(ids(&project.path().join("out/m")).await, [1, 2, 3, 5]);
}

async fn project_with_tag() -> TempProject {
    let project = project(
        &format!("{INCREMENTAL}SELECT id, ts, 'x' AS tag FROM src"),
        &GOOD,
    )
    .await;
    run(&project, false).await.unwrap();
    project
}

#[tokio::test]
async fn stale_staging_is_removed_and_never_read_as_output() {
    for (sql, output) in [
        ("SELECT id, CAST(v AS INT) AS n FROM src", "m.parquet"),
        (
            "-- pqflow: partition_by=country\nSELECT id, country FROM src",
            "m",
        ),
    ] {
        let project = project(sql, &GOOD).await;
        let out = project.path().join("out");
        std::fs::create_dir_all(&out).unwrap();
        std::fs::create_dir_all(out.join(".m.staging")).unwrap();
        std::fs::write(out.join(".m.staging/junk.parquet"), b"not parquet").unwrap();
        run(&project, false).await.unwrap();
        assert!(!out.join(".m.staging").exists());
        assert_eq!(ids(&out.join(output)).await, [1, 2, 3]);

        std::fs::write(out.join(".m.staging"), b"not parquet").unwrap();
        run(&project, false).await.unwrap();
        assert!(!out.join(".m.staging").exists());
        assert_eq!(ids(&out.join(output)).await, [1, 2, 3]);
    }
}
