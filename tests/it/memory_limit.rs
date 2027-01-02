use crate::common::TempProject;
use datafusion::prelude::*;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::path::Path;

/// `rows` rows of `(id, a, payload)`.
async fn write_big_events(project: &TempProject, rows: u32) {
    let path = project.path().join("data/events.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let sql = format!(
        "COPY (SELECT value AS id, (value * 7919) % 100003 AS a, md5(CAST(value AS VARCHAR)) AS payload \
         FROM generate_series(1, {rows})) TO '{}' STORED AS PARQUET",
        path.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
}

fn project(top: &str, models_toml: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("{top}\n[sources]\nevents = \"data/events.parquet\"\n{models_toml}"),
    );
    project
}

fn load_err(project: &TempProject) -> String {
    format!("{:#}", load_project(project.path()).unwrap_err())
}

async fn run(project: &TempProject) -> anyhow::Result<()> {
    let loaded = load_project(project.path())?;
    // Two jobs, so models in one stage start together on any machine.
    let options = RunOptions {
        jobs: 2,
        ..RunOptions::default()
    };
    runner::run_with(&Work::on(&loaded), &options).await?;
    Ok(())
}

/// Row count and a content hash of a Parquet file.
async fn summary(path: &Path) -> (i64, String) {
    let ctx = SessionContext::new();
    ctx.register_parquet("t", path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let batches = ctx
        .sql(
            "SELECT COUNT(*), md5(string_agg(CAST(id AS VARCHAR), ',' ORDER BY id)) \
             FROM t",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let b = &batches[0];
    let count = datafusion::arrow::array::AsArray::as_primitive::<
        datafusion::arrow::datatypes::Int64Type,
    >(b.column(0))
    .value(0);
    let hash = datafusion::arrow::util::display::array_value_to_string(b.column(1), 0).unwrap();
    (count, hash)
}

#[test]
fn accepts_valid_limits() {
    for text in ["2GB", "512MB", "2 GB"] {
        let p = project(&format!("memory_limit = \"{text}\""), "");
        p.write("models/m.sql", "SELECT * FROM events");
        let loaded = load_project(p.path()).unwrap();
        assert_eq!(loaded.config().memory_limit.as_ref().unwrap().text, text);
    }
    let p = project("", "");
    p.write(
        "models/m.sql",
        "-- pqflow: memory_limit=\"1MB\"\nSELECT * FROM events",
    );
    let loaded = load_project(p.path()).unwrap();
    assert_eq!(
        loaded
            .dag()
            .get("m")
            .unwrap()
            .memory_limit
            .as_ref()
            .unwrap()
            .bytes,
        1 << 20
    );
}

#[test]
fn rejects_bad_top_level_limits() {
    for value in [
        "\"0MB\"",
        "\"2TB\"",
        "\"2kb\"",
        "\"2\"",
        "\"MB\"",
        "\"1.5GB\"",
        "2048",
        "\"99999999999999999999GB\"",
        "\"18446744073709551615GB\"",
    ] {
        let p = project(&format!("memory_limit = {value}"), "");
        p.write("models/m.sql", "SELECT * FROM events");
        let err = load_err(&p);
        assert!(err.contains("memory_limit"), "{value}: {err}");
    }
}

#[test]
fn rejects_bad_model_limits_naming_the_model() {
    for value in ["\"0MB\"", "\"2TB\"", "2048", "\"1.5GB\""] {
        let p = project("", &format!("[models.m]\nmemory_limit = {value}\n"));
        p.write("models/m.sql", "SELECT * FROM events");
        let err = load_err(&p);
        assert!(
            err.contains("memory_limit") && err.contains("'m'"),
            "{value}: {err}"
        );
    }
    let p = project("", "");
    p.write(
        "models/m.sql",
        "-- pqflow: memory_limit=\"2TB\"\nSELECT * FROM events",
    );
    let err = load_err(&p);
    assert!(err.contains("memory_limit") && err.contains("'m'"), "{err}");
}

#[test]
fn rejects_a_limit_in_header_and_config() {
    let p = project("", "[models.m]\nmemory_limit = \"1MB\"\n");
    p.write(
        "models/m.sql",
        "-- pqflow: memory_limit=\"1MB\"\nSELECT * FROM events",
    );
    let err = load_err(&p);
    assert!(
        err.contains("model 'm' sets memory_limit in both its header and [models.m]; keep one"),
        "{err}"
    );
}

#[test]
fn rejects_a_limit_on_a_view() {
    let p = project(
        "",
        "[models.m]\nmaterialized = \"view\"\nmemory_limit = \"1MB\"\n",
    );
    p.write("models/m.sql", "SELECT * FROM events");
    let err = load_err(&p);
    assert!(
        err.contains("'m'") && err.contains("view") && err.contains("memory_limit"),
        "{err}"
    );
}

#[tokio::test]
async fn spills_a_sort_larger_than_the_limit() {
    let p = project("", "");
    write_big_events(&p, 1_000_000).await;
    p.write(
        "models/m.sql",
        "SELECT id, a FROM events ORDER BY a DESC, id",
    );
    run(&p).await.unwrap();
    let out = p.path().join("target/pqflow/m.parquet");
    let expected = summary(&out).await;
    assert_eq!(expected.0, 1_000_000);

    p.write(
        "pqflow.toml",
        "[sources]\nevents = \"data/events.parquet\"\n[models.m]\nmemory_limit = \"8MB\"\n",
    );
    std::fs::remove_dir_all(p.path().join("target")).unwrap();
    run(&p).await.unwrap();
    assert_eq!(summary(&out).await, expected);
}

#[tokio::test]
async fn spills_under_a_run_wide_limit() {
    let p = project("memory_limit = \"8MB\"", "");
    write_big_events(&p, 1_000_000).await;
    p.write(
        "models/m.sql",
        "SELECT id, a FROM events ORDER BY a DESC, id",
    );
    run(&p).await.unwrap();
    assert_eq!(
        summary(&p.path().join("target/pqflow/m.parquet")).await.0,
        1_000_000
    );
}

/// 511 MB gives an operator one partition and 512 MB two (on two CPUs or
/// more). The rows take about 800 MB, so both have to spill.
#[tokio::test(flavor = "multi_thread")]
async fn spills_on_both_sides_of_the_second_partition() {
    let p = project("", "");
    let path = p.path().join("data/events.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let sql = format!(
        "COPY (SELECT value AS id, repeat(md5(CAST(value AS VARCHAR)), 60) AS payload FROM generate_series(1, 400000)) \
         TO '{}' STORED AS PARQUET",
        path.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    p.write("models/m.sql", "SELECT * FROM events ORDER BY id DESC");
    for limit in ["511MB", "512MB"] {
        p.write(
            "pqflow.toml",
            &format!("memory_limit = \"{limit}\"\n[sources]\nevents = \"data/events.parquet\"\n"),
        );
        let run = std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
            .args(["--project", p.path().to_str().unwrap()])
            .args(["run", "--full", "--analyze"])
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&run.stdout);
        assert!(
            run.status.success(),
            "{limit}: {}",
            String::from_utf8_lossy(&run.stderr)
        );
        let sort = text.lines().find(|l| l.contains("SortExec")).unwrap();
        assert!(
            sort.contains("spill_count=") && !sort.contains("spill_count=0,"),
            "{limit}: {sort}"
        );
        let (rows, _) = summary(&p.path().join("target/pqflow/m.parquet")).await;
        assert_eq!(rows, 400_000, "{limit}");
    }
}

const JOIN: &str = "SELECT a.id FROM events a JOIN events b ON a.payload = b.payload";

#[tokio::test]
async fn a_join_over_the_limit_fails_naming_the_model() {
    let p = project("", "[models.m]\nmemory_limit = \"1MB\"\n");
    write_big_events(&p, 200_000).await;
    p.write("models/m.sql", JOIN);
    let err = format!("{:#}", run(&p).await.unwrap_err());
    assert!(
        err.contains("model 'm' exceeded its memory_limit of 1MB"),
        "{err}"
    );

    let p = project("memory_limit = \"1MB\"", "");
    write_big_events(&p, 200_000).await;
    p.write("models/m.sql", JOIN);
    let err = format!("{:#}", run(&p).await.unwrap_err());
    assert!(
        err.contains("model 'm' exceeded the memory_limit of 1MB"),
        "{err}"
    );
}

/// One side has about 250 MB of keys, which a hash join holds in memory and a sort spills.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_over_the_limit_is_tried_again_by_sorting() {
    let p = project("memory_limit = \"200MB\"", "");
    write_big_events(&p, 2_000_000).await;
    p.write(
        "models/m.sql",
        "SELECT count(*) AS n, sum(a.id - b.id) AS difference \
         FROM events a JOIN events b ON a.payload = b.payload",
    );
    let run = std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .args(["--project", p.path().to_str().unwrap(), "run"])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.success(), "{text}");
    let wants = "model 'm': a join needs more than the memory_limit, so it now sorts both sides";
    assert!(text.contains(wants), "{text}");

    let ctx = SessionContext::new();
    let output = p.path().join("target/pqflow/m.parquet");
    let options = ParquetReadOptions::default();
    let output = ctx.read_parquet(output.to_str().unwrap(), options);
    let rows = output.await.unwrap().to_string().await.unwrap();
    assert!(rows.contains("| 2000000 | 0          |"), "{rows}");
}

/// Each open partition file buffers a row group per column, which can't spill.
#[tokio::test]
async fn a_partitioned_write_over_the_limit_suggests_smaller_row_groups() {
    let config = "[models.m]\nmemory_limit = \"32MB\"\npartition_by = [\"p\"]\n";
    let p = project("", config);
    write_big_events(&p, 1_000_000).await;
    p.write(
        "models/m.sql",
        "SELECT id, payload, id % 60 AS p FROM events",
    );
    let err = format!("{:#}", run(&p).await.unwrap_err());
    assert!(
        err.contains("model 'm' exceeded its memory_limit of 32MB")
            && err.contains("set a smaller max_row_group_size"),
        "{err}"
    );

    p.write(
        "pqflow.toml",
        &format!(
            "[sources]\nevents = \"data/events.parquet\"\n{config}max_row_group_size = 1000\n"
        ),
    );
    run(&p).await.unwrap();
}

/// A whole build of these 60 partitions does not fit (see above), so a run that
/// changes them all must not have them all open at once either.
#[tokio::test]
async fn a_lookback_over_many_partitions_fits_where_a_whole_build_does_not() {
    let model = |rows: u32| {
        format!(
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
             -- pqflow: partition_by=day\n-- pqflow: lookback=90 days\n\
             SELECT id, payload, TIMESTAMP '2026-01-01' AS ts, \
             DATE '2026-01-01' + CAST(id % 60 AS INT) AS day FROM events WHERE id <= {rows}"
        )
    };
    let p = project("", "[models.m]\nmemory_limit = \"8MB\"\n");
    write_big_events(&p, 60_000).await;
    p.write("models/m.sql", &model(60_000));
    let err = format!("{:#}", run(&p).await.unwrap_err());
    assert!(err.contains("exceeded its memory_limit"), "{err}");

    p.write("models/m.sql", &model(60));
    run(&p).await.unwrap();
    p.write("models/m.sql", &model(60_000));
    let loaded = load_project(p.path()).unwrap();
    let stats = runner::run_with(&Work::on(&loaded), &RunOptions::default()).await;
    let line = stats.unwrap()[0].line(0);
    assert!(line.contains("rewrote 60 of 60 partitions"), "{line}");
}

/// The join fails, not the write, so smaller row groups would not help.
#[tokio::test]
async fn a_partitioned_model_whose_query_hits_the_limit_gets_no_row_group_hint() {
    let p = project(
        "",
        "[models.m]\nmemory_limit = \"1MB\"\npartition_by = [\"p\"]\n",
    );
    write_big_events(&p, 200_000).await;
    p.write(
        "models/m.sql",
        "SELECT a.id, a.id % 2 AS p FROM events a JOIN events b ON a.payload = b.payload",
    );
    let err = format!("{:#}", run(&p).await.unwrap_err());
    assert!(err.contains("exceeded its memory_limit of 1MB"), "{err}");
    assert!(!err.contains("max_row_group_size"), "{err}");
}

#[tokio::test]
async fn a_model_limit_applies_to_that_model_only() {
    let p = project("", "[models.tight]\nmemory_limit = \"1MB\"\n");
    write_big_events(&p, 200_000).await;
    p.write("models/tight.sql", JOIN);
    p.write("models/loose.sql", JOIN);
    let err = format!("{:#}", run(&p).await.unwrap_err());
    assert!(err.contains("model 'tight' exceeded"), "{err}");
    assert!(!err.contains("model 'loose'"), "{err}");
    assert_eq!(
        summary(&p.path().join("target/pqflow/loose.parquet"))
            .await
            .0,
        200_000
    );
}

#[tokio::test]
async fn a_failed_limit_keeps_the_previous_output() {
    let p = project("", "");
    write_big_events(&p, 200_000).await;
    p.write("models/m.sql", JOIN);
    run(&p).await.unwrap();
    let out = p.path().join("target/pqflow/m.parquet");
    let before = std::fs::read(&out).unwrap();

    p.write(
        "pqflow.toml",
        "[sources]\nevents = \"data/events.parquet\"\n[models.m]\nmemory_limit = \"1MB\"\n",
    );
    let loaded = load_project(p.path()).unwrap();
    let options = RunOptions {
        reset_state: true,
        ..RunOptions::default()
    };
    let err = runner::run_with(&Work::on(&loaded), &options)
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("exceeded its memory_limit of 1MB"));
    assert_eq!(std::fs::read(&out).unwrap(), before);
}

#[tokio::test]
async fn a_limited_model_reads_an_upstream_output() {
    let p = project(
        "",
        "[models.down]
memory_limit = \"1MB\"\n",
    );
    write_big_events(&p, 1000).await;
    p.write("models/up.sql", "SELECT id FROM events WHERE id <= 10");
    p.write("models/down.sql", "SELECT COUNT(*) AS n FROM up");
    run(&p).await.unwrap();
    assert_eq!(
        summary_of_count(&p.path().join("target/pqflow/down.parquet")).await,
        10
    );
}

async fn summary_of_count(path: &Path) -> i64 {
    let ctx = SessionContext::new();
    ctx.register_parquet("t", path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let batches = ctx
        .sql("SELECT n FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    datafusion::arrow::array::AsArray::as_primitive::<datafusion::arrow::datatypes::Int64Type>(
        batches[0].column(0),
    )
    .value(0)
}
