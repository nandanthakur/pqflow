//! A partition column is read back with the type the model gave it, although
//! its values are only in the directory names.

use crate::common::{self, TempProject};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use datafusion::prelude::*;
use object_store::memory::InMemory;
use pqflow::internals::event::Events;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{as_of, catalog, compact, load_project, snapshot};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const TABLE: &str = "-- pqflow: partition_by=day\nSELECT id, CAST(ts AS DATE) AS day FROM events";
const APPEND: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                      -- pqflow: partition_by=day\n\
                      SELECT id, ts, CAST(ts AS DATE) AS day FROM events";
/// `APPEND` as a user would have written it to get text.
const APPEND_TEXT: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                           -- pqflow: partition_by=day\n\
                           SELECT id, ts, CAST(CAST(ts AS DATE) AS VARCHAR) AS day FROM events";
const TWO_DAYS: [common::Row; 3] = [(1, 1, "SE"), (2, 1, "NO"), (3, 2, "SE")];
const THREE_DAYS: [common::Row; 4] = [(1, 1, "SE"), (2, 1, "NO"), (3, 2, "SE"), (4, 3, "DK")];

async fn project_at(output_dir: &str, model: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"{output_dir}\"\n[sources]\nevents = \"data/events.parquet\"\n"),
    );
    p.write("models/m.sql", model);
    common::write_events(&p, &TWO_DAYS).await;
    p
}

async fn project(model: &str) -> TempProject {
    project_at("out", model).await
}

async fn try_run(p: &TempProject, full_refresh: bool) -> anyhow::Result<()> {
    let (cfg, dag) = load_project(p.path())?;
    let options = RunOptions {
        full_refresh,
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    runner::run_with(p.path(), &cfg, &dag, &options).await?;
    Ok(())
}

async fn run(p: &TempProject) {
    try_run(p, false).await.unwrap();
}

/// Each row as its values joined by `|`.
async fn rows_in(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for b in &batches {
        for row in 0..b.num_rows() {
            let values: Vec<String> = b
                .columns()
                .iter()
                .map(|c| array_value_to_string(c, row).unwrap())
                .collect();
            rows.push(values.join("|"));
        }
    }
    rows
}

async fn context(p: &TempProject) -> SessionContext {
    let (cfg, dag) = load_project(p.path()).unwrap();
    runner::context_with_models(p.path(), &cfg, &dag)
        .await
        .unwrap()
}

async fn rows(p: &TempProject, sql: &str) -> Vec<String> {
    rows_in(&context(p).await, sql).await
}

async fn type_of(p: &TempProject, column: &str) -> String {
    let sql = format!("SELECT DISTINCT arrow_typeof({column}) FROM m");
    rows(p, &sql).await.join(",")
}

fn parquet_files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(parquet_files(&path));
        } else {
            found.push(path);
        }
    }
    found
}

/// Rewrite every file of `m` without the types pqflow records, as a version
/// before them wrote it.
async fn forget_types(p: &TempProject) {
    for file in parquet_files(&p.path().join("out/m")) {
        let ctx = SessionContext::new();
        let path = file.to_str().unwrap();
        let df = ctx.read_parquet(path, Default::default()).await.unwrap();
        let batches = df.collect().await.unwrap();
        ctx.read_batches(batches)
            .unwrap()
            .write_parquet(path, Default::default(), None)
            .await
            .unwrap();
        let reader = SerializedFileReader::new(std::fs::File::open(&file).unwrap()).unwrap();
        let metadata = reader.metadata().file_metadata().key_value_metadata();
        let ours = |key: &str| key.starts_with("pqflow");
        assert!(!metadata.is_some_and(|kv| kv.iter().any(|kv| ours(&kv.key))));
    }
}

#[tokio::test]
async fn a_downstream_model_uses_date_arithmetic_without_a_cast() {
    let p = project(TABLE).await;
    p.write(
        "models/next.sql",
        "SELECT id, day + INTERVAL '1 day' AS next, date_part('day', day) AS d FROM m",
    );
    run(&p).await;
    let next = "SELECT id, CAST(next AS DATE), d FROM next ORDER BY id";
    assert_eq!(
        rows(&p, next).await,
        ["1|2026-01-02|1", "2|2026-01-02|1", "3|2026-01-03|2"]
    );
}

#[tokio::test]
async fn comparing_with_text_and_casting_still_work() {
    let p = project(TABLE).await;
    run(&p).await;
    for filter in [
        "day = '2026-01-02'",
        "day IN ('2026-01-02')",
        "day > '2026-01-01'",
        "CAST(day AS DATE) = DATE '2026-01-02'",
        "CAST(day AS VARCHAR) LIKE '%-02'",
    ] {
        let sql = format!("SELECT id FROM m WHERE {filter}");
        assert_eq!(rows(&p, &sql).await, ["3"], "{filter}");
    }
}

#[tokio::test]
async fn a_date_filter_reads_only_its_partition() {
    let p = project(TABLE).await;
    run(&p).await;
    for filter in ["day = DATE '2026-01-02'", "day = '2026-01-02'"] {
        let plan = rows(&p, &format!("EXPLAIN SELECT id FROM m WHERE {filter}")).await;
        let plan = plan.join("\n");
        assert!(plan.contains("day=2026-01-02"), "{filter}: {plan}");
        assert!(!plan.contains("day=2026-01-01"), "{filter}: {plan}");
    }
}

#[tokio::test]
async fn numbers_and_booleans_keep_their_type_and_text_stays_text() {
    let p = project(
        "-- pqflow: partition_by=n,small,odd,code,country\n\
         SELECT id, id * 10 AS n, CAST(id AS SMALLINT) AS small, id % 2 = 1 AS odd, \
         '00' || CAST(id AS VARCHAR) AS code, country FROM events",
    )
    .await;
    run(&p).await;
    assert_eq!(type_of(&p, "n").await, "Int64");
    assert_eq!(type_of(&p, "small").await, "Int16");
    assert_eq!(type_of(&p, "odd").await, "Boolean");
    assert_eq!(type_of(&p, "code").await, "Utf8");
    assert_eq!(type_of(&p, "country").await, "Utf8");
    assert_eq!(
        rows(&p, "SELECT id, n + 1, small, odd, code FROM m ORDER BY id").await,
        ["1|11|1|true|001", "2|21|2|false|002", "3|31|3|true|003"]
    );
}

#[tokio::test]
async fn a_hive_null_partition_reads_as_null() {
    let p = project(TABLE).await;
    run(&p).await;
    let m = p.path().join("out/m");
    std::fs::rename(
        m.join("day=2026-01-02"),
        m.join("day=__HIVE_DEFAULT_PARTITION__"),
    )
    .unwrap();
    assert_eq!(rows(&p, "SELECT id FROM m WHERE day IS NULL").await, ["3"]);
    assert_eq!(type_of(&p, "day").await, "Date32");
}

#[tokio::test]
async fn every_way_of_writing_keeps_the_type() {
    let key = "-- pqflow: unique_key=id\n";
    let lookback = "-- pqflow: lookback=5 days\n";
    let refresh = "-- pqflow: refresh=[{ within = \"9 days\", every = \"run\" }]\n";
    let chunks = "-- pqflow: target_rows_per_file=1\n";
    for header in ["", key, lookback, refresh, chunks] {
        let p = project(&format!("{header}{APPEND}")).await;
        run(&p).await;
        common::write_events(&p, &THREE_DAYS).await;
        run(&p).await;
        assert_eq!(type_of(&p, "day").await, "Date32", "{header}");
        let sql = "SELECT id, day FROM m ORDER BY id";
        let expected = [
            "1|2026-01-01",
            "2|2026-01-01",
            "3|2026-01-02",
            "4|2026-01-03",
        ];
        assert_eq!(rows(&p, sql).await, expected, "{header}");

        let (cfg, dag) = load_project(p.path()).unwrap();
        compact::compact(p.path(), &cfg, &dag, None, &Events::default())
            .await
            .unwrap();
        assert_eq!(type_of(&p, "day").await, "Date32", "{header}");
        assert_eq!(rows(&p, sql).await, expected, "{header}");
    }
}

#[tokio::test]
async fn an_unchanged_lookback_partition_is_not_rewritten() {
    let p = project(&format!("-- pqflow: lookback=5 days\n{APPEND}")).await;
    run(&p).await;
    let (cfg, dag) = load_project(p.path()).unwrap();
    let stats = runner::run(p.path(), &cfg, &dag, None).await.unwrap();
    assert_eq!(stats[0].partitions, Some((0, 2)));
}

#[tokio::test]
async fn snapshots_keep_the_type_they_were_written_with() {
    let p = project(TABLE).await;
    p.write(
        "models/m.sql",
        &format!("-- pqflow: keep_snapshots=2\n{TABLE}"),
    );
    run(&p).await;
    p.write(
        "models/m.sql",
        "-- pqflow: keep_snapshots=2\n-- pqflow: partition_by=day\n\
         SELECT id, 'day ' || CAST(id AS VARCHAR) AS day FROM events",
    );
    run(&p).await;
    assert_eq!(type_of(&p, "day").await, "Utf8");

    let (cfg, dag) = load_project(p.path()).unwrap();
    let snapshots = std::fs::read_dir(p.path().join("out/.snapshots/m")).unwrap();
    let run_id = snapshots.last().unwrap().unwrap().file_name();
    let old = as_of::context_as_of(p.path(), &cfg, &dag, run_id.to_str().unwrap())
        .await
        .unwrap();
    let sql = "SELECT DISTINCT arrow_typeof(day) FROM m";
    assert_eq!(rows_in(&old, sql).await, ["Date32"]);

    snapshot::rollback(p.path(), &cfg, &dag, "m", &Events::default())
        .await
        .unwrap();
    assert_eq!(type_of(&p, "day").await, "Date32");
}

#[tokio::test]
async fn remote_outputs_keep_the_type() {
    use_store(Scheme::S3, "partition-types", Arc::new(InMemory::new()));
    for (i, header) in ["", "-- pqflow: lookback=5 days\n"].iter().enumerate() {
        let model = format!("{header}{APPEND}");
        let p = project_at(&format!("s3://partition-types/{i}"), &model).await;
        run(&p).await;
        common::write_events(&p, &THREE_DAYS).await;
        run(&p).await;
        assert_eq!(type_of(&p, "day").await, "Date32");
        let sql = "SELECT id FROM m WHERE day + INTERVAL '1 day' = DATE '2026-01-04'";
        assert_eq!(rows(&p, sql).await, ["4"]);
    }
}

#[tokio::test]
async fn an_output_from_before_the_types_reads_as_text_until_it_is_written() {
    for header in [
        "",
        "-- pqflow: unique_key=id\n",
        "-- pqflow: lookback=5 days\n",
    ] {
        let p = project(&format!("{header}{APPEND}")).await;
        run(&p).await;
        forget_types(&p).await;
        assert_eq!(type_of(&p, "day").await, "Utf8", "{header}");

        common::write_events(&p, &THREE_DAYS).await;
        run(&p).await;
        assert_eq!(type_of(&p, "day").await, "Date32", "{header}");
        let ids = rows(
            &p,
            "SELECT id FROM m WHERE day < DATE '2026-01-03' ORDER BY id",
        )
        .await;
        assert_eq!(ids, ["1", "2", "3"], "{header}");
    }
}

#[tokio::test]
async fn an_append_that_changes_the_partition_type_is_refused() {
    let p = project(APPEND).await;
    run(&p).await;
    p.write("models/m.sql", APPEND_TEXT);
    common::write_events(&p, &THREE_DAYS).await;
    let error = format!("{:#}", try_run(&p, false).await.unwrap_err());
    assert!(
        error.contains("column 'day' changed type from Date32 to Utf8")
            && error.contains("--full-refresh"),
        "{error}"
    );
    assert_eq!(rows(&p, "SELECT COUNT(*) FROM m").await, ["3"]);

    try_run(&p, true).await.unwrap();
    assert_eq!(type_of(&p, "day").await, "Utf8");
}

/// Text partitions such as `day=first` must not make the output unreadable
/// once an append records that the column is a date.
#[tokio::test]
async fn an_append_over_text_that_is_no_date_is_refused() {
    let p = project(&APPEND_TEXT.replace("CAST(CAST(ts AS DATE) AS VARCHAR)", "'first'")).await;
    run(&p).await;
    p.write("models/m.sql", APPEND);
    common::write_events(&p, &THREE_DAYS).await;
    let error = format!("{:#}", try_run(&p, false).await.unwrap_err());
    assert!(
        error.contains("column 'day' changed type from Utf8 to Date32"),
        "{error}"
    );
    assert_eq!(rows(&p, "SELECT DISTINCT day FROM m").await, ["first"]);
}

#[tokio::test]
async fn the_catalog_shows_the_type() {
    let p = project(TABLE).await;
    run(&p).await;
    let (cfg, dag) = load_project(p.path()).unwrap();
    let doc = catalog::catalog(p.path(), &cfg, &dag).await.unwrap();
    let doc = serde_json::to_value(&doc).unwrap();
    let day = &doc["models"][0]["columns"][1];
    assert_eq!(
        (&day["name"], &day["type"]),
        (&"day".into(), &"Date32".into())
    );
}
