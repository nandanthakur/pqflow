//! `severity = "quarantine"`: bad rows stay out of a table or an appending model, and are in a
//! file of their own. Locally and in an in-memory object store.

use crate::common::TempProject;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::prelude::*;
use object_store::memory::InMemory;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::event::{Event, Events};
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::outcomes::{ModelResult, ModelStatus};
use pqflow::internals::remote_output::Stop;
use pqflow::internals::report::{Line, Lines};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{as_of, checks, load_project, Work};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

const TABLE: &str = "SELECT id, amount, status, ts FROM src";
const APPEND: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                      SELECT id, amount, status, ts FROM src";
const CHECKS: &str = "[tests.m]\n\
    amount = [{ check = \"not_null\", severity = \"quarantine\" }, \
              { check = { range = { min = 0 } }, severity = \"quarantine\" }]\n\
    status = [{ check = { accepted_values = [\"ok\", \"open\"] }, severity = \"quarantine\" }]\n";

/// A project with the source `src` and the model `m`.
struct Shop {
    project: TempProject,
    out: String,
}

impl Shop {
    fn new(out: &str, model: &str, config: &str) -> Self {
        let shop = Self {
            project: TempProject::new(),
            out: out.to_string(),
        };
        shop.model(model);
        shop.config(config);
        shop
    }

    fn local(model: &str, config: &str) -> Self {
        Self::new("out", model, config)
    }

    /// One with a local output, and one with a bucket of its own.
    fn both(model: &str, config: &str) -> [Self; 2] {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let bucket = format!("quarantine-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
        use_store(Scheme::S3, &bucket, Arc::new(InMemory::new()));
        let remote = format!("s3://{bucket}/out");
        [
            Self::local(model, config),
            Self::new(&remote, model, config),
        ]
    }

    fn model(&self, sql: &str) {
        self.project.write("models/m.sql", sql);
    }

    fn config(&self, config: &str) {
        let text = format!(
            "output_dir = \"{}\"\n[sources]\nsrc = \"data/src.parquet\"\n{config}",
            self.out
        );
        self.project.write("pqflow.toml", &text);
    }

    /// Each row is `(id, amount, status, day)`.
    async fn source(&self, rows: &str) {
        self.source_of(&format!(
            "SELECT id, amount, status, to_timestamp(day * 86400) AS ts \
             FROM (VALUES {rows}) AS v(id, amount, status, day)"
        ))
        .await;
    }

    async fn source_of(&self, sql: &str) {
        self.source_in_groups(sql, 1_000_000).await;
    }

    /// `sql` as a file with `rows` rows in each row group.
    async fn source_in_groups(&self, sql: &str, rows: u32) {
        let path = self.project.path().join("data/src.parquet");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);
        let copy = format!(
            "COPY ({sql}) TO '{}' STORED AS PARQUET OPTIONS ('format.max_row_group_size' {rows})",
            path.display()
        );
        let ctx = SessionContext::new();
        ctx.sql(&copy).await.unwrap().collect().await.unwrap();
    }

    async fn recorded(&self, options: RunOptions<'_>) -> (Vec<ModelResult>, anyhow::Result<()>) {
        let loaded = load_project(self.project.path()).unwrap();
        let mut records = Vec::new();
        let work = Work::on(&loaded);
        let run = runner::run_recorded(&work, &options, &mut records, &mut Vec::new()).await;
        (records, run.map(drop))
    }

    async fn run_with(&self, options: RunOptions<'_>) -> anyhow::Result<()> {
        self.recorded(options).await.1
    }

    async fn run(&self) {
        self.run_with(RunOptions::default()).await.unwrap();
    }

    async fn error(&self) -> String {
        let e = self.run_with(RunOptions::default()).await.unwrap_err();
        format!("{e:#}")
    }

    /// Run until `stop`, as if the process died there.
    async fn crash(&self, stop: Stop) {
        let options = RunOptions {
            stop: Some(stop),
            ..RunOptions::default()
        };
        let error = format!("{:#}", self.run_with(options).await.unwrap_err());
        assert!(error.contains("stopped"), "{error}");
    }

    async fn try_query(&self, sql: &str) -> anyhow::Result<Vec<String>> {
        let loaded = load_project(self.project.path())?;
        let work = Work::on(&loaded);
        let batches = runner::query(&work, sql).await?.collect().await?;
        let mut rows = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                let cells = batch.columns().iter();
                let cells = cells.map(|c| array_value_to_string(c, row).unwrap());
                rows.push(cells.collect::<Vec<_>>().join("|"));
            }
        }
        Ok(rows)
    }

    async fn query(&self, sql: &str) -> Vec<String> {
        self.try_query(sql).await.unwrap()
    }

    async fn good(&self) -> Vec<String> {
        self.query("SELECT id FROM m ORDER BY id").await
    }

    /// `id|checks` of each row in quarantine.
    async fn bad(&self) -> Vec<String> {
        self.query("SELECT id, quarantine_checks FROM quarantine.m ORDER BY id")
            .await
    }

    fn loading_error(&self) -> String {
        format!("{:#}", load_project(self.project.path()).unwrap_err())
    }
}

/// Everything the run says, as the command line prints it.
async fn said(shop: &Shop) -> Vec<String> {
    let lines = Arc::new(Mutex::new((Lines::default(), Vec::new())));
    let to = lines.clone();
    let events = Events::to(move |event| {
        let mut to = to.lock().unwrap();
        if let Some(Line::Out(text) | Line::Err(text)) = to.0.line(&event) {
            to.1.push(text);
        }
    });
    let options = RunOptions {
        events,
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    shop.run_with(options).await.unwrap();
    let said = lines.lock().unwrap().1.clone();
    said
}

const MIXED: &str = "(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2), (3, 7.0, 'open', 3), \
                     (4, NULL, 'lost', 4), (5, -1.0, NULL, 5), (6, 0.0, NULL, 6)";

#[tokio::test]
async fn each_check_takes_out_the_rows_that_fail_it() {
    for (check, bad) in [
        ("amount = [{ check = \"not_null\"", vec!["2", "4"]),
        ("amount = [{ check = { range = { min = 0 } }", vec!["5"]),
        (
            "status = [{ check = { accepted_values = [\"ok\", \"open\"] }",
            vec!["4"],
        ),
        ("status = [{ check = { pattern = \"^o\" }", vec!["4"]),
    ] {
        let config = format!("[tests.m]\n{check}, severity = \"quarantine\" }}]\n");
        let shop = Shop::local(TABLE, &config);
        shop.source(MIXED).await;
        shop.run().await;
        let ids = shop.query("SELECT id FROM quarantine.m ORDER BY id").await;
        assert_eq!(ids, bad, "{check}");
        let mut all = shop.good().await;
        all.extend(ids);
        all.sort();
        assert_eq!(all, ["1", "2", "3", "4", "5", "6"], "{check}");
    }
}

#[tokio::test]
async fn a_row_that_fails_two_checks_is_there_once_with_both() {
    for shop in Shop::both(TABLE, CHECKS) {
        shop.source(MIXED).await;
        shop.run().await;
        assert_eq!(shop.good().await, ["1", "3", "6"]);
        assert_eq!(
            shop.bad().await,
            [
                "2|amount not_null",
                "4|amount not_null, status accepted_values",
                "5|amount range"
            ]
        );
        // The model's columns, with what the row had in them.
        let row = "SELECT id, status, quarantine_run_id <> '' FROM quarantine.M WHERE id = 4";
        assert_eq!(shop.query(row).await, ["4|lost|true"]);
    }
}

/// Several partitions, files and batches, in each layout that a table and an append can have.
#[tokio::test]
async fn no_row_is_lost_or_doubled_in_any_layout() {
    for header in [
        "",
        "-- pqflow: partition_by=status\n",
        "-- pqflow: partition_by=status\n-- pqflow: target_rows_per_file=5000\n",
        "-- pqflow: sort_by=amount\n",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n",
    ] {
        let shop = Shop::local(&format!("{header}{TABLE}"), CHECKS);
        shop.source_of(
            "SELECT value AS id, CASE WHEN value % 7 = 0 THEN NULL ELSE value END AS amount, \
             CASE WHEN value % 11 = 0 THEN 'lost' ELSE 'ok' END AS status, \
             TIMESTAMP '2026-01-01' AS ts FROM range(1, 100001)",
        )
        .await;
        shop.run().await;
        let all = "SELECT COUNT(*), COUNT(DISTINCT id) FROM \
                   (SELECT id FROM m UNION ALL SELECT id FROM quarantine.m)";
        assert_eq!(shop.query(all).await, ["100000|100000"], "{header}");
        let mixed = "SELECT COUNT(*) FROM m WHERE amount IS NULL OR status = 'lost'";
        assert_eq!(shop.query(mixed).await, ["0"], "{header}");
        let bad = "SELECT COUNT(*) FROM quarantine.m";
        assert_eq!(shop.query(bad).await, ["22077"], "{header}");
    }
}

#[tokio::test]
async fn the_order_of_the_select_stays() {
    let model = "SELECT id, amount, status FROM src ORDER BY id DESC";
    let shop = Shop::local(model, CHECKS);
    shop.source_of(
        "SELECT value AS id, CASE WHEN value % 7 = 0 THEN NULL ELSE value END AS amount, \
         'ok' AS status FROM range(1, 100001)",
    )
    .await;
    shop.run().await;
    let file = shop.project.path().join("out/m.parquet");
    let ctx = SessionContext::new();
    let batches = ctx
        .read_parquet(file.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids = batches.iter().flat_map(|b| {
        let ids = (0..b.num_rows()).map(|r| array_value_to_string(b.column(0), r).unwrap());
        ids.map(|id| id.parse::<i64>().unwrap()).collect::<Vec<_>>()
    });
    let ids: Vec<i64> = ids.collect();
    assert_eq!(ids.len(), 85_715);
    assert!(ids.windows(2).all(|w| w[0] > w[1]));
}

#[tokio::test]
async fn a_repaired_row_of_a_table_leaves_the_quarantine() {
    for shop in Shop::both(TABLE, CHECKS) {
        shop.source("(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2)").await;
        shop.run().await;
        assert_eq!(shop.bad().await, ["2|amount not_null"]);
        shop.source("(1, 5.0, 'ok', 1), (2, 3.0, 'ok', 2)").await;
        shop.run().await;
        assert_eq!(shop.good().await, ["1", "2"]);
        assert!(shop.bad().await.is_empty());
    }
}

/// The newest row is bad, so it is after the output's newest `ts` in every run.
#[tokio::test]
async fn an_append_reads_a_new_bad_row_again_without_adding_it_twice() {
    for shop in Shop::both(APPEND, CHECKS) {
        shop.source("(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2)").await;
        for _ in 0..3 {
            shop.run().await;
            assert_eq!(shop.good().await, ["1"]);
            assert_eq!(shop.bad().await, ["2|amount not_null"]);
        }
        shop.source("(1, 5.0, 'ok', 1), (2, 3.0, 'ok', 2)").await;
        shop.run().await;
        assert_eq!(shop.good().await, ["1", "2"]);
        assert!(shop.bad().await.is_empty());
    }
}

#[tokio::test]
async fn an_append_keeps_the_bad_rows_of_earlier_runs() {
    for shop in Shop::both(APPEND, CHECKS) {
        let first = "(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2), (3, 1.0, 'ok', 3)";
        shop.source(first).await;
        shop.run().await;
        shop.source(&format!("{first}, (4, -1.0, 'ok', 4), (5, 1.0, 'ok', 5)"))
            .await;
        shop.run().await;
        assert_eq!(shop.good().await, ["1", "3", "5"]);
        let bad = ["2|amount not_null", "4|amount range"];
        assert_eq!(shop.bad().await, bad);
        let runs = "SELECT COUNT(DISTINCT quarantine_run_id) FROM quarantine.m";
        assert_eq!(shop.query(runs).await, ["2"]);
        // Nothing new: the file stays as it is.
        shop.run().await;
        assert_eq!(shop.bad().await, bad);
        let options = RunOptions {
            full_refresh: true,
            ..RunOptions::default()
        };
        shop.run_with(options).await.unwrap();
        assert_eq!(shop.query(runs).await, ["1"]);
        assert_eq!(shop.bad().await, bad);
    }
}

#[tokio::test]
async fn an_append_with_a_new_column_keeps_the_old_bad_rows() {
    let header = "-- pqflow: on_schema_change=append_new_columns\n";
    let shop = Shop::local(&format!("{header}{APPEND}"), CHECKS);
    let first = "(1, NULL, 'ok', 1), (2, 1.0, 'ok', 2)";
    shop.source(first).await;
    shop.run().await;
    let wider = APPEND.replace("ts FROM", "ts, id * 10 AS ten FROM");
    shop.model(&format!("{header}{wider}"));
    shop.source(&format!("{first}, (3, NULL, 'ok', 3), (4, 1.0, 'ok', 4)"))
        .await;
    shop.run().await;
    let rows = "SELECT id, ten, quarantine_checks FROM quarantine.m ORDER BY id";
    let expected = ["1||amount not_null", "3|30|amount not_null"];
    assert_eq!(shop.query(rows).await, expected);
}

#[tokio::test]
async fn a_run_killed_between_the_two_files_loses_and_doubles_nothing() {
    for model in [TABLE, APPEND] {
        for stop in [Stop::AfterQuarantine, Stop::AfterBuild] {
            for shop in Shop::both(model, CHECKS) {
                let first = "(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2)";
                shop.source(first).await;
                shop.crash(stop).await;
                shop.run().await;
                shop.source(&format!("{first}, (3, 1.0, 'ok', 3), (4, NULL, 'ok', 4)"))
                    .await;
                shop.crash(stop).await;
                if stop == Stop::AfterQuarantine {
                    assert_eq!(shop.good().await, ["1"], "the output comes second");
                }
                shop.run().await;
                assert_eq!(shop.good().await, ["1", "3"], "{model} {stop:?}");
                let bad = ["2|amount not_null", "4|amount not_null"];
                assert_eq!(shop.bad().await, bad, "{model} {stop:?}");
            }
        }
    }
}

#[tokio::test]
async fn a_build_of_only_bad_rows_changes_nothing() {
    for model in [TABLE, "-- pqflow: partition_by=status\nSELECT * FROM src"] {
        for shop in Shop::both(model, CHECKS) {
            shop.source("(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2)").await;
            shop.run().await;
            shop.source("(7, NULL, 'ok', 1), (8, -1.0, 'ok', 2)").await;
            let error = shop.error().await;
            assert!(
                error.contains(
                    "every row of model 'm' would go into quarantine \
                     (amount not_null 1, amount range 1)"
                ),
                "{error}"
            );
            assert_eq!(shop.good().await, ["1"]);
            assert_eq!(shop.bad().await, ["2|amount not_null"]);
            // A model without any row isn't bad.
            shop.source_of(
                "SELECT 1 AS id, 1.0 AS amount, 'ok' AS status, now() AS ts WHERE false",
            )
            .await;
            shop.run().await;
            assert!(shop.good().await.is_empty() && shop.bad().await.is_empty());
        }
    }
}

#[tokio::test]
async fn a_failed_build_leaves_nothing_staged() {
    let shop = Shop::local(TABLE, CHECKS);
    shop.source("(1, NULL, 'ok', 1)").await;
    shop.error().await;
    let left = std::fs::read_dir(shop.project.path().join("out/.quarantine")).unwrap();
    assert_eq!(left.count(), 0);
}

#[tokio::test]
async fn max_quarantined_fails_the_run_and_changes_nothing() {
    let first = "(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2), (3, 1.0, 'ok', 3), (4, 1.0, 'ok', 4)";
    for model in [TABLE, APPEND] {
        for (max, shown) in [("1", "1"), ("\"25%\"", "25%")] {
            let config = format!("{CHECKS}[models.m]\nmax_quarantined = {max}\n");
            for shop in Shop::both(model, &config) {
                shop.source(first).await;
                shop.run().await;
                shop.source(&format!(
                    "{first}, (5, NULL, 'ok', 5), (6, NULL, 'ok', 6), (7, 1.0, 'ok', 7)"
                ))
                .await;
                let error = shop.error().await;
                let text = format!("more than max_quarantined = {shown} allows");
                assert!(error.contains(&text), "{error}");
                assert_eq!(shop.good().await, ["1", "3", "4"]);
                assert_eq!(shop.bad().await, ["2|amount not_null"]);
            }
        }
    }
}

/// Otherwise one bad row that is the newest would stop the model until a good one comes.
#[tokio::test]
async fn an_append_counts_a_bad_row_only_when_it_is_new() {
    let config = format!("{CHECKS}[models.m]\nmax_quarantined = \"50%\"\n");
    let shop = Shop::local(APPEND, &config);
    shop.source("(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2)").await;
    shop.run().await;
    // It reads only row 2, which is bad.
    shop.run().await;
    shop.source("(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2), (3, NULL, 'ok', 3)")
        .await;
    let error = shop.error().await;
    assert!(error.contains("1 of 1 rows of model 'm'"), "{error}");
}

/// A repaired row must not hide one that went bad in the same run.
#[tokio::test]
async fn an_append_counts_the_new_bad_rows_next_to_a_repaired_one() {
    let header = "-- pqflow: on_schema_change=append_new_columns\n";
    let timed = APPEND.replace("ts FROM", "ts, now() AS built_at FROM");
    let wider = timed.replace("built_at FROM", "built_at, id * 10 AS ten FROM");
    let config = format!("{CHECKS}[models.m]\nmax_quarantined = 1\n");
    for shop in Shop::both(&format!("{header}{timed}"), &config) {
        let good = "(1, 5.0, 'ok', 1)";
        shop.source(&format!("{good}, (2, NULL, 'ok', 2)")).await;
        shop.run().await;
        let two = "(3, NULL, 'ok', 3), (4, NULL, 'ok', 4)";
        shop.source(&format!("{good}, (2, 3.0, 'ok', 2), {two}"))
            .await;
        let error = shop.error().await;
        assert!(error.contains("2 of 3 rows of model 'm'"), "{error}");
        assert_eq!(shop.bad().await, ["2|amount not_null"]);
        // The same row twice is one more than before.
        let same = "(2, NULL, 'ok', 2)";
        shop.source(&format!("{good}, {same}, {same}, {same}"))
            .await;
        let error = shop.error().await;
        assert!(error.contains("2 of 2 rows of model 'm'"), "{error}");
        // A bad row that is there already isn't new, whatever its other columns have now.
        shop.model(&format!("{header}{wider}"));
        shop.source(&format!("{good}, {same}, (3, NULL, 'ok', 3)"))
            .await;
        shop.run().await;
        let bad = ["2|amount not_null", "3|amount not_null"];
        assert_eq!(shop.bad().await, bad);
    }
}

/// With a day per run, a run doesn't read the rows of the one before again, not even those that
/// are newer than what the output has.
#[tokio::test]
async fn an_append_keeps_the_bad_rows_of_another_day() {
    let day = "FROM src WHERE CAST(ts AS DATE) = CAST($day AS DATE)";
    let model = APPEND.replace("FROM src", day);
    let model = format!("-- pqflow: on_vars_change=append\n{model}");
    // Day 1 of the source is the second of January.
    let config = |day: u32| format!("[vars]\nday = \"1970-01-{:02}\"\n{CHECKS}", day + 1);
    for shop in Shop::both(&model, &config(1)) {
        shop.source(
            "(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2), (3, NULL, 'ok', 2), (4, NULL, 'ok', 3)",
        )
        .await;
        for (day, bad) in [
            (1, vec![]),
            (2, vec!["2", "3"]),
            (3, vec!["2", "3", "4"]),
            // Nothing of this day is good, so the output is as it was the time before.
            (3, vec!["2", "3", "4"]),
        ] {
            shop.config(&config(day));
            shop.run().await;
            let bad: Vec<_> = bad
                .iter()
                .map(|id| format!("{id}|amount not_null"))
                .collect();
            assert_eq!(shop.bad().await, bad, "day {day}");
        }
        // One of the second day is good now, and the other is there once.
        shop.source("(2, 3.0, 'ok', 2), (3, NULL, 'ok', 2)").await;
        shop.config(&config(2));
        shop.run().await;
        assert_eq!(shop.good().await, ["1", "2"]);
        assert_eq!(shop.bad().await, ["3|amount not_null", "4|amount not_null"]);
        shop.source("(4, 1.0, 'ok', 3)").await;
        shop.config(&config(3));
        shop.run().await;
        assert_eq!(shop.good().await, ["1", "2", "4"]);
        assert_eq!(shop.bad().await, ["3|amount not_null"]);
    }
}

#[tokio::test]
async fn an_append_may_have_only_bad_rows() {
    let shop = Shop::local(APPEND, CHECKS);
    shop.source("(1, 5.0, 'ok', 1)").await;
    shop.run().await;
    shop.source("(1, 5.0, 'ok', 1), (2, NULL, 'ok', 2)").await;
    shop.run().await;
    assert_eq!(shop.good().await, ["1"]);
    assert_eq!(shop.bad().await, ["2|amount not_null"]);
}

#[tokio::test]
async fn what_reads_the_model_gets_only_the_good_rows() {
    let publish = "[models.m]\npublish = { type = \"file\", path = \"exports/m.csv\" }\n";
    let shop = Shop::local(TABLE, &format!("{CHECKS}{publish}"));
    let total = "SELECT COUNT(*) AS n, SUM(amount) AS amount FROM m";
    shop.project.write("models/total.sql", total);
    shop.source(MIXED).await;
    let options = RunOptions {
        test: true,
        ..RunOptions::default()
    };
    shop.run_with(options).await.unwrap();
    assert_eq!(shop.query("SELECT * FROM total").await, ["3|12.0"]);
    let csv = std::fs::read_to_string(shop.project.path().join("exports/m.csv")).unwrap();
    assert_eq!(csv.lines().count(), 4, "{csv}");
}

#[tokio::test]
async fn a_bad_row_that_is_in_the_output_already_is_an_error_of_test() {
    let shop = Shop::local(APPEND, "");
    shop.source("(1, NULL, 'ok', 1), (2, 1.0, 'ok', 2)").await;
    shop.run().await;
    shop.config(CHECKS);
    shop.run().await;
    assert_eq!(shop.good().await, ["1", "2"]);
    let loaded = load_project(shop.project.path()).unwrap();
    let outcomes = checks::run(&Work::on(&loaded)).await.unwrap();
    let failed: Vec<_> = outcomes.iter().filter(|o| !o.passed()).collect();
    assert_eq!(failed.len(), 1);
    assert!(!failed[0].is_warning());
}

#[tokio::test]
async fn a_run_says_how_many_rows_are_in_quarantine_also_when_it_skips_the_model() {
    let shop = Shop::local(TABLE, CHECKS);
    shop.source(MIXED).await;
    let line = "⚠ m  3 rows in quarantine: amount not_null 2, amount range 1, \
                status accepted_values 1";
    let first = said(&shop).await;
    assert!(first.iter().any(|l| l == line), "{first:?}");
    let second = said(&shop).await;
    assert!(second.iter().any(|l| l == "- m  up to date"), "{second:?}");
    assert!(second.iter().any(|l| l == line), "{second:?}");
    let options = || RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let (records, _) = shop.recorded(options()).await;
    assert_eq!(records[0].status, ModelStatus::Skipped);
    assert_eq!(records[0].quarantined, Some(3));
    shop.source("(1, 5.0, 'ok', 1)").await;
    let (records, _) = shop.recorded(options()).await;
    assert_eq!(records[0].quarantined, Some(0));
    let none = said(&shop).await;
    assert!(!none.iter().any(|l| l.contains("quarantine")), "{none:?}");
}

#[tokio::test]
async fn the_total_of_an_append_has_the_rows_of_all_runs() {
    let shop = Shop::local(APPEND, CHECKS);
    let first = "(1, NULL, 'lost', 1), (2, 1.0, 'ok', 2)";
    shop.source(first).await;
    shop.run().await;
    shop.source(&format!("{first}, (3, NULL, 'ok', 3)")).await;
    let line = "⚠ m  2 rows in quarantine: amount not_null 2, status accepted_values 1";
    let said = said(&shop).await;
    assert!(said.iter().any(|l| l == line), "{said:?}");
}

#[tokio::test]
async fn an_event_is_sent_also_without_a_bad_row() {
    let shop = Shop::local(TABLE, CHECKS);
    shop.source("(1, 5.0, 'ok', 1)").await;
    let sent = Arc::new(Mutex::new(Vec::new()));
    let to = sent.clone();
    let options = RunOptions {
        events: Events::to(move |event| to.lock().unwrap().push(event)),
        ..RunOptions::default()
    };
    shop.run_with(options).await.unwrap();
    let sent = std::mem::take(&mut *sent.lock().unwrap());
    let is_it = |e: &&Event| matches!(e, Event::Quarantined { model, rows: 0, .. } if model == "m");
    assert_eq!(sent.iter().filter(is_it).count(), 1);
    assert!(shop.bad().await.is_empty());
}

#[tokio::test]
async fn without_the_last_check_the_file_goes() {
    for (model, warns) in [(TABLE, false), (APPEND, true)] {
        for shop in Shop::both(model, CHECKS) {
            shop.source("(1, NULL, 'ok', 1), (2, 1.0, 'ok', 2)").await;
            shop.run().await;
            shop.config("");
            assert_eq!(shop.bad().await.len(), 1, "until the next build");
            let said = said(&shop).await;
            let warned = said.iter().any(|l| l.contains("1 rows in quarantine were"));
            assert_eq!(warned, warns, "{said:?}");
            let error = shop.try_query("SELECT * FROM quarantine.m").await;
            let error = format!("{:#}", error.unwrap_err());
            assert!(error.contains("none of its checks in [tests.m]"), "{error}");
            let good: &[&str] = if warns { &["2"] } else { &["1", "2"] };
            assert_eq!(shop.good().await, good);
        }
    }
}

#[tokio::test]
async fn a_model_that_becomes_a_view_has_no_quarantine() {
    let shop = Shop::local(TABLE, CHECKS);
    shop.source("(1, NULL, 'ok', 1), (2, 1.0, 'ok', 2)").await;
    shop.run().await;
    shop.config("");
    shop.model(&format!("-- pqflow: materialized=view\n{TABLE}"));
    shop.run().await;
    let file = shop.project.path().join("out/.quarantine/m.parquet");
    assert!(!file.exists());
}

#[tokio::test]
async fn a_changed_check_builds_the_table_again() {
    let shop = Shop::local(TABLE, CHECKS);
    shop.source("(1, 5.0, 'ok', 1), (2, 6.0, 'ok', 2)").await;
    said(&shop).await;
    assert_eq!(shop.good().await, ["1", "2"]);
    shop.config(&CHECKS.replace("min = 0", "min = 6"));
    said(&shop).await;
    assert_eq!(shop.good().await, ["2"]);
    // The limit says nothing about the rows.
    let config = CHECKS.replace("min = 0", "min = 6") + "[models.m]\nmax_quarantined = 9\n";
    shop.config(&config);
    let said = said(&shop).await;
    assert!(said.iter().any(|l| l == "- m  up to date"), "{said:?}");
}

#[tokio::test]
async fn a_query_names_what_is_missing() {
    let shop = Shop::local(TABLE, CHECKS);
    shop.source("(1, 5.0, 'ok', 1)").await;
    let error = async |sql: &str| format!("{:#}", shop.try_query(sql).await.unwrap_err());
    let unbuilt = error("SELECT * FROM quarantine.m").await;
    assert!(
        unbuilt.contains("model 'm' has not been built"),
        "{unbuilt}"
    );
    let unknown = error("SELECT * FROM quarantine.src").await;
    assert!(unknown.contains("'src' is not a model"), "{unknown}");
    let loaded = load_project(shop.project.path()).unwrap();
    let old = as_of::query_as_of(&Work::on(&loaded), "1", "SELECT * FROM quarantine.m").await;
    let old = format!("{:#}", old.err().unwrap());
    assert!(old.contains("without --as-of"), "{old}");
}

#[tokio::test]
async fn a_check_of_a_missing_column_and_a_taken_name_are_errors() {
    let shop = Shop::local("SELECT id, status FROM src", CHECKS);
    shop.source(MIXED).await;
    let error = shop.error().await;
    let text = "[tests.m] has a check of 'amount', which is not one of the model's columns";
    assert!(error.contains(text), "{error}");
    shop.model("SELECT *, 1 AS quarantine_checks FROM src");
    let error = shop.error().await;
    assert!(
        error.contains("a column named 'quarantine_checks'"),
        "{error}"
    );
}

#[test]
fn what_can_not_have_the_severity_says_what_to_do() {
    let on = |table: &str, column: &str, check: &str| {
        format!("[tests.{table}]\n{column} = [{{ check = {check}, severity = \"quarantine\" }}]\n")
    };
    let error = |model: &str, config: &str| Shop::local(model, config).loading_error();
    let incremental = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
    let relationship = "{ relationships = { table = \"src\", column = \"id\" } }";
    let null = "\"not_null\"";
    for (header, table, check, expected) in [
        ("", "m", "\"unique\"", "a unique_key keeps the newest"),
        ("", "m", relationship, "join that table in the model's SQL"),
        ("", "src", null, "'src' is a source"),
        ("", "gone", null, "'gone' is neither a model nor a source"),
        ("-- pqflow: materialized=view\n", "m", null, "'m' is a view"),
        ("unique_key=id", "m", null, "model 'm' sets unique_key"),
        ("lookback=3 days", "m", null, "model 'm' sets lookback"),
        (
            "partition_by=d\n-- pqflow: refresh=[{ within = \"3 days\", every = \"run\" }]",
            "m",
            null,
            "model 'm' sets refresh",
        ),
    ] {
        let header = match header.contains('=') && !header.starts_with("--") {
            true => format!("{incremental}-- pqflow: {header}\n"),
            false => header.to_string(),
        };
        let error = error(&format!("{header}{TABLE}"), &on(table, "id", check));
        let start = format!("{table}.id: ");
        assert!(
            error.contains(&start) && error.contains(expected),
            "{error}"
        );
        assert!(
            error.contains("can't have severity = \"quarantine\""),
            "{error}"
        );
    }
    let limit = "[models.m]\nmax_quarantined = 5\n";
    let alone = error(TABLE, limit);
    assert!(alone.contains("none of its checks in [tests.m]"), "{alone}");
    for bad in ["\"5\"", "-1", "\"101%\"", "1.5", "true"] {
        let config = format!("{CHECKS}[models.m]\nmax_quarantined = {bad}\n");
        let error = error(TABLE, &config);
        assert!(
            error.contains("model 'm': max_quarantined must be"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn a_source_in_the_quarantine_directory_stops_the_run() {
    let shop = Shop::local(TABLE, "");
    shop.project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"out/.quarantine/m.parquet\"\n",
    );
    let error = shop.error().await;
    assert!(error.contains("the rows in quarantine"), "{error}");
}

#[tokio::test]
async fn the_catalog_has_the_severity_and_the_limit() {
    let config = format!("{CHECKS}[models.m]\nmax_quarantined = \"5%\"\n");
    let shop = Shop::local(TABLE, &config);
    shop.source(MIXED).await;
    let loaded = load_project(shop.project.path()).unwrap();
    let json = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
    assert!(json.contains("\"severity\": \"quarantine\""), "{json}");
    assert!(json.contains("\"max_quarantined\": \"5%\""), "{json}");
}

/// The `n` of a built file, in the order of its rows.
fn in_file_order(shop: &Shop) -> Vec<i64> {
    let file = std::fs::File::open(shop.project.path().join("out/m.parquet")).unwrap();
    let batches = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let batches = batches.build().unwrap().map(|batch| {
        let batch = batch.unwrap();
        let n = batch.column_by_name("n").unwrap();
        n.as_primitive::<Int64Type>().values().to_vec()
    });
    batches.flatten().collect()
}

// On several threads, as a run is: on one, rows of several partitions come in order by luck.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_by_stays_on_several_threads() {
    let shop = Shop::local("SELECT 1 AS n", "");
    // DataFusion can read each row group in a partition of its own.
    let rows = "SELECT (value * 7919) % 400009 AS n, md5(CAST(value AS VARCHAR)) AS text \
                FROM range(0, 400000)";
    shop.source_in_groups(rows, 20_000).await;
    let check =
        "[tests.m]\nn = [{ check = { range = { min = 1000 } }, severity = \"quarantine\" }]\n";
    for order in ["n", "n DESC LIMIT 300000"] {
        shop.model(&format!("SELECT n, text FROM src ORDER BY {order}"));
        shop.config("");
        shop.run().await;
        let mut good = in_file_order(&shop);
        good.retain(|n| *n >= 1000);
        shop.config(check);
        shop.run().await;
        assert!(
            in_file_order(&shop) == good,
            "the order differs with ORDER BY {order}"
        );
    }
}
