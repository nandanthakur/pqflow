//! `on_vars_change`: whether a new value of a variable rebuilds an incremental model, which is
//! the default and gives a warning, or adds to it.

use crate::changed_sql::run;
use crate::common::TempProject;
use datafusion::prelude::*;

const DAYS: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=day\n";
const APPEND: &str = "-- pqflow: on_vars_change=append\n";
const STOCK: &str = "SELECT CAST($today AS DATE) AS day, sku, pieces FROM stock";
const NONE: [String; 0] = [];

/// A project whose source has only today's stock, and the date from outside.
fn project(models: &[(&str, &str)]) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nstock = \"data/stock.csv\"\n\
         [vars]\ntoday = \"2026-01-01\"\n",
    );
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    p
}

/// Run with another stock on `day`; the warnings.
fn on_day(p: &TempProject, day: u32, pieces: u32, more: &[&str]) -> Vec<String> {
    p.write("data/stock.csv", &format!("sku,pieces\nA,{pieces}\n"));
    let today = format!("today=2026-01-{day:02}");
    let args = [&["--vars", today.as_str()], more].concat();
    let (ok, warnings, stderr) = run(p, &args);
    assert!(ok, "{stderr}");
    warnings
}

/// `day|pieces` of each row of a model's output.
async fn rows(p: &TempProject, model: &str) -> Vec<String> {
    let ctx = SessionContext::new();
    let dir = p.path().join("out").join(model);
    let options = ParquetReadOptions::default();
    let df = ctx.read_parquet(dir.to_str().unwrap(), options).await;
    ctx.register_table("t", df.unwrap().into_view()).unwrap();
    let sql = "SELECT concat(date_part('day', day), '|', pieces) FROM t ORDER BY day, pieces";
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches);
    let text = text.unwrap().to_string();
    let lines = text.lines().skip(3).filter(|l| l.starts_with("| "));
    lines
        .map(|l| l.trim_matches(['|', ' ']).to_string())
        .collect()
}

/// The case of issue 325.
#[tokio::test]
async fn a_new_value_adds_a_day() {
    let p = project(&[("days", &format!("{DAYS}{APPEND}{STOCK}"))]);
    assert_eq!(on_day(&p, 1, 5, &[]), NONE);
    assert_eq!(on_day(&p, 2, 3, &[]), NONE);
    assert_eq!(rows(&p, "days").await, ["1|5", "2|3"]);
    assert_eq!(on_day(&p, 2, 3, &[]), NONE);
    assert_eq!(rows(&p, "days").await, ["1|5", "2|3"], "the same day again");
    // It is newer than no row, so it needs `late` to be added.
    on_day(&p, 1, 9, &[]);
    assert_eq!(rows(&p, "days").await, ["1|5", "2|3"], "an earlier day");
    on_day(&p, 3, 7, &["--full-refresh"]);
    assert_eq!(rows(&p, "days").await, ["3|7"]);
}

#[tokio::test]
async fn without_it_a_new_value_rebuilds_and_says_so() {
    for setting in ["", "-- pqflow: on_vars_change=rebuild\n"] {
        let p = project(&[("days", &format!("{DAYS}{setting}{STOCK}"))]);
        assert_eq!(on_day(&p, 1, 5, &[]), NONE, "nothing to lose yet");
        let warnings = on_day(&p, 2, 3, &[]);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        let expected = "variable 'today' of model 'days' has changed, so its output was rebuilt";
        assert!(warnings[0].starts_with(expected), "{warnings:?}");
        assert_eq!(rows(&p, "days").await, ["2|3"]);
        assert_eq!(on_day(&p, 2, 3, &[]), NONE, "once");
        assert_eq!(on_day(&p, 3, 7, &["--full-refresh"]), NONE, "asked for");
        std::fs::remove_dir_all(p.path().join("out/days")).unwrap();
        assert_eq!(on_day(&p, 4, 2, &[]), NONE, "nothing left to lose");
    }
}

#[tokio::test]
async fn a_model_that_reads_a_rebuilt_table_adds_too() {
    let read = "SELECT * FROM stock_today";
    let p = project(&[
        ("stock_today", STOCK),
        ("days", &format!("{DAYS}{APPEND}{read}")),
        ("rebuilt", &format!("{DAYS}{read}")),
    ]);
    assert_eq!(on_day(&p, 1, 5, &[]), NONE);
    let warnings = on_day(&p, 2, 3, &[]);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let expected = "model 'rebuilt' reads a table that was rebuilt for a changed variable, so";
    assert!(warnings[0].starts_with(expected), "{warnings:?}");
    assert_eq!(rows(&p, "days").await, ["1|5", "2|3"]);
    assert_eq!(rows(&p, "rebuilt").await, ["2|3"]);
}

/// The table is built by another run than the model that reads it.
#[tokio::test]
async fn it_adds_in_the_run_after_the_table_too() {
    let p = project(&[
        ("stock_today", STOCK),
        ("days", &format!("{DAYS}{APPEND}SELECT * FROM stock_today")),
    ]);
    on_day(&p, 1, 5, &[]);
    on_day(&p, 2, 3, &["--select", "stock_today"]);
    assert_eq!(rows(&p, "days").await, ["1|5"]);
    assert_eq!(on_day(&p, 2, 3, &[]), NONE);
    assert_eq!(rows(&p, "days").await, ["1|5", "2|3"]);
}

/// A reader keeps what it has too: the model that it reads lost nothing.
#[tokio::test]
async fn an_incremental_reader_does_not_start_again() {
    let reader = format!("{DAYS}SELECT * FROM days");
    let p = project(&[
        ("days", &format!("{DAYS}{APPEND}{STOCK}")),
        ("reader", &reader),
    ]);
    on_day(&p, 1, 5, &[]);
    assert_eq!(on_day(&p, 2, 3, &[]), NONE);
    assert_eq!(rows(&p, "reader").await, ["1|5", "2|3"]);
}

/// With a key, a day can be run again, and with `late` also one that was missed.
#[tokio::test]
async fn a_missed_day_is_added_later_under_its_own_date() {
    let key = "-- pqflow: unique_key=day,sku\n-- pqflow: late=30 days\n";
    let p = project(&[("days", &format!("{DAYS}{key}{APPEND}{STOCK}"))]);
    on_day(&p, 1, 5, &[]);
    on_day(&p, 3, 4, &[]);
    assert_eq!(on_day(&p, 2, 3, &[]), NONE);
    assert_eq!(rows(&p, "days").await, ["1|5", "2|3", "3|4"]);
    on_day(&p, 3, 6, &[]);
    assert_eq!(rows(&p, "days").await, ["1|5", "2|3", "3|6"]);
}

#[test]
fn it_needs_a_model_that_can_lose_rows() {
    let refresh = "-- pqflow: partition_by=day\n\
                   -- pqflow: refresh=[{ within = \"3 days\", every = \"run\" }]\n";
    for (header, expected) in [
        (
            APPEND.to_string(),
            "model 'm' sets on_vars_change but is not materialized = incremental",
        ),
        (
            format!("{DAYS}{refresh}{APPEND}"),
            "model 'm' sets on_vars_change and refresh",
        ),
    ] {
        let p = project(&[("m", &format!("{header}{STOCK}"))]);
        let error = pqflow::internals::load_project(p.path()).err().unwrap();
        assert!(format!("{error:#}").contains(expected), "{error:#}");
    }
}

/// The example of "A day per run" in `docs/models.md`, with the key that its list proposes.
#[tokio::test]
async fn the_key_of_the_documentation_replaces_a_day() {
    let docs = concat!(env!("CARGO_MANIFEST_DIR"), "/docs/models.md");
    let docs = std::fs::read_to_string(docs).unwrap();
    let (_, section) = docs
        .split_once("### A day per run: `on_vars_change`")
        .unwrap();
    let (_, example) = section.split_once("```sql\n").unwrap();
    let (example, rest) = example.split_once("```").unwrap();
    let (_, key) = rest
        .split_once("(#merging-changed-rows-unique_key)`")
        .unwrap();
    let (key, _) = key.split_once('`').unwrap();
    let p = project(&[("m", &format!("-- pqflow: unique_key{key}\n{example}"))]);
    on_day(&p, 1, 5, &[]);
    on_day(&p, 2, 6, &[]);
    on_day(&p, 2, 7, &["--full"]);
    assert_eq!(rows(&p, "m").await, ["1|5", "2|7"]);
}

#[test]
fn a_key_of_two_columns_in_quotes_says_how_to_write_it() {
    let p = project(&[(
        "m",
        &format!("{DAYS}-- pqflow: unique_key=\"day, sku\"\n{STOCK}"),
    )]);
    std::fs::write(p.path().join("data/stock.csv"), "sku,pieces\nA,1\n").unwrap();
    let (ok, _, error) = run(&p, &["--vars", "today=2026-01-01"]);
    assert!(!ok);
    let expected =
        "uses unique_key 'day, sku', which is not one of its columns (day, sku, pieces); \
                    for several columns write [\"day\", \"sku\"]";
    assert!(error.contains(expected), "{error}");
}
