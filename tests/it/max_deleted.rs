//! `max_deleted`: how many rows a run may delete because the SELECT doesn't have them any more.

use crate::common::TempProject;
use crate::merge::{
    project, rows, run, run_full, run_with, t, write_src, INCREMENTAL, KEY, SELECT,
};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::runner::RunOptions;
use pqflow::internals::{load_project, Work};

const MISSING: &str = "-- pqflow: delete_missing=true\n";
const HISTORY: &str = "-- pqflow: keep_history=true\n";
const LOOKBACK: &str = "-- pqflow: partition_by=day\n-- pqflow: lookback=\"10 days\"\n";
const REFRESH: &str = "-- pqflow: partition_by=day\n\
                       -- pqflow: refresh=[{ within = \"10 days\", every = \"run\" }]\n";
const BY_DAY: &str = "SELECT id, ts, CAST(ts AS DATE) AS day FROM src";

fn max(limit: &str) -> String {
    format!("-- pqflow: max_deleted={limit}\n")
}

/// Rows with these ids, each on the day of January 2026 with its number.
fn ids(ids: impl IntoIterator<Item = u32>) -> Vec<String> {
    let row = |id: u32| t(&id.to_string(), "a", id, "x");
    ids.into_iter().map(row).collect()
}

async fn error(p: &TempProject) -> String {
    format!("{:#}", run(p).await.unwrap_err())
}

/// How many rows of the output meet `condition`.
async fn count(p: &TempProject, condition: &str) -> i64 {
    let ctx = SessionContext::new();
    let dir = format!("{}/", p.path().join("out/m").display());
    let options = ParquetReadOptions::default();
    ctx.register_parquet("o", &dir, options).await.unwrap();
    let sql = format!("SELECT count(*) FROM o WHERE {condition}");
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

#[test]
fn it_is_a_number_or_a_share_and_needs_something_that_deletes() {
    let merge = format!("{INCREMENTAL}{KEY}");
    for (settings, expected) in [
        (
            format!("{merge}{MISSING}{}", max("half")),
            "model 'm': max_deleted must be a number of rows or a share such as \"5%\", got 'half'",
        ),
        (
            format!("{merge}{}", max("20%")),
            "model 'm' sets max_deleted, but none of delete_missing, lookback and refresh",
        ),
        (
            format!("{merge}-- pqflow: delete_missing=false\n{}", max("20%")),
            "model 'm' sets max_deleted, but none of delete_missing, lookback and refresh",
        ),
    ] {
        let p = TempProject::new();
        p.write("pqflow.toml", "[sources]\nsrc = \"src.parquet\"\n");
        p.write("models/m.sql", &format!("{settings}{SELECT}"));
        let error = format!("{:#}", load_project(p.path()).err().unwrap());
        assert!(error.contains(expected), "{error}");
    }
}

#[tokio::test]
async fn half_a_delivery_fails_and_keeps_the_output() {
    for (limit, shown) in [("20%", "20%"), ("6", "6")] {
        let sql = format!("{INCREMENTAL}{KEY}{MISSING}{}{SELECT}", max(limit));
        let p = project(&sql, &ids(1..=10)).await;
        run(&p).await.unwrap();
        write_src(&p, &ids(1..=3)).await;
        let error = error(&p).await;
        for part in [
            "7 of 10 rows of model 'm'".to_string(),
            format!("max_deleted = {shown} allows"),
            "--full-refresh".to_string(),
        ] {
            assert!(error.contains(&part), "{part}: {error}");
        }
        assert_eq!(rows(&p, false).await.len(), 10);

        run_full(&p).await.unwrap();
        assert_eq!(rows(&p, false).await.len(), 3, "the way out");
    }
}

#[tokio::test]
async fn what_the_limit_allows_is_deleted() {
    let sql = format!("{INCREMENTAL}{KEY}{MISSING}{}{SELECT}", max("20%"));
    let p = project(&sql, &ids(1..=10)).await;
    run(&p).await.unwrap();
    // The changed and the new rows don't count.
    let mut source = ids(3..=9);
    source.push(t("10", "a", 11, "changed"));
    source.push(t("11", "a", 12, "new"));
    write_src(&p, &source).await;
    run(&p).await.unwrap();
    assert_eq!(rows(&p, false).await.len(), 9);
}

/// A source that marks its rows as deleted has sent them, so it isn't half a delivery.
#[tokio::test]
async fn rows_that_say_they_were_deleted_do_not_count() {
    let when = "-- pqflow: delete_when=\"val = 'gone'\"\n";
    let sql = format!("{INCREMENTAL}{KEY}{MISSING}{when}{}{SELECT}", max("0"));
    let p = project(&sql, &ids(1..=3)).await;
    run(&p).await.unwrap();
    let gone = [
        t("1", "a", 4, "gone"),
        t("2", "a", 4, "gone"),
        t("3", "a", 3, "x"),
    ];
    write_src(&p, &gone).await;
    run(&p).await.unwrap();
    assert_eq!(rows(&p, false).await, ["3|a|x"]);
}

#[tokio::test]
async fn a_history_ends_no_more_versions_than_allowed() {
    let sql = format!("{INCREMENTAL}{KEY}{HISTORY}{MISSING}{}{SELECT}", max("50%"));
    let p = project(&sql, &ids(1..=10)).await;
    run(&p).await.unwrap();
    write_src(&p, &ids(1..=3)).await;
    let error = error(&p).await;
    assert!(error.contains("7 of 10 rows of model 'm'"), "{error}");
    assert_eq!(count(&p, "valid_to IS NULL").await, 10);

    write_src(&p, &ids(1..=5)).await;
    run(&p).await.unwrap();
    assert_eq!(count(&p, "valid_to IS NULL").await, 5);
    // Those that ended before are no part of the share: 3 of 5 are more than half.
    write_src(&p, &ids(1..=2)).await;
    assert!(run(&p).await.is_err());
    run_full(&p).await.unwrap();
    assert_eq!(count(&p, "valid_to IS NULL").await, 2);
}

#[tokio::test]
async fn a_window_loses_no_more_rows_than_allowed() {
    for kind in [LOOKBACK, REFRESH] {
        let sql = format!("{INCREMENTAL}{kind}{}{BY_DAY}", max("50%"));
        // Two rows a day. The first days are older than the window, so they are no part of it.
        let twice = |days: std::ops::RangeInclusive<u32>| {
            let row = |day: u32, n: u32| t(&(day * 10 + n).to_string(), "a", day, "x");
            days.flat_map(|day| [row(day, 0), row(day, 1)])
                .collect::<Vec<_>>()
        };
        let p = project(&sql, &twice(1..=20)).await;
        run(&p).await.unwrap();
        write_src(&p, &twice(1..=13)).await;
        let error = error(&p).await;
        for part in ["14 of 22 rows of model 'm'", "max_deleted = 50% allows"] {
            assert!(error.contains(part), "{kind}{part}: {error}");
        }
        assert_eq!(count(&p, "true").await, 40, "{kind}");

        // Half of each day is lost: no partition goes, but as many rows.
        let half: Vec<String> = twice(1..=20).into_iter().step_by(2).collect();
        write_src(&p, &half[..18]).await;
        assert!(run(&p).await.is_err(), "{kind}");
        write_src(&p, &half).await;
        run(&p).await.unwrap();
        assert_eq!(
            count(&p, "ts >= TIMESTAMP '2026-01-10 00:00:00'").await,
            11,
            "{kind}"
        );
    }
}

#[tokio::test]
async fn a_lookback_without_any_rows_fails_unless_the_limit_allows_it() {
    let nothing = |limit: &str| format!("{INCREMENTAL}{LOOKBACK}{limit}{BY_DAY} WHERE id > 100");
    let p = project(&format!("{INCREMENTAL}{LOOKBACK}{BY_DAY}"), &ids(1..=3)).await;
    run(&p).await.unwrap();
    p.write("models/m.sql", &nothing(""));
    let error = error(&p).await;
    for part in [
        "the SELECT of model 'm' has no rows",
        "max_deleted = \"100%\"",
    ] {
        assert!(error.contains(part), "{error}");
    }
    assert_eq!(count(&p, "true").await, 3);

    p.write("models/m.sql", &nothing(&max("100%")));
    run(&p).await.unwrap();
    assert!(!p.path().join("out/m/day=2026-01-01").exists());
}

/// Its older rows show that the source is there.
#[tokio::test]
async fn a_lookback_that_only_lost_its_window_goes_on_as_before() {
    let sql = format!("{INCREMENTAL}{LOOKBACK}{BY_DAY}").replace("10 days", "1 day");
    let p = project(&sql, &ids(1..=5)).await;
    run(&p).await.unwrap();
    write_src(&p, &ids(1..=3)).await;
    run(&p).await.unwrap();
    assert_eq!(count(&p, "true").await, 3);
}

#[tokio::test]
async fn the_catalog_has_it_and_a_new_limit_builds_nothing() {
    let sql = format!("{INCREMENTAL}{KEY}{MISSING}{SELECT}");
    let p = project(&sql, &ids(1..=3)).await;
    let config = |limit: &str| {
        let text = "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n";
        p.write(
            "pqflow.toml",
            &format!("{text}[models.m]\nmax_deleted = {limit}\n"),
        );
    };
    config("\"20%\"");
    run(&p).await.unwrap();
    config("5");
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    assert!(run_with(&p, &options).await.unwrap().is_empty());
    let loaded = load_project(p.path()).unwrap();
    let json = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
    assert!(json.contains("\"max_deleted\": \"5\""), "{json}");
}
