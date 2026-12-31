//! `severity = "quarantine"` for the models that replace some of their rows: `lookback` and
//! `refresh`. Which bad rows a run replaces, and which stay. Locally and in an in-memory object
//! store.

use crate::common::shop::Shop;
use pqflow::internals::remote_output::Stop;
use pqflow::internals::runner::RunOptions;

const CHECKS: &str = "[tests.m]\n\
    amount = [{ check = \"not_null\", severity = \"quarantine\" }]\n\
    day = [{ check = \"not_null\", severity = \"quarantine\" }]\n";

/// A model with a partition for each day, and none for a row with the status `lost`.
fn by_day(settings: &str) -> String {
    format!(
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         -- pqflow: partition_by=day\n-- pqflow: {settings}\n\
         SELECT id, amount, status, ts, \
         CASE WHEN status = 'lost' THEN NULL ELSE CAST(ts AS DATE) END AS day FROM src"
    )
}

const LOOKBACK: &str = "lookback=1 day";
/// The two newest days on every run, and the two before once a week.
const REFRESH: &str = "refresh=[{ within = \"1 day\", every = \"run\" }, \
                       { within = \"3 days\", every = \"7 days\" }]";

fn frozen_too() -> RunOptions<'static> {
    RunOptions {
        include_frozen: true,
        ..RunOptions::default()
    }
}

#[tokio::test]
async fn a_window_replaces_only_its_own_bad_rows() {
    for settings in [LOOKBACK, REFRESH] {
        for shop in Shop::both(&by_day(settings), CHECKS) {
            shop.source(
                "(1, 1.0, 'ok', 1), (2, NULL, 'ok', 1), (9, 1.0, 'ok', 9), \
                 (10, 1.0, 'ok', 10), (11, NULL, 'ok', 10)",
            )
            .await;
            shop.run().await;
            assert_eq!(shop.good().await, ["1", "9", "10"]);
            let both = ["2|amount not_null", "11|amount not_null"];
            assert_eq!(shop.bad().await, both, "{settings}");

            shop.run().await;
            assert_eq!(shop.bad().await, both, "{settings}: read again, not added");

            shop.source(
                "(1, 1.0, 'ok', 1), (2, 2.0, 'ok', 1), (9, 1.0, 'ok', 9), \
                 (10, 1.0, 'ok', 10), (11, 2.0, 'ok', 10)",
            )
            .await;
            shop.run().await;
            assert_eq!(shop.bad().await, both[..1], "{settings}");
            let amounts = shop.query("SELECT id FROM m WHERE amount = 2").await;
            assert_eq!(amounts, ["11"], "{settings}");
        }
    }
}

#[tokio::test]
async fn a_frozen_partition_keeps_its_bad_rows_until_it_is_computed_again() {
    for shop in Shop::both(&by_day(REFRESH), CHECKS) {
        shop.source("(1, 1.0, 'ok', 1), (2, NULL, 'ok', 1), (10, 1.0, 'ok', 10)")
            .await;
        shop.run().await;
        shop.source("(1, 1.0, 'ok', 1), (2, 2.0, 'ok', 1), (10, 1.0, 'ok', 10)")
            .await;
        shop.run().await;
        assert_eq!(shop.bad().await, ["2|amount not_null"]);
        shop.run_with(frozen_too()).await.unwrap();
        assert!(shop.bad().await.is_empty());
        assert_eq!(shop.good().await, ["1", "2", "10"]);
    }
}

#[tokio::test]
async fn a_partition_of_only_bad_rows_goes_and_comes_back() {
    for settings in [LOOKBACK, REFRESH] {
        for shop in Shop::both(&by_day(settings), CHECKS) {
            shop.source("(1, 1.0, 'ok', 1), (2, 1.0, 'ok', 2), (3, 1.0, 'ok', 3)")
                .await;
            shop.run().await;
            shop.source("(1, 1.0, 'ok', 1), (2, NULL, 'ok', 2), (3, 1.0, 'ok', 3)")
                .await;
            shop.run().await;
            assert_eq!(shop.good().await, ["1", "3"], "{settings}");
            assert_eq!(shop.bad().await, ["2|amount not_null"], "{settings}");
            shop.source("(1, 1.0, 'ok', 1), (2, 1.0, 'ok', 2), (3, 1.0, 'ok', 3)")
                .await;
            shop.run().await;
            assert_eq!(shop.good().await, ["1", "2", "3"], "{settings}");
            assert!(shop.bad().await.is_empty(), "{settings}");
        }
    }
}

#[tokio::test]
async fn a_window_of_only_bad_rows_changes_nothing() {
    for settings in [LOOKBACK, REFRESH] {
        for shop in Shop::both(&by_day(settings), CHECKS) {
            shop.source("(1, 1.0, 'ok', 1), (2, 1.0, 'ok', 2), (3, NULL, 'ok', 2)")
                .await;
            shop.run().await;
            shop.source(
                "(1, CAST(NULL AS DOUBLE), 'ok', 1), (2, NULL, 'ok', 2), (4, NULL, 'ok', 2)",
            )
            .await;
            let error = shop.error().await;
            let expected = "every row of model 'm' would go into quarantine";
            assert!(error.contains(expected), "{error}");
            assert_eq!(shop.good().await, ["1", "2"], "{settings}");
            assert_eq!(shop.bad().await, ["3|amount not_null"], "{settings}");
        }
    }
}

#[tokio::test]
async fn a_row_without_a_date_goes_into_quarantine() {
    for settings in [LOOKBACK, REFRESH] {
        for shop in Shop::both(&by_day(settings), CHECKS) {
            shop.source("(1, 1.0, 'ok', 1), (2, 1.0, 'lost', 1)").await;
            for run in 1..4 {
                shop.run().await;
                assert_eq!(shop.good().await, ["1"], "{settings}, run {run}");
                assert_eq!(
                    shop.bad().await,
                    ["2|day not_null"],
                    "{settings}, run {run}"
                );
            }
        }
    }
    // Without that check it is an error, as before.
    let amount = "[tests.m]\namount = [{ check = \"not_null\", severity = \"quarantine\" }]\n";
    let shop = Shop::local(&by_day(LOOKBACK), amount);
    shop.source("(1, 1.0, 'ok', 1), (2, 1.0, 'lost', 1)").await;
    let error = shop.error().await;
    assert!(error.contains("produced a NULL day"), "{error}");
}

#[tokio::test]
async fn the_limit_counts_every_bad_row_of_the_window() {
    for settings in [LOOKBACK, REFRESH] {
        let shop = Shop::local(&by_day(settings), CHECKS);
        shop.source("(1, 1.0, 'ok', 1), (2, NULL, 'ok', 1)").await;
        shop.run().await;
        shop.config(&format!("{CHECKS}[models.m]\nmax_quarantined = 0\n"));
        let error = shop.error().await;
        let expected = "1 of 2 rows of model 'm' would go into quarantine";
        assert!(error.contains(expected), "{settings}: {error}");
        assert_eq!(shop.bad().await, ["2|amount not_null"], "{settings}");
    }
}

#[tokio::test]
async fn a_window_killed_between_the_two_files_loses_and_doubles_nothing() {
    for settings in [LOOKBACK, REFRESH] {
        for shop in Shop::both(&by_day(settings), CHECKS) {
            shop.source("(1, 1.0, 'ok', 1), (2, NULL, 'ok', 2), (3, 1.0, 'ok', 2)")
                .await;
            shop.run().await;
            shop.source(
                "(1, 1.0, 'ok', 1), (2, 1.0, 'ok', 2), (3, NULL, 'ok', 2), \
                 (4, NULL, 'ok', 3), (5, 1.0, 'ok', 3)",
            )
            .await;
            shop.crash(Stop::AfterQuarantine).await;
            assert_eq!(shop.good().await, ["1", "3"], "{settings}: the old output");
            shop.run().await;
            assert_eq!(shop.good().await, ["1", "2", "5"], "{settings}");
            let bad = ["3|amount not_null", "4|amount not_null"];
            assert_eq!(shop.bad().await, bad, "{settings}");
        }
    }
}
