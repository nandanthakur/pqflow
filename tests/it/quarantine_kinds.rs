//! `severity = "quarantine"` for the models that replace some of their rows: `lookback`,
//! `refresh`, `unique_key` and `keep_history`. Which bad rows a run replaces, and which stay.
//! Locally and in an in-memory object store.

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
            shop.source("(1, NULL, 'ok', 1), (2, NULL, 'ok', 2), (4, NULL, 'ok', 2)")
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

const KEYED: &str = "[tests.m]\n\
    amount = [{ check = \"not_null\", severity = \"quarantine\" }]\n\
    id = [{ check = \"not_null\", severity = \"quarantine\" }]\n";

/// A model with one row for each `id`, by its settings besides.
fn by_key(settings: &str) -> String {
    let settings: String = settings
        .lines()
        .map(|s| format!("-- pqflow: {s}\n"))
        .collect();
    format!(
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         -- pqflow: unique_key=id\n{settings}SELECT id, amount, status, ts FROM src"
    )
}

/// `id|amount` of each row in the output.
async fn amounts(shop: &Shop) -> Vec<String> {
    shop.query("SELECT id, amount FROM m ORDER BY id, ts").await
}

/// `id|day` of each row in quarantine.
async fn bad_days(shop: &Shop) -> Vec<String> {
    let sql = "SELECT id, CAST(extract(epoch FROM ts) / 86400 AS INT) FROM quarantine.m \
               ORDER BY id, ts";
    shop.query(sql).await
}

#[tokio::test]
async fn a_key_keeps_its_last_good_version_while_the_newest_is_bad() {
    for settings in ["", "partition_by=status", "late=2 days"] {
        for shop in Shop::both(&by_key(settings), KEYED) {
            shop.source("(1, 1.0, 'ok', 1), (2, 1.0, 'ok', 1)").await;
            shop.run().await;
            shop.source("(1, NULL, 'ok', 2), (2, 1.0, 'ok', 1)").await;
            for _ in 0..2 {
                shop.run().await;
                assert_eq!(amounts(&shop).await, ["1|1.0", "2|1.0"], "{settings}");
                assert_eq!(bad_days(&shop).await, ["1|2"], "{settings}");
            }
            // A newer bad version takes the place of the one before.
            shop.source("(1, NULL, 'ok', 3), (2, 2.0, 'ok', 3)").await;
            shop.run().await;
            assert_eq!(amounts(&shop).await, ["1|1.0", "2|2.0"], "{settings}");
            assert_eq!(bad_days(&shop).await, ["1|3"], "{settings}");
            // As does one when the run no longer reads the one before.
            shop.source("(1, NULL, 'ok', 9), (2, 9.0, 'ok', 9)").await;
            shop.run().await;
            assert_eq!(bad_days(&shop).await, ["1|9"], "{settings}");
            shop.source("(1, 4.0, 'ok', 12), (2, 9.0, 'ok', 9)").await;
            shop.run().await;
            assert_eq!(amounts(&shop).await, ["1|4.0", "2|9.0"], "{settings}");
            assert!(shop.bad().await.is_empty(), "{settings}");
        }
    }
}

#[tokio::test]
async fn a_newer_good_version_takes_out_a_bad_one_that_is_not_read_again() {
    for shop in Shop::both(&by_key(""), KEYED) {
        shop.source("(1, NULL, 'ok', 1), (2, 1.0, 'ok', 5), (3, NULL, 'ok', 2)")
            .await;
        shop.run().await;
        assert_eq!(bad_days(&shop).await, ["1|1", "3|2"]);
        shop.source("(1, 1.0, 'ok', 6), (2, 1.0, 'ok', 5), (3, NULL, 'ok', 2)")
            .await;
        shop.run().await;
        assert_eq!(bad_days(&shop).await, ["3|2"]);
        assert_eq!(shop.good().await, ["1", "2"]);
    }
}

#[tokio::test]
async fn only_a_strictly_newer_version_beats_a_bad_one() {
    let shop = Shop::local(&by_key(""), KEYED);
    // 1: an older bad one. 2: the same time. 3: an older good one.
    shop.source(
        "(1, NULL, 'ok', 5), (1, 1.0, 'ok', 6), (2, NULL, 'ok', 5), (2, 2.0, 'ok', 5), \
         (3, 3.0, 'ok', 5), (3, NULL, 'ok', 6)",
    )
    .await;
    for _ in 0..2 {
        shop.run().await;
        assert_eq!(amounts(&shop).await, ["1|1.0", "2|2.0", "3|3.0"]);
        assert_eq!(bad_days(&shop).await, ["2|5", "3|6"]);
    }
}

#[tokio::test]
async fn a_deleted_row_with_empty_columns_still_deletes() {
    for shop in Shop::both(&by_key("delete_when=status = 'gone'"), KEYED) {
        shop.source("(1, 1.0, 'ok', 1), (2, 1.0, 'ok', 1), (3, 1.0, 'ok', 1)")
            .await;
        shop.run().await;
        shop.source("(1, NULL, 'ok', 2), (2, NULL, 'gone', 2), (3, 1.0, 'ok', 1)")
            .await;
        shop.run().await;
        assert_eq!(shop.good().await, ["1", "3"]);
        assert_eq!(bad_days(&shop).await, ["1|2"]);
        // One with a bad version is deleted from there too.
        shop.source("(1, NULL, 'gone', 3), (3, 1.0, 'ok', 1)").await;
        shop.run().await;
        assert_eq!(shop.good().await, ["3"]);
        assert!(shop.bad().await.is_empty());
    }
}

#[tokio::test]
async fn a_key_that_is_gone_leaves_the_quarantine() {
    for shop in Shop::both(&by_key("delete_missing=true"), KEYED) {
        shop.source("(1, 1.0, 'ok', 1), (2, NULL, 'ok', 1), (3, 1.0, 'ok', 5)")
            .await;
        shop.run().await;
        assert_eq!(bad_days(&shop).await, ["2|1"]);
        // A key with only a bad row is there, so the output keeps it.
        shop.source("(1, NULL, 'ok', 6), (2, NULL, 'ok', 1), (3, 1.0, 'ok', 5)")
            .await;
        shop.run().await;
        assert_eq!(shop.good().await, ["1", "3"]);
        assert_eq!(bad_days(&shop).await, ["1|6", "2|1"]);
        shop.source("(3, 1.0, 'ok', 5)").await;
        shop.run().await;
        assert_eq!(shop.good().await, ["3"]);
        assert!(shop.bad().await.is_empty());
    }
}

#[tokio::test]
async fn a_late_bad_row_is_dropped_when_the_output_has_a_newer_one() {
    let shop = Shop::local(&by_key("late=7 days"), KEYED);
    shop.source("(1, 1.0, 'ok', 5), (2, 1.0, 'ok', 2)").await;
    shop.run().await;
    shop.source("(1, NULL, 'ok', 4), (2, NULL, 'ok', 4)").await;
    shop.run().await;
    assert_eq!(shop.good().await, ["1", "2"]);
    assert_eq!(bad_days(&shop).await, ["2|4"]);
}

#[tokio::test]
async fn a_row_without_a_key_goes_into_quarantine_once() {
    for shop in Shop::both(&by_key(""), KEYED) {
        shop.source("(1, 1.0, 'ok', 1), (NULL, 1.0, 'ok', 1), (NULL, 2.0, 'ok', 1)")
            .await;
        for _ in 0..3 {
            shop.run().await;
            assert_eq!(shop.good().await, ["1"]);
            assert_eq!(shop.bad().await, ["|id not_null", "|id not_null"]);
        }
    }
}

#[tokio::test]
async fn a_merge_keeps_the_bad_rows_of_another_day() {
    let model =
        |settings| by_key(settings) + " WHERE extract(epoch FROM ts) = CAST($day AS INT) * 86400";
    for shop in Shop::both(&model("on_vars_change=append"), KEYED) {
        shop.source(
            "(1, 1.0, 'ok', 1), (2, NULL, 'ok', 2), (NULL, 1.0, 'ok', 2), (3, 1.0, 'ok', 3), \
             (4, NULL, 'ok', 3)",
        )
        .await;
        for (day, bad) in [
            (1, vec![]),
            (2, vec!["2|2", "|2"]),
            (3, vec!["2|2", "4|3", "|2"]),
        ] {
            // Twice, as the scheduler may.
            for _ in 0..2 {
                shop.config(&format!("{KEYED}[vars]\nday = {day}\n"));
                shop.run().await;
                assert_eq!(bad_days(&shop).await, bad, "day {day}");
            }
        }
        assert_eq!(shop.good().await, ["1", "3"]);
    }
}

#[tokio::test]
async fn a_merge_counts_a_bad_row_only_when_it_is_new() {
    let shop = Shop::local(&by_key(""), KEYED);
    shop.source("(1, 1.0, 'ok', 1), (2, NULL, 'ok', 2)").await;
    shop.run().await;
    shop.config(&format!("{KEYED}[models.m]\nmax_quarantined = 0\n"));
    shop.run().await;
    // The time alone doesn't make it a known one.
    shop.source("(1, 1.0, 'ok', 1), (2, 1.0, 'ok', 2), (3, NULL, 'ok', 2)")
        .await;
    let error = shop.error().await;
    assert!(error.contains("1 of 3 rows of model 'm'"), "{error}");
    assert_eq!(shop.bad().await, ["2|amount not_null"]);
    assert_eq!(shop.good().await, ["1"]);
}

#[tokio::test]
async fn a_whole_build_of_only_bad_rows_fails_and_a_merge_of_them_does_not() {
    for shop in Shop::both(&by_key(""), KEYED) {
        shop.source("(1, NULL, 'ok', 1)").await;
        let error = shop.error().await;
        assert!(error.contains("every row of model 'm'"), "{error}");
        shop.source("(1, 1.0, 'ok', 1)").await;
        shop.run().await;
        shop.source("(1, NULL, 'ok', 2)").await;
        shop.run().await;
        assert_eq!(amounts(&shop).await, ["1|1.0"]);
        let options = RunOptions {
            full_refresh: true,
            ..RunOptions::default()
        };
        let error = shop.run_with(options).await.unwrap_err();
        assert!(
            format!("{error:#}").contains("every row of model 'm'"),
            "{error:#}"
        );
        assert_eq!(amounts(&shop).await, ["1|1.0"]);
        assert_eq!(bad_days(&shop).await, ["1|2"]);
    }
}

#[tokio::test]
async fn a_merge_killed_between_the_two_files_loses_and_doubles_nothing() {
    for shop in Shop::both(&by_key(""), KEYED) {
        shop.source("(1, NULL, 'ok', 1), (2, 1.0, 'ok', 2)").await;
        shop.run().await;
        shop.source("(1, 1.0, 'ok', 3), (2, NULL, 'ok', 3), (3, NULL, 'ok', 3)")
            .await;
        shop.crash(Stop::AfterQuarantine).await;
        assert_eq!(shop.good().await, ["2"], "the old output");
        shop.run().await;
        assert_eq!(shop.good().await, ["1", "2"]);
        assert_eq!(bad_days(&shop).await, ["2|3", "3|3"]);
    }
}

#[tokio::test]
async fn a_published_copy_gets_only_the_good_versions() {
    let publish = "[models.m]\npublish = { type = \"file\", path = \"exports/m.csv\" }\n";
    let shop = Shop::local(&by_key(""), &format!("{KEYED}{publish}"));
    shop.source("(1, 1.0, 'ok', 1), (2, NULL, 'ok', 1)").await;
    shop.run().await;
    shop.source("(1, NULL, 'bad', 2), (2, 2.0, 'ok', 2)").await;
    shop.run().await;
    let copy = std::fs::read_to_string(shop.project.path().join("exports/m.csv")).unwrap();
    assert_eq!(copy.lines().count(), 3, "{copy}");
    assert!(!copy.contains("bad"), "{copy}");
}

const HISTORY: &str = "keep_history=true";

/// `id|amount|from|to` of each version, with days for the times.
async fn versions(shop: &Shop) -> Vec<String> {
    let day = |time: &str| format!("CAST(extract(epoch FROM {time}) / 86400 AS INT)");
    let (from, to) = (day("valid_from"), day("valid_to"));
    shop.query(&format!(
        "SELECT id, amount, {from}, {to} FROM m ORDER BY id, ts"
    ))
    .await
}

#[tokio::test]
async fn the_version_before_a_bad_one_stays_valid() {
    for settings in [
        HISTORY,
        "keep_history=true\nlate=1 day",
        "keep_history=true\ndelete_missing=true",
    ] {
        for shop in Shop::both(&by_key(settings), KEYED) {
            shop.source("(1, 1.0, 'ok', 1), (2, 1.0, 'ok', 1)").await;
            shop.run().await;
            shop.source("(1, NULL, 'ok', 2), (2, 1.0, 'ok', 1)").await;
            for _ in 0..3 {
                shop.run().await;
                assert_eq!(
                    versions(&shop).await,
                    ["1|1.0|1|", "2|1.0|1|"],
                    "{settings}"
                );
                assert_eq!(bad_days(&shop).await, ["1|2"], "{settings}");
            }
            shop.source("(1, 3.0, 'ok', 4), (2, 1.0, 'ok', 1)").await;
            shop.run().await;
            let expected = ["1|1.0|1|4", "1|3.0|4|", "2|1.0|1|"];
            assert_eq!(versions(&shop).await, expected, "{settings}");
            // The source has only the newest version, so this is the one copy of the other.
            assert_eq!(bad_days(&shop).await, ["1|2"], "{settings}");
            let options = RunOptions {
                full_refresh: true,
                ..RunOptions::default()
            };
            shop.run_with(options).await.unwrap();
            assert_eq!(versions(&shop).await, expected, "{settings}");
            assert_eq!(bad_days(&shop).await, ["1|2"], "{settings}");
        }
    }
}

#[tokio::test]
async fn a_repaired_version_moves_into_the_history() {
    for shop in Shop::both(&by_key(HISTORY), KEYED) {
        shop.source("(1, 1.0, 'ok', 1), (1, NULL, 'ok', 2), (1, NULL, 'ok', 3)")
            .await;
        shop.run().await;
        assert_eq!(bad_days(&shop).await, ["1|2", "1|3"]);
        shop.source("(1, 1.0, 'ok', 1), (1, 2.0, 'ok', 2), (1, NULL, 'ok', 3)")
            .await;
        shop.run().await;
        assert_eq!(versions(&shop).await, ["1|1.0|1|2", "1|2.0|2|"]);
        assert_eq!(bad_days(&shop).await, ["1|3"]);
    }
}

#[tokio::test]
async fn a_deleted_row_with_empty_columns_ends_its_version() {
    let shop = Shop::local(
        &by_key("keep_history=true\ndelete_when=status = 'gone'"),
        KEYED,
    );
    shop.source("(1, 1.0, 'ok', 1), (2, 1.0, 'ok', 1)").await;
    shop.run().await;
    shop.source("(1, NULL, 'gone', 2), (2, NULL, 'ok', 2)")
        .await;
    shop.run().await;
    assert_eq!(versions(&shop).await, ["1|1.0|1|2", "2|1.0|1|"]);
    assert_eq!(bad_days(&shop).await, ["2|2"]);
}

#[tokio::test]
async fn a_history_killed_between_the_two_files_loses_and_doubles_nothing() {
    for shop in Shop::both(&by_key(HISTORY), KEYED) {
        shop.source("(1, NULL, 'ok', 1), (2, 1.0, 'ok', 2)").await;
        shop.run().await;
        shop.source("(1, 1.0, 'ok', 3), (2, NULL, 'ok', 3)").await;
        shop.crash(Stop::AfterQuarantine).await;
        assert_eq!(shop.good().await, ["2"], "the old output");
        shop.run().await;
        assert_eq!(versions(&shop).await, ["1|1.0|3|", "2|1.0|2|"]);
        assert_eq!(bad_days(&shop).await, ["1|1", "2|3"]);
    }
}

#[test]
fn a_check_on_a_column_that_the_history_adds_is_refused() {
    for column in ["valid_from", "valid_to"] {
        let config = format!(
            "[tests.m]\n{column} = [{{ check = \"not_null\", severity = \"quarantine\" }}]\n"
        );
        let error = Shop::local(&by_key(HISTORY), &config).loading_error();
        let expected = "which keep_history fills in after the checks; check 'ts' instead";
        assert!(error.contains(expected), "{error}");
    }
}
