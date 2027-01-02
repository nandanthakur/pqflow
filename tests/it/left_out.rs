//! The warning about rows that an incremental run leaves out, as it can't tell whether they are
//! new.

use crate::common::shop::Shop;
use pqflow::internals::event::{Event, Events};
use pqflow::internals::runner::RunOptions;
use std::sync::{Arc, Mutex};

const APPEND: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
const SELECT: &str = "SELECT id, amount, status, ts FROM src";

fn append() -> String {
    format!("{APPEND}{SELECT}")
}

fn with(setting: &str) -> String {
    format!("{APPEND}-- pqflow: {setting}\n{SELECT}")
}

/// Run; the warning of `m` and the number of rows left out, which an event has too.
async fn left_out(shop: &Shop, full_refresh: bool) -> (Option<String>, Option<u64>) {
    let sent = Arc::new(Mutex::new(0));
    let to = sent.clone();
    let options = RunOptions {
        full_refresh,
        events: Events::to(move |event| {
            if let Event::LeftOut { rows, .. } = event {
                *to.lock().unwrap() = rows;
            }
        }),
        ..RunOptions::default()
    };
    let (records, result) = shop.recorded(options).await;
    result.unwrap();
    let record = &records[0];
    assert_eq!(record.rows_left_out, Some(*sent.lock().unwrap()));
    (record.warning.clone(), record.rows_left_out)
}

fn without_a_time(rows: &str) -> Option<String> {
    Some(format!(
        "model 'm' left out {rows} without a value in ts, as it only reads newer rows; give \
         each row one in the model's SQL, such as coalesce(ts, <another column>)"
    ))
}

const NOTHING: (Option<String>, Option<u64>) = (None, Some(0));
const FIRST: &str = "(1, 1.0, 'ok', 1)";

#[tokio::test]
async fn a_row_without_a_time_is_left_out_with_a_warning() {
    for model in [
        append(),
        with("unique_key=id"),
        with("late=\"2 days\"\n-- pqflow: unique_key=id"),
    ] {
        for shop in Shop::both(&model, "") {
            shop.source(FIRST).await;
            assert_eq!(left_out(&shop, false).await, NOTHING, "{model}");

            shop.source(&format!("{FIRST}, (2, 1.0, 'ok', NULL), (3, 1.0, 'ok', 3)"))
                .await;
            let expected = (without_a_time("1 row"), Some(1));
            assert_eq!(left_out(&shop, false).await, expected, "{model}");
            assert_eq!(shop.good().await, ["1", "3"], "{model}");

            assert_eq!(left_out(&shop, true).await, NOTHING, "{model}");
            assert_eq!(shop.good().await, ["1", "2", "3"], "{model}");
            // It is in the output now.
            assert_eq!(left_out(&shop, false).await, NOTHING, "{model}");
        }
    }
}

#[tokio::test]
async fn a_version_without_a_time_is_left_out_with_a_warning() {
    let shop = Shop::local(&with("keep_history=true\n-- pqflow: unique_key=id"), "");
    shop.source(FIRST).await;
    assert_eq!(left_out(&shop, false).await, NOTHING);

    shop.source(&format!(
        "{FIRST}, (2, 1.0, 'ok', NULL), (3, 1.0, 'ok', NULL)"
    ))
    .await;
    assert_eq!(
        left_out(&shop, false).await,
        (without_a_time("2 rows"), Some(2))
    );
}

/// The rows of the model count, not those of its source.
#[tokio::test]
async fn a_group_without_a_time_is_one_row() {
    let model = format!("{APPEND}SELECT ts, max(id) AS id FROM src GROUP BY ts");
    let shop = Shop::local(&model, "");
    shop.source(FIRST).await;
    assert_eq!(left_out(&shop, false).await, NOTHING);

    shop.source(&format!(
        "{FIRST}, (2, 1.0, 'ok', NULL), (3, 1.0, 'ok', NULL), (4, 1.0, 'ok', 4), (5, 1.0, 'ok', 4)"
    ))
    .await;
    assert_eq!(
        left_out(&shop, false).await,
        (without_a_time("1 row"), Some(1))
    );
    assert_eq!(shop.good().await, ["1", "5"]);
}

#[tokio::test]
async fn an_output_without_any_time_takes_the_first_ones() {
    let shop = Shop::local(&append(), "");
    shop.source("(1, 1.0, 'ok', NULL)").await;
    assert_eq!(left_out(&shop, false).await, NOTHING);

    shop.source("(1, 1.0, 'ok', NULL), (2, 1.0, 'ok', NULL), (3, 1.0, 'ok', 3)")
        .await;
    assert_eq!(
        left_out(&shop, false).await,
        (without_a_time("1 row"), Some(1))
    );
    assert_eq!(shop.good().await, ["1", "3"]);
}

/// The first build puts such a row in quarantine, and a later run doesn't read it.
#[tokio::test]
async fn a_row_without_a_time_that_is_in_quarantine_is_not_left_out() {
    let check = "[tests.m]\nts = [{ check = \"not_null\", severity = \"quarantine\" }]\n";
    let shop = Shop::local(&append(), check);
    shop.source(&format!("{FIRST}, (2, 1.0, 'ok', NULL)")).await;
    assert_eq!(left_out(&shop, false).await, NOTHING);
    assert_eq!(shop.bad().await, ["2|ts not_null"]);

    assert_eq!(left_out(&shop, false).await, NOTHING);
    shop.source(&format!(
        "{FIRST}, (2, 1.0, 'ok', NULL), (3, 1.0, 'ok', NULL)"
    ))
    .await;
    assert_eq!(
        left_out(&shop, false).await,
        (without_a_time("1 row"), Some(1))
    );
    assert_eq!(shop.bad().await, ["2|ts not_null"]);
}

fn at_the_newest_time(rows: &str) -> Option<String> {
    Some(format!(
        "model 'm' left out {rows} with the same ts as its newest row, as it only reads newer rows; \
         with a unique_key it would read that ts again"
    ))
}

#[tokio::test]
async fn a_row_with_the_newest_time_is_added() {
    for shop in Shop::both(&append(), "") {
        shop.source(FIRST).await;
        assert_eq!(left_out(&shop, false).await, NOTHING);
        assert_eq!(left_out(&shop, false).await, NOTHING);

        // Without a newer one, and two that are the same.
        let more = format!("{FIRST}, (2, 1.0, 'ok', 1), (2, 1.0, 'ok', 1)");
        shop.source(&more).await;
        for _ in 0..2 {
            assert_eq!(left_out(&shop, false).await, NOTHING);
            assert_eq!(shop.good().await, ["1", "2", "2"]);
        }
        let more = format!("{more}, (1, 1.0, 'ok', 1), (3, NULL, NULL, 1), (4, 1.0, 'ok', 3)");
        shop.source(&more).await;
        assert_eq!(left_out(&shop, false).await, NOTHING);
        assert_eq!(shop.good().await, ["1", "1", "2", "2", "3", "4"]);

        shop.source(&format!("{more}, (5, 1.0, 'ok', 3), (6, 1.0, 'ok', NULL)"))
            .await;
        let expected = (without_a_time("1 row"), Some(1));
        assert_eq!(left_out(&shop, false).await, expected);
        assert_eq!(shop.good().await, ["1", "1", "2", "2", "3", "4", "5"]);
    }
}

/// Which row is new can't be told when more of them look new than are missing.
#[tokio::test]
async fn no_row_is_added_twice_when_they_look_different_in_each_run() {
    let loaded = format!("{APPEND}SELECT id, ts, now() AS loaded_at FROM src");
    let random = format!("{APPEND}SELECT id, ts, random() AS r FROM src");
    for model in [loaded, random] {
        let shop = Shop::local(&model, "");
        shop.source(FIRST).await;
        assert_eq!(left_out(&shop, false).await, NOTHING);
        shop.source(&format!("{FIRST}, (2, 1.0, 'ok', 1)")).await;
        let expected = (at_the_newest_time("1 row"), Some(1));
        assert_eq!(left_out(&shop, false).await, expected, "{model}");
        assert_eq!(shop.good().await, ["1"], "{model}");
    }
}

#[tokio::test]
async fn a_row_that_was_changed_in_place_is_not_added() {
    let shop = Shop::local(&append(), "");
    shop.source(FIRST).await;
    assert_eq!(left_out(&shop, false).await, NOTHING);
    shop.source("(1, 2.0, 'ok', 1)").await;
    assert_eq!(left_out(&shop, false).await, NOTHING);
    shop.source("(1, 2.0, 'ok', 1), (2, 1.0, 'ok', 1)").await;
    let expected = (at_the_newest_time("1 row"), Some(1));
    assert_eq!(left_out(&shop, false).await, expected);
    assert_eq!(shop.good().await, ["1"]);
}

/// Two partitions and files of one row, which are written in several passes.
#[tokio::test]
async fn rows_with_the_newest_time_are_added_to_any_layout() {
    for setting in [
        "partition_by=status",
        "sort_by=id",
        "target_rows_per_file=1",
    ] {
        for shop in Shop::both(&with(setting), "") {
            shop.source(FIRST).await;
            assert_eq!(left_out(&shop, false).await, NOTHING, "{setting}");
            shop.source(&format!(
                "{FIRST}, (2, 1.0, 'ok', 1), (3, 1.0, 'no', 1), (4, 1.0, 'no', 2)"
            ))
            .await;
            assert_eq!(left_out(&shop, false).await, NOTHING, "{setting}");
            assert_eq!(shop.good().await, ["1", "2", "3", "4"], "{setting}");
        }
    }
}

#[tokio::test]
async fn a_unique_key_reads_the_newest_time_again() {
    let shop = Shop::local(&with("unique_key=id"), "");
    shop.source(FIRST).await;
    assert_eq!(left_out(&shop, false).await, NOTHING);
    shop.source(&format!("{FIRST}, (2, 1.0, 'ok', 1)")).await;
    assert_eq!(left_out(&shop, false).await, NOTHING);
    assert_eq!(shop.good().await, ["1", "2"]);
}

#[tokio::test]
async fn a_row_with_the_newest_time_that_is_in_quarantine_is_not_left_out() {
    let check = "[tests.m]\namount = [{ check = \"not_null\", severity = \"quarantine\" }]\n";
    let shop = Shop::local(&append(), check);
    shop.source(&format!("{FIRST}, (2, NULL, 'ok', 1)")).await;
    assert_eq!(left_out(&shop, false).await, NOTHING);
    assert_eq!(left_out(&shop, false).await, NOTHING);
    assert_eq!(shop.bad().await, ["2|amount not_null"]);

    // A bad one is added to the quarantine, and a good one to the output.
    shop.source(&format!(
        "{FIRST}, (2, NULL, 'ok', 1), (3, NULL, 'ok', 1), (4, 1.0, 'ok', 1)"
    ))
    .await;
    for _ in 0..2 {
        assert_eq!(left_out(&shop, false).await, NOTHING);
        assert_eq!(shop.bad().await, ["2|amount not_null", "3|amount not_null"]);
        assert_eq!(shop.good().await, ["1", "4"]);
    }
}
