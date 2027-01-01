//! `on_schema_change = "widen"`: a column of an incremental model gets a wider type when no
//! value changes by it. Locally and in an in-memory object store.

use crate::common::shop::Shop;
use pqflow::internals::runner::RunOptions;

const APPEND: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
const WIDEN: &str = "-- pqflow: on_schema_change=widen\n";
const AMOUNTS: &str = "SELECT id, amount, arrow_typeof(amount) FROM m ORDER BY id";

/// A source with a row per `(id, amount)`, whose amount has the type `to`; `ts` is the id.
async fn amounts(shop: &Shop, to: &str, rows: &[(i64, &str)]) {
    let rows: Vec<String> = rows
        .iter()
        .map(|(id, amount)| {
            format!(
                "SELECT CAST({id} AS BIGINT) AS id, CAST({amount} AS {to}) AS amount, \
                 TIMESTAMP '2026-01-01' + INTERVAL '{id} days' AS ts, \
                 DATE '2026-01-01' + {id} AS day"
            )
        })
        .collect();
    shop.source_of(&rows.join(" UNION ALL ")).await;
}

fn model(settings: &str) -> String {
    format!("{APPEND}{WIDEN}{settings}SELECT id, amount, ts, day FROM src")
}

async fn error(shop: &Shop) -> String {
    let e = shop.run_with(RunOptions::default()).await.unwrap_err();
    format!("{e:#}")
}

#[tokio::test]
async fn whole_numbers_become_doubles_and_the_next_whole_ones_fit() {
    for settings in [
        "",
        "-- pqflow: unique_key=id\n",
        "-- pqflow: unique_key=id\n-- pqflow: keep_history=true\n",
        "-- pqflow: partition_by=day\n",
        "-- pqflow: partition_by=day\n-- pqflow: refresh=[{ within = \"30 days\", every = \"1 day\" }]\n",
    ] {
        // The refresh tiers count from today, so old partitions are frozen and stay as they are.
        for shop in Shop::both(&model(settings), "") {
            amounts(&shop, "BIGINT", &[(1, "5"), (2, "6")]).await;
            shop.run().await;
            amounts(&shop, "DOUBLE", &[(10, "5.5")]).await;
            shop.run().await;
            let (one, two) = ("1|5.0|Float64", "2|6.0|Float64");
            assert_eq!(
                shop.query(AMOUNTS).await,
                [one, two, "10|5.5|Float64"],
                "{settings}"
            );
            amounts(&shop, "BIGINT", &[(20, "7")]).await;
            shop.run().await;
            assert_eq!(
                shop.query(AMOUNTS).await,
                [one, two, "10|5.5|Float64", "20|7.0|Float64"],
                "{settings}"
            );
        }
    }
}

/// The days before the window keep their rows, in the new type; those in it are read again.
#[tokio::test]
async fn a_lookback_rewrites_its_window_in_the_wider_type() {
    let lookback = "-- pqflow: partition_by=day\n-- pqflow: lookback=\"1 day\"\n";
    for shop in Shop::both(&model(lookback), "") {
        amounts(&shop, "BIGINT", &[(1, "5"), (10, "6")]).await;
        shop.run().await;
        amounts(&shop, "DOUBLE", &[(10, "6.5"), (11, "5.5")]).await;
        shop.run().await;
        let rows = ["1|5.0|Float64", "10|6.5|Float64", "11|5.5|Float64"];
        assert_eq!(shop.query(AMOUNTS).await, rows);
    }
}

#[tokio::test]
async fn each_type_grows_to_one_that_holds_both() {
    for (old, new, both) in [
        (("INT", "5"), ("BIGINT", "3000000000"), ("Int64", "5")),
        (
            ("BIGINT", "5"),
            ("DECIMAL(10, 2)", "1.25"),
            ("Decimal128(21, 2)", "5.00"),
        ),
        (
            ("DECIMAL(5, 2)", "1.25"),
            ("DECIMAL(9, 2)", "1234567.25"),
            ("Decimal128(9, 2)", "1.25"),
        ),
        (("REAL", "1.5"), ("DOUBLE", "0.1"), ("Float64", "1.5")),
    ] {
        let shop = Shop::local(&model(""), "");
        amounts(&shop, old.0, &[(1, old.1)]).await;
        shop.run().await;
        amounts(&shop, new.0, &[(2, new.1)]).await;
        shop.run().await;
        let rows = shop.query(AMOUNTS).await;
        assert_eq!(rows[0], format!("1|{}|{}", both.1, both.0), "{old:?}");
        assert_eq!(rows[1], format!("2|{}|{}", new.1, both.0), "{new:?}");
    }
}

#[tokio::test]
async fn a_change_that_could_change_a_value_fails_and_leaves_the_output() {
    let long = "9007199254740993";
    for (old, new, problem) in [
        (
            ("BIGINT", long),
            ("DOUBLE", "0.5"),
            "changed type from Int64 to Float64",
        ),
        (
            ("DOUBLE", "0.5"),
            ("BIGINT", long),
            "has the number 9007199254740993",
        ),
        (
            ("DOUBLE", "0.5"),
            ("DECIMAL(5, 2)", "1.25"),
            "changed type from Float64 to Decimal128",
        ),
        (
            ("BIGINT", "5"),
            ("VARCHAR", "'x'"),
            "changed type from Int64 to Utf8",
        ),
    ] {
        for shop in Shop::both(&model(""), "") {
            amounts(&shop, old.0, &[(1, old.1)]).await;
            shop.run().await;
            let before = shop.query(AMOUNTS).await;
            amounts(&shop, new.0, &[(2, new.1)]).await;
            let e = error(&shop).await;
            assert!(e.contains(problem), "{new:?}: {e}");
            assert_eq!(shop.query(AMOUNTS).await, before);
        }
    }
}

/// The type would grow, but another column stops the model first.
#[tokio::test]
async fn nothing_is_written_when_another_column_is_missing() {
    let shop = Shop::local(&model(""), "");
    amounts(&shop, "INT", &[(1, "5")]).await;
    shop.run().await;
    amounts(&shop, "BIGINT", &[(2, "6")]).await;
    shop.model(&format!("{APPEND}{WIDEN}SELECT id, amount, ts FROM src"));
    let e = error(&shop).await;
    assert!(e.contains("column 'day' is missing"), "{e}");
    assert_eq!(shop.query(AMOUNTS).await, ["1|5|Int32"]);
}

#[tokio::test]
async fn a_new_column_is_added_as_well() {
    let shop = Shop::local(
        &format!("{APPEND}{WIDEN}SELECT id, amount, ts FROM src"),
        "",
    );
    amounts(&shop, "INT", &[(1, "5")]).await;
    shop.run().await;
    shop.model(&model(""));
    amounts(&shop, "BIGINT", &[(2, "6")]).await;
    shop.run().await;
    let rows = "SELECT id, amount, day FROM m ORDER BY id";
    assert_eq!(shop.query(rows).await, ["1|5|", "2|6|2026-01-03"]);
}

#[tokio::test]
async fn without_the_setting_a_wider_type_fails() {
    for setting in ["", "-- pqflow: on_schema_change=append_new_columns\n"] {
        let shop = Shop::local(
            &format!("{APPEND}{setting}SELECT id, amount, ts FROM src"),
            "",
        );
        amounts(&shop, "INT", &[(1, "5")]).await;
        shop.run().await;
        amounts(&shop, "BIGINT", &[(2, "6")]).await;
        let e = error(&shop).await;
        assert!(e.contains("changed type from Int32 to Int64"), "{e}");
    }
}

#[tokio::test]
async fn rows_in_quarantine_stay() {
    let checks = "[tests.m]\n\
                  amount = [{ check = { range = { min = 0 } }, severity = \"quarantine\" }]\n";
    for shop in Shop::both(&model(""), checks) {
        amounts(&shop, "BIGINT", &[(1, "-1"), (2, "5")]).await;
        shop.run().await;
        amounts(&shop, "DOUBLE", &[(3, "5.5"), (4, "-0.5")]).await;
        shop.run().await;
        let good = ["2|5.0|Float64", "3|5.5|Float64"];
        assert_eq!(shop.query(AMOUNTS).await, good);
        let bad = "SELECT id, amount FROM quarantine.m ORDER BY id";
        assert_eq!(shop.query(bad).await, ["1|-1.0", "4|-0.5"]);
    }
}
