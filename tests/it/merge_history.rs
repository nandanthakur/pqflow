//! `keep_history`: a `unique_key` model that keeps every version of a row.

use crate::common::TempProject;
use crate::merge::{
    dag_error, out, project, run, run_full, run_with, t, write_src, INCREMENTAL, KEY, SELECT,
};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::runner::RunOptions;
use pqflow::internals::{load_project, unit_tests, Work};

const HISTORY: &str = "-- pqflow: keep_history=true\n";
const WHEN: &str = "-- pqflow: delete_when=\"val = 'gone'\"\n";
const MISSING: &str = "-- pqflow: delete_missing=true\n";

fn model(settings: &str) -> String {
    format!("{INCREMENTAL}{KEY}{HISTORY}{settings}{SELECT}")
}

/// `id|val|from|to` of every version, by id and start; the times are days of January 2026.
pub async fn versions(p: &TempProject) -> Vec<String> {
    select(
        p,
        "SELECT id, val, date_part('day', valid_from), coalesce(date_part('day', valid_to), 0) \
         FROM o ORDER BY id, valid_from, val",
    )
    .await
}

pub async fn select(p: &TempProject, sql: &str) -> Vec<String> {
    let ctx = SessionContext::new();
    let dir = format!("{}/", out(p).display());
    ctx.register_parquet("o", &dir, ParquetReadOptions::default())
        .await
        .unwrap();
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut found = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let cells = batch.columns().iter();
            let cells: Vec<String> = cells
                .map(|c| array_value_to_string(c, row).unwrap())
                .collect();
            found.push(cells.join("|"));
        }
    }
    found
}

/// A run on that day of January 2026.
async fn run_on(p: &TempProject, day: i64) -> anyhow::Result<Vec<String>> {
    let options = RunOptions {
        now: Some(1_767_225_600 + (day - 1) * 86_400),
        ..RunOptions::default()
    };
    run_with(p, &options).await
}

#[test]
fn it_needs_a_unique_key() {
    let error = dag_error(&format!("{INCREMENTAL}{HISTORY}{SELECT}"));
    let expected = "model 'm' sets keep_history but no unique_key";
    assert!(error.contains(expected), "{error}");
}

#[tokio::test]
async fn a_changed_row_ends_the_version_before_it() {
    let first = [t("1", "a", 1, "one"), t("2", "a", 2, "two")];
    let p = project(&model(""), &first).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|one|1|0", "2|two|2|0"]);

    write_src(&p, &[t("1", "a", 5, "eins"), t("2", "a", 2, "two")]).await;
    run(&p).await.unwrap();
    let expected = ["1|one|1|5", "1|eins|5|0", "2|two|2|0"];
    assert_eq!(versions(&p).await, expected);

    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, expected, "a run without changes");
}

#[tokio::test]
async fn every_version_that_a_run_reads_is_kept() {
    let first = [
        t("1", "a", 3, "c"),
        t("1", "a", 1, "a"),
        t("1", "a", 2, "b"),
        t("1", "a", 2, "b"),
    ];
    let p = project(&model(""), &first).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|a|1|2", "1|b|2|3", "1|c|3|0"]);

    write_src(&p, &[t("1", "a", 4, "d"), t("1", "a", 5, "e")]).await;
    run(&p).await.unwrap();
    assert_eq!(
        versions(&p).await,
        ["1|a|1|2", "1|b|2|3", "1|c|3|4", "1|d|4|5", "1|e|5|0"]
    );
}

/// The source no longer has the old versions, so nothing may take them out.
#[tokio::test]
async fn a_full_refresh_and_a_changed_variable_keep_the_history() {
    let text = model("").replace("val FROM", "val || $end AS val FROM");
    let p = project(&text, &[t("1", "a", 1, "one"), t("2", "a", 1, "two")]).await;
    let config =
        "output_dir = \"out\"\n[vars]\nend = \"\"\n[sources]\nsrc = \"data/src.parquet\"\n";
    p.write("pqflow.toml", config);
    run(&p).await.unwrap();
    write_src(&p, &[t("1", "a", 5, "eins"), t("2", "a", 1, "two")]).await;
    run(&p).await.unwrap();
    run_full(&p).await.unwrap();
    let expected = ["1|one|1|5", "1|eins|5|0", "2|two|1|0"];
    assert_eq!(versions(&p).await, expected);

    p.write("pqflow.toml", &config.replace("end = \"\"", "end = \"!\""));
    run(&p).await.unwrap();
    assert_eq!(
        versions(&p).await,
        ["1|one|1|5", "1|eins!|5|0", "2|two!|1|0"],
        "what the source still has is written again"
    );
}

/// A version older than the watermark is only read by a full refresh.
#[tokio::test]
async fn a_late_version_gets_its_place() {
    let p = project(&model(""), &[t("1", "a", 1, "a"), t("1", "a", 5, "c")]).await;
    run(&p).await.unwrap();
    write_src(&p, &[t("1", "a", 3, "b")]).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|a|1|5", "1|c|5|0"]);
    run_full(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|a|1|3", "1|b|3|5", "1|c|5|0"]);
}

#[tokio::test]
async fn a_row_that_says_it_was_deleted_ends_the_last_version() {
    let first = [t("1", "a", 1, "one"), t("2", "a", 2, "gone")];
    let p = project(&model(WHEN), &first).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|one|1|0"], "no version for the mark");

    write_src(&p, &[t("1", "a", 3, "gone")]).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|one|1|3"]);
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|one|1|3"]);

    // There is a time in which the row wasn't there.
    write_src(&p, &[t("1", "a", 6, "back")]).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|one|1|3", "1|back|6|0"]);
}

/// A source that marks a row without a new `updated_at` must not take the version away.
#[tokio::test]
async fn a_mark_at_the_time_of_the_version_keeps_it() {
    let p = project(&model(WHEN), &[t("1", "a", 1, "one")]).await;
    run(&p).await.unwrap();
    write_src(&p, &[t("1", "a", 1, "gone")]).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|one|1|1"]);
}

#[tokio::test]
async fn a_key_that_the_select_lacks_ends_when_the_run_is() {
    let first = [t("1", "a", 1, "one"), t("2", "a", 2, "two")];
    let p = project(&model(MISSING), &first).await;
    run_on(&p, 3).await.unwrap();
    write_src(&p, &[t("2", "a", 4, "zwei")]).await;
    run_on(&p, 10).await.unwrap();
    let expected = ["1|one|1|10", "2|two|2|4", "2|zwei|4|0"];
    assert_eq!(versions(&p).await, expected);
    run_on(&p, 20).await.unwrap();
    assert_eq!(versions(&p).await, expected, "it ends once");

    write_src(&p, &[t("1", "a", 21, "back"), t("2", "a", 4, "zwei")]).await;
    run_on(&p, 22).await.unwrap();
    assert_eq!(
        versions(&p).await,
        ["1|one|1|10", "1|back|21|0", "2|two|2|4", "2|zwei|4|0"]
    );
}

#[tokio::test]
async fn a_select_without_rows_ends_everything_only_when_asked_to() {
    let p = project(&model(MISSING), &[t("1", "a", 1, "one")]).await;
    run(&p).await.unwrap();
    p.write(
        "models/m.sql",
        &format!("{} WHERE id > 100", model(MISSING)),
    );
    let error = format!("{:#}", run(&p).await.unwrap_err());
    assert!(error.contains("would end every row"), "{error}");
    assert_eq!(versions(&p).await, ["1|one|1|0"]);
    run_full(&p).await.unwrap();
    let ended = select(&p, "SELECT id, valid_to > valid_from FROM o").await;
    assert_eq!(ended, ["1|true"]);
}

#[tokio::test]
async fn a_run_has_no_time_for_a_number() {
    let text = model(MISSING).replace("ts, val", "date_part('day', ts) AS ts, val");
    let p = project(&text, &[t("1", "a", 1, "one")]).await;
    run(&p).await.unwrap();
    let error = format!("{:#}", run(&p).await.unwrap_err());
    assert!(
        error.contains("not a timestamp or a date"),
        "a number can't say when the run is: {error}"
    );
    p.write(
        "models/m.sql",
        &model("").replace("ts, val", "date_part('day', ts) AS ts, val"),
    );
    run(&p).await.unwrap();
}

#[tokio::test]
async fn an_output_from_before_the_setting_is_where_it_starts() {
    let plain = format!("{INCREMENTAL}{KEY}{SELECT}");
    let first = [t("1", "a", 1, "one"), t("2", "a", 2, "two")];
    let p = project(&plain, &first).await;
    run(&p).await.unwrap();
    p.write("models/m.sql", &model(""));
    write_src(&p, &[t("2", "a", 6, "zwei")]).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|one|1|0", "2|two|2|6", "2|zwei|6|0"]);

    p.write("models/m.sql", &plain);
    let error = format!("{:#}", run(&p).await.unwrap_err());
    assert!(error.contains("'valid_from' is missing"), "{error}");
}

#[tokio::test]
async fn it_works_with_partitions_and_several_keys() {
    let text = model("-- pqflow: partition_by=sub\n-- pqflow: delete_missing=true\n")
        .replace("unique_key=id", "unique_key=[\"id\", \"sub\"]");
    let first = [
        t("1", "a", 1, "one"),
        t("1", "b", 1, "eins"),
        t("2", "b", 1, "two"),
    ];
    let p = project(&text, &first).await;
    run_on(&p, 2).await.unwrap();
    write_src(&p, &[t("1", "b", 5, "uno"), t("2", "b", 1, "two")]).await;
    run_on(&p, 9).await.unwrap();
    assert_eq!(
        versions(&p).await,
        ["1|eins|1|5", "1|one|1|9", "1|uno|5|0", "2|two|1|0"]
    );
}

#[tokio::test]
async fn a_new_column_is_null_in_the_old_versions() {
    let settings = "-- pqflow: on_schema_change=append_new_columns\n";
    let p = project(&model(settings), &[t("1", "a", 1, "one")]).await;
    run(&p).await.unwrap();
    let wider = model(settings).replace("val FROM", "val, id + 1 AS more FROM");
    p.write("models/m.sql", &wider);
    write_src(&p, &[t("1", "a", 2, "eins")]).await;
    run(&p).await.unwrap();
    let found = select(&p, "SELECT val, coalesce(more, 0) FROM o ORDER BY ts").await;
    assert_eq!(found, ["one|0", "eins|2"]);

    p.write("models/m.sql", &model(settings).replace("sub, ", ""));
    let error = format!("{:#}", run(&p).await.unwrap_err());
    assert!(error.contains("to start a new history"), "{error}");
    assert!(!error.contains("--full-refresh"), "{error}");
}

#[tokio::test]
async fn rows_that_make_no_history_fail_and_keep_the_output() {
    let p = project(&model(""), &[t("1", "a", 1, "one")]).await;
    run(&p).await.unwrap();
    for (rows, expected) in [
        (
            vec![t("1", "a", 2, "x"), t("1", "a", 2, "y")],
            "cannot tell which one came first",
        ),
        (vec![t("NULL", "a", 2, "x")], "NULL in unique_key (id)"),
    ] {
        let rows = [rows, vec![t("2", "a", 2, "two")]].concat();
        write_src(&p, &rows).await;
        let error = format!("{:#}", run(&p).await.unwrap_err());
        assert!(error.contains(expected), "{error}");
        assert_eq!(versions(&p).await, ["1|one|1|0"]);
    }
    let no_time = "(3, 'a', NULL, 'three')".to_string();
    write_src(&p, &[t("2", "a", 2, "two"), no_time]).await;
    let error = format!("{:#}", run_full(&p).await.unwrap_err());
    assert!(error.contains("NULL in ts"), "{error}");
}

#[tokio::test]
async fn names_that_it_uses_are_refused() {
    for (column, expected) in [
        (
            "valid_to",
            "has a column named 'valid_to', which keep_history adds",
        ),
        ("__pqflow_next", "and keep_history uses names like it"),
    ] {
        let text = model("").replace("val FROM", &format!("val, 1 AS {column} FROM"));
        let p = project(&text, &[t("1", "a", 1, "one")]).await;
        let error = format!("{:#}", run(&p).await.unwrap_err());
        assert!(error.contains(expected), "{error}");
    }
}

/// Before the model is built, the catalog plans its columns.
#[tokio::test]
async fn the_catalog_has_the_two_columns() {
    let p = project(&model(""), &[t("1", "a", 1, "one")]).await;
    p.write(
        "models/now.sql",
        "SELECT id, val, valid_from FROM m WHERE valid_to IS NULL",
    );
    for is_built in [false, true] {
        if is_built {
            run(&p).await.unwrap();
        }
        let loaded = load_project(p.path()).unwrap();
        let catalog = catalog(&Work::on(&loaded)).await.unwrap();
        let json = to_json(&catalog).unwrap();
        for expected in ["\"valid_from\"", "\"valid_to\"", "\"keep_history\": true"] {
            assert!(json.contains(expected), "built {is_built}: {json}");
        }
    }
}

/// A unit test gives the rows of the inputs, and checks what the SQL makes of them.
#[tokio::test]
async fn a_unit_test_sees_the_select() {
    let text = model("").replace("id, sub, ts, val", "id, ts");
    let p = project(&text, &[t("1", "a", 1, "one")]).await;
    let test =
        "[unit_tests.u]\nmodel = \"m\"\ngiven.src = [{ id = 1, sub = \"a\", ts = \"2026-01-01 00:00:00\", val = \"x\" }]\n\
                expect = [{ id = 1, ts = \"2026-01-01 00:00:00\" }]\n";
    let config = "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n";
    p.write("pqflow.toml", &format!("{config}{test}"));
    let loaded = load_project(p.path()).unwrap();
    let outcomes = unit_tests::run(&loaded).await.unwrap();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].failure, None);
}
