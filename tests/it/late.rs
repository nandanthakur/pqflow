//! `late`: a merge that also reads the rows from some days before the newest one it has.

use crate::common::TempProject;
use crate::merge::{
    dag_error, project, rows, run, run_full, t, write_src, INCREMENTAL, KEY, SELECT,
};
use crate::merge_history::{select, versions};

const HISTORY: &str = "-- pqflow: keep_history=true\n";
const LATE: &str = "-- pqflow: late=\"10 days\"\n";
const WHEN: &str = "-- pqflow: delete_when=\"val = 'gone'\"\n";
const MISSING: &str = "-- pqflow: delete_missing=true\n";

fn model(settings: &str) -> String {
    format!("{INCREMENTAL}{KEY}{LATE}{settings}{SELECT}")
}

fn history(settings: &str) -> String {
    model(&format!("{HISTORY}{settings}"))
}

async fn source(p: &TempProject, rows: &[(&str, u32, &str)]) {
    let rows: Vec<String> = rows.iter().map(|(id, d, v)| t(id, "a", *d, v)).collect();
    write_src(p, &rows).await;
}

async fn started(model: &str, rows: &[(&str, u32, &str)]) -> TempProject {
    let p = project(model, &[t("1", "a", 1, "one")]).await;
    source(&p, rows).await;
    run(&p).await.unwrap();
    p
}

#[test]
fn it_needs_a_key_and_whole_days() {
    for (header, expected) in [
        (
            format!("{INCREMENTAL}{LATE}"),
            "model 'm' sets late but no unique_key",
        ),
        (
            format!("{INCREMENTAL}{KEY}-- pqflow: late=soon\n"),
            "model 'm' has late 'soon'; expected a whole number of days like \"7 days\", or a number",
        ),
        (
            format!("{INCREMENTAL}{KEY}-- pqflow: late=0\n"),
            "model 'm' has late '0'",
        ),
        (
            format!("{INCREMENTAL}{KEY}-- pqflow: late=-5\n"),
            "model 'm' has late '-5'",
        ),
    ] {
        let error = dag_error(&format!("{header}{SELECT}"));
        assert!(error.contains(expected), "{error}");
    }
}

/// The case of issue 329: another key has a newer change already.
#[tokio::test]
async fn a_late_version_gets_its_place_in_a_history() {
    let first = [("1", 10, "Berlin"), ("1", 20, "Hamburg"), ("2", 25, "Bonn")];
    let p = started(&history(""), &first).await;
    let all = [&first[..], &[("1", 16, "Munich")]].concat();
    source(&p, &all).await;
    let expected = [
        "1|Berlin|10|16",
        "1|Munich|16|20",
        "1|Hamburg|20|0",
        "2|Bonn|25|0",
    ];
    for again in ["the late row", "nothing new", "still nothing new"] {
        run(&p).await.unwrap();
        assert_eq!(versions(&p).await, expected, "{again}");
    }

    source(&p, &[("1", 14, "too late")]).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, expected, "before the window");
}

/// The row that says so is still in the source, or it has gone since.
#[tokio::test]
async fn a_late_version_of_a_deleted_key_ends_with_it() {
    for keeps_mark in [true, false] {
        let first = [("1", 10, "Berlin"), ("1", 20, "gone"), ("2", 22, "Bonn")];
        let p = started(&history(WHEN), &first).await;
        assert_eq!(versions(&p).await, ["1|Berlin|10|20", "2|Bonn|22|0"]);
        let late = ("1", 16, "Munich");
        match keeps_mark {
            true => source(&p, &[&first[..], &[late]].concat()).await,
            false => source(&p, &[late, first[2]]).await,
        }
        for _ in 0..3 {
            run(&p).await.unwrap();
            assert_eq!(
                versions(&p).await,
                ["1|Berlin|10|16", "1|Munich|16|20", "2|Bonn|22|0"],
                "{keeps_mark}"
            );
        }
        // One that comes back is there again.
        source(&p, &[("1", 24, "Ulm")]).await;
        run(&p).await.unwrap();
        assert_eq!(versions(&p).await[2], "1|Ulm|24|0");
    }
}

/// With `delete_missing` the SELECT says which keys there are, so one that is back is there.
#[tokio::test]
async fn a_key_that_the_select_has_again_is_not_deleted() {
    let first = [("1", 10, "Berlin"), ("2", 22, "Bonn")];
    let p = started(&history(MISSING), &first).await;
    source(&p, &[("2", 22, "Bonn")]).await;
    run(&p).await.unwrap();
    assert!(!versions(&p).await[0].ends_with("|0"));
    source(&p, &[("1", 16, "Munich"), ("2", 22, "Bonn")]).await;
    run(&p).await.unwrap();
    assert_eq!(
        versions(&p).await,
        ["1|Berlin|10|16", "1|Munich|16|0", "2|Bonn|22|0"]
    );
}

#[tokio::test]
async fn a_full_refresh_gives_the_same_history() {
    let first = [("1", 10, "Berlin"), ("1", 20, "gone"), ("2", 22, "Bonn")];
    let p = started(&history(WHEN), &first).await;
    source(&p, &[("1", 16, "Munich")]).await;
    run_full(&p).await.unwrap();
    assert_eq!(
        versions(&p).await,
        ["1|Berlin|10|16", "1|Munich|16|20", "2|Bonn|22|0"]
    );
}

#[tokio::test]
async fn without_a_history_a_late_row_replaces_only_older_ones() {
    let first = [("1", 20, "new"), ("2", 10, "old"), ("3", 25, "x")];
    let p = started(&model(""), &first).await;
    source(
        &p,
        &[("1", 18, "late"), ("2", 18, "late"), ("4", 18, "late")],
    )
    .await;
    for _ in 0..2 {
        run(&p).await.unwrap();
        assert_eq!(
            rows(&p, false).await,
            ["1|a|new", "2|a|late", "3|a|x", "4|a|late"]
        );
    }
}

#[tokio::test]
async fn a_late_mark_deletes_only_older_rows() {
    let first = [("1", 20, "new"), ("2", 10, "old"), ("3", 25, "x")];
    let p = started(&model(WHEN), &first).await;
    source(&p, &[("1", 18, "gone"), ("2", 18, "gone")]).await;
    run(&p).await.unwrap();
    assert_eq!(rows(&p, false).await, ["1|a|new", "3|a|x"]);
}

/// Adding the setting reads the late rows on the next run, and builds nothing from the start.
#[tokio::test]
async fn it_can_be_added_to_a_history() {
    let p = started(&history("").replace(LATE, ""), &[("1", 20, "Hamburg")]).await;
    source(&p, &[("1", 16, "Munich")]).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|Hamburg|20|0"]);
    p.write("models/m.sql", &history(""));
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|Munich|16|20", "1|Hamburg|20|0"]);
}

#[tokio::test]
async fn dates_have_days_and_fractions_have_neither() {
    let dates = history("").replace(" ts,", " CAST(ts AS DATE) AS ts,");
    let p = started(&dates, &[("1", 20, "Hamburg")]).await;
    source(&p, &[("1", 16, "Munich")]).await;
    run(&p).await.unwrap();
    assert_eq!(versions(&p).await, ["1|Munich|16|20", "1|Hamburg|20|0"]);

    for settings in [HISTORY, ""] {
        let numbers = model(settings).replace(" ts,", " date_part('day', ts) AS ts,");
        let p = project(&numbers, &[t("1", "a", 1, "one")]).await;
        let error = format!("{:#}", run(&p).await.unwrap_err());
        let expected = "model 'm' sets late, but its updated_at is";
        assert!(error.contains(expected), "{error}");
    }
}

/// The model `m` whose `updated_at` is the day as a number of this type.
fn counted(data_type: &str, settings: &str) -> String {
    let ts = format!(" CAST(date_part('day', ts) AS {data_type}) AS ts,");
    let settings = format!("{INCREMENTAL}{KEY}{settings}{SELECT}");
    settings.replace(" ts,", &ts)
}

#[tokio::test]
async fn each_form_names_the_one_that_fits() {
    let days = counted("BIGINT", LATE);
    let number = format!("{INCREMENTAL}{KEY}-- pqflow: late=10\n{SELECT}");
    for (sql, expected) in [
        (
            days,
            "its updated_at is bigint, which needs a number without a unit, such as 1000",
        ),
        (number, "which needs days, such as \"7 days\""),
    ] {
        let p = project(&sql, &[t("1", "a", 1, "one")]).await;
        let error = format!("{:#}", run(&p).await.unwrap_err());
        assert!(error.contains(expected), "{error}");
    }
}

/// The last number is larger than any of the types can be, and than the newest row.
#[tokio::test]
async fn a_counter_goes_back_by_a_number() {
    for data_type in [
        "BIGINT",
        "INT",
        "TINYINT",
        "BIGINT UNSIGNED",
        "TINYINT UNSIGNED",
    ] {
        for late in ["5", "100", "18446744073709551615"] {
            let settings = format!("-- pqflow: late={late}\n");
            let first = [("1", 20, "new"), ("2", 10, "old"), ("3", 25, "x")];
            let p = started(&counted(data_type, &settings), &first).await;
            source(
                &p,
                &[("1", 19, "late"), ("2", 20, "late"), ("4", 19, "too late")],
            )
            .await;
            run(&p).await.unwrap();
            let rows = rows(&p, false).await;
            let found: Vec<_> = rows.iter().map(String::as_str).collect();
            let all = ["1|a|new", "2|a|late", "3|a|x", "4|a|too late"];
            let expected = if late == "5" { &all[..3] } else { &all[..] };
            assert_eq!(found, expected, "{data_type} {late}");
        }
    }
}

#[tokio::test]
async fn a_late_version_of_a_counter_gets_its_place() {
    let settings = format!("{HISTORY}-- pqflow: late=10\n");
    let p = project(&counted("BIGINT", &settings), &[t("1", "a", 1, "one")]).await;
    source(&p, &[("1", 10, "Berlin"), ("1", 20, "Hamburg")]).await;
    run(&p).await.unwrap();
    source(&p, &[("1", 16, "Munich")]).await;
    for _ in 0..2 {
        run(&p).await.unwrap();
        let sql = "SELECT val, valid_from, valid_to FROM o ORDER BY valid_from";
        assert_eq!(
            select(&p, sql).await,
            ["Berlin|10|16", "Munich|16|20", "Hamburg|20|"]
        );
    }
}
