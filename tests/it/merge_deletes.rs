//! `delete_when` and `delete_missing`: deleted rows leave the output of a `unique_key` model.

use crate::merge::{
    dag_error, project, rows, run, run_full, t, write_src, INCREMENTAL, KEY, SELECT,
};

const WHEN: &str = "-- pqflow: delete_when=\"val = 'gone'\"\n";
const MISSING: &str = "-- pqflow: delete_missing=true\n";

fn model(settings: &str) -> String {
    format!("{INCREMENTAL}{KEY}{settings}{SELECT}")
}

#[test]
fn they_need_a_unique_key_and_a_condition() {
    for (settings, expected) in [
        (
            WHEN.to_string(),
            "model 'm' sets delete_when but no unique_key",
        ),
        (
            MISSING.to_string(),
            "model 'm' sets delete_missing but no unique_key",
        ),
        (
            format!("{KEY}-- pqflow: delete_when=\" \"\n"),
            "model 'm' sets delete_when with no condition",
        ),
    ] {
        let error = dag_error(&format!("{INCREMENTAL}{settings}{SELECT}"));
        assert!(error.contains(expected), "{error}");
    }
}

#[tokio::test]
async fn a_row_that_says_it_was_deleted_removes_its_copy() {
    let first = [
        t("1", "a", 1, "one"),
        t("2", "a", 2, "two"),
        t("3", "a", 3, "gone"),
    ];
    let p = project(&model(WHEN), &first).await;
    run(&p).await.unwrap();
    assert_eq!(
        rows(&p, false).await,
        ["1|a|one", "2|a|two"],
        "also on the first run"
    );

    write_src(&p, &[t("1", "a", 4, "gone"), t("4", "a", 4, "four")]).await;
    run(&p).await.unwrap();
    assert_eq!(rows(&p, false).await, ["2|a|two", "4|a|four"]);

    // It is there again, and the version that says it was deleted is not the newest.
    write_src(&p, &[t("1", "a", 5, "gone"), t("1", "a", 6, "back")]).await;
    run(&p).await.unwrap();
    assert_eq!(rows(&p, false).await, ["1|a|back", "2|a|two", "4|a|four"]);
}

/// The deleted row was the newest one, so the output's newest time goes back.
#[tokio::test]
async fn a_newest_row_can_be_deleted_and_later_ones_still_arrive() {
    let p = project(
        &model(WHEN),
        &[t("1", "a", 1, "one"), t("2", "a", 5, "two")],
    )
    .await;
    run(&p).await.unwrap();
    write_src(&p, &[t("1", "a", 1, "one"), t("2", "a", 6, "gone")]).await;
    run(&p).await.unwrap();
    assert_eq!(rows(&p, false).await, ["1|a|one"]);
    let later = [
        t("1", "a", 1, "one"),
        t("2", "a", 6, "gone"),
        t("3", "a", 7, "three"),
    ];
    write_src(&p, &later).await;
    run(&p).await.unwrap();
    assert_eq!(rows(&p, false).await, ["1|a|one", "3|a|three"]);
}

#[tokio::test]
async fn a_condition_that_is_null_deletes_nothing() {
    let settings = "-- pqflow: delete_when=\"NULLIF(val, 'one') = 'gone'\"\n";
    let p = project(
        &model(settings),
        &[t("1", "a", 1, "one"), t("2", "a", 2, "gone")],
    )
    .await;
    run(&p).await.unwrap();
    assert_eq!(rows(&p, false).await, ["1|a|one"]);
}

#[tokio::test]
async fn a_condition_that_is_none_fails_and_keeps_the_output() {
    let p = project(&model(""), &[t("1", "a", 1, "one")]).await;
    run(&p).await.unwrap();
    for (when, expected) in [
        ("nothing = 1", "nothing"),
        ("val", "it is text"),
        ("val =", "is not a condition on its columns"),
        ("count(*) > 1", "it is about several rows"),
        ("row_number() OVER () > 1", "it is about several rows"),
    ] {
        p.write(
            "models/m.sql",
            &model(&format!("-- pqflow: delete_when=\"{when}\"\n")),
        );
        let error = format!("{:#}", run(&p).await.unwrap_err());
        assert!(
            error.contains("model 'm' has a delete_when"),
            "{when}: {error}"
        );
        assert!(error.contains(expected), "{when}: {error}");
        assert_eq!(rows(&p, false).await, ["1|a|one"], "{when}");
    }
}

/// Without the setting the row stays, which a project may count on.
#[tokio::test]
async fn a_key_that_the_select_lacks_leaves_the_output() {
    let first = [
        t("1", "a", 1, "one"),
        t("2", "a", 2, "two"),
        t("3", "a", 3, "three"),
    ];
    let second = [
        t("2", "a", 2, "two"),
        t("3", "a", 4, "drei"),
        t("4", "a", 4, "four"),
    ];
    for (settings, expected) in [
        ("", vec!["1|a|one", "2|a|two", "3|a|drei", "4|a|four"]),
        (MISSING, vec!["2|a|two", "3|a|drei", "4|a|four"]),
    ] {
        let p = project(&model(settings), &first).await;
        run(&p).await.unwrap();
        write_src(&p, &second).await;
        run(&p).await.unwrap();
        assert_eq!(rows(&p, false).await, expected, "{settings}");
    }
}

#[tokio::test]
async fn every_column_of_a_key_counts_and_partitions_are_rewritten() {
    let settings = "-- pqflow: partition_by=sub\n-- pqflow: delete_missing=true\n";
    let sql = model(settings).replace("unique_key=id", "unique_key=[\"id\", \"sub\"]");
    let first = [
        t("1", "a", 1, "one"),
        t("1", "b", 1, "eins"),
        t("2", "b", 1, "two"),
    ];
    let p = project(&sql, &first).await;
    run(&p).await.unwrap();
    write_src(&p, &[t("1", "b", 1, "eins"), t("2", "b", 1, "two")]).await;
    run(&p).await.unwrap();
    assert_eq!(rows(&p, true).await, ["1|b|eins", "2|b|two"]);
    assert!(!p.path().join("out/m/sub=a").exists());
}

#[tokio::test]
async fn a_select_without_rows_fails_instead_of_removing_everything() {
    let p = project(&model(MISSING), &[t("1", "a", 1, "one")]).await;
    run(&p).await.unwrap();
    let empty = format!("{} WHERE id > 100", model(MISSING));
    p.write("models/m.sql", &empty);
    let error = format!("{:#}", run(&p).await.unwrap_err());
    assert!(
        error.contains("delete_missing would remove every row"),
        "{error}"
    );
    assert_eq!(rows(&p, false).await, ["1|a|one"]);
    run_full(&p).await.unwrap();
}

#[tokio::test]
async fn both_can_be_set_together() {
    let p = project(
        &model(&format!("{WHEN}{MISSING}")),
        &[
            t("1", "a", 1, "one"),
            t("2", "a", 1, "two"),
            t("3", "a", 1, "three"),
        ],
    )
    .await;
    run(&p).await.unwrap();
    write_src(&p, &[t("2", "a", 2, "gone"), t("3", "a", 1, "three")]).await;
    run(&p).await.unwrap();
    assert_eq!(rows(&p, false).await, ["3|a|three"]);
}
