//! `pqflow diff`: how the output of a model differs from that in another `output_dir`.

use crate::common::TempProject;
use pqflow::Project;
use std::process::Command;

const REPORT: &str = "SELECT country, sum(euros) AS euros FROM orders GROUP BY country";
const LARGE: &str =
    "SELECT country, sum(euros) AS euros FROM orders WHERE euros >= 5 GROUP BY country";
const LATEST: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                      -- pqflow: unique_key=id\n";

/// A project that has built `prod`, and then with `then` also `out`.
fn project(first: &str, then: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write(
        "data/orders.csv",
        "id,country,euros,ts\n1,AT,10,1\n2,DE,20,2\n3,DE,2,3\n",
    );
    for (folder, sql) in [("prod", first), ("out", then)] {
        write_to(&p, folder);
        p.write("models/report.sql", sql);
        succeeds(&p, &["run"]);
    }
    p
}

fn write_to(p: &TempProject, output_dir: &str) {
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"{output_dir}\"\n[sources]\norders = \"data/orders.csv\"\n"),
    );
}

fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = String::from_utf8([o.stdout, o.stderr].concat()).unwrap();
    (o.status.success(), text)
}

fn succeeds(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(ok, "{args:?}: {text}");
    text
}

fn fails(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(!ok, "{args:?}: {text}");
    text
}

/// The lines of `pqflow diff report prod`, those of its tables without the spaces.
fn diff(p: &TempProject) -> Vec<String> {
    let text = succeeds(p, &["diff", "report", "prod"]);
    let lines = text.lines().filter(|line| !line.starts_with("+-"));
    lines
        .map(|line| match line.starts_with('|') {
            true => line.replace(' ', ""),
            false => line.to_string(),
        })
        .collect()
}

/// Case H02 of pqflow-testbed.
#[test]
fn shows_the_rows_that_only_one_side_has() {
    let p = project(REPORT, LARGE);
    assert_eq!(
        diff(&p),
        [
            "report: 2 rows here, 2 rows in prod",
            "1 row is only here:",
            "|country|euros|",
            "|DE|20|",
            "1 row is only in prod:",
            "|country|euros|",
            "|DE|22|",
        ]
    );
    let text = fails(&p, &["diff", "report", "prod", "--exit-code"]);
    assert!(text.contains("| country | euros |"), "{text}");
    assert!(text.contains("'report' differs from prod"), "{text}");
}

#[test]
fn the_same_rows_in_another_order_are_no_difference() {
    let p = project(REPORT, &format!("{REPORT} ORDER BY euros DESC"));
    assert_eq!(
        diff(&p),
        ["report: 2 rows here and in prod, without a difference"]
    );
    succeeds(&p, &["diff", "report", "prod", "--exit-code"]);
}

/// A row that is there twice isn't the same as one that is there once.
#[test]
fn counts_rows_that_are_repeated() {
    let twice = "SELECT 1 AS n UNION ALL SELECT 1 UNION ALL SELECT NULL";
    let p = project(twice, "SELECT 1 AS n UNION ALL SELECT NULL");
    assert_eq!(
        diff(&p),
        [
            "report: 2 rows here, 3 rows in prod",
            "1 row is only in prod:",
            "|n|",
            "|1|",
        ]
    );
}

#[test]
fn with_a_unique_key_it_finds_the_changed_rows() {
    let select = |euros: &str, rows: &str| {
        format!("{LATEST}SELECT id, {euros} AS euros, country, ts FROM orders WHERE {rows}")
    };
    let p = project(
        &select("euros", "id < 3"),
        &select("CASE WHEN id = 2 THEN NULL ELSE euros END", "id > 1"),
    );
    assert_eq!(
        diff(&p),
        [
            "report: 2 rows here, 2 rows in prod",
            "1 row is only here:",
            "|id|euros|country|ts|",
            "|3|2|DE|3|",
            "1 row is only in prod:",
            "|id|euros|country|ts|",
            "|1|10|AT|1|",
            "1 row has other values (euros in 1):",
            "|id|euroshere|eurosinprod|",
            "|2||20|",
        ]
    );
}

/// Every version of a row counts, so the key is that of a version.
#[test]
fn the_versions_of_a_history_are_rows_of_their_own() {
    let history = format!("{LATEST}-- pqflow: keep_history=true\nSELECT id, euros, ts FROM orders");
    let p = project(&history, &history);
    p.write("data/orders.csv", "id,country,euros,ts\n1,AT,15,4\n");
    succeeds(&p, &["run"]);
    let text = diff(&p).join("\n");
    assert!(text.contains("1 row is only here:"), "{text}");
    assert!(
        text.contains("1 row has other values (valid_to in 1):"),
        "{text}"
    );
}

#[test]
fn names_the_columns_that_differ_and_compares_the_others() {
    let p = project(
        "SELECT id, euros, country FROM orders",
        "SELECT id, CAST(euros AS DOUBLE) AS euros, ts FROM orders",
    );
    assert_eq!(
        diff(&p),
        [
            "report: 3 rows here, 3 rows in prod",
            "column ts is only here",
            "column country is only in prod",
            "column euros is Float64 here, and Int64 in prod",
            "the rows are the same in the columns that both have",
        ]
    );
    fails(&p, &["diff", "report", "prod", "--exit-code"]);
}

/// Without one value for each key there is nothing to pair.
#[test]
fn a_key_that_is_repeated_there_compares_whole_rows() {
    let p = project(
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         SELECT 1 AS id, euros, ts FROM orders",
        &format!("{LATEST}SELECT id, euros, ts FROM orders"),
    );
    let text = diff(&p).join("\n");
    assert!(text.contains("2 rows are only here:"), "{text}");
    assert!(!text.contains("other values"), "{text}");
}

#[test]
fn shows_only_some_of_many_rows() {
    let many = |n: u32| format!("SELECT value AS n FROM generate_series(1, {n})");
    let p = project(&many(5), &many(2005));
    let text = diff(&p);
    assert_eq!(text[1], "2,000 rows are only here, such as:");
    assert_eq!(text.len(), 2 + 1 + 5);
}

#[test]
fn says_what_can_not_be_compared() {
    let p = project(REPORT, LARGE);
    p.write("models/new.sql", "SELECT 1 AS n");
    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT * FROM report",
    );
    for (model, folder, why) in [
        ("nope", "prod", "unknown model 'nope'"),
        ("v", "prod", "'v' is a view"),
        (
            "new",
            "prod",
            "'new' has not been built; run `pqflow run` first",
        ),
        ("report", "prd", "'report' has not been built in prd"),
        ("report", "out", "is the output_dir of this project"),
    ] {
        let text = fails(&p, &["diff", model, folder]);
        assert!(text.contains(why), "{model} {folder}: {text}");
    }
    let partitioned = format!("-- pqflow: partition_by=country\n{REPORT}");
    p.write("models/report.sql", &partitioned);
    succeeds(&p, &["run"]);
    let text = fails(&p, &["diff", "report", "prod"]);
    assert!(
        text.contains("is a file in prod and a folder here"),
        "{text}"
    );
}

#[tokio::test]
async fn a_program_gets_the_numbers() {
    let p = project(REPORT, LARGE);
    let project = Project::load(p.path()).unwrap();
    let diff = project.diff("report", "prod").await.unwrap();
    assert!(!diff.is_same());
    assert_eq!((diff.rows_here, diff.rows_there), (2, 2));
    assert_eq!((diff.only_here, diff.only_there, diff.changed), (1, 1, 0));
}
