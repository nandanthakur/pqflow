//! `format` of a column: dates, times and numbers written in another way.

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};

fn project(source: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data/t")).unwrap();
    configure(&p, source);
    p.write("models/m.sql", sql);
    p
}

fn configure(p: &TempProject, source: &str) {
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\nt = {{ {source} }}\n"),
    );
}

/// How many models a run built that skips what is up to date.
async fn run(p: &TempProject) -> anyhow::Result<usize> {
    let loaded = load_project(p.path())?;
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    Ok(runner::run_with(&Work::on(&loaded), &options).await?.len())
}

async fn error(p: &TempProject) -> String {
    format!("{:#}", run(p).await.unwrap_err())
}

/// The rows of `m`, each with its cells between bars.
async fn rows(p: &TempProject) -> Vec<String> {
    run(p).await.unwrap();
    let file = p.path().join("out/m.parquet");
    let options = ParquetReadOptions::default();
    let ctx = SessionContext::new();
    let frame = ctx.read_parquet(file.to_str().unwrap(), options).await;
    let mut rows = Vec::new();
    for batch in frame.unwrap().collect().await.unwrap() {
        for row in 0..batch.num_rows() {
            let cells = (batch.columns().iter()).map(|c| array_value_to_string(c, row).unwrap());
            rows.push(cells.collect::<Vec<_>>().join("|"));
        }
    }
    rows
}

const KEYS: &str = "columns = { day = { type = \"date\", format = \"%d.%m.%Y\" }, \
                    at = { type = \"timestamp\", format = \"%d.%m.%y %H:%M\" }, \
                    amount = { type = \"decimal(10, 2)\", format = \"1.234,56\" }, \
                    pieces = { type = \"bigint\", format = \"1.234,56\" } }";
const SQL: &str =
    "SELECT id, day, at, amount, pieces, arrow_typeof(amount) AS t FROM t ORDER BY id";
const TEXT: &str = "id;day;at;amount;pieces\n1;31.12.2026;01.02.26 08:30;-1.234,50;1.000\n2;;;;\n";

#[tokio::test]
async fn german_values_are_read() {
    let expected = [
        "1|2026-12-31|2026-02-01T08:30:00|-1234.50|1000|Decimal128(10, 2)",
        "2|||||Decimal128(10, 2)",
    ];
    let one = format!("path = \"data/t.csv\", delimiter = \";\", {KEYS}");
    let p = project(&one, SQL);
    p.write("data/t.csv", TEXT);
    assert_eq!(rows(&p).await, expected);

    // Files that differ, and a filter on the name.
    let folder = one.replace("data/t.csv", "data/t");
    let p = project(
        &format!("{folder}, format = \"csv\", file_name = \"file\""),
        SQL,
    );
    p.write("data/t/a.csv", TEXT);
    p.write("data/t/b.csv", "amount;id\n3,5;3\n");
    let mut all = expected.map(str::to_string).to_vec();
    all.push("3||||3.50||Decimal128(10, 2)".replace("3||||", "3|||"));
    assert_eq!(rows(&p).await, all);
    p.write(
        "models/m.sql",
        "SELECT id, amount FROM t WHERE file = 'b.csv' AND amount > 1",
    );
    assert_eq!(rows(&p).await, ["3|3.50"]);
}

#[tokio::test]
async fn json_and_fixed_files_have_formats_too() {
    let source =
        "path = \"data/t.json\", columns = { n = { type = \"double\", format = \"1,234.56\" } }";
    let p = project(source, "SELECT n, k FROM t ORDER BY k");
    p.write(
        "data/t.json",
        "{\"n\": \"1,000.5\", \"k\": 1}\n{\"n\": null, \"k\": 2}\n",
    );
    assert_eq!(rows(&p).await, ["1000.5|1", "|2"]);

    let source = "path = \"data/t.txt\", format = \"fixed\", columns = { \
                  day = { type = \"date\", format = \"%Y%m%d\", start = 1, width = 8 } }";
    let p = project(source, "SELECT day FROM t ORDER BY day");
    p.write("data/t.txt", "20261231\n\n20260101\n        x\n");
    assert_eq!(rows(&p).await, ["2026-01-01", "2026-12-31", ""]);
}

#[tokio::test]
async fn a_value_that_is_written_in_another_way_fails() {
    let p = project(
        &format!("path = \"data/t.csv\", delimiter = \";\", {KEYS}"),
        SQL,
    );
    for (row, wanted) in [
        (
            "1;;;12.50;",
            "'12.50' in column 'amount' is not written like 1.234,56",
        ),
        ("1;2026-12-31;;;", "2026-12-31"),
        ("1;31.02.2026;;;", "31.02.2026"),
        ("1;;;;1,5", "1.5"),
    ] {
        p.write("data/t.csv", &format!("id;day;at;amount;pieces\n{row}\n"));
        let e = error(&p).await;
        assert!(e.contains(wanted), "{row}: {e}");
    }
}

#[tokio::test]
async fn another_format_builds_the_models_again() {
    let source =
        "path = \"data/t.csv\", columns = { d = { type = \"date\", format = \"%d/%m/%Y\" } }";
    let p = project(source, "SELECT d FROM t");
    p.write("data/t.csv", "d\n01/02/2026\n");
    assert_eq!(rows(&p).await, ["2026-02-01"]);
    assert_eq!(run(&p).await.unwrap(), 0);
    configure(&p, &source.replace("%d/%m", "%m/%d"));
    assert_eq!(rows(&p).await, ["2026-01-02"]);
}

#[test]
fn says_what_does_not_fit() {
    for (column, wanted) in [
        (
            "{ type = \"text\", format = \"%d\" }",
            "format is for a date, a timestamp or a number",
        ),
        (
            "{ type = \"date\", format = \"dd.mm.yyyy\" }",
            "has no % in it",
        ),
        (
            "{ type = \"double\", format = \"#.##0,00\" }",
            "doesn't say how 1234.56 is written",
        ),
        ("{ type = \"double\", format = 1 }", "must be a text"),
        ("{ format = \"%d\" }", "column \"a\" has no type"),
        (
            "{ type = \"date\", start = 1 }",
            "the unknown key \"start\"; the keys are type, format",
        ),
    ] {
        let p = project(
            &format!("path = \"a.csv\", columns = {{ a = {column} }}"),
            "SELECT 1 AS a",
        );
        let e = format!("{:#}", load_project(p.path()).err().unwrap());
        assert!(e.contains(wanted), "{column}: {e}");
    }
}
