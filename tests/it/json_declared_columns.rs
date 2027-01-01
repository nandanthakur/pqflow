//! `columns` of a JSON source: numbers that a guess would read as `DOUBLE` keep all their digits.

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::internals::event::{Event, Events};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::sync::{Arc, Mutex};

/// A project whose source `t` has `path` and `keys`, and whose model `m` is `sql`.
fn project(path: &str, keys: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data/t")).unwrap();
    let source = format!("t = {{ path = \"{path}\", format = \"json\"{keys} }}");
    let config = format!("output_dir = \"out\"\n[sources]\n{source}\n");
    p.write("pqflow.toml", &config);
    p.write("models/m.sql", sql);
    p
}

/// The rows of `m`, each with its cells between bars, and the warnings of the run.
async fn run(p: &TempProject) -> anyhow::Result<(Vec<String>, Vec<String>)> {
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&warnings);
    let options = RunOptions {
        events: Events::to(move |event| {
            if let Event::Warning(text) = event {
                seen.lock().unwrap().push(text);
            }
        }),
        ..RunOptions::default()
    };
    runner::run_with(&Work::on(&load_project(p.path())?), &options).await?;
    let ctx = SessionContext::new();
    let file = p.path().join("out/m.parquet");
    let options = ParquetReadOptions::default();
    let frame = ctx.read_parquet(file.to_str().unwrap(), options).await?;
    let mut rows = Vec::new();
    for batch in frame.collect().await? {
        for row in 0..batch.num_rows() {
            let cells = batch.columns().iter().map(|c| match c.is_null(row) {
                true => "NULL".to_string(),
                false => array_value_to_string(c, row).unwrap(),
            });
            rows.push(cells.collect::<Vec<_>>().join("|"));
        }
    }
    let warnings = warnings.lock().unwrap().clone();
    Ok((rows, warnings))
}

async fn run_error(p: &TempProject) -> String {
    format!("{:#}", run(p).await.unwrap_err())
}

const PAYOUTS: [&str; 2] = [
    r#"{"id": 12345678901234567891, "amount": 0.1}"#,
    r#"{"id": 3, "amount": 0.2}"#,
];
const EXACT: &str = ", columns = { id = \"decimal(38, 0)\", amount = \"decimal(10, 2)\" }";
const SUM: &str = "SELECT max(id) AS id, sum(amount) = 0.3 AS right_sum FROM t";
const RIGHT: &str = "12345678901234567891|true";

#[tokio::test]
async fn declared_numbers_keep_their_digits() {
    let [first, second] = PAYOUTS;
    for (path, files) in [
        ("data/t.json", vec![("data/t.json", PAYOUTS.join("\n"))]),
        (
            "data/t.json",
            vec![("data/t.json", format!("[{}]", PAYOUTS.join(",\n")))],
        ),
        (
            "data/t",
            vec![
                ("data/t/a.json", first.to_string()),
                ("data/t/b.json", second.to_string()),
            ],
        ),
    ] {
        let p = project(path, EXACT, SUM);
        for (file, text) in &files {
            p.write(file, text);
        }
        let (rows, warnings) = run(&p).await.unwrap();
        assert_eq!(rows, [RIGHT], "{files:?}");
        assert!(warnings.is_empty(), "{warnings:?}");
    }
}

#[tokio::test]
async fn every_type_is_read() {
    let columns = ", columns = { a = \"text\", b = \"bigint\", c = \"double\", \
                   d = \"decimal(10, 2)\", e = \"boolean\", f = \"date\", g = \"timestamp\" }";
    let typeof_each = ["a", "b", "c", "d", "e", "f", "g"].map(|n| format!("arrow_typeof({n})"));
    let sql = format!("SELECT *, {} FROM t", typeof_each.join(", "));
    let p = project("data/t.json", columns, &sql);
    // A number can be in quotes, as careful services send it, and a whole one can end in `.0`.
    p.write(
        "data/t.json",
        r#"{"a": "x", "b": 2.0, "c": 3, "d": "4.5", "e": true, "f": "2026-01-02",
            "g": "2026-01-02T10:00:00+02:00", "h": 5}"#
            .replace('\n', "")
            .as_str(),
    );
    assert_eq!(
        run(&p).await.unwrap().0,
        [
            "x|2|3.0|4.50|true|2026-01-02|2026-01-02T08:00:00|5|Utf8|Int64|Float64|\
          Decimal128(10, 2)|Boolean|Date32|Timestamp(µs)"
        ]
    );
}

#[tokio::test]
async fn files_that_guess_other_types_all_give_the_declared_one() {
    let columns = ", columns = { amount = \"decimal(10, 2)\" }";
    let p = project("data/t", columns, "SELECT id, amount FROM t ORDER BY id");
    p.write("data/t/a.json", r#"{"id": 1, "amount": 0.10}"#);
    p.write("data/t/b.json", r#"{"id": 2, "amount": "7.25"}"#);
    p.write("data/t/c.json", r#"{"id": 3}"#);
    p.write("data/t/d.json", r#"{"id": 4, "amount": null}"#);
    assert_eq!(
        run(&p).await.unwrap().0,
        ["1|0.10", "2|7.25", "3|NULL", "4|NULL"]
    );
}

#[tokio::test]
async fn a_column_that_no_file_has_fails_with_those_there_are() {
    for (path, file) in [("data/t.json", "data/t.json"), ("data/t", "data/t/a.json")] {
        let p = project(path, ", columns = { Id = \"bigint\" }", "SELECT * FROM t");
        p.write(file, PAYOUTS[1]);
        let error = run_error(&p).await;
        let expected =
            "source 't' has no column 'Id' to give a type to; its columns are amount, id";
        assert!(error.contains(expected), "{path}: {error}");
    }
}

/// Arrow cuts the decimals off, and takes a number for microseconds or days since 1970.
#[tokio::test]
async fn a_type_that_would_change_the_values_is_refused() {
    let after = |id: &str| format!("{{\"v\": 1}}\n{{\"v\": 2.0}}\n{{\"v\": {id}}}");
    for (data_type, text, expected) in [
        (
            "bigint",
            after("1.5"),
            "is declared bigint, but has numbers with decimals",
        ),
        (
            "timestamp",
            after("1767225600"),
            "is declared timestamp, but has numbers",
        ),
        ("date", after("20454"), "is declared date, but has numbers"),
        (
            "text",
            after("\"n/a\""),
            "is declared text, but has values that aren't in quotes",
        ),
    ] {
        for (path, file) in [("data/t.json", "data/t.json"), ("data/t", "data/t/a.json")] {
            let columns = format!(", columns = {{ v = \"{data_type}\" }}");
            let p = project(path, &columns, "SELECT v FROM t");
            p.write(file, &text);
            let error = run_error(&p).await;
            let expected = format!("source 't' column 'v' {expected}");
            assert!(error.contains(&expected), "{path}: {error}");
        }
    }
}

#[tokio::test]
async fn long_whole_numbers_without_a_declared_type_are_a_warning() {
    let long = PAYOUTS[0];
    let longer = r#"{"id": -123456789012345678901234567890, "amount": 1}"#;
    for text in [long, longer] {
        for (path, file) in [("data/t.json", "data/t.json"), ("data/t", "data/t/b.json")] {
            let p = project(path, "", "SELECT id FROM t");
            if path == "data/t" {
                p.write("data/t/a.json", PAYOUTS[1]);
            }
            p.write(file, &format!("{}\n{text}", PAYOUTS[1]));
            let (_, warnings) = run(&p).await.unwrap();
            let [warning] = &warnings[..] else {
                panic!("{path}: {warnings:?}");
            };
            for part in [
                "source 't' column 'id' has whole numbers of more than 64 bits",
                file,
                "lose digits",
                "columns = { id = \"decimal(38, 0)\" }",
            ] {
                assert!(warning.contains(part), "{part}: {warning}");
            }
        }
    }
}

/// Only whole columns can be declared, so nothing is said about how.
#[tokio::test]
async fn a_long_number_inside_an_object_is_a_warning_too() {
    let p = project("data/t.json", "", "SELECT item['id'] AS id FROM t");
    p.write("data/t.json", r#"{"item": {"id": 12345678901234567891}}"#);
    let (_, warnings) = run(&p).await.unwrap();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains("column 'item'"), "{warnings:?}");
    assert!(!warnings[0].contains("columns ="), "{warnings:?}");
}

#[tokio::test]
async fn numbers_that_fit_are_no_warning() {
    let p = project("data/t.json", "", "SELECT id, v FROM t");
    p.write(
        "data/t.json",
        "{\"id\": 9223372036854775807, \"v\": 1.5}\n{\"id\": -9223372036854775808, \"v\": 1e3}",
    );
    let (rows, warnings) = run(&p).await.unwrap();
    assert_eq!(
        rows,
        ["9223372036854775807|1.5", "-9223372036854775808|1000.0"]
    );
    assert!(warnings.is_empty(), "{warnings:?}");
}
