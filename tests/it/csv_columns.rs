//! `columns` of a CSV source: the types that aren't left to a guess.

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::state::STATE_FILE;
use pqflow::internals::{load_project, Work};

/// A project whose source `t` has `path` and `keys`, and whose model `m` is `sql`.
fn project(path: &str, keys: &str, sql: &str) -> TempProject {
    let project = TempProject::new();
    std::fs::create_dir_all(project.path().join("data/t")).unwrap();
    configure(&project, path, keys);
    project.write("models/m.sql", sql);
    project
}

fn configure(project: &TempProject, path: &str, keys: &str) {
    let source = format!("t = {{ path = \"{path}\", format = \"csv\"{keys} }}");
    let config = format!("output_dir = \"out\"\n[sources]\n{source}\n");
    project.write("pqflow.toml", &config);
}

/// How many models a run built that skips what is up to date.
async fn run(project: &TempProject) -> anyhow::Result<usize> {
    let loaded = load_project(project.path())?;
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let built = runner::run_with(&Work::on(&loaded), &options).await?;
    Ok(built.len())
}

async fn run_error(project: &TempProject) -> String {
    format!("{:#}", run(project).await.unwrap_err())
}

/// The rows of `m`, each with its cells between bars.
async fn rows(project: &TempProject) -> Vec<String> {
    run(project).await.unwrap();
    let ctx = SessionContext::new();
    let file = project.path().join("out/m.parquet");
    let options = ParquetReadOptions::default();
    let frame = ctx.read_parquet(file.to_str().unwrap(), options).await;
    let mut rows = Vec::new();
    for batch in frame.unwrap().collect().await.unwrap() {
        for row in 0..batch.num_rows() {
            let cells = batch.columns().iter().map(|c| match c.is_null(row) {
                true => "NULL".to_string(),
                false => array_value_to_string(c, row).unwrap(),
            });
            rows.push(cells.collect::<Vec<_>>().join("|"));
        }
    }
    rows
}

const TEXT: &str = ", columns = { postcode = \"text\" }";

#[tokio::test]
async fn a_declared_column_keeps_its_zeros_and_the_others_are_guessed() {
    let sql = "SELECT postcode, amount, arrow_typeof(amount) AS t FROM t ORDER BY 1";
    let p = project("data/t.csv", TEXT, sql);
    p.write(
        "data/t.csv",
        "postcode,amount\n00123,1.50\n04567,2.25\n,3\n",
    );
    assert_eq!(
        rows(&p).await,
        [
            "00123|1.5|Float64",
            "04567|2.25|Float64",
            "NULL|3.0|Float64"
        ]
    );
}

#[tokio::test]
async fn files_that_differ_all_give_the_declared_type() {
    let sql = "SELECT postcode, amount FROM t ORDER BY amount";
    let p = project("data/t", TEXT, sql);
    p.write("data/t/a.csv", "postcode,amount\n00123,1\n");
    p.write("data/t/b.csv", "amount,postcode\n2,D-04567\n");
    p.write("data/t/c.csv", "amount\n3\n");
    p.write("data/t/d.csv", "postcode,amount\n");
    assert_eq!(rows(&p).await, ["00123|1", "D-04567|2", "NULL|3"]);
}

#[tokio::test]
async fn files_that_only_differ_in_a_declared_column_are_read_together() {
    let p = project("data/t", TEXT, "SELECT postcode FROM t ORDER BY 1");
    p.write("data/t/a.csv", "postcode,amount\n00123,1\n");
    p.write("data/t/b.csv", "postcode,amount\nD-04567,2\n");
    assert_eq!(rows(&p).await, ["00123", "D-04567"]);
}

#[tokio::test]
async fn a_value_that_is_no_number_after_many_rows_is_read_as_text() {
    let sql = "SELECT count(*) AS n, sum(TRY_CAST(quantity AS BIGINT)) AS pieces FROM t";
    let p = project("data/t.csv", ", columns = { quantity = \"text\" }", sql);
    let numbers: String = (1..=1200).map(|n| format!("{n},1\n")).collect();
    p.write("data/t.csv", &format!("id,quantity\n{numbers}1201,N/A\n"));
    assert_eq!(rows(&p).await, ["1201|1200"]);

    configure(&p, "data/t.csv", ", columns = { quantity = \"bigint\" }");
    let error = run_error(&p).await;
    assert!(error.contains("Error while parsing value 'N/A'"), "{error}");
}

#[tokio::test]
async fn every_type_is_read() {
    let columns =
        ", columns = { a = \"text\", b = \"BigInt\", c = \"double\", d = \"decimal(10, 2)\", \
                   e = \"boolean\", f = \"date\", g = \"timestamp\", h = \"decimal\" }";
    let names = ["a", "b", "c", "d", "e", "f", "g", "h"];
    let typeof_each = names.map(|n| format!("arrow_typeof({n}) AS t{n}"));
    let sql = format!("SELECT *, {} FROM t", typeof_each.join(", "));
    let p = project("data/t.csv", columns, &sql);
    p.write(
        "data/t.csv",
        "a,b,c,d,e,f,g,h\n1,2,3,4,true,2026-01-02,2026-01-02T10:00:00+02:00,5\n",
    );
    assert_eq!(
        rows(&p).await,
        [
            "1|2|3.0|4.00|true|2026-01-02|2026-01-02T08:00:00|5.00000000000000000000|Utf8|Int64|\
          Float64|Decimal128(10, 2)|Boolean|Date32|Timestamp(µs)|Decimal128(38, 20)"
        ]
    );
}

#[tokio::test]
async fn without_a_header_the_columns_are_named_by_their_place() {
    let columns = ", has_header = false, columns = { column_1 = \"text\" }";
    let sql = "SELECT column_1, column_2 FROM t ORDER BY 2";
    let p = project("data/t", columns, sql);
    p.write("data/t/a.csv", "00123,1\n");
    p.write("data/t/b.csv", "D-1,2\n");
    assert_eq!(rows(&p).await, ["00123|1", "D-1|2"]);
}

#[tokio::test]
async fn a_column_that_no_file_has_fails_with_those_there_are() {
    let columns = ", columns = { Postcode = \"text\" }";
    let expected = "source 't' has no column 'Postcode' to give a type to; its columns are \
                    postcode, amount";
    for (path, files) in [
        ("data/t.csv", vec![("data/t.csv", "postcode,amount\n1,1\n")]),
        (
            "data/t",
            vec![
                ("data/t/a.csv", "postcode,amount\n1,1\n"),
                ("data/t/b.csv", "postcode,amount\n1,1\n"),
            ],
        ),
        (
            "data/t",
            vec![
                ("data/t/a.csv", "postcode\n1\n"),
                ("data/t/b.csv", "amount\n1\n"),
            ],
        ),
    ] {
        let p = project(path, columns, "SELECT * FROM t");
        for (file, text) in files {
            p.write(file, text);
        }
        let error = run_error(&p).await;
        assert!(error.contains(expected), "{path}: {error}");
    }
}

#[tokio::test]
async fn only_another_type_builds_the_models_again() {
    let p = project("data/t.csv", "", "SELECT * FROM t");
    p.write("data/t.csv", "postcode,amount\n00123,1.50\n");
    assert_eq!(run(&p).await.unwrap(), 1);
    let state = || std::fs::read_to_string(p.path().join("out").join(STATE_FILE)).unwrap();
    assert!(!state().contains("columns"), "{}", state());

    for (keys, built) in [
        (TEXT, 1),
        (TEXT, 0),
        (", columns = { postcode = \" TEXT\" }", 0),
        (", columns = { postcode = \"decimal(5, 0)\" }", 1),
        (", columns = { postcode = \"decimal(5)\" }", 0),
        ("", 1),
    ] {
        configure(&p, "data/t.csv", keys);
        assert_eq!(run(&p).await.unwrap(), built, "{keys}");
    }
}

#[tokio::test]
async fn the_catalog_shows_the_declared_type() {
    let p = project("data/t.csv", TEXT, "SELECT * FROM t");
    p.write("data/t.csv", "postcode,amount\n00123,1.50\n");
    let loaded = load_project(p.path()).unwrap();
    let json = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    let column = &json["sources"][0]["columns"][0];
    assert_eq!(column["name"], "postcode", "{json}");
    assert!(column["type"].as_str().unwrap().contains("Utf8"), "{json}");
}
