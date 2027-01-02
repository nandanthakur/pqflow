//! Files that are no table as they are: lines that are no rows, lines of different lengths, and
//! columns with a fixed place.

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

const TILL: &str = "\u{feff}Kasse \"3, exported 2026-12-29\r\n\r\nid;amount;note\r\n\
                    1;2;a\r\n2;3;\"Total;\r\nof b\"\r\nTotal;5;\r\n\r\n";

#[tokio::test]
async fn lines_that_are_no_rows_are_left_out() {
    let keys = "delimiter = \";\", skip_lines = 2, leave_out_lines = \"^Total\"";
    let sql = "SELECT id + 1 AS id, amount, replace(note, chr(10), '/') AS note FROM t ORDER BY id";
    let p = project(&format!("path = \"data/t.csv\", {keys}"), sql);
    p.write("data/t.csv", TILL);
    let note = "Total;\r/of b";
    assert_eq!(rows(&p).await, ["2|2|a".to_string(), format!("3|3|{note}")]);
    assert_eq!(run(&p).await.unwrap(), 0);
    // Other lines are other rows.
    let all = keys.replace("^Total", "^[2T]");
    configure(&p, &format!("path = \"data/t.csv\", {all}"));
    assert_eq!(rows(&p).await, ["2|2|a"]);
}

#[tokio::test]
async fn a_folder_skips_them_in_every_file() {
    let source = "path = \"data/t\", format = \"csv\", files = \"*.txt\", skip_lines = 1, \
                  file_name = \"file\", encoding = \"latin-1\"";
    let p = project(source, "SELECT id, n, file FROM t ORDER BY id");
    p.write("data/t/a.txt", "exported today\nid,n\n1,x\n");
    p.write("data/t/b.txt", "exported today\nn,id\ny,2\n");
    p.write("data/t/c.txt", "exported today\n");
    assert_eq!(rows(&p).await, ["1|x|a.txt", "2|y|b.txt"]);
}

#[tokio::test]
async fn lines_may_differ_in_length() {
    let text = "id,a,b\n1,x,y\n2,x\n3\n4,x,y,,\n5,,\n6,\"x,\n\"\"y\",z\n";
    let sql = "SELECT id, a, b FROM t ORDER BY id";
    let p = project("path = \"data/t.csv\"", sql);
    p.write("data/t.csv", text);
    assert!(error(&p).await.contains("nequal lengths"));
    configure(&p, "path = \"data/t.csv\", uneven_lines = true");
    let expected = ["1|x|y", "2|x|", "3||", "4|x|y", "5||", "6|x,\n\"y|z"];
    assert_eq!(rows(&p).await, expected);

    // A value without a column is never dropped.
    p.write("data/t.csv", "id,a,b\n\"1\n\",x,y\n2,x,y,z\n");
    let e = error(&p).await;
    assert!(
        e.contains("t.csv has 4 values in line 4, and its header has 3"),
        "{e}"
    );

    let keys = "path = \"data/t.csv\", uneven_lines = true, has_header = false";
    configure(&p, keys);
    p.write(
        "models/m.sql",
        "SELECT column_1 AS a, column_3 AS c FROM t ORDER BY 1",
    );
    p.write("data/t.csv", "1,x\n2,x,y,\n3\n");
    assert_eq!(rows(&p).await, ["1|", "2|y", "3|"]);
}

const BILL: &str = "H20261229\nD0001ACME      0000012345\nD0002Müller \"&\"0000067890 \n\
                    D0003SHORT\nT0003\n";
const BILL_COLUMNS: &str = "columns = { cents = { type = \"bigint\", start = 16, width = 10 }, \
                            number = { start = 2, width = 4 }, carrier = { start = 6, width = 10 } }";

#[tokio::test]
async fn columns_can_have_a_fixed_place() {
    let keys = format!("format = \"fixed\", leave_out_lines = \"^[HT]\", {BILL_COLUMNS}");
    for (path, more) in [
        ("data/t", ""),
        ("data/t/bill.txt", ""),
        ("data/t", ", file_name = \"f\""),
    ] {
        let source = format!("path = \"{path}\", {keys}{more}");
        let p = project(&source, "SELECT * FROM t ORDER BY number");
        p.write("data/t/bill.txt", BILL);
        let file = match more {
            "" => "",
            _ => "|bill.txt",
        };
        let expected = [
            format!("0001|ACME|12345{file}"),
            format!("0002|Müller \"&\"|67890{file}"),
            format!("0003|SHORT|{file}"),
        ];
        assert_eq!(rows(&p).await, expected, "{source}");
    }
}

#[tokio::test]
async fn another_place_builds_the_models_again() {
    let source = format!("path = \"data/t/bill.txt\", format = \"fixed\", {BILL_COLUMNS}");
    let source = format!("{source}, leave_out_lines = \"^[HT]\"");
    let p = project(&source, "SELECT carrier FROM t ORDER BY 1");
    p.write("data/t/bill.txt", BILL);
    assert_eq!(rows(&p).await, ["ACME", "Müller \"&\"", "SHORT"]);
    assert_eq!(run(&p).await.unwrap(), 0);
    configure(
        &p,
        &source.replace("start = 6, width = 10", "start = 6, width = 2"),
    );
    assert_eq!(rows(&p).await, ["AC", "Mü", "SH"]);
}

#[test]
fn says_what_does_not_fit() {
    for (source, wanted) in [
        ("path = \"a.csv\", skip_lines = -1", "skip_lines must be a whole number"),
        ("path = \"a.csv\", skip_lines = \"1\"", "skip_lines must be a whole number"),
        ("path = \"a.csv\", leave_out_lines = \"(\"", "\"(\" is no regular expression"),
        ("path = \"a.csv\", leave_out_lines = 1", "must be a regular expression"),
        ("path = \"a.csv\", uneven_lines = 1", "uneven_lines must be true or false"),
        ("path = \"a.json\", skip_lines = 1", "skip_lines only applies to csv and fixed"),
        ("path = \"a.txt\", format = \"fixed\"", "needs columns, each with a start and a width"),
        (
            "path = \"a.txt\", format = \"fixed\", columns = { a = \"text\" }",
            "must be a table with a start and a width",
        ),
        (
            "path = \"a.txt\", format = \"fixed\", columns = { a = { start = 1 } }",
            "column \"a\" has no width",
        ),
        (
            "path = \"a.txt\", format = \"fixed\", columns = { a = { start = 0, width = 1 } }",
            "start of column \"a\" must be a whole number above zero",
        ),
        (
            "path = \"a.txt\", format = \"fixed\", columns = { a = { start = 1, width = 1, end = 1 } }",
            "the unknown key \"end\"",
        ),
        (
            "path = \"a.txt\", format = \"fixed\", delimiter = \";\", columns = {}",
            "delimiter only applies to csv",
        ),
    ] {
        let p = project(source, "SELECT 1 AS a");
        let e = format!("{:#}", load_project(p.path()).err().unwrap());
        assert!(e.contains(wanted), "{source}: {e}");
    }
}
