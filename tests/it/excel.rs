//! Excel and OpenDocument sources, over workbooks the tests build.

use crate::common::{
    workbook::{ods, xlsx, Cell, Cell::*, Sheet},
    TempProject,
};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::internals::load_project;
use std::process::{Command, Output};

fn project(sources: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data/months")).unwrap();
    sources_are(&p, sources);
    p.write("models/m.sql", "SELECT * FROM t");
    p
}

fn sources_are(p: &TempProject, sources: &str) {
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n{sources}\n"),
    );
}

fn save(p: &TempProject, rel: &str, sheets: &[Sheet]) {
    std::fs::write(p.path().join(rel), xlsx(sheets)).unwrap();
}

fn cli(p: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn run(p: &TempProject) -> String {
    let o = cli(p, &["run"]);
    assert!(o.status.success(), "{}", text(&o));
    text(&o)
}

fn fails(p: &TempProject, wants: &str) {
    let o = cli(p, &["run"]);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(text(&o).contains(wants), "{}", text(&o));
}

/// `name type` of every column of the model's output, then its rows as `a|b`.
async fn output(p: &TempProject, order: &str) -> (Vec<String>, Vec<String>) {
    let ctx = SessionContext::new();
    let path = p.path().join("out/m.parquet");
    ctx.register_parquet("m", path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let df = ctx
        .sql(&format!("SELECT * FROM m ORDER BY {order}"))
        .await
        .unwrap();
    let fields = df.schema().fields().iter();
    let columns = fields.map(|f| format!("{} {}", f.name(), f.data_type()));
    let columns = columns.collect();
    let mut rows = Vec::new();
    for batch in df.collect().await.unwrap() {
        for r in 0..batch.num_rows() {
            let values = batch.columns().iter();
            let row: Vec<String> = values
                .map(|c| array_value_to_string(c, r).unwrap())
                .collect();
            rows.push(row.join("|"));
        }
    }
    (columns, rows)
}

fn table(rows: &[(&'static str, &'static str)]) -> Vec<Vec<Cell>> {
    rows.iter().map(|(a, b)| vec![cell(a), cell(b)]).collect()
}

/// A number when the text is one, else text; empty is an empty cell.
fn cell(value: &'static str) -> Cell {
    match value {
        "" => Empty,
        v if v.parse::<f64>().is_ok() => Number(v),
        v => Text(v),
    }
}

#[tokio::test]
async fn every_cell_type_reaches_the_output() {
    let p = project("t = \"data/budget.xlsx\"");
    let header = ["id", "price", "ok", "day", "at", "note", "mixed", "none"];
    let rows = vec![
        header.map(Text).into(),
        vec![
            Number("1"),
            Number("2.5"),
            Bool(true),
            Date("46027"),
            Date("46027.5"),
            Text("a &amp; b"),
            Number("1"),
        ],
        vec![
            Number("2"),
            Number("3"),
            Bool(false),
            Date("46028"),
            Date("46028"),
            Empty,
            Text("x"),
        ],
        vec![
            Number("3"),
            Empty,
            Empty,
            Empty,
            Empty,
            Text("c"),
            Bool(true),
        ],
    ];
    save(&p, "data/budget.xlsx", &[("Sheet1", rows)]);
    run(&p);
    let (columns, rows) = output(&p, "id").await;
    assert_eq!(
        columns,
        [
            "id Int64",
            "price Float64",
            "ok Boolean",
            "day Date32",
            "at Timestamp(ms)",
            "note Utf8View",
            "mixed Utf8View",
            "none Utf8View"
        ]
    );
    assert_eq!(
        rows,
        [
            "1|2.5|true|2026-01-05|2026-01-05T12:00:00|a & b|1|",
            "2|3.0|false|2026-01-06|2026-01-06T00:00:00||x|",
            "3|||||c|true|",
        ]
    );
}

#[tokio::test]
async fn reads_the_named_sheet_and_rebuilds_when_it_changes() {
    let p = project("t = { path = \"data/b.xlsx\", sheet = \"2026\" }");
    let sheets = [
        ("2025", table(&[("id", "n"), ("1", "10")])),
        ("2026", table(&[("id", "n"), ("2", "20")])),
    ];
    save(&p, "data/b.xlsx", &sheets);
    run(&p);
    assert_eq!(output(&p, "id").await.1, ["2|20"]);
    assert!(run(&p).contains("up to date"));
    // Without `sheet`, the first one.
    sources_are(&p, "t = \"data/b.xlsx\"");
    run(&p);
    assert_eq!(output(&p, "id").await.1, ["1|10"]);
    // The file is the same, but it is read differently.
    sources_are(&p, "t = { path = \"data/b.xlsx\", has_header = false }");
    run(&p);
    let (columns, rows) = output(&p, "column_1").await;
    assert_eq!(columns, ["column_1 Utf8View", "column_2 Utf8View"]);
    assert_eq!(rows, ["1|10", "id|n"]);

    sources_are(&p, "t = { path = \"data/b.xlsx\", sheet = \"2027\" }");
    fails(&p, "b.xlsx has no sheet '2027'; it has '2025', '2026'");
}

#[test]
fn an_error_cell_a_repeated_header_and_a_damaged_file_fail() {
    let p = project("t = \"data/b.xlsx\"");
    let rows = vec![
        vec![Text("id"), Text("n")],
        vec![Number("1"), Error("#REF!")],
    ];
    save(&p, "data/b.xlsx", &[("S", rows)]);
    fails(&p, "sheet 'S' has the error #REF! in cell B2");
    save(
        &p,
        "data/b.xlsx",
        &[("S", table(&[("id", "id"), ("1", "2")]))],
    );
    fails(&p, "sheet 'S' repeats the column name \"id\" in cell B1");
    p.write("data/b.xlsx", "not a workbook");
    fails(&p, "can't be opened as a workbook");
}

#[tokio::test]
async fn a_folder_combines_workbooks_by_column_name() {
    let p = project("t = { path = \"data/months\", format = \"excel\", sheet = \"S\" }");
    save(
        &p,
        "data/months/1.xlsx",
        &[("S", table(&[("id", "n"), ("1", "10")]))],
    );
    let february = vec![
        vec![Text("n"), Text("note"), Text("id")],
        vec![Number("20.5"), Text("x"), Number("2")],
    ];
    save(&p, "data/months/2.xlsx", &[("S", february)]);
    // The lock file of an open workbook, and another format.
    p.write("data/months/~$2.xlsx", "lock");
    p.write("data/months/notes.csv", "id\n9\n");
    run(&p);
    let (columns, rows) = output(&p, "id").await;
    assert_eq!(columns, ["id Int64", "n Float64", "note Utf8View"]);
    assert_eq!(rows, ["1|10.0|", "2|20.5|x"]);

    save(
        &p,
        "data/months/3.xlsx",
        &[("S", table(&[("id", "n"), ("x", "1")]))],
    );
    fails(&p, "source 't' column 'id' is Int64 in");
    // A workbook without the sheet is named.
    save(
        &p,
        "data/months/3.xlsx",
        &[("Other", table(&[("id", "n"), ("3", "1")]))],
    );
    fails(&p, "3.xlsx has no sheet 'S'");
}

#[tokio::test]
async fn an_opendocument_sheet_works() {
    let p = project("t = \"data/b.ods\"");
    let cell = |kind: &str, attributes: &str, text: &str| {
        format!(
            "<table:table-cell office:value-type=\"{kind}\" {attributes}>\
             <text:p>{text}</text:p></table:table-cell>"
        )
    };
    let string = |t: &str| cell("string", "", t);
    let rows =
        format!(
        "<table:table-row>{}{}{}{}</table:table-row><table:table-row>{}{}{}{}</table:table-row>",
        string("id"),
        string("day"),
        string("at"),
        string("clock"),
        cell("float", "office:value=\"7\"", "7"),
        cell("date", "office:date-value=\"2026-01-05\"", "5 Jan"),
        cell("date", "office:date-value=\"2026-01-05T10:00:00.250\"", "5 Jan 10:00"),
        cell("time", "office:time-value=\"PT08H30M00S\"", "08:30"),
    );
    std::fs::write(p.path().join("data/b.ods"), ods(&rows)).unwrap();
    run(&p);
    let (columns, rows) = output(&p, "id").await;
    assert_eq!(
        columns,
        [
            "id Int64",
            "day Date32",
            "at Timestamp(ms)",
            "clock Utf8View"
        ]
    );
    assert_eq!(rows, ["7|2026-01-05|2026-01-05T10:00:00.250|08:30:00"]);
}

#[test]
fn catalog_query_and_tests_read_a_workbook() {
    let p = project(
        "t = { path = \"data/b.xlsx\", sheet = \"S\", freshness = \"24h\" }\n\
         [tests.t]\nid = [\"unique\", \"not_null\"]\n",
    );
    save(
        &p,
        "data/b.xlsx",
        &[("S", table(&[("id", "n"), ("1", "10"), ("2", "")]))],
    );
    let o = cli(&p, &["catalog"]);
    let json: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    let source = &json["sources"][0];
    assert_eq!(source["format"], "excel");
    assert_eq!(source["sheet"], "S");
    assert_eq!(source["columns"][0]["name"], "id");
    let o = text(&cli(&p, &["query", "SELECT SUM(n) AS total FROM t"]));
    assert!(o.contains("| 10 "), "{o}");
    let built = run(&p);
    let o = cli(&p, &["test"]);
    assert!(o.status.success(), "{built}{}", text(&o));
}

#[test]
fn settings_are_checked_when_the_project_loads() {
    for (source, wants) in [
        (
            "{ path = \"a.csv\", sheet = \"S\" }",
            "sheet only applies to excel sources",
        ),
        (
            "{ path = \"a.xlsx\", sheet = 1 }",
            "sheet must be the name of a sheet",
        ),
        (
            "{ path = \"a.xlsx\", delimiter = \";\" }",
            "delimiter only applies to csv",
        ),
        (
            "{ path = \"a.parquet\", has_header = true }",
            "only applies to csv and excel",
        ),
        (
            "{ path = \"a.xlsx\", compression = \"gzip\" }",
            "compression only applies",
        ),
    ] {
        let p = project(&format!("t = {source}"));
        let e = format!("{:#}", load_project(p.path()).unwrap_err());
        assert!(e.contains(wants), "{source}: {e}");
    }
}

/// Changing how a CSV is split is a change of the input too.
#[tokio::test]
async fn a_changed_csv_delimiter_rebuilds() {
    let p = project("t = \"data/t.csv\"");
    p.write("data/t.csv", "a;b\n1;2\n");
    run(&p);
    sources_are(&p, "t = { path = \"data/t.csv\", delimiter = \";\" }");
    run(&p);
    assert_eq!(output(&p, "a").await.1, ["1|2"]);
}
