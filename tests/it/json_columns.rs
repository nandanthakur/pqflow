//! The columns of a JSON source come from all its rows, not only from the first ones.

use crate::common::TempProject;
use datafusion::prelude::*;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};

/// DataFusion looks at this many rows of a file to guess its columns.
const GUESSED_FROM: usize = 1000;

/// Rows of whole numbers, and after them one with decimals and fields of its own.
fn rows() -> Vec<String> {
    let mut rows: Vec<String> = (1..=GUESSED_FROM)
        .map(|id| format!(r#"{{"id": {id}, "euros": 10, "item": {{"price": 5}}}}"#))
        .collect();
    rows.push(
        r#"{"id": 1001, "euros": -2.75, "item": {"price": 0.5, "size": "L"}, "voucher": "SPRING"}"#
            .to_string(),
    );
    rows
}

fn project(source: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    let config = format!("output_dir = \"out\"\n[sources]\nt = {source}\n");
    p.write("pqflow.toml", &config);
    p.write("models/m.sql", sql);
    std::fs::create_dir_all(p.path().join("data/t")).unwrap();
    p
}

async fn run(p: &TempProject) -> anyhow::Result<()> {
    let loaded = load_project(p.path())?;
    runner::run_with(&Work::on(&loaded), &RunOptions::default()).await?;
    Ok(())
}

/// The only row of the column `found` of the model's output.
async fn found(p: &TempProject) -> String {
    run(p).await.unwrap();
    let path = p.path().join("out/m.parquet");
    let ctx = SessionContext::new();
    let options = ParquetReadOptions::default();
    let frame = ctx.read_parquet(path.to_str().unwrap(), options).await;
    let batches = frame.unwrap().collect().await.unwrap();
    let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap();
    let text = text.to_string();
    let cells = text.lines().nth(3).unwrap().trim_matches('|').trim();
    cells.to_string()
}

const LATE: &str = "SELECT concat_ws(' ', euros, item['price'], item['size'], voucher) AS found \
                    FROM t WHERE id = 1001";
const LATE_VALUES: &str = "-2.75 0.5 L SPRING";

#[tokio::test]
async fn a_late_decimal_and_a_late_field_are_read() {
    let lines = rows().join("\n");
    let array = format!("[{}]", rows().join(",\n"));
    for text in [lines, array] {
        let one = project("\"data/t.json\"", LATE);
        one.write("data/t.json", &text);
        assert_eq!(found(&one).await, LATE_VALUES, "a file: {}", &text[..20]);

        let folder = project("{ path = \"data/t\", format = \"json\" }", LATE);
        folder.write("data/t/a.json", "{\"id\": 1}");
        folder.write("data/t/b.json", &text);
        // A folder of arrays can't have a file of lines.
        if text.starts_with('[') {
            folder.write("data/t/a.json", "[{\"id\": 1}]");
        }
        assert_eq!(
            found(&folder).await,
            LATE_VALUES,
            "a folder: {}",
            &text[..20]
        );
    }
}

#[tokio::test]
async fn a_late_decimal_and_a_late_field_are_read_from_a_compressed_file() {
    let p = project("\"data/t.json.gz\"", LATE);
    p.write("data/lines.txt", &rows().join("\n"));
    let path = |file: &str| p.path().join(file).display().to_string();
    // DataFusion's own writer compresses. The rows go through it as text, one column each.
    let ctx = SessionContext::new();
    let sql = format!(
        "CREATE EXTERNAL TABLE lines (line VARCHAR) STORED AS CSV LOCATION '{}' \
         OPTIONS ('format.has_header' 'false', 'format.delimiter' '~', 'format.quote' '`')",
        path("data/lines.txt")
    );
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    let sql = format!(
        "COPY (SELECT line FROM lines) TO '{}' STORED AS CSV \
         OPTIONS ('format.has_header' 'false', 'format.delimiter' '~', 'format.quote' '`', \
         'format.compression' 'gzip')",
        path("data/t.json.gz")
    );
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    assert_eq!(found(&p).await, LATE_VALUES);
}

/// All rows are looked at, so the column is known to have both. That must not make the numbers
/// text without a word.
#[tokio::test]
async fn a_late_text_in_a_column_of_numbers_is_still_an_error() {
    let p = project("\"data/t.json\"", "SELECT id, euros FROM t");
    let text = format!(
        "{}\n{{\"id\": 1002, \"euros\": \"n/a\"}}",
        rows().join("\n")
    );
    p.write("data/t.json", &text);
    let error = format!("{:#}", run(&p).await.unwrap_err());
    assert!(error.contains("euros"), "{error}");
}

/// Of a folder, one has to know which file to correct.
#[tokio::test]
async fn a_broken_late_row_names_its_file() {
    let p = project(
        "{ path = \"data/t\", format = \"json\" }",
        "SELECT id FROM t",
    );
    p.write("data/t/a.json", "{\"id\": 1}");
    p.write(
        "data/t/b.json",
        &format!("{}\n{{\"id\": ", rows().join("\n")),
    );
    let error = format!("{:#}", run(&p).await.unwrap_err());
    assert!(error.contains("data/t/b.json"), "{error}");
}
