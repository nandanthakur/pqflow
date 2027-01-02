//! Pins what `[sources]` entries give, whatever types hold them in the code: the
//! error for each mistake, and what the run state saves about each kind of
//! file, since a difference there rebuilds every model that reads one.

use crate::common::{
    workbook::{xlsx, Cell},
    TempProject,
};
use datafusion::prelude::SessionContext;
use pqflow::internals::{load_project, runner, Loading, Work};

#[test]
fn every_mistake_in_a_source_has_its_own_message() {
    let cases = [
        (
            r#"5"#,
            r#"source 's': expected a path or a table, got integer"#,
        ),
        (
            r#"true"#,
            r#"source 's': expected a path or a table, got boolean"#,
        ),
        (
            r#"{ freshness = "24h" }"#,
            r#"source 's': a source table needs a path"#,
        ),
        (
            r#"{ path = 5 }"#,
            r#"source 's': path must be a string, got integer"#,
        ),
        (
            r#"{ path = "a.parquet", colour = "red" }"#,
            r#"source 's': unknown key "colour"; expected path, freshness, format, compression, has_header, delimiter, columns, file_name, encoding, sheet, all_files, sample_by, files, skip_lines, leave_out_lines, uneven_lines, rows, type, connection or table"#,
        ),
        (
            r#"{ path = "a.parquet", table = "t" }"#,
            r#"source 's': connection and table need a type ("postgres", "mysql", "sqlite", "duckdb", "clickhouse", "mssql", "oracle", "flight_sql", "odbc", "adbc", "mongodb" or "cassandra"); a file source needs a path"#,
        ),
        (
            r#"{ path = "a.parquet", connection = "a.db" }"#,
            r#"source 's': connection and table need a type ("postgres", "mysql", "sqlite", "duckdb", "clickhouse", "mssql", "oracle", "flight_sql", "odbc", "adbc", "mongodb" or "cassandra"); a file source needs a path"#,
        ),
        (
            r#""postgres://bob:pw@h/d""#,
            r#"source 's': a database URL is not a path; use { type = "postgres", "mysql", "clickhouse", "mssql", "oracle", "mongodb" or "cassandra", connection = "...", table = "..." }"#,
        ),
        (
            r#"{ path = "mysql://bob:pw@h/d" }"#,
            r#"source 's': a database URL is not a path; use { type = "postgres", "mysql", "clickhouse", "mssql", "oracle", "mongodb" or "cassandra", connection = "...", table = "..." }"#,
        ),
        (
            r#""https://bob:pw@h.example/a.csv""#,
            r#"source 's': the source has credentials in its URL; remove them (pqflow never sends credentials to a web source)"#,
        ),
        (
            r#""http://h.example/a.csv""#,
            r#"source 's': the source uses plain http://, which is allowed only for localhost and 127.0.0.1; use https://"#,
        ),
        (
            r#""https://h.example/a.csv?x=1""#,
            r#"source 's': the source has a query string or fragment in its URL; a web source is one file at a plain address"#,
        ),
        (
            r#""https://h.example/""#,
            r#"source 's': the source needs the address of one file: a web server can't be asked for a folder, and the file name tells pqflow its format"#,
        ),
        (
            r#"{ path = "a.parquet", freshness = 24 }"#,
            r#"source 's': freshness must be a string, got integer"#,
        ),
        (
            r#"{ path = "a.parquet", freshness = "0h" }"#,
            r#"source 's': freshness "0h" is not a duration; use a whole number above zero with h, hours, day or days, such as "24h" or "3 days""#,
        ),
        (
            r#"{ path = "a.parquet", freshness = "soon" }"#,
            r#"source 's': freshness "soon" is not a duration; use a whole number above zero with h, hours, day or days, such as "24h" or "3 days""#,
        ),
        (
            r#"{ path = "a.csv", compression = "lz4" }"#,
            r#"source 's': compression "lz4" is not supported; use none, gzip, bzip2, xz or zstd"#,
        ),
        (
            r#"{ path = "a.csv", compression = true }"#,
            r#"source 's': compression must be a string (none, gzip, bzip2, xz or zstd), got boolean"#,
        ),
        (
            r#"{ path = "a.parquet", compression = "gzip" }"#,
            r#"source 's': compression only applies to csv, json, fixed and xml sources, but this one is parquet"#,
        ),
        (
            r#"{ path = "a.parquet", compression = "none" }"#,
            r#"source 's': compression only applies to csv, json, fixed and xml sources, but this one is parquet"#,
        ),
        (
            r#"{ path = "a.csv.gz", format = "arrow" }"#,
            r#"source 's': compression only applies to csv, json, fixed and xml sources, but this one is arrow"#,
        ),
        (
            r#""orders.gz""#,
            r#"source 's': the name of a compressed file does not say its format; set format = "csv" or "json""#,
        ),
        (
            r#"{ path = "a.csv", format = "tsv" }"#,
            r#"source 's': format "tsv" is not supported; use parquet, csv, json, arrow, excel, fixed or xml"#,
        ),
        (
            r#"{ path = "a.csv", format = 1 }"#,
            r#"source 's': format must be a string (parquet, csv, json, arrow, excel, fixed or xml), got integer"#,
        ),
        (
            r#"{ path = "a.parquet", has_header = false }"#,
            r#"source 's': has_header only applies to csv and excel sources, but this one is parquet"#,
        ),
        (
            r#"{ path = "a.json", delimiter = ";" }"#,
            r#"source 's': delimiter only applies to csv sources, but this one is json"#,
        ),
        (
            r#"{ path = "a.csv", sheet = "x" }"#,
            r#"source 's': sheet only applies to excel sources, but this one is csv"#,
        ),
        (
            r#"{ path = "a.xlsx", delimiter = ";" }"#,
            r#"source 's': delimiter only applies to csv sources, but this one is excel"#,
        ),
        (
            r#"{ path = "a.xlsx", sheet = "" }"#,
            r#"source 's': sheet must be the name of a sheet"#,
        ),
        (
            r#"{ path = "a.xlsx", sheet = 1 }"#,
            r#"source 's': sheet must be the name of a sheet"#,
        ),
        (
            r#"{ path = "a.csv", has_header = "no" }"#,
            r#"source 's': has_header must be true or false, got string"#,
        ),
        (
            r#"{ path = "data", all_files = "yes" }"#,
            r#"source 's': all_files must be true or false, got string"#,
        ),
        (
            r#"{ path = "a.csv", delimiter = "ab" }"#,
            r#"source 's': delimiter "ab" must be exactly one ASCII character"#,
        ),
        (
            r#"{ path = "a.csv", delimiter = 1 }"#,
            r#"source 's': delimiter must be a one-character string, got integer"#,
        ),
        (
            r#"{ path = "a.parquet", columns = { a = "text" } }"#,
            r#"source 's': columns only applies to csv, json, fixed and xml sources, but this one is parquet"#,
        ),
        (
            r#"{ path = "a.csv", columns = ["a"] }"#,
            r#"source 's': columns must be a table such as { id = "bigint" }, got array"#,
        ),
        (
            r#"{ path = "a.csv", columns = {} }"#,
            r#"source 's': columns is empty"#,
        ),
        (
            r#"{ path = "a.csv", columns = { a = 1 } }"#,
            r#"source 's': column "a" must have a type in quotes, got integer"#,
        ),
        (
            r#"{ path = "a.csv", columns = { a = "varchar" } }"#,
            r#"source 's': column "a": "varchar" is not a type of a column in a CSV or JSON file; use text, bigint, double, decimal, decimal(p, s), boolean, date or timestamp"#,
        ),
        (
            r#"{ path = "a.csv", columns = { a = "text[]" } }"#,
            r#"source 's': column "a": "text[]" is not a type of a column in a CSV or JSON file; use text, bigint, double, decimal, decimal(p, s), boolean, date or timestamp"#,
        ),
        (
            r#"{ path = "a.csv", encoding = "ebcdic" }"#,
            r#"source 's': encoding "ebcdic" is not supported; use utf-8, latin-1, windows-1252 or utf-16"#,
        ),
        (
            r#"{ path = "a.csv", encoding = 8 }"#,
            r#"source 's': encoding "8" is not supported; use utf-8, latin-1, windows-1252 or utf-16"#,
        ),
        (
            r#"{ path = "a.parquet", encoding = "latin-1" }"#,
            r#"source 's': encoding only applies to csv, json, fixed and xml sources, but this one is parquet"#,
        ),
        (
            r#"{ path = "a.csv", file_name = "" }"#,
            r#"source 's': file_name must be the name for a column"#,
        ),
        (
            r#"{ path = "a.csv", file_name = true }"#,
            r#"source 's': file_name must be the name for a column"#,
        ),
        (
            r#"{ type = 5 }"#,
            r#"source 's': type must be a string ("postgres", "mysql", "sqlite", "duckdb", "clickhouse", "mssql", "oracle", "flight_sql", "odbc", "adbc", "mongodb", "cassandra", "google_sheet" or "http_api"), got integer"#,
        ),
        (
            r#"{ type = "db2", connection = "x", table = "t" }"#,
            r#"source 's': type "db2" is not supported; the supported types are "postgres", "mysql", "sqlite", "duckdb", "clickhouse", "mssql", "oracle", "flight_sql", "odbc", "adbc", "mongodb", "cassandra", "google_sheet" and "http_api""#,
        ),
        (
            r#"{ type = "sqlite", table = "t" }"#,
            r#"source 's': a sqlite source needs a connection"#,
        ),
        (
            r#"{ type = "sqlite", connection = 1, table = "t" }"#,
            r#"source 's': connection must be a string, got integer"#,
        ),
        (
            r#"{ type = "sqlite", connection = "a.db" }"#,
            r#"source 's': a sqlite source needs a table"#,
        ),
        (
            r#"{ type = "sqlite", connection = "a.db", table = "a b" }"#,
            r#"source 's': table "a b" must be an identifier (letters, digits and _, not starting with a digit), optionally prefixed with one schema name and a dot"#,
        ),
        (
            r#"{ type = "sqlite", connection = "file://a.db", table = "t" }"#,
            r#"source 's': connection must be a local file path, not a URL"#,
        ),
        (
            r#"{ type = "sqlite", connection = "a.db", table = "t", format = "csv" }"#,
            r#"source 's': format does not apply to a sqlite source; it takes only type, connection and table"#,
        ),
        (
            r#"{ type = "postgres", connection = "a.db", table = "t" }"#,
            r#"source 's': connection must look like postgres://user:password@host:5432/database"#,
        ),
        (
            r#"{ type = "mysql", connection = "mysql://u@h/d", table = "t", freshness = "24h" }"#,
            r#"source 's': freshness needs a column here, as there is no file whose age it could check: { column = "updated_at", within = "24h" }"#,
        ),
        (
            r#"{ type = "google_sheet" }"#,
            r#"source 's': a google_sheet source needs a url"#,
        ),
        (
            r#"{ type = "google_sheet", url = 1 }"#,
            r#"source 's': url must be a string, got integer"#,
        ),
        (
            r#"{ type = "google_sheet", url = "https://example.com/x" }"#,
            r#"source 's': url must start with https://docs.google.com/spreadsheets/d/ followed by the spreadsheet id"#,
        ),
        (
            r#"{ type = "google_sheet", url = "https://docs.google.com/spreadsheets/d/abc/edit#gid=x" }"#,
            r#"source 's': url has gid="x", which is not a whole number"#,
        ),
        (
            r#"{ type = "google_sheet", url = "https://docs.google.com/spreadsheets/d/abc", sheet = "" }"#,
            r#"source 's': sheet is empty"#,
        ),
        (
            r#"{ type = "google_sheet", url = "https://docs.google.com/spreadsheets/d/abc", sheet = 1 }"#,
            r#"source 's': sheet must be a tab title string, got integer"#,
        ),
        (
            r#"{ type = "google_sheet", url = "https://docs.google.com/spreadsheets/d/abc", freshness = "1h" }"#,
            r#"source 's': freshness needs a column here, as there is no file whose age it could check: { column = "updated_at", within = "24h" }"#,
        ),
        (
            r#"{ type = "google_sheet", url = "https://docs.google.com/spreadsheets/d/abc", path = "x" }"#,
            r#"source 's': "path" does not apply to a google_sheet source; it takes only type, url and sheet"#,
        ),
        (
            r#"{ type = "http_api" }"#,
            r#"source 's': a http_api source needs a url"#,
        ),
        (
            r#"{ type = "http_api", url = "https://h/a", freshness = "1h" }"#,
            r#"source 's': freshness needs a column here, as there is no file whose age it could check: { column = "updated_at", within = "24h" }"#,
        ),
    ];
    for (source, expected) in cases {
        let p = TempProject::new();
        p.write("pqflow.toml", &format!("[sources]\ns = {source}\n"));
        let error = Loading::of(p.path()).config().expect_err(source);
        assert_eq!(error.root_cause().to_string(), expected, "{source}");
    }
}

#[tokio::test]
async fn the_run_state_saves_the_same_text_for_each_kind_of_file() {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\n\
         plain = \"data/plain.parquet\"\n\
         text = { path = \"data/text.csv\", has_header = false, delimiter = \";\", freshness = \"24h\" }\n\
         packed = \"data/packed.json.gz\"\n\
         book = { path = \"data/book.xlsx\", sheet = \"Two\" }\n",
    );
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("data/text.csv", "1;a\n2;b\n");
    let rows = || vec![vec![Cell::Text("id")], vec![Cell::Number("1")]];
    let book = xlsx(&[("One", rows()), ("Two", rows())]);
    std::fs::write(p.path().join("data/book.xlsx"), book).unwrap();
    let ctx = SessionContext::new();
    for (file, format) in [
        ("plain.parquet", "PARQUET"),
        (
            "packed.json.gz",
            "JSON OPTIONS ('format.compression' 'gzip')",
        ),
    ] {
        let to = p.path().join("data").join(file);
        let sql = format!(
            "COPY (SELECT 1 AS id) TO '{}' STORED AS {format}",
            to.display()
        );
        ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    }
    p.write(
        "models/m.sql",
        "SELECT COUNT(*) AS n FROM plain, text, packed, book",
    );
    let loaded = load_project(p.path()).unwrap();

    runner::run(&Work::on(&loaded), None).await.unwrap();

    let state = std::fs::read_to_string(p.path().join("out/.pqflow-state.toml")).unwrap();
    let mut state: toml::Table = state.parse().unwrap();
    let sources = state["models"]["m"]["inputs"]["sources"]
        .as_table_mut()
        .unwrap();
    for (name, source) in sources.iter_mut() {
        let files = source.as_table_mut().unwrap().remove("files").unwrap();
        assert_eq!(files.as_str().unwrap().len(), 16, "{name}");
    }
    let expected: toml::Table = r#"[book]
path = "data/book.xlsx"
format = "excel"
sheet = "Two"

[packed]
path = "data/packed.json.gz"
format = "json"
compression = "gzip"

[plain]
path = "data/plain.parquet"
format = "parquet"

[text]
path = "data/text.csv"
format = "csv"
has_header = false
delimiter = 59
"#
    .parse()
    .unwrap();
    assert_eq!(*sources, expected);
}
