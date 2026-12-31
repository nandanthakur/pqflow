//! `encoding` of a source: CSV and JSON files that aren't UTF-8.

use crate::common::fake_store::FakeStore;
use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::prelude::*;
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::sync::Arc;

/// A project whose source `t` is `source`, and whose model `m` is `sql`.
fn project(source: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data/t/x")).unwrap();
    configure(&p, source);
    p.write("models/m.sql", sql);
    p
}

fn configure(p: &TempProject, source: &str) {
    let config = format!("output_dir = \"out\"\n[sources]\nt = {source}\n");
    p.write("pqflow.toml", &config);
}

fn put(p: &TempProject, file: &str, bytes: &[u8]) {
    std::fs::write(p.path().join(file), bytes).unwrap();
}

fn latin_1(text: &str) -> Vec<u8> {
    text.chars().map(|c| u8::try_from(c).unwrap()).collect()
}

fn utf_16(text: &str) -> Vec<u8> {
    let units = std::iter::once(0xfeff).chain(text.encode_utf16());
    units.flat_map(u16::to_le_bytes).collect()
}

async fn gzip(bytes: Vec<u8>) -> Vec<u8> {
    let stream = futures::stream::iter([Ok(bytes.into())]);
    let stream = FileCompressionType::GZIP.convert_to_compress_stream(Box::pin(stream));
    let parts: Vec<_> = stream.unwrap().try_collect().await.unwrap();
    parts.concat()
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

const CSV: &str = "Straße,sales\nMünchen,1\nGöteborg,2\n";
const JSON: &str =
    "{\"Straße\": \"München\", \"sales\": 1}\n{\"Straße\": \"Göteborg\", \"sales\": 2}\n";
const SQL: &str = "SELECT \"Straße\", sales + 1 AS n FROM t ORDER BY sales";
const EXPECTED: [&str; 2] = ["München|2", "Göteborg|3"];

#[tokio::test]
async fn both_encodings_are_read_in_both_formats() {
    let encoded = |text: &str| {
        [
            ("latin-1", latin_1(text)),
            ("Windows-1252", latin_1(text)),
            ("utf-16", utf_16(text)),
        ]
    };
    for (format, text) in [("csv", CSV), ("json", JSON)] {
        for (encoding, bytes) in encoded(text) {
            let keys = format!("format = \"{format}\", encoding = \"{encoding}\"");
            for (path, file) in [("data/t", "data/t/ü #1.F"), ("data/one.F", "data/one.F")] {
                let named = |text: &str| text.replace(".F", &format!(".{format}"));
                let p = project(&format!("{{ path = \"{}\", {keys} }}", named(path)), SQL);
                put(&p, &named(file), &bytes);
                assert_eq!(rows(&p).await, EXPECTED, "{path} {keys}");
            }
        }
    }
}

#[tokio::test]
async fn utf_8_is_the_default_and_a_csv_file_may_have_a_mark() {
    for keys in ["", ", encoding = \"utf-8\""] {
        let p = project(&format!("{{ path = \"data/t.csv\"{keys} }}"), SQL);
        put(&p, "data/t.csv", format!("\u{feff}{CSV}").as_bytes());
        assert_eq!(rows(&p).await, EXPECTED, "{keys}");
    }
}

/// Everything else about a source works as it does with UTF-8.
#[tokio::test]
async fn the_other_settings_work_too() {
    let keys =
        "encoding = \"latin-1\", format = \"csv\", delimiter = \";\", file_name = \"file\", \
                columns = { plz = \"text\" }";
    let sql = "SELECT plz, ort, n, file FROM t ORDER BY plz";
    let (a, b) = ("plz;ort\n01067;Döbeln\n", "ort;plz;n\nKöln;50667;7\n");
    let p = project(&format!("{{ path = \"data/t\", {keys} }}"), sql);
    put(&p, "data/t/a.csv", &latin_1(a));
    put(&p, "data/t/x/b.csv", &latin_1(b));
    put(&p, "data/t/notes.txt", b"\xff");
    let expected = ["01067|Döbeln||a.csv", "50667|Köln|7|x/b.csv"];
    assert_eq!(rows(&p).await, expected);

    let p = project(&format!("{{ path = \"data/t\", {keys} }}"), sql);
    put(&p, "data/t/a.csv.gz", &gzip(latin_1(a)).await);
    put(&p, "data/t/x/b.csv.gz", &gzip(latin_1(b)).await);
    let expected = ["01067|Döbeln||a.csv.gz", "50667|Köln|7|x/b.csv.gz"];
    assert_eq!(rows(&p).await, expected);

    let sql = "SELECT plz, ort, 1 AS n, file FROM t";
    let p = project(&format!("{{ path = \"data/a.csv.gz\", {keys} }}"), sql);
    put(&p, "data/a.csv.gz", &gzip(latin_1(a)).await);
    assert_eq!(rows(&p).await, ["01067|Döbeln|1|a.csv.gz"]);
}

#[tokio::test]
async fn files_in_a_bucket_are_decoded() {
    let store = FakeStore::default();
    let path = ObjectPath::from("in/a.csv");
    store.put(&path, latin_1(CSV).into()).await.unwrap();
    use_store(Scheme::S3, "encoded-files", Arc::new(store));
    for path in ["in", "in/a.csv"] {
        let keys = "format = \"csv\", encoding = \"latin-1\"";
        let p = project(
            &format!("{{ path = \"s3://encoded-files/{path}\", {keys} }}"),
            SQL,
        );
        assert_eq!(rows(&p).await, EXPECTED, "{path}");
    }
}

#[tokio::test]
async fn a_file_with_another_encoding_fails_with_its_name() {
    let p = project("{ path = \"data/t.csv\", encoding = \"utf-16\" }", SQL);
    put(&p, "data/t.csv", b"a,b\n1");
    let error = format!("{:#}", run(&p).await.unwrap_err());
    assert!(error.contains("data/t.csv is not UTF-16: "), "{error}");
}

#[tokio::test]
async fn another_encoding_builds_the_models_again() {
    let p = project("\"data/t.csv\"", "SELECT * FROM t");
    put(&p, "data/t.csv", b"a\nx\n");
    assert_eq!(run(&p).await.unwrap(), 1);
    for (encoding, built) in [
        ("utf-8", 0),
        ("latin-1", 1),
        ("windows-1252", 0),
        ("utf-8", 1),
    ] {
        configure(
            &p,
            &format!("{{ path = \"data/t.csv\", encoding = \"{encoding}\" }}"),
        );
        assert_eq!(run(&p).await.unwrap(), built, "{encoding}");
    }
}
