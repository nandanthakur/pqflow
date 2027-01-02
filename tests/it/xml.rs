//! XML files: which elements are rows, and where their values are.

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

/// A model with all columns of the source.
const ALL: &str = "SELECT * FROM t";

const BILL: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<!-- from the carrier -->
<Bill xmlns="urn:bill" number="B-7">
  <Shipment tracking="1Z9">
    <Charge kind="base">12.50</Charge>
    <Charge kind="fuel &amp; toll">1.20</Charge>
    <Note>Left at
the "door", M&#252;ller</Note>
  </Shipment>
  <Shipment tracking="2Z9"><Charge>3</Charge></Shipment>
  <Shipment tracking="3Z9"/>
  <Total><![CDATA[16.70 <EUR>]]></Total>
</Bill>"#;

#[tokio::test]
async fn rows_have_what_is_in_them_and_around_them() {
    let p = project(
        "path = \"data/t.xml\", rows = \"/Bill/Shipment/Charge\", columns = { \
         kind = \"text\", amount = { type = \"decimal(10, 2)\", from = \".\" }, \
         shipment = { from = \"../@tracking\" }, bill = { from = \"../../@number\" }, \
         note = { from = \"../Note\" }, total = { from = \"../../Total\" } }",
        "SELECT bill, shipment, kind, amount, note, total FROM t ORDER BY shipment, kind",
    );
    p.write("data/t.xml", BILL);
    assert_eq!(
        rows(&p).await,
        [
            "B-7|1Z9|base|12.50|Left at\nthe \"door\", Müller|16.70 <EUR>",
            "B-7|1Z9|fuel & toll|1.20|Left at\nthe \"door\", Müller|16.70 <EUR>",
            "B-7|2Z9||3.00||16.70 <EUR>",
        ]
    );
    // Nothing has changed, and then another element is the row.
    assert_eq!(run(&p).await.unwrap(), 0);
    configure(
        &p,
        "path = \"data/t.xml\", rows = \"/Bill/Shipment\", columns = { tracking = \"text\", Note = \"text\" }",
    );
    p.write(
        "models/m.sql",
        "SELECT tracking, \"Note\" IS NULL FROM t ORDER BY 1",
    );
    assert_eq!(rows(&p).await, ["1Z9|false", "2Z9|true", "3Z9|true"]);
}

#[tokio::test]
async fn prefixes_of_names_do_not_count() {
    let p = project(
        "path = \"data/t.xml\", rows = \"/Invoice/cac:InvoiceLine\", columns = { \
         line = { type = \"bigint\", from = \"cbc:ID\" }, invoice = { from = \"../ID\" }, \
         item = { from = \"Item/Name\" }, currency = { from = \"Amount/@currencyID\" }, \
         day = { type = \"date\", format = \"%d.%m.%Y\", from = \"../Date\" } }",
        "SELECT line, invoice, item, currency, day FROM t ORDER BY line",
    );
    p.write(
        "data/t.xml",
        r#"<ubl:Invoice xmlns:ubl="u" xmlns:cac="a" xmlns:cbc="b"><cbc:ID>9</cbc:ID>
           <cac:InvoiceLine><cbc:ID>1</cbc:ID><cbc:Amount currencyID="EUR">5</cbc:Amount>
           <cac:Item><cbc:Name>Tea</cbc:Name></cac:Item></cac:InvoiceLine>
           <cac:InvoiceLine><cbc:ID>2</cbc:ID></cac:InvoiceLine>
           <cbc:Date>31.12.2026</cbc:Date></ubl:Invoice>"#,
    );
    let expected = ["1|9|Tea|EUR|2026-12-31", "2|9|||2026-12-31"];
    assert_eq!(rows(&p).await, expected);
}

#[tokio::test]
async fn a_folder_has_the_rows_of_all_its_files() {
    let keys = "rows = \"/parcels/parcel\", columns = { id = \"bigint\", status = \"text\" }";
    let p = project(
        &format!("path = \"data/t\", format = \"xml\", file_name = \"file\", {keys}"),
        "SELECT id, status, file FROM t ORDER BY id",
    );
    p.write(
        "data/t/a.xml",
        "<parcels><parcel id=\"1\" status=\"sent\"/></parcels>",
    );
    // Without rows, and with an element for a value.
    p.write("data/t/b.xml", "<parcels/>");
    p.write(
        "data/t/c.xml",
        "<parcels><parcel id='2'><status> lost </status></parcel><other/></parcels>",
    );
    p.write("data/t/readme.txt", "no XML");
    assert_eq!(rows(&p).await, ["1|sent|a.xml", "2|lost|c.xml"]);
}

#[tokio::test]
async fn a_file_says_its_own_encoding() {
    let source = "path = \"data/t.xml\", rows = \"/a/b\", columns = { c = \"text\" }";
    let p = project(source, ALL);
    let text = |encoding: &str| {
        format!("<?xml version='1.0' encoding='{encoding}'?><a><b c='M\u{fc}ller'/></a>")
    };
    let latin = |text: String| text.chars().map(|c| c as u8).collect::<Vec<_>>();
    let file = p.path().join("data/t.xml");
    std::fs::write(&file, latin(text("ISO-8859-1"))).unwrap();
    assert_eq!(rows(&p).await, ["Müller"]);

    let utf_16 = text("UTF-16");
    let utf_16: Vec<u8> = ("\u{feff}".encode_utf16().chain(utf_16.encode_utf16()))
        .flat_map(u16::to_be_bytes)
        .collect();
    std::fs::write(&file, utf_16).unwrap();
    assert_eq!(rows(&p).await, ["Müller"]);

    std::fs::write(&file, text("Shift_JIS")).unwrap();
    let e = error(&p).await;
    assert!(e.contains("says that its encoding is Shift_JIS"), "{e}");
    // What `encoding` says counts more.
    configure(&p, &format!("{source}, encoding = \"utf-8\""));
    std::fs::write(&file, text("UTF-8")).unwrap();
    assert_eq!(rows(&p).await, ["Müller"]);
}

#[tokio::test]
async fn what_is_wrong_with_a_file_names_its_line() {
    let p = project(
        "path = \"data/t.xml\", rows = \"/a/b\", columns = { c = \"text\" }",
        ALL,
    );
    for (text, wanted) in [
        ("<x/>", "has the root element <x>, and rows starts with /a"),
        (
            "<a>\n<b><c>1</c><c>2</c></b></a>",
            "has 2 values for column 'c' in <b> of line 2",
        ),
        (
            "<a><b>\n<c><d>1</d></c></b></a>",
            "column 'c': <c> of line 2 has elements and no text",
        ),
        ("<a>\n<b>", "is not XML: <b> of line 2 has no end"),
        ("<a>\n\n</b>", "in line 3"),
        ("<a/>\n<a/>", "a second root element in line 2"),
        ("<a/>\nmore", "text outside of elements in line 2"),
        ("  ", "it has no element"),
        ("<a>\n&company;</a>", "has &company; in line 2"),
        ("<a>\n<b c='&company;'/></a>", "in the element of line 2"),
        ("<a>\n<b c='1' c='2'/></a>", "in the element of line 2"),
    ] {
        p.write("data/t.xml", text);
        let e = error(&p).await;
        assert!(e.contains(wanted), "{text}: {e}");
        assert!(e.contains("t.xml"), "{text}: {e}");
    }
}

/// DataFusion reads a CSV file of more than 10 MB in parts, unless it knows of such values.
#[tokio::test]
async fn large_files_keep_line_breaks() {
    let p = project(
        "path = \"data/t.xml\", rows = \"/a/b\", columns = { n = \"bigint\", c = { from = \".\" } }",
        "SELECT count(*), sum(n), min(length(c)), max(length(c)) FROM t",
    );
    let text = "two\nlines, \"quoted\"\n".repeat(50);
    let row = |n| format!("<b n='{n}'>x{text}x</b>");
    let all: String = (0..15_000).map(row).collect();
    p.write("data/t.xml", &format!("<a>{all}</a>"));
    assert_eq!(rows(&p).await, ["15000|112492500|1002|1002"]);
}

#[tokio::test]
async fn settings_that_make_no_sense_are_refused() {
    let p = project("path = \"a.xml\"", ALL);
    let xml = "path = \"a.xml\", rows = \"/a/b\"";
    for (source, wanted) in [
        ("path = \"a.xml\"".to_string(), "an XML file needs rows"),
        (xml.to_string(), "an XML file needs columns"),
        (
            "path = \"a.xml\", rows = \"a/b\", columns = { c = \"text\" }".to_string(),
            "rows must be the path of an element from the root",
        ),
        (
            "path = \"a.csv\", rows = \"/a/b\"".to_string(),
            "rows only applies to xml",
        ),
        (
            format!("{xml}, columns = {{ c = {{ from = \"c[1]\" }} }}"),
            "from of column \"c\" must be a path",
        ),
        (
            format!("{xml}, columns = {{ c = {{ from = \"../../@x\" }} }}"),
            "goes up further than the root",
        ),
        (
            format!("{xml}, columns = {{ c = {{ start = 1 }} }}"),
            "the keys are type, format, from",
        ),
        (
            format!("{xml}, columns = {{ c = \"text\" }}, has_header = false"),
            "has_header only applies to",
        ),
    ] {
        configure(&p, &source);
        let e = error(&p).await;
        assert!(e.contains(wanted), "{source}: {e}");
    }
}
