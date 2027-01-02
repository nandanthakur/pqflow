//! JSON in a column of text: `->`, `->>`, `json_items`, `is_json` and `to_json`.

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::process::Command;

const PRODUCTS: &str = r#"id,variants
1,"[{""sku"": ""S"", ""stock"": 2}, {""sku"": ""M \""x\"""", ""stock"": 5.50}]"
2,"{""name"": ""Zelt"", ""size"": {""w"": 2, ""tags"": [""a"", null]}, ""old"": null, ""on"": true}"
3,
"#;

fn project(sql: &str) -> TempProject {
    let p = TempProject::new();
    let config = "output_dir = \"out\"\n[sources]\nproducts = \"products.csv\"\n";
    p.write("pqflow.toml", config);
    p.write("products.csv", PRODUCTS);
    p.write("models/m.sql", sql);
    p
}

async fn run(p: &TempProject) -> anyhow::Result<()> {
    let loaded = load_project(p.path())?;
    runner::run_with(&Work::on(&loaded), &RunOptions::default()).await?;
    Ok(())
}

/// The rows of a model that is `sql`, each with its cells between bars.
async fn rows(sql: &str) -> Vec<String> {
    let p = project(sql);
    run(&p).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
    let file = p.path().join("out/m.parquet");
    let options = ParquetReadOptions::default();
    let ctx = SessionContext::new();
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

#[tokio::test]
async fn each_operator_gives_what_postgres_does() {
    for (value, expected) in [
        ("variants->0->>'sku'", ["S", "NULL", "NULL"]),
        ("variants->0->'sku'", ["\"S\"", "NULL", "NULL"]),
        ("variants->1->>'sku'", ["M \"x\"", "NULL", "NULL"]),
        ("variants->-1->>'stock'", ["5.50", "NULL", "NULL"]),
        ("variants->-3", ["NULL", "NULL", "NULL"]),
        ("variants->2", ["NULL", "NULL", "NULL"]),
        ("variants->>'name'", ["NULL", "Zelt", "NULL"]),
        ("variants->'size'->'w'", ["NULL", "2", "NULL"]),
        ("variants->'size'->'tags'->>0", ["NULL", "a", "NULL"]),
        (
            "variants->'size'->>'tags'",
            ["NULL", "[\"a\", null]", "NULL"],
        ),
        // A null is a value as JSON, and none as text.
        ("variants->'old'", ["NULL", "null", "NULL"]),
        ("variants->>'old'", ["NULL", "NULL", "NULL"]),
        ("variants->>'on'", ["NULL", "true", "NULL"]),
        ("variants->>'Name'", ["NULL", "NULL", "NULL"]),
        ("variants->(id - 1)->>'sku'", ["S", "NULL", "NULL"]),
        ("variants->>CAST(NULL AS TEXT)", ["NULL", "NULL", "NULL"]),
        (
            "CAST(variants->1->>'stock' AS DECIMAL(5, 2))",
            ["5.50", "NULL", "NULL"],
        ),
        (
            "json_get_text(json_get(variants, 0), 'sku')",
            ["S", "NULL", "NULL"],
        ),
    ] {
        let sql = format!("SELECT CAST({value} AS TEXT) AS v FROM products ORDER BY id");
        assert_eq!(rows(&sql).await, expected, "{value}");
    }
}

#[tokio::test]
async fn a_list_becomes_rows() {
    let sql = "SELECT id, item->>'sku' AS sku, CAST(item->>'stock' AS DOUBLE) AS stock \
               FROM (SELECT id, UNNEST(json_items(variants)) AS item FROM products) \
               ORDER BY id, stock";
    assert_eq!(rows(sql).await, ["1|S|2.0", "1|M \"x\"|5.5"]);
    let sql = "SELECT json_items(variants) IS NULL AS v FROM products ORDER BY id";
    assert_eq!(rows(sql).await, ["false", "true", "true"]);
}

#[tokio::test]
async fn it_works_on_text_in_the_sql_and_in_a_filter() {
    let sql = r#"SELECT '{"a": 1, "a": {"b": "ü\n"}}'->'a'->>'b' = concat('ü', chr(10)) AS v"#;
    assert_eq!(rows(sql).await, ["true"]);
    let sql = "SELECT id FROM products WHERE variants->0->>'sku' = 'S'";
    assert_eq!(rows(sql).await, ["1"]);
}

#[tokio::test]
async fn what_is_not_json_fails_without_the_text_and_can_be_left_out() {
    let texts =
        "(VALUES (1, 'secret'), (2, '{\"a\": 5}'), (3, '{\"a\": 1} x'), (4, '')) AS t(id, j)";
    let p = project(&format!("SELECT j->>'a' AS a FROM {texts}"));
    let error = format!("{:#}", run(&p).await.unwrap_err());
    assert!(error.contains("isn't JSON"), "{error}");
    assert!(error.contains("is_json(text) finds such rows"), "{error}");
    assert!(!error.contains("secret"), "{error}");

    let sql =
        format!("SELECT id, CASE WHEN is_json(j) THEN j->>'a' END AS a FROM {texts} ORDER BY id");
    assert_eq!(rows(&sql).await, ["1|NULL", "2|5", "3|NULL", "4|NULL"]);
}

#[tokio::test]
async fn any_value_is_written_as_json() {
    for (value, expected) in [
        (
            "make_array('Ben', 'C, \"D\"', NULL)",
            r#"["Ben","C, \"D\"",null]"#,
        ),
        (
            "named_struct('a', 1, 'b \"', make_array(true))",
            r#"{"a":1,"b \"":[true]}"#,
        ),
        (
            "make_array(named_struct('n', CAST(NULL AS INT)))",
            r#"[{"n":null}]"#,
        ),
        (
            "CAST('12345678901234567890.10' AS DECIMAL(38, 2))",
            "12345678901234567890.10",
        ),
        ("9007199254740993", "9007199254740993"),
        ("0.1", "0.1"),
        ("CAST('NaN' AS DOUBLE)", "null"),
        ("DATE '2026-01-02'", r#""2026-01-02""#),
        (
            "TIMESTAMP '2026-01-02 10:00:00'",
            r#""2026-01-02T10:00:00""#,
        ),
        ("x'0aff'", r#""0aff""#),
        ("'ü'", r#""ü""#),
        ("CAST(NULL AS TEXT)", "NULL"),
        ("NULL", "NULL"),
    ] {
        let one = format!("SELECT to_json({value}) AS v");
        assert_eq!(rows(&one).await, [expected], "{value}");
    }
    let sql = "SELECT to_json(array_agg(id ORDER BY id)) AS v FROM products";
    assert_eq!(rows(sql).await, ["[1,2,3]"]);
    let sql = "SELECT to_json(make_array(id, NULLIF(id, 2))) AS v FROM products ORDER BY id";
    assert_eq!(rows(sql).await, ["[1,1]", "[2,null]", "[3,3]"]);
}

#[tokio::test]
async fn what_was_written_as_json_reads_back() {
    let sql = "SELECT UNNEST(json_items(to_json(make_array(1, 2)))) AS v";
    assert_eq!(rows(sql).await, ["1", "2"]);
    let sql = "SELECT to_json(named_struct('a', 'x\"y'))->>'a' AS v";
    assert_eq!(rows(sql).await, ["x\"y"]);
}

#[tokio::test]
async fn a_wrong_use_fails_with_what_is_needed() {
    for (sql, expected) in [
        (
            "SELECT variants->1.5 AS v FROM products",
            "json_get needs a key in quotes or a whole number",
        ),
        (
            "SELECT json_items(id) AS v FROM products",
            "json_items needs one text with JSON",
        ),
        ("SELECT id->'a' AS v FROM products", "->"),
        (
            "SELECT to_json(id, id) AS v FROM products",
            "to_json needs one value",
        ),
    ] {
        let error = format!("{:#}", run(&project(sql)).await.unwrap_err());
        assert!(error.contains(expected), "{sql}: {error}");
    }
}

/// Its workers don't have the functions.
#[test]
fn a_model_with_json_text_stays_off_the_cluster() {
    let p = project("SELECT id FROM names");
    let config = "output_dir = \"out\"\n[cluster]\nscheduler = \"df://127.0.0.1:1\"\n\
                  [sources]\nproducts = \"products.csv\"\n";
    p.write("pqflow.toml", config);
    let view = "-- pqflow: materialized=view\nSELECT id, variants->>'name' AS name FROM products";
    p.write("models/names.sql", view);
    let explain = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
        let command = command
            .arg("--project")
            .arg(p.path())
            .args(["run", "--explain"]);
        let output = command.output().unwrap();
        String::from_utf8([output.stdout, output.stderr].concat()).unwrap()
    };
    let text = explain();
    let why = "the JSON text in 'names' needs a function that only pqflow has";
    // A build without the cluster refuses the project before that.
    assert!(
        text.contains(why) || text.contains("without cluster support"),
        "{text}"
    );
}
