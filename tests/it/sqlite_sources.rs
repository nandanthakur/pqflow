#![cfg(feature = "sqlite")]

use crate::common::TempProject;
use datafusion::prelude::*;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

/// A distinctive directory name, so a leaked connection path is easy to find.
const MARK: &str = "sqlite-conn-secret-dir";

fn project(model: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join(MARK)).unwrap();
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nshop = {{ type = \"sqlite\", connection = \"{MARK}/shop.db\", table = \"orders\" }}\n"
        ),
    );
    p.write("models/m.sql", model);
    p
}

fn db_path(p: &TempProject) -> PathBuf {
    p.path().join(MARK).join("shop.db")
}

/// Fixtures are made with the `sqlite3` command-line tool: pqflow has no direct SQLite crate.
fn sqlite(p: &TempProject, script: &str) {
    let mut child = Command::new("sqlite3")
        .arg(db_path(p))
        .stdin(Stdio::piped())
        .spawn()
        .expect("sqlite3 must be installed");
    use std::io::Write;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(script.as_bytes())
        .unwrap();
    assert!(child.wait().unwrap().success());
}

const ORDERS: &str = "CREATE TABLE orders (id INTEGER, amount DECIMAL(10,2), placed TIMESTAMP, note TEXT, country TEXT);
INSERT INTO orders VALUES (1, 12.5, '2026-01-05 10:00:00', 'a', 'DE');
INSERT INTO orders VALUES (2, 3.25, '2026-01-06 11:30:00', NULL, 'FR');
INSERT INTO orders VALUES (3, 7, '2026-01-07 12:00:00', 'c', 'DE');";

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

async fn out_rows(p: &TempProject, sql: &str) -> Vec<Vec<String>> {
    use datafusion::arrow::util::display::array_value_to_string;
    let ctx = SessionContext::new();
    let out = p.path().join("out/m.parquet");
    ctx.register_parquet("m", out.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
        for r in 0..batch.num_rows() {
            rows.push(
                (0..batch.num_columns())
                    .map(|c| array_value_to_string(batch.column(c), r).unwrap())
                    .collect(),
            );
        }
    }
    rows
}

fn run(p: &TempProject) -> Output {
    cli(p, &["run"])
}

fn hash(p: &TempProject) -> Vec<u8> {
    std::fs::read(db_path(p)).unwrap()
}

#[tokio::test]
async fn run_builds_a_model_over_a_table() {
    let p = project("SELECT id, country FROM shop");
    sqlite(&p, ORDERS);
    let o = run(&p);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(
        out_rows(&p, "SELECT id, country FROM m ORDER BY id").await,
        [["1", "DE"], ["2", "FR"], ["3", "DE"]]
    );
}

#[tokio::test]
async fn where_filter_returns_matching_rows() {
    let p = project("SELECT id FROM shop WHERE country = 'DE' AND id > 1");
    sqlite(&p, ORDERS);
    assert!(run(&p).status.success());
    assert_eq!(out_rows(&p, "SELECT id FROM m").await, [["3"]]);
}

#[tokio::test]
async fn rows_are_counted_without_reading_a_column() {
    let p = project("SELECT count(*) AS n FROM shop");
    sqlite(&p, ORDERS);
    let o = run(&p);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(out_rows(&p, "SELECT n FROM m").await, [["3"]]);
}

#[tokio::test]
async fn nulls_survive_into_the_output() {
    let p = project("SELECT id, note FROM shop");
    sqlite(&p, ORDERS);
    assert!(run(&p).status.success());
    assert_eq!(
        out_rows(&p, "SELECT id FROM m WHERE note IS NULL").await,
        [["2"]]
    );
    assert_eq!(
        out_rows(&p, "SELECT note FROM m WHERE note IS NOT NULL ORDER BY id").await,
        [["a"], ["c"]]
    );
}

/// Types come from the declared column types: DECIMAL is read as Float64 and a
/// timestamp as text (a pinned Decimal or Timestamp schema panics in the
/// library), so the model casts them.
#[tokio::test]
async fn decimal_and_timestamp_columns_are_typed_by_a_cast_in_the_model() {
    let p = project(
        "SELECT id, CAST(amount AS DECIMAL(10, 2)) AS amount, CAST(placed AS TIMESTAMP) AS placed FROM shop",
    );
    sqlite(&p, ORDERS);
    assert!(run(&p).status.success());
    assert_eq!(
        out_rows(
            &p,
            "SELECT arrow_typeof(amount), arrow_typeof(placed), CAST(amount AS VARCHAR), CAST(placed AS VARCHAR) FROM m WHERE id = 2"
        )
        .await,
        [["Decimal128(10, 2)", "Timestamp(ns)", "3.25", "2026-01-06T11:30:00"]]
    );
}

#[tokio::test]
async fn joins_with_a_parquet_source() {
    let p = project("SELECT s.id, c.name FROM shop s JOIN countries c ON s.country = c.code");
    p.write(
        "pqflow.toml",
        &std::fs::read_to_string(p.path().join("pqflow.toml"))
            .unwrap()
            .replace(
                "[sources]",
                "[sources]\ncountries = \"data/countries.parquet\"\n",
            ),
    );
    sqlite(&p, ORDERS);
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    let file = p.path().join("data/countries.parquet");
    SessionContext::new()
        .sql(&format!(
            "COPY (SELECT * FROM (VALUES ('DE', 'Germany'), ('FR', 'France')) AS t(code, name)) TO '{}' STORED AS PARQUET",
            file.display()
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let o = run(&p);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(
        out_rows(&p, "SELECT id, name FROM m ORDER BY id").await,
        [["1", "Germany"], ["2", "France"], ["3", "Germany"]]
    );
}

#[test]
fn a_model_reading_only_the_database_is_never_skipped() {
    let p = project("SELECT id FROM shop");
    sqlite(&p, ORDERS);
    assert!(run(&p).status.success());
    let second = text(&run(&p));
    assert!(!second.contains("skipped"), "{second}");
    assert!(second.contains("3 rows"), "{second}");
    assert!(
        !p.path().join("out/.pqflow-state.toml").exists()
            || !std::fs::read_to_string(p.path().join("out/.pqflow-state.toml"))
                .unwrap()
                .contains(MARK)
    );
}

/// Such a model has no entry in the run state, but its old rows stay all the same.
#[test]
fn changed_incremental_sql_over_the_database_warns_once() {
    let model = |id: &str| {
        format!(
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=placed\n\
             SELECT {id}, CAST(placed AS TIMESTAMP) AS placed FROM shop"
        )
    };
    let warns = |p: &TempProject| {
        let o = run(p);
        assert!(o.status.success(), "{}", text(&o));
        text(&o).contains("warning: the SQL of model 'm' has changed")
    };
    let p = project(&model("id"));
    sqlite(&p, ORDERS);
    assert!(!warns(&p));
    assert!(!warns(&p));
    p.write("models/m.sql", &model("id * 100 AS id"));
    assert!(warns(&p));
    assert!(!warns(&p));
}

#[test]
fn catalog_lists_the_source_without_the_connection() {
    let p = project("SELECT id, CAST(amount AS DECIMAL(10, 2)) AS amount FROM shop");
    sqlite(&p, ORDERS);
    let o = cli(&p, &["catalog"]);
    let out = text(&o);
    assert!(o.status.success(), "{out}");
    assert!(out.contains("\"type\": \"sqlite\""), "{out}");
    assert!(out.contains("\"table\": \"orders\""), "{out}");
    assert!(!out.contains(MARK), "{out}");
    assert!(out.contains("Decimal128(10, 2)"), "{out}");
    assert!(out.contains("Int64"), "{out}");
    let json: serde_json::Value =
        serde_json::from_str(&String::from_utf8_lossy(&o.stdout)).unwrap();
    let source = json["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "shop")
        .unwrap();
    assert!(
        source.get("location").is_none() && source.get("exists").is_none(),
        "{source}"
    );
    assert!(source["format"].is_null(), "{source}");
}

#[tokio::test]
async fn a_column_that_is_null_in_the_first_row_is_read() {
    let p = project("SELECT id, note FROM shop");
    sqlite(
        &p,
        "CREATE TABLE orders (id INTEGER, note TEXT);
         INSERT INTO orders VALUES (1, NULL);
         INSERT INTO orders VALUES (2, 'b');
         INSERT INTO orders VALUES (3, 'c');",
    );
    let o = run(&p);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(
        out_rows(&p, "SELECT id FROM m WHERE note IS NULL").await,
        [["1"]]
    );
    assert_eq!(
        out_rows(&p, "SELECT note FROM m WHERE note IS NOT NULL ORDER BY id").await,
        [["b"], ["c"]]
    );
}

#[tokio::test]
async fn an_empty_table_builds_an_empty_output() {
    let p = project("SELECT id, amount, note FROM shop");
    sqlite(
        &p,
        "CREATE TABLE orders (id INTEGER, amount DECIMAL(10,2), note TEXT);",
    );
    let o = run(&p);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(out_rows(&p, "SELECT COUNT(*) FROM m").await, [["0"]]);
    let ctx = SessionContext::new();
    let out = p.path().join("out/m.parquet");
    let df = ctx
        .read_parquet(out.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let types: Vec<String> = df
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().to_string())
        .collect();
    assert_eq!(types, ["Int64", "Float64", "Utf8View"]);
    let catalog = text(&cli(&p, &["catalog"]));
    assert!(catalog.contains("Float64"), "{catalog}");
}

#[tokio::test]
async fn a_decimal_column_whose_first_value_is_whole_keeps_its_fractions() {
    let p = project("SELECT id, amount FROM shop");
    sqlite(
        &p,
        "CREATE TABLE orders (id INTEGER, amount DECIMAL(10,2));
         INSERT INTO orders VALUES (1, 7);
         INSERT INTO orders VALUES (2, 12.5);",
    );
    let o = run(&p);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(
        out_rows(&p, "SELECT amount FROM m ORDER BY id").await,
        [["7.0"], ["12.5"]]
    );
}

#[tokio::test]
async fn a_schema_prefixed_table_is_read_by_its_declared_types() {
    let p = project("SELECT id, amount FROM shop");
    p.write(
        "pqflow.toml",
        &std::fs::read_to_string(p.path().join("pqflow.toml"))
            .unwrap()
            .replace("table = \"orders\"", "table = \"main.orders\""),
    );
    sqlite(
        &p,
        "CREATE TABLE orders (id INTEGER, amount DECIMAL(10,2));
         INSERT INTO orders VALUES (1, 7);
         INSERT INTO orders VALUES (2, 12.5);",
    );
    let o = run(&p);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(
        out_rows(&p, "SELECT amount FROM m ORDER BY id").await,
        [["7.0"], ["12.5"]]
    );
}

#[test]
fn a_column_without_a_declared_type_is_refused() {
    let p = project("SELECT id FROM shop");
    sqlite(
        &p,
        "CREATE TABLE orders (id INTEGER, x);\nINSERT INTO orders VALUES (1, 2);",
    );
    let o = run(&p);
    let out = text(&o);
    assert!(!o.status.success(), "{out}");
    assert!(
        out.contains("source 'shop'") && out.contains("'x'"),
        "{out}"
    );
    assert!(!out.contains(MARK), "{out}");
    assert!(!p.path().join("out/m.parquet").exists());
}

#[test]
fn database_inside_output_dir_fails_before_anything_is_written() {
    let p = project("SELECT id FROM shop");
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{MARK}\"\n[sources]\nshop = {{ type = \"sqlite\", connection = \"{MARK}/shop.db\", table = \"orders\" }}\n"
        ),
    );
    sqlite(&p, ORDERS);
    let before = hash(&p);
    let o = run(&p);
    let out = text(&o);
    assert!(!o.status.success());
    assert!(
        out.contains("source 'shop'") && out.contains("overlaps"),
        "{out}"
    );
    assert!(!out.contains("shop.db"), "{out}");
    let dir = p.path().join(MARK);
    let names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(names, ["shop.db"]);
    assert_eq!(hash(&p), before);
}

#[test]
fn missing_table_fails_naming_source_and_table() {
    let p = project("SELECT id FROM shop");
    sqlite(&p, "CREATE TABLE other (id INTEGER);");
    let o = run(&p);
    let out = text(&o);
    assert!(!o.status.success());
    assert!(
        out.contains("source 'shop'") && out.contains("orders"),
        "{out}"
    );
    assert!(!out.contains(MARK), "{out}");
}

#[test]
fn missing_database_file_fails_without_creating_it() {
    let p = project("SELECT id FROM shop");
    let o = run(&p);
    let out = text(&o);
    assert!(!o.status.success());
    assert!(
        out.contains("source 'shop'") && out.contains("not found"),
        "{out}"
    );
    assert!(!out.contains(MARK), "{out}");
    assert!(!db_path(&p).exists());
    let o = cli(&p, &["catalog"]);
    assert!(o.status.success());
    assert!(!db_path(&p).exists());
}

#[test]
fn reads_leave_the_file_unchanged_and_add_no_sidecars() {
    let p = project("SELECT id FROM shop");
    sqlite(&p, ORDERS);
    let before = hash(&p);
    assert!(run(&p).status.success());
    assert!(cli(&p, &["catalog"]).status.success());
    assert_eq!(hash(&p), before);
    let dir = p.path().join(MARK);
    for suffix in ["-wal", "-shm"] {
        assert!(!dir.join(format!("shop.db{suffix}")).exists());
    }
}

#[test]
fn unit_test_and_explain_output_never_show_the_connection() {
    let p = project("SELECT id FROM shop");
    sqlite(&p, ORDERS);
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nshop = {{ type = \"sqlite\", connection = \"{MARK}/shop.db\", table = \"orders\" }}\n\
             [unit_tests.t]\nmodel = \"m\"\ngiven.shop = [{{ id = 1 }}]\nexpect = [{{ id = 1 }}]\n"
        ),
    );
    for args in [
        &["test", "--unit"][..],
        &["catalog"],
        &["run", "--explain"],
        &["run", "--analyze"],
        &["compile"],
    ] {
        let o = cli(&p, args);
        let out = text(&o);
        assert!(o.status.success(), "{args:?}: {out}");
        assert!(!out.contains(MARK), "{args:?}: {out}");
    }
}

const DATES: &str = "CREATE TABLE orders (id INTEGER, d DATE, placed TIMESTAMP, note TEXT);
INSERT INTO orders VALUES (1, '2026-01-05', '2026-01-05 10:00:00', 'Apple');
INSERT INTO orders VALUES (2, '2026-01-06', '2026-01-06 11:30:00', 'apple');
INSERT INTO orders VALUES (3, '2026-01-07', '2026-01-07 12:00:00', 'APPLE');
INSERT INTO orders VALUES (4, '2025-12-31', '2025-12-31 23:59:59', NULL);";

/// Filters run in DataFusion, not in SQLite, whose casts, date handling and
/// case-insensitive LIKE give other rows.
#[tokio::test]
async fn filters_return_the_rows_datafusion_would() {
    let cases = [
        ("CAST(d AS DATE) >= DATE '2026-01-06'", vec!["2", "3"]),
        ("CAST(d AS DATE) < DATE '2026-01-06'", vec!["1", "4"]),
        ("CAST(placed AS DATE) = DATE '2026-01-06'", vec!["2"]),
        ("note LIKE 'A%'", vec!["1", "3"]),
    ];
    for (filter, expected) in cases {
        let p = project(&format!("SELECT id FROM shop WHERE {filter}"));
        sqlite(&p, DATES);
        let o = run(&p);
        assert!(o.status.success(), "{filter}: {}", text(&o));
        let rows = out_rows(&p, "SELECT id FROM m ORDER BY id").await;
        let ids: Vec<&str> = rows.iter().map(|r| r[0].as_str()).collect();
        assert_eq!(ids, expected, "{filter}");
    }
}

#[tokio::test]
async fn a_filter_with_limit_keeps_the_right_rows() {
    let p =
        project("SELECT id FROM (SELECT id FROM shop WHERE note LIKE 'A%' ORDER BY id) LIMIT 1");
    sqlite(&p, DATES);
    assert!(run(&p).status.success());
    assert_eq!(out_rows(&p, "SELECT id FROM m").await, [["1"]]);
    // The limit reaches the scan only without a filter above it.
    let p = project("SELECT id FROM shop WHERE note LIKE 'A%' LIMIT 2");
    sqlite(&p, DATES);
    assert!(run(&p).status.success());
    let rows = out_rows(&p, "SELECT id FROM m ORDER BY id").await;
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r[0] == "1" || r[0] == "3"), "{rows:?}");
}

#[test]
fn explain_shows_no_filter_sent_to_sqlite() {
    let p = project("SELECT id FROM shop WHERE note LIKE 'A%'");
    sqlite(&p, DATES);
    let o = cli(&p, &["run", "--explain"]);
    let out = text(&o);
    assert!(o.status.success(), "{out}");
    assert!(
        !out.to_ascii_uppercase().contains("COLLATE") && !out.contains("WHERE (orders"),
        "{out}"
    );
}
