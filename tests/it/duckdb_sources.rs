#![cfg(feature = "duckdb")]

use crate::common::TempProject;
use datafusion::prelude::*;
use datafusion_table_providers::sql::db_connection_pool::duckdbpool::{
    DuckDbConnectionPool, DuckDbConnectionPoolBuilder,
};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::Arc;

/// A distinctive directory name, so a leaked connection path is easy to find.
const MARK: &str = "duckdb-conn-secret-dir";

const ORDERS: &str = "CREATE TABLE orders (id INTEGER, amount DECIMAL(10,2), placed TIMESTAMP, \
     day DATE, country VARCHAR);
INSERT INTO orders VALUES
    (1, NULL, '2026-01-05 10:00:00.123456', '2026-01-05', 'DE'),
    (2, 3.25, '2026-01-06 11:30:00', '2026-01-06', 'de'),
    (3, 7, NULL, NULL, NULL),
    (4, 12345678.90, '9999-12-31 23:59:59', '9999-12-31', 'FR');";

fn config(table: &str) -> String {
    format!(
        "output_dir = \"out\"\n[sources]\n\
         shop = {{ type = \"duckdb\", connection = \"{MARK}/shop.duckdb\", table = \"{table}\" }}\n"
    )
}

/// A project whose source `shop` is `table` of a file made by `script`, and whose
/// model `m` runs `sql`.
fn project(script: &str, table: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join(MARK)).unwrap();
    p.write("pqflow.toml", &config(table));
    p.write("models/m.sql", sql);
    writer(&p, script);
    p
}

fn db_path(p: &TempProject) -> PathBuf {
    p.path().join(MARK).join("shop.duckdb")
}

/// Runs `script` on the file, creating it. The file stays open until the result is dropped.
fn writer(p: &TempProject, script: &str) -> Arc<DuckDbConnectionPool> {
    let path = db_path(p);
    let pool = DuckDbConnectionPoolBuilder::file(path.to_str().unwrap()).build();
    let pool = Arc::new(pool.unwrap());
    let connection = Arc::clone(&pool).connect_sync().unwrap();
    connection.as_sync().unwrap().execute(script, &[]).unwrap();
    pool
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

fn build(script: &str, table: &str, sql: &str) -> TempProject {
    let p = project(script, table, sql);
    let o = cli(&p, &["run"]);
    assert!(o.status.success(), "{sql}: {}", text(&o));
    p
}

/// What `pqflow run` prints when it fails.
fn failure(p: &TempProject) -> String {
    let o = cli(p, &["run"]);
    let out = text(&o);
    assert!(!o.status.success(), "{out}");
    assert!(out.contains("source 'shop'"), "{out}");
    assert!(!out.contains(&format!("{MARK}/")), "{out}");
    assert!(
        !out.contains("shop.duckdb") && !out.contains("LINE 1"),
        "{out}"
    );
    assert!(!p.path().join("out/m.parquet").exists());
    out
}

/// The output's rows as `a|b|c`, NULL as empty.
async fn rows(p: &TempProject, sql: &str) -> Vec<String> {
    rows_of(p, "m", sql).await
}

/// The rows of the output of `model`, which `sql` calls `m`.
async fn rows_of(p: &TempProject, model: &str, sql: &str) -> Vec<String> {
    use datafusion::arrow::util::display::array_value_to_string;
    let ctx = SessionContext::new();
    let out = p.path().join(format!("out/{model}.parquet"));
    ctx.register_parquet("m", out.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
        for r in 0..batch.num_rows() {
            let row: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| array_value_to_string(c, r).unwrap())
                .collect();
            rows.push(row.join("|"));
        }
    }
    rows
}

/// Every file of the source's directory with its bytes.
fn files(p: &TempProject) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<_> = std::fs::read_dir(p.path().join(MARK))
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            let name = e.file_name().into_string().unwrap();
            (name, std::fs::read(e.path()).unwrap())
        })
        .collect();
    files.sort();
    files
}

#[tokio::test]
async fn builds_a_model_with_nulls_decimals_and_far_dates() {
    let p = build(ORDERS, "main.orders", "SELECT * FROM shop");
    assert_eq!(
        rows(&p, "SELECT * FROM m ORDER BY id").await,
        [
            "1||2026-01-05T10:00:00.123456|2026-01-05|DE",
            "2|3.25|2026-01-06T11:30:00|2026-01-06|de",
            "3|7.00|||",
            "4|12345678.90|9999-12-31T23:59:59|9999-12-31|FR",
        ]
    );
    assert_eq!(
        rows(&p, "SELECT DISTINCT arrow_typeof(amount) FROM m").await,
        ["Decimal128(10, 2)"]
    );
}

#[tokio::test]
async fn reads_every_kind_of_column() {
    let script = "CREATE TYPE mood AS ENUM ('ok', 'bad');
        CREATE TABLE kinds AS SELECT
            (-7)::TINYINT AS tiny, 18446744073709551615::UBIGINT AS big,
            99999999999999999999999999999999999999::HUGEINT AS huge,
            1.5::FLOAT AS f, true AS b, 'ab'::BLOB AS bin,
            '2026-01-05 10:00:00'::TIMESTAMP_S AS s, '2026-01-05 10:00:00.123'::TIMESTAMP_MS AS ms,
            '2026-01-05 10:00:00.123456789'::TIMESTAMP_NS AS ns,
            '2026-01-05 10:00:00+02'::TIMESTAMPTZ AS tz, '08:30:00'::TIME AS t,
            '00000000-0000-0000-0000-000000000001'::UUID AS id, 'bad'::mood AS m,
            INTERVAL 2 DAY AS i, [1, 2] AS list, {'a': 1, 'b': 'x'} AS st, MAP {'k': 1} AS mp,
            [1.5::DECIMAL(4,2)] AS decimals, 'q' AS \"Odd \"\"name\";";
    let p = build(script, "kinds", "SELECT * FROM shop");
    let sql = "SELECT tiny, big, huge, f, b, s, ms, ns, tz, t, id, m, i, list, st, mp, decimals, \
               \"Odd \"\"name\" FROM m";
    assert_eq!(
        rows(&p, sql).await,
        [
            "-7|18446744073709551615|99999999999999999999999999999999999999|1.5|true|\
          2026-01-05T10:00:00|2026-01-05T10:00:00.123|2026-01-05T10:00:00.123456789|\
          2026-01-05T08:00:00Z|08:30:00|00000000-0000-0000-0000-000000000001|bad|2 days|\
          [1, 2]|{'a': 1, 'b': x}|{k=1}|[1.50]|q"
        ]
    );
}

#[test]
fn values_parquet_can_not_hold_fail_the_model() {
    for value in [
        "'infinity'::DATE",
        "'-infinity'::TIMESTAMP",
        "'infinity'::TIMESTAMPTZ",
        "170141183460469231731687303715884105727::HUGEINT",
    ] {
        let script = format!("CREATE TABLE t AS SELECT {value} AS x");
        let e = failure(&project(&script, "t", "SELECT x FROM shop"));
        assert!(
            e.contains("infinite") || e.contains("DECIMAL(38,0)"),
            "{value}: {e}"
        );
    }
}

#[tokio::test]
async fn filters_return_the_rows_datafusion_would() {
    let nocase = ORDERS.replace("country VARCHAR", "country VARCHAR COLLATE NOCASE");
    let cases = [
        ("id > 1 AND country = 'de'", vec!["2"]),
        ("country = 'de'", vec!["2"]),
        ("country <> 'de'", vec!["1", "4"]),
        ("country IN ('DE', 'x')", vec!["1"]),
        ("country LIKE 'd%'", vec!["2"]),
        ("country IS NULL", vec!["3"]),
        ("amount > 5", vec!["3", "4"]),
        ("day = '9999-12-31'", vec!["4"]),
        ("placed < '2026-01-06'", vec!["1"]),
        ("country LIKE 'F%' LIMIT 1", vec!["4"]),
    ];
    for script in [ORDERS, &nocase] {
        let p = project(script, "orders", "SELECT id FROM shop");
        for (i, (filter, _)) in cases.iter().enumerate() {
            let sql = format!("SELECT id FROM shop WHERE {filter}");
            p.write(&format!("models/f{i}.sql"), &sql);
        }
        let o = cli(&p, &["run"]);
        assert!(o.status.success(), "{}", text(&o));
        for (i, (filter, expected)) in cases.iter().enumerate() {
            let got = rows_of(&p, &format!("f{i}"), "SELECT id FROM m ORDER BY id").await;
            assert_eq!(got, *expected, "{filter}");
        }
    }
}

/// The view fails when it computes the row with id 1, so this only passes when the
/// filter runs in DuckDB.
#[test]
fn sends_filters_to_duckdb() {
    let script = format!(
        "{ORDERS} CREATE VIEW guarded AS SELECT id, day, country, \
         CASE WHEN id = 1 THEN error('row 1 was read') ELSE id END AS q FROM orders;"
    );
    let ids: Vec<String> = (2..10_000).map(|id| id.to_string()).collect();
    let list = format!("id IN ({})", ids.join(", "));
    for filter in ["id > 1", "day > '2026-01-05'", "country = 'FR'", &list] {
        let sql = format!("SELECT id, q FROM shop WHERE {filter}");
        build(&script, "guarded", &sql);
    }
    let e = failure(&project(&script, "guarded", "SELECT q FROM shop"));
    assert!(e.contains("row 1 was read"), "{e}");
}

/// The view fails for the row with id 1, as in `sends_filters_to_duckdb`. The time of the row in
/// the year 9999 is a placeholder, not the newest.
#[tokio::test]
async fn a_sample_is_filtered_by_duckdb() {
    let script = format!(
        "{ORDERS} CREATE VIEW guarded AS SELECT day, placed, \
         CASE WHEN id = 1 THEN error('row 1 was read') ELSE id END AS q FROM orders;"
    );
    let p = project(&script, "guarded", "SELECT q FROM shop");
    for column in ["day", "placed"] {
        let sample_by = format!("sample_by = \"{column}\", type = \"duckdb\"");
        let config = config("guarded").replace("type = \"duckdb\"", &sample_by);
        p.write("pqflow.toml", &config);
        let o = cli(&p, &["run", "--sample", "1 day"]);
        assert!(o.status.success(), "{}", text(&o));
        assert_eq!(rows(&p, "SELECT q FROM m").await, ["2"], "{column}");
    }
}

#[tokio::test]
async fn empty_tables_views_and_other_schemas_work() {
    let p = build(
        "CREATE TABLE t (id INTEGER, note VARCHAR)",
        "t",
        "SELECT * FROM shop",
    );
    assert_eq!(rows(&p, "SELECT count(note) FROM m").await, ["0"]);
    // The schema has the name DuckDB gives the file.
    let script = "CREATE SCHEMA shop.shop; CREATE TABLE shop.shop.items AS SELECT 5 AS id;";
    let p = build(script, "shop.items", "SELECT id FROM shop");
    assert_eq!(rows(&p, "SELECT id FROM m").await, ["5"]);
    let script = "CREATE TABLE t AS SELECT 5 AS id; CREATE VIEW v AS SELECT id + 1 AS id FROM t;";
    let p = build(script, "V", "SELECT id FROM shop");
    assert_eq!(rows(&p, "SELECT id FROM m").await, ["6"]);
}

#[tokio::test]
async fn joins_with_a_parquet_source() {
    let sql = "SELECT s.id, c.name FROM shop s JOIN countries c ON s.country = c.code";
    let p = project(ORDERS, "orders", sql);
    let countries = "[sources]\ncountries = \"data/countries.parquet\"\n";
    p.write(
        "pqflow.toml",
        &config("orders").replace("[sources]\n", countries),
    );
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    let copy = format!(
        "COPY (SELECT * FROM (VALUES ('DE', 'Germany'), ('FR', 'France')) AS t(code, name)) \
         TO '{}' STORED AS PARQUET",
        p.path().join("data/countries.parquet").display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&copy).await.unwrap().collect().await.unwrap();
    let o = cli(&p, &["run"]);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(
        rows(&p, "SELECT id, name FROM m ORDER BY id").await,
        ["1|Germany", "4|France"]
    );
}

/// The file is larger than one batch, so rows are streamed while others are read.
#[tokio::test]
async fn reads_a_table_of_many_batches_twice_in_one_query() {
    let script = "CREATE TABLE t AS SELECT range AS id FROM range(300000)";
    let sql = "SELECT count(*) AS n, sum(a.id) AS s FROM shop a JOIN shop b ON a.id = b.id";
    let p = build(script, "t", sql);
    assert_eq!(rows(&p, "SELECT n, s FROM m").await, ["300000|44999850000"]);
}

#[test]
fn is_never_skipped_leaves_the_file_unchanged_and_shows_no_path() {
    let p = project(ORDERS, "orders", "SELECT id FROM shop WHERE id > 1");
    let unit = "[unit_tests.t]\nmodel = \"m\"\ngiven.shop = [{ id = 2 }]\nexpect = [{ id = 2 }]\n";
    p.write("pqflow.toml", &format!("{}{unit}", config("orders")));
    let before = files(&p);
    let mut shown = String::new();
    for args in [
        &["run"][..],
        &["run"],
        &["run", "--explain"],
        &["run", "--analyze"],
        &["query", "SELECT count(*) FROM shop"],
        &["test", "--unit"],
        &["compile"],
        &["catalog"],
        &["dag"],
    ] {
        let o = cli(&p, args);
        assert!(o.status.success(), "{args:?}: {}", text(&o));
        shown.push_str(&text(&o));
    }
    assert!(!shown.contains("up to date"), "{shown}");
    assert!(shown.contains("\"type\": \"duckdb\""), "{shown}");
    assert!(shown.contains("\"table\": \"orders\""), "{shown}");
    let state = std::fs::read_to_string(p.path().join("out/.pqflow-state.toml"));
    shown.push_str(&state.unwrap_or_default());
    assert!(!shown.contains(MARK), "{shown}");
    assert!(files(&p) == before, "the source's directory changed");
}

#[test]
fn a_file_inside_output_dir_fails_before_anything_is_written() {
    let p = project(ORDERS, "orders", "SELECT id FROM shop");
    let inside = config("orders").replace("\"out\"", &format!("\"{MARK}\""));
    p.write("pqflow.toml", &inside);
    let before = files(&p);
    let e = failure(&p);
    assert!(e.contains("overlaps"), "{e}");
    assert!(files(&p) == before, "the source's directory changed");
}

#[test]
fn a_missing_file_or_table_is_named_and_not_created() {
    let p = project(ORDERS, "nope", "SELECT 1 AS x FROM shop");
    let e = failure(&p);
    assert!(e.contains("'nope'") && e.contains("table not found"), "{e}");
    std::fs::remove_file(db_path(&p)).unwrap();
    let e = failure(&p);
    assert!(e.contains("not found"), "{e}");
    assert!(cli(&p, &["catalog"]).status.success());
    assert!(!db_path(&p).exists());
}

#[test]
fn a_file_that_is_not_duckdb_fails_without_its_path() {
    let p = project(ORDERS, "orders", "SELECT id FROM shop");
    std::fs::write(
        db_path(&p),
        "not a database, but long enough to look at".repeat(200),
    )
    .unwrap();
    failure(&p);
}

#[test]
fn a_file_open_for_writing_elsewhere_says_so() {
    let p = project("CREATE TABLE t (id INTEGER)", "t", "SELECT id FROM shop");
    let open = writer(&p, "INSERT INTO t VALUES (1)");
    let e = failure(&p);
    assert!(e.contains("open for writing"), "{e}");
    drop(open);
    let o = cli(&p, &["run"]);
    assert!(o.status.success(), "{}", text(&o));
}
