//! ODBC sources, through the SQLite driver. `scripts/odbc-test.sh` runs them; they need
//! unixODBC, that driver and the `sqlite3` command.
#![cfg(feature = "odbc")]

use crate::common::TempProject;
use datafusion::prelude::*;
use std::process::{Command, Output};
use tokio::runtime::Runtime;

const NEEDS: &str = "needs unixODBC and its SQLite driver: scripts/odbc-test.sh";

const SCRIPT: &str = "
CREATE TABLE orders (
    id INTEGER, big BIGINT, small SMALLINT, amount DECIMAL(10, 2), ratio DOUBLE,
    placed TIMESTAMP, day DATE, country VARCHAR(20), note TEXT, raw BLOB
);
INSERT INTO orders VALUES
    (1, 9223372036854775807, 1, NULL, 0.5, '2026-01-05 10:00:00.123', '2026-01-05', 'DE', 'Zürich 資料', x'00ff'),
    (2, -9223372036854775808, -1, 3.25, -1.5, '2026-01-06 11:30:00', '2026-01-06', 'de', '', x''),
    (3, NULL, NULL, 7, NULL, NULL, NULL, NULL, NULL, NULL);
CREATE TABLE empty_table (id INTEGER, note TEXT);
CREATE TABLE long_text (id INTEGER, note TEXT);
INSERT INTO long_text VALUES (1, printf('%.*c', 60000, 'x'));
CREATE TABLE too_long (id INTEGER, note TEXT);
INSERT INTO too_long VALUES (1, 'short'), (2, printf('%.*c', 3000000, 'x'));
CREATE TABLE too_wide (id INTEGER);
INSERT INTO too_wide VALUES (1), (5000000000);
CREATE TABLE odd (\"odd \"\"name\" INTEGER);
INSERT INTO odd VALUES (7);
CREATE TABLE many (id INTEGER);
WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 20000)
INSERT INTO many SELECT id FROM n;
";

fn driver() -> String {
    std::env::var("PQFLOW_ODBC_TEST_DRIVER").expect(NEEDS)
}

/// A project whose source `t` is `table` of a new database and whose model `m` runs `sql`.
fn project(table: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    let path = p.path().join("shop.db");
    let made = Command::new("sqlite3")
        .arg(&path)
        .arg(SCRIPT)
        .output()
        .expect("the sqlite3 command");
    assert!(made.status.success(), "{}", text(&made));
    let connection = format!(
        "Driver={{{}}};Database={};PWD=hunter2",
        driver(),
        path.display()
    );
    configure(&p, &connection, table, sql);
    p
}

fn configure(p: &TempProject, connection: &str, table: &str, sql: &str) {
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\n\
             t = {{ type = \"odbc\", connection = \"{connection}\", table = \"{table}\" }}\n\
             names = \"names.csv\"\n"
        ),
    );
    p.write("names.csv", "country,name\nDE,Germany\nFR,France\n");
    p.write("models/m.sql", sql);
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

/// The rows of the model `m` after a run, sorted.
fn run(p: &TempProject) -> Vec<String> {
    let o = cli(p, &["run"]);
    assert!(o.status.success(), "{}", text(&o));
    let path = p.path().join("out/m.parquet");
    let read = async {
        let options = ParquetReadOptions::default();
        let ctx = SessionContext::new();
        let table = ctx.read_parquet(path.to_str().unwrap(), options).await;
        table.unwrap().collect().await.unwrap()
    };
    let mut rows = Vec::new();
    for batch in Runtime::new().unwrap().block_on(read) {
        for row in 0..batch.num_rows() {
            let cells = batch.columns().iter().map(|column| {
                datafusion::arrow::util::display::array_value_to_string(column, row).unwrap()
            });
            rows.push(cells.collect::<Vec<_>>().join("|"));
        }
    }
    rows.sort();
    rows
}

/// What `pqflow run` prints when it fails.
fn failure(p: &TempProject) -> String {
    let o = cli(p, &["run"]);
    assert!(!o.status.success(), "{}", text(&o));
    let text = text(&o);
    assert!(!text.contains("hunter2"), "{text}");
    text
}

#[test]
#[ignore = "needs unixODBC and its SQLite driver: scripts/odbc-test.sh"]
fn reads_values_and_nulls() {
    let p = project("orders", "SELECT * FROM t");
    assert_eq!(
        run(&p),
        [
            "1|9223372036854775807|1||0.5|2026-01-05T10:00:00.123|2026-01-05|DE|Zürich 資料|00ff",
            "2|-9223372036854775808|-1|3.25|-1.5|2026-01-06T11:30:00|2026-01-06|de||",
            // The driver gives a DECIMAL as text, and SQLite keeps no scale.
            "3|||7||||||",
        ]
    );
}

#[test]
#[ignore = "needs unixODBC and its SQLite driver: scripts/odbc-test.sh"]
fn filters_joins_limits_and_empty_tables_work() {
    for (table, sql, expected) in [
        ("orders", "SELECT id FROM t WHERE country = 'DE'", vec!["1"]),
        (
            "orders",
            "SELECT id FROM t WHERE placed >= TIMESTAMP '2026-01-06'",
            vec!["2"],
        ),
        (
            "orders",
            "SELECT id, name FROM t JOIN names USING (country)",
            vec!["1|Germany"],
        ),
        ("orders", "SELECT count(*) AS n FROM t", vec!["3"]),
        (
            "orders",
            "SELECT count(*) AS n FROM (SELECT id FROM t LIMIT 2)",
            vec!["2"],
        ),
        ("empty_table", "SELECT * FROM t", vec![]),
        ("empty_table", "SELECT count(*) AS n FROM t", vec!["0"]),
        ("odd", "SELECT \"odd \"\"name\" AS n FROM t", vec!["7"]),
        (
            "many",
            "SELECT count(*) AS n, sum(id) AS s FROM t",
            vec!["20000|200010000"],
        ),
    ] {
        let p = project(table, sql);
        assert_eq!(run(&p), expected, "{sql}");
    }
}

#[test]
#[ignore = "needs unixODBC and its SQLite driver: scripts/odbc-test.sh"]
fn a_value_is_whole_or_an_error() {
    let p = project("long_text", "SELECT length(note) AS n FROM t");
    assert_eq!(run(&p), ["60000"]);
    let e = failure(&project("too_long", "SELECT * FROM t"));
    assert!(e.contains("source 't'") && e.contains("too large"), "{e}");
    let e = failure(&project("too_wide", "SELECT * FROM t"));
    assert!(e.contains("column 'id'") && e.contains("5000000000"), "{e}");
}

#[test]
#[ignore = "needs unixODBC and its SQLite driver: scripts/odbc-test.sh"]
fn is_never_skipped_and_the_connection_shows_nowhere() {
    let p = project("orders", "SELECT id FROM t");
    for args in [
        &["run"][..],
        &["run"],
        &["run", "--explain"],
        &["catalog"],
        &["compile"],
        &["query", "SELECT * FROM t"],
    ] {
        let o = cli(&p, args);
        assert!(o.status.success(), "{}", text(&o));
        assert!(!text(&o).contains("up to date"), "{}", text(&o));
        for secret in ["hunter2", "shop.db"] {
            assert!(!text(&o).contains(secret), "{args:?}: {}", text(&o));
        }
    }
}

#[test]
#[ignore = "needs unixODBC and its SQLite driver: scripts/odbc-test.sh"]
fn a_missing_table_or_driver_is_named() {
    let e = failure(&project("nope", "SELECT * FROM t"));
    assert!(e.contains("source 't' (odbc table 'nope')"), "{e}");
    assert!(e.contains("no such table"), "{e}");
    for driver in ["No Such Driver", "/nowhere/libnone.so"] {
        let p = project("orders", "SELECT * FROM t");
        let connection = format!("Driver={{{driver}}};Server=db.invalid;PWD=hunter2");
        configure(&p, &connection, "orders", "SELECT * FROM t");
        let e = failure(&p);
        assert!(e.contains("source 't'") && e.contains(driver), "{e}");
        assert!(!e.contains("db.invalid"), "{e}");
    }
}
