//! ADBC sources, through the drivers for DuckDB and PostgreSQL. `scripts/adbc-test.sh` runs them.
#![cfg(all(feature = "adbc", feature = "duckdb"))]

use crate::common::TempProject;
use datafusion::prelude::*;
use std::process::{Command, Output};
use tokio::runtime::Runtime;

const SCRIPT: &str = "
CREATE TABLE orders (id INTEGER, amount DECIMAL(10, 2), placed TIMESTAMP, day DATE, country VARCHAR, raw BLOB);
INSERT INTO orders VALUES
    (1, NULL, '2026-01-05 10:00:00.123456', '2026-01-05', 'DE', '\\x00\\xff'::BLOB),
    (2, 3.25, '9999-12-31 23:59:59', '9999-12-31', 'Zürich 資料', ''::BLOB),
    (3, 7, NULL, NULL, NULL, NULL);
CREATE TABLE empty_table (id INTEGER, note VARCHAR);
CREATE TABLE odd (\"odd \"\"name\" INTEGER, \"SELECT\" VARCHAR);
INSERT INTO odd VALUES (7, 'x');
CREATE TABLE seconds (made TIMESTAMP_S);
INSERT INTO seconds VALUES ('2026-01-05 10:00:01');
CREATE TABLE spans (id INTEGER, span INTERVAL);
INSERT INTO spans VALUES (1, INTERVAL 3 DAY);
CREATE SCHEMA shop;
CREATE TABLE shop.many AS SELECT range AS id FROM range(1, 20001);
";

fn variable(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set; run dev/run adbc"))
}

/// A project whose source `t` is `table` of a new DuckDB file and whose model `m` runs `sql`.
fn duckdb(table: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    let path = p.path().join("stock.duckdb");
    let file = duckdb::Connection::open(&path).unwrap();
    file.execute_batch(SCRIPT).unwrap();
    file.close().unwrap();
    let driver = variable("PQFLOW_ADBC_TEST_DUCKDB");
    let path = path.display();
    let place = format!("driver = \"{driver}\", options = {{ path = \"{path}\" }}");
    configure(&p, &place, table, sql);
    p
}

/// The same for a table of tests/fixtures/postgres.sql.
fn postgres(table: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    configure(&p, &server("${PQFLOW_POSTGRES_TEST_URL}"), table, sql);
    p
}

fn server(connection: &str) -> String {
    let driver = variable("PQFLOW_ADBC_TEST_POSTGRES");
    format!("driver = \"{driver}\", connection = \"{connection}\"")
}

fn configure(p: &TempProject, place: &str, table: &str, sql: &str) {
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\n\
             t = {{ type = \"adbc\", {place}, table = \"{table}\" }}\n\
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
    assert!(text(&o).contains("source 't'"), "{}", text(&o));
    text(&o)
}

#[test]
#[ignore = "needs ADBC drivers and a server: dev/run adbc"]
fn reads_values_and_nulls() {
    assert_eq!(
        run(&duckdb("orders", "SELECT * FROM t")),
        [
            "1||2026-01-05T10:00:00.123456|2026-01-05|DE|00ff",
            "2|3.25|9999-12-31T23:59:59|9999-12-31|Zürich 資料|",
            "3|7.00||||",
        ]
    );
    assert_eq!(
        run(&postgres("orders", "SELECT * FROM t")),
        [
            "1||2026-01-05T10:00:00.123456|2026-01-05T08:00:00Z|2026-01-05|DE|true",
            "2|3.25|2026-01-06T11:30:00||2026-01-06|de|false",
            "3|7.00||2026-01-07T12:00:00Z|||",
            "4|12345678.90|9999-12-31T23:59:59|9999-12-31T00:00:00Z|9999-12-31|FR|true",
        ]
    );
}

#[test]
#[ignore = "needs ADBC drivers and a server: dev/run adbc"]
fn a_named_connection_has_the_driver_and_its_options() {
    let p = duckdb(
        "orders",
        "SELECT t.id, s.id AS second FROM t JOIN s ON s.id = t.id",
    );
    let driver = variable("PQFLOW_ADBC_TEST_DUCKDB");
    let path = p.path().join("stock.duckdb");
    let path = path.display();
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[connections.stock]\ntype = \"adbc\"\ndriver = \"{driver}\"\n\
             options = {{ path = \"{path}\" }}\n[sources]\n\
             t = {{ connection = \"stock\", table = \"orders\" }}\n\
             s = {{ connection = \"stock\", table = \"shop.many\" }}\n"
        ),
    );
    assert_eq!(run(&p), ["1|1", "2|2", "3|3"]);
}

#[test]
#[ignore = "needs ADBC drivers and a server: dev/run adbc"]
fn filters_joins_limits_and_empty_tables_work() {
    let same = [
        ("orders", "SELECT id FROM t WHERE country = 'DE'", vec!["1"]),
        (
            "orders",
            "SELECT count(*) AS n FROM t WHERE day >= DATE '9999-01-01'",
            vec!["1"],
        ),
        (
            "orders",
            "SELECT id, name FROM t JOIN names USING (country) WHERE id = 1",
            vec!["1|Germany"],
        ),
        (
            "orders",
            "SELECT count(*) AS n FROM (SELECT id FROM t LIMIT 2)",
            vec!["2"],
        ),
        ("empty_table", "SELECT * FROM t", vec![]),
        ("empty_table", "SELECT count(*) AS n FROM t", vec!["0"]),
    ];
    for (table, sql, expected) in same {
        for (database, p) in [
            ("duckdb", duckdb(table, sql)),
            ("postgres", postgres(table, sql)),
        ] {
            assert_eq!(run(&p), expected, "{database}: {sql}");
        }
    }
    let many = "SELECT count(*) AS n, sum(id) AS s FROM t";
    assert_eq!(run(&duckdb("shop.many", many)), ["20000|200010000"]);
    assert_eq!(
        run(&postgres("shop.items", "SELECT count(*) AS n FROM t")),
        ["2"]
    );
}

#[test]
#[ignore = "needs ADBC drivers and a server: dev/run adbc"]
fn names_are_quoted() {
    let sql = "SELECT \"odd \"\"name\" AS n, \"SELECT\" AS s FROM t";
    assert_eq!(run(&duckdb("odd", sql)), ["7|x"]);
    assert_eq!(run(&postgres("Mixed", "SELECT * FROM t")), ["42"]);
}

#[test]
#[ignore = "needs ADBC drivers and a server: dev/run adbc"]
fn a_type_that_parquet_lacks_can_be_cast() {
    assert_eq!(
        run(&duckdb("seconds", "SELECT * FROM t")),
        ["2026-01-05T10:00:01"]
    );
    assert_eq!(run(&duckdb("spans", "SELECT id FROM t")), ["1"]);
    let text = "SELECT CAST(span AS VARCHAR) AS span FROM t";
    assert_eq!(run(&duckdb("spans", text)), ["3 days"]);
}

#[test]
#[ignore = "needs ADBC drivers and a server: dev/run adbc"]
fn is_never_skipped_and_the_connection_shows_nowhere() {
    let p = duckdb("orders", "SELECT id FROM t");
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
        assert!(!text(&o).contains("stock.duckdb"), "{args:?}: {}", text(&o));
    }
}

#[test]
#[ignore = "needs ADBC drivers and a server: dev/run adbc"]
fn a_missing_table_or_driver_is_named() {
    for p in [
        duckdb("nope", "SELECT * FROM t"),
        postgres("nope", "SELECT * FROM t"),
    ] {
        let e = failure(&p);
        assert!(e.contains("source 't' (adbc table 'nope')"), "{e}");
        assert!(e.contains("does not exist"), "{e}");
    }
    for driver in ["no_such_driver", "/nowhere/libnone.so"] {
        let p = duckdb("orders", "SELECT * FROM t");
        let place = format!("driver = \"{driver}\", connection = \"x://bob:hunter2@db.invalid\"");
        configure(&p, &place, "orders", "SELECT * FROM t");
        let e = failure(&p);
        assert!(e.contains(&format!("ADBC driver '{driver}'")), "{e}");
        assert!(!e.contains("hunter2") && !e.contains("db.invalid"), "{e}");
    }
}

#[test]
#[ignore = "needs ADBC drivers and a server: dev/run adbc"]
fn a_failed_login_shows_no_part_of_the_connection() {
    let url = variable("PQFLOW_POSTGRES_TEST_URL");
    let (_, address) = url.rsplit_once('@').unwrap();
    for (connection, parts) in [
        (
            format!("postgresql://bob:hunter2@{address}"),
            ["bob", "hunter2", "localhost", "pqflow_test"],
        ),
        (
            "postgresql://bob:hunter2@db.invalid/shop".to_string(),
            ["bob", "hunter2", "db.invalid", "shop"],
        ),
    ] {
        let p = postgres("orders", "SELECT * FROM t");
        configure(&p, &server(&connection), "orders", "SELECT * FROM t");
        let e = failure(&p);
        for part in parts {
            assert!(!e.contains(part), "{part}: {e}");
        }
    }
}
