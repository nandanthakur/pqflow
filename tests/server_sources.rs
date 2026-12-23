//! Postgres and MySQL sources. Tests that need a server are ignored by default:
//! `docker compose up -d --wait postgres mysql`, then `scripts/db-test.sh`. The
//! tables are in `tests/fixtures/postgres.sql` and `mysql.sql`.
#![cfg(all(feature = "postgres", feature = "mysql"))]

mod common;

use common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use std::net::TcpListener;
use std::process::{Command, Output};

const NEEDS: &str = "set by scripts/db-test.sh";

fn postgres() -> String {
    std::env::var("PQFLOW_POSTGRES_TEST_URL").expect(NEEDS)
}

fn mysql() -> String {
    std::env::var("PQFLOW_MYSQL_TEST_URL").expect(NEEDS)
}

/// Every server a test runs against: its `type` and connection.
fn servers() -> [(&'static str, String); 2] {
    [("postgres", postgres()), ("mysql", mysql())]
}

/// A project whose source `t` is `table`, and whose model `m` runs `sql`.
fn project(kind: &str, table: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\n\
             t = {{ type = \"{kind}\", connection = \"${{TEST_DB}}\", table = \"{table}\" }}\n"
        ),
    );
    p.write("models/m.sql", sql);
    p
}

fn cli(p: &TempProject, connection: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .env("TEST_DB", connection)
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

/// Runs `sql` over `table` as the model `m` and returns its output, by `order`.
async fn build(kind: &str, connection: &str, table: &str, sql: &str) -> (TempProject, String) {
    let p = project(kind, table, sql);
    let o = cli(&p, connection, &["run"]);
    assert!(o.status.success(), "{kind}: {}", text(&o));
    let out = text(&o);
    (p, out)
}

/// The output's rows as `a|b|c`, NULL as empty.
async fn rows(p: &TempProject, sql: &str) -> Vec<String> {
    let ctx = SessionContext::new();
    let out = p.path().join("out/m.parquet");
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

#[tokio::test]
#[ignore = "needs Postgres and MySQL: docker compose up -d --wait postgres mysql, then scripts/db-test.sh"]
async fn builds_a_model_with_every_common_type() {
    for (kind, connection) in servers() {
        let (p, _) = build(kind, &connection, "orders", "SELECT * FROM t").await;
        let got = rows(
            &p,
            "SELECT id, amount, placed, day, country FROM m ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            [
                "1||2026-01-05T10:00:00.123456|2026-01-05|DE",
                "2|3.25|2026-01-06T11:30:00|2026-01-06|de",
                "3|7.00|||",
                // Outside the nanosecond range, which the library turns into 1970.
                "4|12345678.90|9999-12-31T23:59:59|9999-12-31|FR",
            ],
            "{kind}"
        );
        assert_eq!(
            rows(&p, "SELECT DISTINCT arrow_typeof(amount) FROM m").await,
            ["Decimal128(10, 2)"],
            "{kind}"
        );
        // Both are the same instants, in UTC whatever the server's time zone.
        let seen = rows(
            &p,
            "SELECT id FROM m WHERE seen IN ('2026-01-05T08:00:00', '2026-01-07T12:00:00') ORDER BY id",
        )
        .await;
        assert_eq!(seen, ["1", "3"], "{kind}");
    }
}

#[tokio::test]
#[ignore = "needs Postgres and MySQL: docker compose up -d --wait postgres mysql, then scripts/db-test.sh"]
async fn reads_types_arrow_does_not_have() {
    let (p, _) = build("postgres", &postgres(), "kinds", "SELECT * FROM t").await;
    let sql = "SELECT small, big, bare, wide, id, doc, tags, m, t, fixed, \"Odd \"\"name\" FROM m";
    assert_eq!(
        rows(&p, sql).await,
        ["-7|9007199254740993|12.34500000000000000000|\
          123456789012345678901234567890123456789012.25|\
          00000000-0000-0000-0000-000000000001|{\"a\": 1}|{x,y}|bad|08:30:00|ab|q"]
    );
    let (p, _) = build("mysql", &mysql(), "kinds", "SELECT * FROM t").await;
    let sql = "SELECT small, big, huge, wide, doc, m, t, fixed, flags, y, zero, latin, \"odd `name\" FROM m";
    assert_eq!(
        rows(&p, sql).await,
        ["-7|9007199254740993|18446744073709551615|\
          123456789012345678901234567890123456789012.25|\
          {\"a\": 1}|bad|08:30:00|ab|5|2026||café|q"]
    );
}

/// `guarded` fails when it computes the row with id 1, so these only pass when
/// the filter runs in the database.
#[tokio::test]
#[ignore = "needs Postgres and MySQL: docker compose up -d --wait postgres mysql, then scripts/db-test.sh"]
async fn sends_filters_to_the_database() {
    for (kind, connection) in servers() {
        for filter in [
            "id > 1",
            "1 < id AND q > 0",
            "id BETWEEN 2 AND 4",
            "id IN (2, 3, 4)",
            "day > '2026-01-05'",
            "placed > '2026-01-05T11:00:00'",
            "country = 'FR'",
            "country = 'FR' OR id = 2",
        ] {
            let sql = format!("SELECT id, q FROM t WHERE {filter}");
            build(kind, &connection, "guarded", &sql).await;
        }
        let p = project(kind, "guarded", "SELECT q FROM t");
        let o = cli(&p, &connection, &["run"]);
        assert!(!o.status.success(), "{kind}: {}", text(&o));
        assert!(text(&o).contains("source 't'"), "{kind}: {}", text(&o));
        assert!(!p.path().join("out/m.parquet").exists());
    }
}

/// MySQL compares text without case; a model must not notice.
#[tokio::test]
#[ignore = "needs Postgres and MySQL: docker compose up -d --wait postgres mysql, then scripts/db-test.sh"]
async fn filters_return_the_rows_datafusion_would() {
    for (kind, connection) in servers() {
        for (filter, expected) in [
            ("country = 'de'", vec!["2"]),
            ("country <> 'de'", vec!["1", "4"]),
            ("country IN ('DE', 'x')", vec!["1"]),
            ("country LIKE 'd%'", vec!["2"]),
            ("country < 'a'", vec!["1", "4"]),
            ("NOT (country = 'de')", vec!["1", "4"]),
            ("country IS NULL", vec!["3"]),
            ("country = 'it''s'", vec![]),
            ("amount > 5", vec!["3", "4"]),
            ("day = '9999-12-31'", vec!["4"]),
        ] {
            let sql = format!("SELECT id FROM t WHERE {filter}");
            let (p, _) = build(kind, &connection, "orders", &sql).await;
            let got = rows(&p, "SELECT id FROM m ORDER BY id").await;
            assert_eq!(got, expected, "{kind}: {filter}");
        }
        let limited = "SELECT id FROM t WHERE country LIKE 'F%' LIMIT 1";
        let (p, _) = build(kind, &connection, "orders", limited).await;
        assert_eq!(rows(&p, "SELECT id FROM m").await, ["4"], "{kind}");
    }
}

#[tokio::test]
#[ignore = "needs Postgres and MySQL: docker compose up -d --wait postgres mysql, then scripts/db-test.sh"]
async fn empty_tables_other_schemas_and_joins_work() {
    for (kind, connection) in servers() {
        let (p, _) = build(kind, &connection, "empty_table", "SELECT id, note FROM t").await;
        assert_eq!(rows(&p, "SELECT count(note) FROM m").await, ["0"], "{kind}");
        let sql = "SELECT count(*) AS n FROM t a JOIN t b ON a.id = b.id";
        let (p, _) = build(kind, &connection, "shop.items", sql).await;
        assert_eq!(rows(&p, "SELECT n FROM m").await, ["2"], "{kind}");
    }
    let (p, _) = build("postgres", &postgres(), "Mixed", "SELECT id FROM t").await;
    assert_eq!(rows(&p, "SELECT id FROM m").await, ["42"]);
}

#[tokio::test]
#[ignore = "needs Postgres and MySQL: docker compose up -d --wait postgres mysql, then scripts/db-test.sh"]
async fn is_never_skipped_and_the_connection_shows_nowhere() {
    for (kind, connection) in servers() {
        let (p, _) = build(kind, &connection, "orders", "SELECT id FROM t WHERE id > 1").await;
        let mut shown = String::new();
        for args in [
            &["run"][..],
            &["run", "--explain"],
            &["run", "--analyze"],
            &["compile"],
            &["catalog"],
            &["dag"],
        ] {
            let o = cli(&p, &connection, args);
            assert!(o.status.success(), "{kind}: {}", text(&o));
            shown.push_str(&text(&o));
        }
        assert!(!shown.contains("up to date"), "{kind}: {shown}");
        assert!(shown.contains(&format!("\"type\": \"{kind}\"")), "{shown}");
        assert!(shown.contains("\"table\": \"orders\""), "{shown}");
        // Absent when no model could be recorded.
        let state = std::fs::read_to_string(p.path().join("out/.pqflow-state.toml"));
        shown.push_str(&state.unwrap_or_default());
        for secret in [
            "pq/flow@reader",
            "pq%2F",
            "pqflow_reader",
            "://",
            "pqflow_test",
        ] {
            assert!(!shown.contains(secret), "{kind} shows {secret}: {shown}");
        }
    }
}

#[test]
#[ignore = "needs Postgres and MySQL: docker compose up -d --wait postgres mysql, then scripts/db-test.sh"]
fn missing_tables_and_unreadable_columns_are_named() {
    for (kind, connection) in servers() {
        let p = project(kind, "nope", "SELECT 1 AS x FROM t");
        let o = cli(&p, &connection, &["run"]);
        assert!(!o.status.success());
        let e = text(&o);
        assert!(e.contains("source 't'") && e.contains("'nope'"), "{e}");
        assert!(e.contains("table not found"), "{e}");
    }
    let p = project("mysql", "places", "SELECT id FROM t");
    let e = text(&cli(&p, &mysql(), &["run"]));
    assert!(e.contains("column 'spot'") && e.contains("point"), "{e}");
    let p = project("postgres", "endless", "SELECT d FROM t");
    let e = text(&cli(&p, &postgres(), &["run"]));
    assert!(e.contains("infinite"), "{e}");
}

#[test]
#[ignore = "needs Postgres and MySQL: docker compose up -d --wait postgres mysql, then scripts/db-test.sh"]
fn a_wrong_password_is_not_shown() {
    for (kind, connection) in servers() {
        let wrong = connection.replace("pq%2Fflow%40reader", "wrong-pw-81x");
        assert_ne!(wrong, connection);
        let p = project(kind, "orders", "SELECT id FROM t");
        let o = cli(&p, &wrong, &["run"]);
        assert!(!o.status.success());
        let e = text(&o);
        assert!(e.contains("source 't'") && e.contains("password"), "{e}");
        assert!(!e.contains("wrong-pw-81x") && !e.contains("://pq"), "{e}");
    }
}

#[test]
fn an_unreachable_server_fails_without_the_password() {
    // Bound and dropped, so nothing listens there.
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    for kind in ["postgres", "mysql"] {
        let p = project(kind, "orders", "SELECT id FROM t");
        let connection = format!("{kind}://someone:hunter2-pw@127.0.0.1:{port}/shop");
        let o = cli(&p, &connection, &["run"]);
        assert!(!o.status.success());
        let e = text(&o);
        assert!(
            e.contains("source 't'") && e.contains("Cannot connect"),
            "{e}"
        );
        assert!(!e.contains("hunter2-pw") && !e.contains("someone"), "{e}");
        let o = cli(&p, &connection, &["catalog"]);
        assert!(o.status.success(), "{}", text(&o));
        assert!(text(&o).contains("Cannot connect"), "{}", text(&o));
        assert!(!text(&o).contains("hunter2-pw"), "{}", text(&o));
    }
}
