//! MongoDB collections as sources. Tests that need the server are ignored by default:
//! `dev/run mongodb` starts it and runs them. The collections are in `tests/fixtures/mongodb.js`.
#![cfg(feature = "mongodb")]

use crate::common::cut::Proxy;
use crate::common::{ClosedPort, TempProject};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use std::process::{Command, Output};
use std::time::Duration;

fn connection() -> String {
    std::env::var("PQFLOW_MONGODB_TEST_URL").expect("set by scripts/db-test.sh")
}

/// A project whose source `t` is `table`, a collection's name and maybe more keys, and whose
/// model `m` runs `sql`.
fn project(table: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    let (name, more) = table.split_once(", ").unwrap_or((table, ""));
    let comma = if more.is_empty() { "" } else { ", " };
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\n\
             t = {{ type = \"mongodb\", connection = \"${{TEST_DB}}\", table = \"{name}\"{comma}{more} }}\n\
             local = {{ path = \"local.csv\" }}\n"
        ),
    );
    p.write("local.csv", "id,name\n2,two\n3,three\n");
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

fn build(table: &str, sql: &str) -> TempProject {
    let p = project(table, sql);
    let o = cli(&p, &connection(), &["run"]);
    assert!(o.status.success(), "{table}, {sql}: {}", text(&o));
    p
}

/// What a run that must fail prints.
fn failure(table: &str, sql: &str) -> String {
    let p = project(table, sql);
    let o = cli(&p, &connection(), &["run"]);
    assert!(!o.status.success(), "{table}, {sql}: {}", text(&o));
    assert!(!p.path().join("out/m.parquet").exists());
    text(&o)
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
            let cells = batch.columns().iter();
            let row: Vec<_> = cells
                .map(|c| array_value_to_string(c, r).unwrap())
                .collect();
            rows.push(row.join("|"));
        }
    }
    rows
}

#[tokio::test]
#[ignore = "needs the server: dev/run mongodb"]
async fn reads_every_type_at_its_limits() {
    let p = build("kinds", "SELECT * FROM t");
    assert_eq!(
        rows(&p, "SELECT * FROM m ORDER BY n").await,
        [
            "000000000000000000000001|1|-2147483648|-9223372036854775808|\
             -1.7976931348623157e308|-999999999999999999.99999999999999990000|false|\
             0001-01-01T00:00:00Z||00ff|00000000-0000-0000-0000-000000000001|\
             65a1b2c3d4e5f60718293a4b|{\"b\":1,\"a\":{\"x\":[1.5,null]}}|\
             [a, , 1, 65a1b2c3d4e5f60718293a4b, {\"k\":1}, [2]]|\
             {\"$regularExpression\":{\"options\":\"i\",\"pattern\":\"^a\"}}|\
             {\"$timestamp\":{\"i\":6,\"t\":5}}|{\"$code\":\"f()\"}|{\"$minKey\":1}||7",
            "ffffffffffffffffffffffff|2|2147483647|9223372036854775807|inf|\
             999999999999999999.99999999999999990000|true|9999-12-31T23:59:59.999Z|資料 café||\
             ffffffff-ffff-ffff-ffff-ffffffffffff||{}|[]||||||",
            &format!("7fffffffffffffffffffffff|3{}", "|".repeat(18)),
        ]
    );
    let types = "SELECT DISTINCT arrow_typeof(i32), arrow_typeof(dec), arrow_typeof(at), \
                 arrow_typeof(bin), arrow_typeof(nothing) FROM m";
    assert_eq!(
        rows(&p, types).await,
        ["Int64|Decimal128(38, 20)|Timestamp(µs, \"UTC\")|BinaryView|Utf8View"]
    );
}

#[tokio::test]
#[ignore = "needs the server: dev/run mongodb"]
async fn a_field_with_several_types_gets_one_that_holds_them() {
    let p = build("mixed", "SELECT * FROM t");
    assert_eq!(
        rows(&p, "SELECT v FROM m ORDER BY id").await,
        [
            "text",
            "5",
            "1.5",
            "true",
            "2026-01-05T10:00:00Z",
            "{\"a\":1}",
            "[1,\"x\"]",
            "1.50",
            "5",
            "65a1b2c3d4e5f60718293a4b",
            "",
        ]
    );
    let sql = "SELECT n, m, arrow_typeof(n) FROM m WHERE id <= 3 ORDER BY id";
    assert_eq!(
        rows(&p, sql).await,
        [
            "1.0|1.00000000000000000000|Float64",
            "2.5|0.10000000000000000000|Float64",
            "3.0|2.50000000000000000000|Float64",
        ]
    );
    // Both the number and the string are read as 5, though the server tells them apart.
    for (filter, expected) in [
        ("v = '5'", vec!["2", "9"]),
        ("v = 'text'", vec!["1"]),
        ("v = '65a1b2c3d4e5f60718293a4b'", vec!["10"]),
        ("v IN ('true', 'text')", vec!["1", "4"]),
    ] {
        let p = build("mixed", &format!("SELECT id FROM t WHERE {filter}"));
        let got = rows(&p, "SELECT id FROM m ORDER BY id").await;
        assert_eq!(got, expected, "{filter}");
    }
}

#[tokio::test]
#[ignore = "needs the server: dev/run mongodb"]
async fn dates_without_a_time_are_still_timestamps() {
    let p = build("days", "SELECT day FROM t");
    let sql = "SELECT day, arrow_typeof(day) FROM m ORDER BY day LIMIT 1";
    let expected = ["2026-01-05T00:00:00Z|Timestamp(µs, \"UTC\")"];
    assert_eq!(rows(&p, sql).await, expected);
    let p = build("days, columns = { day = \"date\" }", "SELECT * FROM t");
    let got = rows(&p, "SELECT day FROM m ORDER BY day").await;
    assert_eq!(got, ["2026-01-05", "2026-01-06"]);
}

#[tokio::test]
#[ignore = "needs the server: dev/run mongodb"]
async fn the_sample_misses_what_only_the_middle_has() {
    // The newest document's field is a column, the one of the document in the middle is not.
    let p = build("long", "SELECT _id, note, fresh FROM t");
    let sql =
        "SELECT count(*), count(DISTINCT _id), sum(_id), count(DISTINCT note), count(fresh) FROM m";
    assert_eq!(rows(&p, sql).await, ["20000|20000|200010000|20000|1"]);
    let e = failure("long", "SELECT late FROM t");
    assert!(e.contains("late"), "{e}");
    // A value the sample didn't see is never dropped.
    let e = failure("long", "SELECT code FROM t");
    assert!(
        e.contains("source 't'") && e.contains("field 'code' holds a string"),
        "{e}"
    );

    let declared = "long, columns = { _id = \"bigint\", code = \"text\", late = \"text\" }";
    let p = build(declared, "SELECT * FROM t");
    let sql = "SELECT count(*), max(late), count(late), max(code) FROM m";
    assert_eq!(rows(&p, sql).await, ["20000|found|1|ten thousand"]);
    let o = cli(&p, &connection(), &["query", "SELECT * FROM t LIMIT 1"]);
    assert!(o.status.success(), "{}", text(&o));
    assert!(!text(&o).contains("note"), "{}", text(&o));
}

fn keys(ids: std::ops::Range<i64>) -> String {
    let ids: Vec<String> = ids.map(|id| id.to_string()).collect();
    ids.join(", ")
}

/// `guarded` fails when it computes the order with id 1, so these only pass when the filter
/// runs in the database. Its columns are declared, because a sample would fail too.
#[test]
#[ignore = "needs the server: dev/run mongodb"]
fn sends_filters_to_the_database() {
    let guarded = "guarded, columns = { id = \"bigint\", q = \"double\", country = \"text\", \
                   day = \"date\", placed = \"timestamp\" }";
    for filter in [
        "id > 1",
        "1 < id AND q > 0",
        "id BETWEEN 2 AND 4",
        "id IN (2, 3, 4)",
        "day > '2026-01-05'",
        "placed > '2026-01-05T11:00:00'",
        "country = 'FR'",
        "country = 'FR' OR id = 2",
        &format!("id IN ({})", keys(2..10_000)),
    ] {
        build(guarded, &format!("SELECT id, q FROM t WHERE {filter}"));
    }
    let e = failure(guarded, "SELECT q FROM t");
    assert!(
        e.contains("source 't'") && e.contains("divide by zero"),
        "{e}"
    );
    let e = failure("guarded", "SELECT id FROM t WHERE id > 1");
    assert!(
        e.contains("source 't'") && e.contains("divide by zero"),
        "{e}"
    );
}

#[tokio::test]
#[ignore = "needs the server: dev/run mongodb"]
async fn filters_return_the_rows_datafusion_would() {
    let texts: Vec<String> = (0..5000).map(|i| format!("'x{i:060}'")).collect();
    let texts = texts.join(", ");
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
        ("id <> 2", vec!["1", "3", "4"]),
        ("id > 1 AND country IS NOT NULL", vec!["2", "4"]),
        ("CAST(day AS DATE) = '9999-12-31'", vec!["4"]),
        ("placed > '1700-01-01T00:00:00'", vec!["1", "2", "4"]),
        ("placed = '2026-01-05T10:00:00.123'", vec!["1"]),
        ("placed >= '2026-01-05T10:00:00.1231'", vec!["2", "4"]),
        ("placed < '2026-01-05T10:00:00.1231'", vec!["1"]),
        ("placed = '2026-01-05T10:00:00.1231'", vec![]),
        // Longer than a filter that is sent.
        (&format!("country IN ('de', {texts})"), vec!["2"]),
    ] {
        let p = build("orders", &format!("SELECT id FROM t WHERE {filter}"));
        let got = rows(&p, "SELECT id FROM m ORDER BY id").await;
        assert_eq!(got, expected, "{filter}");
    }
    let limited = "SELECT id FROM t WHERE country LIKE 'F%' LIMIT 1";
    let p = build("orders", limited);
    assert_eq!(rows(&p, "SELECT id FROM m").await, ["4"]);
    let p = build("long", "SELECT note FROM t LIMIT 9000");
    let sql = "SELECT count(*), count(DISTINCT note) FROM m";
    assert_eq!(rows(&p, sql).await, ["9000|9000"]);
}

#[tokio::test]
#[ignore = "needs the server: dev/run mongodb"]
async fn reads_collections_of_any_name_and_kind() {
    let count = "SELECT count(*) AS n FROM t";
    for (table, expected) in [("order-items", "2"), ("shop.items", "3"), ("readings", "2")] {
        let p = build(table, count);
        assert_eq!(rows(&p, "SELECT n FROM m").await, [expected], "{table}");
    }
    let sql = "SELECT a.\"a.b\", a.a, a.\"$price\", a.\"\" AS nameless FROM t a \
               WHERE a.\"a.b\" = 5";
    let p = build("odd", sql);
    let got = rows(&p, "SELECT * FROM m").await;
    assert_eq!(got, ["5|{\"b\":6}|7|nameless"]);
    let p = build(
        "orders",
        "SELECT t.id, name FROM t JOIN local ON t.id = local.id",
    );
    let got = rows(&p, "SELECT * FROM m ORDER BY id").await;
    assert_eq!(got, ["2|two", "3|three"]);
}

#[tokio::test]
#[ignore = "needs the server: dev/run mongodb"]
async fn an_empty_collection_needs_declared_columns() {
    let e = failure("empty_table", "SELECT 1 AS x FROM t");
    assert!(
        e.contains("source 't'") && e.contains("is empty") && e.contains("columns = {"),
        "{e}"
    );
    let p = build(
        "empty_table, columns = { note = \"text\" }",
        "SELECT note FROM t",
    );
    assert_eq!(rows(&p, "SELECT count(*) FROM m").await, ["0"]);
    // Declaring columns doesn't hide that the collection isn't there.
    for table in ["nope", "nope, columns = { note = \"text\" }"] {
        let e = failure(table, "SELECT 1 AS x FROM t");
        assert!(
            e.contains("table 'nope'") && e.contains("table not found"),
            "{e}"
        );
    }
}

#[test]
#[ignore = "needs the server: dev/run mongodb"]
fn is_never_skipped_and_the_connection_shows_nowhere() {
    let p = build("orders", "SELECT id FROM t WHERE id > 1");
    let mut shown = String::new();
    for args in [
        &["run"][..],
        &["run", "--explain"],
        &["run", "--analyze"],
        &["compile"],
        &["catalog"],
        &["dag"],
    ] {
        let o = cli(&p, &connection(), args);
        assert!(o.status.success(), "{}", text(&o));
        shown.push_str(&text(&o));
    }
    assert!(!shown.contains("up to date"), "{shown}");
    assert!(shown.contains("\"type\": \"mongodb\""), "{shown}");
    let state = std::fs::read_to_string(p.path().join("out/.pqflow-state.toml"));
    shown.push_str(&state.unwrap_or_default());
    for secret in [
        "pq/flow@reader",
        "pq%2F",
        "pqflow_reader",
        "://",
        "pqflow_test",
    ] {
        assert!(!shown.contains(secret), "{shown}");
    }
}

#[test]
#[ignore = "needs the server: dev/run mongodb"]
fn a_wrong_login_and_a_missing_right_are_explained_without_the_login() {
    let p = project("orders", "SELECT id FROM t");
    let wrong = connection().replace("pq%2Fflow%40reader", "wrong%2Dpw-81x");
    let elsewhere = connection().replace("/pqflow_test?", "/other?authSource=pqflow_test&");
    for (url, wants) in [
        (wrong, "the password is wrong"),
        (elsewhere, "this user may not read it"),
    ] {
        let o = cli(&p, &url, &["run"]);
        assert!(!o.status.success());
        let e = text(&o);
        assert!(e.contains("source 't'") && e.contains(wants), "{e}");
        for secret in ["wrong", "pw-81x", "pqflow_reader", "://"] {
            let rest = e.replace("the password is wrong", "");
            assert!(!rest.contains(secret), "{e}");
        }
    }
}

/// The server has no TLS, and a URL that doesn't turn it off must not connect without it.
#[test]
#[ignore = "needs the server: dev/run mongodb"]
fn tls_is_on_unless_the_connection_turns_it_off() {
    let p = project("orders", "SELECT id FROM t");
    let o = cli(&p, &connection().replace("?tls=false", ""), &["run"]);
    assert!(!o.status.success());
    let e = text(&o);
    assert!(
        e.contains("could not connect") && e.contains("uses TLS"),
        "{e}"
    );
}

#[test]
fn an_unreachable_server_or_a_bad_option_fails_without_the_password() {
    let closed = ClosedPort::new();
    let port = closed.address().port();
    let p = project("orders", "SELECT id FROM t");
    for (rest, wants) in [
        (
            "?serverSelectionTimeoutMS=300",
            "could not connect to the server",
        ),
        (
            "?serverSelectionTimeoutMS=hunter2-pw",
            "must be a non-negative integer",
        ),
        ("?authMechanism=NONE", "source 't'"),
    ] {
        let url = format!("mongodb://someone:hunter2-pw@127.0.0.1:{port}/shop{rest}");
        for (command, succeeds) in [("run", false), ("catalog", true)] {
            let o = cli(&p, &url, &[command]);
            assert_eq!(o.status.success(), succeeds, "{}", text(&o));
            let e = text(&o);
            assert!(e.contains(wants), "{rest}: {e}");
            assert!(!e.contains("hunter2") && !e.contains("someone"), "{e}");
        }
    }
}

#[tokio::test]
#[ignore = "needs the server: dev/run mongodb"]
async fn a_lost_connection_builds_the_model_again() {
    let proxy = Proxy::new(&connection(), 1, Duration::from_millis(1500));
    // Declared, so that the rows are the only long answer.
    let columns = "many, columns = { id = \"bigint\", note = \"text\" }";
    let p = project(columns, "SELECT id, note FROM t");
    let o = cli(&p, &proxy.url(&connection()), &["run"]);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(proxy.left(), 0);
    assert!(text(&o).contains("trying once more"), "{}", text(&o));
    let counted = rows(&p, "SELECT count(*), count(DISTINCT id) FROM m").await;
    assert_eq!(counted, ["50000|50000"]);
}
