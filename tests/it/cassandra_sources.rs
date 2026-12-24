//! Cassandra tables as sources. Tests that need the server are ignored by default:
//! `docker compose up -d --wait cassandra`, then `scripts/db-test.sh cassandra`. The tables
//! are in `tests/fixtures/cassandra.cql`.
#![cfg(feature = "cassandra")]

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use std::net::TcpListener;
use std::process::{Command, Output};

fn connection() -> String {
    std::env::var("PQFLOW_CASSANDRA_TEST_URL").expect("set by scripts/db-test.sh")
}

/// A project whose source `t` is `table` and whose model `m` runs `sql`.
fn project(table: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\n\
             t = {{ type = \"cassandra\", connection = \"${{TEST_DB}}\", table = \"{table}\" }}\n\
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
#[ignore = "needs the server: scripts/db-test.sh cassandra"]
async fn reads_every_type_at_its_limits() {
    let p = build("kinds", "SELECT * FROM t");
    let scalars = "SELECT n, i8, i16, i32, i64, f32, f64, dec, big, ok, words, plain, bin, day, \
                   clock, at, id, made, ip FROM m ORDER BY n";
    assert_eq!(
        rows(&p, scalars).await,
        [
            "1|-128|-32768|-2147483648|-9223372036854775808|-3.4028235e38|\
             -1.7976931348623157e308|\
             -12345678901234567890123456789.0123456789012345678901234567890|\
             -123456789012345678901234567890123456789012345678901234567890|false||a'b|00ff|\
             0001-01-01|00:00:00|0001-01-01T00:00:00Z|00000000-0000-0000-0000-000000000001|\
             50554d6e-29bb-11e5-b345-feff819cdc9f|10.0.0.1",
            "2|127|32767|2147483647|9223372036854775807|NaN|inf|1E-20|7|true|\
             資料 café|~||9999-12-31|23:59:59.999999999|9999-12-31T23:59:59.999Z|\
             ffffffff-ffff-4fff-bfff-ffffffffffff|50554d6e-29bb-11e5-b345-feff819cdc9f|\
             2001:db8::1",
            &format!("3{}", "|".repeat(18)),
        ]
    );
    let nested = "SELECT list, tags, props, pair, home, vec FROM m ORDER BY n";
    assert_eq!(
        rows(&p, nested).await,
        [
            "[1, 2]|[a, b]|{x: 1, y: 2}|{0: 1, 1: one}|{street: Main, zip: 12345}|[1.5, -2.0]",
            // Cassandra itself keeps an empty collection as NULL.
            "|||{0: , 1: }||[0.0, 0.0]",
            "|||||",
        ]
    );
    let types = "SELECT arrow_typeof(dec), arrow_typeof(big), arrow_typeof(clock), \
                 arrow_typeof(at) FROM m LIMIT 1";
    assert_eq!(
        rows(&p, types).await,
        ["Utf8View|Utf8View|Time64(ns)|Timestamp(ms, \"UTC\")"]
    );
}

#[tokio::test]
#[ignore = "needs the server: scripts/db-test.sh cassandra"]
async fn a_decimal_is_text_that_a_cast_makes_a_number() {
    let sql = "SELECT sum(CAST(amount AS DECIMAL(10, 2))) AS total FROM t";
    let p = build("events", sql);
    assert_eq!(rows(&p, "SELECT total FROM m").await, ["23.75"]);
    let p = build(
        "kinds",
        "SELECT CAST(dec AS DECIMAL(38, 20)) AS d FROM t WHERE n = 2",
    );
    assert_eq!(
        rows(&p, "SELECT d FROM m").await,
        ["0.00000000000000000001"]
    );
    let e = failure("kinds", "SELECT CAST(dec AS DECIMAL(10, 2)) AS d FROM t");
    assert!(e.contains("12345678901234567890123456789"), "{e}");
}

#[tokio::test]
#[ignore = "needs the server: scripts/db-test.sh cassandra"]
async fn reads_counters_case_sensitive_names_and_more_than_a_page() {
    let p = build("visits", "SELECT page, hits FROM t");
    assert_eq!(rows(&p, "SELECT * FROM m").await, ["home|5"]);
    let p = build("pqflow_test.Orders", "SELECT * FROM t");
    let sql = "SELECT \"Id\", \"Unit \"\"Price\"\"\" FROM m";
    assert_eq!(rows(&p, sql).await, ["1|9"]);
    let p = build("long", "SELECT * FROM t");
    let sql = "SELECT count(*), count(DISTINCT id), sum(id), count(DISTINCT note) FROM m";
    assert_eq!(rows(&p, sql).await, ["20000|20000|200010000|20000"]);
    let p = build("long", "SELECT count(*) AS n FROM t");
    assert_eq!(rows(&p, "SELECT n FROM m").await, ["20000"]);
    let p = build("long", "SELECT note FROM t LIMIT 9000");
    assert_eq!(rows(&p, "SELECT count(*) FROM m").await, ["9000"]);
}

/// Nothing in the plan filters the rows when the server does, so these say who did.
#[tokio::test]
#[ignore = "needs the server: scripts/db-test.sh cassandra"]
async fn the_server_runs_the_filters_its_keys_allow() {
    let partition = "country = 'DE' AND day = '2026-01-05'";
    for (filter, at_the_server, expected) in [
        (partition.to_string(), true, vec!["1", "2"]),
        (
            "country IN ('DE', 'it''s') AND day = '2026-01-05'".into(),
            true,
            vec!["1", "2", "4"],
        ),
        (
            "country = 'it''s' AND day = '2026-01-05'".into(),
            true,
            vec!["4"],
        ),
        (
            format!("{partition} AND at > '2026-01-05T10:00:00.123'"),
            true,
            vec!["2"],
        ),
        (
            format!("{partition} AND at <= '2026-01-05T10:00:00.123'"),
            true,
            vec!["1"],
        ),
        (
            format!("{partition} AND at = '2026-01-05T12:00:00' AND id >= 2"),
            true,
            vec!["2"],
        ),
        // Half a partition key, a clustering column out of order, and no key at all.
        ("country = 'DE'".into(), false, vec!["1", "2", "3"]),
        (format!("{partition} AND id = 2"), false, vec!["2"]),
        ("note = 'a'".into(), false, vec!["1", "4"]),
        ("note IS NULL".into(), false, vec!["3"]),
        ("amount = '5.50'".into(), false, vec!["1"]),
        (format!("{partition} AND note = 'it''s'"), false, vec!["2"]),
        ("NOT (country = 'DE')".into(), false, vec!["4"]),
        ("country < 'a'".into(), false, vec!["1", "2", "3"]),
    ] {
        let p = project("events", &format!("SELECT id FROM t WHERE {filter}"));
        let o = cli(&p, &connection(), &["run", "--explain"]);
        assert!(o.status.success(), "{filter}: {}", text(&o));
        let filtered_here = text(&o).contains("FilterExec");
        assert_eq!(!filtered_here, at_the_server, "{filter}: {}", text(&o));
        let got = rows(&p, "SELECT id FROM m ORDER BY id").await;
        assert_eq!(got, expected, "{filter}");
    }
    let limited = "SELECT id FROM t WHERE note = 'it''s' LIMIT 1";
    let p = build("events", limited);
    assert_eq!(rows(&p, "SELECT id FROM m").await, ["2"]);
}

#[tokio::test]
#[ignore = "needs the server: scripts/db-test.sh cassandra"]
async fn reads_an_empty_table_and_joins() {
    let p = build("empty_table", "SELECT * FROM t");
    assert_eq!(rows(&p, "SELECT count(*) FROM m").await, ["0"]);
    let p = build(
        "events",
        "SELECT t.id, name FROM t JOIN local ON t.id = local.id",
    );
    let got = rows(&p, "SELECT * FROM m ORDER BY id").await;
    assert_eq!(got, ["2|two", "3|three"]);
}

#[test]
#[ignore = "needs the server: scripts/db-test.sh cassandra"]
fn a_missing_table_a_duration_and_a_missing_right_fail_naming_the_source() {
    for (table, wants) in [
        ("nope", "nope"),
        ("nowhere.events", "nowhere"),
        ("durations", "column 'took' holds a duration"),
        ("private.salaries", "this user has no SELECT permission"),
    ] {
        let e = failure(table, "SELECT 1 AS x FROM t");
        assert!(
            e.contains(&format!("source 't' (cassandra table '{table}')")) && e.contains(wants),
            "{e}"
        );
        assert!(!e.contains("pqflow_reader"), "{e}");
    }
}

#[test]
#[ignore = "needs the server: scripts/db-test.sh cassandra"]
fn is_never_skipped_and_the_connection_shows_nowhere() {
    let p = build("events", "SELECT id FROM t WHERE id > 1");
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
    assert!(shown.contains("\"type\": \"cassandra\""), "{shown}");
    let state = std::fs::read_to_string(p.path().join("out/.pqflow-state.toml"));
    shown.push_str(&state.unwrap_or_default());
    for secret in [
        "pq/flow@reader",
        "pq%2F",
        "pqflow_reader",
        "://",
        "pqflow_test",
    ] {
        assert!(!shown.contains(secret), "shows {secret}: {shown}");
    }
}

#[test]
#[ignore = "needs the server: scripts/db-test.sh cassandra"]
fn a_wrong_connection_is_explained_without_the_login() {
    let p = project("events", "SELECT id FROM t");
    let good = connection();
    let login = "pqflow_reader:pq%2Fflow%40reader@";
    assert!(good.contains(login), "the test changes its parts");
    for (url, wants) in [
        (
            good.replace("pq%2Fflow%40reader", "wrong%2Dpw-81x"),
            "the user or the password is wrong",
        ),
        (good.replace(login, ""), "the server asks for a login"),
        (good.replace("/pqflow_test", "/nowhere"), "nowhere"),
        // The server has no TLS: a URL that doesn't turn it off must not connect without it.
        (good.replace("sslmode=disable", ""), "uses TLS"),
        (
            good.replace("sslmode=disable", "sslrootcert=/no/such/ca.pem"),
            "can't read the sslrootcert /no/such/ca.pem",
        ),
    ] {
        let o = cli(&p, &url, &["run"]);
        let e = text(&o);
        assert!(!o.status.success(), "{wants}: {e}");
        assert!(
            e.contains("source 't'") && e.contains(wants),
            "{wants}: {e}"
        );
        for secret in ["pw-81x", "pq/flow", "pqflow_reader", "://"] {
            assert!(!e.contains(secret), "shows {secret}: {e}");
        }
    }
}

#[test]
#[ignore = "needs the server: scripts/db-test.sh cassandra"]
fn one_reachable_host_of_the_list_is_enough() {
    let p = project("events", "SELECT id FROM t");
    let url = connection().replace('@', "@db.invalid,");
    let o = cli(&p, &url.replace("?", "?datacenter=datacenter1&"), &["run"]);
    assert!(o.status.success(), "{}", text(&o));
}

#[test]
fn an_unreachable_server_fails_without_the_password() {
    // Bound and dropped, so nothing listens there.
    let unused = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = unused.local_addr().unwrap().port();
    drop(unused);
    let p = project("events", "SELECT id FROM t");
    for (host, wants) in [
        (
            format!("127.0.0.1:{port}"),
            "could not connect to the server",
        ),
        ("db.invalid".into(), "source 't'"),
    ] {
        let url = format!("cassandra://someone:hunter2-pw@{host}/shop?sslmode=disable");
        for (command, succeeds) in [("run", false), ("catalog", true)] {
            let o = cli(&p, &url, &[command]);
            assert_eq!(o.status.success(), succeeds, "{}", text(&o));
            let e = text(&o);
            assert!(e.contains(wants), "{host}: {e}");
            assert!(!e.contains("hunter2") && !e.contains("someone"), "{e}");
        }
    }
}
