//! Sources on database servers, each tested in a build with its feature. Tests that need a
//! server are ignored by default: `dev/run <server>`, such as `dev/run mysql`,
//! starts it and runs them. The tables are in `tests/fixtures/<server>.sql`.
#![cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "clickhouse",
    feature = "mssql",
    feature = "oracle"
))]

use crate::common::cut::Proxy;
use crate::common::{ClosedPort, TempProject};
use datafusion::arrow::array::Date32Array;
use datafusion::arrow::compute::kernels::cast_utils::Parser;
use datafusion::arrow::datatypes::Date32Type;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

const NEEDS: &str = "set by scripts/db-test.sh";

/// The servers this build reads.
const KINDS: &[&str] = &[
    #[cfg(feature = "postgres")]
    "postgres",
    #[cfg(feature = "mysql")]
    "mysql",
    #[cfg(feature = "clickhouse")]
    "clickhouse",
    #[cfg(feature = "mssql")]
    "mssql",
    #[cfg(feature = "oracle")]
    "oracle",
];

/// The servers a test runs against: those of this build that `scripts/db-test.sh` was given. A
/// test of one server has its name in its own, by which the script leaves it out.
fn kinds() -> impl Iterator<Item = &'static str> {
    let given = std::env::var("PQFLOW_TEST_SERVERS").ok();
    KINDS.iter().copied().filter(move |kind| {
        let given = given.as_deref();
        given.is_none_or(|names| names.split(',').any(|name| name == *kind))
    })
}

fn connection(kind: &str) -> String {
    #[cfg(feature = "mssql")]
    if kind == "mssql" {
        mssql::load();
    }
    std::env::var(format!("PQFLOW_{}_TEST_URL", kind.to_uppercase())).expect(NEEDS)
}

/// Loads the fixture, which no tool in the server's image can do.
#[cfg(feature = "mssql")]
mod mssql {
    use datafusion_table_providers::sql::db_connection_pool::mssqlpool::MsSqlConnectionPool;
    use datafusion_table_providers::util::secrets::to_secret_map;
    use std::sync::Once;

    pub fn load() {
        static LOADED: Once = Once::new();
        // A thread of its own, because some callers are inside a runtime already.
        LOADED.call_once(|| {
            let load = || tokio::runtime::Runtime::new().unwrap().block_on(run());
            std::thread::spawn(load).join().unwrap();
        });
    }

    async fn run() {
        let fixture = include_str!("../fixtures/mssql.sql");
        let (create, tables) = fixture.split_once("\nGO\n").unwrap();
        let master = open("master").await.connect_direct().await.unwrap();
        master.execute_raw(create, &[]).await.unwrap();
        let database = open("pqflow_test").await.connect_direct().await.unwrap();
        for batch in tables.split("\nGO\n") {
            if let Err(e) = database.execute_raw(batch, &[]).await {
                panic!("{e}: {batch}");
            }
        }
    }

    async fn open(database: &str) -> MsSqlConnectionPool {
        let url = std::env::var("PQFLOW_MSSQL_TEST_URL").expect(super::NEEDS);
        let address = url.split('@').nth(1).unwrap().split('/').next().unwrap();
        let (host, port) = address.split_once(':').unwrap();
        let password = std::env::var("PQFLOW_MSSQL_ADMIN_PASSWORD").expect(super::NEEDS);
        let params = [
            ("host", host),
            ("port", port),
            ("database", database),
            ("user", "sa"),
            ("password", &password),
            ("trust_server_certificate", "true"),
        ];
        let params = params.map(|(key, value)| (key.to_string(), value.to_string()));
        MsSqlConnectionPool::new(to_secret_map(params.into()))
            .await
            .unwrap()
    }
}

/// Every server a test runs against: its `type` and connection.
fn servers() -> impl Iterator<Item = (&'static str, String)> {
    kinds().map(|kind| (kind, connection(kind)))
}

/// The year of the last day every date type of the server holds.
fn last_year(kind: &str) -> &'static str {
    match kind {
        "clickhouse" => "2299",
        _ => "9999",
    }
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

/// The rows of `orders` with a `day` before 9999.
fn before_9999(kind: &str) -> Vec<&'static str> {
    match last_year(kind) {
        "9999" => vec!["1", "2"],
        _ => vec!["1", "2", "4"],
    }
}

#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn builds_a_model_with_every_common_type() {
    for (kind, connection) in servers() {
        let last = last_year(kind);
        let (p, _) = build(kind, &connection, "orders", "SELECT * FROM t").await;
        let got = rows(
            &p,
            // Oracle's DATE has a time.
            "SELECT id, amount, placed, CAST(day AS DATE), country FROM m ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            [
                "1||2026-01-05T10:00:00.123456|2026-01-05|DE",
                "2|3.25|2026-01-06T11:30:00|2026-01-06|de",
                "3|7.00|||",
                // Outside the nanosecond range, which the library turns into 1970.
                &format!("4|12345678.90|{last}-12-31T23:59:59|{last}-12-31|FR"),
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

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn reads_postgres_types_arrow_does_not_have() {
    let (p, _) = build(
        "postgres",
        &connection("postgres"),
        "kinds",
        "SELECT * FROM t",
    )
    .await;
    let sql = "SELECT small, big, bare, wide, id, doc, tags, m, t, fixed, \"Odd \"\"name\" FROM m";
    assert_eq!(
        rows(&p, sql).await,
        ["-7|9007199254740993|12.34500000000000000000|\
          123456789012345678901234567890123456789012.25|\
          00000000-0000-0000-0000-000000000001|{\"a\": 1}|{x,y}|bad|08:30:00|ab|q"]
    );
}

#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn reads_mysql_types_arrow_does_not_have() {
    let (p, _) = build("mysql", &connection("mysql"), "kinds", "SELECT * FROM t").await;
    let sql = "SELECT small, big, huge, wide, doc, m, t, fixed, flags, y, zero, latin, \"odd `name\" FROM m";
    assert_eq!(
        rows(&p, sql).await,
        ["-7|9007199254740993|18446744073709551615|\
          123456789012345678901234567890123456789012.25|\
          {\"a\": 1}|bad|08:30:00|ab|5|2026||café|q"]
    );
}

/// The lowest and the highest values, and NULLs.
#[cfg(feature = "clickhouse")]
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn reads_every_clickhouse_type() {
    let connection = connection("clickhouse");
    let (p, _) = build("clickhouse", &connection, "kinds", "SELECT * FROM t").await;
    let got = rows(&p, "SELECT * FROM m ORDER BY n").await;
    assert_eq!(
        got,
        [
            "1|-128|-32768|-2147483648|-9223372036854775808|\
             -170141183460469231731687303715884105728|\
             -57896044618658097711785492504343953926634992332820282019728792003956564819968|\
             0|0|0|0|0|0|-1.5|0.1|1.5|-9999999.99|\
             -9999999999999999999999999999999999999999999999999999999999999999999999999.999|\
             1970-01-01|1900-01-01|1970-01-01T00:00:00|1900-01-01T03:00:00.001|\
             1970-01-01T00:00:00.000000100|1970-01-01T00:00:00.000000001|\
             DE|x|bad|00000000-0000-0000-0000-000000000001|10.0.0.1|::1|\
             ['a',NULL]|{'k':1}|(1,'x')|7|q|2",
            "2|127|32767|2147483647|9223372036854775807|\
             170141183460469231731687303715884105727|\
             57896044618658097711785492504343953926634992332820282019728792003956564819967|\
             255|65535|4294967295|18446744073709551615|\
             340282366920938463463374607431768211455|\
             115792089237316195423570985008687907853269984665640564039457584007913129639935|\
             1.5|1e300|-2.0|9999999.99|\
             9999999999999999999999999999999999999999999999999999999999999999999999999.999|\
             2149-06-06|2299-12-31|2106-02-07T06:28:15|2299-12-31T14:59:59.999|\
             2262-01-01T00:00:00.123456700|2262-04-11T23:47:16.854775807|\
             café|y|ok|ffffffff-ffff-ffff-ffff-ffffffffffff|255.255.255.255|\
             ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff|[]|{}|(255,'')|4294967295||4",
            "3||||||||||||||||||||||||||||||[]|{}|(0,'')|||6",
        ]
    );
    assert_eq!(
        rows(
            &p,
            "SELECT DISTINCT arrow_typeof(u64), arrow_typeof(i128), arrow_typeof(d76), \
             arrow_typeof(dt3), arrow_typeof(dt9) FROM m"
        )
        .await,
        ["UInt64|Decimal256(39, 0)|Decimal256(76, 3)|Timestamp(µs)|Timestamp(ns)"]
    );
}

/// The lowest and the highest values, and NULLs.
#[cfg(feature = "mssql")]
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn reads_every_mssql_type() {
    let connection = connection("mssql");
    let (p, _) = build("mssql", &connection, "kinds", "SELECT * FROM t").await;
    let sql = "SELECT * EXCEPT (version) FROM m ORDER BY n";
    assert_eq!(
        rows(&p, sql).await,
        [
            "1|false|0|-32768|-2147483648|-9223372036854775808|-1.5|0.1|-9999999.99|\
             -9999999999999999999999999999.9999999999|-922337203685477.5808|-214748.3648|\
             0001-01-01|00:00:00.0000000|1753-01-01T00:00:00|0001-01-01T00:00:00|\
             1900-01-01T00:00:00|0001-01-01T00:00:00|ab|é|café|資料|long|длинный|<a>1</a>|\
             00000000-0000-0000-0000-000000000001|00ff||01|555|7|2",
            "2|true|255|32767|2147483647|9223372036854775807|1.5|1e300|9999999.99|\
             9999999999999999999999999999.9999999999|922337203685477.5807|214748.3647|\
             9999-12-31|23:59:59.9999999|9999-12-31T23:59:59.997|9999-12-31T23:59:59.999999|\
             2079-06-06T23:59:00|2026-01-05T08:00:00.123456||||||||\
             FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF|0100|00ff||||4",
            "3|||||||||||||||||||||||||||||||6",
        ]
    );
    let sql = "SELECT count(version), arrow_typeof(first_value(tiny)), \
               arrow_typeof(first_value(coins)), arrow_typeof(first_value(dto)) FROM m";
    assert_eq!(
        rows(&p, sql).await,
        ["3|UInt8|Decimal128(10, 4)|Timestamp(µs)"]
    );
}

/// A filter compares the digits that are read, though the server holds more.
#[cfg(feature = "mssql")]
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn mssql_filters_use_the_digits_that_are_read() {
    let connection = connection("mssql");
    for (filter, expected) in [
        ("dt2 = '2026-01-05T10:00:00.123456'", vec!["1", "2"]),
        ("dt2 <= '2026-01-05T10:00:00.123456'", vec!["1", "2"]),
        ("dt2 > '2026-01-05T10:00:00.123456'", vec!["3"]),
        ("dt2 >= '2026-01-05T10:00:00.123457'", vec!["3"]),
        ("dt = '2026-01-05T10:00:00.003'", vec!["1"]),
        ("dt = '2026-01-05T10:00:00.007'", vec!["2"]),
        ("dt >= '2026-01-05T10:00:00.007'", vec!["2", "3"]),
        ("dt < '2026-01-05T10:00:00.007'", vec!["1"]),
        ("dt <> '2026-01-05T10:00:00.007'", vec!["1", "3"]),
    ] {
        let sql = format!("SELECT id FROM t WHERE {filter}");
        let (p, _) = build("mssql", &connection, "digits", &sql).await;
        let got = rows(&p, "SELECT id FROM m ORDER BY id").await;
        assert_eq!(got, expected, "{filter}");
    }
    let sql = "SELECT nvc FROM t WHERE vc = 'café' AND nc = 'é'";
    let (p, _) = build("mssql", &connection, "kinds", sql).await;
    assert_eq!(rows(&p, "SELECT nvc FROM m").await, ["資料"]);
}

/// The lowest and the highest values, and NULLs.
#[cfg(feature = "oracle")]
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn reads_every_oracle_type() {
    let connection = connection("oracle");
    let (p, _) = build("oracle", &connection, "kinds", "SELECT * FROM t").await;
    let sql = "SELECT * EXCEPT (lng), length(lng) FROM m ORDER BY n";
    assert_eq!(
        rows(&p, sql).await,
        [
            "1|-99999999999999999999999999999999999999|-999999999999999999|\
             -9999999999999999999|-999999999999999999.99999999999999999999|-9999999.99|\
             -99999999999999999999999999999999999.999|-99900|-0.00099|\
             -999999999999999999999999999999999999990000000000|-0.1|-1.5|-3.4028235e38|\
             -1.7976931348623157e308|false|0001-01-01T00:00:00|0001-01-01T00:00:00|\
             0001-01-01T00:00:00.000001|1677-09-21T00:12:43.145224193|0001-01-01T22:00:00Z|\
             1899-12-31T15:00:00Z|-9999-11|-999 23:59:59.999999|ab|é|café|資料|длинный|\
             <a>1</a>|{\"a\":1}|00ff|01|7|8|9|2.00000000000000000000|40000",
            "2|99999999999999999999999999999999999999|999999999999999999|\
             9999999999999999999|999999999999999999.99999999999999999999|9999999.99|\
             99999999999999999999999999999999999.999|99900|0.00099|\
             999999999999999999999999999999999999990000000000|1e125|1.5|inf|NaN|true|\
             9999-12-31T23:59:59|9999-12-31T23:59:59|9999-12-31T23:59:59.999999|\
             2262-04-11T23:47:16.854775807|2026-07-05T08:00:00.123Z|\
             2026-01-05T01:00:00.123456Z|+9999-11|+999 23:59:59.999999|abcd|abcd||||\
             |[1,2]|0100|||||4.00000000000000000000|",
            &format!("3{}6.00000000000000000000|", "|".repeat(35)),
        ]
    );
    let sql = "SELECT DISTINCT arrow_typeof(big), arrow_typeof(bigger), arrow_typeof(bare), \
               arrow_typeof(tiny), arrow_typeof(huge), arrow_typeof(day), arrow_typeof(ts9), \
               arrow_typeof(key) FROM m";
    assert_eq!(
        rows(&p, sql).await,
        [
            "Int64|Decimal128(19, 0)|Decimal128(38, 20)|Decimal128(5, 5)|Decimal256(48, 0)|\
          Timestamp(µs)|Timestamp(ns)|Int64"
        ]
    );
    let sql = "SELECT \"odd name\", \"Key\", key FROM m WHERE n = 1";
    assert_eq!(rows(&p, sql).await, ["7|8|9"]);
}

#[cfg(feature = "oracle")]
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn reads_oracle_tables_of_any_name_and_size() {
    let connection = connection("oracle");
    let count = "SELECT count(*) AS n, count(DISTINCT id) AS ids FROM t";
    for (table, expected) in [
        ("many", "20000|20000"),
        ("MANY", "20000|20000"),
        ("Pqflow_Reader.Many", "20000|20000"),
        ("articles", "2|2"),
    ] {
        let (p, _) = build("oracle", &connection, table, count).await;
        assert_eq!(rows(&p, "SELECT * FROM m").await, [expected], "{table}");
    }
    let (p, _) = build("oracle", &connection, "many", "SELECT * FROM t LIMIT 9000").await;
    let sql = "SELECT count(*), count(DISTINCT note), count(other) FROM m";
    assert_eq!(rows(&p, sql).await, ["9000|9000|0"]);
    let (p, _) = build("oracle", &connection, "old_text", "SELECT * FROM t").await;
    assert_eq!(rows(&p, "SELECT * FROM m").await, ["1|kept in a LONG"]);
    // More decimals than the 20 that are read are rounded.
    let (p, _) = build("oracle", &connection, "digits", "SELECT * FROM t").await;
    assert_eq!(
        rows(&p, "SELECT * FROM m ORDER BY id").await,
        ["1|0.33333333333333333333", "2|0.66666666666666666667"]
    );
}

/// The library's own reader loses all but one of the batches in each piece of the answer.
#[cfg(feature = "clickhouse")]
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn reads_every_row_of_many_small_clickhouse_batches() {
    let connection = connection("clickhouse");
    let (p, _) = build("clickhouse", &connection, "drops", "SELECT * FROM t").await;
    assert_eq!(
        rows(&p, "SELECT count(*), sum(id), count(DISTINCT note) FROM m").await,
        ["200000|19999900000|200000"]
    );
}

/// `guarded` fails when it computes the row with id 1, so these only pass when
/// the filter runs in the database.
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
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

/// `2, 3, …`, written by `item`.
fn list(count: usize, item: impl Fn(usize) -> String) -> String {
    (2..2 + count).map(item).collect::<Vec<_>>().join(", ")
}

/// As above, `guarded` shows that the list ran in the database.
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn sends_lists_of_thousands_of_keys_to_the_database() {
    let ids = list(5000, |i| i.to_string());
    let first = Date32Type::parse("2026-01-04").unwrap();
    // Oracle writes a date in 57 bytes, and a filter of 250,000 is not sent.
    let days = list(3000, |i| {
        let day = Date32Array::from(vec![first + i as i32]);
        format!("'{}'", array_value_to_string(&day, 0).unwrap())
    });
    let texts = list(5000, |i| format!("'{i}'"));
    for (kind, connection) in servers() {
        for (filter, expected) in [
            (format!("id IN ({ids})"), vec!["2", "3", "4"]),
            (format!("day IN ({days})"), vec!["2"]),
            (format!("country IN ('FR', {texts})"), vec!["4"]),
        ] {
            let sql = format!("SELECT id, q FROM t WHERE {filter}");
            let (p, _) = build(kind, &connection, "guarded", &sql).await;
            let got = rows(&p, "SELECT id FROM m ORDER BY id").await;
            assert_eq!(got, expected, "{kind}: {}", &filter[..20]);
        }
    }
}

/// About the longest list that is sent, and one that is longer than ClickHouse takes.
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn lists_of_any_length_return_the_right_rows() {
    for (kind, connection) in servers() {
        for (table, count) in [("guarded", 3800), ("orders", 4500)] {
            let texts = list(count, |i| format!("'{i:060}'"));
            let sql = format!("SELECT id FROM t WHERE country IN ('FR', {texts})");
            let (p, _) = build(kind, &connection, table, &sql).await;
            let got = rows(&p, "SELECT id FROM m").await;
            assert_eq!(got, ["4"], "{kind}: {count}");
        }
    }
}

/// MySQL compares text without case; a model must not notice.
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn filters_return_the_rows_datafusion_would() {
    for (kind, connection) in servers() {
        // Oracle's DATE is a timestamp, which can't be compared with a text after 2262.
        let day = if kind == "oracle" {
            "CAST(day AS DATE)"
        } else {
            "day"
        };
        let last_day = format!("{day} = '{}-12-31'", last_year(kind));
        let before_last = format!("{day} < '9999-12-31'");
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
            (last_day.as_str(), vec!["4"]),
            (before_last.as_str(), before_9999(kind)),
            ("placed > '1700-01-01T00:00:00'", vec!["1", "2", "4"]),
            ("placed = '2026-01-05T10:00:00.123456'", vec!["1"]),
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

/// The servers that get the keys of a join.
fn servers_with_join_keys() -> impl Iterator<Item = (&'static str, String)> {
    kinds()
        .filter(|kind| ["postgres", "mysql"].contains(kind))
        .map(|kind| (kind, connection(kind)))
}

/// Builds `m` from `sql`, which joins `t` to `keys`, a model of one query.
fn join(kind: &str, connection: &str, table: &str, keys: &str, sql: &str) -> (TempProject, Output) {
    let p = project(kind, table, sql);
    p.write("models/keys.sql", keys);
    let o = cli(&p, connection, &["run", "--analyze"]);
    (p, o)
}

/// `guarded` shows that the keys ran in the database: reading its row with id 1 fails.
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn sends_the_keys_of_a_join_to_the_database() {
    let inner = "SELECT t.id, t.q FROM t JOIN keys k ON t.id = k.id";
    let two_and_four = "SELECT * FROM (VALUES (2), (4)) v(id)";
    let two_and_nine = "SELECT * FROM (VALUES (2), (9)) v(id)";
    for (kind, connection) in servers_with_join_keys() {
        for (keys, sql, expected) in [
            // They are BIGINT, and `id` is an INT.
            (two_and_four, inner, vec!["2", "4"]),
            (
                "SELECT CAST(id AS INT) AS id FROM (VALUES (2), (4), (4), (NULL)) v(id)",
                inner,
                vec!["2", "4", "4"],
            ),
            // As many as are sent one by one, around the row that can't be read.
            (
                "SELECT * FROM generate_series(-498, 503) v(id) WHERE id NOT IN (1, 3)",
                inner,
                vec!["2", "4"],
            ),
            // The same from a query of unknown size, which is joined in parts.
            (
                two_and_four,
                "SELECT t.id, t.q FROM \
                 (SELECT id FROM generate_series(-498, 503) v(id) WHERE id NOT IN (1, 3)) k \
                 JOIN t ON t.id = k.id",
                vec!["2", "4"],
            ),
            // More than that, so a range.
            (
                "SELECT value AS id FROM generate_series(3, 5000)",
                inner,
                vec!["3", "4"],
            ),
            // One is no INT.
            (
                "SELECT * FROM (VALUES (2), (5000000000)) v(id)",
                inner,
                vec!["2"],
            ),
            ("SELECT 7 AS id WHERE false", inner, vec![]),
            (
                "SELECT * FROM (VALUES ('FR'), ('fr')) v(id)",
                "SELECT t.id, t.q FROM t JOIN keys k ON t.country = k.id",
                vec!["4"],
            ),
            (
                "SELECT CAST(d AS DATE) AS id FROM (VALUES ('2026-01-06'), ('2026-02-06')) v(d)",
                "SELECT t.id, t.q FROM t JOIN keys k ON t.day = k.id",
                vec!["2"],
            ),
            (
                "SELECT * FROM (VALUES (2, 'de'), (4, 'DE')) v(id, c)",
                "SELECT t.id, t.q FROM t JOIN keys k ON t.id = k.id AND t.country = k.c",
                vec!["2"],
            ),
            (
                two_and_nine,
                "SELECT k.id, t.q FROM keys k LEFT JOIN t ON t.id = k.id",
                vec!["2", "9"],
            ),
            (
                two_and_nine,
                "SELECT id, q FROM t WHERE id IN (SELECT id FROM keys)",
                vec!["2"],
            ),
            (
                two_and_four,
                "SELECT t.id, t.q FROM t JOIN keys k ON t.id = k.id WHERE t.id < 4",
                vec!["2"],
            ),
        ] {
            let (p, o) = join(kind, &connection, "guarded", keys, sql);
            assert!(o.status.success(), "{kind}: {keys}: {sql}: {}", text(&o));
            let got = rows(&p, "SELECT id FROM m ORDER BY id").await;
            assert_eq!(got, expected, "{kind}: {keys}: {sql}");
        }
        let (_, o) = join(kind, &connection, "guarded", two_and_four, inner);
        let out = text(&o);
        let scan = out.lines().find(|line| line.contains("DatabaseScan"));
        assert!(scan.unwrap().contains("output_rows=2"), "{kind}: {out}");
    }
}

/// Every kind of join returns what it does without the keys.
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn joins_return_the_rows_datafusion_would() {
    let two_and_null = "SELECT * FROM (VALUES (2, 'de'), (NULL, NULL)) v(id, c)";
    let four = "SELECT * FROM (VALUES (4, 'FR'), (4, 'FR')) v(id, c)";
    for (kind, connection) in servers_with_join_keys() {
        for (keys, sql, expected) in [
            (
                two_and_null,
                "SELECT t.id FROM t LEFT JOIN keys k ON t.id = k.id",
                vec!["1", "2", "3", "4"],
            ),
            (
                two_and_null,
                "SELECT t.id FROM t FULL JOIN keys k ON t.id = k.id",
                vec!["1", "2", "3", "4", ""],
            ),
            (
                two_and_null,
                "SELECT t.id FROM t RIGHT JOIN keys k ON t.id = k.id",
                vec!["2", ""],
            ),
            (
                two_and_null,
                "SELECT id FROM t WHERE country NOT IN (SELECT c FROM keys)",
                vec![],
            ),
            (
                four,
                "SELECT id FROM t WHERE country NOT IN (SELECT c FROM keys)",
                vec!["1", "2"],
            ),
            (
                four,
                "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM keys k WHERE k.id = t.id)",
                vec!["1", "2", "3"],
            ),
            (
                two_and_null,
                "SELECT t.id FROM t JOIN keys k ON t.country IS NOT DISTINCT FROM k.c",
                vec!["2", "3"],
            ),
            // `de` and `DE` are one text to MySQL.
            (
                two_and_null,
                "SELECT t.id FROM t JOIN keys k ON t.country = k.c",
                vec!["2"],
            ),
            (
                four,
                "SELECT t.id FROM t JOIN keys k ON t.id = k.id",
                vec!["4", "4"],
            ),
            // Keys below the LIMIT would let another row through.
            (
                four,
                "SELECT t.id FROM (SELECT id FROM t LIMIT 1) t JOIN keys k ON t.id = k.id",
                vec![],
            ),
            (
                four,
                "SELECT t.id FROM (SELECT id FROM t ORDER BY id LIMIT 2) t \
                 JOIN keys k ON t.id = k.id",
                vec![],
            ),
            (
                four,
                "SELECT t.id FROM t JOIN keys k ON t.id = k.id ORDER BY t.id DESC LIMIT 1",
                vec!["4"],
            ),
            (four, "SELECT id FROM t ORDER BY id LIMIT 2", vec!["1", "2"]),
            // The scan runs once for every step, each with other keys.
            (
                four,
                "WITH RECURSIVE r AS (SELECT CAST(1 AS BIGINT) AS id UNION ALL \
                 SELECT CAST(t.id AS BIGINT) + 1 FROM r JOIN t ON t.id = r.id) SELECT id FROM r",
                vec!["1", "2", "3", "4", "5"],
            ),
        ] {
            let (p, o) = join(kind, &connection, "orders", keys, sql);
            assert!(o.status.success(), "{kind}: {sql}: {}", text(&o));
            let got = rows(&p, "SELECT id FROM m ORDER BY id NULLS LAST").await;
            assert_eq!(got, expected, "{kind}: {sql}");
        }
    }
}

/// The large side starts after the small one, and must not wait for one that failed.
#[test]
#[ignore = "needs the servers: dev/run databases"]
fn a_small_side_that_fails_ends_the_run() {
    for (kind, connection) in servers_with_join_keys() {
        let p = project(
            kind,
            "orders",
            "SELECT t.id FROM t JOIN (SELECT id / (id - 2) AS id FROM keys) k ON t.id = k.id",
        );
        p.write("models/keys.sql", "SELECT * FROM (VALUES (2), (4)) v(id)");
        let mut run = Command::new(env!("CARGO_BIN_EXE_pqflow"))
            .env("TEST_DB", connection)
            .arg("-p")
            .arg(p.path())
            .arg("run")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let started = Instant::now();
        let status = loop {
            if let Some(status) = run.try_wait().unwrap() {
                break status;
            }
            if started.elapsed() > Duration::from_secs(60) {
                run.kill().unwrap();
                panic!("{kind}: the run did not end");
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        assert!(!status.success(), "{kind}");
    }
}

#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn empty_tables_other_schemas_and_joins_work() {
    for (kind, connection) in servers() {
        let (p, _) = build(kind, &connection, "empty_table", "SELECT id, note FROM t").await;
        assert_eq!(rows(&p, "SELECT count(note) FROM m").await, ["0"], "{kind}");
        let sql = "SELECT count(*) AS n FROM t a JOIN t b ON a.id = b.id";
        let (p, _) = build(kind, &connection, "shop.items", sql).await;
        assert_eq!(rows(&p, "SELECT n FROM m").await, ["2"], "{kind}");
    }
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn a_postgres_table_name_keeps_its_case() {
    let (p, _) = build(
        "postgres",
        &connection("postgres"),
        "Mixed",
        "SELECT id FROM t",
    )
    .await;
    assert_eq!(rows(&p, "SELECT id FROM m").await, ["42"]);
}

#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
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
            assert!(
                !shown.contains(secret),
                "{kind} shows its login or address: {shown}"
            );
        }
    }
}

#[test]
#[ignore = "needs the servers: dev/run databases"]
fn missing_tables_and_unreadable_columns_are_named() {
    for (kind, connection) in servers() {
        let p = project(kind, "nope", "SELECT 1 AS x FROM t");
        let o = cli(&p, &connection, &["run"]);
        assert!(!o.status.success());
        let e = text(&o);
        assert!(e.contains("source 't'") && e.contains("'nope'"), "{e}");
        assert!(e.contains("table not found"), "{e}");
    }
    // Tables per server that can't be read, and why.
    for (kind, table, sql, wants) in [
        (
            "mysql",
            "places",
            "SELECT id FROM t",
            ["column 'spot'", "point"],
        ),
        (
            "postgres",
            "endless",
            "SELECT d FROM t",
            ["source 't'", "infinite"],
        ),
        (
            "clickhouse",
            "places",
            "SELECT id FROM t",
            ["column 'spot'", "AggregateFunction"],
        ),
        (
            "mssql",
            "places",
            "SELECT id FROM t",
            ["column 'spot'", "geography"],
        ),
        (
            "mssql",
            "anything",
            "SELECT id FROM t",
            ["column 'v'", "sql_variant"],
        ),
        (
            "oracle",
            "places",
            "SELECT id FROM t",
            ["column 'SPOT'", "BFILE"],
        ),
        (
            "oracle",
            "vectors",
            "SELECT id FROM t",
            ["column 'V'", "VECTOR"],
        ),
        (
            "oracle",
            "wide_numbers",
            "SELECT amount FROM t",
            ["column 'amount'", "1234567890123456789"],
        ),
        (
            "oracle",
            "far",
            "SELECT seen FROM t",
            ["column 'SEEN'", "2300"],
        ),
        (
            "clickhouse",
            "far",
            "SELECT d FROM t",
            ["column 'd'", "2299"],
        ),
        (
            "clickhouse",
            "raw",
            "SELECT s FROM t",
            ["source 't'", "UTF"],
        ),
    ] {
        if !kinds().any(|given| given == kind) {
            continue;
        }
        let p = project(kind, table, sql);
        let o = cli(&p, &connection(kind), &["run"]);
        assert!(!o.status.success(), "{kind} {table}");
        let e = text(&o);
        assert!(wants.iter().all(|w| e.contains(w)), "{kind} {table}: {e}");
    }
}

#[test]
#[ignore = "needs the servers: dev/run databases"]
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
    let closed = ClosedPort::new();
    let port = closed.address().port();
    for kind in KINDS {
        let p = project(kind, "orders", "SELECT id FROM t");
        let connection = format!("{kind}://someone:hunter2-pw@127.0.0.1:{port}/shop");
        let o = cli(&p, &connection, &["run"]);
        assert!(!o.status.success());
        let e = text(&o);
        assert!(
            e.contains("source 't'") && e.to_lowercase().contains("connect to"),
            "{e}"
        );
        assert!(!e.contains("hunter2-pw") && !e.contains("someone"), "{e}");
        let o = cli(&p, &connection, &["catalog"]);
        assert!(o.status.success(), "{}", text(&o));
        assert!(
            text(&o).to_lowercase().contains("connect to"),
            "{}",
            text(&o)
        );
        assert!(!text(&o).contains("hunter2-pw"), "{}", text(&o));
    }
}

#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn a_lost_connection_builds_the_model_again() {
    for (kind, connection) in servers() {
        // Refused for longer than the first pause.
        let proxy = Proxy::new(&connection, 1, Duration::from_millis(1500));
        let p = project(kind, "many", "SELECT * FROM t");
        let o = cli(&p, &proxy.url(&connection), &["run"]);
        let printed = text(&o);
        assert!(o.status.success(), "{kind}: {printed}");
        assert_eq!(proxy.left(), 0, "{kind}: {printed}");
        let again = printed.matches("trying once more").count();
        assert!((1..=3).contains(&again), "{kind}: {printed}");
        assert!(
            printed.contains(&format!("model 'm': source 't' ({kind} table 'many')")),
            "{printed}"
        );
        assert!(!printed.contains("pqflow_reader"), "{kind}: {printed}");
        let counted = rows(&p, "SELECT count(*), count(DISTINCT id) FROM m").await;
        let all = if kind == "oracle" {
            "20000|20000"
        } else {
            "50000|50000"
        };
        assert_eq!(counted, [all], "{kind}");
    }
}

/// Sets `timeout` for the source of `project`.
fn with_timeout(p: &TempProject, timeout: &str) {
    let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    let table = "table = ";
    p.write(
        "pqflow.toml",
        &config.replace(table, &format!("timeout = \"{timeout}\", {table}")),
    );
}

#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn rows_that_stop_coming_build_the_model_again() {
    for (kind, connection) in servers() {
        let proxy = Proxy::stalling(&connection, 1);
        let p = project(kind, "many", "SELECT * FROM t");
        with_timeout(&p, "5s");
        let o = cli(&p, &proxy.url(&connection), &["run"]);
        let printed = text(&o);
        assert!(o.status.success(), "{kind}: {printed}");
        assert_eq!(proxy.left(), 0, "{kind}: {printed}");
        assert!(printed.contains("timed out"), "{kind}: {printed}");
        assert!(!printed.contains("pqflow_reader"), "{kind}: {printed}");
        let counted = rows(&p, "SELECT count(*) - count(DISTINCT id) FROM m").await;
        assert_eq!(counted, ["0"], "{kind}");
    }
}

/// The other servers need no test with a server (`database_timeouts.rs`). Oracle's client does, as
/// not every machine has it.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "needs the servers: dev/run databases"]
fn a_server_that_never_answers_ends_the_run_of_oracle() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || listener.incoming().collect::<Vec<_>>());
    let connection = format!("oracle://etl:hunter2@{address}/shop?sslmode=disable");
    let source = project("oracle", "t", "SELECT * FROM t");
    with_timeout(&source, "2s");
    let published = TempProject::new();
    published.write(
        "pqflow.toml",
        "[sources]\n[models.m]\npublish = { type = \"oracle\", connection = \"${TEST_DB}\", \
         table = \"t\", timeout = \"2s\" }",
    );
    published.write("models/m.sql", "SELECT 1 AS n");
    for p in [source, published] {
        let started = Instant::now();
        let o = cli(&p, &connection, &["run"]);
        assert!(!o.status.success());
        assert!(text(&o).contains("timed out"), "{}", text(&o));
        assert!(!text(&o).contains("hunter2"), "{}", text(&o));
        let took = started.elapsed();
        assert!(took < Duration::from_secs(20), "{took:?}: {}", text(&o));
    }
}

/// The server works for three seconds before the first row.
#[cfg(feature = "postgres")]
#[test]
#[ignore = "needs the servers: dev/run databases"]
fn a_timeout_ends_a_query_of_postgres_without_a_row() {
    let p = project("postgres", "slow", "SELECT * FROM t");
    with_timeout(&p, "1s");
    let o = cli(&p, &connection("postgres"), &["query", "SELECT * FROM t"]);
    assert!(!o.status.success());
    assert!(text(&o).contains("within 1s"), "{}", text(&o));
    let p = project("postgres", "slow", "SELECT * FROM t");
    let o = cli(&p, &connection("postgres"), &["run"]);
    assert!(o.status.success(), "{}", text(&o));
}

#[cfg(feature = "postgres")]
#[test]
#[ignore = "needs the servers: dev/run databases"]
fn a_lost_connection_to_postgres_appends_no_row_twice() {
    let connection = connection("postgres");
    let incremental =
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=id\nSELECT * FROM t";
    let p = project("postgres", "many", &format!("{incremental} WHERE id <= 10"));
    let o = cli(&p, &connection, &["run"]);
    assert!(o.status.success(), "{}", text(&o));
    p.write("models/m.sql", incremental);
    let proxy = Proxy::new(&connection, 1, Duration::ZERO);
    let o = cli(&p, &proxy.url(&connection), &["run"]);
    assert!(o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("trying once more"), "{}", text(&o));
    let count = "SELECT count(*) || '|' || count(DISTINCT id) AS n FROM m";
    let counted = text(&cli(&p, &connection, &["query", count]));
    assert!(counted.contains("50000|50000"), "{counted}");
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "needs the servers: dev/run databases"]
async fn postgres_is_given_up_after_three_more_tries_and_the_old_output_stays() {
    let connection = connection("postgres");
    let (p, _) = build("postgres", &connection, "many", "SELECT * FROM t LIMIT 5").await;
    p.write("models/m.sql", "SELECT * FROM t");
    let proxy = Proxy::new(&connection, u32::MAX, Duration::ZERO);
    let o = cli(&p, &proxy.url(&connection), &["run"]);
    assert!(!o.status.success());
    assert_eq!(
        text(&o).matches("trying once more").count(),
        3,
        "{}",
        text(&o)
    );
    assert_eq!(u32::MAX - proxy.left(), 4);
    assert_eq!(rows(&p, "SELECT count(*) FROM m").await, ["5"]);
}

/// Another try can't help when the data is the reason.
#[cfg(feature = "postgres")]
#[test]
#[ignore = "needs the servers: dev/run databases"]
fn a_row_that_postgres_cannot_read_is_not_tried_again() {
    let p = project("postgres", "guarded", "SELECT * FROM t");
    let o = cli(&p, &connection("postgres"), &["run"]);
    assert!(!o.status.success());
    assert!(text(&o).contains("division by zero"), "{}", text(&o));
    assert!(!text(&o).contains("trying"), "{}", text(&o));
}

/// The rows of the fixture are old, but for one of 9999-12-31, which doesn't count.
#[test]
#[ignore = "needs the servers: dev/run databases"]
fn freshness_is_read_from_a_column() {
    for (kind, connection) in servers() {
        for column in ["placed", "seen", "day"] {
            for (within, passes) in [("24h", false), ("10000 days", true)] {
                let p = project(kind, "orders", "SELECT 1 AS n");
                let source = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
                let freshness = format!(
                    ", freshness = {{ column = \"{column}\", within = \"{within}\" }} }}\n"
                );
                p.write("pqflow.toml", &source.replace(" }\n", &freshness));
                let o = cli(&p, &connection, &["test"]);
                let line = match passes {
                    true => "✓ freshness  t  age ".to_string(),
                    false => format!("✗ freshness  t  no {column} within 24h"),
                };
                assert!(text(&o).contains(&line), "{kind} {column}: {}", text(&o));
                assert_eq!(o.status.success(), passes, "{kind} {column}: {}", text(&o));
            }
        }
    }
}
