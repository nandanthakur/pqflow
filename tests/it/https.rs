use crate::common::{
    arrow_file,
    workbook::{xlsx, Cell},
    TempProject,
};
use datafusion::prelude::SessionContext;
use pqflow::internals::checks::{self, FreshnessStatus};
use pqflow::internals::config::Config;
use pqflow::internals::event::Events;
use pqflow::internals::state::STATE_FILE;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

enum Entry {
    File {
        body: Vec<u8>,
        modified: Option<u64>,
    },
    Status(u16),
}

/// A plain HTTP server on 127.0.0.1 that serves an in-memory map of paths:
/// HEAD, GET and `Range` (with 206 and `Content-Range`), 404 for the rest.
struct Server {
    port: u16,
    entries: Arc<Mutex<HashMap<String, Entry>>>,
}

impl Server {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let entries: Arc<Mutex<HashMap<String, Entry>>> = Arc::default();
        let shared = entries.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let entries = shared.clone();
                std::thread::spawn(move || serve(stream, &entries));
            }
        });
        Self { port, entries }
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}/{path}", self.port)
    }

    /// `age` is how long ago the file was modified; `None` sends no `Last-Modified`.
    fn put(&self, path: &str, body: &[u8], age: Option<Duration>) {
        let modified = age.map(|a| {
            (SystemTime::now() - a)
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs()
        });
        let body = body.to_vec();
        self.entries
            .lock()
            .unwrap()
            .insert(format!("/{path}"), Entry::File { body, modified });
    }

    fn fail(&self, path: &str, status: u16) {
        self.entries
            .lock()
            .unwrap()
            .insert(format!("/{path}"), Entry::Status(status));
    }
}

fn serve(mut stream: TcpStream, entries: &Mutex<HashMap<String, Entry>>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request = String::new();
    if reader.read_line(&mut request).unwrap_or(0) == 0 {
        return;
    }
    let mut parts = request.split_whitespace();
    let (method, path) = (parts.next().unwrap(), parts.next().unwrap().to_string());
    let mut range = None;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let line = line.trim();
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("range") {
                range = Some(value.trim().to_string());
            }
        }
    }
    let entries = entries.lock().unwrap();
    let (status, headers, body) = match entries.get(&path) {
        None => (404, String::new(), Vec::new()),
        Some(Entry::Status(code)) => (*code, String::new(), Vec::new()),
        Some(Entry::File { body, modified }) => {
            let mut headers = String::from("Accept-Ranges: bytes\r\n");
            if let Some(secs) = modified {
                headers.push_str(&format!("Last-Modified: {}\r\n", http_date(*secs)));
            }
            match range.as_deref().and_then(|r| byte_range(r, body.len())) {
                Some((start, end)) => {
                    headers.push_str(&format!(
                        "Content-Range: bytes {start}-{end}/{}\r\n",
                        body.len()
                    ));
                    (206, headers, body[start..=end].to_vec())
                }
                None => (200, headers, body.clone()),
            }
        }
    };
    let reason = if status == 206 {
        "Partial Content"
    } else {
        "Status"
    };
    let length = body.len();
    let mut head = format!("HTTP/1.1 {status} {reason}\r\n{headers}Content-Length: {length}\r\nConnection: close\r\n\r\n");
    if method == "HEAD" {
        // A HEAD answer carries the length of the body a GET would send.
        if let Some(Entry::File { body, .. }) = entries.get(&path) {
            head = head.replace(
                &format!("Content-Length: {length}"),
                &format!("Content-Length: {}", body.len()),
            );
        }
        let _ = stream.write_all(head.as_bytes());
    } else {
        let _ = stream.write_all(head.as_bytes());
        let _ = stream.write_all(&body);
    }
    let mut rest = Vec::new();
    let _ = stream.shutdown(std::net::Shutdown::Write);
    let _ = reader.read_to_end(&mut rest);
}

/// `bytes=a-b`, `bytes=a-` and the suffix form `bytes=-n`, as inclusive offsets.
fn byte_range(header: &str, len: usize) -> Option<(usize, usize)> {
    let (from, to) = header.strip_prefix("bytes=")?.split_once('-')?;
    let last = len.checked_sub(1)?;
    match (from, to) {
        ("", n) => Some((len.saturating_sub(n.parse().ok()?), last)),
        (a, "") => Some((a.parse().ok()?, last)),
        (a, b) => Some((a.parse().ok()?, b.parse::<usize>().ok()?.min(last))),
    }
}

/// RFC 1123, such as `Thu, 01 Jan 1970 00:00:00 GMT`.
fn http_date(secs: u64) -> String {
    let (days, rest) = ((secs / 86400) as i64, secs % 86400);
    let weekday = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"][(days % 7) as usize];
    // Days since 1970-01-01 to a civil date (Howard Hinnant's algorithm).
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let name = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ][(month - 1) as usize];
    format!(
        "{weekday}, {day:02} {name} {year} {:02}:{:02}:{:02} GMT",
        rest / 3600,
        rest % 3600 / 60,
        rest % 60
    )
}

#[test]
fn formats_http_dates() {
    assert_eq!(http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
    assert_eq!(http_date(1_700_000_000), "Tue, 14 Nov 2023 22:13:20 GMT");
}

const HOUR: Duration = Duration::from_secs(3600);

/// A Parquet file with `orders(id, amount)`, written by DataFusion at test time.
async fn parquet_bytes() -> Vec<u8> {
    let dir = TempProject::new();
    let file = dir.path().join("orders.parquet");
    SessionContext::new()
        .sql(&format!(
            "COPY (SELECT CAST(id AS BIGINT) AS id, CAST(id * 10 AS BIGINT) AS amount \
             FROM (VALUES (1), (2), (3)) AS t(id)) TO '{}' STORED AS PARQUET",
            file.display()
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    std::fs::read(file).unwrap()
}

fn project(sources: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n{sources}\n"),
    );
    project.write(
        "models/big.sql",
        "SELECT id, amount FROM orders WHERE amount > 10",
    );
    project
}

fn pqflow(project: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .args(args)
        .output()
        .unwrap()
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn load_err(project: &TempProject) -> String {
    format!(
        "{:#}",
        Config::load(project.path(), &Events::default()).unwrap_err()
    )
}

#[tokio::test]
async fn reads_a_parquet_source_in_run_query_and_catalog() {
    let server = Server::start();
    server.put("data/orders.parquet", &parquet_bytes().await, Some(HOUR));
    let project = project(&format!(
        "orders = \"{}\"",
        server.url("data/orders.parquet")
    ));

    let run = pqflow(&project, &["run"]);
    assert!(run.status.success(), "{}", stderr(&run));
    assert!(project.path().join("out/big.parquet").exists());

    let query = pqflow(
        &project,
        &["query", "SELECT SUM(amount) AS total FROM orders"],
    );
    assert!(query.status.success(), "{}", stderr(&query));
    assert!(stdout(&query).contains("60"), "{}", stdout(&query));

    let catalog = pqflow(&project, &["catalog"]);
    assert!(catalog.status.success(), "{}", stderr(&catalog));
    let json = stdout(&catalog);
    assert!(json.contains(&server.url("data/orders.parquet")), "{json}");
    assert!(json.contains("\"amount\""), "{json}");
}

#[test]
fn reads_an_arrow_source() {
    let server = Server::start();
    server.put("orders.arrow", &arrow_file(64, 1..4), Some(HOUR));
    let project = project(&format!("orders = \"{}\"", server.url("orders.arrow")));
    let query = pqflow(&project, &["query", "SELECT SUM(id) AS total FROM orders"]);
    assert!(query.status.success(), "{}", stderr(&query));
    assert!(stdout(&query).contains(" 6 "), "{}", stdout(&query));
}

#[tokio::test]
async fn reads_a_csv_source_with_options() {
    let server = Server::start();
    server.put("raw.csv", b"2;b\n1;a\n", Some(HOUR));
    let project = project(&format!(
        "orders = {{ path = \"{}\", has_header = false, delimiter = \";\" }}",
        server.url("raw.csv")
    ));
    let query = pqflow(
        &project,
        &[
            "query",
            "SELECT column_1, column_2 FROM orders ORDER BY column_1",
        ],
    );
    assert!(query.status.success(), "{}", stderr(&query));
    let text = stdout(&query);
    let rows: Vec<Vec<&str>> = text
        .lines()
        .filter(|l| l.starts_with('|'))
        .map(|l| l.trim_matches('|').split('|').map(str::trim).collect())
        .collect();
    assert_eq!(rows[1..], [vec!["1", "a"], vec!["2", "b"]], "{text}");
}

#[tokio::test]
async fn format_setting_reads_a_url_without_an_extension() {
    let server = Server::start();
    server.put("export", b"id,name\n1,x\n2,y\n", Some(HOUR));
    let project = project(&format!(
        "orders = {{ path = \"{}\", format = \"csv\" }}",
        server.url("export")
    ));
    let query = pqflow(&project, &["query", "SELECT name FROM orders ORDER BY id"]);
    assert!(query.status.success(), "{}", stderr(&query));
    assert!(stdout(&query).contains(" y "), "{}", stdout(&query));
}

#[test]
fn a_404_names_the_source_and_the_url() {
    let server = Server::start();
    let url = server.url("gone.parquet");
    let project = project(&format!("orders = \"{url}\""));
    let run = pqflow(&project, &["run"]);
    assert!(!run.status.success());
    let err = stderr(&run);
    assert!(err.contains("orders") && err.contains(&url), "{err}");
    assert!(!err.contains("gen-data"), "{err}");
}

#[test]
fn a_500_names_the_source_and_the_url() {
    let server = Server::start();
    server.fail("broken.parquet", 500);
    let url = server.url("broken.parquet");
    let project = project(&format!("orders = \"{url}\""));
    let run = pqflow(&project, &["run"]);
    assert!(!run.status.success());
    let err = stderr(&run);
    assert!(err.contains("orders") && err.contains(&url), "{err}");
}

async fn freshness_of(server: &Server, project: &TempProject) -> FreshnessStatus {
    let _ = server;
    let cfg = Config::load(project.path(), &Events::default()).unwrap();
    let mut outcomes = checks::run_freshness(project.path(), &cfg, SystemTime::now())
        .await
        .unwrap();
    assert_eq!(outcomes.len(), 1);
    let outcome = outcomes.pop().unwrap();
    assert_eq!(
        outcome.passed(),
        matches!(outcome.status, FreshnessStatus::Fresh(_))
    );
    outcome.status
}

fn fresh_project(server: &Server, path: &str) -> TempProject {
    project(&format!(
        "orders = {{ path = \"{}\", freshness = \"24h\" }}",
        server.url(path)
    ))
}

#[tokio::test]
async fn freshness_uses_last_modified() {
    let server = Server::start();
    server.put("new.csv", b"id\n1\n", Some(HOUR));
    server.put("old.csv", b"id\n1\n", Some(48 * HOUR));
    let fresh = freshness_of(&server, &fresh_project(&server, "new.csv")).await;
    assert!(matches!(fresh, FreshnessStatus::Fresh(_)), "{fresh:?}");

    let old = fresh_project(&server, "old.csv");
    let stale = freshness_of(&server, &old).await;
    assert!(matches!(stale, FreshnessStatus::Stale(_)), "{stale:?}");
    let test = pqflow(&old, &["test"]);
    assert!(!test.status.success(), "{}", stdout(&test));
}

#[tokio::test]
async fn freshness_without_a_date_fails() {
    let server = Server::start();
    server.put("undated.csv", b"id\n1\n", None);
    let project = fresh_project(&server, "undated.csv");
    let cfg = Config::load(project.path(), &Events::default()).unwrap();
    let outcomes = checks::run_freshness(project.path(), &cfg, SystemTime::now())
        .await
        .unwrap();
    assert!(!outcomes[0].passed());
    assert!(
        outcomes[0].detail().contains("server gave no date"),
        "{}",
        outcomes[0].detail()
    );
}

#[tokio::test]
async fn freshness_of_a_missing_file_is_missing() {
    let server = Server::start();
    let project = fresh_project(&server, "nothing.csv");
    let status = freshness_of(&server, &project).await;
    assert!(matches!(status, FreshnessStatus::Missing(_)), "{status:?}");
    assert!(!pqflow(&project, &["test"]).status.success());
}

#[tokio::test]
async fn test_runs_column_checks_and_freshness_against_the_server() {
    let server = Server::start();
    server.put("orders.parquet", &parquet_bytes().await, Some(HOUR));
    let project = project(&format!(
        "orders = {{ path = \"{}\", freshness = \"24h\" }}\n[tests.orders]\nid = [\"not_null\", \"unique\"]",
        server.url("orders.parquet")
    ));
    let test = pqflow(&project, &["test"]);
    assert!(test.status.success(), "{}{}", stdout(&test), stderr(&test));
    let out = stdout(&test);
    assert!(
        out.contains("freshness") && out.contains("not_null"),
        "{out}"
    );
}

#[tokio::test]
async fn a_model_reading_a_web_source_is_never_skipped() {
    let server = Server::start();
    server.put("orders.parquet", &parquet_bytes().await, Some(HOUR));
    let project = project(&format!("orders = \"{}\"", server.url("orders.parquet")));
    for _ in 0..2 {
        let run = pqflow(&project, &["run"]);
        assert!(run.status.success(), "{}", stderr(&run));
        let out = stdout(&run);
        assert!(
            !out.contains("up to date") && !out.contains("skipped"),
            "{out}"
        );
        assert!(out.contains("big"), "{out}");
    }
    // A model with an input that can't be measured is not recorded in the state.
    let state = std::fs::read_to_string(project.path().join("out").join(STATE_FILE));
    assert!(!state.is_ok_and(|s| s.contains("[models.big")));
}

#[test]
fn urls_the_config_refuses_name_the_source() {
    for (url, why) in [
        ("https://127.0.0.1/data/", "ends in a slash"),
        ("https://127.0.0.1/x.parquet?a=1", "query string"),
        ("http://example.com/x.parquet", "plain http"),
    ] {
        let project = project(&format!("orders = \"{url}\""));
        let err = load_err(&project);
        assert!(err.contains("source 'orders'"), "{why}: {err}");
    }
}

#[test]
fn http_is_accepted_for_localhost_only() {
    for host in ["localhost:8080", "127.0.0.1:8080", "LOCALHOST"] {
        let project = project(&format!("orders = \"http://{host}/x.parquet\""));
        assert!(
            Config::load(project.path(), &Events::default()).is_ok(),
            "{host}"
        );
    }
}

#[test]
fn credentials_in_a_url_are_refused_without_printing_them() {
    let project = project("orders = \"https://user:secret@127.0.0.1/x.parquet\"");
    let err = load_err(&project);
    assert!(
        err.contains("source 'orders'") && err.contains("credentials"),
        "{err}"
    );
    for leaked in ["user", "secret", "127.0.0.1"] {
        assert!(!err.contains(leaked), "{leaked} in {err}");
    }
}

#[test]
fn output_dir_cannot_be_a_web_address() {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"https://127.0.0.1/out\"\n[sources]\n",
    );
    let err = load_err(&project);
    assert!(err.contains("output_dir"), "{err}");

    project.write(
        "pqflow.toml",
        "output_dir = \"https://user:secret@host/out\"\n[sources]\n",
    );
    let err = load_err(&project);
    assert!(
        err.contains("output_dir") && !err.contains("secret"),
        "{err}"
    );
}

#[test]
fn unit_tests_never_contact_a_web_source() {
    // Bind a port and drop the listener, so nothing is listening there.
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let project = project(&format!(
        "orders = \"http://127.0.0.1:{port}/orders.parquet\""
    ));
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\norders = \"http://127.0.0.1:{port}/orders.parquet\"\n\
             [unit_tests.big]\nmodel = \"big\"\ngiven.orders = [{{ id = 1, amount = 5 }}, {{ id = 2, amount = 50 }}]\n\
             expect = [{{ id = 2, amount = 50 }}]\n"
        ),
    );
    let test = pqflow(&project, &["test", "--unit"]);
    assert!(test.status.success(), "{}{}", stdout(&test), stderr(&test));
}

#[test]
fn reads_a_workbook() {
    let server = Server::start();
    let rows = vec![
        vec![Cell::Text("id"), Cell::Text("amount")],
        vec![Cell::Number("1"), Cell::Number("20.5")],
    ];
    server.put("b.xlsx", &xlsx(&[("S", rows)]), Some(HOUR));
    let project = project(&format!("orders = \"{}\"", server.url("b.xlsx")));
    let query = pqflow(&project, &["query", "SELECT amount FROM orders"]);
    assert!(query.status.success(), "{}", stderr(&query));
    assert!(stdout(&query).contains("20.5"), "{}", stdout(&query));
}
