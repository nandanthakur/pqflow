//! `type = "http_api"`: reading the rows of a web API, which is in the test.

use crate::common::TempProject;
use crate::http_server::Server;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use std::process::{Command, Output};

pub fn cli(p: &TempProject, args: &[&str]) -> Output {
    let temp = p.path().join("temp");
    std::fs::create_dir_all(&temp).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .env("pqflow_test_secret", "hunter2")
        .env("TMPDIR", &temp)
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let left = std::fs::read_dir(&temp).unwrap().count();
    assert_eq!(left, 0, "{args:?} left files in the temporary folder");
    output
}

pub fn text(o: &Output) -> String {
    let (out, err) = (&o.stdout, &o.stderr);
    format!(
        "{}{}",
        String::from_utf8_lossy(out),
        String::from_utf8_lossy(err)
    )
}

pub fn succeeds(p: &TempProject) -> String {
    let o = cli(p, &["run"]);
    assert!(o.status.success(), "{}", text(&o));
    text(&o)
}

fn fails(p: &TempProject) -> String {
    let o = cli(p, &["run"]);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(!text(&o).contains("hunter2"), "{}", text(&o));
    text(&o)
}

/// A project whose model `m` has every row of the API at `server`.
pub fn project(server: &Server, settings: &str) -> TempProject {
    let p = TempProject::new();
    let url = format!("{}/items?limit=2", server.origin());
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"target\"\n[sources.items]\ntype = \"http_api\"\nurl = \"{url}\"\n{settings}\n"),
    );
    p.write("models/m.sql", "SELECT * FROM items");
    p
}

async fn table(p: &TempProject) -> String {
    let ctx = SessionContext::new();
    let path = p.path().join("target/m.parquet");
    let df = ctx
        .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

async fn ids(p: &TempProject) -> Vec<String> {
    let table = table(p).await;
    let rows = table.lines().skip(3).filter(|line| line.starts_with('|'));
    rows.map(|row| row.trim_matches(['|', ' ']).to_string())
        .collect()
}

pub fn lines(server: &Server) -> Vec<String> {
    server.take().into_iter().map(|r| r.line).collect()
}

const ID: &str = "columns = { id = \"bigint\" }";

#[tokio::test]
async fn columns_give_names_places_and_types() {
    let server = Server::start();
    let rows = r#"{"data": {"items": [
        {"id": 9007199254740993, "user": {"name": "Ann"}, "price": "10.10", "at": "2026-01-05T10:00:00Z", "tags": ["a", "b"]},
        {"id": 2, "user": null, "price": 1, "at": null, "extra": true}]}}"#;
    server.send(200, "", rows);
    let settings = r#"rows = "/data/items"
token = "${pqflow_test_secret}"
[sources.items.columns]
id = "bigint"
name = { type = "text", from = "/user/name" }
price = "decimal(10, 2)"
at = "timestamp"
tag = { type = "text", from = "/tags/1" }"#;
    let p = project(&server, settings);
    succeeds(&p);
    let expected = "\
+----------------------+------------------+------+-------+-----+
| at                   | id               | name | price | tag |
+----------------------+------------------+------+-------+-----+
| 2026-01-05T10:00:00Z | 9007199254740993 | Ann  | 10.10 | b   |
|                      | 2                |      | 1.00  |     |
+----------------------+------------------+------+-------+-----+";
    assert_eq!(table(&p).await, expected);
    let requests = server.take();
    assert_eq!(requests.len(), 1, "without paging there is one request");
    assert_eq!(requests[0].line, "GET /items?limit=2");
    assert_eq!(requests[0].header("authorization"), "Bearer hunter2");
    assert_eq!(requests[0].header("accept"), "application/json");
    let agent = requests[0].header("user-agent");
    assert!(agent.starts_with("pqflow/"), "{agent}");
}

/// The last row decides the type of `a`, and `z` before `a` must not decide the order.
#[tokio::test]
async fn without_columns_the_types_come_from_all_rows() {
    let server = Server::start();
    let link = format!("Link: <{}/two>; rel=\"next\"\r\n", server.origin());
    server.send(200, &link, r#"[{"z": 1, "a": 1, "n": null}]"#);
    server.send(200, "", r#"[{"z": 2, "a": "x"}]"#);
    let p = project(&server, "paging = { type = \"link\" }");
    succeeds(&p);
    let expected = "\
+---+---+---+
| a | n | z |
+---+---+---+
| 1 |   | 1 |
| x |   | 2 |
+---+---+---+";
    assert_eq!(table(&p).await, expected);
    assert_eq!(lines(&server), ["GET /items?limit=2", "GET /two"]);
}

#[tokio::test]
async fn every_kind_of_paging_reads_to_the_end() {
    let get = ["GET /items?limit=2"];
    for (paging, answers, expected) in [
        (
            r#"{ type = "next_url", from = "/next" }"#,
            [
                r#"{"r": [{"id": 1}, {"id": 2}], "next": "/items?limit=2&x=1"}"#,
                r#"{"r": [{"id": 3}], "next": null}"#,
            ],
            vec![get[0], "GET /items?limit=2&x=1"],
        ),
        (
            r#"{ type = "cursor", from = "/next", parameter = "after" }"#,
            [
                r#"{"r": [{"id": 1}, {"id": 2}], "next": "a&b"}"#,
                r#"{"r": [{"id": 3}], "next": ""}"#,
            ],
            vec![get[0], "GET /items?limit=2&after=a%26b"],
        ),
        (
            r#"{ type = "last_row", from = "/id", parameter = "after", more = "/more" }"#,
            [
                r#"{"r": [{"id": 1}, {"id": 2}], "more": true}"#,
                r#"{"r": [{"id": 3}], "more": false}"#,
            ],
            vec![get[0], "GET /items?limit=2&after=2"],
        ),
        (
            r#"{ type = "offset", parameter = "skip", more = "/more" }"#,
            [
                r#"{"r": [{"id": 1}, {"id": 2}], "more": true}"#,
                r#"{"r": [{"id": 3}], "more": false}"#,
            ],
            vec!["GET /items?limit=2&skip=0", "GET /items?limit=2&skip=2"],
        ),
        (
            r#"{ type = "page", parameter = "limit", start = 5, more = "/more" }"#,
            [
                r#"{"r": [{"id": 1}, {"id": 2}], "more": true}"#,
                r#"{"r": [{"id": 3}], "more": false}"#,
            ],
            vec!["GET /items?limit=5", "GET /items?limit=6"],
        ),
    ] {
        let server = Server::start();
        for answer in answers {
            server.send(200, "", answer);
        }
        let p = project(&server, &format!("rows = \"/r\"\npaging = {paging}\n{ID}"));
        succeeds(&p);
        assert_eq!(ids(&p).await, ["1", "2", "3"], "{paging}");
        assert_eq!(lines(&server), expected, "{paging}");
    }
}

/// A page with fewer rows can come before others, as services cap a page.
#[tokio::test]
async fn without_more_only_an_empty_page_is_the_last() {
    let server = Server::start();
    for answer in [
        r#"[{"id": 1}, {"id": 2}]"#,
        r#"[{"id": 3}]"#,
        r#"[{"id": 4}, {"id": 5}]"#,
        "[]",
    ] {
        server.send(200, "", answer);
    }
    let paging = "paging = { type = \"offset\", parameter = \"skip\" }";
    let p = project(&server, &format!("{paging}\n{ID}"));
    succeeds(&p);
    assert_eq!(ids(&p).await, ["1", "2", "3", "4", "5"]);
    let last = lines(&server).pop().unwrap();
    assert_eq!(last, "GET /items?limit=2&skip=5");
}

#[tokio::test]
async fn a_post_sends_its_body_and_what_asks_for_the_next_page_in_it() {
    let server = Server::start();
    server.send(200, "", r#"{"r": [{"id": 1}], "next": 7}"#);
    server.send(200, "", r#"{"r": [{"id": 2}]}"#);
    let settings = r#"method = "post"
rows = "/r"
user = "ann"
password = "${pqflow_test_secret}"
body = { filter = { key = "${pqflow_test_secret}", ids = [1, 2] }, empty = "" }
paging = { type = "cursor", from = "/next", parameter = "after" }"#;
    let p = project(&server, &format!("{settings}\n{ID}"));
    succeeds(&p);
    assert_eq!(ids(&p).await, ["1", "2"]);
    let requests = server.take();
    let first = serde_json::json!(
        {"empty": "", "filter": {"key": "hunter2", "ids": [1, 2]}}
    );
    assert_eq!(requests[0].rows(), first);
    assert_eq!(requests[1].rows()["after"], 7);
    assert_eq!(requests[1].line, "POST /items?limit=2");
    assert_eq!(requests[0].header("content-type"), "application/json");
    assert_eq!(
        requests[0].header("authorization"),
        "Basic YW5uOmh1bnRlcjI="
    );
}

/// As GraphQL takes it: inside `variables`, next to the others.
#[tokio::test]
async fn the_parameter_can_be_a_place_inside_the_body() {
    for (paging, values) in [
        (r#"type = "cursor", from = "/next""#, ["null", "7"]),
        (
            r#"type = "last_row", from = "/id", more = "/more""#,
            ["null", "1"],
        ),
        (r#"type = "offset", more = "/more""#, ["0", "1"]),
        (r#"type = "page", more = "/more""#, ["1", "2"]),
    ] {
        let server = Server::start();
        server.send(200, "", r#"{"r": [{"id": 1}], "next": 7, "more": true}"#);
        server.send(200, "", r#"{"r": [{"id": 2}], "more": false}"#);
        let settings = format!(
            "method = \"post\"\nrows = \"/r\"\n\
             body = {{ query = \"q\", variables = {{ first = 1 }} }}\n\
             paging = {{ {paging}, parameter = \"/variables/page/after\" }}\n{ID}"
        );
        let p = project(&server, &settings);
        succeeds(&p);
        assert_eq!(ids(&p).await, ["1", "2"], "{paging}");
        for (request, value) in server.take().iter().zip(values) {
            let body = request.rows();
            assert_eq!(body["query"], "q", "{paging}");
            assert_eq!(body["variables"]["first"], 1, "{paging}");
            let sent = &body["variables"]["page"]["after"];
            assert_eq!(sent.to_string(), value, "{paging}");
            assert_eq!(request.line, "POST /items?limit=2", "{paging}");
        }
    }
}

/// A name with a slash in the query is a name.
#[tokio::test]
async fn a_parameter_of_the_query_is_never_a_place() {
    let server = Server::start();
    server.send(200, "", r#"[{"id": 1}]"#);
    server.send(200, "", "[]");
    let paging = r#"paging = { type = "page", parameter = "/p" }"#;
    succeeds(&project(&server, &format!("{paging}\n{ID}")));
    let last = lines(&server).pop().unwrap();
    assert_eq!(last, "GET /items?limit=2&%2Fp=2");
}

#[tokio::test]
async fn a_busy_server_is_asked_again() {
    let server = Server::start();
    server.answer(429, "Retry-After: 0\r\n");
    server.answer(502, "Retry-After: 0\r\n");
    server.send(200, "", r#"[{"id": 1}]"#);
    let p = project(&server, ID);
    succeeds(&p);
    assert_eq!(ids(&p).await, ["1"]);
    assert_eq!(server.take().len(), 3);
}

/// Each of these could end as a table with rows missing.
#[test]
fn what_could_lose_rows_is_an_error() {
    let cursor = r#"paging = { type = "cursor", from = "/next", parameter = "after" }"#;
    let offset = r#"paging = { type = "offset", parameter = "skip", more = "/more" }"#;
    let next_url = r#"paging = { type = "next_url", from = "/next" }"#;
    let one = r#"{"r": [{"id": 1, "k": "hunter2"}], "next": "hunter2"}"#;
    let two = r#"{"r": [{"id": 2}], "next": "hunter2"}"#;
    for (settings, answers, expected) in [
        (
            "",
            vec![r#"{"rows": "hunter2"}"#],
            "the answer has no rows at /r",
        ),
        (
            "",
            vec![r#"{"r": "hunter2"}"#],
            "/r is a text, not a list of rows",
        ),
        ("", vec!["<html>hunter2"], "the server's answer is not JSON"),
        (
            "",
            vec![r#"{"r": ["hunter2"]}"#],
            "a row is a text, not an object",
        ),
        (
            "",
            vec![r#"{"r": [{"id": "hunter2"}]}"#],
            "column \"id\" holds a text in a row, which doesn't fit its column's type, bigint",
        ),
        (
            cursor,
            vec![one, one],
            "page 2: the server sent the same page again",
        ),
        (
            cursor,
            vec![one, two],
            "page 2: the server sent the same page again",
        ),
        (
            cursor,
            vec![r#"{"r": [{"id": 1}], "next": {"a": "hunter2"}}"#],
            "at /next, is an object, not a text or a number",
        ),
        (offset, vec![one], "the answer has nothing at /more"),
        (
            offset,
            vec![r#"{"r": [{"id": 1}], "more": "hunter2"}"#],
            "/more, which says whether there are more rows, is a text, not true or false",
        ),
        (
            offset,
            vec![r#"{"r": [], "more": true}"#],
            "the server says that there are more rows, but sent none",
        ),
        (
            next_url,
            vec![r#"{"r": [{"id": 1}], "next": "https://example.com/hunter2"}"#],
            "the next address is on another server",
        ),
        (
            "max_pages = 1\npaging = { type = \"page\", parameter = \"p\" }",
            vec![one],
            "there are more rows after 1 pages; set max_pages",
        ),
    ] {
        let server = Server::start();
        for answer in &answers {
            server.send(200, "", answer);
        }
        let p = project(&server, &format!("rows = \"/r\"\n{settings}\n{ID}"));
        let error = fails(&p);
        assert!(error.contains(expected), "{settings} {answers:?}: {error}");
        assert!(!p.path().join("target/m.parquet").exists());
    }
}

#[test]
fn a_refused_login_or_a_redirect_is_an_error_without_the_url() {
    for (status, headers, expected) in [
        (
            401,
            "",
            "HTTP 401 Unauthorized; check token, user and password, headers or oauth",
        ),
        (
            302,
            "Location: /hunter2\r\n",
            "a redirect, which pqflow doesn't follow",
        ),
    ] {
        let server = Server::start();
        server.answer(status, headers);
        let error = fails(&project(&server, ID));
        assert!(error.contains(expected), "{error}");
        assert!(!error.contains("limit=2"), "{error}");
        assert_eq!(server.take().len(), 1);
    }
}

#[tokio::test]
async fn no_rows_need_columns() {
    let server = Server::start();
    server.send(200, "", "[]");
    let error = fails(&project(&server, ""));
    assert!(
        error.contains("the server sent no rows, so the columns can't be told"),
        "{error}"
    );
    server.send(200, "", "[]");
    let p = project(&server, ID);
    succeeds(&p);
    assert!(ids(&p).await.is_empty());
}

#[test]
fn rows_that_share_no_type_ask_for_columns() {
    let server = Server::start();
    server.send(200, "", r#"[{"a": {"b": 1}}, {"a": "hunter2"}]"#);
    let error = fails(&project(&server, ""));
    assert!(
        error.contains("set columns to say what each one is"),
        "{error}"
    );
}

#[test]
fn it_is_fetched_once_in_a_run_and_never_for_unit_tests() {
    let server = Server::start();
    server.send(200, "", r#"[{"id": 1}, {"id": 2}]"#);
    let unit_test =
        "[unit_tests.kept]\nmodel = \"m\"\ngiven.items = [{ id = 7 }]\nexpect = [{ id = 7 }]";
    let p = project(&server, &format!("{ID}\n{unit_test}"));
    p.write("models/n.sql", "SELECT id FROM items WHERE id > 1");
    let tested = cli(&p, &["test", "--unit"]);
    assert!(tested.status.success(), "{}", text(&tested));
    assert_eq!(server.take().len(), 0);
    succeeds(&p);
    assert_eq!(server.take().len(), 1);
}
