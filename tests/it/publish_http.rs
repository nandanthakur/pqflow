//! `publish = { type = "http" }`: sending a model's output to a web server, which is in the test.

use crate::common::{ClosedPort, TempProject};
use crate::http_server::{Request, Server};
use serde_json::json;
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
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

pub fn succeeds(p: &TempProject, args: &[&str]) -> String {
    let o = cli(p, args);
    assert!(o.status.success(), "{args:?}: {}", text(&o));
    text(&o)
}

pub fn fails(p: &TempProject, args: &[&str]) -> String {
    let o = cli(p, args);
    assert!(!o.status.success(), "{args:?}: {}", text(&o));
    text(&o)
}

/// A project with a CSV source `t` and the model `m`, published with these settings.
pub fn project(settings: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("data/t.csv", "id,n\n1,10\n2,20\n");
    config(
        &p,
        "",
        &format!("[models.m]\npublish = {{ type = \"http\", {settings} }}\n"),
    );
    p.write("models/m.sql", sql);
    p
}

pub fn config(p: &TempProject, sources: &str, models: &str) {
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n{sources}\n{models}"),
    );
}

pub const ALL: &str = "SELECT id, n FROM t ORDER BY id";

/// Rows numbered from 1.
fn numbered(rows: u32) -> String {
    format!("SELECT value AS id FROM generate_series(1, {rows}) ORDER BY value")
}

pub fn ids(requests: &[Request]) -> Vec<Vec<u64>> {
    let ids = |r: &Request| {
        let rows = r.rows();
        let rows = rows.as_array().unwrap().iter();
        rows.map(|row| row["id"].as_u64().unwrap()).collect()
    };
    requests.iter().map(ids).collect()
}

/// The ids of all requests together. An append has no order.
pub fn sorted_ids(requests: &[Request]) -> Vec<u64> {
    let mut all = ids(requests).concat();
    all.sort_unstable();
    all
}

#[test]
fn puts_one_file_and_only_when_the_output_changes() {
    let server = Server::start();
    let settings = format!(
        "url = \"{}/daily/m.csv?part=1\", token = \"${{pqflow_test_secret}}\", \
         headers = {{ X-Api-Key = \"key ${{pqflow_test_secret}}\" }}",
        server.origin()
    );
    let p = project(&settings, ALL);
    let out = succeeds(&p, &["run"]);
    assert!(
        out.contains(&format!("published 2 rows to {}  ", server.origin())),
        "{out}"
    );
    let requests = server.take();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.line, "PUT /daily/m.csv?part=1");
    assert_eq!(request.body, b"id,n\n1,10\n2,20\n");
    assert_eq!(request.header("content-type"), "text/csv");
    assert_eq!(request.header("authorization"), "Bearer hunter2");
    assert_eq!(request.header("x-api-key"), "key hunter2");
    assert!(!request.key().is_empty());

    succeeds(&p, &["run"]);
    assert_eq!(server.take().len(), 0);
    p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n");
    succeeds(&p, &["run"]);
    assert_eq!(server.take()[0].body, b"id,n\n1,10\n2,20\n3,30\n");
}

#[test]
fn puts_every_format_with_its_content_type() {
    let server = Server::start();
    for (at, settings, content_type, start) in [
        (
            "m.parquet",
            "",
            "application/vnd.apache.parquet",
            &b"PAR1"[..],
        ),
        ("m.json", "", "application/x-ndjson", b"{\"id\":1"),
        (
            "m.arrow",
            "",
            "application/vnd.apache.arrow.file",
            b"ARROW1",
        ),
        ("m.csv.gz", "", "application/gzip", b"\x1f\x8b"),
        (
            "upload",
            ", format = \"csv\", delimiter = \";\", has_header = false",
            "text/csv",
            b"1;10\n",
        ),
        (
            "m.csv",
            ", headers = { content-type = \"text/plain\" }",
            "text/plain",
            b"id,n",
        ),
    ] {
        let url = format!("url = \"{}/{at}\"{settings}", server.origin());
        succeeds(&project(&url, ALL), &["run"]);
        let requests = server.take();
        assert_eq!(requests[0].header("content-type"), content_type, "{at}");
        assert!(requests[0].body.starts_with(start), "{at}");
    }
}

#[test]
fn posts_batches_of_json_rows() {
    let server = Server::start();
    let settings = format!(
        "url = \"{}/hook\", method = \"post\", batch_rows = 2",
        server.origin()
    );
    let sql = "SELECT value AS id, CASE WHEN value = 1 THEN 'a' END AS label, \
               DATE '2026-01-02' AS day, make_array(value) AS list \
               FROM generate_series(1, 5) ORDER BY value";
    let p = project(&settings, sql);
    let out = succeeds(&p, &["run"]);
    assert!(out.contains("published 5 rows to "), "{out}");
    let requests = server.take();
    assert_eq!(ids(&requests), [vec![1, 2], vec![3, 4], vec![5]]);
    assert_eq!(requests[0].line, "POST /hook");
    assert_eq!(requests[0].header("content-type"), "application/json");
    assert_eq!(
        requests[0].rows(),
        json!([
            {"id": 1, "label": "a", "day": "2026-01-02", "list": [1]},
            {"id": 2, "label": null, "day": "2026-01-02", "list": [2]},
        ])
    );
    let keys: Vec<&str> = requests.iter().map(Request::key).collect();
    assert!(keys[0] != keys[1] && keys[1] != keys[2] && keys[0] != keys[2]);
}

/// The batches that DataFusion reads have other sizes than those that are sent.
#[test]
fn posts_every_row_once_and_in_order() {
    let server = Server::start();
    let settings = format!(
        "url = \"{}\", method = \"post\", batch_rows = 30000",
        server.origin()
    );
    succeeds(&project(&settings, &numbered(100_000)), &["run"]);
    let batches = ids(&server.take());
    let sizes: Vec<usize> = batches.iter().map(Vec::len).collect();
    assert_eq!(sizes, [30_000, 30_000, 30_000, 10_000]);
    assert!(batches.into_iter().flatten().eq(1..=100_000));
}

#[test]
fn without_rows_put_sends_an_empty_file_and_post_nothing() {
    let server = Server::start();
    let sql = "SELECT id, n FROM t WHERE id > 5";
    let url = format!("url = \"{}/m.csv\"", server.origin());
    succeeds(&project(&url, sql), &["run"]);
    assert_eq!(server.take()[0].body, b"id,n\n");
    let out = succeeds(
        &project(&format!("{url}, method = \"post\""), sql),
        &["run"],
    );
    assert!(out.contains("published 0 rows"), "{out}");
    assert_eq!(server.take().len(), 0);
}

#[test]
fn a_busy_server_gets_the_same_request_again() {
    let server = Server::start();
    for method in ["put", "post"] {
        server.answer(429, "Retry-After: 0\r\n");
        server.answer(503, "Retry-After: 0\r\n");
        let url = format!("url = \"{}/m.csv\", method = \"{method}\"", server.origin());
        succeeds(&project(&url, ALL), &["run"]);
        let requests = server.take();
        assert_eq!(requests.len(), 3, "{method}");
        for request in &requests {
            assert_eq!(request.body, requests[0].body, "{method}");
            assert_eq!(request.key(), requests[0].key(), "{method}");
        }
    }
}

#[test]
fn a_server_that_stays_busy_fails_the_publish() {
    let server = Server::start();
    let p = project(&format!("url = \"{}/m.csv\"", server.origin()), ALL);
    for _ in 0..4 {
        server.answer(503, "Retry-After: 0\r\n");
    }
    let out = fails(&p, &["run"]);
    assert!(
        out.contains("HTTP 503") && out.contains("after 3 more tries"),
        "{out}"
    );
    assert_eq!(server.take().len(), 4);

    server.answer(429, "Retry-After: 3600\r\n");
    let out = fails(&p, &["run"]);
    assert!(out.contains("asks to wait 3600 seconds"), "{out}");
    assert_eq!(server.take().len(), 1);
    succeeds(&p, &["run"]);
    assert_eq!(server.take().len(), 1);
}

#[test]
fn any_other_answer_is_an_error_at_once() {
    let server = Server::start();
    for (status, wants) in [
        (400, "HTTP 400"),
        (401, "check token, headers or oauth"),
        (404, "HTTP 404"),
        (500, "HTTP 500"),
        (304, "HTTP 304"),
    ] {
        server.answer(status, "");
        let url = format!("url = \"{}/m.csv\"", server.origin());
        let out = fails(&project(&url, ALL), &["run"]);
        assert!(out.contains(wants), "{status}: {out}");
        assert_eq!(server.take().len(), 1, "{status}");
    }
}

#[test]
fn a_redirect_is_not_followed() {
    let (server, other) = (Server::start(), Server::start());
    for (status, method) in [(302, "post"), (307, "put"), (308, "post")] {
        let location = format!("Location: {}/hunter2\r\n", other.origin());
        server.answer(status, &location);
        let settings = format!(
            "url = \"{}/m.csv\", method = \"{method}\", token = \"${{pqflow_test_secret}}\"",
            server.origin()
        );
        let out = fails(&project(&settings, ALL), &["run"]);
        assert!(
            out.contains("a redirect") && !out.contains("hunter2"),
            "{out}"
        );
    }
    assert_eq!(server.take().len(), 3);
    assert_eq!(other.take().len(), 0);
}

#[test]
fn after_a_failure_between_batches_all_of_them_come_again_with_their_keys() {
    let server = Server::start();
    let settings = format!(
        "url = \"{}\", method = \"post\", batch_rows = 2",
        server.origin()
    );
    let p = project(&settings, &numbered(5));
    server.answer(201, "");
    server.answer(500, "");
    let out = fails(&p, &["run"]);
    assert!(
        out.contains("the server already has 2 of the rows"),
        "{out}"
    );
    let first = server.take();
    assert_eq!(ids(&first), [vec![1, 2], vec![3, 4]]);

    succeeds(&p, &["run"]);
    let second = server.take();
    assert_eq!(ids(&second), [vec![1, 2], vec![3, 4], vec![5]]);
    assert_eq!(first[0].key(), second[0].key());
    assert_eq!(first[1].key(), second[1].key());
}

/// The server must not take the last one for a repeat of the first.
#[test]
fn the_same_rows_of_a_later_output_have_another_key() {
    let server = Server::start();
    for (method, header) in [
        ("put", ""),
        ("post", ""),
        ("post", "-- pqflow: materialized=view\n"),
    ] {
        let url = format!("url = \"{}/m.csv\", method = \"{method}\"", server.origin());
        let p = project(&url, "SELECT 1");
        for id in [1, 2, 1] {
            p.write("models/m.sql", &format!("{header}SELECT {id} AS id"));
            succeeds(&p, &["run"]);
        }
        let requests = server.take();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].body, requests[2].body);
        assert_ne!(requests[0].key(), requests[2].key(), "{method} {header}");
    }
}

/// After a failure the changed rows are not known, so all are sent; a server that kept the key of
/// the changed ones must not drop them.
#[test]
fn posts_only_the_changed_rows_of_a_merge() {
    let server = Server::start();
    let settings = format!("url = \"{}\", method = \"post\"", server.origin());
    let p = project(&settings, "SELECT 1");
    p.write(
        "models/m.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         -- pqflow: unique_key=id\nSELECT id, n AS ts FROM t",
    );
    succeeds(&p, &["run"]);
    assert_eq!(ids(&server.take())[0].len(), 2);

    p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n");
    server.answer(500, "");
    let out = fails(&p, &["run"]);
    assert!(out.contains("HTTP 500"), "{out}");
    let changed = server.take();
    assert!(ids(&changed)[0].contains(&3) && !ids(&changed)[0].contains(&1));

    succeeds(&p, &["run"]);
    let all = server.take();
    let mut sent = ids(&all).remove(0);
    sent.sort();
    assert_eq!(sent, [1, 2, 3]);
    assert_ne!(changed[0].key(), all[0].key());

    p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n4,40\n");
    let out = succeeds(&p, &["run"]);
    assert!(out.contains("updated 2 rows in"), "{out}");
    assert!(!ids(&server.take())[0].contains(&1));
}

/// The model `m`, which appends the rows of `t` with a larger `n`.
fn appending(settings: &str) -> TempProject {
    let sql = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\nSELECT id, n FROM t";
    project(settings, sql)
}

#[test]
fn posts_only_the_new_rows_of_a_model_that_appends() {
    let server = Server::start();
    let settings = format!("url = \"{}\", method = \"post\"", server.origin());
    let only_new = format!("{settings}, only_new = true");
    for (settings, sent) in [(settings, vec![1, 2, 3]), (only_new, vec![3])] {
        let p = appending(&settings);
        succeeds(&p, &["run"]);
        assert_eq!(sorted_ids(&server.take()), [1, 2], "{settings}");

        p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n");
        succeeds(&p, &["run"]);
        assert_eq!(sorted_ids(&server.take()), sent, "{settings}");

        succeeds(&p, &["run"]);
        assert_eq!(server.take().len(), 0, "{settings}");
    }
}

/// The server may lack rows of an earlier output, or have some that are gone.
#[test]
fn posts_all_rows_when_the_server_may_not_have_the_earlier_ones() {
    let server = Server::start();
    let settings = format!(
        "url = \"{}\", method = \"post\", only_new = true",
        server.origin()
    );
    let p = appending(&settings);
    succeeds(&p, &["run"]);
    server.take();

    p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n");
    server.answer(500, "");
    fails(&p, &["run"]);
    let failed = server.take();
    assert_eq!(sorted_ids(&failed), [3]);
    succeeds(&p, &["run"]);
    let again = server.take();
    assert_eq!(sorted_ids(&again), [1, 2, 3]);
    assert_ne!(failed[0].key(), again[0].key());

    p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n4,40\n");
    succeeds(&p, &["run", "--full-refresh"]);
    assert_eq!(sorted_ids(&server.take()), [1, 2, 3, 4]);
}

/// The server has the rows already, whichever way they were sent.
#[test]
fn turning_only_new_on_publishes_nothing_again() {
    let server = Server::start();
    let settings = format!("url = \"{}\", method = \"post\"", server.origin());
    let p = appending(&settings);
    succeeds(&p, &["run"]);
    server.take();
    config(
        &p,
        "",
        &format!("[models.m]\npublish = {{ type = \"http\", {settings}, only_new = true }}\n"),
    );
    succeeds(&p, &["run"]);
    assert_eq!(server.take().len(), 0);
}

#[test]
fn only_new_needs_a_model_that_only_appends() {
    let settings = "url = \"https://h/hunter2\", method = \"post\", only_new = true";
    let incremental = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
    for header in [
        String::new(),
        "-- pqflow: materialized=view\n".to_string(),
        format!("{incremental}-- pqflow: unique_key=id\n"),
        format!("{incremental}-- pqflow: partition_by=ts\n-- pqflow: lookback=2 days\n"),
    ] {
        let sql = format!("{header}SELECT id, DATE '2026-01-02' AS ts FROM t");
        let out = fails(&project(settings, &sql), &["compile"]);
        assert!(
            out.contains("model 'm'") && out.contains("only_new needs an incremental model"),
            "{header}: {out}"
        );
        assert!(!out.contains("hunter2"), "{out}");
    }
}

/// A view's SQL runs when it is published, so it can fail in the middle.
#[test]
fn rows_that_fail_part_way_put_nothing() {
    let server = Server::start();
    let sql = "-- pqflow: materialized=view\nSELECT id, 100 / (id - 200000) AS n \
               FROM (SELECT value AS id FROM generate_series(1, 300000))";
    let url = format!("url = \"{}/m.csv\"", server.origin());
    let out = fails(&project(&url, sql), &["run"]);
    assert!(out.to_lowercase().contains("divide by zero"), "{out}");
    assert_eq!(server.take().len(), 0);
}

#[test]
fn nothing_that_can_be_a_secret_is_shown() {
    let server = Server::start();
    let closed = ClosedPort::new();
    let nobody = format!("http://{}", closed.address());
    for (origin, method) in [
        (server.origin(), "put"),
        (server.origin(), "post"),
        (nobody.clone(), "put"),
        (nobody, "post"),
    ] {
        let settings = format!(
            "url = \"{origin}/${{pqflow_test_secret}}/m.csv?key=${{pqflow_test_secret}}\", \
             method = \"{method}\", token = \"${{pqflow_test_secret}}\", \
             headers = {{ X-Api-Key = \"${{pqflow_test_secret}}\" }}{}",
            match method {
                "post" => format!(", delete_url = \"{origin}/gone/${{pqflow_test_secret}}\""),
                _ => String::new(),
            }
        );
        let p = project(
            &settings,
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n\
             -- pqflow: unique_key=id\nSELECT id, n FROM t",
        );
        server.answer(403, "");
        let mut shown = fails(&p, &["run"]);
        assert!(shown.contains(&origin), "{shown}");
        let results = p.path().join("results.json");
        for args in [
            &["run", "--results", results.to_str().unwrap()][..],
            &["run", "--explain", "--full"],
            &["dag"],
            &["catalog"],
            &["compile"],
        ] {
            shown.push_str(&text(&cli(&p, args)));
        }
        let state = pqflow::internals::state::STATE_FILE;
        shown.push_str(&std::fs::read_to_string(p.path().join("out").join(state)).unwrap());
        shown.push_str(&std::fs::read_to_string(&results).unwrap());
        assert!(!shown.contains("hunter2"), "{shown}");
        server.answers.lock().unwrap().clear();
    }
}

#[test]
fn bad_settings_are_load_errors_that_name_the_model_and_no_value() {
    for (settings, wants) in [
        ("method = \"put\"", "needs a url"),
        ("url = \"ftp://h/hunter2.csv\"", "must start with https://"),
        ("url = \"http://example.com/hunter2.csv\"", "plain http://"),
        ("url = \"https://me:hunter2@h/m.csv\"", "credentials"),
        ("url = \"https://h/m.csv#hunter2\"", "has a #"),
        ("url = \"https://h/hunter2\"", "does not say its format"),
        ("url = \"https://h/m.xlsx?hunter2\"", "can't be written"),
        (
            "url = \"https://h/m.csv\", method = \"hunter2\"",
            "method must be",
        ),
        (
            "url = \"https://h/m.csv\", batch_rows = 5",
            "batch_rows only applies",
        ),
        (
            "url = \"https://h/m.csv\", only_new = true",
            "only_new only applies",
        ),
        (
            "url = \"https://h/m\", method = \"post\", only_new = \"hunter2\"",
            "only_new must be true or false",
        ),
        (
            "url = \"https://h/m.csv\", delete_url = \"https://h/hunter2\"",
            "delete_url only applies",
        ),
        (
            "url = \"https://h/m\", method = \"post\", delete_url = \"https://h/m\"",
            "delete_url must be another address than url",
        ),
        (
            "url = \"https://h/m\", method = \"post\", delete_url = \"https://hunter2/m\"",
            "delete_url must have the scheme, host and port of url",
        ),
        (
            "url = \"https://h/m\", method = \"post\", delete_url = \"ftp://h/hunter2\"",
            "delete_url must start with https://",
        ),
        (
            "url = \"https://h/m\", method = \"post\", format = \"csv\"",
            "format only applies",
        ),
        (
            "url = \"https://h/m\", method = \"post\", batch_rows = 0",
            "above zero",
        ),
        (
            "url = \"https://h/m\", method = \"post\", batch_rows = -1",
            "above zero",
        ),
        (
            "url = \"https://h/m.csv\", headers = \"hunter2\"",
            "headers must be a table",
        ),
        (
            "url = \"https://h/m.csv\", headers = { a = 5 }",
            "header \"a\" must be a string",
        ),
        (
            "url = \"https://h/m.csv\", headers = { \"a b\" = \"hunter2\" }",
            "can't be the name of a header",
        ),
        (
            "url = \"https://h/m.csv\", headers = { a = \"hunter2\\n\" }",
            "header \"a\" has a character",
        ),
        (
            "url = \"https://h/m.csv\", headers = { a = \"x\", A = \"hunter2\" }",
            "there twice",
        ),
        (
            "url = \"https://h/m.csv\", headers = { Content-Length = \"1\" }",
            "set by pqflow",
        ),
        (
            "url = \"https://h/m.csv\", token = \"${pqflow_test_secret}\\n\"",
            "token has a character",
        ),
        (
            "url = \"https://h/m.csv\", token = \"${pqflow_test_secret}\", \
             headers = { authorization = \"Basic hunter2\" }",
            "is what token sets",
        ),
        (
            "url = \"https://h/m.csv\", headers = { X-Key = \"${pqflow_no_such_key}\" }",
            "publish headers.X-Key uses ${pqflow_no_such_key}, which is not set",
        ),
        (
            "url = \"https://h/hunter2/${\"",
            "publish url has a ${ that is not",
        ),
        ("url = \"https://h/m.csv\", path = \"x\"", "does not apply"),
    ] {
        let e = fails(&project(settings, ALL), &["dag"]);
        assert!(
            e.contains("model 'm'") && e.contains(wants),
            "{settings}: {e}"
        );
        assert!(!e.contains("hunter2"), "{settings}: {e}");
    }
}

#[test]
fn a_token_in_the_config_file_is_warned_about_and_never_shown() {
    let server = Server::start();
    let p = project(
        &format!("url = \"{}/m.csv\", token = \"hunter2\"", server.origin()),
        ALL,
    );
    let out = succeeds(&p, &["run"]);
    assert!(
        out.contains("model 'm': the publish token is written in pqflow.toml"),
        "{out}"
    );
    assert!(!out.contains("hunter2"), "{out}");
    config(&p, "", "[models.m.publish]\ntoken = \"hunter2\n");
    let out = fails(&p, &["dag"]);
    assert!(
        out.contains("not valid TOML") && !out.contains("hunter2"),
        "{out}"
    );
}

#[test]
fn an_address_belongs_to_one_model_and_no_source() {
    let p = project("url = \"https://h/m.csv\"", ALL);
    let publish = |model: &str, settings: &str| {
        format!("[models.{model}]\npublish = {{ type = \"http\", url = {settings} }}\n")
    };
    config(
        &p,
        "web = \"https://h/data/m.csv\"",
        &publish("m", "\"https://H/data/m.csv\""),
    );
    let e = fails(&p, &["dag"]);
    assert!(
        e.contains("publishes to https://h, which overlaps source 'web'"),
        "{e}"
    );

    p.write("models/n.sql", ALL);
    for (one, other) in [
        (
            "\"https://h/x.csv\"",
            "\"https://h/x.csv\", delimiter = \";\"",
        ),
        (
            "\"https://h/x\", method = \"post\"",
            "\"https://h/x\", method = \"post\", batch_rows = 5",
        ),
    ] {
        let models = publish("m", one) + &publish("n", other);
        config(&p, "", &models);
        let e = fails(&p, &["dag"]);
        assert!(
            e.contains("models 'm' and 'n' both publish to https://h") && !e.contains("/x"),
            "{e}"
        );
    }
}
