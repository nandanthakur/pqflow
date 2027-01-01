//! `publish = { type = "http" }` to a server that takes some rows and refuses others, which it
//! says in an answer that is a success by its number.

use crate::http_server::Server;
use crate::publish_http::{fails, project, succeeds, ALL};

const REFUSED: &str = r#"{"errors": [{"index": 1, "message": "invalid email"}]}"#;

fn posting(server: &Server, more: &str) -> String {
    format!(
        "url = \"{}/contacts\", method = \"post\"{more}",
        server.origin()
    )
}

#[test]
fn a_207_fails_with_the_start_of_the_answer() {
    let server = Server::start();
    let put = format!("url = \"{}/m.csv\"", server.origin());
    for settings in [posting(&server, ""), put] {
        let p = project(&settings, ALL);
        server.send(207, "", REFUSED);
        let out = fails(&p, &["run"]);
        for part in ["model 'm'", "HTTP 207", "invalid email"] {
            assert!(out.contains(part), "{part}: {out}");
        }
        assert_eq!(server.take().len(), 1, "no second try");
        // It isn't recorded as published.
        succeeds(&p, &["run"]);
        assert_eq!(server.take().len(), 1);
    }
}

#[test]
fn errors_tells_whether_rows_were_refused() {
    let server = Server::start();
    for status in [200, 207] {
        for answer in [
            REFUSED,
            r#"{"errors": true, "items": ["invalid email"]}"#,
            r#"{"errors": "invalid email"}"#,
        ] {
            server.send(status, "", answer);
            let p = project(&posting(&server, ", errors = \"/errors\""), ALL);
            let out = fails(&p, &["run"]);
            assert!(out.contains("/errors"), "{status} {answer}: {out}");
        }
        for answer in ["[]", "null", "false", "0", "\"\"", "{}"] {
            server.send(status, "", &format!("{{\"errors\": {answer}}}"));
            let p = project(&posting(&server, ", errors = \"/errors\""), ALL);
            succeeds(&p, &["run"]);
        }
    }
    server.send(200, "", r#"{"result": {"failed": ["invalid email"]}}"#);
    let p = project(&posting(&server, ", errors = \"/result/failed\""), ALL);
    let out = fails(&p, &["run"]);
    assert!(out.contains("invalid email"), "{out}");
}

#[test]
fn an_answer_without_the_place_is_a_success_if_it_can_be_read() {
    let server = Server::start();
    let settings = posting(&server, ", errors = \"/errors\"");
    for (status, answer) in [
        (200, "{\"ok\": true}"),
        (207, "{\"ok\": true}"),
        (204, ""),
        (202, ""),
    ] {
        server.send(status, "", answer);
        succeeds(&project(&settings, ALL), &["run"]);
    }
    for (status, answer, wants) in [
        (207, "", "HTTP 207"),
        (207, "<html>", "HTTP 207"),
        (200, "<html>", "is not JSON"),
    ] {
        server.send(status, "", answer);
        let out = fails(&project(&settings, ALL), &["run"]);
        assert!(out.contains(wants), "{status} {answer}: {out}");
    }
}

#[test]
fn an_answer_is_shown_short_on_one_line_and_without_secrets() {
    let server = Server::start();
    let settings = format!(
        "url = \"{}/${{pqflow_test_secret}}/c?key=${{pqflow_test_secret}}\", method = \"post\", \
         token = \"${{pqflow_test_secret}}\", \
         headers = {{ X-Api-Key = \"key ${{pqflow_test_secret}}\" }}",
        server.origin()
    );
    let long = format!("bad\n\u{1b}[31m hunter2 {}END", "é".repeat(5000));
    server.send(207, "", &long);
    let out = fails(&project(&settings, ALL), &["run"]);
    assert!(out.contains("bad"), "{out}");
    for hidden in ["hunter2", "END", "\u{1b}[31m h"] {
        assert!(!out.contains(hidden), "{hidden:?}: {out}");
    }
}

#[test]
fn errors_must_be_a_pointer() {
    for (value, wants) in [("\"errors\"", "JSON pointer"), ("5", "errors must be")] {
        let settings = format!("url = \"https://h/m\", method = \"post\", errors = {value}");
        let out = fails(&project(&settings, ALL), &["dag"]);
        assert!(out.contains("model 'm'") && out.contains(wants), "{out}");
    }
}

#[test]
fn a_change_of_errors_publishes_nothing_again() {
    let server = Server::start();
    let p = project(&posting(&server, ""), ALL);
    succeeds(&p, &["run"]);
    assert_eq!(server.take().len(), 1);
    let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    let config = config.replace("\"post\"", "\"post\", errors = \"/errors\"");
    p.write("pqflow.toml", &config);
    succeeds(&p, &["run"]);
    assert_eq!(server.take().len(), 0);
}
