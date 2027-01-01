//! `oauth` of `publish = { type = "http" }`. One server gives out the tokens and takes the rows.

use crate::common::TempProject;
use crate::http_server::Server;
use crate::publish_http::{fails, project, succeeds, ALL};

fn oauth_project(server: &Server, settings: &str) -> TempProject {
    let origin = server.origin();
    let oauth = format!(
        "oauth = {{ token_url = \"{origin}/token\", client_id = \"me\", \
         client_secret = \"${{pqflow_test_secret}}\" }}"
    );
    project(
        &format!("url = \"{origin}/rows\", {oauth}, {settings}"),
        ALL,
    )
}

fn token(server: &Server, token: &str) {
    server.send(200, "", &format!(r#"{{"access_token": "{token}"}}"#));
}

/// The first line and the login of each request.
fn asked(server: &Server) -> Vec<(String, String)> {
    let requests = server.take().into_iter();
    let login = |r: &crate::http_server::Request| r.header("authorization").to_string();
    requests.map(|r| (r.line.clone(), login(&r))).collect()
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    let expected = expected.iter();
    expected
        .map(|(line, login)| (line.to_string(), login.to_string()))
        .collect()
}

#[test]
fn one_token_is_for_every_batch() {
    let server = Server::start();
    token(&server, "t1");
    let p = oauth_project(&server, "method = \"post\", batch_rows = 1");
    let shown = succeeds(&p, &["run"]);
    assert!(
        !shown.contains("hunter2") && !shown.contains("t1"),
        "{shown}"
    );
    let rows = ("POST /rows", "Bearer t1");
    assert_eq!(asked(&server), pairs(&[("POST /token", ""), rows, rows]));
}

/// A file that was refused has to be sent whole again, with the same key.
#[test]
fn a_token_that_ran_out_is_replaced_and_the_request_sent_again() {
    let server = Server::start();
    token(&server, "t1");
    server.answer(401, "");
    token(&server, "t2");
    let p = oauth_project(&server, "format = \"csv\"");
    succeeds(&p, &["run"]);
    let requests = server.take();
    let logins: Vec<_> = requests.iter().map(|r| r.header("authorization")).collect();
    assert_eq!(logins, ["", "Bearer t1", "", "Bearer t2"]);
    assert_eq!(requests[1].body, requests[3].body);
    assert!(!requests[3].body.is_empty());
    assert_eq!(requests[1].key(), requests[3].key());
}

#[test]
fn a_login_that_is_refused_fails_the_publish_without_its_secret() {
    let server = Server::start();
    server.send(400, "", r#"{"error": "invalid_client"}"#);
    let p = oauth_project(&server, "method = \"post\"");
    let error = fails(&p, &["run"]);
    assert!(
        error.contains("getting a token from the token_url of oauth"),
        "{error}"
    );
    assert!(!error.contains("hunter2"), "{error}");
    assert_eq!(server.take().len(), 1, "no rows are sent without a login");

    token(&server, "t1");
    server.answer(401, "");
    token(&server, "t2");
    server.answer(401, "");
    let error = fails(&p, &["run"]);
    assert!(
        error.contains("HTTP 401 Unauthorized; check oauth"),
        "{error}"
    );
}

#[test]
fn another_login_beside_it_is_refused() {
    let server = Server::start();
    for other in ["token = \"x\"", "headers = { authorization = \"x\" }"] {
        let settings = format!("method = \"post\", {other}");
        let error = fails(&oauth_project(&server, &settings), &["run"]);
        assert!(
            error.contains("oauth gets the token itself; remove token"),
            "{error}"
        );
    }
    assert_eq!(server.take().len(), 0);
}

#[test]
fn a_secret_that_is_written_down_is_warned_about_and_never_shown() {
    let server = Server::start();
    token(&server, "t1");
    let p = oauth_project(&server, "method = \"post\"");
    let config = p.path().join("pqflow.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    p.write(
        "pqflow.toml",
        &text.replace("${pqflow_test_secret}", "hunter2"),
    );
    let shown = succeeds(&p, &["run"]);
    assert!(
        shown.contains("the client_secret of oauth is written in pqflow.toml"),
        "{shown}"
    );
    assert!(!shown.contains("hunter2"), "{shown}");
    // A mistake in the line of a secret must not show the line.
    for line in [
        "client_secret = \"hunter2",
        "password = \"hunter2",
        "Password = hunter2;",
    ] {
        p.write(
            "pqflow.toml",
            &format!("output_dir = \"out\"\n[sources.a.oauth]\n{line}\n"),
        );
        let error = fails(&p, &["run"]);
        assert!(error.contains("line 3 is not valid TOML"), "{error}");
        assert!(!error.contains("hunter2"), "{error}");
    }
}

#[test]
fn an_answer_that_repeats_the_token_is_shown_without_it() {
    let server = Server::start();
    token(&server, "tok-123");
    server.send(207, "", "refused tok-123 of hunter2");
    let error = fails(&oauth_project(&server, "method = \"post\""), &["run"]);
    assert!(error.contains("refused *** of ***"), "{error}");
}
