//! `oauth` of a `http_api` source. One server in the test gives out the tokens and has the rows.

use crate::common::TempProject;
use crate::http_api::{cli, lines, project, succeeds, text};
use crate::http_server::{Request, Server};

const ROWS: &str = r#"[{"id": 1}]"#;

fn oauth_project(server: &Server, oauth: &str, more: &str) -> TempProject {
    let origin = server.origin();
    let settings = format!(
        "columns = {{ id = \"bigint\" }}\n{more}\n[sources.items.oauth]\n\
         token_url = \"{origin}/token\"\nclient_id = \"me\"\n{oauth}"
    );
    project(server, &settings)
}

fn token(server: &Server, token: &str, more: &str) {
    let body = format!(r#"{{"access_token": "{token}", "token_type": "bearer"{more}}}"#);
    server.send(200, "", &body);
}

fn form(request: &Request) -> &str {
    std::str::from_utf8(&request.body).unwrap()
}

fn fails(p: &TempProject) -> String {
    let failed = cli(p, &["run"]);
    let error = text(&failed);
    assert!(!failed.status.success(), "{error}");
    assert!(!error.contains("hunter2"), "{error}");
    error
}

const SECRET: &str = "client_secret = \"${pqflow_test_secret}\"";

#[test]
fn the_login_of_the_client_gets_a_token_that_every_page_is_asked_with() {
    let server = Server::start();
    let more = "paging = { type = \"page\", parameter = \"p\" }";
    let oauth = format!("{SECRET}\nscope = \"read:a read:b\"\nparams = {{ audience = \"x&y\" }}");
    let p = oauth_project(&server, &oauth, more);
    token(&server, "t1", "");
    server.send(200, "", ROWS);
    server.send(200, "", "[]");
    succeeds(&p);
    let requests = server.take();
    let asked: Vec<_> = requests.iter().map(|r| r.line.as_str()).collect();
    let expected = [
        "POST /token",
        "GET /items?limit=2&p=1",
        "GET /items?limit=2&p=2",
    ];
    assert_eq!(asked, expected);
    let sent = "grant_type=client_credentials&client_id=me&client_secret=hunter2\
                &scope=read%3Aa+read%3Ab&audience=x%26y";
    assert_eq!(form(&requests[0]), sent);
    let form_type = requests[0].header("content-type");
    assert_eq!(form_type, "application/x-www-form-urlencoded");
    assert_eq!(requests[0].header("authorization"), "");
    for page in &requests[1..] {
        assert_eq!(page.header("authorization"), "Bearer t1");
    }
}

#[test]
fn the_login_can_go_into_the_header() {
    let server = Server::start();
    let p = oauth_project(&server, &format!("{SECRET}\nin = \"header\""), "");
    token(&server, "t1", "");
    server.send(200, "", ROWS);
    succeeds(&p);
    let requests = server.take();
    assert_eq!(form(&requests[0]), "grant_type=client_credentials");
    assert_eq!(
        requests[0].header("authorization"),
        "Basic bWU6aHVudGVyMg=="
    );
}

/// A long read outlasts its token. The service has replaced the refresh token meanwhile.
#[test]
fn a_token_that_ran_out_is_replaced_and_the_page_asked_for_again() {
    let server = Server::start();
    let more = "paging = { type = \"page\", parameter = \"p\" }";
    let p = oauth_project(&server, "refresh_token = \"r1\"", more);
    token(&server, "t1", r#", "refresh_token": "r2""#);
    server.send(200, "", ROWS);
    server.answer(401, "");
    token(&server, "t2", "");
    server.send(200, "", "[]");
    succeeds(&p);
    let requests = server.take();
    let refresh = |token| format!("grant_type=refresh_token&refresh_token={token}&client_id=me");
    assert_eq!(form(&requests[0]), refresh("r1"));
    assert_eq!(form(&requests[3]), refresh("r2"));
    assert_eq!(requests[2].line, requests[4].line);
    assert_eq!(requests[4].header("authorization"), "Bearer t2");
}

#[test]
fn an_api_that_refuses_a_new_token_too_is_an_error() {
    let server = Server::start();
    let p = oauth_project(&server, SECRET, "");
    token(&server, "hunter2", "");
    server.answer(401, "");
    token(&server, "hunter2b", "");
    server.answer(401, "");
    let error = fails(&p);
    assert!(
        error.contains("HTTP 401 Unauthorized; check oauth"),
        "{error}"
    );
    assert_eq!(server.take().len(), 4);
}

#[test]
fn a_token_server_that_gives_none_is_an_error_without_its_answer() {
    let secret = SECRET;
    let refresh = "refresh_token = \"${pqflow_test_secret}\"";
    for (oauth, status, headers, body, expected) in [
        (
            secret,
            401,
            "",
            r#"{"error": "invalid_client", "error_description": "hunter2"}"#,
            "HTTP 401 Unauthorized (invalid_client); check client_id",
        ),
        (
            secret,
            400,
            "",
            r#"{"error": "hunter2"}"#,
            "HTTP 400 Bad Request; check client_id",
        ),
        (
            secret,
            400,
            "",
            r#"{"error": "invalid_scope"}"#,
            "(invalid_scope); check scope",
        ),
        (
            refresh,
            400,
            "",
            r#"{"error": "invalid_grant"}"#,
            "the refresh_token is not valid any more",
        ),
        (
            secret,
            302,
            "Location: /hunter2\r\n",
            "",
            "a redirect, which pqflow doesn't follow",
        ),
        (
            secret,
            200,
            "",
            "hunter2",
            "the answer is not JSON with an access_token",
        ),
        (
            secret,
            200,
            "",
            r#"{"access_token": "hunter2", "token_type": "mac"}"#,
            "not of the type Bearer",
        ),
        (
            secret,
            200,
            "",
            r#"{"access_token": "hunter2\n"}"#,
            "a character that a header can't have",
        ),
    ] {
        let server = Server::start();
        server.send(status, headers, body);
        let error = fails(&oauth_project(&server, oauth, ""));
        assert!(
            error.contains("getting a token from the token_url of oauth") || status == 200,
            "{error}"
        );
        assert!(error.contains(expected), "{body}: {error}");
        assert_eq!(lines(&server), ["POST /token"], "the API must not be asked");
    }
}

#[test]
fn a_busy_token_server_is_asked_again() {
    let server = Server::start();
    let p = oauth_project(&server, SECRET, "");
    server.answer(503, "Retry-After: 0\r\n");
    token(&server, "t1", "");
    server.send(200, "", ROWS);
    succeeds(&p);
    assert_eq!(
        lines(&server),
        ["POST /token", "POST /token", "GET /items?limit=2"]
    );
}
