//! `service` of a `http_api` source: each preset reads two pages from a server in the test, which
//! answers as the documentation of the service shows.

use crate::common::TempProject;
use crate::http_server::{Request, Server};
use std::process::Command;

struct Case {
    service: &'static str,
    /// Where the service is; `None` when each customer has an address of their own.
    address: Option<&'static str>,
    settings: &'static str,
    /// The headers and the body of the answers. `{origin}` is the address of the server.
    answers: [(&'static str, &'static str); 2],
    /// The method, path and query of the requests, and their bodies.
    requests: [(&'static str, &'static str); 2],
    headers: &'static [(&'static str, &'static str)],
}

const BEARER: (&str, &str) = ("authorization", "Bearer hunter2");

const CASES: [Case; 6] = [
    Case {
        service: "github",
        address: Some("https://api.github.com"),
        settings: "path = \"/repos/apache/datafusion/issues?state=all\"\ntoken = \"hunter2\"",
        answers: [
            (
                "Link: <{origin}/repositories/1/issues?state=all&per_page=100&page=2>; rel=\"next\", \
                 <{origin}/repositories/1/issues?state=all&per_page=100&page=2>; rel=\"last\"\r\n",
                r#"[{"id": 1, "title": "a"}, {"id": 2, "title": "b"}]"#,
            ),
            (
                "Link: <{origin}/repositories/1/issues?state=all&per_page=100&page=1>; rel=\"prev\"\r\n",
                r#"[{"id": 3, "title": "c"}]"#,
            ),
        ],
        requests: [
            (
                "GET /repos/apache/datafusion/issues?state=all&per_page=100",
                "",
            ),
            (
                "GET /repositories/1/issues?state=all&per_page=100&page=2",
                "",
            ),
        ],
        headers: &[
            BEARER,
            ("accept", "application/vnd.github+json"),
            ("x-github-api-version", "2026-03-10"),
        ],
    },
    Case {
        service: "stripe",
        address: Some("https://api.stripe.com"),
        settings: "path = \"/v1/charges\"\ntoken = \"hunter2\"",
        answers: [
            (
                "",
                r#"{"object": "list", "url": "/v1/charges", "has_more": true, "data": [{"id": "ch_1"}, {"id": "ch_2"}]}"#,
            ),
            (
                "",
                r#"{"object": "list", "url": "/v1/charges", "has_more": false, "data": [{"id": "ch_3"}]}"#,
            ),
        ],
        requests: [
            ("GET /v1/charges?limit=100", ""),
            ("GET /v1/charges?limit=100&starting_after=ch_2", ""),
        ],
        headers: &[BEARER],
    },
    Case {
        service: "notion",
        address: Some("https://api.notion.com"),
        settings: "path = \"/v1/users\"\ntoken = \"hunter2\"",
        answers: [
            (
                "",
                r#"{"object": "list", "results": [{"id": "a"}, {"id": "b"}], "next_cursor": "c-1", "has_more": true}"#,
            ),
            (
                "",
                r#"{"object": "list", "results": [{"id": "c"}], "next_cursor": null, "has_more": false}"#,
            ),
        ],
        requests: [
            ("GET /v1/users?page_size=100", ""),
            ("GET /v1/users?page_size=100&start_cursor=c-1", ""),
        ],
        headers: &[BEARER, ("notion-version", "2026-12-01")],
    },
    Case {
        service: "notion",
        address: Some("https://api.notion.com"),
        settings: "path = \"/v1/data_sources/d/query\"\nmethod = \"post\"\ntoken = \"hunter2\"",
        answers: [
            (
                "",
                r#"{"object": "list", "results": [{"id": "a"}, {"id": "b"}], "next_cursor": "c-1", "has_more": true}"#,
            ),
            (
                "",
                r#"{"object": "list", "results": [{"id": "c"}], "next_cursor": null, "has_more": false}"#,
            ),
        ],
        requests: [
            ("POST /v1/data_sources/d/query", "{}"),
            (
                "POST /v1/data_sources/d/query",
                r#"{"start_cursor":"c-1"}"#,
            ),
        ],
        headers: &[BEARER, ("notion-version", "2026-12-01")],
    },
    Case {
        service: "hubspot",
        address: Some("https://api.hubapi.com"),
        settings: "path = \"/crm/v3/objects/contacts\"\ntoken = \"hunter2\"",
        answers: [
            (
                "",
                r#"{"results": [{"id": "1", "properties": {"email": "a@x"}}, {"id": "2", "properties": {}}],
                    "paging": {"next": {"after": "2", "link": "?after=2"}}}"#,
            ),
            ("", r#"{"results": [{"id": "3", "properties": {}}]}"#),
        ],
        requests: [
            ("GET /crm/v3/objects/contacts?limit=100", ""),
            ("GET /crm/v3/objects/contacts?limit=100&after=2", ""),
        ],
        headers: &[BEARER],
    },
    Case {
        service: "jira",
        address: None,
        settings: "path = \"/rest/api/3/search/jql?jql=project=A&fields=summary\"\n\
                   user = \"fred\"\npassword = \"fred\"",
        answers: [
            (
                "",
                r#"{"issues": [{"id": "1", "key": "A-1"}, {"id": "2", "key": "A-2"}], "nextPageToken": "t-1", "isLast": false}"#,
            ),
            (
                "",
                r#"{"issues": [{"id": "3", "key": "A-3"}], "isLast": true}"#,
            ),
        ],
        requests: [
            (
                "GET /rest/api/3/search/jql?jql=project=A&fields=summary&maxResults=100",
                "",
            ),
            (
                "GET /rest/api/3/search/jql?jql=project%3DA&fields=summary&maxResults=100&nextPageToken=t-1",
                "",
            ),
        ],
        headers: &[("authorization", "Basic ZnJlZDpmcmVk")],
    },
];

fn folder() -> std::path::PathBuf {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    root.join("src/connectors/http_api/services")
}

fn check(case: &Case, sent: &[Request]) {
    let service = case.service;
    let requests: Vec<_> = sent
        .iter()
        .map(|r| (r.line.as_str(), std::str::from_utf8(&r.body).unwrap()))
        .collect();
    assert_eq!(requests, case.requests, "{service}");
    for request in sent {
        for (name, value) in case.headers {
            assert_eq!(request.header(name), *value, "{service}: {name}");
        }
    }
}

#[test]
fn each_service_is_read_as_its_documentation_says() {
    for case in &CASES {
        let service = case.service;
        let server = Server::start();
        for (headers, body) in case.answers {
            let headers = headers.replace("{origin}", &server.origin());
            server.send(200, &headers, body);
        }
        let p = TempProject::new();
        let (origin, settings) = (server.origin(), case.settings);
        p.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"target\"\n[sources.items]\ntype = \"http_api\"\nservice = \"{service}\"\nurl = \"{origin}\"\n\
                 {settings}\ncolumns = {{ id = \"text\" }}\n"
            ),
        );
        p.write("models/m.sql", "SELECT count(*) AS n FROM items");
        std::fs::create_dir(p.path().join("data_tests")).unwrap();
        p.write("data_tests/three.sql", "SELECT * FROM m WHERE n <> 3");
        let output = Command::new(env!("CARGO_BIN_EXE_pqflow"))
            .arg("-p")
            .arg(p.path())
            .args(["run", "--test"])
            .output()
            .unwrap();
        let message = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{service}: {message}");
        check(case, &server.take());

        let file = std::fs::read_to_string(folder().join(format!("{service}.toml"))).unwrap();
        let file: toml::Table = file.parse().unwrap();
        let address = file.get("url").and_then(toml::Value::as_str);
        assert_eq!(address, case.address, "{service}");
    }
}

#[test]
fn each_service_has_a_test_and_a_line_in_the_documentation() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let page = std::fs::read_to_string(root.join("docs/sources.md")).unwrap();
    for file in std::fs::read_dir(folder()).unwrap() {
        let file = file.unwrap().path();
        let service = file.file_stem().unwrap().to_str().unwrap();
        assert!(
            CASES.iter().any(|case| case.service == service),
            "{service} needs a case in tests/it/http_api_services.rs"
        );
        assert!(
            page.contains(&format!("\n| `{service}` |")),
            "{service} needs a line in the table \"Known services\" of docs/sources.md"
        );
    }
}
