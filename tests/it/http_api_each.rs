//! `each` of a web API: the rows of an address for every value of another source.

use crate::common::TempProject;
use crate::http_api::{cli, lines, succeeds, text};
use crate::http_server::Server;
use pqflow::datafusion::arrow::util::pretty::pretty_format_batches;
use pqflow::datafusion::prelude::{ParquetReadOptions, SessionContext};

/// Tickets from `parent`, and the messages of each at `address`.
fn project(server: &Server, parent: &str, address: &str, settings: &str) -> TempProject {
    let p = TempProject::new();
    let origin = server.origin();
    let parent = parent.replace("ORIGIN", &origin);
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"target\"\n[sources.tickets]\n{parent}\n\
             [sources.messages]\ntype = \"http_api\"\nurl = \"{origin}{address}\"\n\
             each = {{ source = \"tickets\", column = \"id\" }}\n\
             columns = {{ body = \"text\", message = {{ type = \"bigint\", from = \"/id\" }} }}\n{settings}\n"
        ),
    );
    p.write("models/m.sql", "SELECT * FROM messages");
    p
}

const TICKETS: &str =
    "type = \"http_api\"\nurl = \"ORIGIN/tickets\"\ncolumns = { id = \"bigint\" }";
const TEXT_TICKETS: &str =
    "type = \"http_api\"\nurl = \"ORIGIN/tickets\"\ncolumns = { id = \"text\" }";
const ADDRESS: &str = "/tickets/{id}/messages";

fn fails(p: &TempProject) -> String {
    let o = cli(p, &["run"]);
    assert!(!o.status.success(), "{}", text(&o));
    text(&o)
}

async fn rows(p: &TempProject) -> Vec<String> {
    let ctx = SessionContext::new();
    let path = p.path().join("target/m.parquet");
    let table = ctx.read_parquet(path.to_str().unwrap(), ParquetReadOptions::default());
    let batches = table.await.unwrap().collect().await.unwrap();
    let table = pretty_format_batches(&batches).unwrap().to_string();
    let lines = table.lines().filter(|line| line.starts_with('|'));
    lines
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect()
}

#[tokio::test]
async fn every_value_is_asked_for_once_and_is_in_its_rows() {
    let server = Server::start();
    server.send(
        200,
        "",
        r#"[{"id": 20}, {"id": 3}, {"id": null}, {"id": 20}]"#,
    );
    server.send(
        200,
        "",
        r#"[{"id": 1, "body": "a"}, {"id": 2, "body": "b"}]"#,
    );
    server.send(200, "", r#"[{"id": 7, "body": "c"}]"#);
    let p = project(&server, TICKETS, ADDRESS, "");
    p.write(
        "models/n.sql",
        "SELECT m.id FROM messages m JOIN tickets t ON m.id = t.id",
    );
    succeeds(&p);
    let expected = [
        "| id | body | message |",
        "| 3 | a | 1 |",
        "| 3 | b | 2 |",
        "| 20 | c | 7 |",
    ];
    assert_eq!(rows(&p).await, expected);
    let asked = ["/tickets", "/tickets/3/messages", "/tickets/20/messages"];
    assert_eq!(lines(&server), asked.map(|path| format!("GET {path}")));
}

#[tokio::test]
async fn every_value_has_all_its_pages() {
    let server = Server::start();
    server.send(200, "", r#"[{"id": "a/b"}, {"id": "c"}]"#);
    let same = r#"[{"id": 1, "body": "x"}]"#;
    for rows in [same, "[]", same, r#"[{"id": 2, "body": "y"}]"#, "[]"] {
        server.send(200, "", rows);
    }
    let paging = "paging = { type = \"page\", parameter = \"page\" }";
    let p = project(&server, TEXT_TICKETS, "/messages?of={id}", paging);
    succeeds(&p);
    assert_eq!(rows(&p).await.len(), 1 + 3);
    let asked = lines(&server);
    let expected = [
        "GET /messages?of=a%2Fb&page=1",
        "GET /messages?of=a%2Fb&page=2",
        "GET /messages?of=c&page=1",
        "GET /messages?of=c&page=2",
        "GET /messages?of=c&page=3",
    ];
    assert_eq!(asked[1..], expected);
}

#[tokio::test]
async fn the_values_can_come_from_a_file_and_there_may_be_none() {
    let server = Server::start();
    let tickets = "path = \"tickets.csv\"\ncolumns = { id = \"bigint\" }";
    let p = project(&server, tickets, ADDRESS, "");
    p.write("tickets.csv", "id\n");
    succeeds(&p);
    assert!(rows(&p).await.is_empty());
    assert_eq!(server.take().len(), 0);
    p.write("tickets.csv", "id\n4\n");
    server.send(200, "", r#"[{"id": 1, "body": "a"}]"#);
    succeeds(&p);
    assert_eq!(rows(&p).await[1..], ["| 4 | a | 1 |"]);
}

#[tokio::test]
async fn it_can_need_a_source_that_needs_another() {
    let server = Server::start();
    server.send(200, "", r#"[{"id": 1}]"#);
    server.send(200, "", r#"[{"id": 5, "body": "a"}]"#);
    server.send(200, "", r#"[{"name": "f"}]"#);
    let files = "[sources.files]\ntype = \"http_api\"\nurl = \"ORIGIN/messages/{message}/files\"\n\
                 each = { source = \"messages\", column = \"message\" }\ncolumns = { name = \"text\" }";
    let files = files.replace("ORIGIN", &server.origin());
    let p = project(&server, TICKETS, ADDRESS, &files);
    p.write("models/m.sql", "SELECT * FROM files");
    succeeds(&p);
    assert_eq!(rows(&p).await, ["| message | name |", "| 5 | f |"]);
    assert_eq!(lines(&server)[2], "GET /messages/5/files");
}

#[test]
fn a_request_that_fails_says_which_one_without_the_value() {
    let server = Server::start();
    server.send(200, "", r#"[{"id": "hunter1"}, {"id": "hunter2"}]"#);
    server.send(200, "", "[]");
    server.answer(404, "");
    let error = fails(&project(&server, TEXT_TICKETS, ADDRESS, ""));
    assert!(error.contains("value 2 of 2: "), "{error}");
    assert!(error.contains("HTTP 404"), "{error}");
    assert!(!error.contains("hunter"), "{error}");
}

/// The login must not go to another path of the server because of the data.
#[test]
fn a_value_that_would_change_the_path_is_an_error() {
    for value in ["", ".", ".."] {
        let server = Server::start();
        server.send(200, "", &format!(r#"[{{"id": "{value}"}}]"#));
        let error = fails(&project(&server, TEXT_TICKETS, ADDRESS, ""));
        assert!(error.contains("the value is empty or only dots"), "{error}");
        assert_eq!(server.take().len(), 1);
    }
}

#[test]
fn a_column_that_cannot_be_in_an_address_is_an_error() {
    for (columns, expected) in [
        (
            "{ id = \"double\" }",
            "\"id\" of source 'tickets' is Float64",
        ),
        ("{ ID = \"text\" }", "source 'tickets' has no column \"id\""),
    ] {
        let server = Server::start();
        server.send(200, "", "[]");
        let parent = format!("type = \"http_api\"\nurl = \"ORIGIN/t\"\ncolumns = {columns}");
        let error = fails(&project(&server, &parent, ADDRESS, ""));
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn a_source_that_is_not_there_or_needs_itself_is_an_error() {
    let server = Server::start();
    let p = project(&server, TICKETS, ADDRESS, "");
    let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    for (source, expected) in [
        (
            "m",
            "source 'messages' needs the source \"m\", which is not in [sources]",
        ),
        ("messages", "source 'messages' needs its own rows"),
    ] {
        let config = config.replace("source = \"tickets\"", &format!("source = \"{source}\""));
        p.write("pqflow.toml", &config);
        let error = fails(&p);
        assert!(error.contains(expected), "{error}");
    }
    assert_eq!(server.take().len(), 0);
}
