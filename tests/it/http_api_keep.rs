//! `keep` of `each`: a web API is asked only for the values that a model doesn't have yet, and
//! the value can be in the body of the request.

use crate::common::TempProject;
use crate::http_api::{cli, lines, succeeds, text};
use crate::http_server::Server;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::{ParquetReadOptions, SessionContext};

const MODEL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=asked_at\n\
                     SELECT id, topic, now() AS asked_at FROM topics";

/// Tickets from a CSV file, and the topic of each from a web API.
fn project(server: &Server, request: &str, model: &str) -> TempProject {
    let p = TempProject::new();
    let request = request.replace("ORIGIN", &server.origin());
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"target\"\n[sources]\ntickets = \"tickets.csv\"\n\
             [sources.topics]\ntype = \"http_api\"\n{request}\n\
             each = {{ source = \"tickets\", column = \"id\", keep = true }}\n\
             columns = {{ topic = \"text\" }}\n"
        ),
    );
    p.write("models/m.sql", model);
    p
}

const ADDRESS: &str = "url = \"ORIGIN/topics?ticket={id}\"";

fn answers(server: &Server, topics: &[&str]) {
    for topic in topics {
        server.send(200, "", &format!("[{{\"topic\": \"{topic}\"}}]"));
    }
}

async fn topics(p: &TempProject) -> Vec<String> {
    let ctx = SessionContext::new();
    let path = p.path().join("target/m/");
    ctx.register_parquet("m", path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let sql = "SELECT concat(id, ' ', topic) FROM m ORDER BY id, topic";
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let rows = batches
        .iter()
        .flat_map(|b| (0..b.num_rows()).map(move |row| (b, row)));
    rows.map(|(b, row)| array_value_to_string(b.column(0), row).unwrap())
        .collect()
}

fn fails(p: &TempProject) -> String {
    let o = cli(p, &["run"]);
    assert!(!o.status.success(), "{}", text(&o));
    text(&o)
}

#[tokio::test]
async fn a_later_run_asks_only_for_the_values_that_are_new() {
    // The value as it is, as a text, and with a model that merges.
    for model in [
        MODEL.to_string(),
        MODEL.replace("SELECT id", "SELECT CAST(id AS VARCHAR) AS id"),
        MODEL.replace("SELECT", "-- pqflow: unique_key=id\nSELECT"),
    ] {
        let server = Server::start();
        let p = project(&server, ADDRESS, &model);
        p.write("tickets.csv", "id\n1\n3\n");
        answers(&server, &["a", "c"]);
        succeeds(&p);
        assert_eq!(server.take().len(), 2);

        p.write("tickets.csv", "id\n1\n2\n3\n");
        answers(&server, &["b"]);
        succeeds(&p);
        assert_eq!(lines(&server), ["GET /topics?ticket=2"], "{model}");
        let path = p.path().join("target/m.parquet");
        if !path.exists() {
            assert_eq!(topics(&p).await, ["1 a", "2 b", "3 c"], "{model}");
        }

        succeeds(&p);
        assert_eq!(server.take().len(), 0, "{model}");
    }
}

#[tokio::test]
async fn a_full_refresh_asks_for_all_again() {
    let server = Server::start();
    let p = project(&server, ADDRESS, MODEL);
    p.write("tickets.csv", "id\n1\n2\n");
    answers(&server, &["a", "b", "x", "y"]);
    succeeds(&p);
    let o = cli(&p, &["run", "--full-refresh"]);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(topics(&p).await, ["1 x", "2 y"]);
    assert_eq!(server.take().len(), 4);
}

#[tokio::test]
async fn a_request_that_fails_is_made_again_and_keeps_the_rows() {
    let server = Server::start();
    let p = project(&server, ADDRESS, MODEL);
    p.write("tickets.csv", "id\n1\n");
    answers(&server, &["a"]);
    succeeds(&p);
    p.write("tickets.csv", "id\n1\n2\n");
    server.send(404, "", "{}");
    let e = fails(&p);
    assert!(e.contains("source 'topics'"), "{e}");
    assert_eq!(topics(&p).await, ["1 a"]);
    answers(&server, &["b"]);
    succeeds(&p);
    assert_eq!(topics(&p).await, ["1 a", "2 b"]);
}

/// The value is a text in the JSON, whatever it has in it.
#[tokio::test]
async fn the_value_can_be_in_the_body() {
    let server = Server::start();
    let request = "url = \"ORIGIN/ask\"\nmethod = \"post\"\n\
                   body = { model = \"m\", messages = [{ content = \"Topic of {id}?\" }] }";
    let p = project(&server, request, MODEL);
    p.write("tickets.csv", "id\n\"a \"\"b\"\" \\ c\"\n..\n");
    answers(&server, &["a", "b"]);
    succeeds(&p);
    let asked: Vec<String> = server
        .take()
        .iter()
        .map(|request| {
            let body = request.rows();
            body["messages"][0]["content"].as_str().unwrap().to_string()
        })
        .collect();
    assert_eq!(asked, ["Topic of ..?", "Topic of a \"b\" \\ c?"]);
}

#[test]
fn a_model_that_could_lose_rows_is_refused() {
    let server = Server::start();
    let day = "SELECT id, topic, today() AS day FROM topics";
    let incremental = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=day\n";
    let partition = "-- pqflow: partition_by=day\n";
    for (model, why) in [
        (day.to_string(), "this one isn't incremental"),
        (
            format!("-- pqflow: materialized=view\n{day}"),
            "this one isn't incremental",
        ),
        (
            format!("{incremental}{partition}-- pqflow: lookback=\"2 days\"\n{day}"),
            "this one has lookback",
        ),
        (
            format!("{incremental}-- pqflow: unique_key=id\n-- pqflow: delete_missing=true\n{day}"),
            "this one has delete_missing",
        ),
        (
            format!("{incremental}SELECT topic, today() AS day FROM topics"),
            "keeps the values of 'id', which is not one of its columns",
        ),
    ] {
        let p = project(&server, ADDRESS, &model);
        p.write("tickets.csv", "id\n1\n");
        let e = fails(&p);
        assert!(e.contains(why), "{model}: {e}");
        assert_eq!(server.take().len(), 0, "{model}");
    }
}

#[test]
fn another_source_cannot_need_all_its_rows() {
    let server = Server::start();
    let p = project(&server, ADDRESS, MODEL);
    let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    p.write(
        "pqflow.toml",
        &format!(
            "{config}[sources.more]\ntype = \"http_api\"\nurl = \"{}/of/{{topic}}\"\n\
             each = {{ source = \"topics\", column = \"topic\" }}\ncolumns = {{ a = \"text\" }}\n",
            server.origin()
        ),
    );
    p.write("tickets.csv", "id\n1\n");
    let e = fails(&p);
    assert!(
        e.contains("source 'more' needs all rows of 'topics'"),
        "{e}"
    );
}

/// With `changed`, a value is asked for again when the other source has another time for it.
#[test]
fn a_changed_value_is_asked_for_again() {
    for (model, casts) in [
        ("SELECT id, at, topic, now() AS asked_at FROM topics", false),
        (
            "SELECT CAST(id AS VARCHAR) AS id, CAST(at AS VARCHAR) AS at, topic, \
             now() AS asked_at FROM topics",
            true,
        ),
    ] {
        let server = Server::start();
        let settings = MODEL.replace("SELECT id, topic, now() AS asked_at FROM topics", "");
        let p = project(
            &server,
            ADDRESS,
            &format!("{settings}-- pqflow: unique_key=id\n{model}"),
        );
        changed(&p);
        p.write("tickets.csv", "id,at\n1,2026-01-01\n2,2026-01-05\n3,\n");
        answers(&server, &["a", "b", "c"]);
        succeeds(&p);
        assert_eq!(server.take().len(), 3);
        succeeds(&p);
        assert_eq!(server.take().len(), 0, "{model}");

        // Older than what the model has of another ticket. A NULL that gets a value is a change.
        p.write(
            "tickets.csv",
            "id,at\n1,2026-01-01\n1,2026-01-02\n2,2026-01-05\n3,2026-01-01\n",
        );
        answers(&server, &["x", "z"]);
        succeeds(&p);
        let expected = ["GET /topics?ticket=1", "GET /topics?ticket=3"];
        assert_eq!(lines(&server), expected, "{model}");
        let o = cli(&p, &["query", "SELECT id, at, topic FROM m ORDER BY id"]);
        let printed = text(&o);
        for row in [
            "1  | 2026-01-02 | x",
            "2  | 2026-01-05 | b",
            "3  | 2026-01-01 | z",
        ] {
            assert!(printed.contains(row), "{casts}: {printed}");
        }
        succeeds(&p);
        assert_eq!(server.take().len(), 0, "{model}");
    }
}

/// Set `changed = "at"` in the project.
fn changed(p: &TempProject) {
    let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    let config = config.replace("keep = true", "keep = true, changed = \"at\"");
    p.write("pqflow.toml", &config);
}

#[test]
fn says_what_changed_needs() {
    let server = Server::start();
    let p = project(&server, ADDRESS, MODEL);
    changed(&p);
    p.write("tickets.csv", "id,at\n1,2026-01-01\n");
    let e = fails(&p);
    let wanted = "keeps the values of 'at', which is not one of its columns";
    assert!(e.contains(wanted), "{e}");
    p.write("tickets.csv", "id\n1\n");
    let e = fails(&p);
    assert!(e.contains("source 'tickets' has no column \"at\""), "{e}");
    let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    p.write("pqflow.toml", &config.replace("keep = true, ", ""));
    let e = fails(&p);
    assert!(e.contains("changed of each needs keep = true"), "{e}");
    assert_eq!(server.take().len(), 0);
}
