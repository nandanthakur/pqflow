//! `incremental` of a `http_api` source: a model that needs only new rows asks for those.

use crate::common::TempProject;
use crate::http_api::{cli, lines, project, succeeds, text};
use crate::http_server::Server;
use datafusion::prelude::{ParquetReadOptions, SessionContext};

const SINCE: &str = "columns = { id = \"bigint\", at = \"timestamp\" }\n\
                     incremental = { column = \"at\", parameter = \"since\" }";
const APPENDS: &str =
    "-- pqflow: materialized=incremental\n-- pqflow: updated_at=at\nSELECT id, at FROM items";
const MERGES: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=at\n\
                      -- pqflow: unique_key=id\nSELECT id, at FROM items";

const ALL: &str = "GET /items?limit=2";
/// One second before the newest row of `FIRST`.
const NEW: &str = "GET /items?limit=2&since=2026-01-05T09%3A59%3A59Z";

const FIRST: &str =
    r#"[{"id": 1, "at": "2026-01-04T10:00:00Z"}, {"id": 2, "at": "2026-01-05T10:00:00.5Z"}]"#;

/// Each row of the model as `id@day`, in order.
async fn rows(p: &TempProject, model: &str) -> Vec<String> {
    let ctx = SessionContext::new();
    let file = p.path().join(format!("target/{model}.parquet"));
    let folder = p.path().join(format!("target/{model}"));
    let path = if file.exists() { file } else { folder };
    ctx.register_parquet("t", path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let sql = "SELECT concat(id, '@', to_char(at, '%d')) FROM t ORDER BY id, at";
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let columns = batches.iter().map(|batch| batch.column(0));
    columns
        .flat_map(|column| {
            let text = datafusion::common::cast::as_string_array(column).cloned();
            let text = text.or_else(|_| {
                let plain = datafusion::arrow::datatypes::DataType::Utf8;
                let cast = datafusion::arrow::compute::cast(column, &plain)?;
                datafusion::common::cast::as_string_array(&cast).cloned()
            });
            let text = text.unwrap();
            text.iter()
                .map(|v| v.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn incremental_project(server: &Server, settings: &str, model: &str) -> TempProject {
    let p = project(server, settings);
    p.write("models/m.sql", model);
    p
}

/// The server sends a row again that is there already, as one that ignores the parameter does.
#[tokio::test]
async fn a_later_run_asks_for_the_rows_after_the_newest_one() {
    let server = Server::start();
    let p = incremental_project(&server, SINCE, APPENDS);
    server.send(200, "", FIRST);
    succeeds(&p);
    assert_eq!(lines(&server), [ALL]);

    server.send(
        200,
        "",
        r#"[{"id": 1, "at": "2026-01-04T10:00:00Z"}, {"id": 2, "at": "2026-01-05T10:00:00.5Z"}, {"id": 3, "at": "2026-01-06T10:00:00Z"}]"#,
    );
    succeeds(&p);
    assert_eq!(lines(&server), [NEW]);
    assert_eq!(rows(&p, "m").await, ["1@04", "2@05", "3@06"]);

    server.send(200, "", "[]");
    succeeds(&p);
    assert_eq!(rows(&p, "m").await, ["1@04", "2@05", "3@06"]);
    server.take();

    server.send(200, "", FIRST);
    let refreshed = cli(&p, &["run", "--full-refresh"]);
    assert!(refreshed.status.success(), "{}", text(&refreshed));
    assert_eq!(lines(&server), [ALL]);
    assert_eq!(rows(&p, "m").await, ["1@04", "2@05"]);
}

#[tokio::test]
async fn a_changed_row_replaces_the_old_one_with_a_unique_key() {
    let server = Server::start();
    let p = incremental_project(&server, SINCE, MERGES);
    server.send(200, "", FIRST);
    succeeds(&p);
    server.send(200, "", r#"[{"id": 1, "at": "2026-01-07T10:00:00Z"}]"#);
    succeeds(&p);
    assert_eq!(lines(&server), [ALL, NEW]);
    assert_eq!(rows(&p, "m").await, ["1@07", "2@05"]);
}

/// Paging goes on with the parameter, or with the address that the server gives.
#[tokio::test]
async fn every_page_is_asked_for_with_the_parameter() {
    let server = Server::start();
    let paging = "paging = { type = \"page\", parameter = \"p\" }";
    let p = incremental_project(&server, &format!("{paging}\n{SINCE}"), APPENDS);
    server.send(200, "", FIRST);
    server.send(200, "", "[]");
    succeeds(&p);
    server.take();
    server.send(200, "", r#"[{"id": 3, "at": "2026-01-06T10:00:00Z"}]"#);
    server.send(200, "", r#"[{"id": 4, "at": "2026-01-07T10:00:00Z"}]"#);
    server.send(200, "", "[]");
    succeeds(&p);
    let expected = ["1", "2", "3"].map(|page| format!("{NEW}&p={page}"));
    assert_eq!(lines(&server), expected);
    assert_eq!(rows(&p, "m").await, ["1@04", "2@05", "3@06", "4@07"]);
}

#[tokio::test]
async fn a_post_sends_it_in_its_body() {
    let server = Server::start();
    let settings = "method = \"post\"\nbody = { state = \"all\" }\n\
                    columns = { id = \"bigint\", at = \"timestamp\" }\n\
                    incremental = { column = \"at\", parameter = \"after\", format = \"unix\" }";
    let p = incremental_project(&server, settings, APPENDS);
    server.send(200, "", FIRST);
    succeeds(&p);
    server.send(200, "", "[]");
    succeeds(&p);
    let bodies: Vec<_> = server.take().iter().map(|r| r.rows()).collect();
    assert_eq!(bodies[0], serde_json::json!({"state": "all"}));
    // 2026-01-05T09:59:59Z
    let since = serde_json::json!({"state": "all", "after": 1_767_607_199});
    assert_eq!(bodies[1], since);
}

#[tokio::test]
async fn a_post_sends_it_at_a_place_inside_its_body() {
    let server = Server::start();
    let settings = "method = \"post\"\nbody = { variables = { state = \"all\" } }\n\
                    columns = { id = \"bigint\", at = \"timestamp\" }\n\
                    paging = { type = \"page\", parameter = \"/variables/page\" }\n\
                    incremental = { column = \"at\", parameter = \"/variables/since\", format = \"unix\" }";
    let p = incremental_project(&server, settings, APPENDS);
    server.send(200, "", FIRST);
    server.send(200, "", "[]");
    succeeds(&p);
    server.send(200, "", "[]");
    succeeds(&p);
    let last = server.take().pop().unwrap().rows();
    let variables = serde_json::json!({"state": "all", "page": 1, "since": 1_767_607_199});
    assert_eq!(last, serde_json::json!({ "variables": variables }));
}

/// What one model read serves another that needs no earlier rows. One that needs all of them
/// must not get the few that the first one asked for.
#[tokio::test]
async fn models_share_what_was_read_only_if_it_has_their_rows() {
    let server = Server::start();
    let p = incremental_project(&server, SINCE, APPENDS);
    p.write("models/n.sql", APPENDS);
    server.send(200, "", FIRST);
    succeeds(&p);
    assert_eq!(lines(&server), [ALL], "both models read everything once");
    server.send(200, "", "[]");
    succeeds(&p);
    assert_eq!(lines(&server), [NEW], "both models need the same new rows");

    p.write(
        "models/n.sql",
        "-- pqflow: materialized=table\nSELECT id, at FROM items",
    );
    // Which model comes first is not fixed, and each order is right.
    let third = r#"{"id": 3, "at": "2026-01-06T10:00:00Z"}"#;
    let all = FIRST.replace("]", &format!(", {third}]"));
    server.send(200, "", &all);
    server.send(200, "", &all);
    succeeds(&p);
    assert!(lines(&server).contains(&ALL.to_string()));
    for model in ["m", "n"] {
        assert_eq!(rows(&p, model).await, ["1@04", "2@05", "3@06"], "{model}");
    }
}

/// A condition of the model does the same as the newest row, and any other reads everything.
#[test]
fn a_filter_in_the_model_is_sent_too() {
    for (condition, expected) in [
        (
            "at >= TIMESTAMP '2026-01-02T00:00:00Z'",
            "GET /items?limit=2&since=2026-01-01T23%3A59%3A59Z",
        ),
        ("at < TIMESTAMP '2026-01-02T00:00:00Z'", ALL),
        ("id > 1", ALL),
    ] {
        let server = Server::start();
        let model = format!("SELECT id, at FROM items WHERE {condition}");
        let p = incremental_project(&server, SINCE, &model);
        server.send(200, "", FIRST);
        succeeds(&p);
        assert_eq!(lines(&server), [expected], "{condition}");
    }
}

#[tokio::test]
async fn a_failure_names_the_source_and_keeps_the_output() {
    let server = Server::start();
    let p = incremental_project(&server, SINCE, APPENDS);
    p.write("models/n.sql", APPENDS);
    server.send(200, "", FIRST);
    succeeds(&p);
    server.take();
    server.answer(401, "");
    let results = p.path().join("results.json");
    let failed = cli(&p, &["run", "--results", results.to_str().unwrap()]);
    let error = text(&failed);
    assert!(!failed.status.success(), "{error}");
    assert!(error.contains("reading source 'items'"), "{error}");
    assert!(error.contains("HTTP 401 Unauthorized"), "{error}");
    assert!(!error.contains("limit=2"), "{error}");
    assert_eq!(server.take().len(), 1, "the other model must not ask again");
    let results: serde_json::Value =
        serde_json::from_slice(&std::fs::read(results).unwrap()).unwrap();
    assert_eq!(results["error_kind"], "source_unavailable", "{results}");
    assert_eq!(rows(&p, "m").await, ["1@04", "2@05"]);
}
