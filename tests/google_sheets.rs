//! Google Sheet sources against a local fake of Google's Sheets API. Each test
//! uses its own spreadsheet id, which is how `use_api` points one sheet at one fake.
#![cfg(feature = "google-sheets")]

mod common;

use common::TempProject;
use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::TableProvider;
use datafusion::prelude::SessionContext;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::config::Config;
use pqflow::internals::google_sheets::{use_api, Api};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::state::STATE_FILE;
use pqflow::internals::{checks, load_project, sources};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const TOKEN: &str = "fake-token-8c1d5e7f";

struct Seen {
    target: String,
    auth: Option<String>,
}

struct Reply {
    status: u16,
    location: Option<String>,
    body: String,
}

impl Reply {
    fn json(status: u16, body: Value) -> Self {
        Self {
            status,
            location: None,
            body: body.to_string(),
        }
    }
}

/// `nth` counts the values requests seen before this one.
type Handler = Box<dyn Fn(&Seen, usize) -> Reply + Send + Sync>;

struct Fake {
    base: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Fake {
    fn requests(&self, containing: &str) -> usize {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.target.contains(containing))
            .count()
    }

    fn values_requests(&self) -> usize {
        self.requests("/values/")
    }

    fn targets(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .map(|s| s.target.clone())
            .collect()
    }

    /// Every request carried exactly the token this test gave the reader.
    fn assert_every_request_carried_the_token(&self) {
        let seen = self.seen.lock().unwrap();
        assert!(!seen.is_empty());
        for s in seen.iter() {
            assert_eq!(
                s.auth.as_deref(),
                Some(format!("Bearer {TOKEN}").as_str()),
                "{}",
                s.target
            );
        }
    }
}

fn serve(handler: Handler) -> Fake {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let handler = Arc::new(handler);
    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let (handler, log) = (handler.clone(), log.clone());
            std::thread::spawn(move || answer(stream, &*handler, &log));
        }
    });
    Fake { base, seen }
}

fn answer(stream: TcpStream, handler: &dyn Fn(&Seen, usize) -> Reply, log: &Mutex<Vec<Seen>>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }
    let target = request_line.split(' ').nth(1).unwrap_or("").to_string();
    let mut auth = None;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line.trim().is_empty() {
            break;
        }
        if let Some((name, value)) = line.trim().split_once(':') {
            if name.eq_ignore_ascii_case("authorization") {
                auth = Some(value.trim().to_string());
            }
        }
    }
    let seen = Seen { target, auth };
    let reply = {
        let mut log = log.lock().unwrap();
        let nth = log.iter().filter(|s| s.target.contains("/values/")).count();
        let reply = handler(&seen, nth);
        log.push(seen);
        reply
    };
    let location = reply
        .location
        .map(|l| format!("Location: {l}\r\n"))
        .unwrap_or_default();
    let mut out = stream;
    let _ = write!(
        out,
        "HTTP/1.1 {} X\r\nContent-Type: application/json\r\n{location}Content-Length: {}\r\nConnection: close\r\n\r\n{}",
        reply.status,
        reply.body.len(),
        reply.body
    );
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            out.push(u8::from_str_radix(&text[i + 1..i + 3], 16).unwrap());
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

/// A tab: its gid, title and rows.
type Tab = (u64, &'static str, Value);

fn tab_handler(id: &str, tabs: Vec<Tab>) -> Handler {
    let prefix = format!("/v4/spreadsheets/{id}");
    Box::new(move |seen, _| {
        if seen.auth.as_deref() != Some(format!("Bearer {TOKEN}").as_str()) {
            return Reply::json(401, json!({"error": "no token"}));
        }
        let Some(rest) = seen.target.strip_prefix(&prefix) else {
            return Reply::json(404, json!({}));
        };
        if rest.starts_with('?') {
            let sheets: Vec<Value> = tabs
                .iter()
                .enumerate()
                .map(|(index, (gid, title, _))| {
                    json!({"properties": {"sheetId": gid, "title": title, "index": index}})
                })
                .collect();
            return Reply::json(200, json!({ "sheets": sheets }));
        }
        let Some(range) = rest.strip_prefix("/values/") else {
            return Reply::json(404, json!({}));
        };
        let (range, query) = range.split_once('?').unwrap_or((range, ""));
        assert!(
            query.contains("valueRenderOption=UNFORMATTED_VALUE")
                && query.contains("dateTimeRenderOption=FORMATTED_STRING"),
            "{query}"
        );
        let range = percent_decode(range);
        let title = match range.strip_prefix('\'') {
            Some(quoted) => quoted.strip_suffix('\'').unwrap().replace("''", "'"),
            None => range,
        };
        match tabs.iter().find(|(_, t, _)| *t == title) {
            Some((_, _, rows)) if rows.as_array().unwrap().is_empty() => {
                Reply::json(200, json!({"range": title, "majorDimension": "ROWS"}))
            }
            Some((_, _, rows)) => Reply::json(
                200,
                json!({"range": title, "majorDimension": "ROWS", "values": rows}),
            ),
            None => Reply::json(400, json!({"error": "Unable to parse range"})),
        }
    })
}

fn hook(id: &str, fake: &Fake) {
    use_api(
        id,
        Api {
            base: fake.base.clone(),
            token: TOKEN.to_string(),
            retry_delay: Duration::from_millis(1),
        },
    );
}

/// A project whose source `pets` is the sheet `id`; `extra` adds keys to it.
fn project(id: &str, extra: &str, models: &[(&str, &str)]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\n\
             pets = {{ type = \"google_sheet\", url = \"https://docs.google.com/spreadsheets/d/{id}/edit#gid=0\"{extra} }}\n"
        ),
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    project
}

/// Serve one tab "Sheet1" with `rows` as spreadsheet `id`.
fn one_tab(id: &str, rows: Value) -> Fake {
    let fake = serve(tab_handler(id, vec![(0, "Sheet1", rows)]));
    hook(id, &fake);
    fake
}

async fn sheet(cfg: &Config, name: &str) -> anyhow::Result<Arc<dyn TableProvider>> {
    let connector = cfg.sources[name].connector().unwrap();
    sources::table_of(Path::new("."), cfg, name, connector).await
}

async fn rows(cfg: &Config, name: &str) -> anyhow::Result<RecordBatch> {
    let table = sheet(cfg, name).await?;
    let schema = table.schema();
    let rows = SessionContext::new().read_table(table)?.collect().await?;
    Ok(concat_batches(&schema, &rows)?)
}

async fn ctx_for(project: &TempProject) -> SessionContext {
    let (cfg, _) = load_project(project.path()).unwrap();
    let ctx = SessionContext::new();
    for (name, _) in cfg.sources.connectors() {
        let table = sheet(&cfg, name).await.unwrap();
        ctx.register_table(name, table).unwrap();
    }
    ctx
}

async fn table(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
    let batches: Vec<RecordBatch> = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|r| {
                (0..b.num_columns())
                    .map(|c| {
                        let col = b.column(c);
                        if col.is_null(r) {
                            "NULL".to_string()
                        } else {
                            array_value_to_string(col, r).unwrap()
                        }
                    })
                    .collect()
            })
        })
        .collect()
}

/// The error of reading the sheet source `pets`, as one line of text.
async fn read_error(project: &TempProject) -> String {
    let (cfg, _) = load_project(project.path()).unwrap();
    let err = rows(&cfg, "pets").await.unwrap_err();
    let text = format!("{err:#}");
    assert!(!text.contains(TOKEN), "{text}");
    text
}

fn first_column(batch: &RecordBatch) -> Vec<String> {
    (0..batch.num_rows())
        .map(|r| array_value_to_string(batch.column(0), r).unwrap())
        .collect()
}

#[tokio::test]
async fn columns_get_their_types_from_the_json_values() {
    let id = "types-sheet";
    let fake = one_tab(
        id,
        json!([
            ["whole", "mixed", "flag", "label", "blank", "Unit Price"],
            [1, 1, true, "x", "", 1.5],
            [2, 2.5, false, 7, "", 2],
            ["", 3, true, "z"],
        ]),
    );
    let p = project(id, "", &[]);
    let ctx = ctx_for(&p).await;
    let types = table(
        &ctx,
        "SELECT arrow_typeof(whole), arrow_typeof(mixed), arrow_typeof(flag), arrow_typeof(label), \
         arrow_typeof(blank), arrow_typeof(\"Unit Price\") FROM pets LIMIT 1",
    )
    .await;
    assert_eq!(
        types,
        [["Int64", "Float64", "Boolean", "Utf8", "Utf8", "Float64"]]
    );
    // An empty cell, and a cell a short row leaves out, are NULL and don't change the type.
    let sums = table(
        &ctx,
        "SELECT SUM(whole), COUNT(whole), SUM(mixed), COUNT(blank), COUNT(label), \"Unit Price\" FROM pets GROUP BY \"Unit Price\" ORDER BY \"Unit Price\" NULLS LAST",
    )
    .await;
    assert_eq!(sums[0], ["1", "1", "1.0", "0", "1", "1.5"]);
    let labels = table(&ctx, "SELECT label FROM pets ORDER BY whole NULLS LAST").await;
    assert_eq!(labels, [["x"], ["7"], ["z"]]);
    let short = table(
        &ctx,
        "SELECT whole, flag, \"Unit Price\" FROM pets WHERE label = 'z'",
    )
    .await;
    assert_eq!(short, [["NULL", "true", "NULL"]]);
    fake.assert_every_request_carried_the_token();
}

#[tokio::test]
async fn a_header_only_sheet_has_text_columns_and_no_rows() {
    let id = "header-only-sheet";
    one_tab(id, json!([["a", "b"]]));
    let p = project(id, "", &[]);
    let ctx = ctx_for(&p).await;
    assert_eq!(table(&ctx, "SELECT COUNT(*) FROM pets").await, [["0"]]);
    let schema = ctx.table("pets").await.unwrap().schema().as_arrow().clone();
    let types: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| f.data_type().to_string())
        .collect();
    assert_eq!(types, ["Utf8", "Utf8"]);
}

#[tokio::test]
async fn a_completely_empty_sheet_fails() {
    let id = "empty-sheet";
    one_tab(id, json!([]));
    let err = read_error(&project(id, "", &[])).await;
    assert!(
        err.contains("source 'pets'") && err.contains("empty"),
        "{err}"
    );
}

#[tokio::test]
async fn the_tab_is_chosen_by_title_then_gid_then_position() {
    let id = "tabs-sheet";
    let fake = serve(tab_handler(
        id,
        vec![
            (0, "Sheet1", json!([["v"], ["first"]])),
            (5, "Q1 'draft'", json!([["v"], ["draft"]])),
            (9, "Budget 2026", json!([["v"], ["budget"]])),
        ],
    ));
    hook(id, &fake);
    let read = |source: String| async move {
        let p = TempProject::new();
        p.write(
            "pqflow.toml",
            &format!("output_dir = \"out\"\n[sources]\npets = {source}\n"),
        );
        let (cfg, _) = load_project(p.path()).unwrap();
        first_column(&rows(&cfg, "pets").await.unwrap())
    };
    let url = |tail: &str| format!("https://docs.google.com/spreadsheets/d/{id}/edit{tail}");
    let source = |tail: &str, extra: &str| {
        format!(
            "{{ type = \"google_sheet\", url = \"{}\"{extra} }}",
            url(tail)
        )
    };
    assert_eq!(read(source("", "")).await, ["first"]);
    assert_eq!(read(source("#gid=9", "")).await, ["budget"]);
    assert_eq!(read(source("?gid=9", "")).await, ["budget"]);
    assert_eq!(
        read(source("#gid=9", ", sheet = \"Q1 'draft'\"")).await,
        ["draft"]
    );
    assert_eq!(read(source("", ", sheet = \"Sheet1\"")).await, ["first"]);
    // The title with spaces and quotes went over the wire A1-quoted and percent-encoded.
    assert!(
        fake.targets()
            .iter()
            .any(|t| t.contains("/values/%27Q1%20%27%27draft%27%27%27?")),
        "{:?}",
        fake.targets()
    );
    fake.assert_every_request_carried_the_token();
}

#[tokio::test]
async fn an_unknown_tab_lists_the_tabs_that_exist() {
    let id = "unknown-tab-sheet";
    let fake = serve(tab_handler(
        id,
        vec![(0, "Sheet1", json!([["v"]])), (4, "Budget", json!([["v"]]))],
    ));
    hook(id, &fake);
    let err = read_error(&project(id, ", sheet = \"Nope\"", &[])).await;
    assert!(
        err.contains("source 'pets'") && err.contains("\"Nope\""),
        "{err}"
    );
    assert!(
        err.contains("\"Sheet1\"") && err.contains("\"Budget\""),
        "{err}"
    );
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!(
            "[sources]\npets = {{ type = \"google_sheet\", url = \"https://docs.google.com/spreadsheets/d/{id}/edit#gid=77\" }}\n"
        ),
    );
    let err = read_error(&p).await;
    assert!(
        err.contains("gid 77") && err.contains("\"Budget\""),
        "{err}"
    );
    assert_eq!(fake.values_requests(), 0);
}

#[tokio::test]
async fn bad_headers_and_rows_name_their_position() {
    let cases = [
        (
            "empty-header",
            json!([["a", "", "c"], [1, 2, 3]]),
            vec!["column 2"],
        ),
        (
            "repeated-header",
            json!([["a", "b", "a"], [1, 2, 3]]),
            vec!["column 3", "\"a\""],
        ),
        (
            "long-row",
            json!([["a", "b"], [1, 2], [1, 2, 3]]),
            vec!["row 3"],
        ),
    ];
    for (id, rows, expected) in cases {
        one_tab(id, rows);
        let err = read_error(&project(id, "", &[])).await;
        assert!(err.contains("source 'pets'"), "{err}");
        for part in expected {
            assert!(err.contains(part), "{id}: {err}");
        }
    }
}

#[tokio::test]
async fn a_403_says_to_share_the_sheet_with_the_service_account() {
    let id = "forbidden-sheet";
    let fake = serve(Box::new(|_, _| {
        Reply::json(
            403,
            json!({"error": {"message": "caller does not have permission"}}),
        )
    }));
    hook(id, &fake);
    let err = read_error(&project(id, "", &[])).await;
    assert!(
        err.contains("source 'pets'") && err.contains("403"),
        "{err}"
    );
    assert!(
        err.contains("share the sheet with the service account"),
        "{err}"
    );
    // Not retried.
    assert_eq!(fake.targets().len(), 1);
}

#[tokio::test]
async fn one_429_is_retried_and_then_the_read_succeeds() {
    let id = "retry-sheet";
    let inner = tab_handler(id, vec![(0, "Sheet1", json!([["v"], [1]]))]);
    let fake = serve(Box::new(move |seen, nth| {
        if seen.target.contains("/values/") && nth == 0 {
            return Reply::json(429, json!({}));
        }
        inner(seen, nth)
    }));
    hook(id, &fake);
    let (cfg, _) = load_project(project(id, "", &[]).path()).unwrap();
    let batch = rows(&cfg, "pets").await.unwrap();
    assert_eq!(first_column(&batch), ["1"]);
    assert_eq!(fake.values_requests(), 2);
}

#[tokio::test]
async fn a_persistent_5xx_or_429_gives_up_after_three_retries() {
    for (id, status) in [("down-sheet", 503), ("limited-sheet", 429)] {
        let fake = serve(Box::new(move |_, _| {
            Reply::json(status, json!({"error": "busy"}))
        }));
        hook(id, &fake);
        let err = read_error(&project(id, "", &[])).await;
        assert!(
            err.contains("source 'pets'") && err.contains(&status.to_string()),
            "{err}"
        );
        // The metadata call is the first to fail: one try and three retries.
        assert_eq!(fake.targets().len(), 4, "{:?}", fake.targets());
    }
}

#[tokio::test]
async fn another_failure_status_is_not_retried() {
    let id = "gone-sheet";
    let fake = serve(Box::new(|_, _| Reply::json(404, json!({}))));
    hook(id, &fake);
    let err = read_error(&project(id, "", &[])).await;
    assert!(err.contains("404"), "{err}");
    assert_eq!(fake.targets().len(), 1);
}

#[tokio::test]
async fn the_token_is_never_sent_to_a_redirect_target() {
    let id = "redirect-sheet";
    let elsewhere = serve(Box::new(|_, _| Reply::json(200, json!({"sheets": []}))));
    let target = elsewhere.base.clone();
    let fake = serve(Box::new(move |_, _| Reply {
        status: 302,
        location: Some(format!("{target}/stolen")),
        body: String::new(),
    }));
    hook(id, &fake);
    let err = read_error(&project(id, "", &[])).await;
    assert!(err.contains("302"), "{err}");
    assert!(elsewhere.targets().is_empty());
}

#[tokio::test]
async fn the_sheets_url_is_never_requested() {
    let id = "never-requested";
    let fake = one_tab(id, json!([["v"], [1]]));
    let (cfg, _) = load_project(project(id, "", &[]).path()).unwrap();
    rows(&cfg, "pets").await.unwrap();
    // Everything went to the API address: its two requests, the metadata and the values.
    assert_eq!(fake.targets().len(), 2);
    assert!(fake
        .targets()
        .iter()
        .all(|t| t.starts_with("/v4/spreadsheets/never-requested")));
}

#[tokio::test]
async fn a_model_reads_the_sheet_and_is_never_skipped() {
    let id = "run-sheet";
    let fake = one_tab(id, json!([["n", "who"], [1, "a"], [2, "b"], ["", "c"]]));
    let p = project(
        id,
        "",
        &[
            ("doubled", "SELECT n * 2 AS d, who FROM pets"),
            ("total", "SELECT SUM(d) AS total FROM doubled"),
        ],
    );
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    for round in 1..=2 {
        let (cfg, dag) = load_project(p.path()).unwrap();
        let built: Vec<String> = runner::run_with(p.path(), &cfg, &dag, &options)
            .await
            .unwrap()
            .into_iter()
            .map(|s| s.name)
            .collect();
        // Rebuilt both times, directly and through the model that reads it.
        assert_eq!(built, ["doubled", "total"], "round {round}");
        // One fetch per command.
        assert_eq!(fake.values_requests(), round);
    }
    let (cfg, dag) = load_project(p.path()).unwrap();
    let ctx = runner::context_with_models(p.path(), &cfg, &dag)
        .await
        .unwrap();
    assert_eq!(table(&ctx, "SELECT total FROM total").await, [["6"]]);
    let state = std::fs::read_to_string(p.path().join("out").join(STATE_FILE)).unwrap_or_default();
    for secret in ["docs.google.com", id, "who"] {
        assert!(
            !state.contains(secret),
            "the sheet or the login is in the state"
        );
    }
}

#[tokio::test]
async fn catalog_lists_the_sheet_and_fetches_it_once() {
    let id = "catalog-sheet";
    let fake = one_tab(id, json!([["n", "flag"], [1, true]]));
    let p = project(
        id,
        "",
        &[("m", "SELECT n, flag FROM pets"), ("v", "SELECT n FROM m")],
    );
    let (cfg, dag) = load_project(p.path()).unwrap();
    let text = to_json(&catalog(p.path(), &cfg, &dag).await.unwrap()).unwrap();
    assert_eq!(fake.values_requests(), 1);
    assert!(!text.contains(TOKEN));
    let doc: Value = serde_json::from_str(&text).unwrap();
    let source = &doc["sources"][0];
    assert_eq!(source["name"], "pets");
    assert_eq!(source["format"], "google_sheet");
    assert_eq!(
        source["location"],
        format!("https://docs.google.com/spreadsheets/d/{id}/edit#gid=0")
    );
    let columns: Vec<(String, String)> = source["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c["name"].as_str().unwrap().into(),
                c["type"].as_str().unwrap().into(),
            )
        })
        .collect();
    assert_eq!(columns[0].0, "n");
    assert_eq!(columns[1].0, "flag");
    assert!(columns[1].1.contains("Boolean"), "{columns:?}");
    // The model that reads the sheet has lineage back to it.
    let model = doc["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == "m")
        .unwrap();
    assert_eq!(model["columns"][0]["lineage"][0]["table"], "pets");
}

#[tokio::test]
async fn catalog_gives_a_failed_fetch_as_the_reason() {
    let id = "catalog-forbidden";
    let fake = serve(Box::new(|_, _| Reply::json(403, json!({}))));
    hook(id, &fake);
    let p = project(id, "", &[("m", "SELECT * FROM pets")]);
    let (cfg, dag) = load_project(p.path()).unwrap();
    let doc: Value =
        serde_json::from_str(&to_json(&catalog(p.path(), &cfg, &dag).await.unwrap()).unwrap())
            .unwrap();
    assert!(doc["sources"][0]["columns"].is_null());
    assert!(doc["sources"][0]["reason"]
        .as_str()
        .unwrap()
        .contains("share the sheet"));
    // The failure was kept: asking again for lineage did not fetch again.
    assert_eq!(fake.targets().len(), 1);
}

#[tokio::test]
async fn test_with_checks_on_the_sheet_fetches_once() {
    let id = "checks-sheet";
    let fake = one_tab(id, json!([["id"], [1], [2], [2], [""]]));
    let p = project(id, "", &[]);
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\npets = {{ type = \"google_sheet\", url = \"https://docs.google.com/spreadsheets/d/{id}/edit\" }}\n\
             [tests.pets]\nid = [\"not_null\", \"unique\"]\n"
        ),
    );
    let (cfg, dag) = load_project(p.path()).unwrap();
    let outcomes = checks::run(p.path(), &cfg, &dag).await.unwrap();
    assert_eq!(outcomes.len(), 2);
    assert!(
        outcomes.iter().all(|o| !o.passed()),
        "the duplicate and the NULL fail"
    );
    assert_eq!(fake.values_requests(), 1);
}

#[tokio::test]
async fn a_failed_fetch_is_not_asked_for_twice() {
    let id = "once-failed";
    let fake = serve(Box::new(|_, _| Reply::json(403, json!({}))));
    hook(id, &fake);
    let (cfg, _) = load_project(project(id, "", &[]).path()).unwrap();
    let first = rows(&cfg, "pets").await.unwrap_err().to_string();
    let second = rows(&cfg, "pets").await.unwrap_err().to_string();
    assert_eq!(first, second);
    assert_eq!(fake.targets().len(), 1);
}

/// The key-file path comes only from the variable. Tests that change it run in
/// this one test; every other test reads through `use_api` and never looks. A
/// new test that reads `GOOGLE_APPLICATION_CREDENTIALS` must join this one,
/// because the process environment is shared between parallel tests.
#[tokio::test]
async fn the_login_errors_say_what_to_do_and_show_no_secret() {
    const KEY: &str = "KEY-CONTENT-4f9a";
    let id = "login-sheet-without-a-fake";
    let p = project(id, "", &[]);

    std::env::remove_var("GOOGLE_APPLICATION_CREDENTIALS");
    let err = read_error(&p).await;
    assert!(
        err.contains("source 'pets'") && err.contains("GOOGLE_APPLICATION_CREDENTIALS is not set"),
        "{err}"
    );
    assert!(err.contains("service account key file"), "{err}");

    std::env::set_var("GOOGLE_APPLICATION_CREDENTIALS", "  ");
    assert!(read_error(&p).await.contains("is not set"));

    let dir = TempProject::new();
    std::env::set_var(
        "GOOGLE_APPLICATION_CREDENTIALS",
        dir.path().join("missing.json"),
    );
    let err = read_error(&p).await;
    assert!(
        err.contains("source 'pets'") && err.contains("check the path"),
        "{err}"
    );

    dir.write("key.json", &format!("{{\"private_key\": \"{KEY}\"}}"));
    std::env::set_var(
        "GOOGLE_APPLICATION_CREDENTIALS",
        dir.path().join("key.json"),
    );
    let err = read_error(&p).await;
    assert!(err.contains("source 'pets'") && !err.contains(KEY), "{err}");

    // A key pasted where the path belongs is not echoed back.
    std::env::set_var(
        "GOOGLE_APPLICATION_CREDENTIALS",
        format!("{{\"private_key\": \"{KEY}\"}}"),
    );
    let err = read_error(&p).await;
    assert!(
        err.contains("check the path") && !err.contains(KEY),
        "{err}"
    );
    std::env::remove_var("GOOGLE_APPLICATION_CREDENTIALS");
}

/// Reads a real sheet: set `PQFLOW_TEST_SHEET_URL` to its URL and
/// `GOOGLE_APPLICATION_CREDENTIALS` to a service account key file whose account
/// can view it. Run with `cargo test --features google-sheets -- --ignored`.
#[tokio::test]
#[ignore = "needs a real sheet and a service account key"]
async fn reads_a_real_sheet() {
    let url = std::env::var("PQFLOW_TEST_SHEET_URL").expect("PQFLOW_TEST_SHEET_URL");
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\npets = {{ type = \"google_sheet\", url = \"{url}\" }}\n"),
    );
    let (cfg, _) = load_project(p.path()).unwrap();
    let batch = rows(&cfg, "pets").await.unwrap();
    assert!(batch.num_columns() > 0);
    println!("{} columns, {} rows", batch.num_columns(), batch.num_rows());
}

/// Makes a tab `pqflow test` in the sheet at `PQFLOW_TEST_PUBLISH_SHEET_URL`, which the service
/// account can edit, publishes to it twice and reads it back. Run as `reads_a_real_sheet`.
#[tokio::test]
#[ignore = "needs a real sheet and a service account key"]
async fn publishes_to_a_real_sheet() {
    let url = std::env::var("PQFLOW_TEST_PUBLISH_SHEET_URL").unwrap();
    let tab = format!("type = \"google_sheet\", url = \"{url}\", sheet = \"pqflow test\"");
    let (p, back) = (TempProject::new(), TempProject::new());
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n[models.m]\npublish = {{ {tab} }}\n"),
    );
    back.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\npets = {{ {tab} }}\n"),
    );
    // The second time has fewer rows, which must not leave some of the first.
    for count in [5, 2] {
        p.write(
            "models/m.sql",
            &format!(
                "SELECT value AS id, '=1+1' AS formula, '007' AS code, 1.5 AS amount, \
                 9007199254740993 AS large, true AS flag, CAST(NULL AS INT) AS nothing \
                 FROM generate_series(1, {count}) ORDER BY value"
            ),
        );
        let (cfg, dag) = load_project(p.path()).unwrap();
        runner::run_with(p.path(), &cfg, &dag, &RunOptions::default())
            .await
            .unwrap();
        let read = table(
            &ctx_for(&back).await,
            "SELECT id, formula, code, amount, large, flag, nothing FROM pets ORDER BY id",
        )
        .await;
        let wanted: Vec<Vec<String>> = (1..=count)
            .map(|id| {
                let id = id.to_string();
                [
                    &id,
                    "=1+1",
                    "007",
                    "1.5",
                    "9007199254740993",
                    "true",
                    "NULL",
                ]
                .map(str::to_string)
                .to_vec()
            })
            .collect();
        assert_eq!(read, wanted);
    }
}

#[tokio::test]
async fn a_sheet_is_fetched_only_by_commands_that_read_it() {
    let id = "lazy-sheet";
    let fake = one_tab(id, json!([["n"], [1]]));
    let p = project(
        id,
        "",
        &[
            ("unrelated", "SELECT 1 AS one"),
            ("v", "SELECT n FROM pets"),
        ],
    );
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\npets = {{ type = \"google_sheet\", url = \"https://docs.google.com/spreadsheets/d/{id}/edit\" }}\n\
             [models.v]\nmaterialized = \"view\"\n"
        ),
    );
    let (cfg, dag) = load_project(p.path()).unwrap();
    let only = |names: &[&str]| names.iter().map(|n| n.to_string()).collect();
    // Only selecting the view that reads the sheet fetches it.
    for (model, fetched) in [("unrelated", 0), ("v", 1)] {
        let options = RunOptions {
            selected: Some(&only(&[model])),
            ..RunOptions::default()
        };
        runner::run_with(p.path(), &cfg, &dag, &options)
            .await
            .unwrap();
        assert_eq!(fake.values_requests(), fetched, "{model}");
    }

    // The same for a table model.
    let id = "lazy-sheet-2";
    let fake = one_tab(id, json!([["n"], [1]]));
    let p = project(
        id,
        "",
        &[
            ("unrelated", "SELECT 1 AS one"),
            ("reader", "SELECT n FROM pets"),
        ],
    );
    let (cfg, dag) = load_project(p.path()).unwrap();
    let options = RunOptions {
        selected: Some(&only(&["unrelated"])),
        ..RunOptions::default()
    };
    runner::run_with(p.path(), &cfg, &dag, &options)
        .await
        .unwrap();
    runner::query(p.path(), &cfg, &dag, "SELECT * FROM unrelated")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(fake.targets().len(), 0);
    // A query that names it fetches it once.
    runner::query(p.path(), &cfg, &dag, "SELECT n FROM pets")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(fake.values_requests(), 1);
}
