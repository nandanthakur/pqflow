use crate::common::{write_events, Row, TempProject};
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, metrics};
use serde_json::{json, Value};
use std::path::Path;

const ROWS: [Row; 3] = [(1, 1, "SE"), (2, 2, "SE"), (3, 3, "DK")];

async fn project(config: &str, models: &[(&str, &str)]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n{config}"),
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    write_events(&project, &ROWS).await;
    project
}

async fn build(project: &TempProject) {
    let (cfg, dag) = load_project(project.path()).unwrap();
    runner::run_with(project.path(), &cfg, &dag, &RunOptions::default())
        .await
        .unwrap();
}

async fn render(project: &TempProject) -> String {
    let (cfg, dag) = load_project(project.path()).unwrap();
    to_json(&catalog(project.path(), &cfg, &dag).await.unwrap()).unwrap()
}

async fn json(project: &TempProject) -> Value {
    serde_json::from_str(&render(project).await).unwrap()
}

fn model<'a>(doc: &'a Value, name: &str) -> &'a Value {
    doc["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == name)
        .unwrap()
}

fn cols(entry: &Value) -> Vec<(String, String)> {
    entry["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c["name"].as_str().unwrap().to_string(),
                c["type"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

fn files(dir: &Path) -> Vec<String> {
    fn walk(dir: &Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for e in entries {
            let p = e.unwrap().path();
            out.push(p.display().to_string());
            walk(&p, out);
        }
    }
    let mut out = Vec::new();
    walk(dir, &mut out);
    out.sort();
    out
}

fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
    list.iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect()
}

#[tokio::test]
async fn built_table_reports_output_columns() {
    let p = project("", &[("all_events", "SELECT id, country FROM events")]).await;
    build(&p).await;
    let doc = json(&p).await;
    let m = model(&doc, "all_events");
    assert_eq!(m["built"], true);
    assert_eq!(m["reason"], Value::Null);
    assert_eq!(cols(m), pairs(&[("id", "Int64"), ("country", "Utf8View")]));
    assert_eq!(m["settings"]["materialized"], "table");
    assert_eq!(m["settings"]["partition_by"], Value::Null);
    assert!(m["output"]
        .as_str()
        .unwrap()
        .ends_with("all_events.parquet"));
}

#[tokio::test]
async fn text_partition_column_is_last() {
    let p = project(
        "",
        &[(
            "by_country",
            "-- pqflow: partition_by=country\nSELECT id, country FROM events",
        )],
    )
    .await;
    build(&p).await;
    let doc = json(&p).await;
    let m = model(&doc, "by_country");
    assert_eq!(m["built"], true);
    assert_eq!(cols(m), pairs(&[("id", "Int64"), ("country", "Utf8")]));
    assert_eq!(m["settings"]["partition_by"][0], "country");
}

#[tokio::test]
async fn built_incremental_reads_its_output() {
    let p = project(
        "[models.inc]\nlookback = \"3 days\"\n",
        &[(
            "inc",
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n-- pqflow: partition_by=day\nSELECT id, ts, CAST(ts AS DATE) AS day FROM events",
        )],
    )
    .await;
    build(&p).await;
    let doc = json(&p).await;
    let m = model(&doc, "inc");
    assert_eq!(m["built"], true);
    assert_eq!(m["settings"]["materialized"], "incremental");
    assert_eq!(m["settings"]["updated_at"], "ts");
    assert_eq!(m["settings"]["lookback"], 3);
    assert_eq!(cols(m)[0], ("id".to_string(), "Int64".to_string()));
}

#[tokio::test]
async fn unbuilt_chain_is_planned_in_run_order() {
    let p = project(
        "",
        &[
            ("a", "SELECT id, country FROM events"),
            ("b", "SELECT id FROM a"),
        ],
    )
    .await;
    let doc = json(&p).await;
    for name in ["a", "b"] {
        assert_eq!(model(&doc, name)["built"], false);
        assert_eq!(model(&doc, name)["reason"], Value::Null);
    }
    assert_eq!(cols(model(&doc, "b")), pairs(&[("id", "Int64")]));
    assert_eq!(model(&doc, "b")["reads"]["models"][0], "a");
}

#[tokio::test]
async fn view_ignores_stale_output() {
    let p = project(
        "",
        &[("v", "-- pqflow: materialized=view\nSELECT id FROM events")],
    )
    .await;
    std::fs::create_dir_all(p.path().join("out")).unwrap();
    let ctx = datafusion::prelude::SessionContext::new();
    ctx.sql(&format!(
        "COPY (SELECT 'x' AS other) TO '{}' STORED AS PARQUET",
        p.path().join("out/v.parquet").display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    let doc = json(&p).await;
    let m = model(&doc, "v");
    assert_eq!(m["built"], false);
    assert_eq!(m["output"], Value::Null);
    assert_eq!(cols(m), pairs(&[("id", "Int64")]));
}

#[tokio::test]
async fn unplannable_model_is_listed_with_a_reason() {
    let p = project(
        "",
        &[
            ("bad", "SELECT nope FROM events"),
            ("good", "SELECT id FROM events"),
        ],
    )
    .await;
    let doc = json(&p).await;
    let bad = model(&doc, "bad");
    assert_eq!(bad["columns"], Value::Null);
    assert!(bad["reason"].as_str().unwrap().contains("bad"));
    assert!(!bad["reason"].as_str().unwrap().contains('\n'));
    assert_eq!(model(&doc, "good")["reason"], Value::Null);
}

#[tokio::test]
async fn missing_source_is_listed_and_breaks_its_readers() {
    let p = project("", &[("m", "SELECT id FROM events")]).await;
    std::fs::remove_file(p.path().join("data/events.parquet")).unwrap();
    let doc = json(&p).await;
    let s = &doc["sources"][0];
    assert_eq!(s["exists"], false);
    assert_eq!(s["columns"], Value::Null);
    assert_eq!(s["reason"], Value::Null);
    let m = model(&doc, "m");
    assert_eq!(m["columns"], Value::Null);
    assert!(m["reason"].is_string());
}

#[tokio::test]
async fn source_columns_come_from_the_file() {
    let p = project("", &[]).await;
    let doc = json(&p).await;
    let s = &doc["sources"][0];
    assert_eq!(s["exists"], true);
    assert_eq!(s["name"], "events");
    assert_eq!(cols(s)[0], ("id".to_string(), "Int64".to_string()));
    assert_eq!(s["columns"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn checks_are_listed_not_run() {
    let p = project(
        "[tests.events]\nid = [\"unique\"]\ncountry = [\"not_null\", { accepted_values = [\"SE\", \"DK\"] }]\n\
         [tests.m]\nid = [\"not_null\"]\n",
        &[("m", "SELECT NULL AS id FROM events")],
    )
    .await;
    let doc = json(&p).await;
    let ev = &doc["sources"][0]["tests"];
    assert_eq!(ev[0]["column"], "country");
    assert_eq!(ev[0]["checks"][0]["kind"], "not_null");
    assert_eq!(ev[0]["checks"][1]["kind"], "accepted_values");
    assert_eq!(ev[0]["checks"][1]["values"][1], "DK");
    assert_eq!(ev[1]["column"], "id");
    assert_eq!(ev[1]["checks"][0]["kind"], "unique");
    // The not_null check on `m` would fail if run; it is only listed.
    assert_eq!(
        model(&doc, "m")["tests"][0]["checks"][0]["kind"],
        "not_null"
    );
}

#[tokio::test]
async fn output_is_sorted_and_deterministic() {
    let p = project(
        "",
        &[
            ("zeta", "SELECT id FROM events"),
            ("alpha", "SELECT id FROM zeta"),
        ],
    )
    .await;
    let first = render(&p).await;
    assert_eq!(first, render(&p).await);
    let doc: Value = serde_json::from_str(&first).unwrap();
    let names: Vec<&str> = doc["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["alpha", "zeta"]);
}

#[tokio::test]
async fn catalog_writes_nothing() {
    let p = project("", &[("m", "SELECT id FROM events")]).await;
    let out = p.path().join("out");
    let state = p.path().join("out/.pqflow-state.toml");
    let before = (files(&out), std::fs::read(&state).ok());
    render(&p).await;
    assert_eq!((files(&out), std::fs::read(&state).ok()), before);
    assert!(!state.exists());

    build(&p).await;
    let before = (files(&out), std::fs::read(&state).ok());
    render(&p).await;
    assert_eq!((files(&out), std::fs::read(&state).ok()), before);
}

#[tokio::test]
async fn load_errors_match_load_project() {
    let p = project("", &[("m", "SELECT id FROM events")]).await;
    p.write("pqflow.toml", "not valid [[[");
    let expected = format!("Error: {:?}\n", load_project(p.path()).unwrap_err());
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .args(["--project", p.path().to_str().unwrap(), "catalog"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(expected.lines().next().unwrap()),
        "{stderr}"
    );
}

#[tokio::test]
async fn cli_prints_json() {
    let p = project("", &[("m", "SELECT id FROM events")]).await;
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .args(["--project", p.path().to_str().unwrap(), "catalog"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
    // The substrait feature turns on serde_json's `preserve_order`, so sort.
    let mut keys: Vec<&String> = doc.as_object().unwrap().keys().collect();
    keys.sort();
    assert_eq!(keys, ["data_tests", "metrics", "models", "sources", "vars"]);
}

#[tokio::test]
async fn metrics_are_sorted_with_their_ungrouped_sql() {
    let p = project(
        "[metrics.zeta]\ntable = \"events\"\nexpression = \"COUNT(*)\"\ndimensions = [\"country\"]\n\
         [metrics.alpha]\ntable = \"events\"\nexpression = \"SUM(id)\"\ndimensions = [\"country\", \"ts\"]\n",
        &[],
    )
    .await;
    let first = render(&p).await;
    assert_eq!(first, render(&p).await);
    let doc: Value = serde_json::from_str(&first).unwrap();
    let entries = doc["metrics"].as_array().unwrap();
    let names: Vec<&str> = entries
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["alpha", "zeta"]);

    let (cfg, _) = load_project(p.path()).unwrap();
    for m in entries {
        let name = m["name"].as_str().unwrap();
        let metric = metrics::lookup(&cfg, name).unwrap();
        assert_eq!(m["table"], metric.table.as_deref().unwrap());
        assert_eq!(m["expression"], metric.expression.as_deref().unwrap());
        assert_eq!(m["dimensions"], json!(metric.dimensions));
        let expected = metrics::sql(name, metric, &[]).unwrap();
        assert_eq!(m["sql"], expected.as_str());
    }
    assert_eq!(
        entries[0]["sql"],
        "SELECT SUM(id) AS \"alpha\" FROM \"events\""
    );
}

#[tokio::test]
async fn metric_without_dimensions_lists_an_empty_array() {
    let p = project(
        "[metrics.total]\ntable = \"events\"\nexpression = \"COUNT(*)\"\n",
        &[],
    )
    .await;
    let doc = json(&p).await;
    assert_eq!(doc["metrics"][0]["dimensions"], json!([]));
}

#[tokio::test]
async fn no_metrics_lists_an_empty_array() {
    let p = project("", &[("m", "SELECT id FROM events")]).await;
    let doc = json(&p).await;
    assert_eq!(doc["metrics"], json!([]));
}

#[tokio::test]
async fn metrics_write_nothing() {
    let p = project(
        "[metrics.total]\ntable = \"events\"\nexpression = \"COUNT(*)\"\n",
        &[("m", "SELECT id FROM events")],
    )
    .await;
    let before = files(p.path());
    render(&p).await;
    assert_eq!(files(p.path()), before);
    assert!(!p.path().join("out/.pqflow-state.toml").exists());
}

#[tokio::test]
async fn relationships_and_severity_are_listed() {
    let p = project(
        "[tests.events]\nid = [{ relationships = { table = \"m\", column = \"id\" } }, \
         { check = \"unique\", severity = \"warn\" }, { check = \"not_null\", severity = \"error\" }]\n",
        &[("m", "SELECT id FROM events")],
    )
    .await;
    let doc = json(&p).await;
    let checks = &doc["sources"][0]["tests"][0]["checks"];
    assert_eq!(
        checks[0],
        serde_json::json!({"kind": "relationships", "table": "m", "column": "id"})
    );
    assert_eq!(
        checks[1],
        serde_json::json!({"kind": "unique", "severity": "warn"})
    );
    assert_eq!(checks[2], serde_json::json!({"kind": "not_null"}));
}
