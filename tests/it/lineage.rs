use crate::common::{write_events, Row, TempProject};
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::load_project;
use pqflow::internals::runner::{self, RunOptions};
use serde_json::{json, Value};

const ROWS: [Row; 3] = [(1, 1, "SE"), (2, 2, "SE"), (3, 3, "DK")];

async fn project(models: &[(&str, &str)]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\nother = \"data/events.parquet\"\n",
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    write_events(&project, &ROWS).await;
    project
}

async fn render(project: &TempProject) -> String {
    let (cfg, dag) = load_project(project.path()).unwrap();
    to_json(&catalog(project.path(), &cfg, &dag).await.unwrap()).unwrap()
}

async fn doc(project: &TempProject) -> Value {
    serde_json::from_str(&render(project).await).unwrap()
}

fn column(doc: &Value, model: &str, column: &str) -> Value {
    let m = doc["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == model)
        .unwrap();
    m["columns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == column)
        .unwrap()
        .clone()
}

fn reads(c: &Value) -> Value {
    assert_eq!(c["lineage_reason"], Value::Null, "{c}");
    c["lineage"].clone()
}

fn ev(column: &str) -> Value {
    json!({"table": "events", "column": column})
}

#[tokio::test]
async fn rename_lists_its_input() {
    let p = project(&[("m", "SELECT id AS event_id FROM events")]).await;
    let d = doc(&p).await;
    assert_eq!(reads(&column(&d, "m", "event_id")), json!([ev("id")]));
}

#[tokio::test]
async fn expressions_list_every_input() {
    let p = project(&[(
        "m",
        "SELECT id + ts_day AS total, COALESCE(country, label) AS k FROM (SELECT id, 1 AS ts_day, country, country AS label FROM events) AS s",
    )])
    .await;
    let d = doc(&p).await;
    assert_eq!(
        reads(&column(&d, "m", "total")),
        json!([ev("id")]),
        "a literal adds nothing"
    );
    assert_eq!(reads(&column(&d, "m", "k")), json!([ev("country")]));

    let p = project(&[("m", "SELECT id + CAST(ts AS BIGINT) AS t, COALESCE(country, CAST(id AS VARCHAR)) AS k FROM events")]).await;
    let d = doc(&p).await;
    assert_eq!(reads(&column(&d, "m", "t")), json!([ev("id"), ev("ts")]));
    assert_eq!(
        reads(&column(&d, "m", "k")),
        json!([ev("country"), ev("id")])
    );
}

#[tokio::test]
async fn join_columns_name_their_own_table() {
    let p = project(&[(
        "m",
        "SELECT a.id AS l, b.country AS r, COALESCE(a.id, b.id) AS k FROM events a JOIN other b ON a.ts = b.ts",
    )])
    .await;
    let d = doc(&p).await;
    assert_eq!(reads(&column(&d, "m", "l")), json!([ev("id")]));
    assert_eq!(
        reads(&column(&d, "m", "r")),
        json!([{"table": "other", "column": "country"}])
    );
    let k = reads(&column(&d, "m", "k"));
    assert_eq!(k, json!([ev("id"), {"table": "other", "column": "id"}]));
    assert!(!k.to_string().contains(r#""column":"ts""#));
}

#[tokio::test]
async fn group_by_lists_key_and_aggregate_input() {
    let p = project(&[(
        "m",
        "SELECT SUM(id) AS s, country, COUNT(*) AS n FROM events GROUP BY country",
    )])
    .await;
    let d = doc(&p).await;
    assert_eq!(reads(&column(&d, "m", "s")), json!([ev("id")]));
    assert_eq!(reads(&column(&d, "m", "country")), json!([ev("country")]));
    assert_eq!(reads(&column(&d, "m", "n")), json!([]));
}

#[tokio::test]
async fn window_lists_arguments_partition_and_order() {
    let p = project(&[(
        "m",
        "SELECT SUM(id) OVER (PARTITION BY country ORDER BY ts) AS w, ROW_NUMBER() OVER () AS rn, id FROM events",
    )])
    .await;
    let d = doc(&p).await;
    assert_eq!(
        reads(&column(&d, "m", "w")),
        json!([ev("country"), ev("id"), ev("ts")])
    );
    assert_eq!(reads(&column(&d, "m", "rn")), json!([]));
    assert_eq!(reads(&column(&d, "m", "id")), json!([ev("id")]));
}

#[tokio::test]
async fn star_lists_each_column_under_its_own_name() {
    let p = project(&[("m", "SELECT * FROM events")]).await;
    let d = doc(&p).await;
    for c in ["id", "ts", "country"] {
        assert_eq!(reads(&column(&d, "m", c)), json!([ev(c)]));
    }
}

#[tokio::test]
async fn union_lists_every_branch() {
    let p = project(&[(
        "m",
        "SELECT id AS x FROM events UNION ALL SELECT CAST(ts AS BIGINT) FROM other",
    )])
    .await;
    let d = doc(&p).await;
    assert_eq!(
        reads(&column(&d, "m", "x")),
        json!([ev("id"), {"table": "other", "column": "ts"}])
    );
}

#[tokio::test]
async fn literal_column_is_empty_not_unknown() {
    let p = project(&[("m", "SELECT 1 AS k FROM events")]).await;
    let d = doc(&p).await;
    let c = column(&d, "m", "k");
    assert_eq!(c["lineage"], json!([]));
    assert_eq!(c["lineage_reason"], Value::Null);
}

#[tokio::test]
async fn model_reading_a_view_names_the_view() {
    let p = project(&[
        (
            "v",
            "-- pqflow: materialized=view\nSELECT id AS vid FROM events",
        ),
        ("w", "SELECT vid AS wid FROM v"),
    ])
    .await;
    let d = doc(&p).await;
    assert_eq!(
        reads(&column(&d, "w", "wid")),
        json!([{"table": "v", "column": "vid"}])
    );
    assert_eq!(reads(&column(&d, "v", "vid")), json!([ev("id")]));
}

#[tokio::test]
async fn scalar_subquery_is_null_and_others_survive() {
    let p = project(&[(
        "m",
        "SELECT (SELECT max(id) FROM events) AS mx, id FROM events",
    )])
    .await;
    let d = doc(&p).await;
    let mx = column(&d, "m", "mx");
    assert_eq!(mx["lineage"], Value::Null);
    let why = mx["lineage_reason"].as_str().unwrap();
    assert!(why.contains("subquery") && !why.contains('\n'), "{why}");
    assert_eq!(reads(&column(&d, "m", "id")), json!([ev("id")]));
}

#[tokio::test]
async fn built_model_matches_unbuilt() {
    let p = project(&[
        ("a", "SELECT id AS x, country FROM events"),
        ("b", "SELECT SUM(x) AS s FROM a"),
    ])
    .await;
    let before = doc(&p).await;
    let (cfg, dag) = load_project(p.path()).unwrap();
    runner::run_with(p.path(), &cfg, &dag, &RunOptions::default())
        .await
        .unwrap();
    let after = doc(&p).await;
    assert_eq!(after["models"][0]["built"], true);
    for (m, c) in [("a", "x"), ("a", "country"), ("b", "s")] {
        assert_eq!(
            column(&before, m, c)["lineage"],
            column(&after, m, c)["lineage"]
        );
    }
    assert_eq!(
        reads(&column(&after, "b", "s")),
        json!([{"table": "a", "column": "x"}])
    );
}

#[tokio::test]
async fn unplannable_unbuilt_model_has_no_columns() {
    let p = project(&[("m", "SELECT nope FROM events")]).await;
    let d = doc(&p).await;
    let m = &d["models"][0];
    assert_eq!(m["columns"], Value::Null);
    assert!(m["reason"].is_string());
    assert!(!m.to_string().contains("lineage"));
}

#[tokio::test]
async fn built_model_whose_sql_no_longer_plans_keeps_columns() {
    let p = project(&[("m", "SELECT id FROM events")]).await;
    let (cfg, dag) = load_project(p.path()).unwrap();
    runner::run_with(p.path(), &cfg, &dag, &RunOptions::default())
        .await
        .unwrap();
    p.write("models/m.sql", "SELECT id FROM events WHERE nope = 1");
    let d = doc(&p).await;
    let c = column(&d, "m", "id");
    assert_eq!(c["lineage"], Value::Null);
    assert!(c["lineage_reason"]
        .as_str()
        .unwrap()
        .starts_with("model SQL does not plan: "));
    assert_eq!(d["models"][0]["reason"], Value::Null);
}

#[tokio::test]
async fn output_is_identical_between_runs() {
    let p = project(&[(
        "m",
        "SELECT id + CAST(ts AS BIGINT) AS t, country FROM events",
    )])
    .await;
    assert_eq!(render(&p).await, render(&p).await);
}

#[tokio::test]
async fn partitioned_model_follows_columns_by_name() {
    let p = project(&[(
        "m",
        "-- pqflow: partition_by=country\nSELECT country, id AS event_id FROM events",
    )])
    .await;
    let (cfg, dag) = load_project(p.path()).unwrap();
    runner::run_with(p.path(), &cfg, &dag, &RunOptions::default())
        .await
        .unwrap();
    let d = doc(&p).await;
    let names: Vec<&str> = d["models"][0]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["event_id", "country"]);
    assert_eq!(reads(&column(&d, "m", "country")), json!([ev("country")]));
    assert_eq!(reads(&column(&d, "m", "event_id")), json!([ev("id")]));
}

#[tokio::test]
async fn using_join_key_lists_both_sides() {
    let p = project(&[
        ("f", "SELECT id FROM events a FULL JOIN other b USING (id)"),
        ("s", "SELECT * FROM events a JOIN other b USING (id)"),
    ])
    .await;
    let d = doc(&p).await;
    let both = json!([ev("id"), {"table": "other", "column": "id"}]);
    assert_eq!(reads(&column(&d, "f", "id")), both);
    assert_eq!(reads(&column(&d, "s", "id")), both);
    assert_eq!(
        column(&d, "s", "country")["lineage_reason"],
        "duplicate column name 'country'"
    );
}

#[tokio::test]
async fn duplicate_output_names_are_null_with_a_reason() {
    let p = project(&[(
        "m",
        "SELECT a.id, b.id, a.country AS c FROM events a JOIN other b ON a.ts = b.ts",
    )])
    .await;
    let d = doc(&p).await;
    let id = column(&d, "m", "id");
    assert_eq!(id["lineage"], Value::Null);
    assert_eq!(id["lineage_reason"], "duplicate column name 'id'");
    assert_eq!(reads(&column(&d, "m", "c")), json!([ev("country")]));
}
