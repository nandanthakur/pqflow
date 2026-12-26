use crate::common::{ids, write_events, TempProject};
use pqflow::internals::event::Events;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::state::STATE_FILE;
use pqflow::internals::vars;
use pqflow::internals::watch::{step_with, Snapshot};
use pqflow::internals::{catalog, compile, load_project, load_project_with};
use std::collections::BTreeSet;

fn args(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

fn toml(vars: &str) -> String {
    format!("output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n[vars]\n{vars}\n")
}

/// (id, day, country): ids 1 and 3 are US, 2 DE, 4 FR.
async fn project(vars: &str) -> TempProject {
    let project = TempProject::new();
    write_events(
        &project,
        &[(1, 1, "US"), (2, 2, "DE"), (3, 3, "US"), (4, 4, "FR")],
    )
    .await;
    project.write("pqflow.toml", &toml(vars));
    project
}

/// The tables built by a run with `--vars`, not counting views.
async fn built(project: &TempProject, cli: &[&str]) -> anyhow::Result<BTreeSet<String>> {
    let (cfg, dag) = load_project_with(project.path(), &args(cli), &Events::default())?;
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let stats = runner::run_with(project.path(), &cfg, &dag, &options).await?;
    Ok(stats
        .into_iter()
        .filter(|s| !s.view)
        .map(|s| s.name)
        .collect())
}

fn names(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|s| s.to_string()).collect()
}

async fn output_ids(project: &TempProject, model: &str) -> Vec<i64> {
    let out = project.path().join("out");
    let dir = out.join(model);
    ids(&if dir.is_dir() {
        dir
    } else {
        out.join(format!("{model}.parquet"))
    })
    .await
}

/// The first column of an ad-hoc query, as text.
async fn query(project: &TempProject, cli: &[&str], sql: &str) -> anyhow::Result<Vec<String>> {
    let (cfg, dag) = load_project_with(project.path(), &args(cli), &Events::default())?;
    let ctx = runner::context_with_models(project.path(), &cfg, &dag).await?;
    let batches = vars::plan_query(&ctx, sql, &cfg.resolved_vars)
        .await?
        .collect()
        .await?;
    let mut out = Vec::new();
    for batch in batches {
        let column = datafusion::arrow::util::display::array_value_to_string;
        for row in 0..batch.num_rows() {
            out.push(column(batch.column(0), row)?);
        }
    }
    Ok(out)
}

const BY_COUNTRY: &str = "SELECT id FROM events WHERE country = $country";

#[tokio::test]
async fn default_override_and_rebuild() {
    let p = project("country = \"US\"").await;
    p.write("models/us.sql", BY_COUNTRY);
    p.write("models/down.sql", "SELECT id FROM us");
    p.write("models/other.sql", "SELECT id FROM events");
    assert_eq!(
        built(&p, &[]).await.unwrap(),
        names(&["us", "down", "other"])
    );
    assert_eq!(output_ids(&p, "us").await, [1, 3]);
    // Same values: everything is skipped.
    assert!(built(&p, &[]).await.unwrap().is_empty());
    // A changed value rebuilds the model and downstream; the unrelated one stays.
    assert_eq!(
        built(&p, &["country=DE"]).await.unwrap(),
        names(&["us", "down"])
    );
    assert_eq!(output_ids(&p, "us").await, [2]);
    assert_eq!(output_ids(&p, "down").await, [2]);
    assert!(built(&p, &["country=DE"]).await.unwrap().is_empty());
    assert_eq!(
        built(&p, &["country=FR"]).await.unwrap(),
        names(&["us", "down"])
    );
}

#[tokio::test]
async fn an_unrelated_variable_leaves_models_skipped() {
    let p = project("country = \"US\"\nother = 1").await;
    p.write("models/us.sql", BY_COUNTRY);
    built(&p, &[]).await.unwrap();
    assert!(built(&p, &["other=2"]).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_cli_value_is_typed_by_its_default() {
    let p = project("n = 2").await;
    p.write("models/m.sql", "SELECT id FROM events LIMIT $n");
    let e = load_project_with(p.path(), &args(&["n=abc"]), &Events::default()).unwrap_err();
    assert!(format!("{e:#}").contains("n"), "{e:#}");
    let e = format!("{:#}", built(&p, &["n=abc"]).await.unwrap_err());
    assert!(e.contains("--vars n"), "{e}");
}

#[tokio::test]
async fn an_unknown_key_binds_as_a_string() {
    let p = project("").await;
    p.write(
        "models/m.sql",
        "SELECT id FROM events WHERE CAST(id AS VARCHAR) = $x",
    );
    built(&p, &["x=1"]).await.unwrap();
    assert_eq!(output_ids(&p, "m").await, [1]);
}

fn listing(project: &TempProject) -> Vec<(String, Vec<u8>)> {
    fn walk(dir: &std::path::Path, out: &mut Vec<(String, Vec<u8>)>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir).unwrap().flatten().collect();
        entries.sort_by_key(|e| e.path());
        for e in entries {
            let path = e.path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.push((path.display().to_string(), std::fs::read(&path).unwrap()));
            }
        }
    }
    let mut out = Vec::new();
    walk(&project.path().join("out"), &mut out);
    out
}

#[tokio::test]
async fn a_missing_variable_writes_and_removes_nothing() {
    let p = project("country = \"US\"").await;
    p.write("models/us.sql", BY_COUNTRY);
    built(&p, &[]).await.unwrap();
    p.write(
        "models/a_new.sql",
        "SELECT id FROM events WHERE id > $start",
    );
    p.write(
        "models/us.sql",
        "SELECT id FROM events WHERE country = 'DE'",
    );
    let before = listing(&p);
    assert!(before.iter().any(|(f, _)| f.ends_with(STATE_FILE)));
    let e = format!("{:#}", built(&p, &[]).await.unwrap_err());
    assert!(e.contains("model 'a_new'") && e.contains("$start"), "{e}");
    assert!(listing(&p) == before);
}

#[tokio::test]
async fn a_value_is_data_not_sql() {
    let p = project("").await;
    p.write(
        "models/m.sql",
        "SELECT id FROM events WHERE country = $note",
    );
    built(&p, &["note=it's; -- x"]).await.unwrap();
    assert!(output_ids(&p, "m").await.is_empty());
    let rows = query(
        &p,
        &["note=x' OR '1'='1"],
        "SELECT id FROM events WHERE country = $note",
    )
    .await
    .unwrap();
    assert!(rows.is_empty());
    let rows = query(
        &p,
        &["note=US"],
        "SELECT id FROM events WHERE country = $note ORDER BY id",
    )
    .await
    .unwrap();
    assert_eq!(rows, ["1", "3"]);
}

#[tokio::test]
async fn unused_and_invalid_cli_keys() {
    let p = project("country = \"US\"").await;
    p.write("models/us.sql", BY_COUNTRY);
    let (_, dag) = load_project(p.path()).unwrap();
    let cli = args(&["nope=1", "country=DE"]);
    assert_eq!(vars::unused_keys(&cli, &dag, None), ["nope"]);
    assert!(vars::unused_keys(&cli, &dag, Some("SELECT $nope")).is_empty());
    for (bad, key) in [
        (&["a=1", "a=2"][..], "a"),
        (&["=1"], "=1"),
        (&["Key=1"], ""),
        (&["1k=1"], "1k"),
    ] {
        let result = load_project_with(p.path(), &args(bad), &Events::default());
        if key.is_empty() {
            // `Key` is a valid identifier.
            assert!(result.is_ok());
        } else {
            let e = format!("{:#}", result.unwrap_err());
            assert!(e.contains(key), "{e}");
        }
    }
}

#[tokio::test]
async fn compile_binds_values_and_names_a_missing_one() {
    let p = project("country = \"US\"").await;
    p.write("models/us.sql", BY_COUNTRY);
    let (cfg, dag) =
        load_project_with(p.path(), &args(&["country=DE"]), &Events::default()).unwrap();
    let report = compile::compile(p.path(), &cfg, &dag, false).await.unwrap();
    assert!(report.text.contains("\"DE\""), "{}", report.text);
    assert!(!report.text.contains('$'), "{}", report.text);
    p.write(
        "models/needs.sql",
        "SELECT id FROM events WHERE id > $start",
    );
    let (cfg, dag) = load_project(p.path()).unwrap();
    let report = compile::compile(p.path(), &cfg, &dag, false).await.unwrap();
    assert_eq!(report.failed, 1);
    assert!(report.text.contains("model 'needs'") && report.text.contains("$start"));
}

#[tokio::test]
async fn a_table_reading_a_view_is_rebuilt_when_the_views_value_changes() {
    let p = project("country = \"US\"").await;
    p.write(
        "models/v.sql",
        &format!("-- pqflow: materialized=view\n{BY_COUNTRY}"),
    );
    p.write("models/t.sql", "SELECT id FROM v");
    built(&p, &[]).await.unwrap();
    assert_eq!(output_ids(&p, "t").await, [1, 3]);
    assert!(built(&p, &[]).await.unwrap().is_empty());
    assert_eq!(built(&p, &["country=FR"]).await.unwrap(), names(&["t"]));
    assert_eq!(output_ids(&p, "t").await, [4]);
}

const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";

#[tokio::test]
async fn an_incremental_model_restarts_when_its_value_changes() {
    let p = project("start = \"2026-01-03 00:00:00\"").await;
    p.write(
        "models/inc.sql",
        &format!("{INCREMENTAL}SELECT id, ts FROM events WHERE ts >= CAST($start AS TIMESTAMP)"),
    );
    built(&p, &[]).await.unwrap();
    assert_eq!(output_ids(&p, "inc").await, [3, 4]);
    built(&p, &["start=2026-01-01 00:00:00"]).await.unwrap();
    assert_eq!(output_ids(&p, "inc").await, [1, 2, 3, 4]);
}

#[tokio::test]
async fn an_incremental_model_downstream_of_a_rebuilt_table_restarts() {
    let p = project("min_id = 3").await;
    p.write(
        "models/t.sql",
        "SELECT id, ts FROM events WHERE id >= $min_id",
    );
    p.write(
        "models/inc.sql",
        &format!("{INCREMENTAL}SELECT id, ts FROM t"),
    );
    built(&p, &[]).await.unwrap();
    assert_eq!(output_ids(&p, "inc").await, [3, 4]);
    assert_eq!(
        built(&p, &["min_id=1"]).await.unwrap(),
        names(&["t", "inc"])
    );
    assert_eq!(output_ids(&p, "inc").await, [1, 2, 3, 4]);
}

/// The table and its reader are built by different runs, as when the first one fails or
/// selects only the table.
#[tokio::test]
async fn an_incremental_model_restarts_in_the_run_after_the_table_it_reads() {
    let p = project("min_id = 3").await;
    p.write(
        "models/t.sql",
        "SELECT id, ts FROM events WHERE id >= $min_id",
    );
    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT id, ts FROM t",
    );
    p.write(
        "models/inc.sql",
        &format!("{INCREMENTAL}SELECT id, ts FROM v"),
    );
    built(&p, &[]).await.unwrap();

    let (cfg, dag) = load_project_with(p.path(), &args(&["min_id=1"]), &Events::default()).unwrap();
    let only_t = names(&["t"]);
    let options = RunOptions {
        selected: Some(&only_t),
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    runner::run_with(p.path(), &cfg, &dag, &options)
        .await
        .unwrap();
    assert_eq!(built(&p, &["min_id=1"]).await.unwrap(), names(&["inc"]));
    assert_eq!(output_ids(&p, "inc").await, [1, 2, 3, 4]);
    // Once is enough.
    assert_eq!(built(&p, &["min_id=1"]).await.unwrap(), names(&[]));
}

#[tokio::test]
async fn a_toml_date_is_rejected_and_names_the_key() {
    let p = project("start = 2026-01-01").await;
    p.write("models/m.sql", "SELECT 1 AS a");
    let e = format!("{:#}", load_project(p.path()).unwrap_err());
    assert!(e.contains("start") && e.contains("quotes"), "{e}");
}

#[tokio::test]
async fn an_ad_hoc_query_binds_variables() {
    let p = project("").await;
    p.write("models/m.sql", "SELECT 1 AS a");
    assert_eq!(query(&p, &["k=v"], "SELECT $k AS v").await.unwrap(), ["v"]);
    let e = format!("{:#}", query(&p, &[], "SELECT $k").await.unwrap_err());
    assert!(e.contains("$k"), "{e}");
}

#[tokio::test]
async fn a_view_in_test_is_bound() {
    let p = project("country = \"US\"").await;
    p.write(
        "pqflow.toml",
        &format!(
            "{}[tests.v]\nid = [\"not_null\"]\n",
            toml("country = \"US\"")
        ),
    );
    p.write(
        "models/v.sql",
        &format!("-- pqflow: materialized=view\n{BY_COUNTRY}"),
    );
    let (cfg, dag) =
        load_project_with(p.path(), &args(&["country=DE"]), &Events::default()).unwrap();
    let outcomes = pqflow::internals::checks::run(p.path(), &cfg, &dag)
        .await
        .unwrap();
    assert!(outcomes.iter().all(|o| o.passed()));
    let (cfg, dag) = load_project_with(p.path(), &[], &Events::default()).unwrap();
    assert!(pqflow::internals::checks::run(p.path(), &cfg, &dag)
        .await
        .is_ok());
}

#[tokio::test]
async fn a_metric_over_a_view_without_a_value_fails_and_dollar_is_rejected() {
    let p = project("").await;
    p.write(
        "pqflow.toml",
        &format!(
            "{}[metrics.n]\ntable = \"v\"\nexpression = \"COUNT(*)\"\n",
            toml("")
        ),
    );
    p.write(
        "models/v.sql",
        &format!("-- pqflow: materialized=view\n{BY_COUNTRY}"),
    );
    let (cfg, dag) = load_project(p.path()).unwrap();
    let e = format!(
        "{:#}",
        pqflow::internals::metrics::run(p.path(), &cfg, &dag, "n", &[])
            .await
            .unwrap_err()
    );
    assert!(e.contains("model 'v'") && e.contains("$country"), "{e}");
    p.write(
        "pqflow.toml",
        &format!(
            "{}[metrics.n]\ntable = \"v\"\nexpression = \"SUM($x)\"\n",
            toml("")
        ),
    );
    let e = format!("{:#}", load_project(p.path()).unwrap_err());
    assert!(e.contains("do not take variables"), "{e}");
}

#[tokio::test]
async fn a_metric_over_a_built_table_needs_no_value() {
    let p = project("").await;
    p.write(
        "pqflow.toml",
        &format!(
            "{}[metrics.n]\ntable = \"orders_by_country\"\nexpression = \"COUNT(*)\"\n",
            toml("")
        ),
    );
    p.write("models/orders_by_country.sql", BY_COUNTRY);
    built(&p, &["country=DE"]).await.unwrap();
    let (cfg, dag) = load_project(p.path()).unwrap();
    pqflow::internals::metrics::run(p.path(), &cfg, &dag, "n", &[])
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let sql = pqflow::internals::metrics::sql(
        "n",
        pqflow::internals::metrics::lookup(&cfg, "n").unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(query(&p, &[], &sql).await.unwrap(), ["1"]);
}

#[tokio::test]
async fn a_metric_over_a_built_incremental_model_needs_no_value() {
    let p = project("").await;
    p.write(
        "pqflow.toml",
        &format!(
            "{}[metrics.n]\ntable = \"inc\"\nexpression = \"COUNT(*)\"\n",
            toml("")
        ),
    );
    p.write(
        "models/inc.sql",
        &format!("{INCREMENTAL}SELECT id, ts FROM events WHERE country = $country"),
    );
    built(&p, &["country=DE"]).await.unwrap();
    let (cfg, dag) = load_project(p.path()).unwrap();
    pqflow::internals::metrics::run(p.path(), &cfg, &dag, "n", &[])
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let sql = pqflow::internals::metrics::sql(
        "n",
        pqflow::internals::metrics::lookup(&cfg, "n").unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(query(&p, &[], &sql).await.unwrap(), ["1"]);
}

#[tokio::test]
async fn the_catalog_lists_vars_and_variables() {
    let p = project("country = \"US\"\nn = 3\nflag = true").await;
    p.write("models/us.sql", BY_COUNTRY);
    p.write("models/plain.sql", "SELECT id FROM events");
    let (cfg, dag) = load_project(p.path()).unwrap();
    let json = catalog::to_json(&catalog::catalog(p.path(), &cfg, &dag).await.unwrap()).unwrap();
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(
        json["vars"],
        serde_json::json!([
            {"name": "country", "default": "US"},
            {"name": "flag", "default": true},
            {"name": "n", "default": 3},
        ])
    );
    let models = json["models"].as_array().unwrap();
    let variables =
        |name: &str| models.iter().find(|m| m["name"] == name).unwrap()["variables"].clone();
    assert_eq!(variables("us"), serde_json::json!(["country"]));
    assert_eq!(variables("plain"), serde_json::json!([]));
}

#[tokio::test]
async fn limit_binds_an_integer_and_rejects_text() {
    let p = project("n = 3").await;
    p.write("models/m.sql", "SELECT id FROM events LIMIT $n");
    built(&p, &[]).await.unwrap();
    assert_eq!(output_ids(&p, "m").await.len(), 3);
    p.write("pqflow.toml", &toml("n = \"3\""));
    let e = format!("{:#}", built(&p, &[]).await.unwrap_err());
    assert!(e.contains("'m'"), "{e}");
}

#[tokio::test]
async fn positional_placeholders_are_rejected() {
    let p = project("").await;
    p.write("models/m.sql", "SELECT id FROM events WHERE id = $1");
    let e = format!("{:#}", load_project(p.path()).unwrap_err());
    assert!(
        e.contains("positional placeholders are not supported") && e.contains("'m'"),
        "{e}"
    );
}

#[tokio::test]
async fn placeholders_do_not_change_the_dag() {
    let with = project("country = \"US\"").await;
    with.write(
        "models/a.sql",
        "SELECT id FROM events WHERE country = $country",
    );
    with.write("models/b.sql", "SELECT id FROM a");
    let without = project("").await;
    without.write("models/a.sql", "SELECT id FROM events WHERE country = 'US'");
    without.write("models/b.sql", "SELECT id FROM a");
    let (_, d1) = load_project(with.path()).unwrap();
    let (_, d2) = load_project(without.path()).unwrap();
    assert_eq!(runner::render_dag(&d1), runner::render_dag(&d2));
}

#[tokio::test]
async fn a_text_value_against_a_timestamp_column() {
    let p = project("start = \"2026-01-03 00:00:00\"").await;
    p.write("models/m.sql", "SELECT id FROM events WHERE ts >= $start");
    built(&p, &[]).await.unwrap();
    assert_eq!(output_ids(&p, "m").await, [3, 4]);
}

#[tokio::test]
async fn watch_keeps_the_cli_value_over_changed_defaults() {
    let p = project("country = \"US\"\nother = \"a\"").await;
    p.write("models/us.sql", BY_COUNTRY);
    let cli = args(&["country=DE"]);
    let (snap, ran) = step_with(
        p.path(),
        &Snapshot::new(),
        0,
        false,
        &cli,
        &Events::default(),
    )
    .await;
    ran.unwrap().unwrap();
    assert_eq!(output_ids(&p, "us").await, [2]);
    p.write("pqflow.toml", &toml("country = \"FR\"\nother = \"b\""));
    p.write("models/us.sql", &format!("{BY_COUNTRY} OR id = 1"));
    let (_, ran) = step_with(p.path(), &snap, 0, false, &cli, &Events::default()).await;
    ran.unwrap().unwrap();
    assert_eq!(output_ids(&p, "us").await, [1, 2]);
}

#[tokio::test]
async fn test_on_a_view_reading_a_view_names_the_missing_variable() {
    let p = project("").await;
    p.write(
        "pqflow.toml",
        &format!("{}[tests.outer]\nid = [\"not_null\"]\n", toml("")),
    );
    p.write(
        "models/inner.sql",
        &format!("-- pqflow: materialized=view\n{BY_COUNTRY}"),
    );
    p.write(
        "models/outer.sql",
        "-- pqflow: materialized=view\nSELECT id FROM inner",
    );
    let (cfg, dag) = load_project(p.path()).unwrap();
    let e = format!(
        "{:#}",
        pqflow::internals::checks::run(p.path(), &cfg, &dag)
            .await
            .unwrap_err()
    );
    assert!(e.contains("model 'inner'") && e.contains("$country"), "{e}");
}

#[tokio::test]
async fn watch_rejects_bad_cli_values_before_watching() {
    let p = project("n = 1").await;
    p.write("models/m.sql", "SELECT id FROM events LIMIT $n");
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .args([
            "--project",
            p.path().to_str().unwrap(),
            "run",
            "--watch",
            "--vars",
            "n=abc",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--vars n"));
}
