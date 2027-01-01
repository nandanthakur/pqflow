//! `full_refresh = false`: a model that keeps its rows when the others are rebuilt, as its source
//! may not have them any more.

use crate::changed_sql::run;
use crate::common::TempProject;
use crate::merge::dag_error;
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::{load_project, Work};

const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=day\n";
const KEEP: &str = "-- pqflow: full_refresh=false\n";
const SELECT: &str = "SELECT id, day FROM orders";
const FULL: &[&str] = &["--full-refresh"];
const NONE: [String; 0] = [];
const LEFT_ALONE: &str = "--full-refresh leaves model 'm' as it is, because of full_refresh = \
                          false: it gets an ordinary run";

/// A project with the source `orders` of one row for each day, whose id is the day.
fn project(models: &[(&str, &str)], days: &[u32]) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    config(&p, "");
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    orders(&p, days);
    p
}

fn config(p: &TempProject, more: &str) {
    let text = "output_dir = \"out\"\n[sources]\norders = \"data/orders.csv\"\n\
                [vars]\nfactor = \"1\"\n";
    p.write("pqflow.toml", &format!("{text}{more}"));
}

fn orders(p: &TempProject, days: &[u32]) {
    let row = |day: &u32| format!("{day},2026-03-{day:02}\n");
    let rows: String = days.iter().map(row).collect();
    p.write("data/orders.csv", &format!("id,day\n{rows}"));
}

fn model(header: &str) -> String {
    format!("{INCREMENTAL}{KEEP}{header}{SELECT}")
}

fn warnings(p: &TempProject, args: &[&str]) -> Vec<String> {
    let (ok, warnings, stderr) = run(p, args);
    assert!(ok, "{stderr}");
    warnings
}

fn error(p: &TempProject, args: &[&str]) -> String {
    let (ok, _, stderr) = run(p, args);
    assert!(!ok, "{stderr}");
    stderr
}

async fn ids(p: &TempProject, model: &str) -> Vec<String> {
    let ctx = SessionContext::new();
    let dir = format!("{}/", p.path().join("out").join(model).display());
    let df = ctx.read_parquet(dir, ParquetReadOptions::default()).await;
    ctx.register_table("t", df.unwrap().into_view()).unwrap();
    let sql = "SELECT CAST(id AS TEXT) AS id FROM t ORDER BY id";
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches);
    let text = text.unwrap().to_string();
    let lines = text.lines().skip(3).filter(|l| l.starts_with("| "));
    lines
        .map(|l| l.trim_matches(['|', ' ']).to_string())
        .collect()
}

/// The case of issue 372, for each way in which a model can keep rows.
#[tokio::test]
async fn it_keeps_the_rows_that_the_source_has_forgotten() {
    for header in [
        "",
        "-- pqflow: unique_key=id\n",
        "-- pqflow: unique_key=id\n-- pqflow: keep_history=true\n",
    ] {
        let other = format!("{INCREMENTAL}{SELECT}");
        let p = project(&[("m", &model(header)), ("other", &other)], &[1, 2]);
        assert_eq!(warnings(&p, &[]), NONE, "{header}");
        orders(&p, &[5]);
        assert_eq!(warnings(&p, FULL), [LEFT_ALONE], "{header}");
        assert_eq!(ids(&p, "m").await, ["1", "2", "5"], "{header}");
        assert_eq!(ids(&p, "other").await, ["5"], "{header}");
        // Also when there is nothing to do.
        assert_eq!(warnings(&p, FULL), [LEFT_ALONE], "{header}");
    }
}

/// An ordinary run replaces the days of the window, and only those.
#[tokio::test]
async fn days_before_the_window_stay() {
    let window = "-- pqflow: partition_by=day\n-- pqflow: lookback=\"1 days\"\n";
    let p = project(&[("m", &model(window))], &[1, 9]);
    warnings(&p, &[]);
    orders(&p, &[9, 12]);
    assert_eq!(warnings(&p, FULL), [LEFT_ALONE]);
    assert_eq!(ids(&p, "m").await, ["1", "12", "9"]);
}

#[tokio::test]
async fn partitions_wait_for_their_tier() {
    let tiers = "-- pqflow: partition_by=day\n\
                 -- pqflow: refresh=[{ within = \"30 days\", every = \"7 days\" }]\n";
    let p = project(&[("m", &model(tiers))], &[1, 2]);
    warnings(&p, &[]);
    orders(&p, &[2, 3]);
    assert_eq!(warnings(&p, FULL), [LEFT_ALONE]);
    assert_eq!(ids(&p, "m").await, ["1", "2", "3"]);
}

#[tokio::test]
async fn to_select_only_such_models_is_an_error_with_the_way_out() {
    let p = project(
        &[("m", &model("")), ("table", "SELECT id, day FROM m")],
        &[1],
    );
    warnings(&p, &[]);
    orders(&p, &[2]);
    let error = error(&p, &["--full-refresh", "--select", "m"]);
    for part in [
        "--full-refresh can't rebuild model 'm', which sets full_refresh = false",
        "take the setting out",
        "rows that its source no longer has are lost",
    ] {
        assert!(error.contains(part), "{part}: {error}");
    }
    assert_eq!(ids(&p, "m").await, ["1"], "nothing was run");
    let with_reader = ["--full-refresh", "--select", "m+"];
    assert_eq!(warnings(&p, &with_reader), [LEFT_ALONE]);
    assert_eq!(ids(&p, "m").await, ["1", "2"]);

    p.write("models/m.sql", &format!("{INCREMENTAL}{SELECT}"));
    warnings(&p, &["--full-refresh", "--select", "m"]);
    assert_eq!(ids(&p, "m").await, ["2"], "without the setting");
}

#[tokio::test]
async fn a_new_value_of_a_variable_adds_rows_too() {
    let select = "SELECT id * CAST($factor AS INT) AS id, day FROM orders";
    for rebuild in ["", "-- pqflow: on_vars_change=rebuild\n"] {
        let sql = format!("{INCREMENTAL}{KEEP}{rebuild}{select}");
        let reader = format!("{INCREMENTAL}SELECT * FROM m");
        let p = project(&[("m", &sql), ("reader", &reader)], &[1, 2]);
        assert_eq!(warnings(&p, &[]), NONE);
        orders(&p, &[3]);
        let ten = ["--vars", "factor=10"];
        assert_eq!(
            warnings(&p, &ten),
            [
                "variable 'factor' of model 'm' has changed, but its rows stay as they are, \
                 because of full_refresh = false; only the rows that this run added have the new \
                 value. To do so without a warning, set on_vars_change = \"append\""
            ]
        );
        for model in ["m", "reader"] {
            assert_eq!(ids(&p, model).await, ["1", "2", "30"], "{model}");
        }
        assert_eq!(warnings(&p, &ten), NONE, "once");
    }
    let append = "-- pqflow: on_vars_change=append\n";
    let sql = format!("{INCREMENTAL}{KEEP}{append}{select}");
    let p = project(&[("m", &sql)], &[1]);
    warnings(&p, &[]);
    assert_eq!(warnings(&p, &["--vars", "factor=10"]), NONE);
}

/// The source may have forgotten a bad row as well, so it stays in quarantine.
#[tokio::test]
async fn bad_rows_that_the_source_has_forgotten_stay_too() {
    for (header, held) in [(KEEP, 1), ("", 0)] {
        let sql = format!("{INCREMENTAL}{header}{SELECT}");
        let p = project(&[("m", &sql)], &[1, 2]);
        config(
            &p,
            "[tests.m]\nid = [{ check = { range = { max = 5 } }, severity = \"quarantine\" }]\n",
        );
        warnings(&p, &[]);
        orders(&p, &[2, 7]);
        warnings(&p, &[]);
        orders(&p, &[2, 3]);
        warnings(&p, &[]);
        let results = std::fs::read_to_string(p.path().join("results.json")).unwrap();
        let results: serde_json::Value = serde_json::from_str(&results).unwrap();
        assert_eq!(
            results["models"][0]["quarantined"], held,
            "{header}{results}"
        );
    }
}

/// What advises `--full-refresh` says that the setting is in its way.
#[tokio::test]
async fn messages_say_to_take_the_setting_out_first() {
    let out = "take full_refresh = false out of the model and run `pqflow run --select m \
               --full-refresh`";
    let p = project(&[("m", &model(""))], &[1]);
    warnings(&p, &[]);
    let changed = "SELECT id + 1 AS id, day FROM orders";
    p.write("models/m.sql", &format!("{INCREMENTAL}{KEEP}{changed}"));
    orders(&p, &[2]);
    let warned = warnings(&p, &[]);
    assert!(warned.len() == 1 && warned[0].contains(out), "{warned:?}");

    let changed = "SELECT CAST(id AS TEXT) || 'x' AS id, day FROM orders";
    p.write("models/m.sql", &format!("{INCREMENTAL}{KEEP}{changed}"));
    orders(&p, &[3]);
    let failed = error(&p, &[]);
    assert!(failed.contains("cannot append to its output"), "{failed}");
    assert!(failed.contains(out), "{failed}");

    let missing = "-- pqflow: unique_key=id\n-- pqflow: delete_missing=true\n";
    let p = project(&[("m", &model(missing))], &[1, 2, 3]);
    warnings(&p, &[]);
    let nothing = format!("{INCREMENTAL}{KEEP}{missing}{SELECT} WHERE id > 5");
    p.write("models/m.sql", &nothing);
    for args in [&[][..], FULL] {
        let failed = error(&p, args);
        assert!(failed.contains("has no rows"), "{failed}");
        assert!(failed.contains(out), "{failed}");
    }
    let limited = model(&format!("{missing}-- pqflow: max_deleted=1\n"));
    p.write("models/m.sql", &limited);
    orders(&p, &[3]);
    let failed = error(&p, &[]);
    assert!(failed.contains("2 of 3 rows"), "{failed}");
    assert!(failed.contains(out), "{failed}");
}

#[test]
fn only_an_incremental_model_can_have_it() {
    let error = dag_error(&format!("{KEEP}{SELECT}"));
    let expected = "model 'm' sets full_refresh but is not materialized = incremental";
    assert!(error.contains(expected), "{error}");
}

#[tokio::test]
async fn the_catalog_has_it_and_setting_it_builds_nothing() {
    let p = project(&[("m", &format!("{INCREMENTAL}{SELECT}"))], &[1]);
    warnings(&p, &[]);
    config(&p, "[models.m]\nfull_refresh = false\n");
    warnings(&p, &[]);
    let results = std::fs::read_to_string(p.path().join("results.json")).unwrap();
    assert!(results.contains("\"status\": \"skipped\""), "{results}");
    let loaded = load_project(p.path()).unwrap();
    let json = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
    assert!(json.contains("\"full_refresh\": false"), "{json}");
}
