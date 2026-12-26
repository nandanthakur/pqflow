use crate::common::{ids, write_events, Row, TempProject};
use pqflow::internals::config::{Config, Materialized};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::settings::{materialization, parse_header, Materialization};
use pqflow::internals::watch::{changes, snapshot, Changes};
use pqflow::internals::{dag::Dag, load_project};
use std::collections::{BTreeMap, BTreeSet};

const VIEW: &str = "-- pqflow: materialized=view\n";
const FIRST: [Row; 3] = [(1, 1, "SE"), (2, 2, "SE"), (3, 3, "DK")];

async fn project(view_header: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    project.write(
        "models/se_events.sql",
        &format!("{view_header}SELECT id, ts, country FROM events WHERE country = 'SE'"),
    );
    project.write("models/ids.sql", "SELECT id FROM se_events");
    write_events(&project, &FIRST).await;
    project
}

async fn run(
    project: &TempProject,
    selected: Option<&BTreeSet<String>>,
) -> anyhow::Result<Vec<pqflow::internals::report::ModelStats>> {
    let (cfg, dag) = load_project(project.path())?;
    let options = RunOptions {
        selected,
        ..RunOptions::default()
    };
    runner::run_with(project.path(), &cfg, &dag, &options).await
}

fn select(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|s| s.to_string()).collect()
}

fn dag_error(sql: &str) -> String {
    let models = BTreeMap::from([("m".to_string(), sql.to_string())]);
    format!("{:#}", Dag::from_sql(models, &BTreeSet::new()).unwrap_err())
}

/// Rows of `SELECT id ...` through the same path `pqflow query` takes.
async fn query_ids(project: &TempProject, sql: &str) -> anyhow::Result<Vec<i64>> {
    let (cfg, dag) = load_project(project.path())?;
    let ctx = runner::context_with_models(project.path(), &cfg, &dag).await?;
    let batches = ctx.sql(sql).await?.collect().await?;
    Ok(batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect())
}

#[test]
fn parses_view_header_and_config() {
    let s = parse_header("-- pqflow: materialized=view\nSELECT 1").unwrap();
    assert_eq!(s.materialized, Some(Materialized::View));
    assert_eq!(materialization("m", &s).unwrap(), Materialization::View);
    let cfg: Config = toml::from_str("[sources]\n[models.m]\nmaterialized = \"view\"\n").unwrap();
    assert_eq!(
        cfg.models.settings["m"].materialized,
        Some(Materialized::View)
    );
}

#[test]
fn rejects_bad_view_settings() {
    for (sql, expected) in [
        (
            "-- pqflow: materialized=matview\nSELECT 1",
            "materialized must be table, incremental or view, got 'matview'",
        ),
        (
            "-- pqflow: materialized=view\n-- pqflow: partition_by=a\nSELECT 1 AS a",
            "model 'm' is a view and cannot set partition_by",
        ),
        (
            "-- pqflow: materialized=view\n-- pqflow: updated_at=ts\nSELECT 1 AS ts",
            "model 'm' sets updated_at",
        ),
    ] {
        let err = dag_error(sql);
        assert!(err.contains(expected), "{sql}: {err}");
    }
}

#[test]
fn rejects_view_settings_in_config_and_header() {
    let models = BTreeMap::from([("m".to_string(), format!("{VIEW}SELECT 1 AS a"))]);
    let dag = Dag::from_sql(models, &BTreeSet::new()).unwrap();
    let cfg: Config = toml::from_str("[sources]\n[models.m]\nmaterialized = \"view\"\n").unwrap();
    let err = dag.with_settings(&cfg.models.settings).unwrap_err();
    assert!(
        err.to_string()
            .contains("model 'm' sets materialized in both"),
        "{err}"
    );

    let models = BTreeMap::from([("m".to_string(), "SELECT 1 AS a".to_string())]);
    let dag = Dag::from_sql(models, &BTreeSet::new()).unwrap();
    let cfg: Config =
        toml::from_str("[sources]\n[models.m]\nmaterialized = \"view\"\npartition_by = [\"a\"]\n")
            .unwrap();
    let err = dag.with_settings(&cfg.models.settings).unwrap_err();
    assert!(
        err.to_string()
            .contains("model 'm' is a view and cannot set partition_by"),
        "{err}"
    );
}

#[tokio::test]
async fn view_writes_nothing_and_reports_a_view_line() {
    let project = project(VIEW).await;
    let stats = run(&project, None).await.unwrap();
    let out = project.path().join("out");
    assert!(!out.join("se_events.parquet").exists());
    assert!(!out.join("se_events").exists());
    assert!(out.join("ids.parquet").exists());
    let view = stats.iter().find(|s| s.name == "se_events").unwrap();
    assert!(view.view);
    assert_eq!((view.rows_written, view.bytes), (0, 0));
    let line = view.line(9);
    assert!(line.contains("view"), "{line}");
    assert!(!line.contains("rows") && !line.contains("->"), "{line}");
    assert_eq!(stats.len(), 2);
}

#[tokio::test]
async fn switching_to_a_view_removes_the_old_output() {
    let project = project("").await;
    run(&project, None).await.unwrap();
    let out = project.path().join("out");
    assert!(out.join("se_events.parquet").exists());
    project.write(
        "models/se_events.sql",
        &format!("{VIEW}SELECT id, ts, country FROM events WHERE country = 'SE'"),
    );
    run(&project, None).await.unwrap();
    assert!(!out.join("se_events.parquet").exists());

    let header = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
    project.write(
        "models/se_events.sql",
        &format!("{header}SELECT id, ts, country FROM events"),
    );
    run(&project, None).await.unwrap();
    assert!(out.join("se_events").is_dir());
    project.write(
        "models/se_events.sql",
        &format!("{VIEW}SELECT id, ts, country FROM events"),
    );
    run(&project, None).await.unwrap();
    assert!(!out.join("se_events").exists());
}

#[tokio::test]
async fn table_reading_a_view_and_query_see_current_rows() {
    let project = project(VIEW).await;
    run(&project, None).await.unwrap();
    assert_eq!(ids(&project.path().join("out/ids.parquet")).await, [1, 2]);
    assert_eq!(
        query_ids(&project, "SELECT id FROM se_events ORDER BY id")
            .await
            .unwrap(),
        [1, 2]
    );

    write_events(
        &project,
        &[(1, 1, "SE"), (2, 2, "SE"), (3, 3, "DK"), (4, 4, "SE")],
    )
    .await;
    // The view reflects the source before the next run, and the table after it.
    assert_eq!(
        query_ids(&project, "SELECT id FROM se_events ORDER BY id")
            .await
            .unwrap(),
        [1, 2, 4]
    );
    run(&project, None).await.unwrap();
    assert_eq!(
        ids(&project.path().join("out/ids.parquet")).await,
        [1, 2, 4]
    );
}

#[tokio::test]
async fn view_of_a_view_matches_inline_sql() {
    let project = project(VIEW).await;
    project.write(
        "models/top.sql",
        &format!("{VIEW}SELECT id FROM se_events WHERE id > 1"),
    );
    run(&project, None).await.unwrap();
    let nested = query_ids(&project, "SELECT id FROM top ORDER BY id")
        .await
        .unwrap();
    let inline = query_ids(
        &project,
        "SELECT id FROM (SELECT id, ts, country FROM events WHERE country = 'SE') WHERE id > 1 ORDER BY id",
    )
    .await
    .unwrap();
    assert_eq!(nested, inline);
    assert_eq!(nested, [2]);
}

#[tokio::test]
async fn tests_run_against_a_view_without_an_output() {
    let project = project(VIEW).await;
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n\
         [tests.se_events]\nid = [\"not_null\", \"unique\"]\n",
    );
    run(&project, None).await.unwrap();
    let (cfg, dag) = load_project(project.path()).unwrap();
    let outcomes = pqflow::internals::checks::run(project.path(), &cfg, &dag)
        .await
        .unwrap();
    assert!(outcomes.iter().all(|o| o.passed()));

    // A duplicate id in the source is reported as a failure, not an error.
    write_events(&project, &[(1, 1, "SE"), (1, 2, "SE")]).await;
    let outcomes = pqflow::internals::checks::run(project.path(), &cfg, &dag)
        .await
        .unwrap();
    assert_eq!(outcomes.iter().filter(|o| !o.passed()).count(), 1);
}

#[tokio::test]
async fn selected_view_needs_its_unselected_inputs_built() {
    let project = project("").await;
    project.write("models/v.sql", &format!("{VIEW}SELECT id FROM se_events"));
    let err = run(&project, Some(&select(&["v"]))).await.unwrap_err();
    assert!(err.to_string().contains("has not been built"), "{err}");
    assert!(!project.path().join("out/v.parquet").exists());
    assert!(!project.path().join("out/se_events.parquet").exists());
}

#[tokio::test]
async fn unselected_view_over_unbuilt_tables_is_not_built() {
    let project = project(VIEW).await;
    project.write("models/base.sql", "SELECT id FROM events");
    // `ids` reads the view, which reads `events` only: built from a source.
    run(&project, Some(&select(&["ids"]))).await.unwrap();
    project.write(
        "models/se_events.sql",
        &format!("{VIEW}SELECT id FROM base"),
    );
    let err = run(&project, Some(&select(&["ids"]))).await.unwrap_err();
    assert!(err.to_string().contains("has not been built"), "{err}");
}

#[tokio::test]
async fn view_planning_error_names_the_view_and_keeps_old_output() {
    let project = project("").await;
    run(&project, None).await.unwrap();
    let out = project.path().join("out/se_events.parquet");
    assert!(out.exists());
    project.write(
        "models/se_events.sql",
        &format!("{VIEW}SELECT nope FROM events"),
    );
    let err = run(&project, Some(&select(&["se_events"])))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("planning model 'se_events'"),
        "{err:#}"
    );
    assert!(out.exists());
}

#[tokio::test]
async fn broken_unselected_view_fails_only_its_readers() {
    let project = project(VIEW).await;
    run(&project, None).await.unwrap();
    project.write(
        "models/se_events.sql",
        &format!("{VIEW}SELECT nope FROM events"),
    );
    let err = run(&project, Some(&select(&["ids"]))).await.unwrap_err();
    let text = format!("{err:#}");
    assert!(
        text.contains("se_events") && text.contains("planning"),
        "{text}"
    );
    // Unrelated queries still work; naming the broken view fails.
    project.write("models/other.sql", "SELECT id FROM events");
    assert_eq!(
        query_ids(&project, "SELECT id FROM events ORDER BY id")
            .await
            .unwrap(),
        [1, 2, 3]
    );
    let err = query_ids(&project, "SELECT id FROM se_events")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("se_events"), "{err}");
}

#[tokio::test]
async fn query_on_a_view_without_built_input_names_the_view() {
    let project = project("").await;
    project.write("models/v.sql", &format!("{VIEW}SELECT id FROM se_events"));
    let err = query_ids(&project, "SELECT id FROM v").await.unwrap_err();
    assert!(err.to_string().contains("public.v' not found"), "{err}");
}

#[tokio::test]
async fn explain_prints_a_plan_for_a_view() {
    let project = project(VIEW).await;
    run(&project, None).await.unwrap();
    let (cfg, dag) = load_project(project.path()).unwrap();
    let plan = runner::explain(project.path(), &cfg, &dag, "se_events")
        .await
        .unwrap();
    assert!(!plan.trim().is_empty());
}

#[tokio::test]
async fn watch_picks_a_changed_view() {
    let project = project(VIEW).await;
    let snap = || {
        let (cfg, _) = load_project(project.path()).unwrap();
        snapshot(project.path(), Some(&cfg))
    };
    let before = snap();
    project.write(
        "models/se_events.sql",
        &format!("{VIEW}SELECT id, ts, country FROM events WHERE id > 1"),
    );
    let (cfg, dag) = load_project(project.path()).unwrap();
    let picked = changes(project.path(), &cfg, &dag, &before, &snap());
    assert_eq!(picked, Changes::Models(select(&["se_events"])));
    // `step` reruns the picked models and everything downstream of them.
    let Changes::Models(models) = picked else {
        unreachable!()
    };
    let selected = dag
        .select(&format!("{}+", models.first().unwrap()).parse().unwrap())
        .unwrap();
    assert_eq!(selected, select(&["se_events", "ids"]));
}
