use crate::common::TempProject;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::state::STATE_FILE;
use pqflow::internals::{load_project, Work};

const LATE: &str = "SELECT id, due < now() AS late FROM invoices";
const DAY: &str = "SELECT id FROM invoices WHERE due < current_date";

fn project(models: &[(&str, &str)]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\ninvoices = \"data/invoices.csv\"\n",
    );
    std::fs::create_dir_all(project.path().join("data")).unwrap();
    project.write(
        "data/invoices.csv",
        "id,due\n1,2020-01-01T00:00:00\n2,2099-01-01T00:00:00\n",
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    project
}

/// The tables a run built, sorted.
async fn built(project: &TempProject) -> Vec<String> {
    let loaded = load_project(project.path()).unwrap();
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let stats = runner::run_with(&Work::on(&loaded), &options)
        .await
        .unwrap();
    let tables = stats.into_iter().filter(|model| !model.view);
    let mut names: Vec<String> = tables.map(|model| model.name).collect();
    names.sort();
    names
}

fn state(project: &TempProject) -> toml::Table {
    let file = project.path().join("out").join(STATE_FILE);
    std::fs::read_to_string(file).unwrap().parse().unwrap()
}

/// Have the state say that `model` was built on `day`, or on none, as before pqflow kept it.
fn built_on(project: &TempProject, model: &str, day: Option<&str>) {
    let mut state = state(project);
    let entry = state["models"][model].as_table_mut().unwrap();
    assert!(entry.remove("day").is_some(), "{model} has no day");
    if let Some(day) = day {
        entry.insert("day".into(), day.into());
    }
    project.write(
        &format!("out/{STATE_FILE}"),
        &toml::to_string(&state).unwrap(),
    );
}

#[tokio::test]
async fn a_model_that_asks_for_the_time_is_never_up_to_date() {
    let p = project(&[
        ("late", LATE),
        ("reads_late", "SELECT count(*) AS n FROM late"),
        ("plain", "SELECT id FROM invoices"),
        ("loaded", "SELECT id, now() AS loaded_at FROM invoices"),
        ("words", "SELECT id, 'now()' AS word FROM invoices -- now()"),
    ]);
    assert_eq!(built(&p).await.len(), 5);
    assert_eq!(built(&p).await, ["late", "reads_late"]);
}

#[tokio::test]
async fn a_view_asks_for_whoever_reads_it() {
    let view = |sql: &str| format!("-- pqflow: materialized=view\n{sql}");
    let p = project(&[
        ("clock", &view("SELECT id, due, now() AS at FROM invoices")),
        ("behind", &view("SELECT id FROM clock WHERE due < at")),
        ("report", "SELECT count(*) AS n FROM behind"),
        ("plain_view", &view("SELECT id FROM invoices")),
        ("plain", "SELECT id FROM plain_view"),
        // A table is as it was built, whatever wrote it.
        ("loaded", "SELECT id, now() AS loaded_at FROM invoices"),
        ("reads_table", "SELECT loaded_at FROM loaded"),
    ]);
    assert_eq!(built(&p).await.len(), 4);
    assert_eq!(built(&p).await, ["report"]);
}

#[tokio::test]
async fn a_model_that_asks_for_the_day_is_built_once_a_day() {
    let p = project(&[
        ("day", DAY),
        ("reads_day", "SELECT count(*) AS n FROM day"),
        ("plain", "SELECT id FROM invoices"),
    ]);
    built(&p).await;
    assert!(built(&p).await.is_empty());

    for before in [Some("2026-01-01"), None] {
        built_on(&p, "day", before);
        assert_eq!(built(&p).await, ["day", "reads_day"], "{before:?}");
        assert!(built(&p).await.is_empty(), "{before:?}");
    }
}

/// So that a state without such models stays as an older pqflow wrote it.
#[tokio::test]
async fn only_a_model_that_asks_for_the_day_has_one_in_the_state() {
    let p = project(&[("day", DAY), ("late", LATE), ("plain", "SELECT 1 AS id")]);
    built(&p).await;
    let state = state(&p);
    let has_day = |model: &str| state["models"][model].get("day").is_some();
    assert!(has_day("day"));
    assert!(!has_day("late") && !has_day("plain"));
}

/// It looks for new rows on each run. Without any, what reads it is skipped.
#[tokio::test]
async fn an_incremental_model_that_adds_nothing_builds_nothing_else() {
    let header = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=due\n";
    let past = format!("{header}SELECT id, due FROM invoices WHERE due <= now()");
    let p = project(&[("past", &past), ("reads_past", "SELECT id FROM past")]);
    assert_eq!(built(&p).await, ["past", "reads_past"]);
    assert_eq!(built(&p).await, ["past"]);
}
