//! The library as another program uses it: only public names, no `internals`.

use crate::common::{write_events, TempProject};
use pqflow::event::{Event, ModelStatus, TestStatus};
use pqflow::{LockHeld, Project, RunOptions, TestOptions};
use std::sync::{Arc, Mutex};

/// `ids` reads the source, `total` reads `ids`.
async fn project() -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "[sources]\nevents = \"data/events.parquet\"\n",
    );
    p.write("models/ids.sql", "SELECT id FROM events");
    p.write("models/total.sql", "SELECT count(*) AS n FROM ids");
    write_events(&p, &[(1, 1, "DE"), (2, 2, "FR")]).await;
    p
}

/// The project, and its events as they come.
fn listened(p: &TempProject) -> (Project, Arc<Mutex<Vec<Event>>>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let seen = events.clone();
    let loader = Project::loader(p.path()).on_event(move |e| seen.lock().unwrap().push(e));
    (loader.load().unwrap(), events)
}

/// Each event as its variant's name, with the model where it is about one.
fn names(events: &Mutex<Vec<Event>>) -> Vec<String> {
    let name = |event: &Event| match event {
        Event::RunStarted { models, .. } => format!("started {}", models.join(",")),
        Event::Built(stats) => format!("built {}", stats.name),
        Event::UpToDate { model } => format!("up to date {model}"),
        Event::RunFinished { built, skipped, .. } => {
            format!("finished {}+{skipped}", built.len())
        }
        other => format!("{other:?}"),
    };
    events.lock().unwrap().iter().map(name).collect()
}

#[tokio::test]
async fn a_run_returns_its_results_and_sends_its_events_in_order() {
    let p = project().await;
    let (project, events) = listened(&p);
    assert_eq!(project.models().collect::<Vec<_>>(), ["ids", "total"]);

    let report = project.run(&RunOptions::default()).await.unwrap();
    let statuses = report.models.iter().map(|m| (m.name.as_str(), m.status));
    let built = [("ids", ModelStatus::Built), ("total", ModelStatus::Built)];
    assert_eq!(statuses.collect::<Vec<_>>(), built);
    assert_eq!(report.models[0].rows, Some(2));
    assert!(report.tests.is_none());
    assert_eq!(
        names(&events),
        [
            "started ids,total",
            "built ids",
            "built total",
            "finished 2+0"
        ]
    );

    events.lock().unwrap().clear();
    let again = project.run(&RunOptions::default()).await.unwrap();
    assert!(again
        .models
        .iter()
        .all(|m| m.status == ModelStatus::Skipped));
    assert_eq!(names(&events).last().unwrap(), "finished 0+2");
}

#[tokio::test]
async fn a_failed_run_returns_its_error_and_what_was_done() {
    let p = project().await;
    p.write(
        "models/total.sql",
        "SELECT CAST('a' || id AS INT) AS n FROM ids",
    );
    let project = Project::load(p.path()).unwrap();
    let failed = project.run(&RunOptions::default()).await.unwrap_err();
    assert!(format!("{:#}", failed.error).contains("total"), "{failed}");
    let statuses: Vec<_> = failed.report.models.iter().map(|m| m.status).collect();
    assert_eq!(statuses, [ModelStatus::Built, ModelStatus::Failed]);

    // `?` keeps the whole chain of causes.
    let chain = format!("{:#}", failed.error);
    assert_eq!(format!("{:#}", anyhow::Error::from(failed)), chain);
}

#[tokio::test]
async fn a_caller_can_tell_that_another_command_has_the_lock() {
    let p = project().await;
    let project = Project::load(p.path()).unwrap();
    project.run(&RunOptions::default()).await.unwrap();

    let lock = p.path().join("target/pqflow/.pqflow.lock");
    let file = std::fs::File::options().write(true).open(lock).unwrap();
    file.lock().unwrap();
    let failed = project.run(&RunOptions::default()).await.unwrap_err();
    assert!(failed.error.downcast_ref::<LockHeld>().is_some());
    drop(file);
    project.run(&RunOptions::default()).await.unwrap();
}

/// `spawn` needs futures that are `Send`, which a caller can't add.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_projects_run_at_the_same_time_with_their_own_events() {
    let (a, b) = (project().await, project().await);
    b.write("models/extra.sql", "SELECT 1 AS one");
    let run = |p: &TempProject| {
        let (project, events) = listened(p);
        let run = tokio::spawn(async move { project.run(&RunOptions::default()).await });
        (run, events)
    };
    let ((run_a, events_a), (run_b, events_b)) = (run(&a), run(&b));
    assert_eq!(run_a.await.unwrap().unwrap().models.len(), 2);
    assert_eq!(run_b.await.unwrap().unwrap().models.len(), 3);
    assert_eq!(names(&events_a).last().unwrap(), "finished 2+0");
    assert_eq!(names(&events_b).last().unwrap(), "finished 3+0");
    assert_eq!((names(&events_a).len(), names(&events_b).len()), (4, 5));
}

#[tokio::test]
async fn a_query_returns_its_rows() {
    let p = project().await;
    let project = Project::load(p.path()).unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    let rows = project.query("SELECT id FROM ids").await.unwrap();
    assert_eq!(rows.count().await.unwrap(), 2);
}

#[tokio::test]
async fn tests_are_reported_whether_or_not_they_pass() {
    let p = project().await;
    std::fs::create_dir(p.path().join("data_tests")).unwrap();
    p.write("data_tests/no_twos.sql", "SELECT id FROM ids WHERE id = 2");
    p.write("data_tests/no_tens.sql", "SELECT id FROM ids WHERE id = 10");
    let project = Project::load(p.path()).unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    let failed = project.test(&TestOptions::default()).await.unwrap_err();
    let tests = failed
        .report
        .tests
        .iter()
        .map(|t| (t.name.as_str(), t.status));
    let expected = [
        ("no_tens", TestStatus::Passed),
        ("no_twos", TestStatus::Failed),
    ];
    assert_eq!(tests.collect::<Vec<_>>(), expected);
}

#[tokio::test]
async fn a_variable_that_nothing_uses_is_a_warning() {
    let p = project().await;
    let events = Arc::new(Mutex::new(Vec::new()));
    let seen = events.clone();
    let project = Project::loader(p.path())
        .vars(["nope=1"])
        .on_event(move |e| seen.lock().unwrap().push(e))
        .load()
        .unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    let warning = "--vars key 'nope' is not used by any model".to_string();
    assert_eq!(events.lock().unwrap()[0], Event::Warning(warning));
}

#[test]
fn debug_output_shows_no_values() {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "[sources]\n[vars]\npin = \"secret-default\"\n",
    );
    p.write("models/m.sql", "SELECT $pin AS x");
    let loader = Project::loader(p.path()).vars(["pin=secret-given"]);
    let project = loader.clone().load().unwrap();
    let shown = format!("{loader:?} {project:?}");
    assert!(!shown.contains("secret"), "{shown}");
}
