//! The library as another program uses it: only public names, no `internals`.

use crate::common::{write_events, TempProject};
use pqflow::event::{Event, ModelStatus, TestStatus};
use pqflow::{kind, ErrorKind, Loader, LockHeld, Project, RunOptions, TestOptions, WatchOptions};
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
        Event::Decided(decision) => format!("{:?} {}", decision.action, decision.model),
        Event::Building { model, .. } => format!("building {model}"),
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
            "Build ids",
            "Build total",
            "building ids",
            "built ids",
            "building total",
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
    assert_eq!(failed.kind(), ErrorKind::LockHeld);
    assert_eq!(kind(&anyhow::Error::from(failed)), ErrorKind::LockHeld);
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
    assert_eq!((names(&events_a).len(), names(&events_b).len()), (8, 11));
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

/// The kind of the error that a plain run of the project ends with, which `?` keeps.
async fn kind_of_run(p: &TempProject, options: &RunOptions) -> ErrorKind {
    let project = Project::load(p.path()).unwrap();
    let failed = project.run(options).await.unwrap_err();
    let of_failed = failed.kind();
    let error = anyhow::Error::from(failed).context("a caller's own context");
    assert_eq!(kind(&error), of_failed, "{error:#}");
    of_failed
}

#[tokio::test]
async fn a_project_that_is_wrong_has_its_own_kind() {
    let p = project().await;
    p.write("models/total.sql", "SELECT $day AS day FROM ids");
    let options = RunOptions::default();
    assert_eq!(kind_of_run(&p, &options).await, ErrorKind::InvalidProject);

    p.write("pqflow.toml", "output = \"typo\"\n");
    let error = Project::load(p.path()).unwrap_err();
    assert_eq!(kind(&error), ErrorKind::InvalidProject);
}

#[tokio::test]
async fn sql_that_does_not_plan_has_its_own_kind() {
    let p = project().await;
    let project = Project::load(p.path()).unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    for sql in ["SELEC 1", "SELECT nope FROM ids", "SELECT * FROM nowhere"] {
        let error = project.query(sql).await.unwrap_err();
        assert_eq!(kind(&error), ErrorKind::Sql, "{error:#}");
    }

    // DataFusion looks at the types of the second one only when the model is written.
    for sql in ["SELECT nope FROM ids", "SELECT id + true AS n FROM ids"] {
        p.write("models/total.sql", sql);
        let project = Project::load(p.path()).unwrap();
        let failed = project.run(&RunOptions::default()).await.unwrap_err();
        assert_eq!(failed.kind(), ErrorKind::Sql, "{sql}: {:#}", failed.error);
        let total = &failed.report.models[1];
        assert_eq!(total.error_kind, Some(ErrorKind::Sql));
        assert_eq!(failed.report.models[0].error_kind, None);
    }

    p.write(
        "models/total.sql",
        "SELECT CAST('a' || id AS INT) AS n FROM ids",
    );
    assert_eq!(
        kind_of_run(&p, &RunOptions::default()).await,
        ErrorKind::Other
    );
}

#[tokio::test]
async fn a_source_that_is_not_there_has_its_own_kind() {
    let p = project().await;
    std::fs::remove_file(p.path().join("data/events.parquet")).unwrap();
    let options = RunOptions::default();
    assert_eq!(
        kind_of_run(&p, &options).await,
        ErrorKind::SourceUnavailable
    );
}

#[tokio::test]
async fn an_output_directory_that_can_not_be_written_has_its_own_kind() {
    let p = project().await;
    p.write("target", "a file where the folder would be");
    let options = RunOptions::default();
    assert_eq!(kind_of_run(&p, &options).await, ErrorKind::Storage);
}

#[tokio::test]
async fn failed_tests_and_publishes_have_their_own_kinds() {
    let p = project().await;
    let publish = "[models.ids]\npublish = { type = \"file\", path = \"blocked/ids.csv\" }\n";
    let toml = format!("[sources]\nevents = \"data/events.parquet\"\n{publish}");
    p.write("pqflow.toml", &toml);
    p.write("blocked", "a file where the folder would be");
    let mut options = RunOptions::default();
    let project = Project::load(p.path()).unwrap();
    let failed = project.run(&options).await.unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::Publish, "{:#}", failed.error);
    let ids = &failed.report.models[0];
    assert_eq!(ids.error_kind, Some(ErrorKind::Publish));

    // One that nothing holds back fails to publish too; the failed test counts more.
    std::fs::create_dir(p.path().join("data_tests")).unwrap();
    p.write("data_tests/no_rows.sql", "SELECT * FROM total");
    options.test = true;
    let project = Project::load(p.path()).unwrap();
    let failed = project.run(&options).await.unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::TestsFailed, "{:#}", failed.error);
    let kinds: Vec<_> = failed.report.models.iter().map(|m| m.error_kind).collect();
    let expected = [ErrorKind::Publish, ErrorKind::TestsFailed].map(Some);
    assert_eq!(kinds, expected);

    let failed = project.test(&TestOptions::default()).await.unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::TestsFailed);
    let error = anyhow::Error::from(failed);
    assert_eq!(kind(&error), ErrorKind::TestsFailed);
}

#[cfg(not(feature = "postgres"))]
#[tokio::test]
async fn a_missing_feature_has_its_own_kind() {
    let p = project().await;
    let source =
        "{ type = \"postgres\", connection = \"postgres://reader@localhost/db\", table = \"t\" }";
    p.write("pqflow.toml", &format!("[sources]\nevents = {source}\n"));
    let options = RunOptions::default();
    assert_eq!(kind_of_run(&p, &options).await, ErrorKind::MissingFeature);
}

const CONFIG: &str = "[sources]\nevents = \"data/events.parquet\"\n\n\
                      [vars]\nleast = 1\n\n[tests.ids]\nid = [\"unique\"]\n";
const IDS: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                   SELECT id, ts FROM events WHERE id >= $least";
const TOTAL: &str = "SELECT count(*) AS n FROM ids";
const NO_TENS: &str = "SELECT id FROM ids WHERE id = 10";

/// `CONFIG` and its models as text; only the sources are in the folder.
fn given(p: &TempProject) -> Loader {
    Project::loader(p.path())
        .config(CONFIG)
        .model("total", TOTAL)
        .model("ids", IDS)
        .data_test("no_tens", NO_TENS)
}

#[tokio::test]
async fn a_project_from_text_is_the_same_as_one_in_files() {
    let p = TempProject::new();
    write_events(&p, &[(1, 1, "DE"), (2, 2, "FR")]).await;
    let mut options = RunOptions::default();
    options.test = true;
    let from_text = given(&p).load().unwrap();
    let report = from_text.run(&options).await.unwrap();
    let statuses: Vec<_> = report.models.iter().map(|m| m.status).collect();
    assert_eq!(statuses, [ModelStatus::Built, ModelStatus::Built]);
    assert_eq!(report.tests.unwrap().len(), 2);
    let state = || std::fs::read_to_string(p.path().join("target/pqflow/.pqflow-state.toml"));
    let of_text = state().unwrap();

    // The same text in files: the state of the first has nothing to build again.
    p.write("pqflow.toml", CONFIG);
    p.write("models/ids.sql", IDS);
    p.write("models/total.sql", TOTAL);
    std::fs::create_dir(p.path().join("data_tests")).unwrap();
    p.write("data_tests/no_tens.sql", NO_TENS);
    let from_files = Project::load(p.path()).unwrap();
    assert_eq!(from_files.render_dag(), from_text.render_dag());
    let report = from_files.run(&options).await.unwrap();
    let skipped = |m: &pqflow::event::ModelResult| m.status == ModelStatus::Skipped;
    assert!(report.models.iter().all(skipped), "{report:?}");
    assert_eq!(state().unwrap(), of_text);
    let catalog = |project: Project| async move {
        pqflow::catalog::to_json(&project.catalog().await.unwrap()).unwrap()
    };
    // Only a file has a path.
    let mut expected = catalog(from_files).await;
    for path in ["models/ids", "models/total", "data_tests/no_tens"] {
        let path = format!("\"path\": \"{path}.sql\"");
        assert!(expected.contains(&path), "{expected}");
        expected = expected.replace(&path, "\"path\": null");
    }
    assert_eq!(expected, catalog(from_text).await);
}

#[tokio::test]
async fn a_project_from_text_reads_no_file_of_a_project() {
    let p = project().await;
    p.write("pqflow.toml", "output_dir = [");
    p.write("models/broken.sql", "SELEC");
    let project = given(&p).load().unwrap();
    assert_eq!(project.models().collect::<Vec<_>>(), ["ids", "total"]);

    let error = |loader: Loader| format!("{:#}", loader.load().unwrap_err());
    let loader = || Project::loader(p.path());
    let message = error(loader().model("a", "SELECT 1 AS one"));
    assert!(message.contains("no config"), "{message}");
    let message = error(loader().config("output_dir = ["));
    assert!(message.starts_with("parsing the given config"), "{message}");
    let message = error(given(&p).model("late", "SELEC 1"));
    assert!(message.contains("model 'late'"), "{message}");
    let message = error(given(&p).model("ids", "SELECT 1 AS id"));
    assert!(message.contains("model 'ids' was given twice"), "{message}");
    for name in ["", "../up", "a/b"] {
        let message = error(given(&p).model(name, "SELECT 1 AS id"));
        assert!(message.contains("can't be named"), "{message}");
    }
}

#[tokio::test]
async fn a_project_from_text_can_not_be_watched() {
    let p = project().await;
    let error = given(&p).watch(&WatchOptions::default()).await.unwrap_err();
    assert!(error.to_string().contains("given as text"), "{error}");
}
