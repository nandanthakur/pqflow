use crate::common::TempProject;
use pqflow::internals::event::{Event, Events};
use pqflow::internals::watch::{changes, snapshot, step, step_with, Changes, Snapshot};
use pqflow::internals::{gen, load_project, Loading};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

const TOML: &str = r#"
output_dir = "out"
[sources]
orders = "data/orders.parquet"
customers = "data/customers.parquet"
"#;

/// customers -> by_country -> summary; orders -> big_orders.
async fn project() -> TempProject {
    let project = TempProject::new();
    gen::generate(project.path(), 30, 10).await.unwrap();
    project.write("pqflow.toml", TOML);
    project.write(
        "models/by_country.sql",
        "SELECT country, COUNT(*) AS n FROM customers GROUP BY country",
    );
    project.write("models/summary.sql", "SELECT SUM(n) AS n FROM by_country");
    project.write(
        "models/big_orders.sql",
        "SELECT * FROM orders WHERE amount > 100",
    );
    project
}

fn now(project: &TempProject) -> Snapshot {
    let loaded = load_project(project.path()).unwrap();
    snapshot(project.path(), Some(&loaded))
}

fn changes_since(project: &TempProject, before: &Snapshot) -> Changes {
    let loaded = load_project(project.path()).unwrap();
    changes(&loaded, before, &now(project))
}

fn models(names: &[&str]) -> Changes {
    Changes::Models(names.iter().map(|s| s.to_string()).collect())
}

#[tokio::test]
async fn watches_config_models_and_sources() {
    let project = project().await;
    let files: Vec<String> = now(&project)
        .keys()
        .map(|p| {
            let rel = p.strip_prefix(project.path()).unwrap();
            rel.to_string_lossy().into_owned()
        })
        .collect();
    assert_eq!(
        files,
        [
            "data/customers.parquet",
            "data/orders.parquet",
            "models/big_orders.sql",
            "models/by_country.sql",
            "models/summary.sql",
            "pqflow.toml",
        ]
    );
}

#[tokio::test]
async fn nothing_changed() {
    let project = project().await;
    let before = now(&project);
    assert_eq!(changes_since(&project, &before), Changes::Nothing);
}

#[tokio::test]
async fn model_edit_picks_the_model() {
    let project = project().await;
    let before = now(&project);
    project.write(
        "models/by_country.sql",
        "SELECT country, COUNT(*) AS customers FROM customers GROUP BY country",
    );
    assert_eq!(changes_since(&project, &before), models(&["by_country"]));
}

#[tokio::test]
async fn source_edit_picks_its_readers() {
    let project = project().await;
    let before = now(&project);
    gen::generate(project.path(), 40, 10).await.unwrap();
    // gen-data rewrites both sources, so every reader of either is picked.
    assert_eq!(
        changes_since(&project, &before),
        models(&["big_orders", "by_country"])
    );
}

#[tokio::test]
async fn config_edit_reruns_everything() {
    let project = project().await;
    let before = now(&project);
    project.write("pqflow.toml", &format!("{TOML}\n# a comment\n"));
    assert_eq!(changes_since(&project, &before), Changes::Everything);
}

#[tokio::test]
async fn new_model_picks_it() {
    let project = project().await;
    let before = now(&project);
    project.write(
        "models/countries.sql",
        "SELECT DISTINCT country FROM by_country",
    );
    assert_eq!(changes_since(&project, &before), models(&["countries"]));
}

/// The project doesn't load while two files have one name, so what was edited in the
/// meantime has to run once one of them is gone.
#[tokio::test]
async fn removing_the_second_file_of_a_model_reruns_everything() {
    let project = project().await;
    let (before, _) = step(project.path(), &Snapshot::new(), 0).await;
    std::fs::create_dir(project.path().join("models/staging")).unwrap();
    project.write("models/staging/summary.sql", "SELECT 1 AS n");
    let (broken, result) = step(project.path(), &before, 0).await;
    let err = result.expect("the new file is noticed").unwrap_err();
    assert!(err.to_string().contains("both have the name"), "{err}");

    std::fs::remove_file(project.path().join("models/staging/summary.sql")).unwrap();
    let (_, result) = step(project.path(), &broken, 0).await;
    assert_eq!(ran(result).len(), 3);
}

fn move_file(project: &TempProject, from: &str, to: &str) {
    let to = project.path().join(to);
    std::fs::create_dir_all(to.parent().unwrap()).unwrap();
    std::fs::rename(project.path().join(from), to).unwrap();
}

#[tokio::test]
async fn moving_a_model_to_another_folder_reruns_nothing() {
    let project = project().await;
    let before = now(&project);
    move_file(
        &project,
        "models/by_country.sql",
        "models/staging/by_country.sql",
    );
    assert_eq!(changes_since(&project, &before), Changes::Nothing);

    project.write("models/summary.sql", "SELECT 1 AS n");
    assert_eq!(changes_since(&project, &before), models(&["summary"]));
}

/// Under another name it is another model, and out of a hidden folder it is a new one: the
/// project didn't load while it was there.
#[tokio::test]
async fn a_move_that_adds_a_model_reruns_everything() {
    for (from, to) in [
        ("models/by_country.sql", "models/staging/countries.sql"),
        ("models/.copies/one.sql", "models/one.sql"),
    ] {
        let project = project().await;
        std::fs::create_dir(project.path().join("models/.copies")).unwrap();
        project.write("models/summary.sql", "SELECT 1 AS n");
        if from.contains(".copies") {
            project.write(from, "SELECT 1 AS x");
        }
        let before = snapshot(project.path(), None);
        move_file(&project, from, to);
        assert_eq!(changes_since(&project, &before), Changes::Everything);
    }
}

#[tokio::test]
async fn a_model_in_a_subfolder_is_watched() {
    let project = project().await;
    std::fs::create_dir(project.path().join("models/staging")).unwrap();
    project.write("models/staging/one.sql", "SELECT 1 AS x");
    let before = now(&project);
    project.write("models/staging/one.sql", "SELECT 11 AS x");
    assert_eq!(changes_since(&project, &before), models(&["one"]));
}

/// The project is loaded each second, and a warning about it is news only after a change.
#[tokio::test]
async fn a_warning_is_not_repeated_while_nothing_changes() {
    let project = project().await;
    project.write("pqflow.toml", &format!("{TOML}[models]\norder = []\n"));
    let seen = Arc::new(Mutex::new(0));
    let count = Arc::clone(&seen);
    let loading = Loading {
        events: Events::to(move |event| {
            if matches!(event, Event::Warning(_)) {
                *count.lock().unwrap() += 1;
            }
        }),
        ..Loading::of(project.path())
    };
    let (mut last, _) = step_with(&loading, &Snapshot::new(), 0, false).await;
    for _ in 0..3 {
        last = step_with(&loading, &last, 0, false).await.0;
    }
    assert_eq!(*seen.lock().unwrap(), 1);
}

#[tokio::test]
async fn deleted_model_reruns_everything() {
    let project = project().await;
    let before = now(&project);
    std::fs::remove_file(project.path().join("models/big_orders.sql")).unwrap();
    assert_eq!(changes_since(&project, &before), Changes::Everything);
}

fn ran(
    result: Option<anyhow::Result<Vec<pqflow::internals::report::ModelStats>>>,
) -> BTreeSet<String> {
    let stats = result.expect("a run").expect("a successful run");
    stats.into_iter().map(|s| s.name).collect()
}

#[tokio::test]
async fn step_reruns_the_model_and_downstream() {
    let project = project().await;

    // From an empty snapshot everything is new: a full run.
    let (snap, result) = step(project.path(), &Snapshot::new(), 2).await;
    let all = ["big_orders", "by_country", "summary"];
    assert_eq!(ran(result), all.map(String::from).into());

    // No changes: nothing runs.
    let (snap, result) = step(project.path(), &snap, 2).await;
    assert!(result.is_none());

    project.write(
        "models/by_country.sql",
        "SELECT country, COUNT(*) AS n FROM customers WHERE country <> 'SE' GROUP BY country",
    );
    let (snap, result) = step(project.path(), &snap, 2).await;
    assert_eq!(
        ran(result),
        ["by_country", "summary"].map(String::from).into()
    );

    // A broken model reports its error; the next fix runs again.
    project.write("models/summary.sql", "SELECT nope FROM by_country");
    let (snap, result) = step(project.path(), &snap, 2).await;
    let err = result.expect("a run").unwrap_err();
    assert!(
        format!("{err:#}").contains("planning model 'summary'"),
        "{err:#}"
    );

    project.write("models/summary.sql", "SELECT SUM(n) AS n FROM by_country");
    let (_, result) = step(project.path(), &snap, 2).await;
    assert_eq!(ran(result), ["summary"].map(String::from).into());
}
