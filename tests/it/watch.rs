use crate::common::TempProject;
use pqflow::internals::watch::{changes, snapshot, step, Changes, Snapshot};
use pqflow::internals::{gen, load_project};
use std::collections::BTreeSet;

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
    let (cfg, _) = load_project(project.path()).unwrap();
    snapshot(project.path(), Some(&cfg))
}

fn changes_since(project: &TempProject, before: &Snapshot) -> Changes {
    let (cfg, dag) = load_project(project.path()).unwrap();
    changes(project.path(), &cfg, &dag, before, &now(project))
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

/// The project doesn't load while a subfolder of models/ holds SQL, so what was
/// edited in the meantime has to run once it is gone.
#[tokio::test]
async fn removing_a_model_from_a_subfolder_reruns_everything() {
    let project = project().await;
    let (before, _) = step(project.path(), &Snapshot::new(), 0).await;
    let folder = project.path().join("models/staging");
    std::fs::create_dir(&folder).unwrap();
    project.write("models/staging/stray.sql", "SELECT 1 AS x");
    let (broken, result) = step(project.path(), &before, 0).await;
    let err = result.expect("the new file is noticed").unwrap_err();
    assert!(
        err.to_string().contains("models/staging/stray.sql"),
        "{err}"
    );

    std::fs::remove_file(folder.join("stray.sql")).unwrap();
    let (_, result) = step(project.path(), &broken, 0).await;
    assert_eq!(ran(result).len(), 3);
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
