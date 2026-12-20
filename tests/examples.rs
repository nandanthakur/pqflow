//! Runs `examples/production` end to end, so the project docs/production.md
//! points new users at keeps working as pqflow changes.

mod common;

use common::TempProject;
use pqflow::{checks, gen, load_project, runner, unit_tests};
use std::path::Path;
use std::time::SystemTime;

fn copy_example(name: &str, project: &TempProject) {
    let example = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join(name);
    std::fs::copy(
        example.join("pqflow.toml"),
        project.path().join("pqflow.toml"),
    )
    .unwrap();
    for entry in std::fs::read_dir(example.join("models")).unwrap() {
        let path = entry.unwrap().path();
        std::fs::copy(
            &path,
            project
                .path()
                .join("models")
                .join(path.file_name().unwrap()),
        )
        .unwrap();
    }
}

#[tokio::test]
async fn unit_tests_pass_without_data_files() {
    let project = TempProject::new();
    copy_example("production", &project);
    let (cfg, dag) = load_project(project.path()).unwrap();

    let units = unit_tests::run(project.path(), &cfg, &dag).await.unwrap();

    assert!(!units.is_empty());
    assert!(
        units.iter().all(|o| o.passed()),
        "{}",
        unit_tests::report(&units)
    );
}

#[tokio::test]
async fn production_example_runs_and_its_tests_pass() {
    let project = TempProject::new();
    copy_example("production", &project);
    gen::generate(project.path(), 2_000, 40).await.unwrap();
    let (cfg, dag) = load_project(project.path()).unwrap();

    let stats = runner::run_with(project.path(), &cfg, &dag, &runner::RunOptions::default())
        .await
        .unwrap();
    let units = unit_tests::run(project.path(), &cfg, &dag).await.unwrap();
    let fresh = checks::run_freshness(project.path(), &cfg, SystemTime::now())
        .await
        .unwrap();
    let outcomes = checks::run(project.path(), &cfg, &dag).await.unwrap();

    assert_eq!(stats.len(), dag.models().len());
    assert!(
        units.iter().all(|o| o.passed()),
        "{}",
        unit_tests::report(&units)
    );
    let report = checks::full_report(&fresh, &outcomes);
    assert!(
        !fresh.is_empty() && fresh.iter().all(|o| o.passed()),
        "{report}"
    );
    assert!(
        !outcomes.is_empty() && outcomes.iter().all(|o| o.passed()),
        "{report}"
    );
}
