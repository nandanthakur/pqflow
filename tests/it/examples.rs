//! Runs `examples/production` end to end, so the project docs/production.md
//! points new users at keeps working as pqflow changes.

use crate::common::TempProject;
use pqflow::internals::ProjectFiles;
use pqflow::internals::{checks, data_tests, gen, load_project, runner, unit_tests, Work};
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
    for dir in ["models", "data_tests"] {
        let to = project.path().join(dir);
        std::fs::create_dir_all(&to).unwrap();
        for entry in std::fs::read_dir(example.join(dir)).unwrap() {
            let path = entry.unwrap().path();
            std::fs::copy(&path, to.join(path.file_name().unwrap())).unwrap();
        }
    }
}

#[tokio::test]
async fn unit_tests_pass_without_data_files() {
    let project = TempProject::new();
    copy_example("production", &project);
    let loaded = load_project(project.path()).unwrap();

    let units = unit_tests::run(&loaded).await.unwrap();

    assert!(!units.is_empty());
    assert!(
        units.iter().all(|o| o.passed()),
        "{}",
        unit_tests::lines(&units).join("\n")
    );
}

#[tokio::test]
async fn production_example_runs_and_its_tests_pass() {
    let project = TempProject::new();
    copy_example("production", &project);
    gen::generate(project.path(), 2_000, 40).await.unwrap();
    let loaded = load_project(project.path()).unwrap();
    let work = Work::on(&loaded);

    let stats = runner::run_with(&work, &runner::RunOptions::default())
        .await
        .unwrap();
    let units = unit_tests::run(&loaded).await.unwrap();
    let fresh = checks::run_freshness(&loaded, SystemTime::now())
        .await
        .unwrap();
    let outcomes = checks::run(&work).await.unwrap();
    let sql_tests = data_tests::load(&ProjectFiles::of(project.path())).unwrap();
    let sql = data_tests::run(&work, sql_tests).await.unwrap();
    assert!(
        !sql.is_empty() && sql.iter().all(|o| o.passed()),
        "{}",
        data_tests::lines(&sql).join("\n")
    );

    assert_eq!(stats.len(), loaded.dag().models().len());
    assert!(
        units.iter().all(|o| o.passed()),
        "{}",
        unit_tests::lines(&units).join("\n")
    );
    let report = [checks::freshness_lines(&fresh), checks::lines(&outcomes)]
        .concat()
        .join("\n");
    assert!(
        !fresh.is_empty() && fresh.iter().all(|o| o.passed()),
        "{report}"
    );
    assert!(
        !outcomes.is_empty() && outcomes.iter().all(|o| o.passed()),
        "{report}"
    );
}
