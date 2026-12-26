use crate::common::TempProject;
use pqflow::internals::dag::Dag;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{gen, load_project};
use std::collections::{BTreeMap, BTreeSet};

fn stage_names(dag: &Dag) -> Vec<Vec<&str>> {
    dag.stages()
        .iter()
        .map(|s| s.iter().map(|m| m.name.as_str()).collect())
        .collect()
}

#[test]
fn groups_a_diamond_into_stages() {
    let models = BTreeMap::from(
        [
            ("top", "SELECT * FROM src"),
            ("left", "SELECT * FROM top"),
            ("right", "SELECT * FROM top"),
            ("bottom", "SELECT * FROM left JOIN right ON true"),
            ("lone", "SELECT * FROM src"),
            ("late", "SELECT * FROM bottom JOIN lone ON true"),
        ]
        .map(|(n, s)| (n.to_string(), s.to_string())),
    );
    let dag = Dag::from_sql(models, &BTreeSet::from(["src".to_string()])).unwrap();
    assert_eq!(
        stage_names(&dag),
        [
            vec!["lone", "top"],
            vec!["left", "right"],
            vec!["bottom"],
            vec!["late"]
        ]
    );
}

const TOML: &str = "output_dir = \"out\"\n[sources]\ncustomers = \"data/customers.parquet\"\n";
const COUNTRIES: [&str; 4] = ["dk", "fi", "no", "se"];

/// Four independent per-country models and one that unions them.
async fn wide_project() -> TempProject {
    let project = TempProject::new();
    gen::generate(project.path(), 20, 40).await.unwrap();
    project.write("pqflow.toml", TOML);
    for c in COUNTRIES {
        project.write(
            &format!("models/in_{c}.sql"),
            &format!("SELECT customer_id FROM customers WHERE LOWER(country) = '{c}'"),
        );
    }
    let union = COUNTRIES
        .map(|c| format!("SELECT customer_id FROM in_{c}"))
        .join(" UNION ALL ");
    project.write("models/everyone.sql", &union);
    project
}

async fn run(project: &TempProject, jobs: usize) -> anyhow::Result<Vec<(String, u64)>> {
    let (cfg, dag) = load_project(project.path())?;
    let options = RunOptions {
        jobs,
        ..RunOptions::default()
    };
    let stats = runner::run_with(project.path(), &cfg, &dag, &options).await?;
    Ok(stats
        .into_iter()
        .map(|s| (s.name, s.rows_written))
        .collect())
}

#[tokio::test]
async fn parallel_and_serial_runs_agree() {
    let project = wide_project().await;
    let serial = run(&project, 1).await.unwrap();
    let parallel = run(&project, 4).await.unwrap();
    assert_eq!(serial, parallel);

    let names: Vec<&str> = serial.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["in_dk", "in_fi", "in_no", "in_se", "everyone"]);
    let per_country: u64 = serial[..4].iter().map(|(_, r)| r).sum();
    assert_eq!(serial[4].1, per_country);
    assert_eq!(per_country, 40);
}

#[tokio::test]
async fn a_failing_model_stops_the_run() {
    let project = wide_project().await;
    project.write("models/in_dk.sql", "SELECT no_such_column FROM customers");
    let err = run(&project, 1).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("planning model 'in_dk'"),
        "{err:#}"
    );

    // One at a time: nothing after the failure starts, downstream included.
    let out = project.path().join("out");
    for name in ["in_fi", "in_no", "in_se", "everyone"] {
        assert!(!out.join(format!("{name}.parquet")).exists(), "{name}");
    }
}

#[tokio::test]
async fn a_failure_lets_running_models_finish() {
    let project = wide_project().await;
    project.write("models/in_dk.sql", "SELECT no_such_column FROM customers");
    run(&project, 4).await.unwrap_err();

    // The other models of the stage were already running; the next stage never starts.
    let out = project.path().join("out");
    for c in ["fi", "no", "se"] {
        assert!(out.join(format!("in_{c}.parquet")).is_file(), "{c}");
    }
    assert!(!out.join("everyone.parquet").exists());
}
