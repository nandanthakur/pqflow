//! `[cluster]` without a cluster: its settings, where a model runs, and what
//! happens when the scheduler can't be reached. `tests/it/cluster.rs` has the
//! tests that need one.

use crate::common::TempProject;
use pqflow::internals::load_project;
use std::process::{Command, Output};

fn pqflow(project: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("--project")
        .arg(project.path())
        .args(args)
        .output()
        .unwrap()
}

fn project(cluster: &str, model: &str) -> TempProject {
    let project = TempProject::new();
    project.write("orders.csv", "id,amount\n1,10\n2,20\n");
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\norders = \"orders.csv\"\n{cluster}\n"),
    );
    project.write("models/big.sql", model);
    project
}

fn load_error(cluster: &str, model: &str) -> String {
    let project = project(cluster, model);
    format!("{:#}", load_project(project.path()).unwrap_err())
}

const SELECT: &str = "SELECT * FROM orders";

#[test]
fn a_scheduler_gets_the_default_port_and_min_input() {
    let project = project("[cluster]\nscheduler = \"df://cluster.internal\"", SELECT);
    let loaded = load_project(project.path()).unwrap();
    let cluster = loaded.config().cluster.as_ref().unwrap();
    assert_eq!(cluster.scheduler, "df://cluster.internal:50050");
    assert_eq!(cluster.min_input.text, "10GB");
}

#[test]
fn a_bad_scheduler_is_refused_without_printing_it() {
    for bad in [
        "localhost:50050",
        "df://",
        "df://me:hunter2@host:1",
        "df://host/x",
        "df://h:x",
    ] {
        let e = load_error(&format!("[cluster]\nscheduler = \"{bad}\""), SELECT);
        assert!(e.contains("[cluster] scheduler must be"), "{bad}: {e}");
        assert!(!e.contains("hunter2"), "{e}");
    }
}

#[test]
fn a_bad_min_input_is_refused() {
    let e = load_error(
        "[cluster]\nscheduler = \"df://h\"\nmin_input = \"10\"",
        SELECT,
    );
    assert!(e.contains("min_input must be a string such as"), "{e}");
}

#[test]
fn always_needs_a_cluster() {
    let e = load_error("", &format!("-- pqflow: cluster=always\n{SELECT}"));
    assert!(
        e.contains("model 'big' sets cluster = \"always\", but"),
        "{e}"
    );
}

#[test]
fn cluster_is_always_or_never_and_not_for_views() {
    let e = load_error("", &format!("-- pqflow: cluster=maybe\n{SELECT}"));
    assert!(
        e.contains("cluster must be always or never, got 'maybe'"),
        "{e}"
    );
    let view = "-- pqflow: materialized=view\n-- pqflow: cluster=never\nSELECT 1 AS n";
    let e = load_error("", view);
    assert!(
        e.contains("model 'big' is a view and cannot set cluster"),
        "{e}"
    );
}

#[cfg(not(feature = "cluster"))]
#[test]
fn a_run_without_the_feature_names_it_and_writes_nothing() {
    let project = project("[cluster]\nscheduler = \"df://127.0.0.1:1\"", SELECT);
    let run = pqflow(&project, &["run"]);
    assert!(!run.status.success());
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(stderr.contains("--features cluster"), "{stderr}");
    assert!(!project.path().join("out").exists());
    // Nothing else needs the cluster.
    let query = pqflow(&project, &["query", "SELECT * FROM orders"]);
    assert!(query.status.success());
}

#[cfg(feature = "cluster")]
mod with_the_feature {
    use super::*;
    use datafusion::prelude::*;
    use object_store::memory::InMemory;
    use pqflow::internals::location::{register_object_stores, use_store, Location, Scheme};
    use pqflow::internals::runner::{run_with, RunOptions};
    use pqflow::internals::Work;
    use std::sync::Arc;

    #[test]
    fn a_model_with_a_local_input_runs_here() {
        let project = project(
            "[cluster]\nscheduler = \"df://127.0.0.1:1\"\nmin_input = \"1MB\"",
            SELECT,
        );
        let run = pqflow(&project, &["run", "--explain"]);
        let stdout = String::from_utf8_lossy(&run.stdout);
        assert!(run.status.success(), "{stdout}");
        assert!(
            stdout.contains("big runs here: source 'orders' is not on s3://"),
            "{stdout}"
        );
        assert!(!stdout.contains("(cluster)"), "{stdout}");
    }

    #[test]
    fn always_with_a_local_input_fails_naming_it() {
        let project = project(
            "[cluster]\nscheduler = \"df://127.0.0.1:1\"",
            &format!("-- pqflow: cluster=always\n{SELECT}"),
        );
        let run = pqflow(&project, &["run"]);
        assert!(!run.status.success());
        let stderr = String::from_utf8_lossy(&run.stderr);
        assert!(
            stderr.contains("workers cannot read source 'orders': is not on s3://"),
            "{stderr}"
        );
    }

    /// A project whose source is in an in-memory S3 bucket.
    async fn on_s3(bucket: &str, cluster: &str) -> TempProject {
        let store = Arc::new(InMemory::new());
        use_store(Scheme::S3, bucket, store);
        let project = TempProject::new();
        let url = format!("s3://{bucket}/orders/orders.parquet");
        let ctx = SessionContext::new();
        let location = Location::parse(project.path(), &url).unwrap();
        register_object_stores(&ctx, [&location]).unwrap();
        let rows = ctx.sql("SELECT 1 AS id, 'a' AS country").await.unwrap();
        rows.write_parquet(&url, Default::default(), None)
            .await
            .unwrap();
        project.write(
            "pqflow.toml",
            &format!("output_dir = \"out\"\n[sources]\norders = \"{url}\"\n[cluster]\n{cluster}\n"),
        );
        project.write("models/big.sql", SELECT);
        project
    }

    #[tokio::test]
    async fn a_small_model_runs_here() {
        let project = on_s3("cluster-small", "scheduler = \"df://127.0.0.1:1\"").await;
        let loaded = load_project(project.path()).unwrap();
        let stats = run_with(&Work::on(&loaded), &RunOptions::default()).await;
        assert!(!stats.unwrap()[0].cluster);
    }

    #[tokio::test]
    async fn an_unreachable_scheduler_fails_the_model_and_keeps_its_output() {
        let project = on_s3("cluster-unreachable", "scheduler = \"df://127.0.0.1:1\"").await;
        let loaded = load_project(project.path()).unwrap();
        run_with(&Work::on(&loaded), &RunOptions::default())
            .await
            .unwrap();
        let output = project.path().join("out/big.parquet");
        let before = std::fs::read(&output).unwrap();

        project.write(
            "models/big.sql",
            &format!("-- pqflow: cluster=always\n{SELECT}"),
        );
        let loaded = load_project(project.path()).unwrap();
        let e = run_with(&Work::on(&loaded), &RunOptions::default())
            .await
            .unwrap_err();
        let e = format!("{e:#}");
        assert!(
            e.contains("cannot reach the Ballista scheduler at df://127.0.0.1:1"),
            "{e}"
        );
        assert_eq!(std::fs::read(&output).unwrap(), before);
    }
}
