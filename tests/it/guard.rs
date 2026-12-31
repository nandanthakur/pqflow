use crate::common::{write_events, TempProject};
use pqflow::internals::location::{Location, Scheme};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

fn remote(scheme: Scheme, bucket: &str, key: &str) -> Location {
    Location::Remote {
        scheme,
        bucket: bucket.into(),
        key: key.into(),
    }
}

fn s3(bucket: &str, key: &str) -> Location {
    remote(Scheme::S3, bucket, key)
}

fn local(path: &str) -> Location {
    Location::Local(PathBuf::from(path))
}

/// A project with a source `events` at `data/events.parquet` and one model `m`.
async fn project(output_dir: &str, source: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"{output_dir}\"\n[sources]\nevents = \"{source}\"\n"),
    );
    project.write("models/m.sql", "SELECT * FROM events");
    write_events(&project, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    project
}

/// Every file under `dir` with its bytes, plus every directory.
fn snapshot(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn walk(dir: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                out.insert(path.clone(), None);
                walk(&path, out);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                out.insert(path, Some(bytes));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, &mut out);
    out
}

/// Runs the project and returns the refusal message, asserting that nothing in
/// the project directory changed.
async fn refused(project: &TempProject) -> String {
    let before = snapshot(project.path());
    let loaded = load_project(project.path()).unwrap();
    let err = runner::run_with(&Work::on(&loaded), &RunOptions::default())
        .await
        .expect_err("run should be refused");
    assert_eq!(snapshot(project.path()), before, "run changed files");
    format!("{err:#}")
}

#[tokio::test]
async fn refuses_output_dir_equal_to_a_source() {
    let project = project("data/events.parquet", "data/events.parquet").await;
    let message = refused(&project).await;
    assert!(message.contains("source 'events'"), "{message}");
    assert!(message.contains("data/events.parquet"), "{message}");
    assert!(message.contains("change output_dir"), "{message}");
}

#[tokio::test]
async fn refuses_output_dir_inside_a_source_directory() {
    let project = project("data/out", "data").await;
    let message = refused(&project).await;
    assert!(message.contains("source 'events'"), "{message}");
    assert!(message.contains("data/out"), "{message}");
}

#[tokio::test]
async fn refuses_a_source_directory_inside_output_dir() {
    for output_dir in [".", "data"] {
        let project = project(output_dir, "data/events.parquet").await;
        let message = refused(&project).await;
        assert!(message.contains("source 'events'"), "{message}");
        assert!(message.contains("output_dir"), "{message}");
    }
}

#[tokio::test]
async fn refuses_a_model_file_that_is_a_source() {
    let project = project("out", "out/m.parquet").await;
    let message = refused(&project).await;
    assert!(message.contains("source 'events'"), "{message}");
    assert!(message.contains("model 'm' output"), "{message}");
    assert!(message.contains("out/m.parquet"), "{message}");
}

#[tokio::test]
async fn refuses_a_model_directory_that_is_a_source() {
    let project = project("out", "out/m").await;
    let message = refused(&project).await;
    assert!(message.contains("model 'm' output"), "{message}");
    assert!(message.contains("out/m"), "{message}");
}

#[tokio::test]
async fn refuses_a_model_staging_path_that_is_a_source() {
    let project = project("out", "out/.m.staging").await;
    let message = refused(&project).await;
    assert!(message.contains("model 'm' staging"), "{message}");
}

#[tokio::test]
async fn refuses_dotdot_spellings() {
    let output_dotdot = project("data/../data", "data/events.parquet").await;
    let message = refused(&output_dotdot).await;
    assert!(message.contains("source 'events'"), "{message}");

    let source_dotdot = project("data", "data/../data/events.parquet").await;
    refused(&source_dotdot).await;
}

#[tokio::test]
async fn guards_models_the_selection_leaves_out() {
    let project = project("out", "out/other.parquet").await;
    project.write("models/other.sql", "SELECT * FROM events");
    let loaded = load_project(project.path()).unwrap();
    let selected = BTreeSet::from(["m".to_string()]);
    let options = RunOptions {
        selected: Some(&selected),
        ..RunOptions::default()
    };
    let err = runner::run_with(&Work::on(&loaded), &options)
        .await
        .expect_err("run should be refused");
    let message = format!("{err:#}");
    assert!(message.contains("model 'other' output"), "{message}");
    assert!(!project.path().join("out").exists());
}

#[tokio::test]
async fn guards_views() {
    let project = project("out", "out/v.parquet").await;
    project.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT * FROM events",
    );
    let message = refused(&project).await;
    assert!(message.contains("model 'v' output"), "{message}");
}

#[cfg(unix)]
#[tokio::test]
async fn refuses_a_symlink_to_the_source_directory() {
    let project = project("alias/out", "data").await;
    std::os::unix::fs::symlink(project.path().join("data"), project.path().join("alias")).unwrap();
    let message = refused(&project).await;
    assert!(message.contains("source 'events'"), "{message}");
}

#[tokio::test]
async fn runs_when_outputs_are_apart_from_sources() {
    let project = project("out", "data/events.parquet").await;
    let loaded = load_project(project.path()).unwrap();
    runner::run_with(&Work::on(&loaded), &RunOptions::default())
        .await
        .unwrap();
    assert!(project.path().join("out/m.parquet").exists());
}

#[test]
fn s3_keys_overlap_at_slash_boundaries_in_the_same_bucket() {
    assert!(s3("b", "data").overlaps(&s3("b", "data")));
    assert!(s3("b", "data").overlaps(&s3("b", "data/x")));
    assert!(s3("b", "data/x").overlaps(&s3("b", "data")));
    assert!(s3("b", "").overlaps(&s3("b", "data/x")));
    assert!(s3("b", "data/x").overlaps(&s3("b", "")));
    assert!(!s3("b", "data").overlaps(&s3("b", "data2")));
    assert!(!s3("b", "data2").overlaps(&s3("b", "data")));
    assert!(!s3("b1", "data").overlaps(&s3("b2", "data")));
    assert!(!s3("b1", "").overlaps(&s3("b2", "")));
}

#[test]
fn remote_locations_overlap_only_within_one_scheme() {
    let (gs, az) = (Scheme::Gcs, Scheme::Azure);
    assert!(!s3("b", "x").overlaps(&remote(gs, "b", "x")));
    assert!(!remote(gs, "b", "").overlaps(&s3("b", "")));
    assert!(remote(az, "b", "x").overlaps(&remote(az, "b", "x/y")));
    assert!(!remote(az, "b", "x").overlaps(&remote(az, "b", "xy")));
    assert!(remote(gs, "b", "").overlaps(&remote(gs, "b", "x")));
    assert!(!remote(gs, "b", "x").overlaps(&remote(gs, "c", "x")));
}

#[test]
fn local_and_remote_never_overlap() {
    for scheme in [Scheme::S3, Scheme::Gcs, Scheme::Azure] {
        assert!(!local("/data").overlaps(&remote(scheme, "b", "")));
        assert!(!remote(scheme, "b", "data").overlaps(&local("/data")));
    }
}

#[test]
fn local_paths_overlap_by_ancestry_after_resolving_dotdot() {
    let project = TempProject::new();
    let root = project.path();
    let loc = |rel: &str| Location::Local(root.join(rel));
    assert!(loc("data").overlaps(&loc("data/x/y")));
    assert!(loc("data/x/y").overlaps(&loc("data")));
    assert!(loc("data/../data").overlaps(&loc("data/x")));
    assert!(loc("a/../b").overlaps(&loc("b")));
    assert!(!loc("data").overlaps(&loc("data2")));
    assert!(!loc("a/../b").overlaps(&loc("a")));
}

/// Every source is compared with every path of every model, but the disk is asked only once for
/// each path. Asked for each pair, this takes many times the limit.
#[tokio::test]
async fn many_sources_and_models_are_checked_quickly() {
    const MANY: usize = 300;
    // The deeper the folder, the more there is to ask about a path in it.
    let out = "deep/".repeat(30);
    let project = project(&out, "data/events.parquet").await;
    let mut config =
        format!("output_dir = \"{out}\"\n[sources]\nevents = \"data/events.parquet\"\n");
    for i in 0..MANY {
        config.push_str(&format!("s{i} = \"data/s{i}.parquet\"\n"));
        project.write(&format!("models/m{i}.sql"), &format!("SELECT * FROM s{i}"));
    }
    project.write("pqflow.toml", &config);
    let loaded = load_project(project.path()).unwrap();
    let only = BTreeSet::from(["m".to_string()]);
    let options = RunOptions {
        selected: Some(&only),
        ..RunOptions::default()
    };
    let start = std::time::Instant::now();
    runner::run_with(&Work::on(&loaded), &options)
        .await
        .unwrap();
    let took = start.elapsed();
    assert!(took.as_secs() < 5, "{took:?}");
}

#[tokio::test]
async fn refuses_an_output_that_is_a_symlink_to_the_source() {
    let project = project("out", "data/events.parquet").await;
    std::fs::create_dir(project.path().join("out")).unwrap();
    std::os::unix::fs::symlink(project.path().join("data"), project.path().join("out/m")).unwrap();
    let err = refused(&project).await;
    assert!(err.contains("overlaps model 'm' output"), "{err}");
}
