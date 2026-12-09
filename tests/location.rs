mod common;

use common::TempProject;
use datafusion::prelude::SessionContext;
use pqflow::config::Config;
use pqflow::location::Location;
use std::path::{Path, PathBuf};

fn s3(bucket: &str, key: &str) -> Location {
    Location::S3 {
        bucket: bucket.into(),
        key: key.into(),
    }
}

#[test]
fn parses_local_paths_against_the_project() {
    let project = Path::new("/proj");
    assert_eq!(
        Location::parse(project, "target/pqflow").unwrap(),
        Location::Local(PathBuf::from("/proj/target/pqflow"))
    );
    assert_eq!(
        Location::parse(project, "/abs/data.parquet").unwrap(),
        Location::Local(PathBuf::from("/abs/data.parquet"))
    );
}

#[test]
fn parses_s3_urls() {
    let p = Path::new(".");
    assert_eq!(
        Location::parse(p, "s3://b/a/c.parquet").unwrap(),
        s3("b", "a/c.parquet")
    );
    assert_eq!(Location::parse(p, "s3://b/out/").unwrap(), s3("b", "out"));
    assert_eq!(Location::parse(p, "s3://b").unwrap(), s3("b", ""));
}

#[test]
fn rejects_other_schemes_and_missing_buckets() {
    let p = Path::new(".");
    let err = Location::parse(p, "gs://b/x").unwrap_err();
    assert!(
        err.to_string().contains("only local paths and s3://"),
        "{err}"
    );
    let err = Location::parse(p, "s3:///x").unwrap_err();
    assert!(err.to_string().contains("has no bucket"), "{err}");
}

#[test]
fn joins_and_renders() {
    assert_eq!(s3("b", "").join("m.parquet"), s3("b", "m.parquet"));
    assert_eq!(s3("b", "out").join("m"), s3("b", "out/m"));
    assert_eq!(s3("b", "out").join("m").url(), "s3://b/out/m");
    assert_eq!(s3("b", "out").bucket(), Some("b"));
    let local = Location::Local(PathBuf::from("/x"));
    assert_eq!(local.join("m.parquet").url(), "/x/m.parquet");
    assert_eq!(local.bucket(), None);
}

#[test]
fn loads_a_config_with_s3_paths() {
    let cfg: Config = toml::from_str(
        "output_dir = \"s3://lake/out\"\n[sources]\norders = \"s3://lake/raw/orders.parquet\"\n",
    )
    .unwrap();
    assert_eq!(cfg.output_dir, "s3://lake/out");
    assert_eq!(
        Location::parse(Path::new("."), &cfg.sources["orders"].path).unwrap(),
        s3("lake", "raw/orders.parquet")
    );
}

#[tokio::test]
async fn local_exists_size_and_remove() {
    let project = TempProject::new();
    let ctx = SessionContext::new();
    let dir = Location::Local(project.path().join("out/m"));
    std::fs::create_dir_all(project.path().join("out/m/k=1")).unwrap();
    project.write("out/m/a.parquet", "12345");
    project.write("out/m/k=1/b.parquet", "123");

    assert!(dir.exists(&ctx).await.unwrap());
    assert_eq!(dir.size(&ctx).await.unwrap(), 8);
    dir.remove(&ctx).await.unwrap();
    assert!(!dir.exists(&ctx).await.unwrap());
    // Removing something that is not there is fine.
    dir.remove(&ctx).await.unwrap();
}
