use crate::common::TempProject;
use datafusion::prelude::SessionContext;
use pqflow::internals::location::{Location, Scheme};
use pqflow::internals::Loading;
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
fn parses_gs_and_az_urls() {
    let p = Path::new(".");
    assert_eq!(
        Location::parse(p, "gs://b/a/c.parquet").unwrap(),
        remote(Scheme::Gcs, "b", "a/c.parquet")
    );
    assert_eq!(
        Location::parse(p, "gs://b/out/").unwrap(),
        remote(Scheme::Gcs, "b", "out")
    );
    assert_eq!(
        Location::parse(p, "az://c/a/c.parquet").unwrap(),
        remote(Scheme::Azure, "c", "a/c.parquet")
    );
    assert_eq!(
        Location::parse(p, "az://c/out/").unwrap(),
        remote(Scheme::Azure, "c", "out")
    );
    assert_eq!(
        Location::parse(p, "az://c").unwrap(),
        remote(Scheme::Azure, "c", "")
    );
}

#[test]
fn rejects_unsupported_schemes() {
    let p = Path::new(".");
    for text in [
        "abfss://c@acct.dfs.core.windows.net/x",
        "ftp://x/y",
        "S3://bucket/key",
    ] {
        let err = Location::parse(p, text).unwrap_err().to_string();
        assert!(
            err.contains(&format!("unsupported location '{text}'")),
            "{err}"
        );
        for form in ["s3://", "gs://", "az://"] {
            assert!(err.contains(form), "{err}");
        }
    }
}

#[test]
fn refuses_plain_http_outside_this_machine() {
    let err = Location::parse(Path::new("."), "http://x")
        .unwrap_err()
        .to_string();
    assert!(err.contains("plain http://"), "{err}");
}

#[test]
fn parses_web_addresses() {
    let p = Path::new(".");
    for (text, scheme) in [
        ("https://example.com/a/b.parquet", Scheme::Https),
        ("HTTPS://example.com/a/b.parquet", Scheme::Https),
        ("http://127.0.0.1:8080/a/b.parquet", Scheme::Http),
    ] {
        let loc = Location::parse(p, text).unwrap();
        assert_eq!(loc.scheme(), Some(scheme));
        assert!(loc.is_web());
    }
    assert_eq!(
        Location::parse(p, "https://example.com:8443/a/b.parquet").unwrap(),
        remote(Scheme::Https, "example.com:8443", "a/b.parquet")
    );
}

#[test]
fn rejects_missing_buckets_and_containers() {
    let p = Path::new(".");
    for text in ["s3:///x", "gs:///x"] {
        let err = Location::parse(p, text).unwrap_err().to_string();
        assert!(err.contains("has no bucket"), "{err}");
    }
    let err = Location::parse(p, "az:///x").unwrap_err().to_string();
    assert!(err.contains("has no container"), "{err}");
}

#[test]
fn joins_and_renders() {
    assert_eq!(s3("b", "").join("m.parquet"), s3("b", "m.parquet"));
    assert_eq!(s3("b", "out").join("m"), s3("b", "out/m"));
    assert_eq!(s3("b", "out").bucket(), Some("b"));
    for (scheme, prefix) in [
        (Scheme::S3, "s3"),
        (Scheme::Gcs, "gs"),
        (Scheme::Azure, "az"),
    ] {
        let out = remote(scheme, "b", "out");
        assert_eq!(out.join("m"), remote(scheme, "b", "out/m"));
        assert_eq!(remote(scheme, "b", "").join("m"), remote(scheme, "b", "m"));
        assert_eq!(out.join("m").url(), format!("{prefix}://b/out/m"));
        assert_eq!(out.bucket(), Some("b"));
        assert_eq!(
            Location::parse(Path::new("."), &out.join("m").url()).unwrap(),
            out.join("m")
        );
    }
    let local = Location::Local(PathBuf::from("/x"));
    assert_eq!(local.join("m.parquet").url(), "/x/m.parquet");
    assert_eq!(local.bucket(), None);
}

#[test]
fn loads_a_config_with_s3_paths() {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "output_dir = \"s3://lake/out\"\n[sources]\norders = \"s3://lake/raw/orders.parquet\"\n",
    );
    let cfg = Loading::of(p.path()).config().unwrap();
    assert_eq!(cfg.output_dir, "s3://lake/out");
    assert_eq!(
        Location::parse(Path::new("."), cfg.sources["orders"].path().unwrap()).unwrap(),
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

#[tokio::test]
async fn moves_across_schemes_or_buckets_are_refused() {
    let ctx = SessionContext::new();
    let (gs, az) = (Scheme::Gcs, Scheme::Azure);
    let cases = [
        (s3("b", "x"), remote(gs, "b", "y")),
        (s3("b", "x"), s3("c", "y")),
        (remote(az, "c", "x"), remote(gs, "c", "x")),
    ];
    for (from, to) in cases {
        for err in [
            from.rename_to(&ctx, &to).await.unwrap_err(),
            from.move_into(&ctx, &to).await.unwrap_err(),
        ] {
            let err = err.to_string();
            assert!(
                err.contains(&from.url()) && err.contains(&to.url()),
                "{err}"
            );
        }
    }
}
