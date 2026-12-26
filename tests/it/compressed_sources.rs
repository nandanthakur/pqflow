use crate::common::TempProject;
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::checks::{self, FreshnessStatus};
use pqflow::internals::config::Config;
use pqflow::internals::event::Events;
use pqflow::internals::load_project;
use pqflow::internals::runner::{self, RunOptions};
use std::fs::File;
use std::time::{Duration, SystemTime};

const ROWS: &str = "(1, 'ann'), (2, 'bob'), (3, 'cy')";

fn project(sources: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n{sources}\n"),
    );
    project.write("models/m.sql", "SELECT * FROM t");
    std::fs::create_dir_all(project.path().join("data")).unwrap();
    project
}

/// Write `values` as `rel` with DataFusion's own writer, so the file is what
/// a real compressor of that kind produces.
async fn write_file(p: &TempProject, rel: &str, kind: &str, codec: &str, values: &str) {
    let path = p.path().join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let ctx = SessionContext::new();
    let mut options = Vec::new();
    if codec != "none" {
        options.push(format!("'format.compression' '{codec}'"));
    }
    if kind == "CSV" {
        options.push("'format.has_header' 'true'".to_string());
    }
    let options = if options.is_empty() {
        String::new()
    } else {
        format!("OPTIONS ({})", options.join(", "))
    };
    ctx.sql(&format!(
        "COPY (SELECT * FROM (VALUES {values}) AS t(id, name)) TO '{}' STORED AS {kind} {options}",
        path.display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    assert!(path.is_file(), "{rel} was not written as one file");
}

async fn build(p: &TempProject) -> anyhow::Result<Vec<String>> {
    let (cfg, dag) = load_project(p.path())?;
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let stats = runner::run_with(p.path(), &cfg, &dag, &options).await?;
    Ok(stats.into_iter().map(|s| s.name).collect())
}

async fn output(p: &TempProject) -> Vec<String> {
    let ctx = SessionContext::new();
    let out = p.path().join("out/m.parquet");
    ctx.register_parquet("m", out.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let batches = ctx
        .sql("SELECT id, name FROM m ORDER BY id, name")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&[batch]).unwrap();
        rows.extend(text.to_string().lines().skip(3).map(String::from));
    }
    rows.retain(|l| !l.starts_with('+'));
    rows
}

async fn read(p: &TempProject) -> Vec<String> {
    build(p).await.unwrap();
    output(p).await
}

async fn plain_rows(kind: &str, ext: &str) -> Vec<String> {
    let p = project(&format!("t = \"data/t.{ext}\""));
    write_file(&p, &format!("data/t.{ext}"), kind, "none", ROWS).await;
    read(&p).await
}

async fn single_file(kind: &str, ext: &str, codec: &str, comp_ext: &str) {
    let p = project(&format!("t = \"data/t.{ext}.{comp_ext}\""));
    write_file(&p, &format!("data/t.{ext}.{comp_ext}"), kind, codec, ROWS).await;
    let got = read(&p).await;
    assert_eq!(got.len(), 3, "{got:?}");
    assert_eq!(got, plain_rows(kind, ext).await);
}

macro_rules! codec_tests {
    ($($name:ident: $kind:literal, $ext:literal, $codec:literal, $comp:literal;)*) => {$(
        #[tokio::test]
        async fn $name() {
            single_file($kind, $ext, $codec, $comp).await;
        }
    )*};
}

codec_tests! {
    csv_gzip: "CSV", "csv", "gzip", "gz";
    csv_bzip2: "CSV", "csv", "bzip2", "bz2";
    csv_xz: "CSV", "csv", "xz", "xz";
    csv_zstd: "CSV", "csv", "zstd", "zst";
    json_gzip: "JSON", "json", "gzip", "gz";
    json_bzip2: "JSON", "json", "bzip2", "bz2";
    json_xz: "JSON", "json", "xz", "xz";
    json_zstd: "JSON", "json", "zstd", "zst";
}

async fn json_folder(codec: &str, comp_ext: &str) {
    let p = project("t = { path = \"data/d\", format = \"json\" }");
    write_file(
        &p,
        &format!("data/d/a.json.{comp_ext}"),
        "JSON",
        codec,
        "(1, 'ann')",
    )
    .await;
    write_file(
        &p,
        &format!("data/d/b.json.{comp_ext}"),
        "JSON",
        codec,
        "(2, 'bob'), (3, 'cy')",
    )
    .await;
    assert_eq!(read(&p).await, plain_rows("JSON", "json").await);
}

#[tokio::test]
async fn json_folders_of_each_codec() {
    for (codec, ext) in [
        ("gzip", "gz"),
        ("bzip2", "bz2"),
        ("xz", "xz"),
        ("zstd", "zst"),
    ] {
        json_folder(codec, ext).await;
    }
}

#[tokio::test]
async fn ndjson_zst_is_json() {
    let p = project("t = \"data/t.ndjson.zst\"");
    write_file(&p, "data/t.ndjson.zst", "JSON", "zstd", ROWS).await;
    assert_eq!(read(&p).await.len(), 3);
}

#[tokio::test]
async fn explicit_compression_reads_an_unnamed_file() {
    let p = project("t = { path = \"data/t.dat\", format = \"csv\", compression = \"gzip\" }");
    write_file(&p, "data/t.dat", "CSV", "gzip", ROWS).await;
    assert_eq!(read(&p).await, plain_rows("CSV", "csv").await);
}

#[tokio::test]
async fn explicit_none_reads_a_gz_name_as_plain() {
    let p = project("t = { path = \"data/t.csv.gz\", compression = \"none\" }");
    write_file(&p, "data/t.csv.gz", "CSV", "none", ROWS).await;
    assert_eq!(read(&p).await.len(), 3);
}

fn load_error(sources: &str) -> String {
    let p = project(sources);
    format!(
        "{:#}",
        load_project(p.path()).map(|_| ()).expect_err("load fails")
    )
}

#[test]
fn unknown_compression_fails_at_load() {
    let err = load_error("t = { path = \"data/t.csv\", compression = \"lzma\" }");
    assert!(err.contains("source 't'"), "{err}");
    assert!(err.contains("none, gzip, bzip2, xz or zstd"), "{err}");
    let err = load_error("t = { path = \"data/t.csv\", compression = 3 }");
    assert!(err.contains("none, gzip, bzip2, xz or zstd"), "{err}");
}

#[test]
fn compression_on_parquet_or_arrow_fails_at_load() {
    for sources in [
        "t = { path = \"data/t.parquet\", compression = \"gzip\" }",
        "t = { path = \"data/t.arrow\", compression = \"none\" }",
        "t = \"data/t.parquet.gz\"",
    ] {
        let err = load_error(sources);
        assert!(err.contains("source 't'"), "{err}");
        assert!(err.contains("only applies to csv and json"), "{err}");
    }
}

#[tokio::test]
async fn a_bare_gz_needs_a_format() {
    let err = load_error("t = \"data/orders.gz\"");
    assert!(err.contains("source 't'"), "{err}");
    assert!(err.contains("set format"), "{err}");
    let err = load_error("t = { path = \"data/t.dat\", compression = \"gzip\" }");
    assert!(err.contains("set format"), "{err}");

    let p = project("t = { path = \"data/orders.gz\", format = \"csv\" }");
    write_file(&p, "data/orders.gz", "CSV", "gzip", ROWS).await;
    assert_eq!(read(&p).await.len(), 3);
}

#[tokio::test]
async fn a_folder_of_gz_files_reads_all_of_them() {
    let p = project("t = { path = \"data/d\", format = \"csv\" }");
    write_file(&p, "data/d/a.csv.gz", "CSV", "gzip", "(1, 'ann')").await;
    write_file(
        &p,
        "data/d/b.csv.gz",
        "CSV",
        "gzip",
        "(2, 'bob'), (3, 'cy')",
    )
    .await;
    assert_eq!(read(&p).await.len(), 3);
}

async fn mixed_folder(extra: &str) -> TempProject {
    let p = project(&format!(
        "t = {{ path = \"data/d\", format = \"csv\"{extra} }}"
    ));
    write_file(&p, "data/d/orders.csv", "CSV", "none", "(1, 'ann')").await;
    write_file(
        &p,
        "data/d/orders.csv.gz",
        "CSV",
        "gzip",
        "(2, 'bob'), (3, 'cy')",
    )
    .await;
    p
}

#[tokio::test]
async fn a_mixed_folder_fails_naming_one_file_of_each_kind() {
    let p = mixed_folder("").await;
    let err = format!("{:#}", build(&p).await.unwrap_err());
    assert!(err.contains("source 't'"), "{err}");
    let folder = p.path().join("data/d");
    let folder = folder.display();
    assert!(
        err.contains(&format!("{folder}/orders.csv (none)")),
        "{err}"
    );
    assert!(
        err.contains(&format!("{folder}/orders.csv.gz (gzip)")),
        "{err}"
    );
    assert!(err.contains("compression ="), "{err}");
}

#[tokio::test]
async fn compression_picks_one_kind_of_a_mixed_folder() {
    let p = mixed_folder(", compression = \"gzip\"").await;
    assert_eq!(read(&p).await.len(), 2);
    let p = mixed_folder(", compression = \"none\"").await;
    assert_eq!(read(&p).await.len(), 1);
}

#[tokio::test]
async fn a_gzip_csv_without_a_header_is_read_by_position() {
    let p = project("t = { path = \"data/t.csv.gz\", has_header = false, delimiter = \";\" }");
    let ctx = SessionContext::new();
    // The writer has no delimiter-and-no-header combination we can lean on, so
    // write the file with it set explicitly.
    let path = p.path().join("data/t.csv.gz");
    ctx.sql(&format!(
        "COPY (SELECT * FROM (VALUES (1, 'ann'), (2, 'bob')) AS t(id, name)) TO '{}' \
         STORED AS CSV OPTIONS ('format.compression' 'gzip', 'format.has_header' 'false', \
         'format.delimiter' ';')",
        path.display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    p.write(
        "models/m.sql",
        "SELECT column_1 AS id, column_2 AS name FROM t",
    );
    assert_eq!(read(&p).await.len(), 2);
    let out = output(&p).await;
    assert!(out.iter().any(|l| l.contains("ann")), "{out:?}");
}

async fn headers_folder(second: &str) -> TempProject {
    let p = project("t = { path = \"data/d\", format = \"csv\" }");
    write_file(&p, "data/d/a.csv.gz", "CSV", "gzip", "(1, 'ann')").await;
    let ctx = SessionContext::new();
    ctx.sql(&format!(
        "COPY (SELECT * FROM (VALUES {second}) AS t(id, other)) TO '{}' STORED AS CSV \
         OPTIONS ('format.compression' 'gzip', 'format.has_header' 'true')",
        p.path().join("data/d/b.csv.gz").display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    p
}

#[tokio::test]
async fn gzip_folders_match_columns_by_header() {
    let p = headers_folder("(2, 'x')").await;
    p.write("models/m.sql", "SELECT id, name FROM t");
    assert_eq!(read(&p).await.len(), 2);
    let out = output(&p).await;
    assert!(out.iter().any(|l| l.contains("ann")), "{out:?}");
    p.write("models/m.sql", "SELECT id, name FROM t WHERE name IS NULL");
    assert_eq!(read(&p).await.len(), 1);
}

#[tokio::test]
async fn gzip_folders_with_clashing_types_fail() {
    let p = project("t = { path = \"data/d\", format = \"csv\" }");
    write_file(&p, "data/d/a.csv.gz", "CSV", "gzip", "(1, 'ann')").await;
    write_file(&p, "data/d/b.csv.gz", "CSV", "gzip", "('x', 'bob')").await;
    let err = format!("{:#}", build(&p).await.unwrap_err());
    assert!(
        err.contains("source 't'") && err.contains("column 'id'"),
        "{err}"
    );
}

#[tokio::test]
async fn changing_the_compression_rebuilds_only_its_readers() {
    let p = project("t = { path = \"data/d\", format = \"csv\" }\nu = \"data/u.csv\"");
    write_file(&p, "data/d/a.csv.gz", "CSV", "gzip", ROWS).await;
    write_file(&p, "data/u.csv", "CSV", "none", ROWS).await;
    p.write("models/n.sql", "SELECT * FROM u");
    let mut first = build(&p).await.unwrap();
    first.sort();
    assert_eq!(first, ["m", "n"]);
    assert!(build(&p).await.unwrap().is_empty());

    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\n\
         t = { path = \"data/d\", format = \"csv\", compression = \"gzip\" }\nu = \"data/u.csv\"\n",
    );
    assert_eq!(build(&p).await.unwrap(), ["m"]);
    assert!(build(&p).await.unwrap().is_empty());
}

#[tokio::test]
async fn rewriting_a_compressed_file_rebuilds_its_model() {
    let p = project("t = \"data/t.csv.gz\"");
    write_file(&p, "data/t.csv.gz", "CSV", "gzip", ROWS).await;
    assert_eq!(build(&p).await.unwrap(), ["m"]);
    assert!(build(&p).await.unwrap().is_empty());
    std::fs::remove_file(p.path().join("data/t.csv.gz")).unwrap();
    write_file(&p, "data/t.csv.gz", "CSV", "gzip", "(9, 'zed')").await;
    assert_eq!(build(&p).await.unwrap(), ["m"]);
    assert_eq!(output(&p).await.len(), 1);
}

#[tokio::test]
async fn freshness_uses_the_newest_compressed_file() {
    let p = project("t = { path = \"data/t.csv.gz\", freshness = \"24h\" }");
    write_file(&p, "data/t.csv.gz", "CSV", "gzip", ROWS).await;
    let cfg = Config::load(p.path(), &Events::default()).unwrap();
    let now = SystemTime::now();
    let status = |now| {
        let (path, cfg) = (p.path().to_path_buf(), &cfg);
        async move {
            checks::run_freshness(&path, cfg, now)
                .await
                .unwrap()
                .remove(0)
                .status
        }
    };
    assert!(matches!(status(now).await, FreshnessStatus::Fresh(_)));
    let later = now + Duration::from_secs(3 * 86400);
    assert!(matches!(status(later).await, FreshnessStatus::Stale(_)));
    let file = File::options()
        .write(true)
        .open(p.path().join("data/t.csv.gz"))
        .unwrap();
    file.set_modified(now - Duration::from_secs(48 * 3600))
        .unwrap();
    assert!(matches!(status(now).await, FreshnessStatus::Stale(_)));
}

#[tokio::test]
async fn catalog_shows_each_sources_compression() {
    let p = project(
        "z = \"data/z.csv.gz\"\nplain = \"data/p.csv\"\n\
         mixed = { path = \"data/mixed\", format = \"csv\" }\n\
         gone = \"data/gone.json.zst\"\npq = \"data/pq.parquet\"",
    );
    write_file(&p, "data/z.csv.gz", "CSV", "gzip", ROWS).await;
    write_file(&p, "data/p.csv", "CSV", "none", ROWS).await;
    write_file(&p, "data/mixed/a.csv", "CSV", "none", ROWS).await;
    write_file(&p, "data/mixed/b.csv.gz", "CSV", "gzip", ROWS).await;
    p.write("models/m.sql", "SELECT * FROM z");
    let (cfg, dag) = load_project(p.path()).unwrap();
    let json: serde_json::Value =
        serde_json::from_str(&to_json(&catalog(p.path(), &cfg, &dag).await.unwrap()).unwrap())
            .unwrap();
    let got: Vec<(String, serde_json::Value)> = json["sources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["name"].as_str().unwrap().to_string(),
                s["compression"].clone(),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            ("gone".to_string(), "zstd".into()),
            ("mixed".to_string(), serde_json::Value::Null),
            ("plain".to_string(), "none".into()),
            ("pq".to_string(), "none".into()),
            ("z".to_string(), "gzip".into()),
        ]
    );
    let reason = json["sources"][1]["reason"].as_str().unwrap();
    assert!(reason.contains("more than one compression"), "{reason}");
    let folder = p.path().join("data/mixed");
    assert!(
        reason.contains(&format!("such as {}/", folder.display())),
        "{reason}"
    );
}

#[tokio::test]
async fn a_gzip_csv_on_a_remote_store_is_read() {
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStore, ObjectStoreExt};
    use pqflow::internals::location::{use_store, Scheme};
    use std::sync::Arc;

    let local = project("t = \"data/t.csv.gz\"");
    write_file(&local, "data/t.csv.gz", "CSV", "gzip", ROWS).await;
    let bucket = format!("compressed-sources-{}", std::process::id());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let bytes = std::fs::read(local.path().join("data/t.csv.gz")).unwrap();
    store
        .put(&ObjectPath::from("data/t.csv.gz"), bytes.into())
        .await
        .unwrap();
    use_store(Scheme::S3, &bucket, store);

    let p = project(&format!("t = \"s3://{bucket}/data/t.csv.gz\""));
    assert_eq!(read(&p).await, plain_rows("CSV", "csv").await);
}
