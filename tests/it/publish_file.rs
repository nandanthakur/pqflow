//! `publish = { type = "file" }`: copying a model's output into a file. The clouds' part is in
//! `s3.rs`, `gcs.rs` and `azure.rs`; here a bucket is in memory.

use crate::common::{fake_store::FakeStore, TempProject};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::location::{use_store, Scheme};
use pqflow::{Project, RunOptions};
use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;

fn cli(p: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .env("pqflow_test_exports", "exports")
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap()
}

pub(crate) fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

pub(crate) fn succeeds(p: &TempProject, args: &[&str]) -> String {
    let o = cli(p, args);
    assert!(o.status.success(), "{args:?}: {}", text(&o));
    text(&o)
}

pub(crate) fn fails(p: &TempProject, args: &[&str]) -> String {
    let o = cli(p, args);
    assert!(!o.status.success(), "{args:?}: {}", text(&o));
    text(&o)
}

/// A project with a CSV source `t` and the model `m`, published as `publish` says.
pub(crate) fn project(publish: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("data/t.csv", "id,n\n1,10\n2,20\n");
    config(&p, "", &format!("[models.m]\npublish = {publish}\n"));
    p.write("models/m.sql", sql);
    p
}

pub(crate) fn config(p: &TempProject, sources: &str, models: &str) {
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n{sources}\n{models}"),
    );
}

pub(crate) fn read(p: &TempProject, file: &str) -> String {
    std::fs::read_to_string(p.path().join(file)).unwrap()
}

/// The names in a folder of the project, sorted.
pub(crate) fn names(folder: &Path) -> Vec<String> {
    let entries = std::fs::read_dir(folder).unwrap();
    let mut names: Vec<String> = entries
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

const TYPES: &str = "SELECT id, CAST(n AS DECIMAL(10, 2)) AS amount, 'a, \"b\"' AS label, \
                     CASE WHEN id = 1 THEN 1.5 END AS ratio, id = 1 AS first, \
                     DATE '2026-01-02' AS day, TIMESTAMP '2026-01-02 03:04:05' AS ts \
                     FROM t ORDER BY id";

/// What is published is read back by a source with the same settings.
#[test]
fn every_format_is_read_back_with_the_same_settings() {
    for (file, settings) in [
        ("m.parquet", ""),
        ("m.csv", ""),
        ("m.csv.gz", ""),
        ("m.json", ""),
        ("m.jsonl.zst", ""),
        ("m.arrow", ""),
        (
            "m.dat",
            ", format = \"csv\", delimiter = \";\", compression = \"xz\"",
        ),
        ("m.txt", ", format = \"json\", compression = \"bzip2\""),
    ] {
        let at = format!("path = \"exports/daily files/{file}\"{settings}");
        let p = project(&format!("{{ type = \"file\", {at} }}"), TYPES);
        let out = succeeds(&p, &["run"]);
        assert!(
            out.contains(&format!("published 2 rows to exports/daily files/{file}")),
            "{out}"
        );
        assert_eq!(names(&p.path().join("exports/daily files")), [file]);

        let q = TempProject::new();
        std::fs::create_dir_all(q.path().join("exports/daily files")).unwrap();
        let from = p.path().join("exports/daily files").join(file);
        std::fs::copy(from, q.path().join("exports/daily files").join(file)).unwrap();
        q.write(
            "pqflow.toml",
            &format!("output_dir = \"out\"\n[sources]\nback = {{ {at} }}\n"),
        );
        let sql = "SELECT id, amount, label, ratio, first, day, ts FROM back ORDER BY id";
        let rows = succeeds(&q, &["query", sql]);
        for value in ["10.0", "a, \"b\"", "1.5", "true", "2026-01-02T03:04:05"] {
            assert!(rows.contains(value), "{file} has no {value}: {rows}");
        }
    }
}

#[test]
fn a_csv_file_is_written_as_set() {
    let sql = "SELECT id, 'x;y' AS label FROM t ORDER BY id";
    let p = project("{ type = \"file\", path = \"exports/m.csv\" }", sql);
    succeeds(&p, &["run"]);
    assert_eq!(read(&p, "exports/m.csv"), "id,label\n1,x;y\n2,x;y\n");

    // Other settings of the same file publish it again, without a build.
    let publish = "{ type = \"file\", path = \"${pqflow_test_exports}/m.csv\", \
                   delimiter = \";\", has_header = false }";
    config(&p, "", &format!("[models.m]\npublish = {publish}\n"));
    let out = succeeds(&p, &["run"]);
    assert!(
        out.contains("0 models built") || out.contains("up to date"),
        "{out}"
    );
    assert_eq!(read(&p, "exports/m.csv"), "1;\"x;y\"\n2;\"x;y\"\n");

    let before = std::fs::metadata(p.path().join("exports/m.csv")).unwrap();
    let out = succeeds(&p, &["run"]);
    assert!(!out.contains("published"), "{out}");
    let after = std::fs::metadata(p.path().join("exports/m.csv")).unwrap();
    assert_eq!(before.modified().unwrap(), after.modified().unwrap());
}

#[test]
fn an_output_without_rows_replaces_the_file() {
    for file in ["m.parquet", "m.csv", "m.json", "m.arrow", "m.csv.gz"] {
        let publish = format!("{{ type = \"file\", path = \"exports/{file}\" }}");
        let p = project(&publish, "SELECT id, n FROM t");
        succeeds(&p, &["run"]);
        let full = std::fs::read(p.path().join("exports").join(file)).unwrap();
        p.write("models/m.sql", "SELECT id, n FROM t WHERE id > 5");
        let out = succeeds(&p, &["run"]);
        assert!(out.contains("published 0 rows"), "{file}: {out}");
        let empty = std::fs::read(p.path().join("exports").join(file)).unwrap();
        assert_ne!(full, empty, "{file}");
        assert_eq!(names(&p.path().join("exports")), [file]);
        match file {
            "m.csv" => assert_eq!(empty, b"id,n\n"),
            "m.json" => assert!(empty.is_empty()),
            _ => {}
        }
    }
}

/// Many row groups, which DataFusion would read and write side by side.
#[test]
fn the_rows_keep_the_order_of_the_output() {
    let p = project("{ type = \"file\", path = \"m.csv\" }", "SELECT 1");
    p.write(
        "models/m.sql",
        "-- pqflow: max_row_group_size=1000\n\
         SELECT value AS id, repeat('x', 100) AS label \
         FROM generate_series(1, 300000) ORDER BY value DESC",
    );
    succeeds(&p, &["run"]);
    let file = read(&p, "m.csv");
    let ids = file
        .lines()
        .skip(1)
        .map(|l| l.split(',').next().unwrap().parse::<u32>().unwrap());
    assert!(ids.eq((1..=300_000).rev()));
}

/// A view's SQL runs when it is published, so it can fail in the middle.
#[test]
fn a_failure_part_way_keeps_the_old_file() {
    for file in ["m.parquet", "m.csv", "m.json", "m.arrow"] {
        let publish = format!("{{ type = \"file\", path = \"exports/{file}\" }}");
        let p = project(
            &publish,
            "-- pqflow: materialized=view\nSELECT id, 100 / (id - 200000) AS n \
             FROM (SELECT value AS id FROM generate_series(1, 100000))",
        );
        succeeds(&p, &["run"]);
        let old = std::fs::read(p.path().join("exports").join(file)).unwrap();
        p.write(
            "models/m.sql",
            "-- pqflow: materialized=view\nSELECT id, 100 / (id - 200000) AS n \
             FROM (SELECT value AS id FROM generate_series(1, 300000))",
        );
        let out = fails(&p, &["run"]);
        let wants = format!("publishing model 'm' to exports/{file}");
        assert!(out.contains(&wants), "{out}");
        assert!(out.to_lowercase().contains("divide by zero"), "{out}");
        let now = std::fs::read(p.path().join("exports").join(file)).unwrap();
        assert!(old == now, "{file} changed");
        assert_eq!(names(&p.path().join("exports")), [file]);
    }
}

#[test]
fn a_model_with_a_key_publishes_all_its_rows() {
    let p = project("{ type = \"file\", path = \"m.csv\" }", "SELECT 1");
    p.write(
        "models/m.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n\
         -- pqflow: unique_key=id\nSELECT id, n FROM t",
    );
    succeeds(&p, &["run"]);
    p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n");
    let out = succeeds(&p, &["run"]);
    assert!(out.contains("published 3 rows to m.csv"), "{out}");
    assert_eq!(read(&p, "m.csv").lines().count(), 4);
}

#[test]
fn a_nested_column_cannot_be_csv() {
    let sql = "SELECT id, make_array(n) AS list FROM t";
    let p = project("{ type = \"file\", path = \"m.csv\" }", sql);
    let out = fails(&p, &["run"]);
    assert!(
        out.contains("column 'list'") && out.contains("CSV"),
        "{out}"
    );
    assert!(out.contains("write to_json(list) in"), "{out}");
    assert!(!p.path().join("m.csv").exists());

    config(
        &p,
        "",
        "[models.m]\npublish = { type = \"file\", path = \"m.json\" }\n",
    );
    succeeds(&p, &["run"]);
    assert!(read(&p, "m.json").contains("{\"id\":1,\"list\":[10]}"));
}

#[test]
fn a_folder_at_the_path_is_left_alone() {
    let p = project("{ type = \"file\", path = \"m.csv\" }", "SELECT * FROM t");
    std::fs::create_dir_all(p.path().join("m.csv")).unwrap();
    p.write("m.csv/mine.txt", "mine");
    let out = fails(&p, &["run"]);
    assert!(out.contains("is a folder"), "{out}");
    assert_eq!(read(&p, "m.csv/mine.txt"), "mine");
}

#[test]
fn bad_settings_are_load_errors_that_name_the_model() {
    for (settings, wants) in [
        ("format = \"csv\"", "needs a path"),
        ("path = 5", "path must be a string"),
        ("path = \"exports/\"", "a folder"),
        ("path = \"exports/m\"", "does not say its format"),
        ("path = \"m.xlsx\"", "can't be written"),
        ("path = \"m.csv\", format = \"excel\"", "can't be written"),
        (
            "path = \"m.csv\", format = \"yaml\"",
            "format \"yaml\" is not supported",
        ),
        ("path = \"m.csv\", format = \"xml\"", "can't be written"),
        (
            "path = \"m.parquet\", compression = \"gzip\"",
            "compression only applies",
        ),
        (
            "path = \"m.json\", delimiter = \";\"",
            "delimiter only applies to csv",
        ),
        (
            "path = \"m.json\", has_header = true",
            "has_header only applies to csv",
        ),
        (
            "path = \"m.csv\", sheet = \"a\"",
            "\"sheet\" does not apply",
        ),
        ("path = \"m*.csv\"", "must not have"),
        ("path = \"https://example.com/m.csv\"", "web address"),
        ("path = \"ftp://example.com/m.csv\"", "unsupported location"),
        ("path = \"s3://bucket\"", "names no file"),
    ] {
        let p = project(&format!("{{ type = \"file\", {settings} }}"), "SELECT 1");
        let e = fails(&p, &["dag"]);
        assert!(
            e.contains("model 'm': publish: ") && e.contains(wants),
            "{settings}: {e}"
        );
    }
}

#[test]
fn a_file_the_project_needs_is_never_replaced() {
    for (path, wants) in [
        ("data/t.csv", "source 't'"),
        ("data/t.csv/m.csv", "source 't'"),
        ("folder/m.csv", "source 'f'"),
        ("./folder/../folder/m.csv", "source 'f'"),
        ("out/m.csv", "output_dir"),
        ("models/m.csv", "models"),
        ("data_tests/m.csv", "data_tests"),
        ("s3://bucket/in/m.csv", "source 'b'"),
    ] {
        let p = project("", "SELECT * FROM t");
        let models = format!("[models.m]\npublish = {{ type = \"file\", path = \"{path}\" }}\n");
        config(&p, "f = \"folder\"\nb = \"s3://bucket/in\"", &models);
        let e = fails(&p, &["dag"]);
        assert!(e.contains("model 'm'") && e.contains(wants), "{path}: {e}");
    }
    let p = project(
        "{ type = \"file\", path = \"pqflow.toml\", format = \"csv\" }",
        "SELECT 1",
    );
    assert!(fails(&p, &["dag"]).contains("pqflow.toml"));
}

#[test]
fn two_models_cannot_publish_to_one_file() {
    let p = project("", "SELECT * FROM t");
    p.write("models/n.sql", "SELECT * FROM t");
    config(
        &p,
        "",
        "[models.m]\npublish = { type = \"file\", path = \"x/a.csv\" }\n\
         [models.n]\npublish = { type = \"file\", path = \"./x/a.csv\", delimiter = \";\" }\n",
    );
    let e = fails(&p, &["dag"]);
    assert!(e.contains("models 'm' and 'n' both publish"), "{e}");
}

#[test]
fn the_catalog_shows_the_file() {
    let p = project("{ type = \"file\", path = \"x/m.csv\" }", "SELECT * FROM t");
    let catalog = succeeds(&p, &["catalog"]);
    let catalog: serde_json::Value = serde_json::from_str(&catalog).unwrap();
    let publish = &catalog["models"][0]["settings"]["publish"];
    assert_eq!(publish["type"], "file");
    assert_eq!(publish["table"], "x/m.csv");
}

/// The bucket is only a destination, so nothing else gives the run its store.
#[tokio::test]
async fn publishes_to_a_bucket_in_one_step() {
    let store = Arc::new(FakeStore::slow(std::time::Duration::ZERO));
    use_store(Scheme::S3, "publish-file", store.clone());
    let publish = "{ type = \"file\", path = \"s3://publish-file/daily/m.csv\" }";
    let p = project(publish, "SELECT * FROM t ORDER BY id");
    let key = ObjectPath::from("daily/m.csv");
    let run = || async {
        let project = Project::load(p.path()).unwrap();
        project.run(&RunOptions::default()).await.map(|_| ())
    };
    run().await.unwrap();
    let object = store.get(&key).await.unwrap().bytes().await.unwrap();
    assert_eq!(object, "id,n\n1,10\n2,20\n");

    p.write(
        "models/m.sql",
        "-- pqflow: materialized=view\nSELECT id, 100 / (id - 200000) AS n \
         FROM (SELECT value AS id FROM generate_series(1, 300000))",
    );
    run().await.unwrap_err();
    let kept = store.get(&key).await.unwrap().bytes().await.unwrap();
    assert_eq!(kept, object);
    let folder = ObjectPath::from("daily");
    let listed = store.list_with_delimiter(Some(&folder)).await.unwrap();
    assert_eq!(listed.objects.len(), 1);
}
