//! `publish = { type = "file", path = "exports/{country}.csv" }`: a file for each value.

use crate::common::{fake_store::FakeStore, TempProject};
use crate::publish_file::{config, fails, names, project, read, succeeds};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::location::{use_store, Scheme};
use pqflow::{Project, RunOptions};
use std::sync::Arc;

const PER_COUNTRY: &str = "{ type = \"file\", path = \"exports/to-{country}.csv\" }";

/// Publishes the rows of `data/t.csv`.
fn countries(publish: &str, rows: &str) -> TempProject {
    let p = project(publish, "SELECT * FROM t ORDER BY id DESC");
    p.write("data/t.csv", &format!("id,country\n{rows}"));
    p
}

#[test]
fn each_value_gets_a_file_and_loses_it_when_it_is_gone() {
    let p = countries(PER_COUNTRY, "1,AT\n2,DE\n3,AT\n4,Côte d'Ivoire\n");
    let exports = p.path().join("exports");
    std::fs::create_dir_all(&exports).unwrap();
    p.write("exports/mine.txt", "mine");
    let out = succeeds(&p, &["run"]);
    let wants = "published 4 rows to exports/to-{country}.csv";
    assert!(out.contains(wants), "{out}");
    let list = ".to-country.csv.files";
    let files = ["to-AT.csv", "to-Côte d'Ivoire.csv", "to-DE.csv"];
    assert_eq!(
        names(&exports),
        [&[list, "mine.txt"], &files[..]].concat(),
        "{out}"
    );
    assert_eq!(read(&p, "exports/to-AT.csv"), "id,country\n3,AT\n1,AT\n");
    assert_eq!(read(&p, "exports/to-DE.csv"), "id,country\n2,DE\n");

    assert!(!succeeds(&p, &["run"]).contains("published"));

    // DE is gone, and CH is new.
    p.write("data/t.csv", "id,country\n1,AT\n5,CH\n");
    succeeds(&p, &["run"]);
    assert_eq!(
        names(&exports),
        [list, "mine.txt", "to-AT.csv", "to-CH.csv"]
    );
    assert_eq!(read(&p, "exports/to-AT.csv"), "id,country\n1,AT\n");
    assert_eq!(
        read(&p, &format!("exports/{list}")),
        "to-AT.csv\nto-CH.csv\n"
    );

    p.write("data/t.csv", "id,country\n");
    p.write(
        "models/m.sql",
        "SELECT id, 'AT' AS country FROM t WHERE id > 9",
    );
    succeeds(&p, &["run"]);
    assert_eq!(names(&exports), [list, "mine.txt"]);
}

/// The values of a day, and a format with types.
#[test]
fn a_value_can_be_of_any_type_that_has_a_text() {
    let publish = "{ type = \"file\", path = \"exports/{day}.parquet\" }";
    let sql = "SELECT id, DATE '2026-01-01' + CAST(id AS INT) AS day FROM t";
    let p = project(publish, sql);
    succeeds(&p, &["run"]);
    assert_eq!(
        names(&p.path().join("exports")),
        [
            ".day.parquet.files",
            "2026-01-02.parquet",
            "2026-01-03.parquet"
        ]
    );
}

#[test]
fn values_that_name_no_file_change_nothing() {
    for (rows, wants) in [
        ("1,AT\n2,\n", "1 rows have no value in the column 'country'"),
        ("1,AT\n2,A/B\n", "the value \"A/B\" of the column 'country'"),
        ("1,AT\n2,12:30\n", "the value \"12:30\""),
        ("1,at\n2,AT\n", "differ only in upper and lower case"),
    ] {
        let p = countries(PER_COUNTRY, "1,AT\n");
        succeeds(&p, &["run"]);
        p.write("data/t.csv", &format!("id,country\n{rows}"));
        let out = fails(&p, &["run"]);
        assert!(out.contains(wants), "{rows}: {out}");
        assert_eq!(read(&p, "exports/to-AT.csv"), "id,country\n1,AT\n");
        assert_eq!(names(&p.path().join("exports")).len(), 2, "{rows}");
    }

    let p = countries(
        "{ type = \"file\", path = \"exports/{land}.csv\" }",
        "1,AT\n",
    );
    assert!(fails(&p, &["run"]).contains("the column 'land', which the model doesn't have"));
    let p = project(
        "{ type = \"file\", path = \"exports/{list}.json\" }",
        "SELECT make_array(n) AS list FROM t",
    );
    assert!(fails(&p, &["run"]).contains("the column 'list', whose type"));
    // `..csv` would be hidden, and `../x` another folder.
    let p = countries(
        "{ type = \"file\", path = \"exports/{country}\", format = \"csv\" }",
        "1,..\n",
    );
    assert!(fails(&p, &["run"]).contains("the value \"..\""));
}

#[test]
fn a_failure_part_way_keeps_every_old_file() {
    let sql = |last: u32| {
        format!(
            "-- pqflow: materialized=view\nSELECT CASE WHEN id < 1000 THEN 'a' ELSE 'b' END AS \
             part, 100 / (id - 200000) AS n FROM (SELECT value AS id FROM generate_series(1, {last}))"
        )
    };
    let p = project(
        "{ type = \"file\", path = \"exports/{part}.csv\" }",
        &sql(5000),
    );
    succeeds(&p, &["run"]);
    let old = read(&p, "exports/b.csv");
    p.write("models/m.sql", &sql(300_000));
    let out = fails(&p, &["run"]);
    assert!(out.to_lowercase().contains("divide by zero"), "{out}");
    assert_eq!(read(&p, "exports/b.csv"), old);
    assert_eq!(
        names(&p.path().join("exports")),
        [".part.csv.files", "a.csv", "b.csv"]
    );
}

/// Only names that pqflow can have written are deleted.
#[test]
fn a_list_with_another_path_in_it_is_refused() {
    let p = countries(PER_COUNTRY, "1,AT\n");
    succeeds(&p, &["run"]);
    p.write(
        "exports/.to-country.csv.files",
        "to-AT.csv\n../data/t.csv\n",
    );
    p.write("data/t.csv", "id,country\n2,AT\n");
    let out = fails(&p, &["run"]);
    assert!(out.contains("isn't one of pqflow's"), "{out}");
    assert!(p.path().join("data/t.csv").exists());
}

#[test]
fn the_folder_is_for_these_files_alone() {
    for (path, wants) in [
        ("{a}/{b}.csv", "braces only around one column"),
        ("{a}/b.csv", "braces only around one column"),
        ("x/{}.csv", "braces only around one column"),
        ("x/{a.csv", "braces only around one column"),
        ("data/{a}.csv", "source 't'"),
        ("{a}.csv", "overlaps"),
        ("out/{a}.csv", "output_dir"),
    ] {
        let p = project(
            &format!("{{ type = \"file\", path = \"{path}\" }}"),
            "SELECT * FROM t",
        );
        let e = fails(&p, &["dag"]);
        assert!(e.contains("model 'm'") && e.contains(wants), "{path}: {e}");
    }
    let p = project("", "SELECT * FROM t");
    p.write("models/n.sql", "SELECT * FROM t");
    let models = "[models.m]\npublish = { type = \"file\", path = \"x/{id}.csv\" }\n\
                  [models.n]\npublish = { type = \"file\", path = \"x/all.csv\" }\n";
    config(&p, "", models);
    let e = fails(&p, &["dag"]);
    let wants = "models 'm' and 'n' both publish to x/all.csv and x/{id}.csv, which overlap";
    assert!(e.contains(wants), "{e}");
}

#[tokio::test]
async fn publishes_to_a_bucket() {
    let store = Arc::new(FakeStore::slow(std::time::Duration::ZERO));
    use_store(Scheme::S3, "publish-per-value", store.clone());
    let publish = "{ type = \"file\", path = \"s3://publish-per-value/daily/{country}.csv\" }";
    let p = countries(publish, "1,AT\n2,DE\n3,San Marino\n");
    let run = || async {
        let project = Project::load(p.path()).unwrap();
        project.run(&RunOptions::default()).await.map(|_| ())
    };
    let listed = || async {
        let folder = ObjectPath::from("daily");
        let listed = store.list_with_delimiter(Some(&folder)).await.unwrap();
        assert!(listed.common_prefixes.is_empty());
        let names = listed.objects.iter().map(|o| o.location.to_string());
        names.collect::<Vec<_>>()
    };
    run().await.unwrap();
    let list = "daily/.country.csv.files";
    let files = ["daily/AT.csv", "daily/DE.csv", "daily/San Marino.csv"];
    assert_eq!(listed().await, [&[list], &files[..]].concat());

    p.write("data/t.csv", "id,country\n1,AT\n");
    run().await.unwrap();
    assert_eq!(listed().await, [list, files[0]]);
    let key = ObjectPath::from(files[0]);
    let object = store.get(&key).await.unwrap().bytes().await.unwrap();
    assert_eq!(object, "id,country\n1,AT\n");

    p.write("data/t.csv", "id,country\n1,Österreich\n");
    run().await.unwrap();
    assert_eq!(listed().await, [list, "daily/Österreich.csv"]);
}
