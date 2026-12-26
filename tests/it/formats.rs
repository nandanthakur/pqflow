use crate::common::{write_events, TempProject};
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::checks::{self, FreshnessStatus};
use pqflow::internals::config::SourceFormat;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::state::STATE_FILE;
use pqflow::internals::watch::{step, Snapshot};
use pqflow::internals::{load_project, Loading};
use std::fs::File;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

const CSV: &str = "id,name\n1,ann\n2,bob\n";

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

fn write(project: &TempProject, rel: &str, text: &str) {
    let path = project.path().join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

async fn run(project: &TempProject, options: &RunOptions<'_>) -> anyhow::Result<Vec<String>> {
    let (cfg, dag) = load_project(project.path())?;
    let stats = runner::run_with(project.path(), &cfg, &dag, options).await?;
    Ok(stats.into_iter().map(|s| s.name).collect())
}

/// The output of model `m`, queried with `sql` over a table `m`, as text rows.
async fn rows(project: &TempProject, sql: &str) -> Vec<String> {
    run(project, &RunOptions::default()).await.unwrap();
    let ctx = SessionContext::new();
    let out = project.path().join("out/m.parquet");
    ctx.register_parquet("m", out.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut lines = Vec::new();
    for batch in batches {
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&[batch]).unwrap();
        lines.extend(text.to_string().lines().map(String::from));
    }
    lines
}

async fn count(project: &TempProject) -> usize {
    rows(project, "SELECT * FROM m ORDER BY 1").await.len() - 4
}

fn write_arrow(project: &TempProject, rel: &str) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["ann", "bob"])),
        ],
    )
    .unwrap();
    let file = File::create(project.path().join(rel)).unwrap();
    let mut writer = FileWriter::try_new(file, &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
}

#[tokio::test]
async fn reads_a_csv_source() {
    let p = project("t = \"data/t.csv\"");
    write(&p, "data/t.csv", CSV);
    let out = rows(&p, "SELECT name FROM m WHERE id = 2").await;
    assert!(out.iter().any(|l| l.contains("bob")), "{out:?}");
    assert_eq!(count(&p).await, 2);
}

#[tokio::test]
async fn reads_json_ndjson_and_jsonl_sources() {
    for ext in ["json", "ndjson", "jsonl"] {
        let p = project(&format!("t = \"data/t.{ext}\""));
        write(
            &p,
            &format!("data/t.{ext}"),
            "{\"id\":1,\"name\":\"ann\"}\n{\"id\":2,\"name\":\"bob\"}\n",
        );
        let out = rows(&p, "SELECT name FROM m WHERE id = 2").await;
        assert!(out.iter().any(|l| l.contains("bob")), "{ext}: {out:?}");
        assert_eq!(count(&p).await, 2, "{ext}");
    }
}

/// The columns of model `m`'s output, with the fields of nested ones in braces.
async fn output_columns(project: &TempProject) -> String {
    fn names(fields: &Fields) -> String {
        let names = fields.iter().map(|f| match f.data_type() {
            DataType::Struct(inner) => format!("{}{{{}}}", f.name(), names(inner)),
            DataType::List(item) => match item.data_type() {
                DataType::Struct(inner) => format!("{}[{{{}}}]", f.name(), names(inner)),
                _ => format!("{}[]", f.name()),
            },
            _ => f.name().clone(),
        });
        names.collect::<Vec<_>>().join(" ")
    }
    run(project, &RunOptions::default()).await.unwrap();
    let out = project.path().join("out/m.parquet");
    let frame = SessionContext::new()
        .read_parquet(out.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    names(frame.schema().as_arrow().fields())
}

/// Not the order of the file, which the features of a build would decide: see
/// `connectors/json_source.rs`.
#[tokio::test]
async fn json_columns_have_the_same_order_in_every_build() {
    const FIRST: &str = concat!(
        r#"{"zebra":1,"apple":{"y":1,"b":2},"mango":[{"q":3,"c":4}]}"#,
        "\n",
        r#"{"late":5,"apple":{"y":6,"b":7,"a":8},"early":9}"#,
        "\n",
    );
    // A row's fields by name, and those that only a later row has after them.
    const ORDER: &str = "apple{b y a} mango[{c q}] zebra early late";
    let folder = "t = { path = \"data/t\", format = \"json\" }";

    let single = project("t = \"data/t.json\"");
    write(&single, "data/t.json", FIRST);
    assert_eq!(output_columns(&single).await, ORDER, "a single file");
    let sql = "SELECT zebra, apple['y'] AS y, mango[1]['c'] AS c FROM m WHERE zebra = 1";
    let out = rows(&single, sql).await;
    assert!(out.contains(&"| 1     | 1 | 4 |".to_string()), "{out:?}");

    let one = project(folder);
    write(&one, "data/t/a.json", FIRST);
    assert_eq!(output_columns(&one).await, ORDER, "a folder with one file");

    let several = project(folder);
    write(&several, "data/t/a.json", FIRST);
    write(
        &several,
        "data/t/b.json",
        "{\"new\":1,\"bravo\":2,\"zebra\":3}\n",
    );
    assert_eq!(
        output_columns(&several).await,
        format!("{ORDER} bravo new"),
        "a folder with several files"
    );
}

#[tokio::test]
async fn reads_arrow_and_ipc_sources() {
    for ext in ["arrow", "ipc"] {
        let p = project(&format!("t = \"data/t.{ext}\""));
        write_arrow(&p, &format!("data/t.{ext}"));
        let out = rows(&p, "SELECT name FROM m WHERE id = 2").await;
        assert!(out.iter().any(|l| l.contains("bob")), "{ext}: {out:?}");
        assert_eq!(count(&p).await, 2, "{ext}");
    }
}

#[tokio::test]
async fn explicit_format_wins_over_the_extension() {
    let p = project("t = { path = \"data/t.dat\", format = \"csv\" }");
    write(&p, "data/t.dat", CSV);
    assert_eq!(count(&p).await, 2);
}

#[tokio::test]
async fn a_directory_without_extension_is_parquet() {
    let p = project("t = \"data/t\"");
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    std::fs::create_dir_all(p.path().join("data/t")).unwrap();
    std::fs::rename(
        p.path().join("data/events.parquet"),
        p.path().join("data/t/a.parquet"),
    )
    .unwrap();
    assert_eq!(count(&p).await, 2);
}

#[tokio::test]
async fn a_csv_directory_reads_only_csv_files() {
    let p = project("t = { path = \"data/t\", format = \"csv\" }");
    write(&p, "data/t/a.csv", CSV);
    write(&p, "data/t/b.csv", "id,name\n3,cy\n");
    write(&p, "data/t/notes.txt", "not,csv\nat,all\nreally,no\n");
    assert_eq!(count(&p).await, 3);
}

#[tokio::test]
async fn has_header_false_returns_the_first_line_as_data() {
    let p = project("t = { path = \"data/t.csv\", has_header = false }");
    write(&p, "data/t.csv", CSV);
    let out = rows(&p, "SELECT * FROM m ORDER BY 1").await;
    assert!(out.iter().any(|l| l.contains("column_1")), "{out:?}");
    assert!(out.iter().any(|l| l.contains("id")), "{out:?}");
    assert_eq!(count(&p).await, 3);
}

#[tokio::test]
async fn delimiters_split_columns() {
    for (delim, toml) in [(";", ";"), ("\t", "\\t")] {
        let p = project(&format!(
            "t = {{ path = \"data/t.csv\", delimiter = \"{toml}\" }}"
        ));
        write(
            &p,
            "data/t.csv",
            &format!("id{delim}name\n1{delim}ann\n2{delim}bob\n"),
        );
        let out = rows(&p, "SELECT name FROM m WHERE id = 2").await;
        assert!(out.iter().any(|l| l.contains("bob")), "{toml}: {out:?}");
    }
}

#[tokio::test]
async fn freshness_on_a_csv_source() {
    let hour = Duration::from_secs(3600);
    let p = project("t = { path = \"data/t.csv\", freshness = \"24h\" }\nd = { path = \"data/d\", format = \"csv\", freshness = \"24h\" }");
    std::fs::create_dir_all(p.path().join("data/d")).unwrap();
    let status = |p: &TempProject| {
        let cfg = Loading::of(p.path()).config().unwrap();
        let project = p.path().to_path_buf();
        async move {
            checks::run_freshness(&project, &cfg, SystemTime::now())
                .await
                .unwrap()
                .into_iter()
                .map(|o| (o.source, o.status))
                .collect::<Vec<_>>()
        }
    };
    let out = status(&p).await;
    assert!(matches!(&out[0], (n, FreshnessStatus::NoFiles(_)) if n == "d"));
    assert!(matches!(&out[1], (n, FreshnessStatus::Missing(_)) if n == "t"));

    let set_age = |rel: &str, age: Duration| {
        write(&p, rel, CSV);
        let file = File::options()
            .write(true)
            .open(p.path().join(rel))
            .unwrap();
        file.set_modified(SystemTime::now() - age).unwrap();
    };
    set_age("data/t.csv", hour);
    set_age("data/d/a.csv", hour * 48);
    let out = status(&p).await;
    assert!(matches!(&out[0], (_, FreshnessStatus::Stale(_))));
    assert!(matches!(&out[1], (_, FreshnessStatus::Fresh(_))));
}

fn load_err(sources: &str) -> String {
    let p = project(sources);
    format!("{:#}", load_project(p.path()).unwrap_err())
}

#[test]
fn bad_source_options_fail_at_load() {
    let cases = [
        (
            "t = { path = \"data/t.parquet\", has_header = false }",
            "has_header",
        ),
        (
            "t = { path = \"data/t.json\", delimiter = \";\" }",
            "delimiter",
        ),
        ("t = { path = \"data/t.csv\", format = \"xml\" }", "xml"),
        ("t = { path = \"data/t.csv\", delimiter = \";;\" }", ";;"),
        (
            "t = { path = \"data/t.csv\", delimiter = \"\" }",
            "delimiter",
        ),
        (
            "t = { path = \"data/t.csv\", has_header = \"yes\" }",
            "has_header",
        ),
        ("t = { path = \"data/t.csv\", format = 3 }", "format"),
        (
            "t = { path = \"data/t.csv\", nope = 1 }",
            "type, connection or table",
        ),
    ];
    for (sources, needle) in cases {
        let err = load_err(sources);
        assert!(err.contains("source 't'"), "{err}");
        assert!(err.contains(needle), "{needle}: {err}");
    }
    assert!(load_err("t = { path = \"data/t.parquet\", has_header = true }").contains("parquet"));
}

#[test]
fn format_is_guessed_case_insensitively() {
    for (path, format) in [
        ("a/B.CSV", SourceFormat::Csv),
        ("a/b.jsonl/", SourceFormat::Json),
        ("a/b.ipc", SourceFormat::Arrow),
        ("a/b.dat", SourceFormat::Parquet),
        ("a/b", SourceFormat::Parquet),
        ("s3://bucket/x.ndjson", SourceFormat::Json),
    ] {
        assert_eq!(SourceFormat::guess(path), format, "{path}");
    }
}

#[tokio::test]
async fn changing_the_format_rebuilds_the_model() {
    let p = project("t = { path = \"data/t.dat\", format = \"json\" }");
    write(&p, "data/t.dat", "{\"a\":1}\n");
    let skipping = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    assert_eq!(run(&p, &skipping).await.unwrap(), ["m"]);
    assert!(run(&p, &skipping).await.unwrap().is_empty());

    // Same file, same mtime: only the format differs.
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nt = { path = \"data/t.dat\", format = \"csv\" }\n",
    );
    assert_eq!(run(&p, &skipping).await.unwrap(), ["m"]);
}

#[tokio::test]
async fn state_without_a_format_still_matches_parquet_sources() {
    let p = project("t = \"data/t.parquet\"");
    write_events(&p, &[(1, 1, "SE")]).await;
    std::fs::rename(
        p.path().join("data/events.parquet"),
        p.path().join("data/t.parquet"),
    )
    .unwrap();
    let skipping = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    assert_eq!(run(&p, &skipping).await.unwrap(), ["m"]);

    let state = p.path().join("out").join(STATE_FILE);
    let text = std::fs::read_to_string(&state).unwrap();
    assert!(text.contains("format = \"parquet\""), "{text}");
    let old: String = text
        .lines()
        .filter(|l| !l.starts_with("format = "))
        .map(|l| format!("{l}\n"))
        .collect();
    std::fs::write(&state, old).unwrap();
    assert!(run(&p, &skipping).await.unwrap().is_empty());
}

#[tokio::test]
async fn catalog_shows_each_sources_format() {
    let p = project(
        "t = \"data/t.csv\"\ngone = { path = \"data/gone.json\" }\npq = \"data/pq.parquet\"",
    );
    write(&p, "data/t.csv", CSV);
    p.write("models/m.sql", "SELECT * FROM t");
    let (cfg, dag) = load_project(p.path()).unwrap();
    let json: serde_json::Value =
        serde_json::from_str(&to_json(&catalog(p.path(), &cfg, &dag).await.unwrap()).unwrap())
            .unwrap();
    let formats: Vec<(&str, &str)> = json["sources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| (s["name"].as_str().unwrap(), s["format"].as_str().unwrap()))
        .collect();
    assert_eq!(formats, [("gone", "json"), ("pq", "parquet"), ("t", "csv")]);
    let t = &json["sources"][2]["columns"];
    assert_eq!(t[0]["name"], "id");
}

#[tokio::test]
async fn watch_reruns_the_reader_of_a_changed_csv() {
    let p = project("t = \"data/t.csv\"\nu = \"data/u.csv\"");
    write(&p, "data/t.csv", CSV);
    write(&p, "data/u.csv", CSV);
    p.write("models/n.sql", "SELECT * FROM u");
    let (snap, result) = step(p.path(), &Snapshot::new(), 2).await;
    assert_eq!(result.unwrap().unwrap().len(), 2);
    write(&p, "data/t.csv", "id,name\n1,ann\n2,bob\n3,cy\n");
    let (_, result) = step(p.path(), &snap, 2).await;
    let names: Vec<String> = result
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert_eq!(names, ["m"]);
}

#[tokio::test]
async fn output_inside_a_csv_source_directory_is_refused() {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "output_dir = \"data/t/out\"\n[sources]\nt = { path = \"data/t\", format = \"csv\" }\n",
    );
    p.write("models/m.sql", "SELECT * FROM t");
    write(&p, "data/t/a.csv", CSV);
    let err = run(&p, &RunOptions::default()).await.unwrap_err();
    assert!(format!("{err:#}").contains("overlaps"), "{err:#}");
    assert!(p.path().join("data/t/a.csv").exists());
    assert!(!p.path().join("data/t/out").exists());
}
