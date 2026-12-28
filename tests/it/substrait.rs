#![cfg(feature = "substrait")]

use crate::common::{write_events, TempProject};
use datafusion::prelude::*;
use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
use datafusion_substrait::serializer::deserialize_bytes;
use pqflow::internals::compile::{self, Report};
use pqflow::internals::{load_project, Loading, Work};
use std::path::Path;

async fn compile(project: &Path, substrait: bool) -> anyhow::Result<Report> {
    let loaded = load_project(project)?;
    compile::compile(&Work::on(&loaded), substrait).await
}

const BY_COUNTRY: &str = "SELECT country, COUNT(*) AS n FROM events GROUP BY country";
const VIEW: &str = "-- pqflow: materialized=view\nSELECT * FROM totals WHERE n > 1";

async fn project(output_dir: &str, models: &[(&str, &str)]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"{output_dir}\"\n[sources]\nevents = \"data/events.parquet\"\n"),
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    write_events(&project, &[(1, 1, "SE"), (2, 2, "SE"), (3, 3, "DK")]).await;
    project
}

async fn rows(df: DataFrame) -> Vec<String> {
    let batches = df.collect().await.unwrap();
    let mut lines: Vec<String> = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string()
        .lines()
        .skip(3)
        .map(str::to_string)
        .collect();
    lines.sort();
    lines
}

async fn session(p: &TempProject) -> SessionContext {
    let ctx = SessionContext::new();
    let path = p.path().join("data/events.parquet");
    ctx.register_parquet(
        "events",
        path.to_str().unwrap(),
        ParquetReadOptions::default(),
    )
    .await
    .unwrap();
    ctx
}

#[tokio::test]
async fn writes_a_decodable_plan_per_model_that_round_trips() {
    let p = project("out", &[("totals", BY_COUNTRY), ("v", VIEW)]).await;

    let report = compile(p.path(), true).await.unwrap();

    assert_eq!((report.failed, report.total), (0, 2));
    let ctx = session(&p).await;
    let totals = ctx.sql(BY_COUNTRY).await.unwrap().into_view();
    ctx.register_table("totals", totals).unwrap();
    let expected = [
        ("totals", BY_COUNTRY.to_string()),
        ("v", VIEW.lines().nth(1).unwrap().to_string()),
    ];
    for (name, sql) in expected {
        let bytes =
            std::fs::read(p.path().join(format!("out/substrait/{name}.substrait"))).unwrap();
        assert!(!bytes.is_empty());
        let plan = deserialize_bytes(&bytes).unwrap();
        let fresh = session(&p).await;
        let df = DataFrame::new(
            fresh.state(),
            from_substrait_plan(&fresh.state(), &plan).await.unwrap(),
        );
        let want = ctx.sql(&sql).await.unwrap();
        assert_eq!(rows(df).await, rows(want).await, "{name}");
    }
}

#[tokio::test]
async fn a_failing_model_keeps_its_previous_file_and_the_others_are_written() {
    let p = project(
        "out",
        &[("totals", BY_COUNTRY), ("other", "SELECT id FROM events")],
    )
    .await;
    compile(p.path(), true).await.unwrap();
    let file = p.path().join("out/substrait/totals.substrait");
    let before = std::fs::read(&file).unwrap();
    std::fs::remove_file(p.path().join("out/substrait/other.substrait")).unwrap();
    p.write("models/totals.sql", "SELECT nope FROM events");

    let report = compile(p.path(), true).await.unwrap();

    assert_eq!((report.failed, report.total), (1, 2));
    assert!(
        report.text.contains("kept previous file"),
        "{}",
        report.text
    );
    assert_eq!(std::fs::read(&file).unwrap(), before);
    assert!(p.path().join("out/substrait/other.substrait").exists());
}

#[tokio::test]
async fn an_s3_output_dir_fails_before_writing_anything() {
    let p = project("s3://bucket/out", &[("totals", BY_COUNTRY)]).await;

    let err = compile(p.path(), true).await.err().unwrap();

    assert!(format!("{err:#}").contains("local only"));
    assert!(!p.path().join("out").exists());
    assert!(!p.path().join("s3:").exists());
}

#[tokio::test]
async fn a_plan_with_variables_is_written_from_the_bound_plan() {
    let p = project(
        "out",
        &[("us", "SELECT id FROM events WHERE country = $country")],
    )
    .await;
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n[vars]\ncountry = \"SE\"\n",
    );

    let vars = ["country=DK".to_string()];
    let loaded = Loading::of(p.path()).with_vars(vars).load().unwrap();
    let report = compile::compile(&Work::on(&loaded), true).await.unwrap();

    assert_eq!((report.failed, report.total), (0, 1));
    let bytes = std::fs::read(p.path().join("out/substrait/us.substrait")).unwrap();
    let plan = deserialize_bytes(&bytes).unwrap();
    let ctx = session(&p).await;
    let df = DataFrame::new(
        ctx.state(),
        from_substrait_plan(&ctx.state(), &plan).await.unwrap(),
    );
    // One DK row (rows() also returns the closing border; SE would give two rows).
    assert_eq!(rows(df).await.len(), 2);
}

/// DataFusion registers `Top` as `top`.
#[tokio::test]
async fn writes_the_plan_of_a_model_with_a_capital_letter() {
    let view = format!("-- pqflow: materialized=view\n{BY_COUNTRY}");
    let p = project("out", &[("Top", BY_COUNTRY), ("TopView", &view)]).await;

    let report = compile(p.path(), true).await.unwrap();

    assert_eq!(report.failed, 0, "{}", report.text);
    let ctx = session(&p).await;
    let want = rows(ctx.sql(BY_COUNTRY).await.unwrap()).await;
    for name in ["Top", "TopView"] {
        let file = p.path().join(format!("out/substrait/{name}.substrait"));
        let plan = deserialize_bytes(&std::fs::read(file).unwrap()).unwrap();
        let plan = from_substrait_plan(&ctx.state(), &plan).await.unwrap();
        let df = DataFrame::new(ctx.state(), plan);
        assert_eq!(rows(df).await, want, "{name}");
    }
}

/// The source `events` has the registered name of the model `Events`.
#[tokio::test]
async fn does_not_write_the_plan_of_another_table_of_the_same_registered_name() {
    let p = project("out", &[("Events", BY_COUNTRY)]).await;

    let report = compile(p.path(), true).await.unwrap();

    assert_eq!(report.failed, 1);
    let why = "'Events' and 'events' are the same table name in SQL; rename one";
    assert!(report.text.contains(why), "{}", report.text);
    assert!(!p.path().join("out/substrait/Events.substrait").exists());
}
