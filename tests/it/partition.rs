use crate::common::TempProject;
use pqflow::internals::config::{Config, ModelSettings};
use pqflow::internals::dag::Dag;
use pqflow::internals::settings::parse_header;
use pqflow::internals::{checks, gen, load_project, runner};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

fn partition_by(sql: &str) -> Option<Vec<String>> {
    parse_header(sql).unwrap().partition_by
}

fn cols(names: &[&str]) -> Option<Vec<String>> {
    Some(names.iter().map(|s| s.to_string()).collect())
}

#[test]
fn parses_header_forms() {
    assert_eq!(
        partition_by("-- pqflow: partition_by=country\nSELECT 1"),
        cols(&["country"])
    );
    assert_eq!(
        partition_by("-- pqflow: partition_by = country, region\nSELECT 1"),
        cols(&["country", "region"])
    );
    assert_eq!(
        partition_by("-- pqflow: partition_by = [\"country\", \"region\"]\nSELECT 1"),
        cols(&["country", "region"])
    );
    assert_eq!(
        partition_by("\n-- a normal comment\n--pqflow: partition_by=\"c\"\nSELECT 1"),
        cols(&["c"])
    );
}

#[test]
fn ignores_missing_or_late_headers() {
    assert_eq!(partition_by("SELECT 1"), None);
    assert_eq!(
        partition_by("SELECT 1\n-- pqflow: partition_by=country"),
        None
    );
}

#[test]
fn rejects_bad_headers() {
    for (sql, expected) in [
        ("-- pqflow: no_such_key=id", "unknown setting 'no_such_key'"),
        ("-- pqflow: partition_by", "not key=value"),
        ("-- pqflow: partition_by=a,,b", "empty column name"),
        ("-- pqflow: partition_by=[1]", "must be strings"),
        (
            "-- pqflow: partition_by=a\n-- pqflow: partition_by=b",
            "set twice",
        ),
    ] {
        let err = parse_header(sql).unwrap_err();
        assert!(format!("{err:#}").contains(expected), "{sql}: {err:#}");
    }
}

#[test]
fn reads_model_settings_alongside_legacy_order() {
    let cfg: Config = toml::from_str(
        "[sources]\n[models]\norder = [\"a\"]\n[models.a]\npartition_by = [\"country\"]\n",
    )
    .unwrap();
    assert!(cfg.has_legacy_order());
    assert_eq!(cfg.models.settings["a"].partition_by, cols(&["country"]));
}

#[test]
fn rejects_unknown_model_setting_key() {
    let err = toml::from_str::<Config>("[sources]\n[models.a]\npartition = [\"c\"]\n").unwrap_err();
    assert!(err.to_string().contains("partition"), "{err}");
}

fn one_model_dag(sql: &str) -> Dag {
    let models = BTreeMap::from([("a".to_string(), sql.to_string())]);
    Dag::from_sql(models, &BTreeSet::new()).unwrap()
}

fn settings(name: &str, partition_by: &[&str]) -> BTreeMap<String, ModelSettings> {
    BTreeMap::from([(
        name.to_string(),
        ModelSettings {
            partition_by: cols(partition_by),
            ..Default::default()
        },
    )])
}

#[test]
fn applies_config_settings() {
    let dag = one_model_dag("SELECT 1 AS c")
        .with_settings(&settings("a", &["c"]))
        .unwrap();
    assert_eq!(dag.get("a").unwrap().partition_by, ["c"]);
}

#[test]
fn rejects_settings_for_unknown_model() {
    let err = one_model_dag("SELECT 1")
        .with_settings(&settings("nope", &["c"]))
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "[models.nope] in pqflow.toml names no model (no models/nope.sql)"
    );
}

#[test]
fn rejects_partition_by_in_header_and_config() {
    let err = one_model_dag("-- pqflow: partition_by=c\nSELECT 1 AS c")
        .with_settings(&settings("a", &["c"]))
        .unwrap_err();
    assert!(
        err.to_string().contains("both its header and [models.a]"),
        "{err}"
    );
}

const TOML: &str = r#"
output_dir = "out"
[sources]
customers = "data/customers.parquet"
[tests.by_country]
country = ["not_null", { accepted_values = ["SE", "NO", "DK", "FI"] }]
"#;
const BY_COUNTRY: &str = "SELECT customer_id, country FROM customers";

/// 8 customers over 4 countries, a `by_country` model with the given header,
/// and a `counts` model that reads it.
async fn project(header: &str, extra_toml: &str) -> TempProject {
    let project = TempProject::new();
    gen::generate(project.path(), 20, 8).await.unwrap();
    project.write("pqflow.toml", &format!("{TOML}{extra_toml}"));
    project.write("models/by_country.sql", &format!("{header}{BY_COUNTRY}"));
    project.write(
        "models/counts.sql",
        "SELECT country, COUNT(*) AS n FROM by_country GROUP BY country",
    );
    project
}

async fn run(project: &TempProject) -> anyhow::Result<()> {
    let (cfg, dag) = load_project(project.path())?;
    runner::run(project.path(), &cfg, &dag, None).await?;
    Ok(())
}

fn partitions(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

const ALL: [&str; 4] = ["country=DK", "country=FI", "country=NO", "country=SE"];

#[tokio::test]
async fn header_writes_hive_directories_that_downstream_reads() {
    let project = project("-- pqflow: partition_by=country\n", "").await;
    run(&project).await.unwrap();

    let out = project.path().join("out");
    assert_eq!(partitions(&out.join("by_country")), ALL);
    assert!(!out.join("by_country.parquet").exists());

    let (cfg, dag) = load_project(project.path()).unwrap();
    let outcomes = checks::run(project.path(), &cfg, &dag).await.unwrap();
    assert!(outcomes.iter().all(|o| o.passed()), "{outcomes:?}");

    let ctx = datafusion::prelude::SessionContext::new();
    let counts = ctx
        .read_parquet(
            out.join("counts.parquet").to_str().unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(counts.count().await.unwrap(), 4);
}

#[tokio::test]
async fn config_partitions_too() {
    let project = project("", "[models.by_country]\npartition_by = [\"country\"]\n").await;
    run(&project).await.unwrap();
    assert_eq!(partitions(&project.path().join("out/by_country")), ALL);
}

#[tokio::test]
async fn rejects_missing_partition_column() {
    let project = project("-- pqflow: partition_by=region\n", "").await;
    let err = run(&project).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "model 'by_country' partitions by 'region', which is not one of its columns \
         (customer_id, country)"
    );
}

#[tokio::test]
async fn rerun_removes_stale_partitions() {
    let project = project("-- pqflow: partition_by=country\n", "").await;
    run(&project).await.unwrap();

    project.write(
        "models/by_country.sql",
        &format!("-- pqflow: partition_by=country\n{BY_COUNTRY} WHERE country <> 'SE'"),
    );
    run(&project).await.unwrap();

    assert_eq!(
        partitions(&project.path().join("out/by_country")),
        ["country=DK", "country=FI", "country=NO"]
    );
}

#[tokio::test]
async fn switching_layout_removes_the_old_output() {
    let project = project("", "").await;
    run(&project).await.unwrap();
    let out = project.path().join("out");
    assert!(out.join("by_country.parquet").is_file());

    project.write(
        "models/by_country.sql",
        &format!("-- pqflow: partition_by=country\n{BY_COUNTRY}"),
    );
    run(&project).await.unwrap();
    assert!(!out.join("by_country.parquet").exists());
    assert_eq!(partitions(&out.join("by_country")), ALL);

    project.write("models/by_country.sql", BY_COUNTRY);
    run(&project).await.unwrap();
    assert!(out.join("by_country.parquet").is_file());
    assert!(!out.join("by_country").exists());
}
