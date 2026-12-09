mod common;

use common::TempProject;
use pqflow::checks::{self, Case, Outcome};
use pqflow::config::{Check, Config};
use pqflow::{dag::Dag, gen, runner};

fn case(table: &str, column: &str, check: Check) -> Case {
    Case {
        table: table.into(),
        column: column.into(),
        check,
    }
}

const DIRTY: &str =
    "SELECT * FROM (VALUES (1, 'a'), (1, 'b'), (NULL, 'zzz'), (2, 'a')) AS t(id, status)";

/// A project with no sources and one model built from inline VALUES.
async fn built(tests_toml: &str) -> (TempProject, Config, Dag) {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n{tests_toml}"),
    );
    project.write("models/dirty.sql", DIRTY);
    let cfg = Config::load(project.path()).unwrap();
    let dag = Dag::load(project.path(), &cfg.source_names()).unwrap();
    runner::run(project.path(), &cfg, &dag, None).await.unwrap();
    (project, cfg, dag)
}

fn summary(outcomes: &[Outcome]) -> Vec<(String, &'static str, usize)> {
    outcomes
        .iter()
        .map(|o| {
            (
                format!("{}.{}", o.case.table, o.case.column),
                o.case.kind(),
                o.failing_rows,
            )
        })
        .collect()
}

#[test]
fn compiles_checks_to_sql() {
    assert_eq!(
        case("t", "c", Check::NotNull).sql(),
        r#"SELECT * FROM "t" WHERE "c" IS NULL"#
    );
    assert_eq!(
        case("t", "c", Check::Unique).sql(),
        r#"SELECT "c", COUNT(*) AS n FROM "t" WHERE "c" IS NOT NULL GROUP BY "c" HAVING COUNT(*) > 1"#
    );
    assert_eq!(
        case(
            "t",
            "c",
            Check::AcceptedValues(vec!["a".into(), "b".into()])
        )
        .sql(),
        r#"SELECT "c", COUNT(*) AS n FROM "t" WHERE "c" IS NOT NULL AND CAST("c" AS VARCHAR) NOT IN ('a', 'b') GROUP BY "c""#
    );
}

#[test]
fn escapes_quotes_in_names_and_values() {
    let sql = case("my\"t", "o\"c", Check::AcceptedValues(vec!["it's".into()])).sql();
    assert!(sql.contains(r#"FROM "my""t""#), "{sql}");
    assert!(
        sql.contains(r#"CAST("o""c" AS VARCHAR) NOT IN ('it''s')"#),
        "{sql}"
    );
}

#[test]
fn parses_tests_from_config() {
    let cfg: Config = toml::from_str(
        r#"
        [sources]
        [tests.stg_orders]
        order_id = ["not_null", "unique"]
        status = [{ accepted_values = ["complete", "pending"] }]
        "#,
    )
    .unwrap();
    assert_eq!(
        checks::cases(&cfg),
        [
            case("stg_orders", "order_id", Check::NotNull),
            case("stg_orders", "order_id", Check::Unique),
            case(
                "stg_orders",
                "status",
                Check::AcceptedValues(vec!["complete".into(), "pending".into()])
            ),
        ]
    );
}

#[test]
fn rejects_unknown_check_name() {
    let err = toml::from_str::<Config>("[sources]\n[tests.t]\nc = [\"not_nul\"]\n").unwrap_err();
    assert!(err.to_string().contains("not_nul"), "{err}");
}

#[tokio::test]
async fn reports_failing_rows_per_check() {
    let (project, cfg, dag) = built(
        r#"
        [tests.dirty]
        id = ["not_null", "unique", { accepted_values = ["1", "2"] }]
        status = ["not_null", { accepted_values = ["a", "b"] }]
        "#,
    )
    .await;

    let outcomes = checks::run(project.path(), &cfg, &dag).await.unwrap();
    assert_eq!(
        summary(&outcomes),
        [
            ("dirty.id".into(), "not_null", 1),
            ("dirty.id".into(), "unique", 1),
            // numeric column compared as text; the NULL id is ignored
            ("dirty.id".into(), "accepted_values", 0),
            ("dirty.status".into(), "not_null", 0),
            ("dirty.status".into(), "accepted_values", 1),
        ]
    );

    let report = checks::report(&outcomes);
    assert!(report.contains("✗ not_null"), "{report}");
    assert!(report.contains("1 failing row\n"), "{report}");
    assert!(
        report.contains(r#"    SELECT * FROM "dirty" WHERE "id" IS NULL"#),
        "{report}"
    );
    assert!(
        report.contains("✓ not_null         dirty.status\n"),
        "{report}"
    );
}

#[tokio::test]
async fn passes_on_clean_source_and_model() {
    let project = TempProject::new();
    gen::generate(project.path(), 50, 8).await.unwrap();
    project.write(
        "pqflow.toml",
        r#"
        output_dir = "out"
        [sources]
        customers = "data/customers.parquet"
        [tests.customers]
        customer_id = ["not_null", "unique"]
        [tests.by_country]
        country = ["unique", { accepted_values = ["SE", "NO", "DK", "FI"] }]
        "#,
    );
    project.write(
        "models/by_country.sql",
        "SELECT country, COUNT(*) AS n FROM customers GROUP BY country",
    );
    let cfg = Config::load(project.path()).unwrap();
    let dag = Dag::load(project.path(), &cfg.source_names()).unwrap();
    runner::run(project.path(), &cfg, &dag, None).await.unwrap();

    let outcomes = checks::run(project.path(), &cfg, &dag).await.unwrap();
    assert_eq!(outcomes.len(), 4);
    assert!(outcomes.iter().all(Outcome::passed), "{outcomes:?}");
}

#[tokio::test]
async fn rejects_unknown_table() {
    let (project, cfg, dag) = built("[tests.nope]\nid = [\"unique\"]\n").await;
    let err = checks::run(project.path(), &cfg, &dag).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "tests name 'nope', which is neither a model nor a source"
    );
}

#[tokio::test]
async fn rejects_unbuilt_model() {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\n[tests.dirty]\nid = [\"unique\"]\n",
    );
    project.write("models/dirty.sql", DIRTY);
    let cfg = Config::load(project.path()).unwrap();
    let dag = Dag::load(project.path(), &cfg.source_names()).unwrap();

    let err = checks::run(project.path(), &cfg, &dag).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "model 'dirty' has not been built; run `pqflow run` first"
    );
}

#[tokio::test]
async fn names_the_check_on_unknown_column() {
    let (project, cfg, dag) = built("[tests.dirty]\nnope = [\"not_null\"]\n").await;
    let err = checks::run(project.path(), &cfg, &dag).await.unwrap_err();
    assert_eq!(err.to_string(), "not_null test on dirty.nope");
}
