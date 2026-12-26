use crate::common::TempProject;
use pqflow::internals::checks::{self, Case, Outcome};
use pqflow::internals::config::{Check, Config, Severity};
use pqflow::internals::event::Events;
use pqflow::internals::{dag::Dag, gen, runner};

fn case(table: &str, column: &str, check: Check) -> Case {
    Case {
        table: table.into(),
        column: column.into(),
        check,
        severity: Severity::Error,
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
    let cfg = Config::load(project.path(), &Events::default()).unwrap();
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
        r#"SELECT "c", COUNT(*) FROM "t" WHERE "c" IS NOT NULL GROUP BY "c" HAVING COUNT(*) > 1"#
    );
    assert_eq!(
        case(
            "t",
            "c",
            Check::AcceptedValues(vec!["a".into(), "b".into()])
        )
        .sql(),
        r#"SELECT "c", COUNT(*) FROM "t" WHERE "c" IS NOT NULL AND CAST("c" AS VARCHAR) NOT IN ('a', 'b') GROUP BY "c""#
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

    let report = checks::lines(&outcomes).join("\n");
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

/// The checks count rows, and the count must not get the name of the column.
#[tokio::test]
async fn every_check_runs_on_a_column_called_n() {
    let (project, cfg, _) = built(
        "[tests.numbers]\nn = [\"not_null\", \"unique\", { accepted_values = [\"1\"] }, \
         { relationships = { table = \"dirty\", column = \"id\" } }]\n",
    )
    .await;
    project.write(
        "models/numbers.sql",
        "SELECT * FROM (VALUES (1), (1), (7)) AS t(n)",
    );
    let dag = Dag::load(project.path(), &cfg.source_names()).unwrap();
    runner::run(project.path(), &cfg, &dag, None).await.unwrap();
    let outcomes = checks::run(project.path(), &cfg, &dag).await.unwrap();
    let rows: Vec<usize> = outcomes.iter().map(|o| o.failing_rows).collect();
    assert_eq!(rows, [0, 1, 1, 1]);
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
    let cfg = Config::load(project.path(), &Events::default()).unwrap();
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
    let cfg = Config::load(project.path(), &Events::default()).unwrap();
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

fn rel(table: &str, column: &str) -> Check {
    Check::Relationships {
        table: table.into(),
        column: column.into(),
    }
}

#[test]
fn compiles_relationships_to_sql() {
    assert_eq!(
        case("o", "cid", rel("c", "id")).sql(),
        r#"SELECT "cid", COUNT(*) FROM "o" WHERE "cid" IS NOT NULL AND CAST("cid" AS VARCHAR) NOT IN (SELECT CAST("id" AS VARCHAR) FROM "c" WHERE "id" IS NOT NULL) GROUP BY "cid""#
    );
    assert_eq!(case("o", "cid", rel("c", "id")).kind(), "relationships");
}

#[test]
fn rejects_malformed_tests_naming_the_column() {
    for (entry, needle) in [
        (r#"{ relationships = { table = "c" } }"#, "table"),
        (
            r#"{ relationships = { table = "c", column = "i", x = 1 } }"#,
            "x",
        ),
        (r#"{ check = "unique", severity = "warning" }"#, "warning"),
        (r#"{ severity = "warn" }"#, "severity"),
        (r#"{ check = "nope", severity = "warn" }"#, "nope"),
    ] {
        let err = toml::from_str::<Config>(&format!("[sources]\n[tests.o]\ncid = [{entry}]\n"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("o.cid") && err.contains(needle),
            "{entry}: {err}"
        );
    }
}

#[test]
fn rejects_tests_of_the_wrong_shape_naming_the_test() {
    for (toml, name, shown) in [
        ("[tests.o]\ncid = \"not_null\"\n", "o.cid", "not_null"),
        (
            "[tests.o]\ncid = { accepted_values = [\"1\"] }\n",
            "o.cid",
            "accepted_values",
        ),
        ("[tests]\no = 1\n", "o", "1"),
    ] {
        let err = toml::from_str::<Config>(&format!("[sources]\n{toml}"))
            .unwrap_err()
            .to_string();
        assert!(err.contains(name) && err.contains(shown), "{toml}: {err}");
    }
}

#[test]
fn parses_severity() {
    let cfg = toml::from_str::<Config>(
        "[sources]\n[tests.o]\ncid = [\"unique\", { check = \"not_null\", severity = \"warn\" }]\n",
    )
    .unwrap();
    let cases = checks::cases(&cfg);
    assert_eq!(cases[0].severity, Severity::Error);
    assert_eq!(cases[1].severity, Severity::Warn);
    assert_eq!(cases[1].check, Check::NotNull);
}

/// Models `parents` and `kids` from inline VALUES, built, with `tests_toml` appended.
async fn rel_project(parents: &str, kids: &str, tests_toml: &str) -> (TempProject, Config, Dag) {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n{tests_toml}"),
    );
    project.write(
        "models/parents.sql",
        &format!("SELECT * FROM (VALUES {parents}) AS t(id)"),
    );
    project.write(
        "models/kids.sql",
        &format!("SELECT * FROM (VALUES {kids}) AS t(pid)"),
    );
    let cfg = Config::load(project.path(), &Events::default()).unwrap();
    let dag = Dag::load(project.path(), &cfg.source_names()).unwrap();
    runner::run(project.path(), &cfg, &dag, None).await.unwrap();
    (project, cfg, dag)
}

const REL: &str =
    "[tests.kids]\npid = [{ relationships = { table = \"parents\", column = \"id\" } }]\n";

#[tokio::test]
async fn relationships_pass_when_every_value_exists() {
    let (p, cfg, dag) = rel_project("(1), (2)", "(1), (2), (2)", REL).await;
    let out = checks::run(p.path(), &cfg, &dag).await.unwrap();
    assert_eq!(
        summary(&out),
        [("kids.pid".to_string(), "relationships", 0)]
    );
}

#[tokio::test]
async fn relationships_count_distinct_missing_values() {
    let (p, cfg, dag) = rel_project("(1), (2)", "(1), (7), (7), (8)", REL).await;
    let out = checks::run(p.path(), &cfg, &dag).await.unwrap();
    assert_eq!(out[0].failing_rows, 2);
    assert!(checks::lines(&out).join("\n").contains(&out[0].case.sql()));
    let ctx = pqflow::internals::runner::context_with_models(p.path(), &cfg, &dag)
        .await
        .unwrap();
    let batches = ctx
        .sql(&out[0].case.sql())
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let missing: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let c = datafusion::arrow::util::display::array_value_to_string;
            (0..b.num_rows())
                .map(|i| c(b.column(0), i).unwrap())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(missing.len(), 2);
    assert!(missing.contains(&"7".to_string()) && missing.contains(&"8".to_string()));
}

#[tokio::test]
async fn relationships_ignore_nulls_on_both_sides() {
    let (p, cfg, dag) = rel_project("(1), (NULL)", "(1), (NULL)", REL).await;
    let out = checks::run(p.path(), &cfg, &dag).await.unwrap();
    assert_eq!(out[0].failing_rows, 0);
    let (p, cfg, dag) = rel_project("(1), (NULL)", "(1), (5), (NULL)", REL).await;
    let out = checks::run(p.path(), &cfg, &dag).await.unwrap();
    assert_eq!(out[0].failing_rows, 1);
}

#[tokio::test]
async fn relationships_target_a_source() {
    let project = TempProject::new();
    gen::generate(project.path(), 20, 5).await.unwrap();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\ncustomers = \"data/customers.parquet\"\n\
         [tests.good]\ncid = [{ relationships = { table = \"customers\", column = \"customer_id\" } }]\n\
         [tests.bad]\ncid = [{ relationships = { table = \"customers\", column = \"customer_id\" } }]\n",
    );
    project.write(
        "models/good.sql",
        "SELECT customer_id AS cid FROM customers",
    );
    project.write(
        "models/bad.sql",
        "SELECT customer_id + 1000000 AS cid FROM customers",
    );
    let (cfg, dag) = pqflow::internals::load_project(project.path()).unwrap();
    runner::run(project.path(), &cfg, &dag, None).await.unwrap();
    let out = checks::run(project.path(), &cfg, &dag).await.unwrap();
    // ordered by table: bad, then good
    assert!(out[0].failing_rows > 0);
    assert_eq!(out[1].failing_rows, 0);
}

#[test]
fn relationships_unknown_target_fails_at_load() {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\n[tests.orders]\ncustomer_id = [{ relationships = { table = \"nope\", column = \"id\" } }]\n",
    );
    project.write("models/orders.sql", "SELECT 1 AS customer_id");
    let err = pqflow::internals::load_project(project.path())
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("orders.customer_id") && err.contains("'nope'"),
        "{err}"
    );
}

#[tokio::test]
async fn relationships_unknown_target_column_fails_the_run() {
    let toml =
        "[tests.kids]\npid = [{ relationships = { table = \"parents\", column = \"zzz\" } }]\n";
    let (p, cfg, dag) = rel_project("(1)", "(1)", toml).await;
    let err = checks::run(p.path(), &cfg, &dag).await.unwrap_err();
    assert_eq!(err.to_string(), "relationships test on kids.pid");
}

#[tokio::test]
async fn relationships_unbuilt_target_model_fails_the_run() {
    let (p, cfg, dag) = rel_project("(1)", "(1)", REL).await;
    std::fs::remove_file(p.path().join("out/parents.parquet")).unwrap();
    let err = checks::run(p.path(), &cfg, &dag).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "model 'parents' has not been built; run `pqflow run` first"
    );
}
