use crate::common::TempProject;
use pqflow::internals::checks::{self, Case, Outcome};
use pqflow::internals::config::{Check, Config, Severity};
use pqflow::internals::{dag::Dag, gen, runner, Loaded, Loading, ProjectFiles, Work};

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

/// The project without the checks of `Loading::load`, which would find what some of the tests
/// leave to the run.
fn unchecked(project: &TempProject) -> Loaded {
    let cfg = Loading::of(project.path()).config().unwrap();
    let dag = Dag::load(&ProjectFiles::of(project.path()), &cfg.source_names()).unwrap();
    Loaded::new(
        ProjectFiles::of(project.path()),
        cfg,
        dag,
        Default::default(),
    )
}

/// A project with no sources and one model built from inline VALUES.
async fn built(tests_toml: &str) -> (TempProject, Loaded) {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n{tests_toml}"),
    );
    project.write("models/dirty.sql", DIRTY);
    let loaded = unchecked(&project);
    runner::run(&Work::on(&loaded), None).await.unwrap();
    (project, loaded)
}

fn summary(outcomes: &[Outcome]) -> Vec<(String, &'static str, usize)> {
    outcomes
        .iter()
        .map(|o| {
            (
                format!("{}.{}", o.case.table, o.case.column),
                o.case.kind(),
                o.failing.count(),
            )
        })
        .collect()
}

#[test]
fn compiles_checks_to_sql() {
    assert_eq!(
        case("t", "c", Check::NotNull).sql().unwrap(),
        r#"SELECT * FROM "t" WHERE "c" IS NULL"#
    );
    assert_eq!(
        case("t", "c", Check::Unique).sql().unwrap(),
        r#"SELECT "c", COUNT(*) FROM "t" WHERE "c" IS NOT NULL GROUP BY "c" HAVING COUNT(*) > 1"#
    );
    assert_eq!(
        case(
            "t",
            "c",
            Check::AcceptedValues(vec!["a".into(), "b".into()])
        )
        .sql()
        .unwrap(),
        r#"SELECT "c", COUNT(*) FROM "t" WHERE "c" IS NOT NULL AND CAST("c" AS VARCHAR) NOT IN ('a', 'b') GROUP BY "c""#
    );
}

#[test]
fn escapes_quotes_in_names_and_values() {
    let sql = case("my\"t", "o\"c", Check::AcceptedValues(vec!["it's".into()]))
        .sql()
        .unwrap();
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
    let (_project, loaded) = built(
        r#"
        [tests.dirty]
        id = ["not_null", "unique", { accepted_values = ["1", "2"] }]
        status = ["not_null", { accepted_values = ["a", "b"] }]
        "#,
    )
    .await;

    let outcomes = checks::run(&Work::on(&loaded)).await.unwrap();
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
    let (project, _) = built(
        "[tests.numbers]\nn = [\"not_null\", \"unique\", { accepted_values = [\"1\"] }, \
         { relationships = { table = \"dirty\", column = \"id\" } }]\n",
    )
    .await;
    project.write(
        "models/numbers.sql",
        "SELECT * FROM (VALUES (1), (1), (7)) AS t(n)",
    );
    let loaded = unchecked(&project);
    runner::run(&Work::on(&loaded), None).await.unwrap();
    let outcomes = checks::run(&Work::on(&loaded)).await.unwrap();
    let rows: Vec<usize> = outcomes.iter().map(|o| o.failing.count()).collect();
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
    let loaded = unchecked(&project);
    runner::run(&Work::on(&loaded), None).await.unwrap();

    let outcomes = checks::run(&Work::on(&loaded)).await.unwrap();
    assert_eq!(outcomes.len(), 4);
    assert!(outcomes.iter().all(Outcome::passed), "{outcomes:?}");
}

#[tokio::test]
async fn rejects_unknown_table() {
    let (_project, loaded) = built("[tests.nope]\nid = [\"unique\"]\n").await;
    let err = checks::run(&Work::on(&loaded)).await.unwrap_err();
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
    let loaded = unchecked(&project);

    let err = checks::run(&Work::on(&loaded)).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "model 'dirty' has not been built; run `pqflow run` first"
    );
}

#[tokio::test]
async fn names_the_check_on_unknown_column() {
    let (_project, loaded) = built("[tests.dirty]\nnope = [\"not_null\"]\n").await;
    let err = checks::run(&Work::on(&loaded)).await.unwrap_err();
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
        case("o", "cid", rel("c", "id")).sql().unwrap(),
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
async fn rel_project(parents: &str, kids: &str, tests_toml: &str) -> (TempProject, Loaded) {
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
    let loaded = unchecked(&project);
    runner::run(&Work::on(&loaded), None).await.unwrap();
    (project, loaded)
}

const REL: &str =
    "[tests.kids]\npid = [{ relationships = { table = \"parents\", column = \"id\" } }]\n";

#[tokio::test]
async fn relationships_pass_when_every_value_exists() {
    let (_p, loaded) = rel_project("(1), (2)", "(1), (2), (2)", REL).await;
    let out = checks::run(&Work::on(&loaded)).await.unwrap();
    assert_eq!(
        summary(&out),
        [("kids.pid".to_string(), "relationships", 0)]
    );
}

#[tokio::test]
async fn relationships_count_distinct_missing_values() {
    let (_p, loaded) = rel_project("(1), (2)", "(1), (7), (7), (8)", REL).await;
    let out = checks::run(&Work::on(&loaded)).await.unwrap();
    assert_eq!(out[0].failing.count(), 2);
    assert!(checks::lines(&out)
        .join("\n")
        .contains(&out[0].case.sql().unwrap()));
    let ctx = pqflow::internals::runner::context_with_models(&Work::on(&loaded))
        .await
        .unwrap();
    let batches = ctx
        .sql(&out[0].case.sql().unwrap())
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
    let (_p, loaded) = rel_project("(1), (NULL)", "(1), (NULL)", REL).await;
    let out = checks::run(&Work::on(&loaded)).await.unwrap();
    assert_eq!(out[0].failing.count(), 0);
    let (_p, loaded) = rel_project("(1), (NULL)", "(1), (5), (NULL)", REL).await;
    let out = checks::run(&Work::on(&loaded)).await.unwrap();
    assert_eq!(out[0].failing.count(), 1);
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
    let loaded = pqflow::internals::load_project(project.path()).unwrap();
    let work = Work::on(&loaded);
    runner::run(&work, None).await.unwrap();
    let out = checks::run(&work).await.unwrap();
    // ordered by table: bad, then good
    assert!(out[0].failing.count() > 0);
    assert_eq!(out[1].failing.count(), 0);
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
    let (_p, loaded) = rel_project("(1)", "(1)", toml).await;
    let err = checks::run(&Work::on(&loaded)).await.unwrap_err();
    assert_eq!(err.to_string(), "relationships test on kids.pid");
}

#[tokio::test]
async fn relationships_unbuilt_target_model_fails_the_run() {
    let (p, loaded) = rel_project("(1)", "(1)", REL).await;
    std::fs::remove_file(p.path().join("out/parents.parquet")).unwrap();
    let err = checks::run(&Work::on(&loaded)).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "model 'parents' has not been built; run `pqflow run` first"
    );
}

/// DataFusion registers `Top` as `top`, and `My-Top`, which is no identifier, as it is.
#[tokio::test]
async fn every_check_reads_a_name_with_capitals() {
    for materialized in ["table", "view"] {
        for name in ["Top", "My-Top"] {
            let project = TempProject::new();
            std::fs::create_dir_all(project.path().join("data")).unwrap();
            project.write("data/ids.csv", "id\n1\n");
            project.write(
                "pqflow.toml",
                &format!(
                    "output_dir = \"out\"\n[sources]\nIds = \"data/ids.csv\"\n\
                     [tests.Ids]\nid = [\"unique\"]\n\
                     [tests.{name}]\nid = [\"not_null\", \"unique\", {{ accepted_values = [\"1\"] }}, \
                     {{ relationships = {{ table = \"{name}\", column = \"parent\" }} }}, \
                     {{ relationships = {{ table = \"Ids\", column = \"id\" }} }}]\n"
                ),
            );
            project.write(
                &format!("models/{name}.sql"),
                &format!(
                    "-- pqflow: materialized={materialized}\n\
                     SELECT * FROM (VALUES (1, 1), (7, 1), (7, 1), (NULL, 1)) AS t(id, parent)"
                ),
            );
            let loaded = pqflow::internals::load_project(project.path()).unwrap();
            let work = Work::on(&loaded);
            runner::run(&work, None).await.unwrap();

            let outcomes = checks::run(&work).await.unwrap();
            let id = format!("{name}.id");
            let mut expected = vec![
                ("Ids.id".to_string(), "unique", 0),
                (id.clone(), "not_null", 1),
                (id.clone(), "unique", 1),
                (id.clone(), "accepted_values", 1),
                (id.clone(), "relationships", 1),
                (id.clone(), "relationships", 1),
            ];
            expected.sort_by_key(|(target, ..)| target.clone());
            assert_eq!(summary(&outcomes), expected, "{materialized}");
            let report = checks::lines(&outcomes).join("\n");
            assert!(
                report.contains(&format!("✗ not_null         {id}")),
                "{report}"
            );
        }
    }
}

/// Both are registered as `top`, so the check of `Top` would read the source.
#[tokio::test]
async fn a_check_does_not_read_another_table_of_the_same_registered_name() {
    let project = TempProject::new();
    std::fs::create_dir_all(project.path().join("data")).unwrap();
    project.write("data/top.csv", "id\n1\n");
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\ntop = \"data/top.csv\"\n\
         [tests.Top]\nid = [\"not_null\"]\n",
    );
    project.write(
        "models/Top.sql",
        "-- pqflow: materialized=view\nSELECT CAST(NULL AS INT) AS id FROM top",
    );
    let loaded = pqflow::internals::load_project(project.path()).unwrap();
    let err = checks::run(&Work::on(&loaded)).await.unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        "not_null test on Top.id: 'Top' and 'top' are the same table name in SQL; rename one"
    );
}
