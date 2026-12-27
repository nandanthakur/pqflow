use crate::common::TempProject;
use pqflow::internals::dag::{table_refs, Dag};
use pqflow::internals::ProjectFiles;
use std::collections::{BTreeMap, BTreeSet};

fn sources(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|s| s.to_string()).collect()
}

fn models(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(n, s)| (n.to_string(), s.to_string()))
        .collect()
}

fn order(dag: &Dag) -> Vec<&str> {
    dag.models().iter().map(|m| m.name.as_str()).collect()
}

#[test]
fn finds_tables_in_joins_subqueries_and_unions() {
    let refs = table_refs(
        "SELECT * FROM a JOIN b ON a.id = b.id
         WHERE a.x IN (SELECT x FROM c)
         UNION ALL SELECT * FROM (SELECT * FROM d) t",
    )
    .unwrap();
    assert_eq!(refs, sources(&["a", "b", "c", "d"]));
}

#[test]
fn ignores_cte_names_and_normalizes_case() {
    let refs = table_refs(
        "WITH stg_orders AS (SELECT * FROM Orders) SELECT * FROM stg_orders JOIN \"Mixed\" USING (id)",
    )
    .unwrap();
    assert_eq!(refs, sources(&["Mixed", "orders"]));
}

#[test]
fn a_cte_hides_a_table_only_where_it_is_in_scope() {
    for sql in [
        "WITH orders AS (SELECT * FROM orders) SELECT * FROM orders",
        "WITH a AS (SELECT * FROM orders), orders AS (SELECT * FROM a) SELECT * FROM orders",
        "SELECT * FROM (WITH orders AS (SELECT 1) SELECT * FROM orders) t UNION SELECT * FROM orders",
    ] {
        assert_eq!(table_refs(sql).unwrap(), sources(&["orders"]), "{sql}");
    }
    let recursive = "WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT * FROM n";
    assert!(table_refs(recursive).unwrap().is_empty());
}

#[test]
fn keeps_only_last_part_of_qualified_names() {
    let refs = table_refs("SELECT * FROM datafusion.public.orders").unwrap();
    assert_eq!(refs, sources(&["orders"]));
}

#[test]
fn orders_models_by_dependency_not_name() {
    let dag = Dag::from_sql(
        models(&[
            ("a_report", "SELECT * FROM b_mid"),
            ("b_mid", "SELECT * FROM c_stage JOIN customers USING (id)"),
            ("c_stage", "SELECT * FROM orders"),
        ]),
        &sources(&["orders", "customers"]),
    )
    .unwrap();
    assert_eq!(order(&dag), ["c_stage", "b_mid", "a_report"]);

    let mid = dag.get("b_mid").unwrap();
    assert_eq!(mid.deps, ["c_stage"]);
    assert_eq!(mid.sources, ["customers"]);
}

#[test]
fn breaks_ties_alphabetically() {
    let dag = Dag::from_sql(
        models(&[
            ("z", "SELECT * FROM src"),
            ("m", "SELECT * FROM z JOIN y USING (id)"),
            ("y", "SELECT * FROM src"),
            ("a", "SELECT * FROM src"),
        ]),
        &sources(&["src"]),
    )
    .unwrap();
    assert_eq!(order(&dag), ["a", "y", "z", "m"]);
}

#[test]
fn reports_cycle_path() {
    let err = Dag::from_sql(
        models(&[
            ("a", "SELECT * FROM b"),
            ("b", "SELECT * FROM c"),
            ("c", "SELECT * FROM a"),
            ("ok", "SELECT * FROM src"),
        ]),
        &sources(&["src"]),
    )
    .unwrap_err();
    assert_eq!(err.to_string(), "cycle detected: a -> b -> c -> a");
}

#[test]
fn rejects_model_that_reads_itself() {
    let err = Dag::from_sql(models(&[("a", "SELECT * FROM a")]), &sources(&[])).unwrap_err();
    assert_eq!(err.to_string(), "cycle detected: a -> a");
}

#[test]
fn rejects_model_named_like_a_source() {
    let err = Dag::from_sql(models(&[("orders", "SELECT 1")]), &sources(&["orders"])).unwrap_err();
    assert!(err.to_string().contains("same name as a source"), "{err}");
}

#[test]
fn names_the_model_with_bad_sql() {
    let err = Dag::from_sql(models(&[("broken", "SELEC nope")]), &sources(&[])).unwrap_err();
    assert!(err.to_string().contains("parsing model 'broken'"), "{err}");
}

#[test]
fn loads_only_sql_files_from_models_dir() {
    let project = TempProject::new();
    project.write("models/b.sql", "SELECT * FROM a");
    project.write("models/a.sql", "SELECT 1 AS x");
    project.write("models/notes.md", "SELECT * FROM nowhere");

    let dag = Dag::load(&ProjectFiles::of(project.path()), &sources(&[])).unwrap();
    assert_eq!(order(&dag), ["a", "b"]);
}

/// A project with model `a` and the file `path`, whose folder is made first.
fn with_file(path: &str) -> TempProject {
    let project = TempProject::new();
    project.write("models/a.sql", "SELECT 1 AS x");
    let folder = project.path().join(path);
    std::fs::create_dir_all(folder.parent().unwrap()).unwrap();
    project.write(path, "SELECT 2 AS x");
    project
}

#[test]
fn a_model_in_a_subfolder_is_an_error_at_any_depth() {
    for path in [
        "models/staging/stg_orders.sql",
        "models/staging/web/stg_orders.sql",
    ] {
        let project = with_file(path);
        let err = Dag::load(&ProjectFiles::of(project.path()), &sources(&[])).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("{path} is not read: move it into models/ (pqflow doesn't read subfolders)")
        );
    }
}

#[test]
fn a_subfolder_of_models_without_sql_files_is_allowed() {
    let project = with_file("models/docs/notes.md");
    let dag = Dag::load(&ProjectFiles::of(project.path()), &sources(&[])).unwrap();
    assert_eq!(order(&dag), ["a"]);
}

mod selection {
    use super::*;
    use pqflow::internals::dag::Selector;

    /// a -> b -> d, a -> c -> d, and e on its own.
    fn diamond() -> Dag {
        Dag::from_sql(
            models(&[
                ("a", "SELECT * FROM src"),
                ("b", "SELECT * FROM a"),
                ("c", "SELECT * FROM a"),
                ("d", "SELECT * FROM b JOIN c USING (id)"),
                ("e", "SELECT * FROM src"),
            ]),
            &sources(&["src"]),
        )
        .unwrap()
    }

    fn pick(selector: &str) -> Vec<String> {
        let selector: Selector = selector.parse().unwrap();
        diamond().select(&selector).unwrap().into_iter().collect()
    }

    #[test]
    fn parses_selectors() {
        let cases = [
            ("x", false, false),
            ("x+", false, true),
            ("+x", true, false),
            ("+x+", true, true),
        ];
        for (text, upstream, downstream) in cases {
            let s: Selector = text.parse().unwrap();
            assert_eq!(
                s,
                Selector {
                    name: "x".into(),
                    upstream,
                    downstream
                },
                "{text}"
            );
        }
    }

    #[test]
    fn rejects_selectors_without_a_name() {
        for text in ["", "+", "++"] {
            let err = text.parse::<Selector>().unwrap_err();
            assert!(err.to_string().contains("names no model"), "{text}: {err}");
        }
    }

    #[test]
    fn plain_name_picks_only_that_model() {
        assert_eq!(pick("b"), ["b"]);
    }

    #[test]
    fn plus_after_adds_downstream() {
        assert_eq!(pick("b+"), ["b", "d"]);
        assert_eq!(pick("a+"), ["a", "b", "c", "d"]);
    }

    #[test]
    fn plus_before_adds_upstream() {
        assert_eq!(pick("+b"), ["a", "b"]);
        assert_eq!(pick("+d"), ["a", "b", "c", "d"]);
    }

    #[test]
    fn plus_on_both_sides_adds_both() {
        assert_eq!(pick("+b+"), ["a", "b", "d"]);
        assert_eq!(pick("+e+"), ["e"]);
    }

    #[test]
    fn rejects_unknown_model() {
        let selector: Selector = "nope+".parse().unwrap();
        let err = diamond().select(&selector).unwrap_err();
        assert_eq!(err.to_string(), "unknown model 'nope'");
    }
}
