//! A changed model builds only what the change touches: a comment nothing, and a new column only
//! the models that read it.

use crate::common::TempProject;
use std::process::Command;

const LINES: &str = "SELECT id, country, euros FROM orders";
const REPORT: &str = "SELECT country, sum(euros) AS euros FROM lines GROUP BY country";

fn project(models: &[(&str, &str)]) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\norders = \"data/orders.csv\"\n",
    );
    p.write(
        "data/orders.csv",
        "id,country,euros\n1,AT,10\n2,DE,20\n3,DE,5\n",
    );
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    p
}

fn cli(p: &TempProject, args: &[&str]) -> String {
    let o = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = String::from_utf8([o.stdout, o.stderr].concat()).unwrap();
    assert!(o.status.success(), "{args:?}: {text}");
    text
}

/// The models that a run built, and not skipped, by name.
fn built(p: &TempProject, args: &[&str]) -> Vec<String> {
    let results = p.path().join("results.json");
    let save = ["run", "--results", results.to_str().unwrap()];
    cli(p, &[&save, args].concat());
    let text = std::fs::read_to_string(&results).unwrap();
    let doc: serde_json::Value = serde_json::from_str(&text).unwrap();
    let models = doc["models"].as_array().unwrap().iter();
    let built = models.filter(|m| m["status"] == "built");
    let mut names: Vec<String> = built
        .map(|m| m["name"].as_str().unwrap().to_string())
        .collect();
    names.sort();
    names
}

const NONE: [&str; 0] = [];

/// Case H04 of pqflow-testbed.
#[test]
fn a_comment_builds_nothing() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    assert_eq!(built(&p, &[]), ["lines", "report"]);
    let explained = "-- One row for each order.\nSELECT id, country,\n  euros FROM orders";
    p.write("models/lines.sql", explained);
    assert!(cli(&p, &["run", "--dry-run"]).contains("up to date"));
    assert_eq!(built(&p, &[]), NONE);
    assert_eq!(built(&p, &[]), NONE);
    // A setting in a comment is none.
    p.write(
        "models/lines.sql",
        &format!("-- pqflow: sort_by=id\n{explained}"),
    );
    assert!(built(&p, &[]).contains(&"lines".to_string()));
}

/// Case H05 of pqflow-testbed, and a reader of the reader.
#[test]
fn a_new_column_builds_only_the_models_that_read_it() {
    let p = project(&[
        ("lines", "SELECT country, euros FROM orders"),
        ("report", REPORT),
        ("top", "SELECT max(euros) AS euros FROM report"),
        ("copy", "SELECT * FROM lines"),
        ("rows", "SELECT count(*) AS n FROM lines"),
    ]);
    built(&p, &[]);
    p.write("models/lines.sql", "SELECT country, euros, id FROM orders");
    let plan = cli(&p, &["run", "--dry-run"]);
    let report = plan.lines().find(|l| l.contains(" report ")).unwrap();
    assert!(
        report.starts_with("maybe") && report.contains("reads 'lines', which is built"),
        "{plan}"
    );
    assert_eq!(built(&p, &[]), ["copy", "lines"]);
    assert_eq!(built(&p, &[]), NONE);
    // What was skipped is still compared with the next change.
    p.write(
        "models/lines.sql",
        "SELECT country, euros * 2 AS euros, id FROM orders",
    );
    assert_eq!(built(&p, &[]), ["copy", "lines", "report", "top"]);
}

/// The values of a column count with the rows that they are in, and not their order.
#[test]
fn other_rows_build_the_readers() {
    let p = project(&[
        ("lines", LINES),
        ("report", REPORT),
        ("big", "SELECT id FROM lines WHERE euros > 9"),
        ("rows", "SELECT count(*) AS n FROM lines"),
    ]);
    built(&p, &[]);
    p.write("models/lines.sql", &format!("{LINES} ORDER BY id DESC"));
    assert_eq!(built(&p, &[]), ["lines"]);
    // Each column has the same values as before, in other rows. Only the filter of `big` reads
    // `euros`.
    p.write(
        "models/lines.sql",
        "SELECT id, country, CASE id WHEN 1 THEN 20 WHEN 2 THEN 10 ELSE euros END AS euros FROM orders",
    );
    assert_eq!(built(&p, &[]), ["big", "lines", "report"]);
    p.write("models/lines.sql", &format!("{LINES} UNION ALL {LINES}"));
    assert_eq!(built(&p, &[]), ["big", "lines", "report", "rows"]);
}

/// The reader's SQL is the same and the columns it read are too, but it means something else.
#[test]
fn a_reader_whose_meaning_changes_is_built() {
    let p = project(&[
        ("lines", "SELECT id, euros FROM orders"),
        ("names", "SELECT id, country FROM orders"),
        ("joined", "SELECT * FROM lines NATURAL JOIN names"),
        ("every", "SELECT * FROM lines"),
        ("v", "-- pqflow: materialized=view\nSELECT * FROM lines"),
        ("through", "SELECT * FROM v"),
        ("used", "SELECT sum(euros) AS euros FROM v"),
    ]);
    built(&p, &[]);
    // Only the order of the columns is another one.
    p.write("models/lines.sql", "SELECT euros, id FROM orders");
    let now = built(&p, &[]);
    for name in ["every", "joined", "through"] {
        assert!(now.contains(&name.to_string()), "{name}: {now:?}");
    }
    assert!(!now.contains(&"used".to_string()), "{now:?}");

    // `names` gets a column that the join is then also about.
    p.write(
        "models/names.sql",
        "SELECT id, country, euros + 1 AS euros FROM orders",
    );
    assert!(built(&p, &[]).contains(&"joined".to_string()));
}

/// A change of the type is one, also if the values look the same.
#[test]
fn another_type_builds_the_readers() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    built(&p, &[]);
    p.write(
        "models/lines.sql",
        "SELECT id, country, CAST(euros AS DOUBLE) AS euros FROM orders",
    );
    assert_eq!(built(&p, &[]), ["lines", "report"]);
}

/// New rows in a source build what reads it, whatever else has changed.
#[test]
fn a_changed_source_builds_as_ever() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    built(&p, &[]);
    p.write("data/orders.csv", "id,country,euros\n1,AT,10\n2,DE,200\n");
    p.write("models/lines.sql", &format!("{LINES} WHERE id > 0"));
    assert_eq!(built(&p, &[]), ["lines", "report"]);
    p.write("models/lines.sql", LINES);
    assert_eq!(built(&p, &[]), ["lines"]);
    assert_eq!(built(&p, &["--full"]), ["lines", "report"]);
}

/// A change of both, or a run that left the reader out, builds it: when in doubt, build.
#[test]
fn a_reader_that_was_left_out_is_built() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    built(&p, &[]);
    p.write("models/lines.sql", &format!("{LINES} WHERE id > 0"));
    assert_eq!(built(&p, &["--select", "lines"]), ["lines"]);
    assert_eq!(built(&p, &[]), ["report"]);
    p.write("models/lines.sql", LINES);
    p.write("models/report.sql", &REPORT.replace("sum", "max"));
    assert_eq!(built(&p, &[]), ["lines", "report"]);
}
