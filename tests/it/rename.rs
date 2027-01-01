//! A model that gets another name: a run says what it would lose, and `pqflow rename` gives the
//! output of the old name to the new one.

use crate::common::TempProject;
use std::process::Command;

const CONFIG: &str = "output_dir = \"out\"\n[sources]\npeople = \"data/people.csv\"\n";
const HISTORY: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=changed\n\
                       -- pqflow: unique_key=id\n-- pqflow: keep_history=true\n\
                       SELECT id, city, changed FROM people";
const BERLIN: &str = "id,city,changed\n1,Berlin,2026-01-01T00:00:00\n";
const HAMBURG: &str = "id,city,changed\n1,Hamburg,2026-03-01T00:00:00\n";

fn project(config: &str, model: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir(p.path().join("data")).unwrap();
    p.write("pqflow.toml", config);
    p.write("data/people.csv", BERLIN);
    p.write("models/customers.sql", model);
    p
}

fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = [out.stdout, out.stderr].concat();
    (out.status.success(), String::from_utf8(text).unwrap())
}

fn ok(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(ok, "{args:?}: {text}");
    text
}

fn fails(p: &TempProject, args: &[&str], why: &str) {
    let (ok, text) = cli(p, args);
    assert!(!ok && text.contains(why), "{args:?}: {text}");
}

/// The model file gets its new name, as somebody would do it.
fn move_model(p: &TempProject) {
    let models = p.path().join("models");
    std::fs::rename(models.join("customers.sql"), models.join("report.sql")).unwrap();
}

fn cities(p: &TempProject) -> Vec<&'static str> {
    let text = ok(p, &["query", "SELECT city FROM report"]);
    let all = ["Berlin", "Hamburg"];
    all.into_iter().filter(|city| text.contains(city)).collect()
}

fn exists(p: &TempProject, path: &str) -> bool {
    p.path().join("out").join(path).exists()
}

#[test]
fn a_history_that_starts_empty_names_the_one_it_had() {
    let p = project(CONFIG, HISTORY);
    ok(&p, &["run"]);
    move_model(&p);
    p.write("data/people.csv", HAMBURG);
    let warning = "model 'report' starts empty, but the output of 'customers' is still there, \
                   which had the same SQL and is no model any more";
    let planned = ok(&p, &["run", "--dry-run"]);
    assert!(planned.contains(warning), "{planned}");
    assert!(
        planned.contains("`pqflow rename customers report`"),
        "{planned}"
    );
    let text = ok(&p, &["run"]);
    assert!(text.contains(warning), "{text}");
    assert!(
        text.contains("`pqflow rename customers report --replace`"),
        "{text}"
    );
    assert_eq!(cities(&p), ["Hamburg"]);

    // Once the new name has an output, that has to be given up on purpose.
    fails(&p, &["rename", "customers", "report"], "--replace");
    let text = ok(&p, &["rename", "customers", "report", "--replace"]);
    assert!(text.contains("renamed customers to report"), "{text}");
    assert_eq!(cities(&p), ["Berlin"]);
    ok(&p, &["run"]);
    assert_eq!(cities(&p), ["Berlin", "Hamburg"]);
    assert!(!exists(&p, "customers"));
}

#[test]
fn another_sql_is_named_only_if_it_kept_a_history() {
    let p = project(CONFIG, HISTORY);
    p.write("models/cities.sql", "SELECT city FROM people");
    ok(&p, &["run"]);
    move_model(&p);
    std::fs::remove_file(p.path().join("models/cities.sql")).unwrap();
    p.write("models/report.sql", &format!("{HISTORY} WHERE id > 0"));
    let text = ok(&p, &["run"]);
    let warning = "the output of 'customers' is still there, which has a history and is no model";
    assert!(text.contains(warning), "{text}");
    assert!(!text.contains("'cities'"), "{text}");
}

#[test]
fn a_model_that_can_be_built_again_starts_without_a_word() {
    let p = project(CONFIG, "SELECT city FROM people");
    ok(&p, &["run"]);
    move_model(&p);
    let text = ok(&p, &["run"]);
    assert!(!text.contains("warning"), "{text}");
}

#[test]
fn a_model_renamed_before_its_next_run_is_up_to_date() {
    let config = format!("keep_snapshots = 2\n{CONFIG}");
    let p = project(&config, "SELECT city FROM people");
    ok(&p, &["run"]);
    p.write("data/people.csv", HAMBURG);
    ok(&p, &["run"]);
    move_model(&p);
    ok(&p, &["rename", "customers", "report"]);
    let text = ok(&p, &["run"]);
    assert!(text.contains("- report  up to date"), "{text}");
    assert!(!exists(&p, "customers.parquet") && !exists(&p, ".snapshots/customers"));
    // The snapshot goes by the new name too.
    ok(&p, &["rollback", "report"]);
    assert_eq!(cities(&p), ["Berlin"]);
}

#[test]
fn the_rows_in_quarantine_move_too() {
    let check = |model: &str| {
        format!("{CONFIG}[tests.{model}]\ncity = [{{ check = \"not_null\", severity = \"quarantine\" }}]\n")
    };
    let p = project(&check("customers"), HISTORY);
    p.write(
        "data/people.csv",
        "id,city,changed\n1,Berlin,2026-01-01T00:00:00\n2,,2026-01-01T00:00:00\n",
    );
    ok(&p, &["run"]);
    move_model(&p);
    p.write("pqflow.toml", &check("report"));
    ok(&p, &["rename", "customers", "report"]);
    assert!(exists(&p, ".quarantine/report.parquet"));
    assert!(!exists(&p, ".quarantine/customers.parquet"));
    let text = ok(&p, &["run"]);
    assert!(text.contains("- report  up to date"), "{text}");
}

#[test]
fn a_rename_that_was_killed_has_to_be_finished() {
    let p = project(CONFIG, HISTORY);
    ok(&p, &["run"]);
    move_model(&p);
    let state = p.path().join("out/.pqflow-state.toml");
    let text = std::fs::read_to_string(&state).unwrap();
    let mut saved: toml::Table = text.parse().unwrap();
    let renaming = toml::from_str("from = \"customers\"\nto = \"report\"").unwrap();
    saved.insert("renaming".to_string(), toml::Value::Table(renaming));
    std::fs::write(&state, toml::to_string(&saved).unwrap()).unwrap();
    for is_moved in [false, true] {
        if is_moved {
            let out = p.path().join("out");
            std::fs::rename(out.join("customers"), out.join("report")).unwrap();
        }
        for run in [&["run"][..], &["run", "--dry-run"], &["run", "--full"]] {
            fails(&p, run, "`pqflow rename customers report`");
        }
        fails(
            &p,
            &["rename", "other", "report"],
            "`pqflow rename customers report`",
        );
    }
    ok(&p, &["rename", "customers", "report"]);
    p.write("data/people.csv", HAMBURG);
    ok(&p, &["run"]);
    assert_eq!(cities(&p), ["Berlin", "Hamburg"]);
}

#[test]
fn refuses_what_is_no_rename() {
    let p = project(CONFIG, HISTORY);
    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT 1 AS n",
    );
    ok(&p, &["run"]);
    for (args, why) in [
        (["rename", "customers", "v"], "'customers' is still a model"),
        (["rename", "gone", "nowhere"], "unknown model 'nowhere'"),
        (["rename", "gone", "v"], "is a view"),
        (["rename", "gone", "customers"], "no output of 'gone'"),
        (["rename", "../x", "customers"], "invalid model name"),
    ] {
        fails(&p, &args, why);
    }
}

/// Names that differ only in case are one output on a Mac; a link is that on any disk.
#[test]
fn never_deletes_the_output_it_was_to_move() {
    let p = project(CONFIG, HISTORY);
    ok(&p, &["run"]);
    move_model(&p);
    let out = p.path().join("out");
    std::os::unix::fs::symlink(out.join("customers"), out.join("report")).unwrap();
    let args = ["rename", "customers", "report", "--replace"];
    fails(&p, &args, "are the same one on this disk");
    assert_eq!(cities(&p), ["Berlin"]);
}

/// A state saved by 0.4.4 has no settings of a model in it.
#[test]
fn an_output_from_an_older_state_may_have_a_history() {
    let p = project(CONFIG, HISTORY);
    ok(&p, &["run"]);
    move_model(&p);
    let state = p.path().join("out/.pqflow-state.toml");
    let mut saved: toml::Table = std::fs::read_to_string(&state).unwrap().parse().unwrap();
    let entry = saved["models"]["customers"].as_table_mut().unwrap();
    assert!(entry.remove("parts").is_some());
    std::fs::write(&state, toml::to_string(&saved).unwrap()).unwrap();
    p.write("models/report.sql", &format!("{HISTORY} WHERE id > 0"));
    let text = ok(&p, &["run"]);
    assert!(text.contains("which may have a history"), "{text}");
}
