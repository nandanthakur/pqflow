//! `freshness = { column, within }`: the age of a source without files, from its rows.

use crate::common::TempProject;
use crate::http_server::Server;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use pqflow::internals::Loading;
use serde_json::Value;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

/// The time `hours` ago in UTC, such as `2026-12-28T10:00:00`.
fn ago(hours: i64) -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let seconds = now.as_secs() as i64 - hours * 3600;
    let at = ScalarValue::TimestampSecond(Some(seconds), None);
    let text = at.cast_to(&DataType::Utf8).unwrap();
    text.try_as_str().unwrap().unwrap().to_string()
}

fn project(server: &Server, settings: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources.items]\ntype = \"http_api\"\nurl = \"{}/items\"\n{settings}\n",
            server.origin()
        ),
    );
    p.write("models/m.sql", "SELECT id FROM items");
    p.write("models/other.sql", "SELECT 1 AS id");
    p
}

/// Whether it exits 0, what it prints, and the `tests` of its results file.
fn test(p: &TempProject, args: &[&str]) -> (bool, String, Value) {
    let results = p.path().join("results.json");
    let o = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("test")
        .args(args)
        .arg("--results")
        .arg(&results)
        .current_dir(p.path())
        .output()
        .unwrap();
    let text = [o.stdout, o.stderr].map(|b| String::from_utf8(b).unwrap());
    let doc: Value = serde_json::from_slice(&std::fs::read(results).unwrap()).unwrap();
    (o.status.success(), text.concat(), doc["tests"].clone())
}

/// An API whose rows were changed at the times `at`, and a limit of 24 hours.
fn answered(at: &[Option<String>], column_type: &str) -> (Server, TempProject) {
    let server = Server::start();
    let rows = at.iter().enumerate();
    let rows: Vec<Value> = rows
        .map(|(id, at)| serde_json::json!({"id": id, "at": at}))
        .collect();
    server.send(200, "", &Value::from(rows).to_string());
    let settings = format!(
        "columns = {{ id = \"bigint\", at = \"{column_type}\" }}\n\
         freshness = {{ column = \"at\", within = \"24h\" }}"
    );
    let p = project(&server, &settings);
    (server, p)
}

#[test]
fn the_newest_row_decides_whatever_the_type_of_its_time() {
    for column_type in ["timestamp", "text"] {
        let zoned = |hours| Some(format!("{}Z", ago(hours)));
        for (at, passes, line) in [
            (
                vec![zoned(90), zoned(5), None],
                true,
                "✓ freshness  items  age 5h, limit 24h",
            ),
            (
                vec![zoned(25), None],
                false,
                "✗ freshness  items  no at within 24h",
            ),
            (vec![None], false, "✗ freshness  items  no at within 24h"),
            (vec![], false, "✗ freshness  items  no at within 24h"),
            // A clock that is ahead, as for a file.
            (
                vec![zoned(-2)],
                true,
                "✓ freshness  items  age 0h, limit 24h",
            ),
        ] {
            let (_server, p) = answered(&at, column_type);
            let (ok, text, tests) = test(&p, &[]);
            assert!(text.contains(line), "{column_type} {at:?}: {text}");
            assert_eq!(ok, passes, "{column_type} {at:?}: {text}");
            assert_eq!(tests[0]["kind"], "freshness");
            assert_eq!(tests[0]["name"], "items");
            let error = (!passes).then_some("no at within 24h");
            assert_eq!(tests[0]["error"], Value::from(error));
        }
    }
}

#[test]
fn a_placeholder_far_in_the_future_does_not_make_a_source_fresh() {
    for (column_type, at) in [
        ("timestamp", "9999-12-31T00:00:00Z"),
        ("text", "9999-12-31T00:00:00Z"),
        ("date", "9999-12-31"),
    ] {
        let (_server, p) = answered(&[Some(at.to_string())], column_type);
        let (ok, text, _) = test(&p, &[]);
        assert!(
            !ok && text.contains("no at within 24h"),
            "{column_type}: {text}"
        );
    }
}

#[test]
fn a_date_counts_from_the_start_of_its_day() {
    for (hours, passes) in [(0, true), (48, false)] {
        let day = ago(hours)[..10].to_string();
        let (_server, p) = answered(&[Some(day)], "date");
        let (ok, text, _) = test(&p, &[]);
        assert_eq!(ok, passes, "{text}");
    }
}

#[test]
fn an_api_is_asked_once_for_its_freshness_and_its_checks() {
    let (server, p) = answered(&[Some(format!("{}Z", ago(1)))], "timestamp");
    let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    p.write(
        "pqflow.toml",
        &format!("{config}[tests.items]\nid = [\"unique\"]\n"),
    );
    let (ok, text, tests) = test(&p, &[]);
    assert!(ok, "{text}");
    assert_eq!(tests.as_array().unwrap().len(), 2, "{text}");
    assert_eq!(server.take().len(), 1);
}

#[test]
fn a_source_that_the_selected_model_does_not_read_is_not_asked() {
    let (server, p) = answered(&[None], "timestamp");
    let (ok, text, _) = test(&p, &["--select", "other"]);
    assert!(ok && text.contains("no tests selected"), "{text}");
    assert_eq!(server.take().len(), 0);
    let (ok, text, _) = test(&p, &["--select", "m"]);
    assert!(!ok && text.contains("no at within 24h"), "{text}");
}

#[test]
fn a_column_that_cannot_be_checked_is_named() {
    for (column, wants) in [
        ("id", "column 'id' is bigint; it must hold dates or times"),
        ("gone", "it has no column 'gone'"),
    ] {
        let (_server, p) = answered(&[None], "text");
        let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
        let column = format!("column = \"{column}\"");
        p.write("pqflow.toml", &config.replace("column = \"at\"", &column));
        let (ok, text, _) = test(&p, &[]);
        assert!(!ok, "{text}");
        assert!(text.contains("freshness of source 'items'"), "{text}");
        assert!(text.contains(wants), "{wants}: {text}");
    }
}

#[test]
fn the_freshness_of_files_is_reported_when_an_api_fails() {
    let server = Server::start();
    server.answer(404, "");
    let p = project(
        &server,
        "freshness = { column = \"at\", within = \"24h\" }\n\
         [sources.orders]\npath = \"orders.csv\"\nfreshness = \"24h\"",
    );
    p.write("orders.csv", "id\n1\n");
    let (ok, text, tests) = test(&p, &[]);
    assert!(!ok, "{text}");
    assert!(text.contains("✓ freshness  orders  age 0h"), "{text}");
    assert_eq!(tests.as_array().unwrap().len(), 1, "{text}");
}

#[test]
fn a_mistake_in_the_limit_is_found_when_the_project_is_read() {
    let server = Server::start();
    for (freshness, wants) in [
        ("{ column = \"at\" }", "freshness needs a within, such as"),
        ("{ within = \"24h\" }", "freshness needs a column, such as"),
        (
            "{ column = 1, within = \"24h\" }",
            "freshness needs a column, such as",
        ),
        (
            "{ column = \"at\", within = \"soon\" }",
            "freshness within \"soon\" is not a duration",
        ),
        (
            "{ column = \"at\", within = \"24h\", x = 1 }",
            "unknown key \"x\" in freshness",
        ),
        ("\"24h\"", "freshness needs a column here"),
    ] {
        let p = project(&server, &format!("freshness = {freshness}"));
        let e = Loading::of(p.path()).config().unwrap_err();
        let e = format!("{e:#}");
        assert!(
            e.contains("source 'items'") && e.contains(wants),
            "{freshness}: {e}"
        );
    }
}
