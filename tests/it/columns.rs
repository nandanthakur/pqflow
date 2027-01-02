//! `[columns]`: descriptions, tags and masks of columns, and what a model says about itself.

use crate::common::TempProject;
use datafusion::arrow::util::pretty::pretty_format_batches;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, query, Work};
use serde_json::{json, Value};
use std::process::Command;

const PEOPLE: &str = "SELECT id, email, born FROM people";

fn project(config: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "people.csv",
        "id,email,born\n1,anna@example.com,1990-02-03\n2,,1991-04-05\n",
    );
    p.write("models/customers.sql", PEOPLE);
    p.write(
        "models/mails.sql",
        "SELECT id, lower(email) AS mail FROM customers",
    );
    configure(&p, config);
    p
}

fn configure(p: &TempProject, config: &str) {
    let base = "output_dir = \"out\"\n[sources]\npeople = \"people.csv\"\n";
    p.write("pqflow.toml", &format!("{base}{config}"));
}

/// The models that a run built, which skips what is up to date.
async fn run(p: &TempProject) -> Vec<String> {
    let loaded = load_project(p.path()).unwrap();
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let built = runner::run_with(&Work::on(&loaded), &options)
        .await
        .unwrap();
    let mut built: Vec<String> = built.into_iter().map(|r| r.name).collect();
    built.sort();
    built
}

async fn rows(p: &TempProject, sql: &str) -> String {
    let loaded = load_project(p.path()).unwrap();
    let rows = query::query(&Work::on(&loaded), sql).await.unwrap();
    let rows = rows.collect().await.unwrap();
    pretty_format_batches(&rows).unwrap().to_string()
}

async fn described(p: &TempProject) -> Value {
    let loaded = load_project(p.path()).unwrap();
    let text = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
    serde_json::from_str(&text).unwrap()
}

fn named<'a>(list: &'a Value, name: &str) -> &'a Value {
    let mut entries = list.as_array().unwrap().iter();
    entries.find(|entry| entry["name"] == name).unwrap()
}

fn load_error(p: &TempProject) -> String {
    format!("{:#}", load_project(p.path()).unwrap_err())
}

/// Whether a file under `dir` has `text` in it. The outputs are written without compression.
fn has_text(dir: &std::path::Path, text: &str) -> bool {
    let entries = std::fs::read_dir(dir).unwrap();
    entries.map(|entry| entry.unwrap().path()).any(|path| {
        if path.is_dir() {
            return has_text(&path, text);
        }
        let bytes = std::fs::read(path).unwrap();
        bytes
            .windows(text.len())
            .any(|part| part == text.as_bytes())
    })
}

#[tokio::test]
async fn descriptions_and_tags_are_in_the_catalog_and_rebuild_nothing() {
    let p = project("");
    assert_eq!(run(&p).await, ["customers", "mails"]);
    let plain = described(&p).await;
    for key in ["description", "owner", "unknown_columns"] {
        assert!(named(&plain["models"], "customers").get(key).is_none());
    }

    configure(
        &p,
        r#"
[models.customers]
description = "One row per customer"
owner = "sales"
[columns.people]
email = { description = "Where they get mail", tags = ["personal"] }
[columns.customers]
id = { description = "The key" }
emial = { tags = ["personal"] }
"#,
    );
    p.write(
        "models/mails.sql",
        "-- pqflow: description = Who to write to\n-- pqflow: owner=\"sales, mail\"\n\
         SELECT id, lower(email) AS mail FROM customers",
    );
    assert!(run(&p).await.is_empty());

    let doc = described(&p).await;
    let people = named(&doc["sources"], "people");
    let email = named(&people["columns"], "email");
    assert_eq!(email["description"], "Where they get mail");
    assert_eq!(email["tags"], json!(["personal"]));
    let customers = named(&doc["models"], "customers");
    assert_eq!(customers["description"], "One row per customer");
    assert_eq!(customers["owner"], "sales");
    assert_eq!(customers["unknown_columns"], json!(["emial"]));
    let columns = &customers["columns"];
    assert_eq!(named(columns, "id")["description"], "The key");
    assert!(named(columns, "id").get("inherited_tags").is_none());
    assert_eq!(
        named(columns, "email")["inherited_tags"],
        json!(["personal"])
    );
    let mails = named(&doc["models"], "mails");
    assert_eq!(mails["description"], "Who to write to");
    assert_eq!(mails["owner"], "sales, mail");
    assert_eq!(
        named(&mails["columns"], "mail")["inherited_tags"],
        json!(["personal"])
    );
}

#[tokio::test]
async fn a_column_that_cannot_be_followed_is_not_called_harmless() {
    let p = project("[columns.people]\nemail = { tags = [\"personal\"] }\n");
    p.write(
        "models/customers.sql",
        "SELECT id, (SELECT max(email) FROM people) AS email FROM people",
    );
    let doc = described(&p).await;
    let email = named(&named(&doc["models"], "customers")["columns"], "email").clone();
    assert_eq!(email["inherited_tags_reason"], email["lineage_reason"]);
    assert!(email["inherited_tags_reason"].is_string(), "{email}");
    let mails = &named(&doc["models"], "mails")["columns"];
    assert_eq!(
        named(mails, "mail")["inherited_tags_reason"],
        "column 'email' of 'customers' can't be followed"
    );
    assert!(named(mails, "id").get("inherited_tags_reason").is_none());

    // Nothing is tagged, so there is nothing to say.
    configure(&p, "");
    let doc = described(&p).await;
    let mails = &named(&doc["models"], "mails")["columns"];
    assert!(named(mails, "mail").get("inherited_tags_reason").is_none());
}

#[tokio::test]
async fn a_masked_value_is_in_no_file() {
    let settings = r#"
compression = "uncompressed"
keep_snapshots = 2
[models.customers]
publish = { type = "file", path = "sent/customers.csv" }
[tests.customers]
id = [{ check = { range = { max = 1 } }, severity = "quarantine" }]
[columns.customers]
email = { tags = ["personal"], mask = "'***' -- hidden" }
born = { mask = "date_trunc('year', born)" }
"#;
    let p = project("");
    let text = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    let (top, sources) = text.split_once('\n').unwrap();
    let (first, rest) = settings.split_once("[models.customers]").unwrap();
    p.write(
        "pqflow.toml",
        &format!("{top}\n{first}{sources}[models.customers]{rest}"),
    );
    p.write(
        "people.csv",
        "id,email,born\n1,anna@example.com,1990-02-03\n,,1991-04-05\n7,zoe@example.com,1999-09-09\n",
    );
    p.write(
        "models/customers.sql",
        "-- pqflow: tags = [\"people\"]\n\
         WITH all_of_them AS (SELECT * FROM people)\n\
         SELECT id, email, born FROM all_of_them; -- the end\n",
    );
    assert_eq!(run(&p).await, ["customers", "mails"]);
    p.write(
        "people.csv",
        "id,email,born\n1,anna@example.com,1990-02-03\n2,bob@example.com,1991-04-05\n",
    );
    assert_eq!(run(&p).await, ["customers", "mails"]);

    let found = rows(&p, "SELECT * FROM customers ORDER BY id").await;
    assert!(found.contains("| 1  | ***   | 1990-01-01"), "{found}");
    let found = rows(&p, "SELECT * FROM mails ORDER BY id").await;
    assert!(found.contains("| 1  | ***  |"), "{found}");
    for dir in ["out", "sent"] {
        let dir = p.path().join(dir);
        assert!(has_text(&dir, "***"), "{}", dir.display());
        assert!(!has_text(&dir, "example.com"), "{}", dir.display());
    }

    let doc = described(&p).await;
    let customers = named(&doc["models"], "customers");
    assert!(!customers["sql"].as_str().unwrap().contains("REPLACE"));
    let email = named(&customers["columns"], "email");
    assert_eq!(email["tags"], json!(["personal"]));
    assert_eq!(email["mask"], "'***' -- hidden");
    // What a mask made is not the value.
    let mail = &named(&doc["models"], "mails")["columns"];
    assert!(named(mail, "mail").get("inherited_tags").is_none());
}

#[tokio::test]
async fn a_mask_keeps_null_and_can_use_functions_and_any_type() {
    let p = project(
        "[functions]\nhidden = { args = [\"text\"], sql = \"left(text, 1) || '***'\" }\n\
         [columns.customers]\nemail = { mask = \"hidden(email)\" }\nid = { mask = \"'no'\" }\n\
         born = { mask = \"'no'\" }\n",
    );
    run(&p).await;
    let found = rows(&p, "SELECT * FROM customers ORDER BY email").await;
    assert!(found.contains("| no | a***  | no   |"), "{found}");
    assert!(found.contains("| no |       | no   |"), "{found}");

    configure(&p, "[columns.customers]\nemail = { mask = \"NULL\" }\n");
    assert_eq!(run(&p).await, ["customers", "mails"]);
    let found = rows(&p, "SELECT count(*) AS n, count(email) AS e FROM customers").await;
    assert!(found.contains("| 2 | 0 |"), "{found}");
}

#[tokio::test]
async fn a_new_mask_builds_the_model_again_and_a_mistake_in_it_writes_nothing() {
    let p = project("");
    run(&p).await;
    configure(&p, "[columns.customers]\nemail = { mask = \"'***'\" }\n");
    assert_eq!(run(&p).await, ["customers", "mails"]);
    assert!(run(&p).await.is_empty());

    for (columns, wants) in [
        ("emial = { mask = \"'***'\" }", "emial"),
        ("email = { mask = \"nope(email)\" }", "nope"),
    ] {
        configure(&p, &format!("[columns.customers]\n{columns}\n"));
        let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
            .arg("--project")
            .arg(p.path())
            .arg("run")
            .output()
            .unwrap();
        let err = String::from_utf8(out.stderr).unwrap();
        assert!(!out.status.success());
        assert!(
            err.contains("with the masks of [columns.customers] in its SQL") && err.contains(wants),
            "{err}"
        );
    }
}

#[test]
fn mistakes_are_found_at_load() {
    for (columns, wants) in [
        (
            "[columns.nobody]\nid = { tags = [\"a\"] }",
            "[columns.nobody] names no source and no model",
        ),
        (
            "[columns.people]\nemail = { mask = \"NULL\" }",
            "put the mask on the model that reads it",
        ),
        (
            "[columns.customers]\nemail = { mask = \"1) FROM people --\" }",
            "the mask of [columns.customers] email",
        ),
        (
            "[columns.customers]\nemail = { hide = true }",
            "unknown field `hide`",
        ),
        (
            "[columns.customers]\nemail = { tags = \"personal\" }",
            "a sequence",
        ),
    ] {
        let p = project(columns);
        let err = load_error(&p);
        assert!(err.contains(wants), "{columns}: {err}");
    }
}
