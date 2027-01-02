//! Hashes with a key that only the environment has: `hmac` and `[keys]`.

use crate::common::TempProject;
use std::path::Path;
use std::process::Command;

const KEY: &str = "correct-horse-battery";
/// Of ann@example.com, as `openssl dgst -sha256 -hmac correct-horse-battery` gives it.
const ANN: &str = "0cd15bf6a53dc1b8bbff760ba6107fc5516a8103829f6444b2a451f6f76ffa22";
const CONFIG: &str = "output_dir = \"out\"\n[sources]\ncustomers = \"customers.csv\"\n\
                      [keys]\npseudonyms = \"${PQFLOW_TEST_KEY}\"\n";
const HASH: &str = "SELECT id, encode(hmac(email, 'pseudonyms'), 'hex') AS person FROM customers";

fn project(models: &[(&str, &str)]) -> TempProject {
    let p = TempProject::new();
    p.write("pqflow.toml", CONFIG);
    p.write("customers.csv", "id,email,at\n1,ann@example.com,1\n2,,1\n");
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    p
}

/// Whether it succeeded, and all that it printed.
fn pqflow(p: &TempProject, key: Option<&str>, args: &[&str]) -> (bool, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
    command.arg("--project").arg(p.path()).args(args);
    match key {
        Some(key) => command.env("PQFLOW_TEST_KEY", key),
        None => command.env_remove("PQFLOW_TEST_KEY"),
    };
    let o = command.output().unwrap();
    let text = String::from_utf8([o.stdout, o.stderr].concat()).unwrap();
    (o.status.success(), text)
}

fn succeeds(p: &TempProject, key: &str, args: &[&str]) -> String {
    let (is_ok, text) = pqflow(p, Some(key), args);
    assert!(is_ok, "{args:?}: {text}");
    text
}

fn fails(p: &TempProject, key: Option<&str>, args: &[&str]) -> String {
    let (is_ok, text) = pqflow(p, key, args);
    assert!(!is_ok, "{args:?}: {text}");
    text
}

#[test]
fn the_hash_is_the_one_that_openssl_gives() {
    let p = project(&[("m", HASH)]);
    succeeds(&p, KEY, &["run"]);
    let rows = succeeds(&p, KEY, &["query", "SELECT * FROM m ORDER BY id"]);
    assert!(rows.contains(ANN), "{rows}");
    let nulls = "SELECT COUNT(*) - COUNT(person) AS nulls FROM m";
    assert!(succeeds(&p, KEY, &["query", nulls]).contains("| 1 "));
}

/// The key as it is, and as the texts that a program makes of bytes.
fn find_key(text: &[u8], place: &str) {
    let hex: String = KEY.bytes().map(|b| format!("{b:02x}")).collect();
    let list = format!("{:?}", KEY.as_bytes());
    for form in [KEY, &hex, list.trim_matches(['[', ']'])] {
        let found = text.windows(form.len()).any(|part| part == form.as_bytes());
        assert!(!found, "{place} has the key");
    }
}

fn find_key_in_files(folder: &Path) -> usize {
    let mut files = 0;
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files += find_key_in_files(&path);
        } else {
            find_key(&std::fs::read(&path).unwrap(), &path.display().to_string());
            files += 1;
        }
    }
    files
}

#[test]
fn the_key_is_in_nothing_that_is_written_or_printed() {
    let broken = "SELECT CAST(encode(hmac(email, 'pseudonyms'), 'hex') AS INT) AS n FROM customers";
    let models = [
        ("m", HASH),
        ("fixed", "SELECT hmac('a', 'pseudonyms') AS h"),
        ("broken", broken),
    ];
    let p = project(&models);
    let (results, events) = (p.path().join("results.json"), p.path().join("events.jsonl"));
    let (results, events) = (results.to_str().unwrap(), events.to_str().unwrap());
    for args in [
        &["run", "--keep-going", "--results", results][..],
        &["run", "--dry-run"],
        &["run", "--explain", "--full"],
        &["run", "--full", "--keep-going", "--events", events],
        &["compile"],
        &["catalog"],
        &["test"],
        &[
            "query",
            "EXPLAIN VERBOSE SELECT hmac(email, 'pseudonyms') FROM customers",
        ],
        &["query", "SELECT hmac(email, 'other') FROM customers"],
    ] {
        let (_, text) = pqflow(&p, Some(KEY), args);
        find_key(text.as_bytes(), &args.join(" "));
    }
    assert!(find_key_in_files(p.path()) > 8);
}

#[test]
fn another_key_builds_only_the_models_that_use_it() {
    let view = format!("-- pqflow: materialized=view\n{HASH}");
    let p = project(&[
        ("people", &view),
        ("m", "SELECT person FROM people"),
        ("other", "SELECT id FROM customers"),
    ]);
    succeeds(&p, KEY, &["run"]);
    let same = succeeds(&p, KEY, &["run"]);
    assert!(!same.contains("built m "), "{same}");
    let why = succeeds(&p, "another", &["run", "--dry-run"]);
    assert!(why.contains("key 'pseudonyms' has a new value"), "{why}");
    succeeds(&p, "another", &["run"]);
    let rows = succeeds(&p, "another", &["query", "SELECT * FROM m"]);
    assert!(!rows.contains(ANN), "{rows}");
    let state = std::fs::read_to_string(p.path().join("out/.pqflow-state.toml")).unwrap();
    assert_eq!(state.matches("[keys] pseudonyms").count(), 1, "{state}");
}

#[test]
fn a_model_never_has_rows_of_two_keys() {
    for (settings, kept) in [
        ("on_vars_change=append", true),
        ("full_refresh=false", true),
        ("unique_key=id\n-- pqflow: keep_history=true", true),
        ("unique_key=id", false),
    ] {
        let sql = format!(
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=at\n\
             -- pqflow: {settings}\n{}",
            HASH.replace("SELECT id", "SELECT id, at")
        );
        let p = project(&[("m", &sql)]);
        succeeds(&p, KEY, &["run"]);
        let rows = "id,email,at\n1,ann@example.com,1\n2,,1\n3,cem@example.com,2\n";
        p.write("customers.csv", rows);
        if kept {
            let out = fails(&p, Some("another"), &["run"]);
            assert!(out.contains("another value of key 'pseudonyms'"), "{out}");
            assert!(out.contains("--full-refresh --select m"), "{out}");
            // Nothing has changed, so the old key still works.
            succeeds(&p, KEY, &["run"]);
            let rows = succeeds(&p, KEY, &["query", "SELECT person FROM m"]);
            assert!(rows.contains(ANN), "{rows}");
            p.write("models/m.sql", &sql.replace("full_refresh=false", "tags=a"));
            succeeds(&p, "another", &["run", "--full-refresh"]);
        } else {
            let out = succeeds(&p, "another", &["run"]);
            assert!(
                out.contains("key 'pseudonyms' of model 'm' has changed"),
                "{out}"
            );
        }
        let rows = succeeds(&p, "another", &["query", "SELECT person FROM m"]);
        assert!(!rows.contains(ANN), "{settings}: {rows}");
    }
}

#[test]
fn a_key_that_is_not_there_fails_before_anything_is_written() {
    let p = project(&[("a", "SELECT 1 AS x"), ("m", HASH)]);
    let out = fails(&p, None, &["run"]);
    let why = "key 'pseudonyms' has its value in ${PQFLOW_TEST_KEY}, which is not set";
    assert!(out.contains("model 'm'") && out.contains(why), "{out}");
    assert!(!p.path().join("out/a.parquet").exists());
    // What doesn't use it needs no key.
    assert!(pqflow(&p, None, &["run", "--select", "a"]).0);
    let query = ["query", "SELECT hmac(email, 'pseudonyms') FROM customers"];
    assert!(fails(&p, None, &query).contains(why));

    for (sql, expected) in [
        (
            "SELECT hmac(email, 'psuedonyms') AS h FROM customers",
            "there is no key 'psuedonyms' in [keys], which has 'pseudonyms'",
        ),
        (
            "SELECT hmac(email, email) AS h FROM customers",
            "the name can't be a column",
        ),
        (
            "SELECT hmac(email) AS h FROM customers",
            "hmac needs a text",
        ),
        (
            "SELECT hmac(id, 'pseudonyms') AS h FROM customers",
            "hmac needs a text",
        ),
    ] {
        p.write("models/m.sql", sql);
        let out = fails(&p, Some(KEY), &["run"]);
        assert!(out.contains(expected), "{sql}: {out}");
    }
}

#[test]
fn a_broken_line_with_a_key_is_not_quoted() {
    let p = project(&[("m", "SELECT 1 AS x")]);
    for line in [
        format!("[keys]\npseudonyms = {KEY}"),
        format!("keys = {{ a = {KEY} }}"),
        format!("[keys]\npseudonyms = \"{KEY}\""),
    ] {
        p.write("pqflow.toml", &format!("{line}\n"));
        let out = fails(&p, None, &["run"]);
        find_key(out.as_bytes(), &out.replace(KEY, "..."));
    }
}
