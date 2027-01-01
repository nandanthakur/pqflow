//! `run --openlineage`: what each model reads and writes, for a data catalogue. The form of the
//! events is tested in `src/events/openlineage.rs`.

use crate::common::TempProject;
use crate::http_server::Server;
use serde_json::{json, Value};
use std::process::{Command, Output};

const KEY: &str = "OPENLINEAGE_API_KEY";

fn project() -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\norders = \"orders.csv\"\n",
    );
    p.write("orders.csv", "id,amount\n1,5\n2,7\n");
    p.write(
        "models/big.sql",
        "SELECT id, amount * 2 AS twice FROM orders",
    );
    p.write(
        "models/v.sql",
        "-- pqflow: materialized = \"view\"\nSELECT twice FROM big",
    );
    p.write("models/total.sql", "SELECT sum(twice) AS total FROM v");
    p
}

fn run(p: &TempProject, to: &str, set: &[(&str, &str)]) -> (Output, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
    command.arg("-p").arg(p.path());
    command.args(["run", "--openlineage", to]);
    command.env_remove(KEY).env_remove("OPENLINEAGE_NAMESPACE");
    let out = command.envs(set.iter().copied()).output().unwrap();
    let text = String::from_utf8_lossy(&out.stderr).into_owned();
    (out, text)
}

/// The events that a run writes to a file.
fn written(p: &TempProject, set: &[(&str, &str)]) -> (Output, Vec<Value>) {
    let file = p.path().join("lineage.jsonl");
    let (out, _) = run(p, file.to_str().unwrap(), set);
    let text = std::fs::read_to_string(file).unwrap();
    let events = text.lines().map(|l| serde_json::from_str(l).unwrap());
    (out, events.collect())
}

fn kinds(events: &[Value]) -> Vec<String> {
    let text = |v: &Value| v.as_str().unwrap().to_string();
    let kind = |e: &Value| format!("{} {}", text(&e["eventType"]), text(&e["job"]["name"]));
    events.iter().map(kind).collect()
}

#[test]
fn a_file_gets_the_start_and_the_end_of_each_model() {
    let p = project();
    let (out, events) = written(&p, &[]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        kinds(&events),
        [
            "START big",
            "COMPLETE big",
            "START v",
            "COMPLETE v",
            "START total",
            "COMPLETE total"
        ]
    );
    let root = p.path().canonicalize().unwrap();
    let path = |name: &str| root.join(name).display().to_string();
    let orders = json!({ "namespace": "file", "name": path("orders.csv") });
    let big = &events[1];
    assert_eq!(big["inputs"], json!([orders]));
    let output = &big["outputs"][0];
    assert_eq!(output["namespace"], "file");
    assert_eq!(output["name"], path("out/big.parquet"));
    let fields = &output["facets"]["columnLineage"]["fields"];
    let from = &fields["twice"]["inputFields"][0];
    assert_eq!(from["name"], orders["name"]);
    assert_eq!(from["field"], "amount");
    assert_eq!(output["outputFacets"]["outputStatistics"]["rowCount"], 2);

    // A view has no file, so it is the project's.
    let view = json!({ "namespace": "pqflow", "name": "v" });
    assert_eq!(events[5]["inputs"], json!([view]));
    let total = &events[5]["outputs"][0]["facets"]["columnLineage"]["fields"]["total"];
    assert_eq!(total["inputFields"][0]["field"], "twice");

    // What is up to date isn't built; views are registered by every run.
    let (_, events) = written(&p, &[("OPENLINEAGE_NAMESPACE", "shop")]);
    assert_eq!(kinds(&events), ["START v", "COMPLETE v"]);
    assert_eq!(events[0]["job"]["namespace"], "shop");
}

#[test]
fn a_model_that_fails_says_why() {
    let p = project();
    p.write("orders.csv", "id,amount\n1,5\n2,x\n");
    p.write(
        "models/big.sql",
        "SELECT CAST(amount AS INT) AS twice FROM orders",
    );
    let (out, events) = written(&p, &[]);
    assert!(!out.status.success());
    assert_eq!(kinds(&events), ["START big", "FAIL big"]);
    let error = &events[1]["run"]["facets"]["errorMessage"]["message"];
    assert!(error.as_str().unwrap().contains("big"), "{error}");
}

#[test]
fn an_address_gets_each_event_with_the_key() {
    let (p, server) = (project(), Server::start());
    let to = format!("{}/api/v1/lineage", server.origin());
    let (out, text) = run(&p, &to, &[(KEY, "hunter2")]);
    assert!(out.status.success(), "{text}");
    assert!(!text.contains("warning"), "{text}");
    let requests = server.take();
    assert_eq!(requests.len(), 6);
    for request in &requests {
        assert_eq!(request.line, "POST /api/v1/lineage");
        assert_eq!(request.header("authorization"), "Bearer hunter2");
        assert_eq!(request.header("content-type"), "application/json");
    }
    let events: Vec<Value> = requests.iter().map(|r| r.rows()).collect();
    assert_eq!(kinds(&events)[..2], ["START big", "COMPLETE big"]);
}

#[test]
fn a_catalogue_that_is_gone_or_refuses_does_not_stop_the_run() {
    let p = project();
    let (out, text) = run(&p, "http://localhost:1/lineage?key=hunter2", &[]);
    assert!(out.status.success(), "{text}");
    assert!(p.path().join("out/total.parquet").exists());
    assert_eq!(text.matches("warning").count(), 1, "{text}");
    assert!(
        text.contains("http://localhost:1 can't be reached"),
        "{text}"
    );
    assert!(!text.contains("hunter2"), "{text}");

    let (p, server) = (project(), Server::start());
    server.answer(403, "");
    let (out, text) = run(&p, &server.origin(), &[]);
    assert!(out.status.success(), "{text}");
    assert_eq!(text.matches("warning").count(), 1, "{text}");
    assert!(text.contains("answered HTTP 403"), "{text}");
    assert_eq!(server.take().len(), 1);
}

#[test]
fn a_wrong_place_is_refused_before_anything_is_built() {
    let p = project();
    let refused = |to: &str, set: &[(&str, &str)], why: &str| {
        let (out, text) = run(&p, to, set);
        assert!(!out.status.success(), "{to}");
        assert!(text.contains(why), "{to}: {text}");
        assert!(!text.contains("hunter2"), "{text}");
        assert!(!p.path().join("out/big.parquet").exists());
    };
    refused("ftp://h/lineage", &[], "only a local path is supported");
    refused(
        "https://bob:hunter2@h/lineage",
        &[],
        "has credentials in it",
    );
    refused(
        "http://h/lineage",
        &[(KEY, "hunter2")],
        "is sent only to an https:// address",
    );
    refused("none/lineage.jsonl", &[], "creating none/lineage.jsonl");
}
