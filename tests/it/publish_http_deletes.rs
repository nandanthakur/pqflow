//! `delete_url`: telling a web server which rows were deleted, whatever failed in between.

use crate::common::TempProject;
use crate::http_server::{Request, Server};
use crate::publish_http::{cli, config, fails, ids, project, sorted_ids, succeeds, text, ALL};
use object_store::memory::InMemory;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::remote_output::Stop;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use serde_json::json;
use std::sync::Arc;

/// The model `m`, which merges the rows of `t` by `id` and drops those that `t` no longer has.
fn removing(server: &Server, more: &str) -> TempProject {
    let origin = server.origin();
    let settings =
        format!("url = \"{origin}/rows\", method = \"post\", delete_url = \"{origin}/gone\"{more}");
    let sql = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n\
               -- pqflow: unique_key=id\n-- pqflow: delete_missing=true\nSELECT id, n FROM t";
    project(&settings, sql)
}

/// The path and the sorted ids of each request.
fn sent(server: &Server) -> Vec<(String, Vec<u64>)> {
    let requests = server.take();
    let sent = |r: &Request| {
        let path = r.line.strip_prefix("POST ").unwrap().to_string();
        (path, sorted_ids(std::slice::from_ref(r)))
    };
    requests.iter().map(sent).collect()
}

fn gone(ids: &[u64]) -> (String, Vec<u64>) {
    ("/gone".to_string(), ids.to_vec())
}

fn rows(ids: &[u64]) -> (String, Vec<u64>) {
    ("/rows".to_string(), ids.to_vec())
}

const THREE: &str = "id,n\n1,10\n2,20\n3,30\n";

/// Every version of an erased key, and no row that is there already.
#[test]
fn posts_the_versions_of_an_erased_key() {
    let server = Server::start();
    let p = removing(&server, "");
    let erasing = "-- pqflow: keep_history=true\n-- pqflow: erase_when=\"n > 90\"\n";
    let sql = std::fs::read_to_string(p.path().join("models/m.sql")).unwrap();
    let sql = sql.replace("-- pqflow: delete_missing=true\n", erasing);
    p.write("models/m.sql", &sql);
    p.write("data/t.csv", "id,n\n1,10\n2,20\n2,25\n3,30\n");
    succeeds(&p, &["run"]);
    server.take();
    p.write("data/t.csv", "id,n\n2,99\n4,40\n");
    succeeds(&p, &["run"]);
    // At the newest time that the server has, 3 may have changed.
    assert_eq!(sent(&server), [gone(&[2, 2]), rows(&[3, 4])]);
}

#[test]
fn posts_the_keys_of_deleted_rows_before_the_changed_rows() {
    let server = Server::start();
    let p = removing(&server, ", token = \"${pqflow_test_secret}\"");
    p.write("data/t.csv", THREE);
    succeeds(&p, &["run"]);
    assert_eq!(sent(&server), [rows(&[1, 2, 3])]);

    p.write("data/t.csv", "id,n\n1,10\n3,30\n4,40\n");
    let out = succeeds(&p, &["run"]);
    assert!(out.contains("updated 2 rows in"), "{out}");
    let requests = server.take();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].line, "POST /gone");
    assert_eq!(requests[0].rows(), json!([{"id": 2}]));
    assert_eq!(requests[0].header("authorization"), "Bearer hunter2");
    assert_eq!(sorted_ids(&requests[1..]), [3, 4]);
    assert_ne!(requests[0].key(), requests[1].key());

    p.write("data/t.csv", "id,n\n1,10\n3,30\n4,40\n5,50\n");
    succeeds(&p, &["run"]);
    assert_eq!(sent(&server), [rows(&[4, 5])]);
}

#[test]
fn posts_deleted_keys_in_batches() {
    let server = Server::start();
    let p = removing(&server, ", batch_rows = 2");
    p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n4,40\n");
    succeeds(&p, &["run"]);
    server.take();
    p.write("data/t.csv", "id,n\n4,40\n");
    succeeds(&p, &["run"]);
    let requests = server.take();
    let sizes: Vec<usize> = ids(&requests).iter().map(Vec::len).collect();
    assert_eq!(sizes, [2, 1, 1]);
    assert_eq!(sorted_ids(&requests[..2]), [1, 2, 3]);
}

/// Only the failed run saw them go away.
#[test]
fn deleted_keys_come_again_until_a_publish_succeeds() {
    let server = Server::start();
    for fails_at in [1, 2] {
        let p = removing(&server, "");
        p.write("data/t.csv", THREE);
        succeeds(&p, &["run"]);
        server.take();

        p.write("data/t.csv", "id,n\n1,10\n3,30\n");
        for _ in 1..fails_at {
            server.answer(200, "");
        }
        server.answer(500, "");
        fails(&p, &["run"]);
        assert_eq!(sent(&server).len(), fails_at);

        succeeds(&p, &["run"]);
        assert_eq!(sent(&server), [gone(&[2]), rows(&[1, 3])], "{fails_at}");
        p.write("data/t.csv", "id,n\n1,10\n3,30\n4,40\n");
        succeeds(&p, &["run"]);
        assert_eq!(sent(&server), [rows(&[3, 4])], "{fails_at}");
    }
}

/// The server may have taken a row of a publish that failed.
#[test]
fn a_row_that_only_a_failed_publish_sent_is_deleted_too() {
    let server = Server::start();
    let p = removing(&server, "");
    succeeds(&p, &["run"]);
    p.write("data/t.csv", THREE);
    server.answer(500, "");
    fails(&p, &["run"]);
    server.take();
    p.write("data/t.csv", "id,n\n1,10\n2,20\n");
    succeeds(&p, &["run"]);
    assert_eq!(sent(&server), [gone(&[3]), rows(&[1, 2])]);
}

#[test]
fn a_key_that_came_back_is_not_deleted() {
    let server = Server::start();
    let p = removing(&server, "");
    p.write("data/t.csv", THREE);
    succeeds(&p, &["run"]);
    p.write("data/t.csv", "id,n\n1,10\n3,30\n");
    server.take();
    server.answer(500, "");
    fails(&p, &["run"]);
    server.take();
    p.write("data/t.csv", "id,n\n1,10\n2,40\n3,30\n");
    succeeds(&p, &["run"]);
    assert_eq!(sent(&server), [rows(&[1, 2, 3])]);
}

/// No merge sees which rows these remove. The model doesn't have to look for deleted ones.
#[test]
fn rows_that_a_new_output_does_not_have_are_deleted() {
    let server = Server::start();
    let p = removing(&server, "");
    let sql = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n\
               -- pqflow: unique_key=id\n-- pqflow: keep_snapshots=1\nSELECT id, n FROM t";
    p.write("models/m.sql", sql);
    p.write("data/t.csv", THREE);
    succeeds(&p, &["run"]);
    server.take();

    p.write("data/t.csv", "id,n\n1,10\n4,40\n");
    succeeds(&p, &["run", "--full-refresh"]);
    assert_eq!(sent(&server), [gone(&[2, 3]), rows(&[1, 4])]);

    succeeds(&p, &["rollback", "m"]);
    p.write("data/t.csv", "id,n\n1,10\n");
    succeeds(&p, &["run"]);
    assert_eq!(sent(&server), [gone(&[4]), rows(&[1, 2, 3])]);

    p.write("data/t.csv", "id,n\n");
    succeeds(&p, &["run", "--full-refresh"]);
    assert_eq!(sent(&server), [gone(&[1, 2, 3])]);
    p.write("data/t.csv", "id,n\n1,10\n");
    succeeds(&p, &["run"]);
    assert_eq!(sent(&server), [rows(&[1])]);
}

#[test]
fn turning_delete_url_on_sends_all_rows_once_and_moving_it_none() {
    let server = Server::start();
    let p = removing(&server, "");
    let origin = server.origin();
    let publish = |more: &str| {
        let url = format!("url = \"{origin}/rows\", method = \"post\"{more}");
        let models = format!("[models.m]\npublish = {{ type = \"http\", {url} }}\n");
        config(&p, "", &models);
    };
    publish("");
    succeeds(&p, &["run"]);
    server.take();
    publish(&format!(", delete_url = \"{origin}/old\""));
    succeeds(&p, &["run"]);
    assert_eq!(sent(&server), [rows(&[1, 2])]);
    publish(&format!(", delete_url = \"{origin}/gone\""));
    succeeds(&p, &["run"]);
    assert_eq!(sent(&server), []);
    p.write("data/t.csv", "id,n\n2,20\n");
    succeeds(&p, &["run"]);
    assert_eq!(sent(&server), [gone(&[1]), rows(&[2])]);
}

/// One with a partition column, whose values are in the names of folders.
#[test]
fn a_key_of_several_columns_has_all_of_them() {
    let server = Server::start();
    let p = removing(&server, "");
    p.write(
        "models/m.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n\
         -- pqflow: unique_key=day, id\n-- pqflow: delete_missing=true\n\
         -- pqflow: partition_by=day\n\
         SELECT id, n, DATE '2026-01-02' AS day FROM t",
    );
    succeeds(&p, &["run"]);
    server.take();
    p.write("data/t.csv", "id,n\n2,20\n");
    succeeds(&p, &["run"]);
    let requests = server.take();
    assert_eq!(requests[0].line, "POST /gone");
    assert_eq!(requests[0].rows(), json!([{"day": "2026-01-02", "id": 1}]));
}

/// To the server, 2 and "2" may be the same key or not. A delete that goes first is right for both.
#[test]
fn a_key_that_changes_its_type_deletes_all_old_ones_and_sends_all_rows() {
    let server = Server::start();
    let p = removing(&server, "");
    succeeds(&p, &["run"]);
    server.take();
    p.write(
        "models/m.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n\
         -- pqflow: unique_key=id\nSELECT CAST(id AS VARCHAR) AS id, n FROM t WHERE id > 1",
    );
    for status in [500, 200] {
        server.answer(200, "");
        server.answer(status, "");
        let run = cli(&p, &["run", "--full-refresh"]);
        assert_eq!(run.status.success(), status == 200, "{}", text(&run));
        let requests = server.take();
        assert_eq!(sorted_ids(&requests[..1]), [1, 2]);
        assert_eq!(requests[1].rows(), json!([{"id": "2", "n": 20}]));
    }
    p.write("data/t.csv", "id,n\n3,30\n");
    succeeds(&p, &["run", "--full-refresh"]);
    let requests = server.take();
    assert_eq!(requests[0].rows(), json!([{"id": "2"}]));
    assert_eq!(requests[1].rows(), json!([{"id": "3", "n": 30}]));
}

#[test]
fn delete_url_needs_a_key_and_an_address_of_its_own() {
    let publish = |model: &str, settings: &str| {
        format!(
            "[models.{model}]\npublish = {{ type = \"http\", method = \"post\", {settings} }}\n"
        )
    };
    let keyed = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n\
                 -- pqflow: unique_key=id\nSELECT id, n FROM t";
    let p = project("url = \"https://h/m.csv\"", ALL);
    let one = publish(
        "m",
        "url = \"https://h/m\", delete_url = \"https://h/hunter2\"",
    );
    config(&p, "", &one);
    let e = fails(&p, &["dag"]);
    assert!(
        e.contains("model 'm'") && e.contains("delete_url needs a unique_key"),
        "{e}"
    );
    p.write("models/m.sql", keyed);
    p.write("models/n.sql", keyed);
    for other in [
        "url = \"https://h/n\", delete_url = \"https://h/hunter2\"",
        "url = \"https://h/hunter2\"",
        "url = \"https://h/m\"",
    ] {
        config(&p, "", &format!("{one}{}", publish("n", other)));
        let e = fails(&p, &["dag"]);
        assert!(
            e.contains("models 'm' and 'n' both publish to https://h") && !e.contains("hunter2"),
            "{other}: {e}"
        );
    }
}

async fn run_until(p: &TempProject, stop: Option<Stop>) -> anyhow::Result<()> {
    let loaded = load_project(p.path())?;
    let options = RunOptions {
        stop,
        ..RunOptions::default()
    };
    runner::run_with(&Work::on(&loaded), &options).await?;
    Ok(())
}

#[tokio::test]
async fn deleted_keys_arrive_after_a_run_that_was_killed() {
    let server = Server::start();
    for stop in [Stop::AfterBuild, Stop::AfterSave, Stop::AfterPublish] {
        let p = removing(&server, "");
        p.write("data/t.csv", THREE);
        run_until(&p, None).await.unwrap();
        server.take();

        p.write("data/t.csv", "id,n\n1,10\n3,30\n");
        run_until(&p, Some(stop)).await.unwrap_err();
        let mut all = sent(&server);
        run_until(&p, None).await.unwrap();
        all.extend(sent(&server));
        assert!(all.contains(&gone(&[2])), "{stop:?}: {all:?}");
        assert_eq!(all.last(), Some(&rows(&[1, 3])), "{stop:?}");
    }
}

#[tokio::test]
async fn the_keys_are_kept_in_a_remote_output_dir_too() {
    use_store(Scheme::S3, "deleted-keys", Arc::new(InMemory::new()));
    let server = Server::start();
    let p = removing(&server, "");
    let file = p.path().join("pqflow.toml");
    let text = std::fs::read_to_string(&file).unwrap();
    let remote = text.replace("\"out\"", "\"s3://deleted-keys/out\"");
    std::fs::write(&file, remote).unwrap();
    p.write("data/t.csv", THREE);
    run_until(&p, None).await.unwrap();
    server.take();

    p.write("data/t.csv", "id,n\n1,10\n3,30\n");
    server.answer(200, "");
    server.answer(500, "");
    run_until(&p, None).await.unwrap_err();
    assert_eq!(sent(&server), [gone(&[2]), rows(&[3])]);
    run_until(&p, None).await.unwrap();
    assert_eq!(sent(&server), [gone(&[2]), rows(&[1, 3])]);
}
