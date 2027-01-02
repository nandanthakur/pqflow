//! `run --wait`: waiting for another command that has the output directory, and exit code 75.

use crate::common::TempProject;
use crate::http_api::text;
use pqflow::event::Event;
use pqflow::{Project, RunOptions};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const LOCK_HELD: Option<i32> = Some(75);

fn project() -> TempProject {
    let p = TempProject::new();
    p.write("pqflow.toml", "output_dir = \"out\"\n");
    p.write("models/m.sql", "SELECT 1 AS id");
    p
}

fn pqflow(p: &TempProject, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
    command.arg("-p").arg(p.path()).args(args);
    command
}

/// The lock, as another command has it.
fn held(p: &TempProject) -> File {
    std::fs::create_dir_all(p.path().join("out")).unwrap();
    p.write("out/.pqflow.lock", "");
    let path = p.path().join("out/.pqflow.lock");
    let file = File::options().write(true).open(path).unwrap();
    file.lock().unwrap();
    file
}

#[test]
fn a_held_lock_ends_with_its_own_exit_code() {
    let p = project();
    let lock = held(&p);
    for args in [
        &["run"][..],
        &["run", "--wait", "1 second"],
        &["compact"],
        &["clean", "--yes"],
    ] {
        let o = pqflow(&p, args).output().unwrap();
        assert_eq!(o.status.code(), LOCK_HELD, "{args:?}: {}", text(&o));
        assert!(text(&o).contains("is locked: another pqflow command"));
        let waits = text(&o).contains("waiting up to 1.00s for it");
        assert_eq!(waits, args.len() == 3, "{args:?}: {}", text(&o));
    }
    drop(lock);
    p.write("models/m.sql", "SELECT nope");
    let o = pqflow(&p, &["run"]).output().unwrap();
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
}

#[test]
fn a_run_that_waits_starts_when_the_other_one_is_done() {
    let p = project();
    let lock = held(&p);
    let mut run = pqflow(&p, &["run", "--wait", "5 minutes"])
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut err = BufReader::new(run.stderr.take().unwrap());
    let mut line = String::new();
    err.read_line(&mut line).unwrap();
    assert!(line.contains("another pqflow command is using"), "{line}");
    assert!(!p.path().join("out/m.parquet").exists());
    drop(lock);
    let mut rest = String::new();
    err.read_to_string(&mut rest).unwrap();
    assert!(run.wait().unwrap().success(), "{rest}");
    assert!(!rest.contains("waiting up to"), "said twice: {rest}");
    assert!(p.path().join("out/m.parquet").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn of_two_runs_at_once_the_second_builds_nothing_twice() {
    let p = project();
    let built: Arc<Mutex<Vec<String>>> = Arc::default();
    let run = || {
        let built = Arc::clone(&built);
        let project = Project::loader(p.path()).on_event(move |event| {
            if let Event::Building { model, .. } = event {
                built.lock().unwrap().push(model);
                // Long enough for the other run to find the lock held.
                std::thread::sleep(Duration::from_millis(600));
            }
        });
        async move {
            let mut options = RunOptions::default();
            options.wait = Some("1 minute".to_string());
            project.load().unwrap().run(&options).await.unwrap();
        }
    };
    let (first, second) = (tokio::spawn(run()), tokio::spawn(run()));
    first.await.unwrap();
    second.await.unwrap();
    assert_eq!(*built.lock().unwrap(), ["m"]);
}

#[test]
fn the_length_is_checked_before_anything_else() {
    let p = project();
    for wait in ["soon", "10", "0 minutes", "3 days"] {
        let o = pqflow(&p, &["run", "--wait", wait]).output().unwrap();
        assert_eq!(o.status.code(), Some(1));
        let expected = format!("--wait must be a length of time such as \"90 seconds\" or \"10 minutes\", got \"{wait}\"");
        assert!(text(&o).contains(&expected), "{}", text(&o));
    }
    assert!(!p.path().join("out").exists());
}
