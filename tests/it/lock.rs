use crate::common::{write_events, Row, TempProject};
use pqflow::internals::event::Events;
use pqflow::internals::location::Location;
use pqflow::internals::lock::{self, LockHeld, LOCK_FILE};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::watch::{self, Snapshot};
use pqflow::internals::{compact, load_project, snapshot};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// How long `try_lock` retries a held lock, and the pause between tries, as in
/// `src/storage/lock.rs`: other tests in this program spawn processes, and each one
/// briefly holds a copy of every open lock.
const RETRY_TOTAL: Duration = Duration::from_millis(250);
const RETRY_STEP: Duration = Duration::from_millis(10);

const V1: [Row; 2] = [(1, 1, "SE"), (2, 2, "DK")];
const V2: [Row; 3] = [(1, 1, "SE"), (2, 2, "DK"), (3, 3, "SE")];

/// A partitioned model `m` that keeps two snapshots, built twice so one exists.
async fn project() -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\nkeep_snapshots = 2\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    project.write(
        "models/m.sql",
        "-- pqflow: partition_by=country\nSELECT id, country FROM events",
    );
    write_events(&project, &V1).await;
    run(&project).await.unwrap();
    write_events(&project, &V2).await;
    run(&project).await.unwrap();
    project
}

async fn run(project: &TempProject) -> anyhow::Result<()> {
    let (cfg, dag) = load_project(project.path())?;
    runner::run_with(project.path(), &cfg, &dag, &RunOptions::default()).await?;
    Ok(())
}

fn out(project: &TempProject) -> PathBuf {
    project.path().join("out")
}

fn open_lock(project: &TempProject) -> File {
    std::fs::create_dir_all(out(project)).unwrap();
    OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(out(project).join(LOCK_FILE))
        .unwrap()
}

/// Whether `file` got the lock within `RETRY_TOTAL`.
fn try_lock(file: &File) -> bool {
    let started = Instant::now();
    loop {
        match file.try_lock() {
            Ok(()) => return true,
            Err(TryLockError::WouldBlock) if started.elapsed() < RETRY_TOTAL => {
                std::thread::sleep(RETRY_STEP);
            }
            Err(TryLockError::WouldBlock) => return false,
            Err(TryLockError::Error(e)) => panic!("{e}"),
        }
    }
}

/// Hold the lock through a second open file description.
fn hold(project: &TempProject) -> File {
    let file = open_lock(project);
    assert!(try_lock(&file), "the lock is held");
    file
}

fn is_free(project: &TempProject) -> bool {
    try_lock(&open_lock(project))
}

/// Every file under `dir` with its bytes, except the lock file.
fn tree(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(dir: &Path, into: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, into);
            } else if path.file_name().unwrap() != LOCK_FILE {
                into.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    let mut files = BTreeMap::new();
    walk(dir, &mut files);
    files
}

fn assert_locked(err: &anyhow::Error, project: &TempProject) {
    let text = format!("{err:#}");
    assert!(
        text.contains("another pqflow command is using it"),
        "{text}"
    );
    assert!(text.contains(&out(project).display().to_string()), "{text}");
    assert!(err.downcast_ref::<LockHeld>().is_some());
}

#[test]
fn a_held_lock_is_not_free() {
    let project = TempProject::new();
    let held = hold(&project);
    assert!(!is_free(&project));
    drop(held);
    assert!(is_free(&project));
}

#[test]
fn the_helpers_wait_out_a_brief_holder() {
    let project = TempProject::new();
    let release_soon = |held: File| {
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            drop(held);
        })
    };
    let release = release_soon(hold(&project));
    let held = hold(&project);
    release.join().unwrap();
    let release = release_soon(held);
    assert!(is_free(&project));
    release.join().unwrap();
}

#[tokio::test]
async fn run_fails_at_once_and_changes_nothing() {
    let project = project().await;
    let before = tree(&out(&project));
    let _held = hold(&project);
    let err = run(&project).await.unwrap_err();
    assert_locked(&err, &project);
    assert_eq!(tree(&out(&project)), before);
}

#[tokio::test]
async fn a_lock_held_only_briefly_is_acquired() {
    let project = project().await;
    let held = hold(&project);
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        drop(held);
    });
    run(&project).await.unwrap();
    release.join().unwrap();
}

#[tokio::test]
async fn a_lock_held_longer_still_fails_and_changes_nothing() {
    let project = project().await;
    let before = tree(&out(&project));
    let _held = hold(&project);
    let started = Instant::now();
    let err = run(&project).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_locked(&err, &project);
    assert_eq!(tree(&out(&project)), before);
}

#[tokio::test]
async fn compact_fails_and_changes_nothing() {
    let project = project().await;
    let before = tree(&out(&project));
    let _held = hold(&project);
    let (cfg, dag) = load_project(project.path()).unwrap();
    let err = compact::compact(project.path(), &cfg, &dag, None, &Events::default())
        .await
        .unwrap_err();
    assert_locked(&err, &project);
    assert_eq!(tree(&out(&project)), before);
}

#[tokio::test]
async fn rollback_fails_and_changes_nothing() {
    let project = project().await;
    assert!(out(&project).join(".snapshots/m").exists());
    let before = tree(&out(&project));
    let _held = hold(&project);
    let (cfg, dag) = load_project(project.path()).unwrap();
    let err = snapshot::rollback(project.path(), &cfg, &dag, "m", &Events::default())
        .await
        .unwrap_err();
    assert_locked(&err, &project);
    assert_eq!(tree(&out(&project)), before);
}

#[tokio::test]
async fn query_ignores_the_lock() {
    let project = project().await;
    let _held = hold(&project);
    let (cfg, dag) = load_project(project.path()).unwrap();
    runner::query(project.path(), &cfg, &dag, "SELECT * FROM m")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

#[tokio::test]
async fn lock_is_released_after_success_and_failure() {
    let project = project().await;
    assert!(is_free(&project));
    project.write("models/m.sql", "SELECT nope FROM events");
    assert!(run(&project).await.is_err());
    assert!(is_free(&project));
}

#[tokio::test]
async fn leftover_lock_file_does_not_block() {
    let project = project().await;
    assert!(out(&project).join(LOCK_FILE).exists());
    run(&project).await.unwrap();
    let (cfg, dag) = load_project(project.path()).unwrap();
    compact::compact(project.path(), &cfg, &dag, None, &Events::default())
        .await
        .unwrap();
    snapshot::rollback(project.path(), &cfg, &dag, "m", &Events::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn watch_step_keeps_its_snapshot_while_locked() {
    let project = project().await;
    let before = Snapshot::new();
    let held = hold(&project);
    let (after, ran) =
        watch::step_with(project.path(), &before, 1, false, &[], &Events::default()).await;
    assert_eq!(after, before);
    assert_locked(&ran.unwrap().unwrap_err(), &project);
    drop(held);
    let (after, ran) =
        watch::step_with(project.path(), &before, 1, false, &[], &Events::default()).await;
    assert_ne!(after, before);
    ran.unwrap().unwrap();
}

#[tokio::test]
async fn idle_watch_step_takes_no_lock() {
    let project = project().await;
    let (now, ran) = watch::step_with(
        project.path(),
        &Snapshot::new(),
        1,
        false,
        &[],
        &Events::default(),
    )
    .await;
    ran.unwrap().unwrap();
    let (_, ran) = watch::step_with(project.path(), &now, 1, false, &[], &Events::default()).await;
    assert!(ran.is_none());
    assert!(is_free(&project));
}

#[tokio::test]
async fn remote_root_is_not_locked() {
    let project = TempProject::new();
    let root = Location::parse(project.path(), "s3://bucket/out").unwrap();
    assert!(lock::acquire(&root, &Events::default())
        .await
        .unwrap()
        .is_none());
    assert!(!project.path().join(LOCK_FILE).exists());
    assert!(!project.path().join("s3:").exists());
}

#[test]
fn classifies_filesystems_without_lock_support() {
    let enolck = if cfg!(target_os = "linux") { 37 } else { 77 };
    assert!(lock::lacks_lock_support(&io::Error::from(
        io::ErrorKind::Unsupported
    )));
    assert!(lock::lacks_lock_support(&io::Error::from_raw_os_error(
        enolck
    )));
    assert!(!lock::lacks_lock_support(&io::Error::from(
        io::ErrorKind::PermissionDenied
    )));
    assert!(!lock::lacks_lock_support(&io::Error::other("boom")));
}
