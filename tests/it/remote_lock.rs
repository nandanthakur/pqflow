//! The lock of a remote `output_dir`, for projects with `remote_lock`, against stores in this
//! process. How it is taken over and lost is tested in `src/storage/remote_lock.rs`.

use crate::common::TempProject;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::event::Events;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::lock::{LockHeld, LOCK_FILE};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::watch::{self, Snapshot};
use pqflow::internals::{compact, gen, load_project, Loading, Work};
use std::sync::Arc;
use std::time::Duration;

const HELD: &str = "held 00000000deadbeef 1\n";

struct Remote {
    project: TempProject,
    store: Arc<dyn ObjectStore>,
}

/// A project whose output is in the bucket `name`, which no other test uses.
async fn remote_with(name: &str, setting: &str, store: Arc<dyn ObjectStore>) -> Remote {
    use_store(Scheme::S3, name, store.clone());
    let project = TempProject::new();
    gen::generate(project.path(), 10, 8).await.unwrap();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"s3://{name}/out\"\n{setting}\n\
             [sources]\ncustomers = \"data/customers.parquet\"\n"
        ),
    );
    project.write("models/m.sql", "SELECT * FROM customers");
    Remote { project, store }
}

async fn remote(name: &str, setting: &str) -> Remote {
    remote_with(name, setting, Arc::new(InMemory::new())).await
}

impl Remote {
    async fn run(&self) -> anyhow::Result<usize> {
        let loaded = load_project(self.project.path())?;
        let built = runner::run_with(&Work::on(&loaded), &RunOptions::default()).await?;
        Ok(built.len())
    }

    async fn compact(&self) -> anyhow::Result<()> {
        let loaded = load_project(self.project.path())?;
        compact::compact(&loaded, None, &Events::default()).await?;
        Ok(())
    }

    /// The text of the lock object, or nothing when there is none.
    async fn lock(&self) -> Option<String> {
        let key = ObjectPath::from(format!("out/{LOCK_FILE}"));
        let got = self.store.get(&key).await.ok()?;
        Some(String::from_utf8(got.bytes().await.unwrap().to_vec()).unwrap())
    }

    async fn hold(&self) {
        let key = ObjectPath::from(format!("out/{LOCK_FILE}"));
        self.store.put(&key, HELD.into()).await.unwrap();
    }

    async fn is_free(&self) -> bool {
        self.lock().await.unwrap().starts_with("free ")
    }

    async fn has_output(&self) -> bool {
        let key = ObjectPath::from("out/m.parquet");
        self.store.head(&key).await.is_ok()
    }
}

fn assert_locked(error: &anyhow::Error, name: &str) {
    let text = format!("{error:#}");
    let expected = format!("output_dir s3://{name}/out is locked");
    assert!(text.contains(&expected), "{text}");
    assert!(text.contains("try again in two minutes"), "{text}");
    assert!(error.downcast_ref::<LockHeld>().is_some());
}

#[tokio::test]
async fn a_run_and_a_compaction_free_the_lock_after_them() {
    let remote = remote("remote-lock-free", "remote_lock = true").await;
    assert_eq!(remote.run().await.unwrap(), 1);
    assert!(remote.is_free().await);
    assert_eq!(remote.run().await.unwrap(), 1, "the next run gets the lock");
    remote.compact().await.unwrap();
    assert!(remote.is_free().await);
}

#[tokio::test]
async fn a_failed_run_frees_the_lock() {
    let remote = remote("remote-lock-failed", "remote_lock = true").await;
    remote
        .project
        .write("models/m.sql", "SELECT nope FROM customers");
    assert!(remote.run().await.is_err());
    assert!(remote.is_free().await);
}

#[tokio::test]
async fn a_held_lock_stops_a_command_before_it_changes_anything() {
    let name = "remote-lock-held";
    let remote = remote(name, "remote_lock = true").await;
    remote.hold().await;
    assert_locked(&remote.run().await.unwrap_err(), name);
    assert_locked(&remote.compact().await.unwrap_err(), name);
    assert!(!remote.has_output().await);
    assert_eq!(remote.lock().await.unwrap(), HELD);
}

#[tokio::test]
async fn a_run_can_wait_for_the_lock() {
    let name = "remote-lock-wait";
    let remote = remote(name, "remote_lock = true").await;
    remote.hold().await;
    let run = async |seconds| {
        let loaded = load_project(remote.project.path()).unwrap();
        let options = RunOptions {
            wait: Some(Duration::from_secs(seconds)),
            ..RunOptions::default()
        };
        runner::run_with(&Work::on(&loaded), &options).await
    };
    let error = run(1).await.unwrap_err();
    assert!(
        format!("{error:#}").starts_with("waited 1.00s"),
        "{error:#}"
    );
    assert_locked(&error, name);
    let free = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let key = ObjectPath::from(format!("out/{LOCK_FILE}"));
        remote.store.put(&key, "free x 1\n".into()).await.unwrap();
    };
    let (built, ()) = tokio::join!(run(60), free);
    assert_eq!(built.unwrap().len(), 1);
    assert!(remote.is_free().await);
}

#[tokio::test]
async fn a_watch_tries_again_while_the_lock_is_held() {
    let name = "remote-lock-watch";
    let remote = remote(name, "remote_lock = true").await;
    remote.hold().await;
    let before = Snapshot::new();
    let loading = Loading::of(remote.project.path());
    let (after, ran) = watch::step_with(&loading, &before, 1, false).await;
    assert_eq!(after, before);
    assert_locked(&ran.unwrap().unwrap_err(), name);
}

#[tokio::test]
async fn a_project_without_the_setting_neither_takes_nor_heeds_the_lock() {
    for (name, setting) in [
        ("remote-lock-unset", ""),
        ("remote-lock-false", "remote_lock = false"),
    ] {
        let remote = remote(name, setting).await;
        remote.run().await.unwrap();
        assert_eq!(remote.lock().await, None);
        remote.hold().await;
        remote.run().await.unwrap();
        assert_eq!(remote.lock().await.unwrap(), HELD);
    }
}

#[tokio::test]
async fn a_store_that_cannot_lock_is_an_error_and_builds_nothing() {
    let dir = TempProject::new();
    let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let remote = remote_with("remote-lock-plain", "remote_lock = true", store).await;
    let error = format!("{:#}", remote.run().await.unwrap_err());
    assert!(
        error.contains("remote_lock needs a store with conditional writes"),
        "{error}"
    );
    assert!(!remote.has_output().await);
}

#[tokio::test]
async fn a_local_folder_keeps_its_own_lock() {
    let project = TempProject::new();
    gen::generate(project.path(), 10, 8).await.unwrap();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\nremote_lock = true\n\
         [sources]\ncustomers = \"data/customers.parquet\"\n",
    );
    project.write("models/m.sql", "SELECT * FROM customers");
    let loaded = load_project(project.path()).unwrap();
    runner::run_with(&Work::on(&loaded), &RunOptions::default())
        .await
        .unwrap();
    let text = std::fs::read_to_string(project.path().join("out").join(LOCK_FILE)).unwrap();
    assert_eq!(text, "");
}
