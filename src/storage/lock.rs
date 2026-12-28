//! M35: one exclusive OS lock per local `output_dir`, so two pqflow commands
//! that write there never overlap. `remote_lock` is the lock of a remote one.
//!
//! Taken by `run` (once it knows that no output overlaps a source), `compact` and
//! `rollback`; commands that only read never take it. A held lock is an error, not a
//! wait. `run --watch` locks for each rebuild and recognises `LockHeld`, so changes
//! it could not build yet are tried again at the next poll.

use crate::events::event::Events;
use crate::storage::location::Location;
use crate::util::errors::{ErrorKind, ResultExt};
use anyhow::{Context, Result};
use std::fmt;
use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// The lock file in `output_dir`. It is never deleted, truncated or read; the
/// OS lock on it is what counts, and a killed command releases it.
pub const LOCK_FILE: &str = ".pqflow.lock";

/// How long `acquire` keeps retrying a held lock, and the pause between tries.
/// A process being spawned briefly holds a copy of every open file descriptor
/// of its parent, including this lock's, until it execs; the retry rides that
/// out. It is a fixed bound, not a wait for another command to finish.
const RETRY_TOTAL: Duration = Duration::from_millis(250);
const RETRY_STEP: Duration = Duration::from_millis(10);

/// ENOLCK: Linux numbers it 37, macOS and the BSDs 77.
const ENOLCK: i32 = if cfg!(target_os = "linux") { 37 } else { 77 };

/// Holds the lock until dropped.
#[derive(Debug)]
pub struct OutputLock {
    _file: File,
}

/// Another command holds the lock on this output directory.
#[derive(Debug)]
pub struct LockHeld {
    pub output_dir: String,
}

impl fmt::Display for LockHeld {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "output_dir {dir} is locked: another pqflow command is using it ({dir}/{LOCK_FILE}); nothing was changed",
            dir = self.output_dir
        )?;
        if self.output_dir.contains("://") {
            write!(f, ". If that command was killed, try again in two minutes")?;
        }
        Ok(())
    }
}

impl std::error::Error for LockHeld {}

/// Whether the filesystem cannot take a lock, as opposed to a real failure.
pub fn lacks_lock_support(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::Unsupported || e.raw_os_error() == Some(ENOLCK)
}

/// Take the lock on a local `root`, retrying a held lock for `RETRY_TOTAL` at most. `None` for a remote root,
/// and for a filesystem without lock support (warned about once per process).
pub async fn acquire(root: &Location, events: &Events) -> Result<Option<OutputLock>> {
    static WARNED: AtomicBool = AtomicBool::new(false);
    let Some(dir) = root.local_path() else {
        return Ok(None);
    };
    std::fs::create_dir_all(dir)
        .with_context(|| format!("creating {}", dir.display()))
        .of_kind(ErrorKind::Storage)?;
    let path = dir.join(LOCK_FILE);
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))
        .of_kind(ErrorKind::Storage)?;
    let started = Instant::now();
    let result = loop {
        match file.try_lock() {
            Err(TryLockError::WouldBlock) if started.elapsed() < RETRY_TOTAL => {
                tokio::time::sleep(RETRY_STEP).await;
            }
            other => break other,
        }
    };
    match result {
        Ok(()) => Ok(Some(OutputLock { _file: file })),
        Err(TryLockError::WouldBlock) => Err(LockHeld {
            output_dir: dir.display().to_string(),
        }
        .into()),
        Err(TryLockError::Error(e)) if lacks_lock_support(&e) => {
            if !WARNED.swap(true, Ordering::Relaxed) {
                events.warn(format!(
                    "{} does not support file locks; running without a run lock",
                    dir.display()
                ));
            }
            Ok(None)
        }
        Err(TryLockError::Error(e)) => Err(e)
            .with_context(|| format!("locking {}", path.display()))
            .of_kind(ErrorKind::Storage),
    }
}
