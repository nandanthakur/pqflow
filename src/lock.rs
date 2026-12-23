//! M35: one exclusive OS lock per local `output_dir`, so two pqflow commands
//! that write there never overlap. Remote outputs are not locked.

use crate::location::Location;
use anyhow::{Context, Result};
use std::fmt;
use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

/// The lock file in `output_dir`. It is never deleted, truncated or read; the
/// OS lock on it is what counts, and a killed command releases it.
pub const LOCK_FILE: &str = ".pqflow.lock";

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
        )
    }
}

impl std::error::Error for LockHeld {}

/// Whether the filesystem cannot take a lock, as opposed to a real failure.
pub fn lacks_lock_support(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::Unsupported || e.raw_os_error() == Some(ENOLCK)
}

/// Take the lock on a local `root` without waiting. `None` for a remote root,
/// and for a filesystem without lock support (warned about once per process).
pub fn acquire(root: &Location) -> Result<Option<OutputLock>> {
    static WARNED: AtomicBool = AtomicBool::new(false);
    let Some(dir) = root.local_path() else {
        return Ok(None);
    };
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let path = dir.join(LOCK_FILE);
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(OutputLock { _file: file })),
        Err(TryLockError::WouldBlock) => Err(LockHeld {
            output_dir: dir.display().to_string(),
        }
        .into()),
        Err(TryLockError::Error(e)) if lacks_lock_support(&e) => {
            if !WARNED.swap(true, Ordering::Relaxed) {
                eprintln!(
                    "warning: {} does not support file locks; running without a run lock",
                    dir.display()
                );
            }
            Ok(None)
        }
        Err(TryLockError::Error(e)) => {
            Err(e).with_context(|| format!("locking {}", path.display()))
        }
    }
}
