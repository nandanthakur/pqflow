//! Times and sizes of local files.

use anyhow::{Context, Result};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

/// Modification time and size of each file, by path.
pub type Snapshot = BTreeMap<PathBuf, (SystemTime, u64)>;

/// Record a file, or every file under a directory. Missing paths are skipped:
/// a file that disappears shows up as a change.
pub(crate) fn record(path: &Path, snapshot: &mut Snapshot) {
    let Ok(meta) = std::fs::metadata(path) else {
        return;
    };
    if meta.is_dir() {
        for entry in std::fs::read_dir(path).into_iter().flatten().flatten() {
            record(&entry.path(), snapshot);
        }
    } else if let Ok(modified) = meta.modified() {
        snapshot.insert(path.to_path_buf(), (modified, meta.len()));
    }
}

/// Size of a file, or of every file under a directory.
pub fn disk_size(path: &Path) -> Result<u64> {
    let meta = std::fs::metadata(path).with_context(|| format!("reading {}", path.display()))?;
    if !meta.is_dir() {
        return Ok(meta.len());
    }
    std::fs::read_dir(path)
        .with_context(|| format!("reading {}", path.display()))?
        .map(|entry| disk_size(&entry?.path()))
        .sum()
}
