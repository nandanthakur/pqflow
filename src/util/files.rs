//! Local files: their times and sizes, and the `.sql` files of a project folder.

use anyhow::{bail, Context, Result};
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

/// The `.sql` files directly in `folder` of `project`, by path. One in a subfolder is an
/// error: skipping it would leave out a model or a test without a word.
pub(crate) fn sql_files(project: &Path, folder: &str) -> Result<Vec<PathBuf>> {
    let dir = project.join(folder);
    let files = sql_files_below(&dir)?;
    if let Some(nested) = files.iter().find(|f| f.parent() != Some(dir.as_path())) {
        let shown = nested.strip_prefix(project).unwrap_or(nested);
        bail!(
            "{} is not read: move it into {folder}/ (pqflow doesn't read subfolders)",
            shown.display()
        );
    }
    Ok(files)
}

/// The `.sql` files at any depth under `dir`, by path. Symlinked folders are not
/// entered, as one can lead back to a folder above it.
pub(crate) fn sql_files_below(dir: &Path) -> Result<Vec<PathBuf>> {
    let reading = || format!("reading {}", dir.display());
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).with_context(reading)? {
        let entry = entry.with_context(reading)?;
        let path = entry.path();
        if entry.file_type().with_context(reading)?.is_dir() {
            files.extend(sql_files_below(&path)?);
        } else if path.extension().is_some_and(|e| e == "sql") {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}
