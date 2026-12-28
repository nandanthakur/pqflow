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

/// The `.sql` files at any depth in `folder` of `project`, by path. One in a hidden folder,
/// where editors keep copies, is an error: skipping it would leave out a model or a test
/// without a word.
pub(crate) fn sql_files(project: &Path, folder: &str) -> Result<Vec<PathBuf>> {
    let files = sql_files_below(&project.join(folder))?;
    if let Some(hidden) = files.iter().find(|f| in_hidden_folder(project, f)) {
        bail!(
            "{} is not read, because its folder starts with a dot; move or delete it",
            shown_in(project, hidden)
        );
    }
    Ok(files)
}

/// Whether a folder between `project` and `file` starts with a dot.
pub(crate) fn in_hidden_folder(project: &Path, file: &Path) -> bool {
    let folder = file.parent().and_then(|f| f.strip_prefix(project).ok());
    folder.is_some_and(|f| f.iter().any(|name| name.to_string_lossy().starts_with('.')))
}

/// `file` relative to `project`, with `/` on every system.
pub(crate) fn shown_in(project: &Path, file: &Path) -> String {
    let parts = file.strip_prefix(project).unwrap_or(file).iter();
    let parts: Vec<_> = parts.map(|name| name.to_string_lossy()).collect();
    parts.join("/")
}

/// The links at any depth in `folder` of `project` to a folder with `.sql` files, by path.
/// `sql_files_below` doesn't enter them. Nothing without `folder`, or where it can't be read.
pub(crate) fn linked_sql_folders(project: &Path, folder: &str) -> Vec<PathBuf> {
    fn collect(dir: &Path, links: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => collect(&path, links),
                Ok(kind) if kind.is_symlink() && holds_sql(&path) => links.push(path),
                _ => {}
            }
        }
    }
    // Only its own files, as a link can lead to a folder of any size.
    fn holds_sql(dir: &Path) -> bool {
        let mut entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
        entries.any(|entry| entry.path().extension().is_some_and(|e| e == "sql"))
    }
    let mut links = Vec::new();
    collect(&project.join(folder), &mut links);
    links.sort();
    links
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
