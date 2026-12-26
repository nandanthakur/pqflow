//! Partition values that differ only by case, on a file system that ignores case (the
//! default on macOS and Windows).
//!
//! A value is only in its directory's name, and there `v=a` and `v=A` are one directory.
//! DataFusion gives the files of all partitions of a write the same name, so the rows of
//! one value would replace the other's, and an append would read back with the older
//! value. Such a write fails here, while its files are only staged. Case-sensitive disks
//! and remote storage keep both values.
//!
//! Only ASCII case counts: other letters are escaped in the names (`%C3%89`).

use crate::outputs::output::Output;
use crate::project::dag::Model;
use crate::storage::location::Location;
use anyhow::{bail, Context, Result};
use datafusion::datasource::file_format::parquet::ParquetSink;
use datafusion::datasource::sink::DataSinkExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use std::collections::hash_map::{Entry, HashMap};
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

/// Check the partitions that `write`, an executed write of `model`, staged. They come from
/// the plan: on disk, the files of one value may already be gone.
pub(crate) fn check_staged(
    model: &Model,
    staging: &Location,
    write: &Arc<dyn ExecutionPlan>,
) -> Result<()> {
    let (Some(place), false) = (staging.local_path(), model.partition_by.is_empty()) else {
        return Ok(());
    };
    let written = write
        .downcast_ref::<DataSinkExec>()
        .and_then(|exec| exec.sink().downcast_ref::<ParquetSink>())
        .context("the plan of a partitioned write has no Parquet sink")?
        .written();
    let depth = model.partition_by.len();
    let mut dirs: Vec<String> = written
        .keys()
        .map(|file| {
            let parts: Vec<&str> = file.as_ref().split('/').collect();
            let end = parts.len() - 1;
            parts[end.saturating_sub(depth)..end].join("/")
        })
        .collect();
    dirs.sort_unstable();
    check(model, place, dirs)
}

/// Check the partitions in `staging` against those of `output`, which they are added to.
pub(crate) async fn check_appended(
    ctx: &SessionContext,
    output: &Output<'_>,
    staging: &Location,
) -> Result<()> {
    let model = output.model;
    let (Some(place), Some(staged)) = (output.location.local_path(), staging.local_path()) else {
        return Ok(());
    };
    if model.partition_by.is_empty() {
        return Ok(());
    }
    let mut dirs = partition_dirs(place, &output.location.files(ctx).await?);
    dirs.extend(partition_dirs(staged, &staging.files(ctx).await?));
    check(model, place, dirs)
}

/// The directories of `files` relative to `root`, each once and sorted.
fn partition_dirs(root: &Path, files: &[Location]) -> Vec<String> {
    let dirs: HashSet<&Path> = files
        .iter()
        .filter_map(|file| file.local_path()?.strip_prefix(root).ok()?.parent())
        .collect();
    let mut dirs: Vec<String> = dirs
        .into_iter()
        .map(|dir| {
            let names = dir.iter().map(|name| name.to_string_lossy());
            names.collect::<Vec<_>>().join("/")
        })
        .collect();
    dirs.sort_unstable();
    dirs
}

/// Fail if two of `dirs` (`c=a/d=x`) are one directory in `place`.
fn check(model: &Model, place: &Path, dirs: Vec<String>) -> Result<()> {
    let Some((a, b)) = differ_by_case(&dirs) else {
        return Ok(());
    };
    // One pair tells whether this file system ignores case.
    if !is_one_directory(place, a, b)? {
        return Ok(());
    }
    let last = |dir: &str| dir.rsplit('/').next().unwrap_or_default().to_string();
    let (a, b) = (last(a), last(b));
    let (column, a) = a.split_once('=').unwrap_or_default();
    let (_, b) = b.split_once('=').unwrap_or_default();
    bail!(
        "model '{}' has the values '{a}' and '{b}' in its partition column '{column}'; they \
         differ only by case, and the disk of output_dir ignores case, so both would be one \
         directory. Give them one case in the model's SQL, as with lower(), or use an \
         output_dir that is case-sensitive",
        model.name
    );
}

/// The first two directories, or parents of them, that differ from each other only by case.
fn differ_by_case(dirs: &[String]) -> Option<(&str, &str)> {
    let mut seen: HashMap<String, &str> = HashMap::new();
    for dir in dirs {
        let parents = dir.match_indices('/').map(|(end, _)| end);
        for end in parents.chain([dir.len()]) {
            let dir = &dir[..end];
            match seen.entry(dir.to_ascii_lowercase()) {
                Entry::Vacant(entry) => {
                    entry.insert(dir);
                }
                Entry::Occupied(entry) if *entry.get() != dir => {
                    return Some((*entry.get(), dir));
                }
                Entry::Occupied(_) => {}
            }
        }
    }
    None
}

/// Whether `a` and `b`, siblings in `place` that differ only by case, are both there under
/// the name of one.
fn is_one_directory(place: &Path, a: &str, b: &str) -> Result<bool> {
    let (a, b) = (place.join(a), place.join(b));
    if !(a.exists() && b.exists()) {
        return Ok(false);
    }
    let parent = a.parent().unwrap_or(place);
    let mut listed = 0;
    for entry in
        std::fs::read_dir(parent).with_context(|| format!("listing {}", parent.display()))?
    {
        let name = entry?.file_name();
        listed += usize::from(a.file_name() == Some(&name) || b.file_name() == Some(&name));
    }
    Ok(listed < 2)
}

#[cfg(test)]
mod tests {
    use super::differ_by_case;

    fn found(dirs: &[&str]) -> Option<(String, String)> {
        let dirs: Vec<String> = dirs.iter().map(|dir| dir.to_string()).collect();
        differ_by_case(&dirs).map(|(a, b)| (a.to_string(), b.to_string()))
    }

    fn pair(a: &str, b: &str) -> Option<(String, String)> {
        Some((a.to_string(), b.to_string()))
    }

    #[test]
    fn finds_directories_that_differ_only_by_case() {
        assert_eq!(found(&["v=A", "v=b", "v=a"]), pair("v=A", "v=a"));
        // The parents are one directory, whatever is in them.
        assert_eq!(found(&["c=A/d=y", "c=a/d=x"]), pair("c=A", "c=a"));
        assert_eq!(found(&["c=a/d=X", "c=a/d=x"]), pair("c=a/d=X", "c=a/d=x"));
    }

    #[test]
    fn other_directories_are_apart() {
        assert_eq!(found(&[]), None);
        assert_eq!(found(&["v=a", "v=a", "v=b"]), None);
        // Equal but for case only under different parents.
        assert_eq!(found(&["c=a/d=x", "c=b/d=X"]), None);
        // `É` and `é`, as their directories are named.
        assert_eq!(found(&["v=%C3%89", "v=%C3%A9"]), None);
    }
}
