//! Which files of a folder a source reads: those at the top, and those of its subfolders at
//! any depth, except in one whose name starts with `.` or `_`. Other tools keep there what
//! isn't data, such as `.ipynb_checkpoints`, `_delta_log` or `_temporary`, often as a copy
//! with the same extension. A name with a `=` is a partition, whatever it starts with.
//! Which of these files are the source's, by their names, is up to `FileSource::reads`.
//!
//! DataFusion leaves out subfolders, but lets those with a `=` through. Its setting for that
//! has no exceptions and also counts for pqflow's own outputs, so it stays as it is, and a
//! table gets the address of each folder that has files (`addresses`).

use crate::storage::location::{below, list_meta};
use crate::storage::table_formats::table_with;
use crate::util::wildcard;
use datafusion::common::plan_err;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use object_store::ObjectMeta;
use std::collections::BTreeSet;

/// The files under `folder` that a source reads, in path order: of those that may be read, the
/// ones for which `is_read` holds, given the path from `folder` down. Fails when they are of a
/// Delta or Iceberg table, unless `all_files`.
pub(crate) async fn list(
    ctx: &SessionContext,
    folder: &ListingTableUrl,
    all_files: bool,
    is_read: impl Fn(&str) -> bool,
) -> Result<Vec<ObjectMeta>> {
    let store = ctx.runtime_env().object_store(folder)?;
    let mut files = list_meta(&store, folder.prefix())
        .await
        .map_err(|e| DataFusionError::External(e.into()))?;
    let is_read = |below: &str| may_be_read(below) && is_read(below);
    let path = |file: &ObjectMeta| below(&file.location, folder.prefix());
    if !all_files {
        let listed: Vec<String> = files.iter().map(path).collect();
        if let Some((table, problem)) = table_with(&listed, is_read) {
            // For a person to read, so without the `file://` and as the names are.
            let store = folder.object_store();
            let store = store.as_str().trim_start_matches("file://");
            let path = format!("{store}{}/{table}", folder.prefix());
            return plan_err!("{} {problem}", path.trim_end_matches('/'));
        }
    }
    files.retain(|file| is_read(&path(file)));
    files.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
    Ok(files)
}

/// Which files of a folder count, by their names.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Wanted<'a> {
    /// How they end.
    pub(crate) suffix: &'a str,
    /// What they are called instead, however they end: a pattern of `util::wildcard`.
    pub(crate) pattern: Option<&'a str>,
    /// As in `list`.
    pub(crate) all_files: bool,
}

impl Wanted<'_> {
    fn has(&self, file: &str) -> bool {
        match self.pattern {
            Some(pattern) => wildcard::fits(pattern, file),
            None => file.ends_with(self.suffix),
        }
    }
}

/// Those of `list` that are `wanted` and aren't empty: an empty file has no columns.
pub(crate) async fn read_files(
    ctx: &SessionContext,
    folder: &ListingTableUrl,
    wanted: &Wanted<'_>,
) -> Result<Vec<ObjectMeta>> {
    let mut files = list(ctx, folder, wanted.all_files, |file| wanted.has(file)).await?;
    files.retain(|file| file.size > 0);
    Ok(files)
}

/// Not `folder` itself, for which S3's console makes an empty object.
fn may_be_read(below: &str) -> bool {
    !below.is_empty() && subfolders_are_read(below)
}

/// Whether no subfolder leaves out the file at `below`, its path from the source down.
pub(crate) fn subfolders_are_read(below: &str) -> bool {
    let (subfolders, _) = below.rsplit_once('/').unwrap_or(("", below));
    subfolders
        .split('/')
        .all(|name| name.contains('=') || !name.starts_with(['.', '_']))
}

/// The addresses that together read each of `files` once, each being a folder of which
/// DataFusion reads the files at the top. `folder` itself is one only if it has some. DataFusion
/// knows files by how they end only, so those of a pattern have an address each.
pub(crate) fn addresses(
    folder: &ListingTableUrl,
    files: &[ObjectMeta],
    wanted: &Wanted<'_>,
) -> Result<Vec<ListingTableUrl>> {
    if wanted.pattern.is_some() {
        let urls = files
            .iter()
            .map(|file| url_of(folder, file.location.as_ref()));
        return urls.map(ListingTableUrl::parse).collect();
    }
    let top = folder.prefix().as_ref();
    let paths: BTreeSet<&str> = files
        .iter()
        .map(|file| read_from(file.location.as_ref(), top))
        .collect();
    paths
        .into_iter()
        .map(|path| match path == top {
            true => Ok(folder.clone()),
            false => ListingTableUrl::parse(format!("{}/", url_of(folder, path))),
        })
        .collect()
}

/// The folder whose listing has `file`: its own, or the one above its partitions.
fn read_from<'a>(file: &'a str, top: &str) -> &'a str {
    let split = |path: &'a str| path.rsplit_once('/').unwrap_or(("", path));
    let (mut folder, _) = split(file);
    while folder.len() > top.len() {
        let (above, name) = split(folder);
        if !name.contains('=') {
            break;
        }
        folder = above;
    }
    folder
}

/// The address of `path`, an object in the store of `folder`.
pub(crate) fn url_of(folder: &ListingTableUrl, path: &str) -> String {
    let store = folder.object_store();
    format!(
        "{}/{}",
        store.as_str().trim_end_matches('/'),
        encode_path(path)
    )
}

/// `path` as the path of a URL: each segment percent-encoded, so a `#`, `?`,
/// space or `%` in a file name stays part of the name.
fn encode_path(path: &str) -> String {
    path.split('/')
        .map(|segment| {
            segment
                .bytes()
                .map(|b| match b {
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                        (b as char).to_string()
                    }
                    _ => format!("%{b:02X}"),
                })
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_read_from_the_folder_above_its_partitions() {
        for (file, top, from) in [
            ("in/a.csv", "in", "in"),
            ("in/d=1/a.csv", "in", "in"),
            ("in/x/d=1/e=2/a.csv", "in", "in/x"),
            ("in/d=1/x/a.csv", "in", "in/d=1/x"),
            ("in/d=1/a.csv", "in/d=1", "in/d=1"),
            ("a.csv", "", ""),
            ("d=1/a.csv", "", ""),
            ("x/a.csv", "", "x"),
        ] {
            assert_eq!(read_from(file, top), from, "{file} in '{top}'");
        }
    }

    #[test]
    fn only_names_below_the_folder_leave_a_file_out() {
        for (file, folder, expected) in [
            ("_in/a.csv", "_in", true),
            ("in/_a.csv", "in", true),
            ("in/x/a.csv", "in", true),
            ("in/_x/a.csv", "in", false),
            ("in/x/.y/z/a.csv", "in", false),
            ("in/_d=1/a.csv", "in", true),
            (".x/a.csv", "", false),
            ("in", "in", false),
        ] {
            let read = may_be_read(&below(&file.into(), &folder.into()));
            assert_eq!(read, expected, "{file} in '{folder}'");
        }
    }
}
