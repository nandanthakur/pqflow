//! Publishing to a file: on the local disk or in a bucket, in the formats of a file source but
//! Excel.
//!
//! The rows go to a staging file next to the published one, which then takes its place in one
//! step: `file_copy` says why. A bucket has no rename, so there the store copies the staged
//! object. Nothing in a file says that pqflow wrote it, so `engine::publish` refuses a path that
//! the project needs, and any other file at the path is replaced.

mod per_value;

use crate::connectors::encoded_file::{self, Encoding};
use crate::project::connector::{BoxFuture, Destination, DestinationType, Rows, Settings, Written};
use crate::storage::location::{register_object_stores, Location};
use anyhow::{bail, Context, Error, Result};
use datafusion::prelude::SessionContext;
use per_value::Pattern;
use std::path::Path;
use std::sync::Arc;

pub(crate) struct File;

struct PublishedFile {
    /// As written.
    path: String,
    /// The part of `path` before the name of the file.
    folder: String,
    /// When the name has a column in it.
    per_value: Option<Pattern>,
    encoding: Encoding,
}

impl DestinationType for File {
    fn name(&self) -> &str {
        "file"
    }

    fn variables(&self) -> &[&str] {
        &["path"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>> {
        settings.only(&[&["path"], &encoded_file::KEYS[..]].concat())?;
        let path = settings.text("path")?;
        let (folder, name) = check_path(path)?;
        Ok(Arc::new(PublishedFile {
            path: path.to_string(),
            folder: folder.to_string(),
            per_value: Pattern::read(path, name)?,
            encoding: Encoding::read(settings, path)?,
        }))
    }
}

/// Whether `path` can be one file that pqflow writes. DataFusion takes the refused characters for
/// a pattern, or for a part of a URL. Returns the folder and the name.
fn check_path(path: &str) -> Result<(&str, &str)> {
    if path.ends_with('/') {
        bail!("path \"{path}\" is a folder; name one file");
    }
    if path.contains(['*', '?', '[', ']', '#', '%']) {
        bail!("path \"{path}\" must not have any of * ? [ ] # %");
    }
    let location = Location::parse(Path::new(""), path)?;
    if location.is_web() {
        bail!("path is a web address; use type = \"http\", with a url");
    }
    folder_and_name(path).with_context(|| format!("path \"{path}\" names no file"))
}

/// The folder of a file, empty when `path` has none, and the file's name. `None` for a bucket.
fn folder_and_name(path: &str) -> Option<(&str, &str)> {
    let start = path.find("://").map_or(0, |at| at + 3);
    match path.rfind('/').filter(|at| *at >= start) {
        Some(at) => Some((&path[..at + 1], &path[at + 1..])),
        None if start > 0 => None,
        None => Some(("", path)),
    }
    .filter(|(_, name)| ![".", ".."].contains(name))
}

impl Destination for PublishedFile {
    fn table(&self) -> &str {
        &self.path
    }

    /// The format is in it, so a changed one publishes the file again.
    fn target(&self) -> String {
        format!("file {:?} {}", self.path, self.encoding.target())
    }

    fn file(&self) -> Option<&str> {
        // With a file for each value, no other can be in the folder: a value could have its name.
        Some(match self.per_value {
            Some(_) => &self.folder,
            None => &self.path,
        })
    }

    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        Box::pin(async move {
            let (df, ctx) = self.encoding.prepare(rows.all)?;
            let to = Location::parse(rows.project, &self.path)?;
            register_object_stores(&ctx, [&to])?;
            if let Some(pattern) = &self.per_value {
                let folder = Location::parse(rows.project, &self.folder)?;
                let staged = folder.join(&pattern.hidden("staging"));
                let written = pattern.write(df, &ctx, &self.encoding, &folder, &staged);
                return match written.await {
                    Ok(rows) => Ok(Written {
                        rows,
                        replaced: true,
                    }),
                    Err(e) => Err(discard(&staged, &ctx, e).await),
                };
            }
            if let Some(path) = to.local_path() {
                // Moving a file onto a folder would replace the folder.
                if path.is_dir() {
                    bail!("there is a folder at the path; nothing was changed");
                }
                if let Some(folder) = path.parent() {
                    std::fs::create_dir_all(folder)
                        .with_context(|| format!("creating {}", folder.display()))?;
                }
            }
            let (folder, name) = folder_and_name(&self.path).context("the path names no file")?;
            let staged = format!("{folder}.{name}.staging");
            let staged = Location::parse(rows.project, &staged)?;
            let put = async {
                let written = self.encoding.write(df, &staged.url()).await?;
                staged.rename_to(&ctx, &to).await?;
                Ok(written)
            };
            match put.await {
                Ok(rows) => Ok(Written {
                    rows,
                    replaced: true,
                }),
                Err(e) => Err(discard(&staged, &ctx, e).await),
            }
        })
    }
}

/// The error `e`, once the staged file is gone. When it can't be removed, the error says so.
async fn discard(staged: &Location, ctx: &SessionContext, e: Error) -> Error {
    match staged.remove(ctx).await {
        Ok(()) => e,
        Err(left) => e.context(format!("{staged} is left behind ({left:#})")),
    }
}
