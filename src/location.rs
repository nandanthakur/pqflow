//! Where a source or output lives: a local path or an `s3://bucket/key`.
//! Remote operations go through the object store registered on the
//! SessionContext for that bucket.

use anyhow::{bail, Context, Result};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::prelude::SessionContext;
use object_store::path::{Path as ObjectPath, PathPart};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    Local(PathBuf),
    /// `key` has no leading or trailing `/`; it is empty for the bucket root.
    S3 {
        bucket: String,
        key: String,
    },
}

impl Location {
    /// `s3://bucket/key`, or a local path relative to `project`.
    pub fn parse(project: &Path, text: &str) -> Result<Self> {
        let Some((scheme, rest)) = text.split_once("://") else {
            return Ok(Self::Local(project.join(text)));
        };
        if scheme != "s3" {
            bail!("unsupported location '{text}': only local paths and s3:// are supported");
        }
        let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
        if bucket.is_empty() {
            bail!("location '{text}' has no bucket");
        }
        Ok(Self::S3 {
            bucket: bucket.to_string(),
            key: key.trim_matches('/').to_string(),
        })
    }

    pub fn join(&self, part: &str) -> Self {
        match self {
            Self::Local(path) => Self::Local(path.join(part)),
            Self::S3 { bucket, key } => Self::S3 {
                bucket: bucket.clone(),
                key: if key.is_empty() {
                    part.to_string()
                } else {
                    format!("{key}/{part}")
                },
            },
        }
    }

    /// The string DataFusion reads and writes: a path or an `s3://` URL.
    pub fn url(&self) -> String {
        match self {
            Self::Local(path) => path.display().to_string(),
            Self::S3 { bucket, key } => format!("s3://{bucket}/{key}"),
        }
    }

    pub fn bucket(&self) -> Option<&str> {
        match self {
            Self::Local(_) => None,
            Self::S3 { bucket, .. } => Some(bucket),
        }
    }

    pub fn local_path(&self) -> Option<&Path> {
        match self {
            Self::Local(path) => Some(path),
            Self::S3 { .. } => None,
        }
    }

    /// True when both are the same place or one contains the other. Local
    /// paths are compared after resolving `..` and symlinks; S3 keys by
    /// bucket and whole `/`-separated parts. A local path never overlaps S3.
    pub fn overlaps(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Local(a), Self::Local(b)) => {
                let (a, b) = (resolve_path(a), resolve_path(b));
                a.starts_with(&b) || b.starts_with(&a)
            }
            (
                Self::S3 {
                    bucket: b1,
                    key: k1,
                },
                Self::S3 {
                    bucket: b2,
                    key: k2,
                },
            ) => {
                b1 == b2
                    && (k1.is_empty()
                        || k2.is_empty()
                        || Path::new(k1).starts_with(k2)
                        || Path::new(k2).starts_with(k1))
            }
            _ => false,
        }
    }

    /// True if there is a file or object here, or anything under it as a directory.
    pub async fn exists(&self, ctx: &SessionContext) -> Result<bool> {
        Ok(match self {
            Self::Local(path) => path.exists(),
            Self::S3 { .. } => {
                let (store, key) = self.store(ctx)?;
                self.head_size(&store, &key).await?.is_some()
                    || !list_under(&store, &key).await?.is_empty()
            }
        })
    }

    /// Bytes stored here: one file/object, or everything under a directory/prefix.
    pub async fn size(&self, ctx: &SessionContext) -> Result<u64> {
        match self {
            Self::Local(path) => crate::report::disk_size(path),
            Self::S3 { .. } => {
                let (store, key) = self.store(ctx)?;
                if let Some(size) = self.head_size(&store, &key).await? {
                    return Ok(size);
                }
                Ok(list_under(&store, &key).await?.iter().map(|(_, s)| s).sum())
            }
        }
    }

    /// The newest modification time of the file/object here, or of any file
    /// under a directory/prefix; `None` when there are no files.
    pub async fn newest_modified(&self, ctx: &SessionContext) -> Result<Option<SystemTime>> {
        match self {
            Self::Local(path) if path.is_file() => Ok(Some(modified(path)?)),
            Self::Local(_) => {
                let mut newest = None;
                for file in self.files(ctx).await? {
                    if let Self::Local(path) = file {
                        newest = newest.max(Some(modified(&path)?));
                    }
                }
                Ok(newest)
            }
            Self::S3 { .. } => {
                let (store, key) = self.store(ctx)?;
                if let Some(meta) = self.head(&store, &key).await? {
                    return Ok(Some(meta.last_modified.into()));
                }
                Ok(list_meta(&store, &key)
                    .await?
                    .into_iter()
                    .map(|m| SystemTime::from(m.last_modified))
                    .max())
            }
        }
    }

    /// Every file/object under this directory/prefix, recursively; empty when
    /// there is none.
    pub async fn files(&self, ctx: &SessionContext) -> Result<Vec<Self>> {
        match self {
            Self::Local(path) => {
                let mut files = Vec::new();
                let mut todo = vec![path.clone()];
                while let Some(dir) = todo.pop() {
                    if !dir.is_dir() {
                        continue;
                    }
                    let entries = std::fs::read_dir(&dir)
                        .with_context(|| format!("reading {}", dir.display()))?;
                    for entry in entries {
                        let path = entry?.path();
                        if path.is_dir() {
                            todo.push(path);
                        } else {
                            files.push(Self::Local(path));
                        }
                    }
                }
                Ok(files)
            }
            Self::S3 { bucket, .. } => {
                let (store, key) = self.store(ctx)?;
                Ok(list_under(&store, &key)
                    .await?
                    .into_iter()
                    .map(|(object, _)| Self::S3 {
                        bucket: bucket.clone(),
                        key: object.to_string(),
                    })
                    .collect())
            }
        }
    }

    /// Delete the file/object here and everything under it as a directory/prefix.
    pub async fn remove(&self, ctx: &SessionContext) -> Result<()> {
        match self {
            Self::Local(path) if path.is_dir() => std::fs::remove_dir_all(path)
                .with_context(|| format!("removing {}", path.display())),
            Self::Local(path) if path.exists() => {
                std::fs::remove_file(path).with_context(|| format!("removing {}", path.display()))
            }
            Self::Local(_) => Ok(()),
            Self::S3 { .. } => {
                let (store, key) = self.store(ctx)?;
                if self.head_size(&store, &key).await?.is_some() {
                    store
                        .delete(&key)
                        .await
                        .with_context(|| format!("deleting {self}"))?;
                }
                for (object, _) in list_under(&store, &key).await? {
                    store.delete(&object).await.with_context(|| {
                        format!("deleting s3://{}/{object}", self.bucket_name())
                    })?;
                }
                Ok(())
            }
        }
    }

    /// Move the file/object or directory/prefix here to `dest`, replacing what
    /// is there. Locally it is a rename. On S3 it is copy-then-delete: the
    /// staged objects are copied under `dest`, old objects that were not
    /// replaced are deleted, then the source is deleted. Not atomic for a
    /// directory. Both must be in the same bucket.
    pub async fn rename_to(&self, ctx: &SessionContext, dest: &Location) -> Result<()> {
        match (self, dest) {
            (Self::Local(from), Self::Local(to)) => {
                if to.is_dir() {
                    std::fs::remove_dir_all(to)
                        .with_context(|| format!("removing {}", to.display()))?;
                }
                std::fs::rename(from, to)
                    .with_context(|| format!("moving {} to {}", from.display(), to.display()))
            }
            (Self::S3 { .. }, Self::S3 { .. }) => {
                let (store, from) = self.store(ctx)?;
                let (_, to) = dest.store(ctx)?;
                if self.head_size(&store, &from).await?.is_some() {
                    store
                        .copy(&from, &to)
                        .await
                        .with_context(|| format!("copying {self} to {dest}"))?;
                    return store
                        .delete(&from)
                        .await
                        .with_context(|| format!("deleting {self}"));
                }
                let old = list_under(&store, &to).await?;
                let staged = list_under(&store, &from).await?;
                let mut replaced = Vec::new();
                for (object, _) in &staged {
                    let target = rebase(object, &from, &to);
                    store
                        .copy(object, &target)
                        .await
                        .with_context(|| format!("copying {object} to {target}"))?;
                    replaced.push(target);
                }
                for (object, _) in old.iter().filter(|(o, _)| !replaced.contains(o)) {
                    store
                        .delete(object)
                        .await
                        .with_context(|| format!("deleting {object}"))?;
                }
                self.remove(ctx).await
            }
            _ => bail!("cannot move {self} to {dest}: not the same kind of location"),
        }
    }

    /// Move every file under this directory/prefix into the directory `dest`,
    /// keeping sub-directory paths, then remove this directory. Existing
    /// files in `dest` are kept. Does nothing if there is no directory here.
    pub async fn move_into(&self, ctx: &SessionContext, dest: &Location) -> Result<()> {
        match (self, dest) {
            (Self::Local(from), Self::Local(to)) => {
                if from.is_dir() {
                    move_files(from, to)?;
                    std::fs::remove_dir_all(from)
                        .with_context(|| format!("removing {}", from.display()))?;
                }
                Ok(())
            }
            (Self::S3 { .. }, Self::S3 { .. }) => {
                let (store, from) = self.store(ctx)?;
                let (_, to) = dest.store(ctx)?;
                for (object, _) in list_under(&store, &from).await? {
                    let target = rebase(&object, &from, &to);
                    store
                        .copy(&object, &target)
                        .await
                        .with_context(|| format!("copying {object} to {target}"))?;
                    store
                        .delete(&object)
                        .await
                        .with_context(|| format!("deleting {object}"))?;
                }
                Ok(())
            }
            _ => bail!("cannot move {self} into {dest}: not the same kind of location"),
        }
    }

    fn bucket_name(&self) -> &str {
        self.bucket().unwrap_or_default()
    }

    fn store(&self, ctx: &SessionContext) -> Result<(Arc<dyn ObjectStore>, ObjectPath)> {
        let Self::S3 { bucket, key } = self else {
            bail!("{self} is not an object store location");
        };
        let url = ObjectStoreUrl::parse(format!("s3://{bucket}"))?;
        let store = ctx
            .runtime_env()
            .object_store(&url)
            .with_context(|| format!("no object store registered for s3://{bucket}"))?;
        Ok((store, ObjectPath::from(key.as_str())))
    }

    async fn head_size(
        &self,
        store: &Arc<dyn ObjectStore>,
        key: &ObjectPath,
    ) -> Result<Option<u64>> {
        Ok(self.head(store, key).await?.map(|meta| meta.size))
    }

    async fn head(
        &self,
        store: &Arc<dyn ObjectStore>,
        key: &ObjectPath,
    ) -> Result<Option<ObjectMeta>> {
        if key.as_ref().is_empty() {
            return Ok(None);
        }
        match store.head(key).await {
            Ok(meta) => Ok(Some(meta)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e).with_context(|| format!("reading {self}")),
        }
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.url())
    }
}

/// An absolute path with `..` and symlinks resolved in its longest existing
/// part; the components after that are normalised lexically, so a path that
/// does not exist yet can still be compared.
fn resolve_path(path: &Path) -> PathBuf {
    let components: Vec<_> = path.components().collect();
    let (mut resolved, rest) = (0..=components.len())
        .rev()
        .find_map(|n| {
            let prefix: PathBuf = if n == 0 {
                PathBuf::from(".")
            } else {
                components[..n].iter().collect()
            };
            Some((std::fs::canonicalize(prefix).ok()?, &components[n..]))
        })
        .unwrap_or_else(|| (path.to_path_buf(), &[]));
    for component in rest {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                resolved.pop();
            }
            other => resolved.push(other),
        }
    }
    resolved
}

/// Every object strictly under `prefix/`, with its size. Walks one level at a
/// time with delimiter listings, so `foo` never matches `foobar/...`.
async fn list_under(
    store: &Arc<dyn ObjectStore>,
    prefix: &ObjectPath,
) -> Result<Vec<(ObjectPath, u64)>> {
    Ok(list_meta(store, prefix)
        .await?
        .into_iter()
        .map(|m| (m.location, m.size))
        .collect())
}

/// Like `list_under`, with each object's full metadata.
async fn list_meta(store: &Arc<dyn ObjectStore>, prefix: &ObjectPath) -> Result<Vec<ObjectMeta>> {
    let mut objects = Vec::new();
    let mut todo = vec![prefix.clone()];
    while let Some(dir) = todo.pop() {
        let listing = store
            .list_with_delimiter(Some(&dir))
            .await
            .with_context(|| format!("listing {dir}"))?;
        objects.extend(listing.objects);
        todo.extend(listing.common_prefixes);
    }
    Ok(objects)
}

fn modified(path: &Path) -> Result<SystemTime> {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .with_context(|| format!("reading the modification time of {}", path.display()))
}

/// `object` (somewhere under `from`) at the same relative path under `to`.
fn rebase(object: &ObjectPath, from: &ObjectPath, to: &ObjectPath) -> ObjectPath {
    let relative: Vec<PathPart> = object
        .prefix_match(from)
        .expect("listed objects are under the listed prefix")
        .collect();
    to.parts().chain(relative).collect()
}

/// Rename every file under `from` to the same relative path under `to`.
fn move_files(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to).with_context(|| format!("creating {}", to.display()))?;
    for entry in std::fs::read_dir(from).with_context(|| format!("listing {}", from.display()))? {
        let path = entry?.path();
        let target = to.join(path.file_name().expect("directory entries have names"));
        if path.is_dir() {
            move_files(&path, &target)?;
        } else {
            std::fs::rename(&path, &target)
                .with_context(|| format!("moving {} to {}", path.display(), target.display()))?;
        }
    }
    Ok(())
}

/// Register an S3 store for every bucket in `locations`, configured only from
/// `AWS_*` environment variables (credentials never come from pqflow.toml).
pub fn register_s3_stores<'a>(
    ctx: &SessionContext,
    locations: impl IntoIterator<Item = &'a Location>,
) -> Result<()> {
    let buckets: std::collections::BTreeSet<&str> =
        locations.into_iter().filter_map(Location::bucket).collect();
    for bucket in buckets {
        let store = object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()
            .with_context(|| {
                format!("configuring S3 for bucket '{bucket}' from AWS_* variables")
            })?;
        let url = ObjectStoreUrl::parse(format!("s3://{bucket}"))?;
        ctx.register_object_store(url.as_ref(), Arc::new(store));
    }
    Ok(())
}
