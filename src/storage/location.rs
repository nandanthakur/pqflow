//! Where a source or output lives: a local path or a remote object
//! (`s3://bucket/key`, `gs://bucket/key`, `az://container/key`), or one file
//! at a web address (`https://host/path`; `bucket` holds the authority). Remote
//! operations go through the object store registered on the SessionContext
//! for that scheme and bucket.

use crate::events::event::Events;
use crate::storage::azure_copy::AzureConnector;
use crate::storage::object_copy;
use crate::storage::web;
use crate::util::files::shown_in;
use anyhow::{anyhow, bail, Context, Result};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::path::{Path as ObjectPath, PathPart};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::SystemTime;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scheme {
    S3,
    Gcs,
    Azure,
    Http,
    Https,
}

impl Scheme {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Gcs => "gs",
            Self::Azure => "az",
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    /// A web address: read-only, one file per location, never listed.
    pub fn is_web(self) -> bool {
        matches!(self, Self::Http | Self::Https)
    }

    /// `s3://bucket`: the URL a bucket's store is registered under.
    pub(crate) fn store_url(self, bucket: &str) -> String {
        format!("{}://{bucket}", self.as_str())
    }

    /// What the cloud calls the top-level namespace.
    fn bucket_word(self) -> &'static str {
        match self {
            Self::Azure => "container",
            Self::Http | Self::Https => "host",
            Self::S3 | Self::Gcs => "bucket",
        }
    }

    /// The cloud's name, for messages.
    pub fn label(self) -> &'static str {
        match self {
            Self::S3 => "S3",
            Self::Gcs => "Google Cloud Storage",
            Self::Azure => "Azure Blob Storage",
            Self::Http => "HTTP server",
            Self::Https => "HTTPS server",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    Local(PathBuf),
    /// `bucket` is the container for Azure. `key` has no leading or trailing
    /// `/`; it is empty for the bucket root.
    Remote {
        scheme: Scheme,
        bucket: String,
        key: String,
    },
}

impl Location {
    /// `s3://bucket/key`, `gs://bucket/key`, `az://container/key`, or a local
    /// path relative to `project`.
    pub fn parse(project: &Path, text: &str) -> Result<Self> {
        let Some((scheme, rest)) = text.split_once("://") else {
            return Ok(Self::Local(project.join(text)));
        };
        let scheme = match scheme {
            "s3" => Scheme::S3,
            "gs" => Scheme::Gcs,
            "az" => Scheme::Azure,
            s if s.eq_ignore_ascii_case("http") => Scheme::Http,
            s if s.eq_ignore_ascii_case("https") => Scheme::Https,
            _ => bail!(
                "unsupported location '{text}': use a local path or one of \
                 s3://bucket/key, gs://bucket/key, az://container/key, \
                 https://host/file"
            ),
        };
        if scheme.is_web() {
            web::validate(text).map_err(|e| anyhow!("web address {e}"))?;
        }
        let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
        if bucket.is_empty() {
            bail!("location '{text}' has no {}", scheme.bucket_word());
        }
        Ok(Self::Remote {
            scheme,
            bucket: bucket.to_string(),
            key: key.trim_matches('/').to_string(),
        })
    }

    pub fn join(&self, part: &str) -> Self {
        match self {
            Self::Local(path) => Self::Local(path.join(part)),
            Self::Remote {
                scheme,
                bucket,
                key,
            } => Self::Remote {
                scheme: *scheme,
                bucket: bucket.clone(),
                key: if key.is_empty() {
                    part.to_string()
                } else {
                    format!("{key}/{part}")
                },
            },
        }
    }

    /// The string DataFusion reads and writes: a path or a remote URL.
    pub fn url(&self) -> String {
        match self {
            Self::Local(path) => path.display().to_string(),
            Self::Remote {
                scheme,
                bucket,
                key,
            } => format!("{}/{key}", scheme.store_url(bucket)),
        }
    }

    /// The bucket (or Azure container) of a remote location.
    pub fn bucket(&self) -> Option<&str> {
        match self {
            Self::Local(_) => None,
            Self::Remote { bucket, .. } => Some(bucket),
        }
    }

    pub fn scheme(&self) -> Option<Scheme> {
        match self {
            Self::Local(_) => None,
            Self::Remote { scheme, .. } => Some(*scheme),
        }
    }

    /// True for a web address.
    pub fn is_web(&self) -> bool {
        self.scheme().is_some_and(Scheme::is_web)
    }

    fn check_listable(&self) -> Result<()> {
        if self.is_web() {
            bail!("{self} is a web address, which can't be listed");
        }
        Ok(())
    }

    fn check_writable(&self) -> Result<()> {
        if self.is_web() {
            bail!("{self} is a web address, which is read-only");
        }
        Ok(())
    }

    pub fn local_path(&self) -> Option<&Path> {
        match self {
            Self::Local(path) => Some(path),
            Self::Remote { .. } => None,
        }
    }

    /// True when both are the same place or one contains the other. Local
    /// paths are compared after resolving `..` and symlinks; remote keys by
    /// scheme, bucket and whole `/`-separated parts. A local path never
    /// overlaps a remote one.
    pub fn overlaps(&self, other: &Self) -> bool {
        self.resolved().meets(&other.resolved())
    }

    /// The same place, with `..` and symlinks resolved. Asks the disk.
    pub(crate) fn resolved(&self) -> Self {
        match self {
            Self::Local(path) => Self::Local(resolve_path(path)),
            Self::Remote { .. } => self.clone(),
        }
    }

    /// `overlaps`, for two places that are `resolved`: to compare each of many with others.
    pub(crate) fn meets(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Local(a), Self::Local(b)) => a.starts_with(b) || b.starts_with(a),
            (
                Self::Remote {
                    scheme: s1,
                    bucket: b1,
                    key: k1,
                },
                Self::Remote {
                    scheme: s2,
                    bucket: b2,
                    key: k2,
                },
            ) => {
                s1 == s2
                    && b1 == b2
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
            Self::Remote { .. } => {
                let (store, key) = self.store(ctx)?;
                self.head_size(&store, &key).await?.is_some()
                    || (!self.is_web() && !list_under(&store, &key).await?.is_empty())
            }
        })
    }

    /// Bytes stored here: one file/object, or everything under a directory/prefix.
    pub async fn size(&self, ctx: &SessionContext) -> Result<u64> {
        match self {
            Self::Local(path) => crate::util::files::disk_size(path),
            Self::Remote { .. } => {
                let (store, key) = self.store(ctx)?;
                if let Some(size) = self.head_size(&store, &key).await? {
                    return Ok(size);
                }
                self.check_listable()?;
                Ok(list_under(&store, &key).await?.iter().map(|(_, s)| s).sum())
            }
        }
    }

    /// Whether this is one file/object rather than a directory/prefix or nothing.
    pub async fn is_file(&self, ctx: &SessionContext) -> Result<bool> {
        match self {
            Self::Local(path) => Ok(path.is_file()),
            Self::Remote { .. } => {
                let (store, key) = self.store(ctx)?;
                Ok(self.head_size(&store, &key).await?.is_some())
            }
        }
    }

    /// The newest modification time of the file/object here, or of the files under a
    /// directory/prefix that `is_read` takes, given their path from there; `None` when
    /// there are none.
    pub async fn newest_modified(
        &self,
        ctx: &SessionContext,
        is_read: impl Fn(&str) -> bool,
    ) -> Result<Option<SystemTime>> {
        match self {
            Self::Local(path) if path.is_file() => Ok(Some(modified(path)?)),
            Self::Local(folder) => {
                let mut newest = None;
                for file in self.files(ctx).await? {
                    let Self::Local(path) = file else { continue };
                    if is_read(&shown_in(folder, &path)) {
                        newest = newest.max(Some(modified(&path)?));
                    }
                }
                Ok(newest)
            }
            Self::Remote { .. } => {
                let (store, key) = self.store(ctx)?;
                if let Some(meta) = self.head(&store, &key).await? {
                    // The HTTP client reports a response with no `Last-Modified`
                    // as the Unix epoch, so for a web address the epoch means
                    // "no date". A server that really sends it reads the same way.
                    let modified = SystemTime::from(meta.last_modified);
                    let undated = self.is_web() && modified == SystemTime::UNIX_EPOCH;
                    return Ok((!undated).then_some(modified));
                }
                if self.is_web() {
                    return Ok(None);
                }
                Ok(list_meta(&store, &key)
                    .await?
                    .into_iter()
                    .filter(|m| is_read(&below(&m.location, &key)))
                    .map(|m| SystemTime::from(m.last_modified))
                    .max())
            }
        }
    }

    /// Every file/object under this directory/prefix, recursively; empty when
    /// there is none.
    pub async fn files(&self, ctx: &SessionContext) -> Result<Vec<Self>> {
        self.check_listable()?;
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
            Self::Remote { scheme, bucket, .. } => {
                let (store, key) = self.store(ctx)?;
                Ok(list_under(&store, &key)
                    .await?
                    .into_iter()
                    .map(|(object, _)| Self::Remote {
                        scheme: *scheme,
                        bucket: bucket.clone(),
                        key: object.to_string(),
                    })
                    .collect())
            }
        }
    }

    /// Delete the file/object here and everything under it as a directory/prefix.
    pub async fn remove(&self, ctx: &SessionContext) -> Result<()> {
        self.check_writable()?;
        match self {
            Self::Local(path) if path.is_dir() => std::fs::remove_dir_all(path)
                .with_context(|| format!("removing {}", path.display())),
            Self::Local(path) if path.exists() => {
                std::fs::remove_file(path).with_context(|| format!("removing {}", path.display()))
            }
            Self::Local(_) => Ok(()),
            Self::Remote { .. } => {
                let (store, key) = self.store(ctx)?;
                if self.head_size(&store, &key).await?.is_some() {
                    store
                        .delete(&key)
                        .await
                        .with_context(|| format!("deleting {self}"))?;
                }
                let objects = list_under(&store, &key).await?;
                let deletes = objects.iter().map(async |(object, _)| {
                    let deleted = store.delete(object).await;
                    deleted.with_context(|| format!("deleting {object} in {self}"))
                });
                object_copy::at_once(deletes.collect()).await?;
                Ok(())
            }
        }
    }

    /// Move the file/object or directory/prefix here to `dest`, replacing what
    /// is there. Locally it is a rename. On a remote store it is copy-then-delete: the
    /// staged objects are copied under `dest`, old objects that were not
    /// replaced are deleted, then the source is deleted. Not atomic for a
    /// directory. Both must be in the same scheme and bucket.
    pub async fn rename_to(&self, ctx: &SessionContext, dest: &Location) -> Result<()> {
        self.check_writable()?;
        dest.check_writable()?;
        match (self, dest) {
            (Self::Local(from), Self::Local(to)) => {
                if to.is_dir() {
                    std::fs::remove_dir_all(to)
                        .with_context(|| format!("removing {}", to.display()))?;
                }
                std::fs::rename(from, to)
                    .with_context(|| format!("moving {} to {}", from.display(), to.display()))
            }
            (Self::Remote { .. }, Self::Remote { .. }) => {
                self.check_same_store(dest, "to")?;
                let (store, from) = self.store(ctx)?;
                let (_, to) = dest.store(ctx)?;
                if self.head_size(&store, &from).await?.is_some() {
                    object_copy::copy(&store, &from, &to, &Events::of(ctx))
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
                    object_copy::copy(&store, object, &target, &Events::of(ctx))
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
        self.check_writable()?;
        dest.check_writable()?;
        match (self, dest) {
            (Self::Local(from), Self::Local(to)) => {
                if from.is_dir() {
                    move_files(from, to)?;
                    std::fs::remove_dir_all(from)
                        .with_context(|| format!("removing {}", from.display()))?;
                }
                Ok(())
            }
            (Self::Remote { .. }, Self::Remote { .. }) => {
                self.check_same_store(dest, "into")?;
                let (store, from) = self.store(ctx)?;
                let (_, to) = dest.store(ctx)?;
                for (object, _) in list_under(&store, &from).await? {
                    let target = rebase(&object, &from, &to);
                    object_copy::copy(&store, &object, &target, &Events::of(ctx))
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

    /// Refuse a move between two different stores: the copy would go to the
    /// wrong one.
    fn check_same_store(&self, dest: &Location, verb: &str) -> Result<()> {
        if self.scheme() != dest.scheme() || self.bucket() != dest.bucket() {
            bail!("cannot move {self} {verb} {dest}: they are not in the same store");
        }
        Ok(())
    }

    /// The object here, or every object under it as a prefix, with its
    /// metadata, at its own location; empty when there is none. Remote only.
    pub async fn object_metas(&self, ctx: &SessionContext) -> Result<Vec<(Self, ObjectMeta)>> {
        let Self::Remote { scheme, bucket, .. } = self else {
            bail!("{self} is not an object store location");
        };
        self.check_listable()?;
        let (store, key) = self.store(ctx)?;
        let metas = match self.head(&store, &key).await? {
            Some(meta) => vec![meta],
            None => list_meta(&store, &key).await?,
        };
        Ok(metas
            .into_iter()
            .map(|meta| {
                let location = Self::Remote {
                    scheme: *scheme,
                    bucket: bucket.clone(),
                    key: meta.location.to_string(),
                };
                (location, meta)
            })
            .collect())
    }

    /// The store registered on `ctx` for this location's scheme and bucket, and
    /// the object's path in it.
    pub(crate) fn store(&self, ctx: &SessionContext) -> Result<(Arc<dyn ObjectStore>, ObjectPath)> {
        let Self::Remote {
            scheme,
            bucket,
            key,
        } = self
        else {
            bail!("{self} is not an object store location");
        };
        let name = scheme.store_url(bucket);
        let url = ObjectStoreUrl::parse(&name)?;
        let store = ctx
            .runtime_env()
            .object_store(&url)
            .with_context(|| format!("no object store registered for {name}"))?;
        // As DataFusion reads the URL: `from` would write `ö` as `%C3%B6`, which is another object.
        let key = ObjectPath::parse(key).unwrap_or_else(|_| ObjectPath::from(key.as_str()));
        Ok((store, key))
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

/// Every object strictly under `prefix/`, at any depth, with its size.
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

/// Like `list_under`, with each object's full metadata. One listing for all the
/// folders: a request for each would be slow for an output with many partitions.
/// The store matches whole path segments, so `foo` never matches `foobar/...`, and
/// promises no order.
pub(crate) async fn list_meta(
    store: &Arc<dyn ObjectStore>,
    prefix: &ObjectPath,
) -> Result<Vec<ObjectMeta>> {
    store
        .list(Some(prefix))
        .try_collect()
        .await
        .with_context(|| format!("listing {prefix}"))
}

/// The path of `object` from `folder` down, such as `x/a.csv`; empty for `folder` itself.
pub(crate) fn below(object: &ObjectPath, folder: &ObjectPath) -> String {
    let parts: Vec<_> = object.prefix_match(folder).into_iter().flatten().collect();
    let names: Vec<&str> = parts.iter().map(|part| part.as_ref()).collect();
    names.join("/")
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

/// Stores that tests put in place of the ones built from the environment.
static INJECTED_STORES: Mutex<BTreeMap<(Scheme, String), Arc<dyn ObjectStore>>> =
    Mutex::new(BTreeMap::new());

/// A testing hook: from now on, in this process, `register_object_stores`
/// registers `store` for `scheme` and `bucket` instead of building one from
/// the environment, so a whole pipeline can run against an in-memory store.
/// It is not reachable from the config or the command line; tests use a
/// bucket name no other test uses.
pub fn use_store(scheme: Scheme, bucket: &str, store: Arc<dyn ObjectStore>) {
    INJECTED_STORES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert((scheme, bucket.to_string()), store);
}

/// Register a store for every (scheme, bucket or container) in `locations`,
/// configured only from that cloud's environment variables (`AWS_*`,
/// `GOOGLE_*`, `AZURE_*`); credentials never come from pqflow.toml. A store
/// given to `use_store` is registered instead.
pub fn register_object_stores<'a>(
    ctx: &SessionContext,
    locations: impl IntoIterator<Item = &'a Location>,
) -> Result<()> {
    let stores: std::collections::BTreeSet<(Scheme, &str)> = locations
        .into_iter()
        .filter_map(|l| Some((l.scheme()?, l.bucket()?)))
        .collect();
    for (scheme, bucket) in stores {
        let url = ObjectStoreUrl::parse(scheme.store_url(bucket))?;
        let injected = INJECTED_STORES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(scheme, bucket.to_string()))
            .cloned()
            .filter(|_| !scheme.is_web());
        if let Some(store) = injected {
            ctx.register_object_store(url.as_ref(), store);
            continue;
        }
        let store: Arc<dyn ObjectStore> = match scheme {
            Scheme::S3 => Arc::new(
                object_store::aws::AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .build()
                    .with_context(|| {
                        format!("configuring S3 for bucket '{bucket}' from AWS_* variables")
                    })?,
            ),
            Scheme::Gcs => Arc::new(
                object_store::gcp::GoogleCloudStorageBuilder::from_env()
                    .with_bucket_name(bucket)
                    .build()
                    .with_context(|| {
                        format!(
                            "configuring Google Cloud Storage for bucket '{bucket}' \
                             from GOOGLE_* variables"
                        )
                    })?,
            ),
            Scheme::Http | Scheme::Https => Arc::new(
                object_store::http::HttpBuilder::new()
                    .with_url(scheme.store_url(bucket))
                    .with_client_options(
                        object_store::ClientOptions::new().with_allow_http(scheme == Scheme::Http),
                    )
                    .build()
                    .with_context(|| format!("configuring the web client for host '{bucket}'"))?,
            ),
            Scheme::Azure => Arc::new(
                object_store::azure::MicrosoftAzureBuilder::from_env()
                    .with_container_name(bucket)
                    .with_http_connector(AzureConnector)
                    .build()
                    .with_context(|| {
                        format!(
                            "configuring Azure Blob Storage for container '{bucket}' \
                             from AZURE_* variables"
                        )
                    })?,
            ),
        };
        ctx.register_object_store(url.as_ref(), store);
    }
    Ok(())
}
