//! Snapshots in object storage. Nothing there can be moved in one step, so the old output is
//! copied before it is replaced, and the output itself changes as without a snapshot.
//!
//! The last object of a copy is its manifest, which says what was copied: a folder without
//! one, or without an object that it names, is no snapshot. A run that dies between the
//! copy and the replacement leaves a snapshot of the output as it still is. The manifest
//! shows that too (`drop_repeated`), so such a copy never takes the place of an earlier output.

use crate::events::event::Events;
use crate::outputs::remote_output::{object, objects};
use crate::storage::location::Location;
use crate::storage::object_copy;
use crate::util::errors::{ErrorKind, ResultExt};
use anyhow::{anyhow, bail, Context, Result};
use datafusion::prelude::SessionContext;
use object_store::{ObjectMeta, ObjectStoreExt};
use std::collections::{BTreeMap, BTreeSet};

const MANIFEST: &str = ".snapshot";

/// The output of model `name` in `root`: its `.parquet` object, and the objects of its folder
/// that are on `listed`. Without a list all Parquet files there are the output.
async fn output_objects(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    listed: Option<&[String]>,
) -> Result<Vec<(String, ObjectMeta)>> {
    let mut found = Vec::new();
    let file = format!("{name}.parquet");
    let (store, key) = object(ctx, root, &file)?;
    match store.head(&key).await {
        Ok(meta) => found.push((file, meta)),
        Err(object_store::Error::NotFound { .. }) => {}
        Err(e) => return Err(e).with_context(|| format!("looking for {file} in {root}")),
    }
    let in_folder = objects(ctx, &root.join(name)).await?;
    let is_output = |path: &String| match listed {
        Some(list) => list.contains(path),
        None => path.ends_with(".parquet"),
    };
    found.extend(
        in_folder
            .into_iter()
            .filter(|(path, _)| is_output(path))
            .map(|(path, meta)| (format!("{name}/{path}"), meta)),
    );
    Ok(found)
}

/// A line for each object: its size, its path, and what tells it from a later one there.
fn manifest(objects: &[(String, ObjectMeta)]) -> String {
    objects
        .iter()
        .map(|(path, meta)| {
            let version = meta.e_tag.as_deref().unwrap_or_default();
            let modified = meta.last_modified.timestamp_micros();
            format!("{}\t{path}\t{modified}\t{version}\n", meta.size)
        })
        .collect()
}

async fn read_manifest(ctx: &SessionContext, snapshot: &Location) -> Result<Option<String>> {
    let (store, key) = object(ctx, snapshot, MANIFEST)?;
    let read = async { store.get(&key).await?.bytes().await };
    match read.await {
        Ok(bytes) => Ok(Some(String::from_utf8_lossy(&bytes).into_owned())),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(e)
            .with_context(|| format!("reading {key} of a snapshot"))
            .of_kind(ErrorKind::Storage),
    }
}

/// Copy the output of model `name` to `<snapshots>/<run_id>`. False if there is none.
pub(crate) async fn copy_output(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    listed: Option<&[String]>,
    (snapshots, run_id): (&Location, &str),
) -> Result<bool> {
    let output = output_objects(ctx, root, name, listed).await?;
    if output.is_empty() {
        return Ok(false);
    }
    drop_same(ctx, snapshots, &manifest(&output)).await?;
    let dest = snapshots.join(run_id);
    let copying = async {
        let copies = output
            .iter()
            .map(|(path, _)| Ok((object(ctx, root, path)?.1, object(ctx, &dest, path)?.1)))
            .collect::<Result<Vec<_>>>()?;
        let (store, key) = object(ctx, &dest, MANIFEST)?;
        object_copy::copy_all(&store, &copies, &Events::of(ctx)).await?;
        store.put(&key, manifest(&output).into()).await?;
        anyhow::Ok(true)
    };
    copying
        .await
        .with_context(|| format!("copying the output of model '{name}' into a snapshot"))
        .of_kind(ErrorKind::Storage)
}

/// Delete the newest snapshot if it is of the output that model `name` still has.
pub(crate) async fn drop_repeated(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    listed: Option<&[String]>,
    snapshots: &Location,
) -> Result<()> {
    let output = output_objects(ctx, root, name, listed).await?;
    drop_same(ctx, snapshots, &manifest(&output)).await
}

async fn drop_same(ctx: &SessionContext, snapshots: &Location, output: &str) -> Result<()> {
    let Some(newest) = ids(ctx, snapshots).await?.pop() else {
        return Ok(());
    };
    let newest = snapshots.join(&newest);
    match read_manifest(ctx, &newest).await? {
        Some(kept) if kept == output => newest.remove(ctx).await,
        _ => Ok(()),
    }
}

/// Each folder in `snapshots` by its run id, and whether it has a manifest.
async fn folders(ctx: &SessionContext, snapshots: &Location) -> Result<BTreeMap<String, bool>> {
    let mut found = BTreeMap::new();
    for (path, _) in objects(ctx, snapshots).await? {
        if let Some((id, rest)) = path.split_once('/') {
            *found.entry(id.to_string()).or_default() |= rest == MANIFEST;
        }
    }
    Ok(found)
}

/// The run ids of the snapshots, oldest first.
pub(crate) async fn ids(ctx: &SessionContext, snapshots: &Location) -> Result<Vec<String>> {
    let found = folders(ctx, snapshots).await?.into_iter();
    Ok(found
        .filter_map(|(id, is_complete)| is_complete.then_some(id))
        .collect())
}

/// Delete copies from before the newest snapshot that never got their manifest.
pub(crate) async fn remove_unfinished(ctx: &SessionContext, snapshots: &Location) -> Result<()> {
    let found = folders(ctx, snapshots).await?;
    let newest = found.iter().rfind(|(_, is_complete)| **is_complete);
    let Some((newest, _)) = newest else {
        return Ok(());
    };
    for (id, _) in found.range(..newest.clone()).filter(|(_, done)| !**done) {
        snapshots.join(id).remove(ctx).await?;
    }
    Ok(())
}

/// Move the snapshots in `old` to `new`, where their output has the name `to` instead of `from`.
/// Each is whole in one of the two places at any time.
pub(crate) async fn rename(
    ctx: &SessionContext,
    old: &Location,
    new: &Location,
    (from, to): (&str, &str),
) -> Result<()> {
    remove_unusable(ctx, old).await?;
    let renamed = |path: &str| match path.strip_prefix(from) {
        Some(rest) => format!("{to}{rest}"),
        None => path.to_string(),
    };
    for id in ids(ctx, old).await? {
        let (source, dest) = (old.join(&id), new.join(&id));
        let manifest = read_manifest(ctx, &source).await?.unwrap_or_default();
        let paths = paths(&manifest, &there(ctx, &source).await?)?;
        let pair = |path: &String| {
            let to = object(ctx, &dest, &renamed(path))?.1;
            Ok((object(ctx, &source, path)?.1, to))
        };
        let copies = paths.iter().map(pair).collect::<Result<Vec<_>>>()?;
        let lines = manifest.lines().map(|line| {
            let mut fields: Vec<String> = line.split('\t').map(str::to_string).collect();
            fields[1] = renamed(&fields[1]);
            fields.join("\t") + "\n"
        });
        let (store, key) = object(ctx, &dest, MANIFEST)?;
        object_copy::copy_all(&store, &copies, &Events::of(ctx)).await?;
        store.put(&key, lines.collect::<String>().into()).await?;
        source.remove(ctx).await?;
    }
    Ok(())
}

/// Delete every folder that isn't a snapshot or lacks an object of one.
pub(crate) async fn remove_unusable(ctx: &SessionContext, snapshots: &Location) -> Result<()> {
    for (id, is_complete) in folders(ctx, snapshots).await? {
        let folder = snapshots.join(&id);
        let is_usable = is_complete
            && match read_manifest(ctx, &folder).await? {
                Some(manifest) => paths(&manifest, &there(ctx, &folder).await?).is_ok(),
                None => false,
            };
        if !is_usable {
            folder.remove(ctx).await?;
        }
    }
    Ok(())
}

/// The size and the path of each object of `snapshot`.
async fn there(ctx: &SessionContext, snapshot: &Location) -> Result<BTreeSet<(String, String)>> {
    let there = objects(ctx, snapshot).await?.into_iter();
    Ok(there
        .map(|(path, meta)| (meta.size.to_string(), path))
        .collect())
}

/// The objects that `manifest` names. Fails only if it is damaged or one isn't `there`.
fn paths(manifest: &str, there: &BTreeSet<(String, String)>) -> Result<Vec<String>> {
    let path = |line: &str| {
        let mut fields = line.split('\t').map(str::to_string);
        let (Some(size), Some(path)) = (fields.next(), fields.next()) else {
            bail!("its {MANIFEST} is damaged");
        };
        if !there.contains(&(size, path.clone())) {
            bail!("{path} is missing");
        }
        Ok(path)
    };
    manifest.lines().map(path).collect()
}

/// What `snapshot` holds of model `name`, as `snapshot::entries` gives it; nothing if it
/// isn't one.
pub(crate) async fn entries(
    ctx: &SessionContext,
    snapshot: &Location,
    name: &str,
) -> Result<Vec<(String, Location)>> {
    let Some(manifest) = read_manifest(ctx, snapshot).await? else {
        return Ok(Vec::new());
    };
    let paths = paths(&manifest, &there(ctx, snapshot).await?);
    let paths = paths
        .map_err(|e| anyhow!("the snapshot {snapshot} of model '{name}' can't be used: {e}"))?;
    let entry = |path: &String| path.split('/').next().unwrap_or_default().to_string();
    let entries: BTreeSet<String> = paths.iter().map(entry).collect();
    Ok(entries
        .into_iter()
        .map(|entry| (entry.clone(), snapshot.join(&entry)))
        .collect())
}
