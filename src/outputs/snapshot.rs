//! Output snapshots: when a run replaces a model's whole output, the old one
//! moves to `<output_dir>/.snapshots/<model>/<run-id>/`,
//! `pqflow rollback` restores the newest, and `pqflow query --as-of <run-id>`
//! reads them (`as_of`). Each snapshot directory holds the old output as it was, a
//! `<model>.parquet` file or a `<model>/` directory.
//!
//! The old output moves only once the new one is staged. In object storage it is copied
//! there instead (`remote_snapshot`).

use crate::events::event::{Event, Events};
use crate::outputs::local_output::{self, move_to_keep};
use crate::outputs::output::swap_layout;
use crate::outputs::remote_output::{Commits, Write};
use crate::outputs::remote_snapshot;
use crate::outputs::state::{read_saved, State, StateFile};
use crate::project::config::Config;
use crate::project::dag::Model;
use crate::project::loaded::Loaded;
use crate::project::output_paths::{output_root, staging_output};
use crate::project::session::session;
use crate::storage::location::{register_object_stores, Location};
use crate::storage::{lock, object_copy};
use crate::util::time::utc_parts;
use anyhow::{bail, Context, Result};
use datafusion::prelude::SessionContext;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// The directory under `output_dir` that holds every model's snapshots. The
/// dot keeps it from being any model's output or staging path.
pub const SNAPSHOTS_DIR: &str = ".snapshots";

/// Snapshots `model` keeps: its own setting, else the project default.
pub fn keep(cfg: &Config, model: &Model) -> u32 {
    model.keep_snapshots.unwrap_or(cfg.keep_snapshots)
}

/// A UTC timestamp with microseconds, such as `20261209T205543123456`. It
/// sorts by time, never repeats within a process and holds only digits and `T`.
pub fn new_run_id() -> String {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX));
    let mut last = LAST.load(Ordering::SeqCst);
    loop {
        let next = now.max(last.saturating_add(1));
        match LAST.compare_exchange(last, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return utc_stamp(next),
            Err(actual) => last = actual,
        }
    }
}

/// `YYYYMMDDTHHMMSS` and six digits of microseconds for microseconds since the epoch.
pub fn utc_stamp(micros: u64) -> String {
    let secs = i64::try_from(micros / 1_000_000).unwrap_or(i64::MAX / 2);
    let (year, month, day, hour, minute, second) = utc_parts(secs);
    format!(
        "{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}{:06}",
        micros % 1_000_000
    )
}

/// A run id or model name that is safe to put in a path: not empty and with no
/// `/`, `\`, `..` or NUL.
pub fn check_name(what: &str, text: &str) -> Result<()> {
    if text.is_empty() || text.contains(['/', '\\', '\0']) || text.contains("..") {
        bail!(
            "invalid {what} '{}': it must not be empty or contain /, \\ or ..",
            text.escape_debug()
        );
    }
    Ok(())
}

fn snapshots_root(root: &Location) -> Location {
    root.join(SNAPSHOTS_DIR)
}

pub(crate) fn model_snapshots(root: &Location, name: &str) -> Location {
    snapshots_root(root).join(name)
}

pub(crate) fn snapshot_dir(root: &Location, name: &str, run_id: &str) -> Location {
    model_snapshots(root, name).join(run_id)
}

/// The snapshot path as the run prints it, relative to `output_dir`.
fn relative(name: &str, run_id: &str) -> String {
    format!("{SNAPSHOTS_DIR}/{name}/{run_id}")
}

/// The paths a run checks against the sources, besides each model's own
/// output: the snapshots directory and the snapshots of every model.
pub(crate) fn guarded_paths<'a>(
    root: &Location,
    names: impl Iterator<Item = &'a str>,
) -> Vec<(String, Location)> {
    let mut paths: Vec<_> = names
        .map(|name| {
            (
                format!("model '{name}' snapshots"),
                model_snapshots(root, name),
            )
        })
        .collect();
    paths.push((format!("{SNAPSHOTS_DIR} directory"), snapshots_root(root)));
    paths
}

fn local_path(loc: &Location) -> Result<&Path> {
    loc.local_path()
        .with_context(|| format!("{loc} is not a local path"))
}

/// The run ids of a model's snapshots, oldest first.
pub(crate) async fn snapshot_ids(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
) -> Result<Vec<String>> {
    let snapshots = model_snapshots(root, name);
    let Some(dir) = snapshots.local_path() else {
        return remote_snapshot::ids(ctx, &snapshots).await;
    };
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let entry = entry?;
        if entry.path().is_dir() {
            ids.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    ids.sort();
    Ok(ids)
}

/// Delete what is left in object storage of snapshots that can't be read: copies that never got
/// finished, and those that a run died while it deleted. They may still have any row.
pub(crate) async fn remove_unusable(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
) -> Result<()> {
    match root.local_path() {
        Some(_) => Ok(()),
        None => remote_snapshot::remove_unusable(ctx, &model_snapshots(root, name)).await,
    }
}

/// What the snapshot `dir` holds of a model, as `entries`. A `dir` that is no snapshot, or
/// doesn't exist, holds nothing.
pub(crate) async fn stored(
    ctx: &SessionContext,
    dir: &Location,
    name: &str,
) -> Result<Vec<(String, Location)>> {
    match dir.local_path() {
        Some(_) => Ok(entries(dir, name)),
        None => remote_snapshot::entries(ctx, dir, name).await,
    }
}

/// The output entries a model has in the local `dir`: its `.parquet` file and its
/// directory, whichever exist, with the entry name.
fn entries(dir: &Location, name: &str) -> Vec<(String, Location)> {
    [format!("{name}.parquet"), name.to_string()]
        .into_iter()
        .map(|entry| (entry.clone(), dir.join(&entry)))
        .filter(|(_, path)| local_path(path).is_ok_and(Path::exists))
        .collect()
}

/// Move each `(from, to)` pair back, `to` to `from`.
async fn put_back(ctx: &SessionContext, moved: &[(Location, Location)]) -> Result<()> {
    for (from, to) in moved.iter().rev() {
        to.rename_to(ctx, from).await?;
    }
    Ok(())
}

/// In object storage, copy the output that is about to be replaced into the snapshot of
/// `run_id`. Whether it did; then `finish` follows once the output is replaced. `listed`
/// are the objects of a directory output, if the state has them.
pub(crate) async fn copy_old(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    listed: Option<&[String]>,
    (run_id, keep): (&str, u32),
) -> Result<bool> {
    if keep == 0 || root.local_path().is_some() {
        return Ok(false);
    }
    let to = (&model_snapshots(root, name), run_id);
    remote_snapshot::copy_output(ctx, root, name, listed, to).await
}

/// Say that the snapshot of `run_id` is kept, and delete those that are too many. The new
/// output is in place, so a failure to delete them is reported, not fatal.
pub(crate) async fn finish(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    (run_id, keep): (&str, u32),
) {
    let events = Events::of(ctx);
    events.send(Event::SnapshotKept {
        model: name.to_string(),
        path: relative(name, run_id),
    });
    if let Err(e) = prune(ctx, root, name, keep).await {
        events.warn(format!(
            "could not prune the snapshots of model '{name}': {e:#}"
        ));
    }
}

/// Replace a model's local output by the staged one. With `keep` above zero the old
/// output (either layout) first moves to the snapshot of `run_id`, and only the
/// newest `keep` snapshots stay. A failure leaves the old output in place; the
/// staging is the caller's to clean up. A first build has nothing to snapshot.
pub(crate) async fn replace(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    directory: bool,
    staging: &Location,
    (run_id, keep): (&str, u32),
) -> Result<()> {
    let old = entries(root, name);
    if keep == 0 || old.is_empty() {
        return swap_layout(ctx, root, name, directory, staging, None).await;
    }
    let dest = snapshot_dir(root, name, run_id);
    if dest.exists(ctx).await? {
        bail!("model '{name}': snapshot {dest} already exists");
    }
    let mut moved = Vec::new();
    // A directory in place of a directory: `swap_layout` moves the old one, so that a
    // run killed in between leaves an output.
    let swapped = |entry: &str| directory && entry == name;
    for (entry, from) in old.into_iter().filter(|(entry, _)| !swapped(entry)) {
        let to = dest.join(&entry);
        if let Err(e) = move_to_keep(ctx, &from, &to).await {
            let e = e.context(format!(
                "moving the output of model '{name}' into a snapshot"
            ));
            return Err(undo(ctx, &moved, &dest, e).await);
        }
        moved.push((from, to));
    }
    let kept = dest.join(name);
    if let Err(e) = swap_layout(ctx, root, name, directory, staging, Some(&kept)).await {
        let e = e.context(format!("replacing the output of model '{name}'"));
        return Err(undo(ctx, &moved, &dest, e).await);
    }
    finish(ctx, root, name, (run_id, keep)).await;
    Ok(())
}

/// Put the moved entries back and remove the empty snapshot, then give back `e`.
async fn undo(
    ctx: &SessionContext,
    moved: &[(Location, Location)],
    dest: &Location,
    e: anyhow::Error,
) -> anyhow::Error {
    let restored = put_back(ctx, moved).await;
    let removed = dest.remove(ctx).await;
    match restored.and(removed) {
        Ok(()) => e,
        Err(c) => e.context(format!("and could not restore the old output: {c:#}")),
    }
}

/// Delete all but the newest `keep` snapshots of a model.
async fn prune(ctx: &SessionContext, root: &Location, name: &str, keep: u32) -> Result<()> {
    let ids = snapshot_ids(ctx, root, name).await?;
    let excess = ids
        .len()
        .saturating_sub(usize::try_from(keep).unwrap_or(usize::MAX));
    for id in &ids[..excess] {
        snapshot_dir(root, name, id).remove(ctx).await?;
    }
    match root.local_path() {
        Some(_) => Ok(()),
        None => remote_snapshot::remove_unfinished(ctx, &model_snapshots(root, name)).await,
    }
}

/// Restore the newest snapshot of `name` as its output. The output it
/// replaces becomes a snapshot under a new run id when the model keeps any,
/// and is deleted otherwise. The model's state entry is dropped, so the next
/// run rebuilds it. Returns the run id of the snapshot restored.
pub async fn rollback(loaded: &Loaded, name: &str, events: &Events) -> Result<String> {
    check_name("model name", name)?;
    let model = loaded
        .dag()
        .get(name)
        .with_context(|| format!("unknown model '{name}'"))?;
    if !model.has_output() {
        bail!("model '{name}' is a view and has no output to roll back");
    }
    let root = output_root(loaded)?;
    let ctx = session()?;
    events.attach(&ctx);
    register_object_stores(&ctx, [&root])?;
    let _lock = lock::acquire(&root, events).await?;
    read_saved(&ctx, &root).await?.check_no_rename()?;
    let keep = keep(loaded.config(), model);
    let restored = match root.local_path() {
        Some(_) => restore_local(&ctx, &root, name, keep).await?,
        None => restore_remote(&ctx, &root, model, keep).await?,
    };
    events.send(Event::RolledBack {
        model: name.to_string(),
        snapshot: restored.clone(),
        published: (!model.publish.is_empty()).then(|| {
            let tables = model.publish.iter().map(|p| p.destination.table());
            tables.collect::<Vec<_>>().join(", ")
        }),
    });
    Ok(restored)
}

/// The run id of the newest snapshot, its directory, and the one output in it.
async fn newest(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
) -> Result<(String, Location, (String, Location))> {
    let Some(id) = snapshot_ids(ctx, root, name).await?.pop() else {
        bail!("model '{name}' has no snapshots to roll back to");
    };
    let snapshot = snapshot_dir(root, name, &id);
    let stored = stored(ctx, &snapshot, name).await?;
    let [stored] = stored.try_into().map_err(|_| {
        anyhow::anyhow!("snapshot {snapshot} of model '{name}' does not hold exactly one output")
    })?;
    Ok((id, snapshot, stored))
}

async fn restore_local(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    keep: u32,
) -> Result<String> {
    let (restored, snapshot, (entry, stored)) = newest(ctx, root, name).await?;
    let staging = staging_output(root, name);
    local_output::recover(ctx, root, name).await?;
    stored
        .rename_to(ctx, &staging)
        .await
        .with_context(|| format!("restoring model '{name}' from snapshot {restored}"))?;
    // Out of the way before pruning, which must not count it.
    snapshot.remove(ctx).await?;
    let replaced = (new_run_id(), keep);
    let result = replace(
        ctx,
        root,
        name,
        entry == name,
        &staging,
        (&replaced.0, replaced.1),
    )
    .await;
    if let Err(e) = result {
        // The snapshot goes back where it was; the current output was never lost.
        let e = e.context(format!("rolling back model '{name}'"));
        let put_back = match std::fs::create_dir_all(local_path(&snapshot)?) {
            Ok(()) => staging.rename_to(ctx, &stored).await,
            Err(c) => Err(c.into()),
        };
        return Err(match put_back {
            Ok(()) => e,
            Err(c) => e.context(format!("and could not put the snapshot back: {c:#}")),
        });
    }
    if let Some(path) = State::path(root) {
        let mut state = State::load(&path)?;
        state.forget(name);
        state.save(&path)?;
    }
    Ok(restored)
}

/// The snapshot is copied, and deleted once its copy is the output: a rollback that fails or
/// is killed can be run again.
async fn restore_remote(
    ctx: &SessionContext,
    root: &Location,
    model: &Model,
    keep: u32,
) -> Result<String> {
    let name = &model.name;
    let (file, state) = StateFile::open(ctx, root, true).await?;
    let commits = Commits::new(file, state);
    let snapshots = model_snapshots(root, name);
    let listed = commits.list(name);
    remote_snapshot::drop_repeated(ctx, root, name, listed.as_deref(), &snapshots).await?;
    let (restored, snapshot, (entry, stored)) = newest(ctx, root, name).await?;
    // Saved before anything changes, so that a run at the same time fails, not this one halfway.
    commits.state().forget(name);
    commits.save(ctx).await?;
    let run_id = new_run_id();
    let rolling_back = || format!("rolling back model '{name}' to snapshot {restored}");
    let out = root.join(name);
    let copied;
    if entry == *name {
        let staging = staging_output(root, name);
        let write = Write::begin(ctx, model, &out, staging, &run_id, &commits, None).await?;
        copied = copy_old(ctx, root, name, Some(write.list()), (&run_id, keep)).await?;
        let replaced = write.replace(&stored, root).await;
        replaced.with_context(rolling_back)?;
    } else {
        copied = copy_old(ctx, root, name, listed.as_deref(), (&run_id, keep)).await?;
        let (store, from) = stored.store(ctx)?;
        let (_, to) = root.join(&entry).store(ctx)?;
        let replaced = object_copy::copy(&store, &from, &to, &Events::of(ctx)).await;
        replaced.with_context(rolling_back)?;
        out.remove(ctx).await?;
    }
    snapshot.remove(ctx).await?;
    if copied {
        finish(ctx, root, name, (&run_id, keep)).await;
    }
    Ok(restored)
}
