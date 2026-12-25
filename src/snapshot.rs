//! Output snapshots: when a run replaces a model's whole output, the old one
//! moves to `<output_dir>/.snapshots/<model>/<run-id>/` (local outputs only),
//! `pqflow rollback` restores the newest, and `pqflow query --as-of <run-id>`
//! reads them. Each snapshot directory holds the old output as it was, a
//! `<model>.parquet` file or a `<model>/` directory.
//!
//! The old output moves only once the new one is staged.

use crate::config::Config;
use crate::dag::{Dag, Model};
use crate::local_output;
use crate::location::Location;
use crate::lock;
use crate::output_paths::{model_output, output_root, staging_output};
use crate::output_types::register_output;
use crate::outputs::{register_view, swap_layout, Output};
use crate::query::tables_of_query;
use crate::session::session;
use crate::sources::{self, output_context, reads_of};
use crate::state::State;
use anyhow::{bail, Context, Result};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use std::collections::BTreeSet;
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

/// `(year, month, day, hour, minute, second)` in UTC for seconds since the epoch.
pub(crate) fn utc_parts(secs: i64) -> (i64, i64, i64, i64, i64, i64) {
    let (days, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Days since 1970-01-01 to a calendar date (Hinnant's civil_from_days).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day, rest / 3_600, rest % 3_600 / 60, rest % 60)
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

fn snapshot_dir(root: &Location, name: &str, run_id: &str) -> Location {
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

/// "Google Cloud Storage" for a remote location.
fn label(root: &Location) -> &'static str {
    root.scheme().map_or("local disk", |scheme| scheme.label())
}

/// Fail unless `output_dir` is local: snapshots are never kept on remote storage.
fn require_local(root: &Location, action: &str) -> Result<()> {
    if root.local_path().is_none() {
        bail!(
            "cannot {action}: output_dir {root} is on {} and snapshots are local only",
            label(root)
        );
    }
    Ok(())
}

/// Fail before a run writes anything when a model that would be built keeps
/// snapshots on a remote `output_dir`.
pub(crate) fn check_run_local<'a>(
    cfg: &Config,
    root: &Location,
    models: impl Iterator<Item = &'a Model>,
) -> Result<()> {
    if root.local_path().is_some() {
        return Ok(());
    }
    if let Some(model) = models.filter(|m| m.has_output()).find(|m| keep(cfg, m) > 0) {
        bail!(
            "model '{}' sets keep_snapshots but output_dir {root} is on {}; \
             snapshots are local only. Nothing was written",
            model.name,
            label(root)
        );
    }
    Ok(())
}

fn local_path(loc: &Location) -> Result<&Path> {
    loc.local_path()
        .with_context(|| format!("{loc} is not a local path"))
}

/// The run ids of a model's snapshots, oldest first.
fn list(root: &Location, name: &str) -> Result<Vec<String>> {
    let dir = local_path(&model_snapshots(root, name))?.to_path_buf();
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(&dir).with_context(|| format!("reading {}", dir.display()))? {
        let entry = entry?;
        if entry.path().is_dir() {
            ids.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    ids.sort();
    Ok(ids)
}

/// The output entries a model has in `dir`: its `.parquet` file and its
/// directory, whichever exist, with the entry name.
fn entries(dir: &Location, name: &str) -> Vec<(String, Location)> {
    [format!("{name}.parquet"), name.to_string()]
        .into_iter()
        .map(|entry| (entry.clone(), dir.join(&entry)))
        .filter(|(_, path)| local_path(path).is_ok_and(Path::exists))
        .collect()
}

/// Move `from` to `to` in a snapshot, whose directory is made just before: one left empty
/// by a run that was killed would pass for a snapshot.
pub(crate) async fn move_to_keep(
    ctx: &SessionContext,
    from: &Location,
    to: &Location,
) -> Result<()> {
    if let Some(dir) = local_path(to)?.parent() {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    from.rename_to(ctx, to).await
}

/// Move each `(from, to)` pair back, `to` to `from`.
async fn put_back(ctx: &SessionContext, moved: &[(Location, Location)]) -> Result<()> {
    for (from, to) in moved.iter().rev() {
        to.rename_to(ctx, from).await?;
    }
    Ok(())
}

/// Replace a model's output by the staged one. With `keep` above zero the old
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
    println!("snapshot {name} -> {}", relative(name, run_id));
    // The new output is in place; a failure to prune is reported, not fatal.
    if let Err(e) = prune(ctx, root, name, keep).await {
        eprintln!("warning: could not prune the snapshots of model '{name}': {e:#}");
    }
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
    let ids = list(root, name)?;
    let excess = ids
        .len()
        .saturating_sub(usize::try_from(keep).unwrap_or(usize::MAX));
    for id in &ids[..excess] {
        snapshot_dir(root, name, id).remove(ctx).await?;
    }
    Ok(())
}

/// Restore the newest snapshot of `name` as its output. The output it
/// replaces becomes a snapshot under a new run id when the model keeps any,
/// and is deleted otherwise. The model's state entry is dropped, so the next
/// run rebuilds it. Returns the run id of the snapshot restored.
pub async fn rollback(project: &Path, cfg: &Config, dag: &Dag, name: &str) -> Result<String> {
    check_name("model name", name)?;
    let model = dag
        .get(name)
        .with_context(|| format!("unknown model '{name}'"))?;
    if !model.has_output() {
        bail!("model '{name}' is a view and has no output to roll back");
    }
    let root = output_root(project, cfg)?;
    require_local(&root, "roll back")?;
    let _lock = lock::acquire(&root).await?;
    let ids = list(&root, name)?;
    let Some(restored) = ids.last() else {
        bail!("model '{name}' has no snapshots to roll back to");
    };
    let snapshot = snapshot_dir(&root, name, restored);
    let [(entry, stored)] = entries(&snapshot, name).try_into().map_err(|_| {
        anyhow::anyhow!("snapshot {snapshot} of model '{name}' does not hold exactly one output")
    })?;
    let directory = entry == name;
    let ctx = session()?;
    let staging = staging_output(&root, name);
    local_output::recover(&ctx, &root, name).await?;
    stored
        .rename_to(&ctx, &staging)
        .await
        .with_context(|| format!("restoring model '{name}' from snapshot {restored}"))?;
    // Out of the way before pruning, which must not count it.
    snapshot.remove(&ctx).await?;
    let replaced = (new_run_id(), keep(cfg, model));
    let result = replace(
        &ctx,
        &root,
        name,
        directory,
        &staging,
        (&replaced.0, replaced.1),
    )
    .await;
    if let Err(e) = result {
        // The snapshot goes back where it was; the current output was never lost.
        let e = e.context(format!("rolling back model '{name}'"));
        let put_back = match std::fs::create_dir_all(local_path(&snapshot)?) {
            Ok(()) => staging.rename_to(&ctx, &stored).await,
            Err(c) => Err(c.into()),
        };
        return Err(match put_back {
            Ok(()) => e,
            Err(c) => e.context(format!("and could not put the snapshot back: {c:#}")),
        });
    }
    if let Some(path) = State::path(&root) {
        let mut state = State::load(&path)?;
        state.forget(name);
        state.save(&path)?;
    }
    println!("rolled back {name} to snapshot {restored}");
    if let Some(publish) = &model.publish {
        println!(
            "the published table {} is not changed; the next `pqflow run` publishes {name} again",
            publish.table
        );
    }
    Ok(restored.clone())
}

/// A context with the sources the models read, and every model output as of `run_id`: from
/// that run's snapshot where the model has one, from its current output
/// otherwise. Views are planned on top. Fails when no model has such a snapshot.
pub async fn context_as_of(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    run_id: &str,
) -> Result<SessionContext> {
    context_as_of_for(project, cfg, dag, run_id, &reads_of(dag.models())).await
}

/// `context_as_of`, opening only the sources that reading `tables` needs.
async fn context_as_of_for(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    run_id: &str,
    tables: &BTreeSet<String>,
) -> Result<SessionContext> {
    check_name("run id", run_id)?;
    let root = output_root(project, cfg)?;
    require_local(&root, "read a snapshot")?;
    let ctx = output_context(project, cfg, None)?;
    sources::open(&ctx, project, cfg, dag, tables).await?;
    let mut found = false;
    for model in dag.models().iter().filter(|m| m.has_output()) {
        let snapshot = snapshot_dir(&root, &model.name, run_id);
        if let [(entry, stored)] = entries(&snapshot, &model.name).as_slice() {
            register_stored(&ctx, model, entry, stored).await?;
            found = true;
            continue;
        }
        let out = model_output(project, cfg, model)?;
        Output::new(model, out, None).register(&ctx, false).await?;
    }
    if !found {
        bail!("no model has a snapshot for run id '{run_id}'");
    }
    // A view that does not plan stays unregistered, as in `query`.
    for model in dag.models().iter().filter(|m| !m.has_output()) {
        let _ = register_view(&ctx, model).await;
    }
    Ok(ctx)
}

/// Register a snapshot's output. One in the model's current layout goes
/// through `Output::register`; one from before a layout change is read as it
/// is, without partition columns.
async fn register_stored(
    ctx: &SessionContext,
    model: &Model,
    entry: &str,
    stored: &Location,
) -> Result<()> {
    if (entry == model.name) == model.writes_directory() {
        let output = Output::new(model, stored.clone(), None);
        return output.register(ctx, false).await;
    }
    let url = if entry == model.name {
        format!("{}/", stored.url())
    } else {
        stored.url()
    };
    register_output(ctx, &model.name, &url, ParquetReadOptions::default())
        .await
        .with_context(|| format!("registering model '{}' from its snapshot", model.name))
}

/// `pqflow query --as-of <run-id>`: run `sql` against `context_as_of` and print the result.
pub async fn query_as_of(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    run_id: &str,
    sql: &str,
) -> Result<()> {
    let tables = tables_of_query(cfg, dag, sql)?;
    let ctx = context_as_of_for(project, cfg, dag, run_id, &tables).await?;
    crate::vars::plan_query(&ctx, sql, &cfg.resolved_vars)
        .await?
        .show()
        .await?;
    Ok(())
}
