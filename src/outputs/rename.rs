//! `pqflow rename`: give the output of a model that isn't in the project any more to the one that
//! took its place, with its snapshots, its rows in quarantine and the keys of published rows.
//!
//! These are several moves, and in object storage each is a copy and a deletion. So the state
//! says that the rename has begun before the first one, and until the last one is done no
//! command writes to the outputs: a part of a history would pass for all of it. The same rename
//! again goes on where the first one was killed, as each move takes only what is still there.

use crate::events::event::{Event, Events};
use crate::outputs::local_output;
use crate::outputs::output_lock::with_lock;
use crate::outputs::published_keys::published_dir;
use crate::outputs::remote_output::{object, objects, Commits};
use crate::outputs::remote_snapshot;
use crate::outputs::snapshot::{check_name, model_snapshots};
use crate::outputs::state::StateFile;
use crate::project::loaded::Loaded;
use crate::project::output_paths::{output_root, quarantine_file};
use crate::project::session::session;
use crate::storage::location::{register_object_stores, Location};
use crate::storage::object_copy;
use anyhow::{bail, Context, Result};
use datafusion::prelude::SessionContext;

/// Give the output of `from` to the model `to`. With `replace` the output that `to` has is
/// deleted; without, having one is an error.
pub async fn rename(
    loaded: &Loaded,
    (from, to): (&str, &str),
    replace: bool,
    events: &Events,
) -> Result<()> {
    check_name("model name", from)?;
    check_name("model name", to)?;
    let root = output_root(loaded)?;
    let work = rename_locked(loaded, (from, to), replace, events, &root);
    with_lock(loaded, &root, events, None, work).await
}

async fn rename_locked(
    loaded: &Loaded,
    (from, to): (&str, &str),
    replace: bool,
    events: &Events,
    root: &Location,
) -> Result<()> {
    let ctx = session()?;
    events.attach(&ctx);
    register_object_stores(&ctx, [root])?;
    let (file, state) = StateFile::open(&ctx, root, true).await?;
    let commits = Commits::new(file, state);
    let has_begun = commits.state().has_begun_rename(from, to)?;
    if !has_begun {
        check(loaded, from, to)?;
        for name in [from, to] {
            local_output::recover(&ctx, root, name).await?;
        }
        if !has_output(&ctx, root, from).await? {
            bail!("there is no output of '{from}' in {root}");
        }
        check_apart(root, from, to)?;
        if has_output(&ctx, root, to).await? {
            if !replace {
                bail!(
                    "model '{to}' already has an output; `pqflow rename {from} {to} --replace` \
                     deletes that, with its snapshots, and gives it the one of '{from}'"
                );
            }
            commits.state().forget_output(to);
            commits.save(&ctx).await?;
            delete(&ctx, root, to).await?;
        }
        commits.state().begin_rename(from, to);
        // In object storage a command that overlaps this one fails from here on.
        commits.save(&ctx).await?;
    }
    let moving = || format!("renaming '{from}' to '{to}'; the same command finishes it");
    let moved = move_all(&ctx, root, from, to).await;
    moved.with_context(moving)?;
    commits.state().finish_rename(from, to);
    commits.save(&ctx).await?;
    events.send(Event::Renamed {
        from: from.to_string(),
        to: to.to_string(),
    });
    Ok(())
}

fn check(loaded: &Loaded, from: &str, to: &str) -> Result<()> {
    if loaded.dag().get(from).is_some() {
        bail!("'{from}' is still a model; give its file in models/ the new name first");
    }
    let model = loaded.dag().get(to);
    let model = model.with_context(|| format!("unknown model '{to}'"))?;
    if !model.has_output() {
        bail!("model '{to}' is a view and can't have an output");
    }
    Ok(())
}

/// Fail if both names lead to one output, as names that differ only in case do on some disks:
/// to clear the place of the new one would delete the rows to be moved.
fn check_apart(root: &Location, from: &str, to: &str) -> Result<()> {
    for (old, new) in outputs(root, from).iter().zip(outputs(root, to)) {
        let (Some(old), Some(new)) = (old.local_path(), new.local_path()) else {
            continue;
        };
        if old.exists() && new.exists() && old.canonicalize()? == new.canonicalize()? {
            bail!(
                "the outputs of '{from}' and '{to}' are the same one on this disk: {}",
                new.display()
            );
        }
    }
    Ok(())
}

/// The two places that the output of `name` can have: a directory and a file.
fn outputs(root: &Location, name: &str) -> [Location; 2] {
    [root.join(name), root.join(&format!("{name}.parquet"))]
}

/// Whether there is an output of `name`, whatever kind of model wrote it.
pub(crate) async fn has_output(ctx: &SessionContext, root: &Location, name: &str) -> Result<bool> {
    for output in outputs(root, name) {
        if output.exists(ctx).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The files and folders in `root` that are there of `name`, as paths below it.
pub(crate) async fn left_of(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
) -> Result<Vec<String>> {
    let [folder, file] = outputs(root, name);
    let (snapshots, bad) = (model_snapshots(root, name), quarantine_file(root, name));
    let base = format!("{}/", root.url().trim_end_matches('/'));
    let mut found = Vec::new();
    for (place, end) in [(folder, "/"), (file, ""), (snapshots, "/"), (bad, "")] {
        if place.exists(ctx).await? {
            let url = place.url();
            let path = url.strip_prefix(&base).unwrap_or(&url);
            found.push(format!("{path}{end}"));
        }
    }
    Ok(found)
}

/// Delete all that is in `root` of `name`.
pub(crate) async fn delete(ctx: &SessionContext, root: &Location, name: &str) -> Result<()> {
    for output in outputs(root, name) {
        output.remove(ctx).await?;
    }
    model_snapshots(root, name).remove(ctx).await?;
    quarantine_file(root, name).remove(ctx).await
}

/// Delete the keys of the rows that `name` has published.
pub(crate) async fn delete_keys(ctx: &SessionContext, root: &Location, name: &str) -> Result<()> {
    for file in published_dir(root).files(ctx).await? {
        let url = file.url();
        if target_of(url.rsplit('/').next().unwrap_or_default(), name).is_some() {
            file.remove(ctx).await?;
        }
    }
    Ok(())
}

async fn move_all(ctx: &SessionContext, root: &Location, from: &str, to: &str) -> Result<()> {
    let (old, new) = (model_snapshots(root, from), model_snapshots(root, to));
    match old.local_path() {
        Some(_) => rename_snapshots(ctx, &old, &new, (from, to)).await?,
        None => remote_snapshot::rename(ctx, &old, &new, (from, to)).await?,
    }
    let (old, new) = (quarantine_file(root, from), quarantine_file(root, to));
    move_over(ctx, &old, &new).await?;
    let keys = published_dir(root);
    for file in keys.files(ctx).await? {
        let url = file.url();
        let name = url.rsplit('/').next().unwrap_or_default();
        if let Some(target) = target_of(name, from) {
            let new = keys.join(&format!("{to}-{target}"));
            move_over(ctx, &keys.join(name), &new).await?;
        }
    }
    for (old, new) in outputs(root, from).iter().zip(outputs(root, to)) {
        move_over(ctx, old, &new).await?;
    }
    Ok(())
}

/// The end of a file name in `.published`, if it has the keys of `model`: names of models can
/// have a `-` too, so what follows has to be just the hash of a target.
fn target_of<'n>(file: &'n str, model: &str) -> Option<&'n str> {
    let end = file.strip_prefix(model)?.strip_prefix('-')?;
    let hash = end.strip_suffix(".parquet")?;
    let is_hash = hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit());
    is_hash.then_some(end)
}

/// Move the local snapshots of a model; the output in each has its name.
async fn rename_snapshots(
    ctx: &SessionContext,
    old: &Location,
    new: &Location,
    (from, to): (&str, &str),
) -> Result<()> {
    let Some(dir) = old.local_path().filter(|dir| dir.is_dir()) else {
        return Ok(());
    };
    let entries = std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))?;
    for entry in entries {
        let id = entry?.file_name().to_string_lossy().into_owned();
        let snapshot = old.join(&id);
        for (old, new) in outputs(&snapshot, from).iter().zip(outputs(&snapshot, to)) {
            move_over(ctx, old, &new).await?;
        }
        move_over(ctx, &snapshot, &new.join(&id)).await?;
    }
    old.remove(ctx).await
}

/// Move a file or a directory, if it is there. What is in the new place already, from a move
/// that was killed, stays.
async fn move_over(ctx: &SessionContext, old: &Location, new: &Location) -> Result<()> {
    if !old.exists(ctx).await? {
        return Ok(());
    }
    if let Some(path) = new.local_path() {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        }
        return old.rename_to(ctx, new).await;
    }
    let inside = objects(ctx, old).await?;
    if inside.is_empty() {
        return old.rename_to(ctx, new).await;
    }
    let pair = |path: &String| Ok((object(ctx, old, path)?.1, object(ctx, new, path)?.1));
    let copies: Vec<_> = inside
        .iter()
        .map(|(path, _)| pair(path))
        .collect::<Result<_>>()?;
    let (store, _) = old.store(ctx)?;
    object_copy::copy_all(&store, &copies, &Events::of(ctx)).await?;
    // Only once all are copied: what is left after a crash is copied again.
    old.remove(ctx).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_keys_of_a_model_with_a_longer_name_are_not_taken() {
        let keys = "orders-0123456789abcdef.parquet";
        assert_eq!(target_of(keys, "orders"), Some("0123456789abcdef.parquet"));
        let longer = "orders-eu-0123456789abcdef.parquet";
        assert_eq!(target_of(longer, "orders"), None);
        assert!(target_of(longer, "orders-eu").is_some());
    }
}
