//! A directory output on a local disk: adding files to it and replacing it, so that a
//! run that fails or is killed in between loses no rows.
//!
//! Neither is one step on a disk, so what is under way has a name of its own next to the
//! output, and `recover` completes or undoes it before anything else touches the output:
//!
//! - `.<name>.append` holds files that are all written and only have to be moved in.
//!   Discarding them would lose rows: the next append starts at the newest row it finds,
//!   which may be one of those already moved.
//! - `.<name>.old` is the output while the new one takes its place. Alone it is put back;
//!   next to a new output it is of no use.

use crate::events::event::Events;
use crate::project::output_paths::{pending_append, replaced_output, staging_output};
use crate::storage::location::Location;
use anyhow::{Context, Result};
use datafusion::prelude::SessionContext;

/// Clear the staging of model `name`, finish an append and undo a replacement that did
/// not get to their end. In remote storage there is only staging.
pub(crate) async fn recover(ctx: &SessionContext, root: &Location, name: &str) -> Result<()> {
    let staging = staging_output(root, name);
    staging.remove(ctx).await?;
    if root.local_path().is_none() {
        return Ok(());
    }
    let (out, old) = (root.join(name), replaced_output(root, name));
    if old.exists(ctx).await? {
        if out.exists(ctx).await? {
            discard(ctx, &old, &staging).await?;
        } else {
            old.rename_to(ctx, &out).await?;
        }
    }
    finish_append(ctx, root, name).await
}

/// Move the files in `staged`, if there are any, into the output of model `name`.
pub(crate) async fn append(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    staged: &Location,
) -> Result<()> {
    if !staged.exists(ctx).await? {
        return Ok(());
    }
    staged.rename_to(ctx, &pending_append(root, name)).await?;
    finish_append(ctx, root, name).await
}

async fn finish_append(ctx: &SessionContext, root: &Location, name: &str) -> Result<()> {
    let (out, pending) = (root.join(name), pending_append(root, name));
    // The output was deleted to build it again: these few rows would pass for all of it.
    if !out.exists(ctx).await? {
        return pending.remove(ctx).await;
    }
    pending.move_into(ctx, &out).await.with_context(|| {
        format!("adding rows to model '{name}'; its next run finishes this from {pending}")
    })
}

/// Put `staged` in place of the output of model `name`, and move the old one to `keep`,
/// a path in a snapshot, if given. A failure leaves the old output in place and `staged`
/// where it was.
pub(crate) async fn replace(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    staged: &Location,
    keep: Option<&Location>,
) -> Result<()> {
    let (out, old) = (root.join(name), replaced_output(root, name));
    out.rename_to(ctx, &old).await?;
    if let Err(e) = staged.rename_to(ctx, &out).await {
        return Err(undone(e, old.rename_to(ctx, &out).await));
    }
    let Some(keep) = keep else {
        // The new output is in place, so the run goes on; the model's next run tries again.
        if let Err(e) = discard(ctx, &old, staged).await {
            Events::of(ctx).warn(format!(
                "could not delete the old output of model '{name}': {e:#}"
            ));
        }
        return Ok(());
    };
    if let Err(e) = move_to_keep(ctx, &old, keep).await {
        let undo = async {
            out.rename_to(ctx, staged).await?;
            old.rename_to(ctx, &out).await
        };
        return Err(undone(e, undo.await));
    }
    Ok(())
}

/// Move `from` to `to` in a snapshot, whose directory is made just before: one left empty
/// by a run that was killed would pass for a snapshot.
pub(crate) async fn move_to_keep(
    ctx: &SessionContext,
    from: &Location,
    to: &Location,
) -> Result<()> {
    if let Some(dir) = to
        .local_path()
        .with_context(|| format!("{to} is not a local path"))?
        .parent()
    {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    from.rename_to(ctx, to).await
}

/// Delete `old` as `staging`, a name nothing reads: one deleted halfway under its own
/// name could be put back as the output.
async fn discard(ctx: &SessionContext, old: &Location, staging: &Location) -> Result<()> {
    old.rename_to(ctx, staging).await?;
    staging.remove(ctx).await
}

fn undone(e: anyhow::Error, undo: Result<()>) -> anyhow::Error {
    match undo {
        Ok(()) => e,
        Err(c) => e.context(format!("and could not put the old output back: {c:#}")),
    }
}
