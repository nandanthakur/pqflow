//! Keeps a sample (`run --sample`) and whole outputs in folders of their own. The run state of a
//! sample says so, from before the first output is written: an ordinary run would take its
//! outputs for up to date, add to them, and publish them.

use crate::inputs::work::Work;
use crate::outputs::output::Output;
use crate::outputs::state::State;
use crate::project::dag::Model;
use anyhow::{bail, Result};
use datafusion::prelude::SessionContext;

/// Check that a run can go on from `state`, and have that say what the run makes.
pub(super) async fn check(ctx: &SessionContext, work: &Work<'_>, state: &mut State) -> Result<()> {
    state.check_no_rename()?;
    let dir = &work.config().output_dir;
    match (work.sample(), &state.sample) {
        (None, None) => {}
        (None, Some(length)) => bail!(
            "output_dir '{dir}' has a sample of {length}, made by `run --sample`; set output_dir to \
             another folder, or delete this one"
        ),
        (Some(length), Some(_)) => state.sample = Some(length.text.clone()),
        (Some(length), None) => {
            if let Some(model) = first_built(ctx, work, state).await? {
                bail!(
                    "output_dir '{dir}' has outputs that are no sample, such as that of \
                     '{}'; set output_dir to a folder of its own for --sample",
                    model.name
                );
            }
            state.sample = Some(length.text.clone());
        }
    }
    Ok(())
}

async fn first_built<'a>(
    ctx: &SessionContext,
    work: &'a Work<'_>,
    state: &State,
) -> Result<Option<&'a Model>> {
    for model in work.dag().models().iter().filter(|m| m.has_output()) {
        if Output::saved(work, state, model)?.is_built(ctx).await? {
            return Ok(Some(model));
        }
    }
    Ok(None)
}
