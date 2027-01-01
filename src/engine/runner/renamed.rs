//! A model that starts empty because it has another name than before. For a table that is no
//! loss, as it is built from its sources. One that keeps a history, or that has
//! `full_refresh = false`, had rows that its source may not have any more.

use crate::outputs::output::Output;
use crate::outputs::rename::has_output;
use crate::outputs::state::{Likeness, State};
use crate::storage::location::Location;
use anyhow::Result;
use datafusion::prelude::SessionContext;

/// The warning about the outputs that `output`, which a run is going to build, may have lost.
/// `is_planned` says that it isn't built now.
pub(super) async fn warning(
    ctx: &SessionContext,
    root: &Location,
    earlier: Vec<(String, Likeness)>,
    output: &Output<'_>,
    is_planned: bool,
) -> Result<Option<String>> {
    if earlier.is_empty() || output.is_built(ctx).await? {
        return Ok(None);
    }
    let new = &output.model.name;
    // By the time somebody reads it, the run has given the model an output of its own.
    let replace = if is_planned { "" } else { " --replace" };
    let mut found = Vec::new();
    for (old, likeness) in earlier {
        if has_output(ctx, root, &old).await? {
            let what = match likeness {
                Likeness::SameSql => "had the same SQL",
                Likeness::HasHistory => "has a history",
                Likeness::Unknown => "may have a history",
            };
            found.push(format!(
                "the output of '{old}' is still there, which {what} and is no model any more. \
                 If '{new}' is its new name, `pqflow rename {old} {new}{replace}` brings back \
                 its rows"
            ));
        }
    }
    Ok((!found.is_empty()).then(|| {
        let found = found.join("; ");
        format!("model '{new}' starts empty, but {found}")
    }))
}

/// The outputs to look for before `output` is built. Empty for a model that loses nothing.
pub(super) fn earlier_names(state: &State, output: &Output<'_>) -> Vec<(String, Likeness)> {
    let model = output.model;
    match model.keep_history || !model.full_refresh {
        true => state.earlier_names(model),
        false => Vec::new(),
    }
}
