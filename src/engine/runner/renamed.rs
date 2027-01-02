//! A model that starts empty because it has another name than before. For a table that is no
//! loss, as it is built from its sources. One that keeps a history, or that has
//! `full_refresh = false`, had rows that its source may not have any more.

use crate::outputs::output::Output;
use crate::outputs::rename::has_output;
use crate::outputs::state::{Likeness, State};
use crate::storage::location::Location;
use anyhow::Result;
use datafusion::prelude::SessionContext;

/// What the run is doing that finds the earlier output.
#[derive(Clone, Copy)]
pub(crate) enum During<'a> {
    Run,
    DryRun,
    /// A run that reads outputs of this folder, where the earlier one is. Only the project that
    /// writes there can rename it.
    Defer(&'a str),
}

/// The warning about the outputs in `root` that `output`, which a run is going to build, may have
/// lost.
pub(crate) async fn warning(
    ctx: &SessionContext,
    root: &Location,
    earlier: Vec<(String, Likeness)>,
    output: &Output<'_>,
    during: During<'_>,
) -> Result<Option<String>> {
    if earlier.is_empty() || output.is_built(ctx).await? {
        return Ok(None);
    }
    let new = &output.model.name;
    let mut found = Vec::new();
    for (old, likeness) in earlier {
        if has_output(ctx, root, &old).await? {
            let what = match likeness {
                Likeness::SameSql => "had the same SQL",
                Likeness::HasHistory => "has a history",
                Likeness::Unknown => "may have a history",
            };
            let (place, rename) = (during.place(), during.rename(&old, new));
            found.push(format!(
                "the output of '{old}' is still {place}, which {what} and is no model any more. \
                 If '{new}' is its new name, {rename}"
            ));
        }
    }
    Ok((!found.is_empty()).then(|| {
        let found = found.join("; ");
        format!("model '{new}' starts empty, but {found}")
    }))
}

impl During<'_> {
    fn place(self) -> String {
        match self {
            Self::Run | Self::DryRun => "there".to_string(),
            Self::Defer(from) => format!("in {from}"),
        }
    }

    fn rename(self, old: &str, new: &str) -> String {
        match self {
            Self::DryRun => format!("`pqflow rename {old} {new}` brings back its rows"),
            // By the time somebody reads it, the run has given the model an output of its own.
            Self::Run => format!("`pqflow rename {old} {new} --replace` brings back its rows"),
            Self::Defer(from) => format!(
                "run `pqflow rename {old} {new}` first, with {from} as the output_dir, and then \
                 try the change"
            ),
        }
    }
}

/// The outputs to look for before `output` is built. Empty for a model that loses nothing.
pub(crate) fn earlier_names(state: &State, output: &Output<'_>) -> Vec<(String, Likeness)> {
    let model = output.model;
    match model.keep_history || !model.full_refresh {
        true => state.earlier_names(model),
        false => Vec::new(),
    }
}
