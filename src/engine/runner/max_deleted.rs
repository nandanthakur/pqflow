//! `max_deleted`: a run that would delete more than that fails before it changes the output.
//!
//! Only rows count that go because the SELECT doesn't have them any more, as half a delivery looks
//! the same: with `delete_missing`, `lookback` and `refresh`. A row that meets `delete_when` or
//! `erase_when` was delivered. The share is of the rows that the run compares with the SELECT: the
//! whole output, the versions that are valid, or the partitions of the window.

use crate::project::dag::Model;
use anyhow::{bail, Result};

/// Fail if `deleted` of the `compared` rows are more than the model accepts. `way_out` says what to
/// do when they are right.
pub(super) fn check(model: &Model, deleted: usize, compared: usize, way_out: &str) -> Result<()> {
    let name = &model.name;
    match model.max_deleted {
        Some(max) if !max.allows(deleted as u64, compared as u64) => bail!(
            "{deleted} of {compared} rows of model '{name}' would be deleted, as its SELECT doesn't \
             have them any more: more than max_deleted = {} allows; its output is as it was \
             before. If that is right, {way_out}",
            max.text()
        ),
        _ => Ok(()),
    }
}

/// The way out of a model with `delete_missing`.
pub(super) fn full_refresh(model: &Model) -> String {
    format!(
        "{}run `pqflow run --select {} --full-refresh`",
        model.before_full_refresh(),
        model.name
    )
}
