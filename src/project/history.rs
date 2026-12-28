//! `keep_history`: the two columns that pqflow adds to such a model's SELECT.
//!
//! Its output has every version of a row, each valid from its own `updated_at` until that of the
//! next one. Whatever needs the columns of the output, and not of the SELECT, asks here;
//! `engine/runner/history` fills them in.

use crate::project::dag::Model;
use crate::project::settings::Materialization;
use anyhow::{bail, Result};
use datafusion::functions::expr_fn::nullif;
use datafusion::prelude::{ident, DataFrame};
use std::borrow::Cow;

pub(crate) const VALID_FROM: &str = "valid_from";
/// NULL in the current version of a row.
pub(crate) const VALID_TO: &str = "valid_to";

/// `select`, a model's SELECT, with the columns that its output has besides. Each row is taken
/// for a current version.
pub(crate) fn with_versions(model: &Model, select: DataFrame) -> Result<DataFrame> {
    let (true, Materialization::Incremental { updated_at }) =
        (model.keep_history, &model.materialization)
    else {
        return Ok(select);
    };
    for column in [VALID_FROM, VALID_TO] {
        if select.schema().has_column_with_unqualified_name(column) {
            bail!(
                "model '{}' has a column named '{column}', which keep_history adds; rename it",
                model.name
            );
        }
    }
    let time = ident(updated_at);
    // Not a bare NULL, so the column has a type, and the lineage says where its values are from.
    let no_time = nullif(time.clone(), time.clone());
    Ok(select
        .with_column(VALID_FROM, time)?
        .with_column(VALID_TO, no_time)?)
}

/// The columns that identify a row of the output, for a destination.
pub(crate) fn output_key(model: &Model) -> Cow<'_, [String]> {
    if !model.keep_history {
        return Cow::Borrowed(&model.unique_key);
    }
    let from = VALID_FROM.to_string();
    Cow::Owned(model.unique_key.iter().cloned().chain([from]).collect())
}
