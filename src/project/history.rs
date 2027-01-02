//! The columns that pqflow adds to a model's SELECT.
//!
//! The output of a model with `keep_history` has every version of a row, each valid from its own
//! `updated_at` until that of the next one. That of a model without an `updated_at` has the time
//! at which a run first saw the row as it is. Whatever needs the columns of the output, and not
//! of the SELECT, asks here; `engine/runner/history` and `engine/runner/by_value` fill them in.

use crate::project::dag::Model;
use crate::project::settings::{Materialization, CHANGED_AT, VALID_FROM, VALID_TO};
use anyhow::{bail, Result};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::functions::expr_fn::nullif;
use datafusion::prelude::{cast, ident, lit, DataFrame};
use std::borrow::Cow;

/// `select`, a model's SELECT, with the columns that its output has besides. Each row is taken
/// for a current version.
pub(crate) fn with_versions(model: &Model, select: DataFrame) -> Result<DataFrame> {
    let select = with_changed_at(model, select)?;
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

pub(crate) fn changed_at_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn with_changed_at(model: &Model, select: DataFrame) -> Result<DataFrame> {
    if !model.by_value {
        return Ok(select);
    }
    if select.schema().has_column_with_unqualified_name(CHANGED_AT) {
        bail!(
            "model '{}' has a column named '{CHANGED_AT}', which pqflow adds to a model with \
             unique_key and no updated_at; rename it, or set updated_at={CHANGED_AT} if it says \
             when a row changed",
            model.name
        );
    }
    let no_time = cast(lit(ScalarValue::Null), changed_at_type());
    Ok(select.with_column(CHANGED_AT, no_time)?)
}

/// The columns that identify a row of the output, for a destination.
pub(crate) fn output_key(model: &Model) -> Cow<'_, [String]> {
    if !model.keep_history {
        return Cow::Borrowed(&model.unique_key);
    }
    let from = VALID_FROM.to_string();
    Cow::Owned(model.unique_key.iter().cloned().chain([from]).collect())
}
