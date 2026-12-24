//! Quoted names, literals and filters for the SQL and expressions pqflow builds.

use datafusion::common::ScalarValue;
use datafusion::prelude::{ident, lit, Expr};

pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// The rows of `column` past `watermark`, the largest value in the output
/// (`inclusive` keeps the rows at it). A NULL watermark means the output has
/// no timestamps yet, so any non-NULL one is new.
pub(crate) fn newer_than(column: &str, watermark: ScalarValue, inclusive: bool) -> Expr {
    let column = ident(column);
    match (watermark.is_null(), inclusive) {
        (true, _) => column.is_not_null(),
        (false, true) => column.gt_eq(lit(watermark)),
        (false, false) => column.gt(lit(watermark)),
    }
}
