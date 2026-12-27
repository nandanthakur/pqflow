//! The columns of JSON rows, in an order that every build agrees on.
//!
//! DataFusion takes a row's columns in the order `serde_json` keeps an object's
//! keys: by name, unless something in the build turns on its `preserve_order`,
//! as the `substrait` feature does. Then they come in the order of the file, so
//! the same project would write its columns differently from one build to the
//! next. The schema is therefore inferred here, as DataFusion does it, but from
//! rows whose keys are sorted first.

use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::reader::infer_json_schema_from_iterator;
use serde_json::Value;

pub(crate) fn infer(
    rows: impl Iterator<Item = Result<Value, ArrowError>>,
) -> Result<Schema, ArrowError> {
    infer_json_schema_from_iterator(rows.map(|row| {
        row.map(|mut row| {
            row.sort_all_objects();
            row
        })
    }))
}
