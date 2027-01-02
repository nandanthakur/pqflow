//! `format` of a column: dates, times and numbers that aren't written as a CSV file usually has
//! them, such as `31.12.2026` and `1.234,56`.
//!
//! The column is read as text, and the source is a view that converts it. So nothing is held in
//! memory for it, and the other columns are read as ever.
//!
//! Tests: `tests/it/written_values.rs`.

use crate::project::config::{FileSource, Written};
use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::cast as arrow_cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{exec_err, Column};
use datafusion::error::Result;
use datafusion::functions::datetime::expr_fn::{to_date, to_timestamp_micros};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::*;
use std::sync::Arc;

/// Put a view that converts the columns with a `format` in the place of the table `name`.
pub(super) async fn convert(ctx: &SessionContext, name: &str, source: &FileSource) -> Result<()> {
    if source.formats.is_empty() {
        return Ok(());
    }
    let table = ctx.table_provider(name).await?;
    let rows = ctx.read_table(table)?;
    let fields = rows.schema().fields().iter();
    let columns = fields.map(|field| {
        let column = Expr::Column(Column::new_unqualified(field.name()));
        let Some((data_type, written)) = source.formats.get(field.name()) else {
            return column;
        };
        let value = match written {
            Written::Time(format) => {
                let text = nullif(btrim(vec![column]), lit(""));
                match data_type {
                    DataType::Date32 => to_date(vec![text, lit(format)]),
                    _ => to_timestamp_micros(vec![text, lit(format)]),
                }
            }
            Written::Number { .. } => {
                ScalarUDF::new_from_impl(Plain::of(field.name(), written)).call(vec![column])
            }
        };
        cast(value, data_type.clone()).alias(field.name())
    });
    let columns: Vec<Expr> = columns.collect();
    let view = rows.select(columns)?.into_view();
    ctx.deregister_table(name)?;
    ctx.register_table(name, view)?;
    Ok(())
}

/// The text of a number as every type of number is read from: `1234.56`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Plain {
    signature: Signature,
    column: String,
    written: Written,
}

impl Plain {
    fn of(column: &str, written: &Written) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            column: column.to_string(),
            written: written.clone(),
        }
    }
}

impl ScalarUDFImpl for Plain {
    fn name(&self) -> &str {
        "plain_number"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let texts = args.args[0].to_array(args.number_rows)?;
        let texts = arrow_cast(&texts, &DataType::Utf8)?;
        let plain = |text: Option<&str>| {
            let Some(text) = text.map(str::trim).filter(|text| !text.is_empty()) else {
                return Ok(None);
            };
            match self.written.plain(text) {
                Some(plain) => Ok(Some(plain)),
                None => exec_err!(
                    "'{text}' in column '{}' is not written like {}",
                    self.column,
                    self.written.text()
                ),
            }
        };
        let plain = texts.as_string::<i32>().iter().map(plain);
        let plain: StringArray = plain.collect::<Result<_>>()?;
        Ok(ColumnarValue::Array(Arc::new(plain) as ArrayRef))
    }
}
