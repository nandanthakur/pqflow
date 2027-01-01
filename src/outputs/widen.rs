//! `on_schema_change = "widen"`: a column of an incremental model whose type grows.
//!
//! The new rows and the output get the type that holds the values of both, but only where no
//! value can change: a whole number becomes a longer one, a DECIMAL that holds it, or a DOUBLE
//! while it is at most 2^53. Any other change fails, as without the setting.
//!
//! Parquet files of one table need one type for a column, so the output is written again when its
//! type grows, as `compact` does, before the rows of the run are added. It has the same rows
//! then, so a crash in between loses nothing.

use crate::outputs::executed_plans::Plans;
use crate::outputs::output::Output;
use crate::outputs::output_write::OutputWrite;
use crate::outputs::parquet_write::one_writer;
use crate::outputs::write_checks::{check_grown_schema, check_parquet_columns, Grown};
use crate::project::config::OnSchemaChange;
use crate::util::column_types::portable_type;
use anyhow::{Context, Result};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::common::{exec_err, plan_err};
use datafusion::logical_expr::{create_udf, ColumnarValue, Volatility};
use datafusion::prelude::*;
use std::sync::Arc;

/// Up to here a DOUBLE has every whole number.
const EXACT: i64 = 1 << 53;

/// The most digits that a DECIMAL has.
const MOST_DIGITS: u8 = 38;

/// `new`, the rows of a run, in the types that hold them and the output. With the columns of the
/// output that have to grow for them, none without the setting.
pub(crate) async fn fitted(
    ctx: &SessionContext,
    output: &Output<'_>,
    new: DataFrame,
) -> Result<(DataFrame, Grown)> {
    let model = output.model;
    if model.on_schema_change != OnSchemaChange::Widen {
        return Ok((new, Grown::new()));
    }
    let old = output
        .read(ctx)
        .await
        .with_context(|| format!("reading the schema of model '{}'", model.name))?;
    let mut grown = Grown::new();
    let mut columns = Vec::new();
    for field in new.schema().fields() {
        let (name, new_type) = (field.name(), portable_type(field.data_type()));
        let old_type = match old.schema().field_with_name(None, name) {
            Ok(old) if !model.partition_by.contains(name) => old.data_type(),
            _ => &new_type,
        };
        let both = match joint(old_type, &new_type) {
            Some(both) if old_type != &new_type && is_exact(&old, name, &both).await? => both,
            _ => {
                columns.push(ident(name));
                continue;
            }
        };
        let fitted = match is_long(&new_type) && both == DataType::Float64 {
            true => exact_double(name, ident(name)),
            false => cast(ident(name), both.clone()),
        };
        columns.push(fitted.alias(name));
        if &both != old_type {
            grown.insert(name.clone(), both);
        }
    }
    let new = new.select(columns)?;
    // Everything that stops the model does so before its output is written again.
    check_grown_schema(ctx, output, &new, &grown).await?;
    check_parquet_columns(model, &new)?;
    Ok((new, grown))
}

/// Write the whole output again with the columns `grown` in their new types.
pub(crate) async fn grow(
    ctx: &SessionContext,
    write: &OutputWrite<'_>,
    grown: &Grown,
) -> Result<()> {
    let model = write.output.model;
    let old = write.output.read(ctx).await?;
    let columns: Vec<Expr> = old
        .schema()
        .fields()
        .iter()
        .map(|field| match grown.get(field.name()) {
            Some(to) => cast(ident(field.name()), to.clone()).alias(field.name()),
            None => ident(field.name()),
        })
        .collect();
    let mut rows = old.select(columns)?;
    if model.target_rows_per_file.is_none() && model.partition_by.is_empty() {
        rows = one_writer(rows)?;
    }
    let written = async {
        write.stage_whole(rows, &Plans::default()).await?;
        // The rows are the same, so the old files are no snapshot.
        write.replace(0).await
    };
    match written.await {
        Ok(()) => Ok(()),
        Err(e) => {
            let names: Vec<&str> = grown.keys().map(String::as_str).collect();
            let e = e.context(format!(
                "writing the output of model '{}' again with a wider type for {}",
                model.name,
                names.join(", ")
            ));
            Err(write.discard(e).await)
        }
    }
}

/// The type that holds every value of `old` and `new`, if there is one. A DOUBLE holds only the
/// whole numbers up to `EXACT`.
fn joint(old: &DataType, new: &DataType) -> Option<DataType> {
    use DataType::{Float32, Float64};
    let is_float = |t: &DataType| matches!(t, Float32 | Float64);
    if old == new {
        return Some(old.clone());
    }
    if is_float(old) || is_float(new) {
        let held = |t: &DataType| is_float(t) || t.is_integer();
        return (held(old) && held(new)).then_some(Float64);
    }
    if old.is_integer() && new.is_integer() {
        return Some(joint_integer(old, new));
    }
    let (old_whole, old_scale) = digits(old)?;
    let (new_whole, new_scale) = digits(new)?;
    let scale = old_scale.max(new_scale);
    let precision = old_whole.max(new_whole) + scale;
    let fits = precision <= MOST_DIGITS;
    fits.then_some(DataType::Decimal128(precision, i8::try_from(scale).ok()?))
}

/// The integer that holds `a` and `b`, or the DECIMAL for a BIGINT and one without a sign.
fn joint_integer(a: &DataType, b: &DataType) -> DataType {
    let bits = |t: &DataType| t.primitive_width().unwrap_or(8) * 8;
    if a.is_signed_integer() == b.is_signed_integer() {
        return if bits(a) >= bits(b) { a } else { b }.clone();
    }
    let (signed, unsigned) = match a.is_signed_integer() {
        true => (a, b),
        false => (b, a),
    };
    // One bit is the sign.
    match bits(signed).max(bits(unsigned) * 2) {
        16 => DataType::Int16,
        32 => DataType::Int32,
        64 => DataType::Int64,
        _ => DataType::Decimal128(20, 0),
    }
}

/// The most digits that a value of `t` has before its point, and after it.
fn digits(t: &DataType) -> Option<(u8, u8)> {
    Some(match t {
        DataType::Int8 | DataType::UInt8 => (3, 0),
        DataType::Int16 | DataType::UInt16 => (5, 0),
        DataType::Int32 | DataType::UInt32 => (10, 0),
        DataType::Int64 => (19, 0),
        DataType::UInt64 => (20, 0),
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => {
            let scale = u8::try_from(*s).ok()?;
            (p.checked_sub(scale)?, scale)
        }
        _ => return None,
    })
}

/// Whether a cast of the column `name` of `rows` to `to` keeps every value.
async fn is_exact(rows: &DataFrame, name: &str, to: &DataType) -> Result<bool> {
    let field = rows.schema().field_with_name(None, name)?;
    if !is_long(field.data_type()) || to != &DataType::Float64 {
        return Ok(true);
    }
    // In a DECIMAL, as the two types of 64 bits have no other one in common.
    let limit = cast(lit(EXACT), DataType::Decimal128(20, 0));
    let value = cast(ident(name), DataType::Decimal128(20, 0));
    let too_long = value
        .clone()
        .gt(limit.clone())
        .or(value.lt(Expr::Negative(Box::new(limit))));
    let found = rows.clone().filter(too_long)?.limit(0, Some(1))?;
    Ok(found.count().await? == 0)
}

fn is_long(t: &DataType) -> bool {
    matches!(t, DataType::Int64 | DataType::UInt64)
}

/// The whole numbers of `value`, the new rows' column `name`, as DOUBLE. One that DOUBLE doesn't
/// have fails the query: to look for it first would run the query twice.
fn exact_double(name: &str, value: Expr) -> Expr {
    let column = name.to_string();
    let convert = move |args: &[ColumnarValue]| {
        let [value] = args else {
            return plan_err!("exact_double takes one value");
        };
        if let ColumnarValue::Array(values) = value {
            let values = values.as_primitive::<Int64Type>();
            let is_held = |v: &i64| (-EXACT..=EXACT).contains(v);
            if let Some(value) = values.iter().flatten().find(|v| !is_held(v)) {
                return exec_err!(
                    "column '{column}' has the number {value}, and its type in the output, \
                     DOUBLE, has whole numbers only up to {EXACT}; cast it in the SELECT"
                );
            }
        }
        value.cast_to(&DataType::Float64, None)
    };
    let convert = create_udf(
        "exact_double",
        vec![DataType::Int64],
        DataType::Float64,
        Volatility::Immutable,
        Arc::new(convert),
    );
    convert.call(vec![cast(value, DataType::Int64)])
}

#[cfg(test)]
mod tests {
    use super::*;
    use DataType::{
        Date32, Decimal128, Float32, Float64, Int16, Int32, Int64, UInt32, UInt64, UInt8, Utf8,
    };

    #[test]
    fn two_types_have_the_shortest_one_that_holds_both() {
        for (a, b, both) in [
            (Int32, Int64, Some(Int64)),
            (UInt8, Int16, Some(Int16)),
            (UInt32, Int32, Some(Int64)),
            (UInt64, Int64, Some(Decimal128(20, 0))),
            (Float32, Float64, Some(Float64)),
            (Int64, Float64, Some(Float64)),
            (Int32, Float32, Some(Float64)),
            (Int64, Decimal128(10, 2), Some(Decimal128(21, 2))),
            (Decimal128(10, 2), Decimal128(8, 4), Some(Decimal128(12, 4))),
            (Decimal128(38, 0), Decimal128(38, 2), None),
            (Decimal128(10, 2), Float64, None),
            (Int64, Utf8, None),
            (Date32, Int32, None),
        ] {
            assert_eq!(joint(&a, &b), both, "{a} and {b}");
            assert_eq!(joint(&b, &a), both, "{b} and {a}");
        }
    }
}
