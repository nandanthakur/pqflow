//! A column of dates or times as a filter: the rows of a time, and the newest one.

use crate::util::column_types::type_name;
use anyhow::{bail, Context, Result};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{Column, ScalarValue};
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::prelude::{cast, lit, DataFrame, Expr};

pub(crate) const DAY_MICROS: i64 = 24 * 60 * 60 * 1_000_000;

/// The newest date or time of `column` from `since`, if given, to `until`, in microseconds since
/// 1970. NULL if there is none. A text is read as a time.
pub(crate) async fn newest(
    rows: DataFrame,
    column: &str,
    since: Option<i64>,
    until: i64,
) -> Result<ScalarValue> {
    let data_type = type_of(&rows, column)?;
    let (time, first, last) = compared(column, &data_type, since.unwrap_or(until), until)?;
    let mut rows = rows.filter(time.clone().lt_eq(lit(last)))?;
    if since.is_some() {
        rows = rows.filter(time.clone().gt_eq(lit(first)))?;
    }
    let newest = rows.aggregate(vec![], vec![max(time)])?.collect().await?;
    let newest = newest.iter().find(|batch| batch.num_rows() > 0);
    let newest = newest.context("the query for its newest row gave none")?;
    Ok(ScalarValue::try_from_array(newest.column(0), 0)?)
}

/// The rows of `column` in the `length` before `newest`, which it gave, with that one and
/// without the other end. Returns that end too.
pub(crate) fn before(
    rows: DataFrame,
    column: &str,
    newest: &ScalarValue,
    length: i64,
) -> Result<(DataFrame, ScalarValue)> {
    let data_type = type_of(&rows, column)?;
    let since = micros_of(newest)?.saturating_sub(length);
    // A date is the start of its day, so the day that `since` is in counts as before it.
    let since = match data_type {
        DataType::Date32 => since.div_euclid(DAY_MICROS) * DAY_MICROS,
        _ => since,
    };
    let (time, since, _) = compared(column, &data_type, since, since)?;
    let within = time.clone().gt(lit(since.clone()));
    let rows = rows.filter(within.and(time.lt_eq(lit(newest.clone()))))?;
    Ok((rows, since))
}

fn type_of(rows: &DataFrame, column: &str) -> Result<DataType> {
    match rows.schema().field_with_unqualified_name(column) {
        Ok(field) => Ok(field.data_type().clone()),
        Err(_) => bail!("it has no column '{column}'"),
    }
}

fn micros_of(value: &ScalarValue) -> Result<i64> {
    let zone = match value.data_type() {
        DataType::Timestamp(_, zone) => zone,
        _ => None,
    };
    let time = value.cast_to(&DataType::Timestamp(TimeUnit::Microsecond, zone))?;
    match time.cast_to(&DataType::Int64)? {
        ScalarValue::Int64(Some(micros)) => Ok(micros),
        _ => bail!("its newest row has no time"),
    }
}

/// The column as a date or a time, and the first and the last one from `since` to `until`, in
/// microseconds. They have the type of the column, so that a server can filter by them.
fn compared(
    column: &str,
    data_type: &DataType,
    since: i64,
    until: i64,
) -> Result<(Expr, ScalarValue, ScalarValue)> {
    let expr = Expr::Column(Column::from_name(column));
    let micros = |at, zone| ScalarValue::TimestampMicrosecond(Some(at), zone);
    Ok(match data_type {
        DataType::Date32 => {
            // A date is the start of its day, so the day that `since` is in began too early.
            let day = since.div_euclid(DAY_MICROS) + i64::from(since.rem_euclid(DAY_MICROS) > 0);
            let date = |day| anyhow::Ok(ScalarValue::Date32(Some(i32::try_from(day)?)));
            (expr, date(day)?, date(until.div_euclid(DAY_MICROS))?)
        }
        DataType::Timestamp(_, zone) => (
            expr,
            micros(since, zone.clone()).cast_to(data_type)?,
            micros(until, zone.clone()).cast_to(data_type)?,
        ),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let zone = Some("UTC".into());
            let time = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
            let last = micros(until, zone.clone());
            (cast(expr, time), micros(since, zone), last)
        }
        other => bail!(
            "column '{column}' is {}; it must hold dates or times",
            type_name(other)
        ),
    })
}

/// A date or a time in seconds since 1970, UTC.
pub(crate) fn seconds(value: &ScalarValue) -> Result<ScalarValue> {
    let zone = match value.data_type() {
        DataType::Timestamp(_, zone) => zone,
        _ => None,
    };
    let time = value.cast_to(&DataType::Timestamp(TimeUnit::Second, zone))?;
    Ok(time.cast_to(&DataType::Int64)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_date_is_within_the_limit_when_its_start_is() {
        for (since, day) in [
            (0, 0),
            (1, 1),
            (DAY_MICROS, 1),
            (DAY_MICROS + 1, 2),
            (-1, 0),
        ] {
            let (_, first, last) = compared("d", &DataType::Date32, since, DAY_MICROS + 1).unwrap();
            assert_eq!(first, ScalarValue::Date32(Some(day)), "{since}");
            assert_eq!(last, ScalarValue::Date32(Some(1)));
        }
    }

    #[test]
    fn a_time_in_any_unit_and_zone_has_the_same_seconds() {
        let zone = || Some("+02:00".into());
        for value in [
            ScalarValue::Date32(Some(1)),
            ScalarValue::TimestampSecond(Some(86_400), None),
            ScalarValue::TimestampMillisecond(Some(86_400_999), zone()),
            ScalarValue::TimestampNanosecond(Some(86_400_000_000_000), None),
        ] {
            let read = seconds(&value).unwrap();
            assert_eq!(read, ScalarValue::Int64(Some(86_400)), "{value:?}");
        }
    }
}
