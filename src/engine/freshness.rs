//! The freshness of a source that has no file: `freshness = { column, within }` of a connector.
//! Such a source is fresh when a row's date or time in that column is within the limit.
//!
//! Only the rows within the limit are asked for, so that a server that can filter them doesn't
//! send a whole table. When there are none, how old the newest row is stays unknown.
//!
//! A time in the future is a clock or a zone that is ahead, up to a day. A later one is a
//! placeholder, such as 9999-12-31, which would make a source fresh forever: it is ignored.

use crate::engine::checks::{FreshnessOutcome, FreshnessStatus};
use crate::engine::query::Reader;
use crate::project::config::ColumnFreshness;
use crate::util::column_types::type_name;
use anyhow::{bail, Context, Result};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{Column, ScalarValue};
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::prelude::{cast, lit, Expr, SessionContext};
use std::collections::BTreeSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const DAY_MICROS: i64 = 24 * 60 * 60 * 1_000_000;

/// Check every connector that sets `freshness`, against one `now`. A source that can't be read is
/// an error, not a failure.
pub(crate) async fn run(reader: &mut Reader<'_>, now: SystemTime) -> Result<Vec<FreshnessOutcome>> {
    let work = reader.work;
    let checked: Vec<_> = work
        .config()
        .sources
        .iter()
        .filter_map(|(name, source)| Some((name, source.connector()?.freshness.as_ref()?)))
        .collect();
    if checked.is_empty() {
        return Ok(Vec::new());
    }
    let tables: BTreeSet<String> = checked.iter().map(|(name, _)| (*name).clone()).collect();
    let ctx = reader.context(&tables).await?;
    let mut outcomes = Vec::with_capacity(checked.len());
    for (name, freshness) in checked {
        let status = status(&ctx, name, freshness, now)
            .await
            .with_context(|| format!("freshness of source '{name}'"))?;
        outcomes.push(FreshnessOutcome {
            source: name.clone(),
            limit: freshness.within.clone(),
            status,
        });
    }
    Ok(outcomes)
}

async fn status(
    ctx: &SessionContext,
    source: &str,
    freshness: &ColumnFreshness,
    now: SystemTime,
) -> Result<FreshnessStatus> {
    let column = &freshness.column;
    let table = ctx.table(source).await?;
    let Ok(field) = table.schema().field_with_unqualified_name(column) else {
        bail!("it has no column '{column}'");
    };
    let now = i64::try_from(now.duration_since(UNIX_EPOCH)?.as_micros())?;
    let since = now.saturating_sub(i64::try_from(freshness.within.limit.as_micros())?);
    let until = now.saturating_add(DAY_MICROS);
    let (time, first, last) = compared(column, field.data_type(), since, until)?;
    let newest = table
        .filter(time.clone().gt_eq(lit(first)))?
        .filter(time.clone().lt_eq(lit(last)))?
        .aggregate(vec![], vec![max(time)])?
        .collect()
        .await?;
    let newest = newest.iter().find(|batch| batch.num_rows() > 0);
    let newest = newest.context("the query for its newest row gave none")?;
    let newest = ScalarValue::try_from_array(newest.column(0), 0)?;
    let ScalarValue::Int64(Some(newest)) = seconds(&newest)? else {
        return Ok(FreshnessStatus::NoRow(column.clone()));
    };
    // A time in the next day counts as age zero, as that of a file in the future does.
    let age = u64::try_from(now / 1_000_000 - newest).unwrap_or(0);
    Ok(FreshnessStatus::Fresh(Duration::from_secs(age)))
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
fn seconds(value: &ScalarValue) -> Result<ScalarValue> {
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
