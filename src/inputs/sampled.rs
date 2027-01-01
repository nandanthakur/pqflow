//! `run --sample`: of a source only the rows of its last days.
//!
//! They are counted from its newest row and not from today, as the data that somebody tries a
//! model with is often a copy of last month. The filter is a part of the source's table, so a
//! database does it itself, and of Parquet files only the parts that can have such rows are read.
//!
//! The column is the one that the source names, or else its only one of dates or times. A source
//! without one, such as a list of shops, is read whole, and so is one that says so.

use crate::events::event::{Event, Events};
use crate::project::config::{Freshness, SampleBy, Source};
use crate::util::time_window::{before, newest, DAY_MICROS};
use anyhow::Result;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::prelude::{DataFrame, SessionContext};
use std::time::{SystemTime, UNIX_EPOCH};

/// Put the last `length` of the source `name`, which `ctx` has whole, in its place.
pub(super) async fn keep_last(
    ctx: &SessionContext,
    name: &str,
    source: &Source,
    length: &Freshness,
) -> Result<()> {
    let rows = ctx.table(name).await?;
    let sampled = |column: Option<String>, after: Option<String>, why: Option<&str>| {
        Events::of(ctx).send(Event::Sampled {
            source: name.to_string(),
            column,
            after,
            why: why.map(str::to_string),
        });
    };
    let column = match column(source, &rows) {
        Ok(column) => column,
        Err(why) => {
            sampled(None, None, Some(why));
            return Ok(());
        }
    };
    let length = i64::try_from(length.limit.as_micros())?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
    let now = i64::try_from(now.as_micros())?;
    // A later time is a placeholder, such as 9999-12-31.
    let until = now.saturating_add(DAY_MICROS);
    // Where there are rows of these days, a server doesn't have to look at all the others.
    let mut last = newest(
        rows.clone(),
        &column,
        Some(now.saturating_sub(length)),
        until,
    )
    .await?;
    if last.is_null() {
        last = newest(rows.clone(), &column, None, until).await?;
    }
    if last.is_null() {
        sampled(Some(column), None, Some("no row has a time in it"));
        return Ok(());
    }
    let (rows, after) = before(rows, &column, &last, length)?;
    ctx.deregister_table(name)?;
    ctx.register_table(name, rows.into_view())?;
    let after = match after.cast_to(&DataType::Utf8)? {
        ScalarValue::Utf8(text) => text,
        _ => None,
    };
    sampled(Some(column), after, None);
    Ok(())
}

/// The column to go by, or why there is none.
fn column(source: &Source, rows: &DataFrame) -> Result<String, &'static str> {
    let (sample_by, freshness) = match source {
        Source::File(file) => (&file.sample_by, None),
        Source::Connector(connector) => (&connector.sample_by, connector.freshness.as_ref()),
    };
    match (sample_by, freshness) {
        (Some(SampleBy::All), _) => return Err("its sample_by is false"),
        (Some(SampleBy::Column(column)), _) => return Ok(column.clone()),
        (None, Some(freshness)) => return Ok(freshness.column.clone()),
        (None, None) => {}
    }
    let is_time = |t: &DataType| matches!(t, DataType::Date32 | DataType::Timestamp(..));
    let fields = rows.schema().fields().iter();
    let mut times = fields.filter(|field| is_time(field.data_type()));
    match (times.next(), times.next()) {
        (Some(only), None) => Ok(only.name().clone()),
        (None, _) => Err("it has no column of dates or times"),
        (Some(_), Some(_)) => {
            Err("it has several columns of dates or times; name one with sample_by")
        }
    }
}
