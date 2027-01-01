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
use crate::util::time_window::{self, seconds, DAY_MICROS};
use anyhow::{Context, Result};
use datafusion::common::ScalarValue;
use datafusion::prelude::SessionContext;
use std::collections::BTreeSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
    let now = i64::try_from(now.duration_since(UNIX_EPOCH)?.as_micros())?;
    let since = now.saturating_sub(i64::try_from(freshness.within.limit.as_micros())?);
    let until = now.saturating_add(DAY_MICROS);
    let newest = time_window::newest(table, column, Some(since), until).await?;
    let ScalarValue::Int64(Some(newest)) = seconds(&newest)? else {
        return Ok(FreshnessStatus::NoRow(column.clone()));
    };
    // A time in the next day counts as age zero, as that of a file in the future does.
    let age = u64::try_from(now / 1_000_000 - newest).unwrap_or(0);
    Ok(FreshnessStatus::Fresh(Duration::from_secs(age)))
}
