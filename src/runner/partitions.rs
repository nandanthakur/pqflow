//! `lookback` and `refresh` models: rewriting only the date partitions that changed.

use crate::dag::Model;
use crate::location::Location;
use crate::output_types::portable_types;
use crate::outputs::read_model;
use crate::parquet_write::{write_staged, Plans};
use crate::remote_output::Write;
use crate::row_cache::cache_rows;
use crate::runner::write::{Target, Written};
use crate::settings::{Every, Tier};
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{DataType, Date32Type};
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::expr_fn::sum;
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

/// What a refresh model's run needs besides its definition.
#[derive(Debug, Clone)]
pub(super) struct RefreshRun {
    /// Unix seconds, read once per run.
    pub(super) now: i64,
    pub(super) include_frozen: bool,
    /// `--full-refresh`: every partition that is not frozen is due.
    pub(super) full_refresh: bool,
    /// When each partition (by date text) was last refreshed.
    pub(super) last: BTreeMap<String, i64>,
    /// Where the write path keeps the plans it executes, for `--analyze`.
    pub(super) plans: Plans,
    /// Variable values changed: an incremental model is rebuilt whole.
    pub(super) restart: bool,
}

impl RefreshRun {
    /// Whether the partition `day` is rebuilt this run, given the newest
    /// partition date of the output. A partition's age is `newest - day`; it
    /// belongs to the first tier that reaches it, and is frozen beyond the
    /// last. A date newer than `newest` is new, which is always due.
    fn is_due(&self, tiers: &[Tier], newest: Day, day: Day) -> bool {
        let age = i64::from(newest) - i64::from(day);
        if age < 0 {
            return true;
        }
        let Some(tier) = tiers.iter().find(|t| i64::from(t.within_days) >= age) else {
            return self.include_frozen;
        };
        let Some(last) = self.last.get(&day_text(day)) else {
            return true;
        };
        match tier.every {
            Every::Run => true,
            Every::Days(days) => {
                self.full_refresh
                    || self.now.saturating_sub(*last) >= i64::from(days) * SECONDS_PER_DAY
            }
        }
    }
}

const SECONDS_PER_DAY: i64 = 86_400;

/// A date partition value: days since the epoch, as in Arrow's `Date32`.
pub(super) type Day = i32;

/// What a lookback run did to one changed partition.
enum Partition {
    Removed,
    Replaced(u64),
}

/// The SELECT's rows inside a lookback window, computed once, and the
/// partitions of the output before the run.
struct Window<'a> {
    ctx: &'a SessionContext,
    model: &'a Model,
    out: &'a Location,
    staging: &'a Location,
    /// The SELECT's rows dated inside the window (and any with a NULL date).
    rows: DataFrame,
    existing: BTreeSet<Day>,
    produced: BTreeSet<Day>,
    plans: &'a Plans,
    /// The output before the run.
    output: DataFrame,
    /// In remote storage: the write that replaces every changed partition at
    /// once at the end.
    remote: Option<&'a Write<'a>>,
}

/// A lookback run: run the SELECT once, then for every date partition from
/// `newest - days` on replace the ones whose rows changed. Older partitions and rows are left alone.
pub(super) async fn rewrite_window(
    ctx: &SessionContext,
    model: &Model,
    df: DataFrame,
    target: &Target<'_>,
    days: u32,
    plans: &Plans,
) -> Result<Written> {
    let name = &model.name;
    let column = &model.partition_by[0];
    let (out, listed) = (target.out, target.listed());
    let existing = existing_days(ctx, model, out, listed).await?;
    let start = existing
        .last()
        .map_or(Day::MIN, |newest| newest.saturating_sub(days as Day));
    let in_window = ident(column).gt_eq(lit(ScalarValue::Date32(Some(start))));
    let rows = cache_rows(df.filter(in_window.or(ident(column).is_null()))?, plans)
        .await
        .with_context(|| format!("running model '{name}'"))?;
    check_no_null_days(&rows, model, "lookback").await?;
    let produced = distinct_days(rows.clone().select(vec![ident(column)])?).await?;

    let window_days: BTreeSet<Day> = existing
        .iter()
        .filter(|day| **day >= start)
        .chain(&produced)
        .copied()
        .collect();
    let window = Window {
        ctx,
        model,
        out,
        staging: target.staging,
        rows,
        existing,
        produced,
        plans,
        output: read_model(ctx, model, out, listed).await?,
        remote: target.write.as_ref(),
    };
    let (rows, rewrote, existing) = window.rewrite_days(window_days).await?;
    Ok(Written::Rewrote {
        rows,
        rewrote,
        partitions: existing.len() as u64,
    })
}

/// A refresh run: the partitions that are due (see `RefreshRun::is_due`) are
/// compared with the SELECT's rows for them and replaced when they differ.
/// Partitions that are not due are not read, and the SELECT's rows for them
/// are ignored; so are rows for days no tier reaches, unless frozen
/// partitions are included.
pub(super) async fn refresh_partitions(
    ctx: &SessionContext,
    model: &Model,
    df: DataFrame,
    target: &Target<'_>,
    tiers: &[Tier],
    refresh: &RefreshRun,
) -> Result<Written> {
    let plans = &refresh.plans;
    let name = &model.name;
    let column = &model.partition_by[0];
    let (out, listed) = (target.out, target.listed());
    let existing = existing_days(ctx, model, out, listed).await?;
    let (due_existing, not_due): (BTreeSet<Day>, Vec<Day>) = match existing.last() {
        Some(newest) => {
            let due = |day: &Day| refresh.is_due(tiers, *newest, *day);
            let (due, not_due): (Vec<Day>, Vec<Day>) = existing.iter().partition(|d| due(d));
            (due.into_iter().collect(), not_due)
        }
        None => (BTreeSet::new(), Vec::new()),
    };
    // Days the output lacks are due unless they are older than the last tier.
    let reach = match (existing.last(), refresh.include_frozen) {
        (Some(newest), false) => {
            let last = tiers.last().map_or(0, |t| t.within_days);
            Some(newest.saturating_sub(last as Day))
        }
        _ => None,
    };
    let date = |day: Day| lit(ScalarValue::Date32(Some(day)));
    let mut wanted = lit(true);
    if !not_due.is_empty() {
        wanted = ident(column).in_list(not_due.iter().map(|d| date(*d)).collect(), true);
    }
    if let Some(reach) = reach {
        wanted = wanted.and(ident(column).gt_eq(date(reach)));
    }
    let rows = cache_rows(df.filter(wanted.or(ident(column).is_null()))?, plans)
        .await
        .with_context(|| format!("running model '{name}'"))?;
    check_no_null_days(&rows, model, "refresh").await?;
    let produced = distinct_days(rows.clone().select(vec![ident(column)])?).await?;

    let due: BTreeSet<Day> = due_existing.iter().chain(&produced).copied().collect();
    let window = Window {
        ctx,
        model,
        out,
        staging: target.staging,
        rows,
        existing,
        produced,
        plans,
        output: read_model(ctx, model, out, listed).await?,
        remote: target.write.as_ref(),
    };
    let (rows, rewrote, existing) = window.rewrite_days(due.clone()).await?;
    // Every due partition that is still there was just checked; the others
    // keep their times, and removed ones lose theirs.
    let mut refreshed = refresh.last.clone();
    refreshed.extend(
        due.intersection(&existing)
            .map(|d| (day_text(*d), refresh.now)),
    );
    let kept: BTreeSet<String> = existing.iter().map(|d| day_text(*d)).collect();
    refreshed.retain(|day, _| kept.contains(day));
    Ok(Written::Refreshed {
        rows,
        checked: due.len() as u64,
        rewrote,
        partitions: existing.len() as u64,
        refreshed,
        had_output: true,
    })
}

/// The distinct dates of a date-partitioned output's partitions.
pub(super) async fn existing_days(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    listed: Option<&[String]>,
) -> Result<BTreeSet<Day>> {
    let column = &model.partition_by[0];
    // An output from before `partition_types` has its dates as text.
    distinct_days(
        read_model(ctx, model, out, listed)
            .await?
            .select(vec![cast(ident(column), DataType::Date32)])?,
    )
    .await
    .with_context(|| format!("reading the partitions of model '{}'", model.name))
}

impl Window<'_> {
    /// Rewrite each of `days`; returns the rows written, the partitions
    /// changed and the partitions the output has afterwards.
    async fn rewrite_days(&self, days: BTreeSet<Day>) -> Result<(u64, u64, BTreeSet<Day>)> {
        let (name, column) = (&self.model.name, &self.model.partition_by[0]);
        let unchanged = self
            .unchanged_days(&days)
            .await
            .with_context(|| format!("comparing the partitions of model '{name}'"))?;
        let mut existing = self.existing.clone();
        let (mut rows_written, mut rewrote) = (0, 0);
        let mut changed = Vec::new();
        for day in days.difference(&unchanged).copied() {
            let partition = self.rewrite_partition(day).await.with_context(|| {
                format!(
                    "rewriting partition {column}={} of model '{name}'",
                    day_text(day)
                )
            })?;
            match partition {
                Partition::Removed => {
                    existing.remove(&day);
                    changed.push(format!("{column}={}/", day_text(day)));
                    rewrote += 1;
                }
                Partition::Replaced(written) => {
                    existing.insert(day);
                    changed.push(format!("{column}={}/", day_text(day)));
                    rows_written += written;
                    rewrote += 1;
                }
            }
        }
        if let Some(write) = self.remote {
            let replaced = |path: &str| changed.iter().any(|dir| path.starts_with(dir));
            write.commit(replaced).await?;
        }
        Ok((rows_written, rewrote, existing))
    }

    /// The `days` whose rows in the output are the ones the SELECT returned,
    /// in any order. One query compares them all: grouping by every column, a
    /// row counts +1 where the SELECT returned it and -1 where the output has
    /// it, so a day has changed when any of its rows doesn't add up to 0.
    async fn unchanged_days(&self, days: &BTreeSet<Day>) -> Result<BTreeSet<Day>> {
        let column = &self.model.partition_by[0];
        let both: BTreeSet<Day> = days
            .iter()
            .filter(|day| self.existing.contains(day) && self.produced.contains(day))
            .copied()
            .collect();
        let new = portable_types(self.rows.clone())?;
        let old = self.output.schema();
        // Every partition is rewritten for a column the output doesn't have
        // yet, even if it is all NULL: models that read the output expect it.
        let added = new
            .schema()
            .fields()
            .iter()
            .any(|f| !old.has_column_with_unqualified_name(f.name()));
        if both.is_empty() || added {
            return Ok(BTreeSet::new());
        }

        // Numbered names, so no column of the model can clash with `n`.
        let (mut new_columns, mut old_columns, mut keys) = (Vec::new(), Vec::new(), Vec::new());
        let mut day_key = String::new();
        for (i, field) in new.schema().fields().iter().enumerate() {
            let key = format!("c{i}");
            if field.name() == column {
                day_key.clone_from(&key);
            }
            new_columns.push(ident(field.name()).alias(&key));
            old_columns.push(cast(ident(field.name()), field.data_type().clone()).alias(&key));
            keys.push(ident(key));
        }
        new_columns.push(lit(1i64).alias("n"));
        old_columns.push(lit(-1i64).alias("n"));
        let dates = both.iter().map(|d| lit(ScalarValue::Date32(Some(*d))));
        // Compared in the type the partition column reads back as, so the scan
        // skips the other partitions.
        let stored = old.field_with_unqualified_name(column)?.data_type();
        let stored_days = both.iter().map(|d| match stored {
            DataType::Date32 => lit(ScalarValue::Date32(Some(*d))),
            _ => lit(day_text(*d)),
        });
        let new = new
            .filter(ident(column).in_list(dates.collect(), false))?
            .select(new_columns)?;
        let old = self
            .output
            .clone()
            .filter(ident(column).in_list(stored_days.collect(), false))?
            .select(old_columns)?;
        let changed = new
            .union(old)?
            .aggregate(keys, vec![sum(ident("n")).alias("n")])?
            .filter(ident("n").not_eq(lit(0i64)))?
            .select(vec![ident(day_key)])?;
        let changed = distinct_days(changed).await?;
        Ok(both.difference(&changed).copied().collect())
    }

    /// Replace one partition with the SELECT's rows for that day. The new
    /// files are staged and moved in before the old ones are deleted, so a
    /// failed write leaves the old partition as it was. In remote storage they
    /// are only staged.
    async fn rewrite_partition(&self, day: Day) -> Result<Partition> {
        let (ctx, model, out) = (self.ctx, self.model, self.out);
        let column = &model.partition_by[0];
        let dir = out.join(&format!("{column}={}", day_text(day)));
        if !self.produced.contains(&day) {
            if self.remote.is_none() {
                dir.remove(ctx).await?;
            }
            return Ok(Partition::Removed);
        }
        let rows = self
            .rows
            .clone()
            .filter(ident(column).eq(lit(ScalarValue::Date32(Some(day)))))?;
        let old_files = match self.remote {
            Some(_) => Vec::new(),
            None => dir.files(ctx).await?,
        };
        let staged = async {
            let label = format!("partition {column}={}", day_text(day));
            let written = write_staged(rows, model, self.staging, self.plans, &label).await?;
            if self.remote.is_none() {
                self.staging.move_into(ctx, out).await?;
            }
            Ok::<_, anyhow::Error>(written)
        }
        .await;
        let written = match staged {
            Ok(written) => written,
            Err(e) => {
                return Err(match self.staging.remove(ctx).await {
                    Ok(()) => e,
                    Err(c) => e.context(format!("and could not remove {}: {c:#}", self.staging)),
                })
            }
        };
        for file in &old_files {
            file.remove(ctx).await?;
        }
        Ok(Partition::Replaced(written))
    }
}

/// A lookback or refresh model's partition column must be a date in every row.
pub(super) async fn check_no_null_days(df: &DataFrame, model: &Model, setting: &str) -> Result<()> {
    let (name, column) = (&model.name, &model.partition_by[0]);
    let nulls = df
        .clone()
        .filter(ident(column).is_null())?
        .limit(0, Some(1))?
        .count()
        .await
        .with_context(|| format!("reading the {column} values of model '{name}'"))?;
    if nulls > 0 {
        bail!("model '{name}' produced a NULL {column}, but {setting} needs a date in every row");
    }
    Ok(())
}

/// The distinct non-NULL dates in a single date column.
async fn distinct_days(df: DataFrame) -> Result<BTreeSet<Day>> {
    let mut days = BTreeSet::new();
    for batch in df.distinct()?.collect().await? {
        days.extend(
            batch
                .column(0)
                .as_primitive::<Date32Type>()
                .iter()
                .flatten(),
        );
    }
    Ok(days)
}

/// `2026-01-31`, the text of a partition directory name.
pub(super) fn day_text(day: Day) -> String {
    Date32Type::to_naive_date_opt(day).map_or_else(|| day.to_string(), |d| d.to_string())
}
