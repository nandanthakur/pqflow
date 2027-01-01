//! `lookback` and `refresh` models: rewriting only the date partitions that changed.

use crate::engine::runner::bad_rows;
use crate::engine::runner::max_deleted;
use crate::engine::runner::write::Written;
use crate::outputs::executed_plans::Plans;
use crate::outputs::output::Output;
use crate::outputs::output_write::OutputWrite;
use crate::outputs::quarantine::Aside;
use crate::outputs::row_cache::cache_rows_sized;
use crate::project::dag::Model;
use crate::project::session::exhausted;
use crate::project::settings::{Every, Tier};
use crate::util::column_types::portable_types;
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{DataType, Date32Type, Int64Type};
use datafusion::common::ScalarValue;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::functions_aggregate::expr_fn::{count, sum};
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
        if day > newest {
            return true;
        }
        let Some(tier) = tier_of(tiers, newest, day) else {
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

/// The tier `day` is in; `None` when it is older than the last, so frozen.
fn tier_of(tiers: &[Tier], newest: Day, day: Day) -> Option<&Tier> {
    let age = i64::from(newest) - i64::from(day);
    tiers.iter().find(|t| i64::from(t.within_days) >= age)
}

const SECONDS_PER_DAY: i64 = 86_400;

/// A date partition value: days since the epoch, as in Arrow's `Date32`.
pub(super) type Day = i32;

/// The most memory a write of several partitions is planned to use, and the share
/// of a `memory_limit` it may be: the model's query and other models need the rest.
const BATCH_BYTES: usize = 64 << 20;
const BATCH_SHARE: usize = 16;

/// About what the Parquet writer holds for one column of an open file.
const OPEN_COLUMN_BYTES: usize = 256 << 10;

/// The SELECT's rows inside a lookback window, computed once, and the
/// partitions of the output before the run.
struct Window<'w, 'a> {
    write: &'w mut OutputWrite<'a>,
    /// The SELECT's rows dated inside the window (and any with a NULL date).
    rows: DataFrame,
    existing: BTreeSet<Day>,
    /// The days of `rows`, with how many each has.
    produced: BTreeMap<Day, usize>,
    /// About how much memory one of `rows` takes.
    row_bytes: usize,
    /// The memory a write of several partitions is planned to use.
    budget: usize,
    plans: &'w Plans,
    /// The output before the run.
    output: DataFrame,
}

/// A lookback run: run the SELECT once, then for every date partition from
/// `newest - days` on replace the ones whose rows changed. Older partitions and rows are left alone.
pub(super) async fn rewrite_window(
    ctx: &SessionContext,
    df: DataFrame,
    write: &mut OutputWrite<'_>,
    aside: &mut Aside<'_>,
    days: u32,
    plans: &Plans,
) -> Result<Written> {
    let model = write.output.model;
    let name = &model.name;
    let column = &model.partition_by[0];
    let existing = existing_days(ctx, &write.output).await?;
    let start = existing
        .last()
        .map_or(Day::MIN, |newest| newest.saturating_sub(days as Day));
    let in_window = ident(column).gt_eq(lit(ScalarValue::Date32(Some(start))));
    let is_read = in_window.or(ident(column).is_null());
    let select = df.clone();
    let df = aside.split(df.filter(is_read.clone())?, None).await?;
    let (rows, bytes) = cache_rows_sized(df, plans)
        .await
        .with_context(|| format!("running model '{name}'"))?;
    check_no_null_days(&rows, model, "lookback").await?;
    let older = existing.first().is_some_and(|oldest| *oldest < start);
    let produced = rows_per_day(&rows, column).await?;

    let window_days: BTreeSet<Day> = existing
        .iter()
        .filter(|day| **day >= start)
        .chain(produced.keys())
        .copied()
        .collect();
    let replaces = !existing.is_disjoint(&window_days);
    bad_rows::of_window(aside, is_read, replaces).await?;
    if replaces && produced.is_empty() && model.max_deleted.is_none() {
        check_has_rows(model, select).await?;
    }
    let output = write.output.read(ctx).await?;
    let replaced = existing.intersection(&window_days).copied().collect();
    check_deleted(model, &output, &replaced, &produced).await?;
    aside.put().await?;
    let mut window = Window {
        write,
        rows,
        existing,
        row_bytes: bytes / produced.values().sum::<usize>().max(1),
        produced,
        budget: batch_budget(ctx),
        plans,
        output,
    };
    let (rows, rewrote, existing) = window.rewrite_days(window_days).await?;
    Ok(Written::Rewrote {
        rows,
        rewrote,
        partitions: existing.len() as u64,
        older,
    })
}

/// A refresh run: the partitions that are due (see `RefreshRun::is_due`) are
/// compared with the SELECT's rows for them and replaced when they differ.
/// Partitions that are not due are not read, and the SELECT's rows for them
/// are ignored; so are rows for days no tier reaches, unless frozen
/// partitions are included.
pub(super) async fn refresh_partitions(
    ctx: &SessionContext,
    df: DataFrame,
    write: &mut OutputWrite<'_>,
    aside: &mut Aside<'_>,
    tiers: &[Tier],
    refresh: &RefreshRun,
) -> Result<Written> {
    let plans = &refresh.plans;
    let model = write.output.model;
    let name = &model.name;
    let column = &model.partition_by[0];
    let existing = existing_days(ctx, &write.output).await?;
    let (due_existing, not_due): (BTreeSet<Day>, Vec<Day>) = match existing.last() {
        Some(newest) => {
            let due = |day: &Day| refresh.is_due(tiers, *newest, *day);
            let (due, not_due): (Vec<Day>, Vec<Day>) = existing.iter().partition(|d| due(d));
            (due.into_iter().collect(), not_due)
        }
        None => (BTreeSet::new(), Vec::new()),
    };
    let frozen = existing.last().is_some_and(|newest| {
        not_due
            .iter()
            .any(|d| tier_of(tiers, *newest, *d).is_none())
    });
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
    let is_read = wanted.or(ident(column).is_null());
    let df = aside.split(df.filter(is_read.clone())?, None).await?;
    let (rows, bytes) = cache_rows_sized(df, plans)
        .await
        .with_context(|| format!("running model '{name}'"))?;
    check_no_null_days(&rows, model, "refresh").await?;
    let produced = rows_per_day(&rows, column).await?;

    let due: BTreeSet<Day> = due_existing
        .iter()
        .chain(produced.keys())
        .copied()
        .collect();
    bad_rows::of_window(aside, is_read, !due_existing.is_empty()).await?;
    let output = write.output.read(ctx).await?;
    if !refresh.full_refresh {
        check_deleted(model, &output, &due_existing, &produced).await?;
    }
    aside.put().await?;
    let mut window = Window {
        write,
        rows,
        existing,
        row_bytes: bytes / produced.values().sum::<usize>().max(1),
        produced,
        budget: batch_budget(ctx),
        plans,
        output,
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
        frozen,
    })
}

/// A `lookback` model's `select` without any rows is more often a fault than the truth.
async fn check_has_rows(model: &Model, select: DataFrame) -> Result<()> {
    let name = &model.name;
    let rows = select.limit(0, Some(1))?.count().await;
    if rows.with_context(|| format!("running model '{name}'"))? == 0 {
        bail!(
            "the SELECT of model '{name}' has no rows, so lookback would remove every partition of \
             its window; its output is as it was before. If that is right, set max_deleted = \
             \"100%\""
        );
    }
    Ok(())
}

/// Check `max_deleted` for the partitions `replaced` of `output`, which will have the rows
/// `produced`. What a day loses isn't made up for by what another one gets.
async fn check_deleted(
    model: &Model,
    output: &DataFrame,
    replaced: &BTreeSet<Day>,
    produced: &BTreeMap<Day, usize>,
) -> Result<()> {
    if model.max_deleted.is_none() {
        return Ok(());
    }
    let column = &model.partition_by[0];
    // An output from before `partition_types` has its dates as text.
    let days = cast(ident(column), DataType::Date32).alias(column);
    let had = rows_per_day(&output.clone().select(vec![days])?, column)
        .await
        .with_context(|| format!("reading the partitions of model '{}'", model.name))?;
    let (mut lost, mut all) = (0, 0);
    for (day, rows) in had.iter().filter(|(day, _)| replaced.contains(day)) {
        all += rows;
        lost += rows.saturating_sub(produced.get(day).copied().unwrap_or(0));
    }
    let way_out = "raise max_deleted for this run";
    max_deleted::check(model, lost, all, way_out)
}

/// The distinct dates of a date-partitioned output's partitions.
pub(super) async fn existing_days(
    ctx: &SessionContext,
    output: &Output<'_>,
) -> Result<BTreeSet<Day>> {
    let model = output.model;
    let column = &model.partition_by[0];
    // An output from before `partition_types` has its dates as text.
    distinct_days(
        output
            .read(ctx)
            .await?
            .select(vec![cast(ident(column), DataType::Date32)])?,
    )
    .await
    .with_context(|| format!("reading the partitions of model '{}'", model.name))
}

impl Window<'_, '_> {
    /// Rewrite each of `days`; returns the rows written, the partitions
    /// changed and the partitions the output has afterwards.
    async fn rewrite_days(&mut self, days: BTreeSet<Day>) -> Result<(u64, u64, BTreeSet<Day>)> {
        let name = &self.write.output.model.name;
        let unchanged = self
            .unchanged_days(&days)
            .await
            .with_context(|| format!("comparing the partitions of model '{name}'"))?;
        let changed: Vec<Day> = days.difference(&unchanged).copied().collect();
        let (written, removed): (Vec<Day>, Vec<Day>) = changed
            .iter()
            .partition(|day| self.produced.contains_key(day));
        let rows_written = self.write_partitions(&written).await?;
        for day in &removed {
            let dir = self.dir(*day);
            self.write
                .remove_partition(&dir)
                .await
                .with_context(|| format!("removing partition {dir} of model '{name}'"))?;
        }
        let dirs: Vec<String> = changed.iter().map(|day| self.dir(*day)).collect();
        self.write.commit_partitions(&dirs).await?;
        let mut existing = self.existing.clone();
        existing.extend(written);
        for day in &removed {
            existing.remove(day);
        }
        Ok((rows_written, changed.len() as u64, existing))
    }

    /// The partition directory of `day`.
    fn dir(&self, day: Day) -> String {
        let column = &self.write.output.model.partition_by[0];
        format!("{column}={}", day_text(day))
    }

    /// The `days` whose rows in the output are the ones the SELECT returned,
    /// in any order. One query compares them all: grouping by every column, a
    /// row counts +1 where the SELECT returned it and -1 where the output has
    /// it, so a day has changed when any of its rows doesn't add up to 0.
    async fn unchanged_days(&self, days: &BTreeSet<Day>) -> Result<BTreeSet<Day>> {
        let column = &self.write.output.model.partition_by[0];
        let both: BTreeSet<Day> = days
            .iter()
            .filter(|day| self.existing.contains(day) && self.produced.contains_key(day))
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

    /// Replace each partition of `days` with the SELECT's rows for that day, and
    /// return the rows written. Every write reads all the cached rows, so it
    /// takes as many days as its memory allows.
    async fn write_partitions(&mut self, days: &[Day]) -> Result<u64> {
        let name = &self.write.output.model.name;
        let mut budget = self.budget;
        let mut left = days;
        let mut rows = 0;
        while !left.is_empty() {
            let (batch, rest) = left.split_at(self.batch(left, budget));
            let dirs: Vec<String> = batch.iter().map(|day| self.dir(*day)).collect();
            let label = match dirs.as_slice() {
                [first, .., last] => format!("{} partitions {first} to {last}", dirs.len()),
                _ => format!("partition {}", dirs.concat()),
            };
            let replaced = async {
                let staged = self.stage(batch, &label).await?;
                self.write.replace_partitions(&dirs).await?;
                anyhow::Ok(staged)
            };
            match replaced.await {
                Ok(staged) => rows += staged,
                // The estimate was too low, or other models took the memory. One
                // day at a time needs the least.
                Err(e) if batch.len() > 1 && exhausted(&e).is_some() => {
                    if self.write.restage() {
                        (left, rows) = (days, 0);
                    }
                    budget = 0;
                    continue;
                }
                Err(e) => {
                    let e = e.context(format!("rewriting {label} of model '{name}'"));
                    return Err(self.write.discard(e).await);
                }
            }
            left = rest;
        }
        Ok(rows)
    }

    /// Stage the SELECT's rows for `days`, a file (or more) for each.
    async fn stage(&self, days: &[Day], label: &str) -> Result<u64> {
        let column = &self.write.output.model.partition_by[0];
        let dates = days.iter().map(|d| lit(ScalarValue::Date32(Some(*d))));
        let rows = self
            .rows
            .clone()
            .filter(ident(column).in_list(dates.collect(), false))?;
        self.write.stage(rows, self.plans, label).await
    }

    /// How many of the first `days` one write can take within `budget` bytes, at
    /// least one. A write keeps a file open for each day, with buffers for every
    /// column, until it has read all the rows.
    fn batch(&self, days: &[Day], budget: usize) -> usize {
        let open_file = self.rows.schema().fields().len() * OPEN_COLUMN_BYTES;
        let mut needed = 0;
        let fitting = days.iter().take_while(|day| {
            let rows = self.produced.get(day).copied().unwrap_or(0);
            needed += open_file + rows * self.row_bytes;
            needed <= budget
        });
        fitting.count().max(1)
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

/// How many of `rows` each date in `column` has.
async fn rows_per_day(rows: &DataFrame, column: &str) -> Result<BTreeMap<Day, usize>> {
    // Built from the column's name, so it is never the same name.
    let counted = count(lit(1i64)).alias(format!("{column}_rows"));
    let counts = rows.clone().aggregate(vec![ident(column)], vec![counted])?;
    let mut days = BTreeMap::new();
    for batch in counts.collect().await? {
        let dates = batch.column(0).as_primitive::<Date32Type>().iter();
        let counts = batch.column(1).as_primitive::<Int64Type>().values();
        for (day, rows) in dates.zip(counts) {
            if let Some(day) = day {
                days.insert(day, usize::try_from(*rows)?);
            }
        }
    }
    Ok(days)
}

fn batch_budget(ctx: &SessionContext) -> usize {
    match ctx.runtime_env().memory_pool.memory_limit() {
        MemoryLimit::Finite(limit) => BATCH_BYTES.min(limit / BATCH_SHARE),
        _ => BATCH_BYTES,
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outputs::remote_output::Commits;
    use crate::outputs::state::StateFile;
    use crate::project::dag::Dag;
    use crate::storage::location::{register_object_stores, use_store, Location, Scheme};
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use object_store::memory::InMemory;
    use std::sync::Arc;

    const DAYS: usize = 40;

    fn context(pool: usize) -> SessionContext {
        let pool = Arc::new(GreedyMemoryPool::new(pool));
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(pool);
        let config = SessionConfig::new().with_target_partitions(1);
        SessionContext::new_with_config_rt(config, runtime.build_arc().unwrap())
    }

    /// 30,000 rows over 40 days, as many each day.
    const EVEN: &str = "value % 40";
    /// 30,000 rows over 40 days, of which the first 20 have one row each.
    const LATE: &str = "CASE WHEN value <= 20 THEN value - 1 ELSE 20 + value % 20 END";

    /// Write the rows of `days` as new partitions under `root` with this `pool` and
    /// `budget`; the labels of the writes that succeeded.
    async fn write(root: &Location, days: &str, pool: usize, budget: usize) -> Vec<String> {
        let ctx = context(pool);
        register_object_stores(&ctx, [root]).unwrap();
        let sql = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=id\n\
                   -- pqflow: partition_by=day\n-- pqflow: lookback=90 days\nSELECT 1 AS id";
        let models = BTreeMap::from([("m".to_string(), sql.to_string())]);
        let dag = Dag::from_sql(models, &BTreeSet::new())
            .unwrap()
            .with_settings(&BTreeMap::new())
            .unwrap();
        let model = dag.get("m").unwrap();
        let out = root.join("m");
        let (file, state) = StateFile::open(&ctx, root, true).await.unwrap();
        let commits = Commits::new(file, state);
        let mut write = OutputWrite::begin(&ctx, model, &out, root, "1", Some(&commits), None)
            .await
            .unwrap();
        let rows = ctx
            .sql(&format!(
                "SELECT value AS id, md5(CAST(value AS VARCHAR)) AS text, \
                 DATE '2026-01-01' + CAST({days} AS INT) AS day \
                 FROM generate_series(1, 30000)"
            ))
            .await
            .unwrap();
        let (rows, bytes) = cache_rows_sized(rows, &Plans::default()).await.unwrap();
        let plans = Plans::new(true);
        let mut window = Window {
            write: &mut write,
            output: rows.clone(),
            produced: rows_per_day(&rows, "day").await.unwrap(),
            rows,
            existing: BTreeSet::new(),
            row_bytes: bytes / 30_000,
            budget,
            plans: &plans,
        };
        let days: Vec<Day> = window.produced.keys().copied().collect();
        assert_eq!(window.write_partitions(&days).await.unwrap(), 30_000);
        let dirs: Vec<String> = days.iter().map(|day| window.dir(*day)).collect();
        write.commit_partitions(&dirs).await.unwrap();
        let read = write.current().await.read(&ctx).await.unwrap();
        assert_eq!(read.count().await.unwrap(), 30_000);
        plans.take().into_iter().map(|(label, _)| label).collect()
    }

    /// `write` of `EVEN` days to a folder of its own.
    async fn labels(name: &str, pool: usize, budget: usize) -> Vec<String> {
        let dir = std::env::temp_dir().join(format!("pqflow-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let root = Location::parse(&dir, "out").unwrap();
        let labels = write(&root, EVEN, pool, budget).await;
        std::fs::remove_dir_all(&dir).unwrap();
        labels
    }

    #[tokio::test]
    async fn a_write_takes_as_many_days_as_the_budget_allows() {
        let all = labels("whole", 1 << 30, usize::MAX).await;
        assert_eq!(all, ["40 partitions day=2026-01-01 to day=2026-02-09"]);
        assert_eq!(labels("single", 1 << 30, 0).await.len(), DAYS);
        let some = labels("batches", 1 << 30, 10 << 20).await.len();
        assert!((2..DAYS).contains(&some), "{some}");
    }

    #[tokio::test]
    async fn a_write_that_runs_out_of_memory_goes_on_a_day_at_a_time() {
        let labels = labels("exhausted", 4 << 20, usize::MAX).await;
        assert_eq!(labels.len(), DAYS, "{labels:?}");
        assert_eq!(labels[0], "partition day=2026-01-01");
    }
    /// In remote storage no partition is in place before all of them are.
    #[tokio::test]
    async fn a_remote_write_that_runs_out_of_memory_stages_the_days_before_again() {
        use_store(Scheme::S3, "exhausted", Arc::new(InMemory::new()));
        let root = Location::parse(std::path::Path::new("."), "s3://exhausted/out").unwrap();
        let labels = write(&root, LATE, 512 << 10, 16 << 20).await;
        assert_eq!(labels[0], "21 partitions day=2026-01-01 to day=2026-01-21");
        assert_eq!(labels[1], "partition day=2026-01-01");
        assert_eq!(labels.len(), 1 + DAYS, "{labels:?}");
    }
}
