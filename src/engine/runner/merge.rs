//! `unique_key` models: merging changed rows by key into the existing output.
//!
//! The merged rows are the whole new output, written like a table's, so snapshots,
//! `sort_by` and the Parquet settings apply to it. Rows that were deleted in the source are left
//! out: those that say so (`delete_when`) and those whose key is gone (`delete_missing`).
//! With `keep_history` the replaced rows stay too: see `history`, which shares the parts here.

use crate::engine::runner::bad_rows::{self, Seen};
use crate::engine::runner::by_value::ByValue;
use crate::engine::runner::erase::{take_marks, Marks};
use crate::engine::runner::late;
use crate::engine::runner::left_out::LeftOut;
use crate::engine::runner::max_deleted;
use crate::outputs::executed_plans::Plans;
use crate::outputs::output::Output;
use crate::outputs::parquet_write::one_writer;
use crate::outputs::quarantine::Aside;
use crate::outputs::row_cache::cache_rows;
use crate::outputs::write_checks::check_append_schema;
use crate::project::dag::Model;
use crate::util::column_types::type_name;
use crate::util::sql::{newer_than, quote_ident};
use anyhow::{bail, Context, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::logical_expr::utils::{find_aggregate_exprs, find_window_exprs};
use datafusion::logical_expr::ExprSchemable;
use datafusion::prelude::*;

/// Name of the column that ranks the rows of one key by `updated_at`; it is
/// never written.
const RANK_COLUMN: &str = "__pqflow_rank";

/// How a `unique_key` model is merged.
pub(super) struct Merge<'a> {
    pub(super) updated_at: &'a str,
    /// Set when only a comparison with the output says what has changed.
    pub(super) by_value: Option<ByValue>,
    /// Whether to merge into the output there is. Not on the first run, with `--full-refresh`
    /// or after a variable changed: then the whole SELECT is used.
    pub(super) existing: bool,
    /// Whether to find out which rows of the output go away.
    pub(super) finds_deleted: bool,
}

pub(super) struct Merged<'a> {
    /// The rows of the whole new output.
    pub(super) rows: DataFrame,
    pub(super) marks: Option<Marks<'a>>,
    /// With `finds_deleted`, the keys that only the old output has. Read already, as the new
    /// output replaces the old one.
    pub(super) deleted: Option<DataFrame>,
}

impl<'a> Merge<'a> {
    /// Merge `df`, the model's SELECT. With an existing output, the SELECT's rows at or after its
    /// watermark replace the rows that share their key. Among the SELECT's rows the newest
    /// `updated_at` of a key wins; identical rows count once. The bad rows are staged for the
    /// quarantine.
    pub(super) async fn rows(
        self,
        ctx: &SessionContext,
        output: &Output<'a>,
        df: DataFrame,
        plans: &Plans,
        aside: &mut Aside<'_>,
        left_out: &mut LeftOut,
    ) -> Result<Merged<'a>> {
        let Self {
            updated_at,
            by_value,
            existing,
            finds_deleted,
        } = self;
        let model = output.model;
        let name = &model.name;
        if df.schema().has_column_with_unqualified_name(RANK_COLUMN) {
            bail!("model '{name}' has a column named '{RANK_COLUMN}', which unique_key uses");
        }
        let select = model.deletes.missing.then(|| df.clone());
        let mut is_read = lit(true);
        let df = if existing && by_value.is_some() {
            check_append_schema(ctx, output, &df).await?;
            df
        } else if existing {
            let watermark = output.max_value(ctx, updated_at).await?;
            check_append_schema(ctx, output, &df).await?;
            let start = late::start(model, watermark)?;
            is_read = newer_than(updated_at, start.clone(), true);
            left_out.newer(df, updated_at, start, true)?
        } else {
            df
        };
        let df = bad_rows::split(aside, model, df).await?;
        let read = cache_rows(df, plans)
            .await
            .with_context(|| format!("running model '{name}'"))?;
        let (rows, marks) = take_marks(model, read.clone(), updated_at, plans).await?;
        let mut latest = latest_per_key(model, rows, updated_at).await?;
        let mut seen = Seen {
            read,
            latest: latest.clone(),
            old: None,
            found: None,
            is_read,
        };
        let mut old = None;
        if existing {
            let mut rows = existing_rows(ctx, output, &latest).await?;
            if let Some(marks) = &marks {
                rows = marks.without(rows)?;
            }
            latest = match &by_value {
                Some(by_value) => changed_or_deleted(model, by_value, latest, &rows)?,
                None => late::not_older(model, latest, &rows, updated_at)?,
            };
            old = Some(rows);
        }
        // Deleted rows too are taken out of the existing ones, by their key.
        let added = match &model.deletes.when {
            Some(when) => without_deleted(model, latest.clone(), when)?,
            None => latest.clone(),
        };
        let Some(old) = old else {
            bad_rows::of_keys(aside, model, updated_at, seen, marks.as_ref()).await?;
            let rows = whole_output(model, added)?;
            return Ok(Merged {
                rows,
                marks,
                deleted: None,
            });
        };
        let mut kept = rows_without(model, old.clone(), &latest)?;
        let found = match select {
            Some(select) => Some(select_keys(model, select, plans).await?),
            None => None,
        };
        if let Some(found) = &found {
            check_deleted(model, &old, &kept, found).await?;
            kept = still_there(model, kept, found.clone())?;
        }
        seen.old = Some(old.clone());
        seen.found.clone_from(&found);
        bad_rows::of_keys(aside, model, updated_at, seen, marks.as_ref()).await?;
        let deleted = match finds_deleted {
            true => Some(deleted_keys(model, old, latest, found, plans).await?),
            false => None,
        };
        let rows = whole_output(model, kept.union(added)?)?;
        Ok(Merged {
            rows,
            marks,
            deleted,
        })
    }
}

/// Those of `latest` that aren't in `old`, and those that say that their key is deleted, which a
/// new `delete_when` may say of a row that is as it was.
fn changed_or_deleted(
    model: &Model,
    by_value: &ByValue,
    latest: DataFrame,
    old: &DataFrame,
) -> Result<DataFrame> {
    let Some(when) = &model.deletes.when else {
        return by_value.changed(latest, old.clone());
    };
    let is_deleted = deleted_condition(model, &latest, when)?;
    let deleted = latest.clone().filter(is_deleted.clone().is_true())?;
    let others = latest.filter(is_deleted.is_not_true())?;
    Ok(by_value.changed(others, old.clone())?.union(deleted)?)
}

/// The keys of `old`, the rows of the existing output, that the merged output won't have: those
/// whose `latest` row meets `delete_when`, and those that are neither in `found`, the keys of
/// the SELECT with `delete_missing`, nor in `latest`.
async fn deleted_keys(
    model: &Model,
    old: DataFrame,
    latest: DataFrame,
    found: Option<DataFrame>,
    plans: &Plans,
) -> Result<DataFrame> {
    let keys: Vec<&str> = model.unique_key.iter().map(String::as_str).collect();
    let old = old.select_columns(&keys)?;
    // As elsewhere, the output is on the right: the left side is held in memory.
    let of_old = |left: DataFrame, kind| left.join(old.clone(), kind, &keys, &keys, None);
    let marked = match &model.deletes.when {
        Some(when) => {
            let is_deleted = deleted_condition(model, &latest, when)?.is_true();
            let marked = latest.clone().filter(is_deleted)?.select_columns(&keys)?;
            of_old(marked, JoinType::RightSemi)?
        }
        None => old.clone().limit(0, Some(0))?,
    };
    let deleted = match found {
        Some(found) => {
            let there = found.union(latest.select_columns(&keys)?)?;
            marked.union(of_old(there, JoinType::RightAnti)?)?
        }
        None => marked,
    };
    cache_rows(deleted, plans)
        .await
        .with_context(|| format!("finding the deleted rows of model '{}'", model.name))
}

/// `rows`, to be written as the whole output of `model`.
pub(super) fn whole_output(model: &Model, rows: DataFrame) -> Result<DataFrame> {
    // A union has several partitions, which DataFusion would write as one
    // file each; so would a first build's.
    if model.partition_by.is_empty() {
        return one_writer(rows);
    }
    Ok(rows)
}

/// Fail with `problem` if a row has a NULL in one of `columns`.
pub(super) async fn check_no_null(
    rows: &DataFrame,
    columns: &[String],
    problem: impl Fn() -> String,
) -> Result<()> {
    let has_null = columns
        .iter()
        .fold(lit(false), |any, column| any.or(ident(column).is_null()));
    if rows.clone().filter(has_null)?.count().await? > 0 {
        bail!(problem());
    }
    Ok(())
}

pub(super) async fn check_keys(model: &Model, rows: &DataFrame) -> Result<()> {
    check_no_null(rows, &model.unique_key, || {
        format!(
            "model '{}' has rows with a NULL in unique_key ({}); keys cannot be NULL",
            model.name,
            model.unique_key.join(", ")
        )
    })
    .await
}

/// `rows` with one row per key: the newest `updated_at` wins and identical
/// rows count once. Fails on a NULL key, or on different rows that share a
/// key and its newest `updated_at`.
async fn latest_per_key(model: &Model, rows: DataFrame, updated_at: &str) -> Result<DataFrame> {
    let name = &model.name;
    let keys = &model.unique_key;
    let key_list = keys.join(", ");
    check_keys(model, &rows).await?;

    let rank = key_rank(model, &rows, updated_at)?;
    let latest = rows
        .distinct()?
        .with_column(RANK_COLUMN, rank)?
        .filter(ident(RANK_COLUMN).eq(lit(1u64)))?;
    // The count takes the rank's name, the one name no key can have.
    let tied = latest
        .clone()
        .aggregate(
            keys.iter().map(ident).collect(),
            vec![count(lit(1)).alias(RANK_COLUMN)],
        )?
        .filter(ident(RANK_COLUMN).gt(lit(1i64)))?
        .count()
        .await?;
    if tied > 0 {
        if model.by_value {
            bail!("{}", no_time_to_choose(model));
        }
        bail!(
            "model '{name}' has different rows with the same unique_key ({key_list}) and the \
             same newest {updated_at}; it cannot tell which one wins"
        );
    }
    Ok(latest.drop_columns(&[RANK_COLUMN])?)
}

pub(super) fn no_time_to_choose(model: &Model) -> String {
    format!(
        "model '{}' has different rows with the same unique_key ({}), and without an updated_at \
         nothing says which one is right; leave one row of each key in the SELECT",
        model.name,
        model.unique_key.join(", ")
    )
}

/// The place of each of `rows` among those of its key: the newest `updated_at` has 1.
pub(super) fn key_rank(model: &Model, rows: &DataFrame, updated_at: &str) -> Result<Expr> {
    let keys: Vec<String> = model.unique_key.iter().map(|k| quote_ident(k)).collect();
    Ok(rows.parse_sql_expr(&format!(
        "RANK() OVER (PARTITION BY {} ORDER BY {} DESC NULLS LAST)",
        keys.join(", "),
        quote_ident(updated_at)
    ))?)
}

/// The rows that don't meet the condition `when` of `delete_when`; one that is NULL isn't met.
fn without_deleted(model: &Model, rows: DataFrame, when: &str) -> Result<DataFrame> {
    let deleted = deleted_condition(model, &rows, when)?;
    Ok(rows.filter(deleted.is_not_true())?)
}

/// The condition `when` of `delete_when` on the columns of `rows`.
pub(super) fn deleted_condition(model: &Model, rows: &DataFrame, when: &str) -> Result<Expr> {
    condition(model, rows, "delete_when", when)
}

/// The condition `when` that the setting `key` has, on the columns of `rows`.
pub(super) fn condition(model: &Model, rows: &DataFrame, key: &str, when: &str) -> Result<Expr> {
    let failed = || {
        format!(
            "model '{}' has a {key} that is not a condition on its columns",
            model.name
        )
    };
    let met = rows.parse_sql_expr(when).with_context(failed)?;
    // DataFusion refuses these too, but only when the rows are written.
    if !find_aggregate_exprs([&met]).is_empty() || !find_window_exprs([&met]).is_empty() {
        bail!("{}: it is about several rows", failed());
    }
    let data_type = met.get_type(rows.schema()).with_context(failed)?;
    if data_type != DataType::Boolean {
        bail!("{}: it is {}", failed(), type_name(&data_type));
    }
    Ok(met)
}

/// The rows of `kept` whose key is in `found`, those of the model's whole SELECT.
///
/// The new rows aren't compared, as they were read at another time than the keys: one that came
/// in between would be dropped, and never read again once a later one is in the output.
fn still_there(model: &Model, kept: DataFrame, found: DataFrame) -> Result<DataFrame> {
    let keys: Vec<&str> = model.unique_key.iter().map(String::as_str).collect();
    // The keys go into the join's hash table: they are smaller than the rows.
    Ok(found.join(kept, JoinType::RightSemi, &keys, &keys, None)?)
}

/// Check `max_deleted` for the rows of `kept`, those of `old` without a new one, whose key isn't
/// in `found`.
async fn check_deleted(
    model: &Model,
    old: &DataFrame,
    kept: &DataFrame,
    found: &DataFrame,
) -> Result<()> {
    if model.max_deleted.is_none() {
        return Ok(());
    }
    let keys: Vec<&str> = model.unique_key.iter().map(String::as_str).collect();
    let gone = found
        .clone()
        .join(kept.clone(), JoinType::RightAnti, &keys, &keys, None)?;
    let (gone, all) = (gone.count().await?, old.clone().count().await?);
    max_deleted::check(model, gone, all, &max_deleted::full_refresh(model))
}

async fn select_keys(model: &Model, select: DataFrame, plans: &Plans) -> Result<DataFrame> {
    let keys = SelectKeys {
        model,
        select,
        may_be_empty: false,
    };
    keys.read(plans).await
}

/// The keys in a model's whole SELECT, for `delete_missing`.
pub(super) struct SelectKeys<'a> {
    pub(super) model: &'a Model,
    pub(super) select: DataFrame,
    /// `--full-refresh`: a SELECT without rows is right.
    pub(super) may_be_empty: bool,
}

impl SelectKeys<'_> {
    pub(super) async fn read(self, plans: &Plans) -> Result<DataFrame> {
        let name = &self.model.name;
        let keys: Vec<&str> = self.model.unique_key.iter().map(String::as_str).collect();
        let found = self.select.select_columns(&keys)?.distinct()?;
        let found = cache_rows(found, plans)
            .await
            .with_context(|| format!("reading the keys of model '{name}'"))?;
        if !self.may_be_empty && found.clone().limit(0, Some(1))?.count().await? == 0 {
            let what = match self.model.keep_history {
                true => "end",
                false => "remove",
            };
            bail!(
                "the SELECT of model '{name}' has no rows, so delete_missing would {what} every \
                 row of its output; if that is right, {}run `pqflow run --select \
                 {name} --full-refresh`",
                self.model.before_full_refresh()
            );
        }
        Ok(found)
    }
}

/// The rows of `old` whose key is not in `latest`.
fn rows_without(model: &Model, old: DataFrame, latest: &DataFrame) -> Result<DataFrame> {
    let keys: Vec<&str> = model.unique_key.iter().map(String::as_str).collect();
    // The left side goes into the join's hash table, which can't spill: the new
    // keys, not the whole output.
    Ok(latest
        .clone()
        .select_columns(&keys)?
        .join(old, JoinType::RightAnti, &keys, &keys, None)?)
}

/// The rows of the existing output in `latest`'s
/// columns and types: a column added by `append_new_columns` is missing (NULL),
/// text reads back as a view type, and a partition column written before
/// `partition_types` reads back as text.
pub(super) async fn existing_rows(
    ctx: &SessionContext,
    output: &Output<'_>,
    latest: &DataFrame,
) -> Result<DataFrame> {
    let model = output.model;
    let old = output
        .read(ctx)
        .await
        .with_context(|| format!("reading the output of model '{}'", model.name))?;
    let aligned = latest
        .schema()
        .fields()
        .iter()
        .map(|field| {
            let data_type = field.data_type().clone();
            let value = match old.schema().field_with_name(None, field.name()) {
                Ok(_) => cast(ident(field.name()), data_type),
                Err(_) => cast(lit(ScalarValue::Null), data_type),
            };
            value.alias(field.name())
        })
        .collect::<Vec<Expr>>();
    Ok(old.select(aligned)?)
}
