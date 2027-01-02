//! `keep_history`: a merge that keeps the versions it would replace.
//!
//! A version is a row with its `unique_key` and `updated_at`. It ends where the next one of its
//! key starts, at a row that meets `delete_when`, or when `delete_missing` finds its key gone.
//! The run reads the rows at or after the output's watermark, and works out the ends again for
//! the keys among them only; with `late` it reads from some days earlier. A version that is there
//! already is replaced by the one just read.
//!
//! A bad version (`outputs/quarantine`) isn't part of the history: the one before it stays valid
//! until the next good one.
//!
//! **An output is never rebuilt**: the source has no copy of the versions it holds. So
//! `--full-refresh` and a changed variable read the whole SELECT, but merge it like any run.

use crate::engine::runner::bad_rows;
use crate::engine::runner::by_value::ByValue;
use crate::engine::runner::erase::{take_marks, Marks};
use crate::engine::runner::history_columns::of_columns;
use crate::engine::runner::late;
use crate::engine::runner::left_out::LeftOut;
use crate::engine::runner::max_deleted;
use crate::engine::runner::merge::{
    check_keys, check_no_null, deleted_condition, existing_rows, no_time_to_choose, whole_output,
    SelectKeys,
};
use crate::engine::runner::partitions::RefreshRun;
use crate::events::event::Events;
use crate::outputs::output::Output;
use crate::outputs::quarantine::Aside;
use crate::outputs::row_cache::cache_rows;
use crate::outputs::write_checks::check_append_schema;
use crate::project::dag::Model;
use crate::project::settings::{VALID_FROM, VALID_TO};
use crate::util::column_types::type_name;
use crate::util::sql::quote_ident;
use anyhow::{bail, Context, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::functions::expr_fn::{greatest, least};
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::prelude::*;

/// What the names of the columns that this module adds, and never writes, start with.
const OWN: &str = "__pqflow_";
/// Whether the row only says that its key was deleted.
const IS_DELETE: &str = "__pqflow_is_delete";
/// When the next version of the key starts.
const NEXT: &str = "__pqflow_next";
/// Whether the SELECT still has the key.
const IS_FOUND: &str = "__pqflow_is_found";
/// The newest end that the versions up to this one had before the run.
const KEPT_END: &str = "__pqflow_kept_end";
/// Whether the row is a version as it was before the run.
const IS_OLD: &str = "__pqflow_is_old";

/// How a `keep_history` model is merged.
pub(super) struct History<'a, 'r> {
    pub(super) updated_at: &'a str,
    /// Set when only a comparison with the output says what has changed.
    pub(super) by_value: Option<ByValue>,
    /// Whether there is an output with rows.
    pub(super) existing: bool,
    pub(super) refresh: &'r RefreshRun,
}

/// The rows of a `keep_history` model's whole new output. `select` has the columns of
/// `project::history::with_versions`.
pub(super) async fn all_versions<'a>(
    ctx: &SessionContext,
    output: &Output<'a>,
    select: DataFrame,
    history: History<'a, '_>,
    aside: &mut Aside<'_>,
    left_out: &mut LeftOut,
) -> Result<(DataFrame, Option<Marks<'a>>)> {
    let History {
        updated_at,
        by_value,
        existing,
        refresh,
    } = history;
    let model = output.model;
    let fields = select.schema().fields();
    if let Some(field) = fields.iter().find(|f| f.name().starts_with(OWN)) {
        bail!(
            "model '{}' has a column named '{}', and keep_history uses names like it",
            model.name,
            field.name()
        );
    }
    let mut df = select.clone();
    let mut had_history = false;
    if existing {
        had_history = check_schema(ctx, output, &select).await?;
        if refresh.restart {
            Events::of(ctx).warn(format!(
                "a variable of model '{}' has changed, but the versions in its output stay, \
                 because of keep_history",
                model.name
            ));
        }
        if !refresh.full_refresh && !refresh.restart && by_value.is_none() {
            let watermark = output.max_value(ctx, updated_at).await?;
            let start = late::start(model, watermark)?;
            df = left_out.newer(df, updated_at, start, true)?;
        }
    }
    let df = bad_rows::split(aside, model, df).await?;
    let read = new_versions(model, df, updated_at, refresh).await?;
    let (mut new, marks) = take_marks(model, read.clone(), updated_at, &refresh.plans).await?;
    let seen = (read, by_value.as_ref());
    bad_rows::of_versions(aside, model, updated_at, seen, marks.as_ref(), !existing).await?;
    let found = new.clone();
    let mut versions = new.clone();
    let mut untouched = None;
    let mut ended = None;
    if existing {
        let mut old = existing_rows(ctx, output, &select).await?;
        if let Some(marks) = &marks {
            old = marks.without(old)?;
        }
        if let Some(by_value) = &by_value {
            new = changed_or_deleted(by_value, new, &old)?;
            versions = new.clone();
        }
        let keys = names(&model.unique_key);
        if had_history {
            let changed = new.clone().select_columns(&keys)?;
            let join = |kind| changed.clone().join(old.clone(), kind, &keys, &keys, None);
            untouched = Some(join(JoinType::RightAnti)?);
            old = join(JoinType::RightSemi)?;
        } else {
            // Rows from before the setting: each is the first version of its key.
            old = old.with_column(VALID_FROM, ident(updated_at))?;
        }
        // With `delete_missing`, a key that the SELECT has again is there again.
        if model.late.is_some() && !model.deletes.missing {
            ended = Some(old.clone());
        }
        let version = [keys, vec![updated_at]].concat();
        let again = new.clone().filter(not(ident(IS_DELETE)))?;
        let again = again.select_columns(&version)?;
        let old = again.join(old, JoinType::RightAnti, &version, &version, None)?;
        versions = old.with_column(IS_DELETE, lit(false))?.union(versions)?;
    }
    let mut versions = with_ends(model, versions, updated_at, &select)?;
    if let Some(ended) = ended {
        versions = with_kept_ends(model, versions, ended, &select)?;
    }
    if !model.history_of.is_empty() {
        versions = of_columns(model, versions, updated_at, &select)?;
    }
    if let Some(untouched) = untouched {
        versions = versions.union(untouched)?;
    }
    if existing && model.deletes.missing {
        versions = end_missing(model, versions, select, found, refresh).await?;
    }
    Ok((whole_output(model, versions)?, marks))
}

/// The rows of `new` that differ from the current version of their key in `old`, or that say that
/// it is deleted.
fn changed_or_deleted(by_value: &ByValue, new: DataFrame, old: &DataFrame) -> Result<DataFrame> {
    let current = old.clone().filter(ident(VALID_TO).is_null())?;
    let deleted = new.clone().filter(ident(IS_DELETE))?;
    let others = new.filter(not(ident(IS_DELETE)))?;
    Ok(by_value.changed(others, current)?.union(deleted)?)
}

/// Check the output's columns against those of `select`, and say whether it has a history: one
/// from before `keep_history` was set lacks the two columns.
async fn check_schema(
    ctx: &SessionContext,
    output: &Output<'_>,
    select: &DataFrame,
) -> Result<bool> {
    let name = &output.model.name;
    let old = output.read(ctx).await;
    let old = old.with_context(|| format!("reading the output of model '{name}'"))?;
    let has = |column| old.schema().has_column_with_unqualified_name(column);
    let had_history = has(VALID_FROM) && has(VALID_TO);
    let expected = match had_history {
        true => select.clone(),
        false => select.clone().drop_columns(&[VALID_FROM, VALID_TO])?,
    };
    check_append_schema(ctx, output, &expected).await?;
    Ok(had_history)
}

/// The versions in `df`, each once, with `IS_DELETE`. Fails if two can't be told apart.
async fn new_versions(
    model: &Model,
    df: DataFrame,
    updated_at: &str,
    refresh: &RefreshRun,
) -> Result<DataFrame> {
    let name = &model.name;
    let rows = cache_rows(df, &refresh.plans)
        .await
        .with_context(|| format!("running model '{name}'"))?;
    check_keys(model, &rows).await?;
    check_no_null(&rows, &[updated_at.to_string()], || {
        format!(
            "model '{name}' has rows with a NULL in {updated_at}, so keep_history can't say from \
             when they are valid"
        )
    })
    .await?;
    let rows = rows.distinct()?;
    let version = names(&model.unique_key).into_iter().chain([updated_at]);
    let same = rows
        .clone()
        .aggregate(
            version.map(ident).collect(),
            vec![count(lit(1)).alias(NEXT)],
        )?
        .filter(ident(NEXT).gt(lit(1i64)))?;
    if same.count().await? > 0 {
        if model.by_value {
            bail!("{}", no_time_to_choose(model));
        }
        bail!(
            "model '{name}' has different rows with the same unique_key ({}) and the same \
             {updated_at}; keep_history cannot tell which one came first",
            model.unique_key.join(", ")
        );
    }
    let is_delete = match &model.deletes.when {
        Some(when) => deleted_condition(model, &rows, when)?.is_true(),
        None => lit(false),
    };
    Ok(rows.with_column(IS_DELETE, is_delete)?)
}

/// `versions` with the end of each, in the columns of `select`. One that ended earlier than the
/// next version starts, as its key was deleted in between, keeps its end.
fn with_ends(
    model: &Model,
    versions: DataFrame,
    updated_at: &str,
    select: &DataFrame,
) -> Result<DataFrame> {
    let keys: Vec<String> = model.unique_key.iter().map(|k| quote_ident(k)).collect();
    // The newest first: `LEAD` would keep all rows in memory until the last one is there. A
    // delete with the time of the version it ends comes after it.
    let next = versions.parse_sql_expr(&format!(
        "LAG({time}) OVER (PARTITION BY {} ORDER BY {time} DESC NULLS LAST, {IS_DELETE} DESC)",
        keys.join(", "),
        time = quote_ident(updated_at),
    ))?;
    let ended = versions
        .with_column(NEXT, next)?
        .filter(not(ident(IS_DELETE)))?
        .with_column(VALID_TO, least(vec![ident(NEXT), ident(VALID_TO)]))?;
    in_columns_of(select, ended)
}

/// `versions` where one that comes late ends when the version that it splits did, if that was
/// deleted. `old` has the versions of the same keys as they were before the run, so that one which
/// is read again keeps its end too.
fn with_kept_ends(
    model: &Model,
    versions: DataFrame,
    old: DataFrame,
    select: &DataFrame,
) -> Result<DataFrame> {
    let none = cast(lit(ScalarValue::Null), end_type(select)?);
    let old = old
        .with_column(KEPT_END, ident(VALID_TO))?
        .with_column(IS_OLD, lit(true))?;
    let versions = versions
        .with_column(KEPT_END, none)?
        .with_column(IS_OLD, lit(false))?
        .union(old)?;
    let keys: Vec<String> = model.unique_key.iter().map(|k| quote_ident(k)).collect();
    // The ends of a key only grow, so the newest one is the end of the version before this one.
    let kept = versions.parse_sql_expr(&format!(
        "MAX({KEPT_END}) OVER (PARTITION BY {} ORDER BY {VALID_FROM})",
        keys.join(", "),
    ))?;
    let is_after = ident(KEPT_END).gt(ident(VALID_FROM));
    let kept_end = when(is_after, ident(KEPT_END)).end()?;
    let ended = versions
        .with_column(KEPT_END, kept)?
        .filter(not(ident(IS_OLD)))?
        .with_column(VALID_TO, least(vec![ident(VALID_TO), kept_end]))?;
    in_columns_of(select, ended)
}

/// End the current versions whose key the model's whole SELECT doesn't have any more, at the
/// time of the run.
async fn end_missing(
    model: &Model,
    versions: DataFrame,
    select: DataFrame,
    new: DataFrame,
    refresh: &RefreshRun,
) -> Result<DataFrame> {
    let data_type = end_type(&select)?;
    let is_time = matches!(
        data_type,
        DataType::Timestamp(..) | DataType::Date32 | DataType::Date64
    );
    if !is_time {
        bail!(
            "model '{}' sets delete_missing and keep_history, which end a row at the time of the \
             run, but its updated_at is {}, not a timestamp or a date",
            model.name,
            type_name(&data_type)
        );
    }
    let keys = names(&model.unique_key);
    let found = SelectKeys {
        model,
        select: select.clone(),
        may_be_empty: refresh.full_refresh,
    };
    // A new row was read at another time than the keys, so it counts as found.
    let found = found.read(&refresh.plans).await?;
    let found = found.union_distinct(new.select_columns(&keys)?)?;
    let own: Vec<String> = (0..keys.len()).map(|i| format!("{OWN}key_{i}")).collect();
    let mut columns: Vec<Expr> = keys
        .iter()
        .zip(&own)
        .map(|(key, own)| ident(*key).alias(own))
        .collect();
    columns.push(lit(true).alias(IS_FOUND));
    let joined =
        found
            .select(columns)?
            .join(versions, JoinType::Right, &names(&own), &keys, None)?;
    let is_valid = ident(VALID_TO).is_null();
    let is_gone = ident(IS_FOUND).is_null().and(is_valid.clone());
    if model.max_deleted.is_some() && !refresh.full_refresh {
        let ended = joined.clone().filter(is_gone.clone())?.count().await?;
        let valid = joined.clone().filter(is_valid)?.count().await?;
        max_deleted::check(model, ended, valid, &max_deleted::full_refresh(model))?;
    }
    let now = ScalarValue::TimestampSecond(Some(refresh.now), Some("+00:00".into()));
    // A source's clock may be ahead of this one.
    let now = greatest(vec![cast(lit(now), data_type), ident(VALID_FROM)]);
    let end = when(is_gone, now).otherwise(ident(VALID_TO))?;
    in_columns_of(&select, joined.with_column(VALID_TO, end)?)
}

fn end_type(select: &DataFrame) -> Result<DataType> {
    let field = select.schema().field_with_unqualified_name(VALID_TO)?;
    Ok(field.data_type().clone())
}

/// `rows` with the columns of `select` only, in its order and types.
pub(super) fn in_columns_of(select: &DataFrame, rows: DataFrame) -> Result<DataFrame> {
    let columns: Vec<Expr> = select
        .schema()
        .fields()
        .iter()
        .map(|f| cast(ident(f.name()), f.data_type().clone()).alias(f.name()))
        .collect();
    Ok(rows.select(columns)?)
}

fn names(columns: &[String]) -> Vec<&str> {
    columns.iter().map(String::as_str).collect()
}
