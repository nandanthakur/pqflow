//! `unique_key` models: merging changed rows by key into the existing output.
//!
//! The merged rows are the whole new output, written like a table's, so snapshots,
//! `sort_by` and the Parquet settings apply to it. Rows that were deleted in the source are left
//! out: those that say so (`delete_when`) and those whose key is gone (`delete_missing`).

use crate::outputs::executed_plans::Plans;
use crate::outputs::output::Output;
use crate::outputs::parquet_write::one_writer;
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

/// The rows of a `unique_key` model's whole new output. With an `existing`
/// output, the SELECT's rows at or after its watermark replace the existing
/// rows that share their key. Without one (first run, `--full-refresh`,
/// changed variables) the whole SELECT is used. Among the SELECT's rows the
/// newest `updated_at` of a key wins; identical rows count once.
pub(super) async fn merged_rows(
    ctx: &SessionContext,
    output: &Output<'_>,
    df: DataFrame,
    updated_at: &str,
    existing: bool,
    plans: &Plans,
) -> Result<DataFrame> {
    let model = output.model;
    let name = &model.name;
    if df.schema().has_column_with_unqualified_name(RANK_COLUMN) {
        bail!("model '{name}' has a column named '{RANK_COLUMN}', which unique_key uses");
    }
    let select = model.deletes.missing.then(|| df.clone());
    let df = if existing {
        let watermark = output.max_value(ctx, updated_at).await?;
        check_append_schema(ctx, output, &df).await?;
        df.filter(newer_than(updated_at, watermark, true))?
    } else {
        df
    };
    let rows = cache_rows(df, plans)
        .await
        .with_context(|| format!("running model '{name}'"))?;
    let latest = latest_per_key(model, rows, updated_at).await?;
    // Deleted rows too are taken out of the existing ones, by their key.
    let added = match &model.deletes.when {
        Some(when) => without_deleted(model, latest.clone(), when)?,
        None => latest.clone(),
    };
    let merged = if existing {
        let mut kept = existing_rows_without(ctx, output, &latest).await?;
        if let Some(select) = select {
            kept = still_there(model, kept, select, plans).await?;
        }
        kept.union(added)?
    } else {
        added
    };
    // A union has several partitions, which DataFusion would write as one
    // file each; so would a first build's.
    if model.partition_by.is_empty() {
        return one_writer(merged);
    }
    Ok(merged)
}

/// `rows` with one row per key: the newest `updated_at` wins and identical
/// rows count once. Fails on a NULL key, or on different rows that share a
/// key and its newest `updated_at`.
async fn latest_per_key(model: &Model, rows: DataFrame, updated_at: &str) -> Result<DataFrame> {
    let name = &model.name;
    let keys = &model.unique_key;
    let key_list = keys.join(", ");
    let null_key = keys
        .iter()
        .fold(lit(false), |any, key| any.or(ident(key).is_null()));
    if rows.clone().filter(null_key)?.count().await? > 0 {
        bail!(
            "model '{name}' has rows with a NULL in unique_key ({key_list}); keys cannot be NULL"
        );
    }

    let rank = rows.parse_sql_expr(&format!(
        "RANK() OVER (PARTITION BY {} ORDER BY {} DESC NULLS LAST)",
        keys.iter()
            .map(|k| quote_ident(k))
            .collect::<Vec<_>>()
            .join(", "),
        quote_ident(updated_at)
    ))?;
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
        bail!(
            "model '{name}' has different rows with the same unique_key ({key_list}) and the \
             same newest {updated_at}; it cannot tell which one wins"
        );
    }
    Ok(latest.drop_columns(&[RANK_COLUMN])?)
}

/// The rows that don't meet the condition `when` of `delete_when`; one that is NULL isn't met.
fn without_deleted(model: &Model, rows: DataFrame, when: &str) -> Result<DataFrame> {
    let failed = || {
        format!(
            "model '{}' has a delete_when that is not a condition on its columns",
            model.name
        )
    };
    let deleted = rows.parse_sql_expr(when).with_context(failed)?;
    // DataFusion refuses these too, but only when the rows are written.
    if !find_aggregate_exprs([&deleted]).is_empty() || !find_window_exprs([&deleted]).is_empty() {
        bail!("{}: it is about several rows", failed());
    }
    let data_type = deleted.get_type(rows.schema()).with_context(failed)?;
    if data_type != DataType::Boolean {
        bail!("{}: it is {}", failed(), type_name(&data_type));
    }
    rows.filter(deleted.is_not_true()).with_context(failed)
}

/// The rows of `kept` whose key `select`, the model's whole SELECT, still has.
///
/// The new rows aren't compared, as they were read at another time than the keys: one that came
/// in between would be dropped, and never read again once a later one is in the output.
async fn still_there(
    model: &Model,
    kept: DataFrame,
    select: DataFrame,
    plans: &Plans,
) -> Result<DataFrame> {
    let name = &model.name;
    let keys: Vec<&str> = model.unique_key.iter().map(String::as_str).collect();
    let found = select.select_columns(&keys)?.distinct()?;
    let found = cache_rows(found, plans)
        .await
        .with_context(|| format!("reading the keys of model '{name}'"))?;
    if found.clone().limit(0, Some(1))?.count().await? == 0 {
        bail!(
            "the SELECT of model '{name}' has no rows, so delete_missing would remove every row \
             of its output; if that is right, run `pqflow run --select {name} --full-refresh`"
        );
    }
    // The keys go into the join's hash table: they are smaller than the rows.
    Ok(found.join(kept, JoinType::RightSemi, &keys, &keys, None)?)
}

/// The rows of the existing output whose key is not in `latest`, in `latest`'s
/// columns and types: a column added by `append_new_columns` is missing (NULL),
/// text reads back as a view type, and a partition column written before
/// `partition_types` reads back as text.
async fn existing_rows_without(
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
    let keys: Vec<&str> = model.unique_key.iter().map(String::as_str).collect();
    // The left side goes into the join's hash table, which can't spill: the new
    // keys, not the whole output.
    Ok(latest.clone().select_columns(&keys)?.join(
        old.select(aligned)?,
        JoinType::RightAnti,
        &keys,
        &keys,
        None,
    )?)
}
