//! `unique_key` models: merging changed rows by key into the existing output.
//!
//! The merged rows are the whole new output, written like a table's, so snapshots,
//! `sort_by` and the Parquet settings apply to it.

use crate::dag::Model;
use crate::location::Location;
use crate::outputs::{max_value, read_model};
use crate::parquet_write::{one_writer, Plans};
use crate::row_cache::cache_rows;
use crate::runner::write::Target;
use crate::sql::{newer_than, quote_ident};
use crate::write_checks::check_append_schema;
use anyhow::{bail, Context, Result};
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::expr_fn::count;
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
    model: &Model,
    df: DataFrame,
    target: &Target<'_>,
    updated_at: &str,
    existing: bool,
    plans: &Plans,
) -> Result<DataFrame> {
    let name = &model.name;
    let (out, listed) = (target.out, target.listed());
    if df.schema().has_column_with_unqualified_name(RANK_COLUMN) {
        bail!("model '{name}' has a column named '{RANK_COLUMN}', which unique_key uses");
    }
    let df = if existing {
        let watermark = max_value(ctx, model, out, updated_at, listed).await?;
        check_append_schema(ctx, model, out, &df, listed).await?;
        df.filter(newer_than(updated_at, watermark, true))?
    } else {
        df
    };
    let rows = cache_rows(df, plans)
        .await
        .with_context(|| format!("running model '{name}'"))?;
    let latest = latest_per_key(model, rows, updated_at).await?;
    let merged = if existing {
        let kept = existing_rows_without(ctx, model, out, &latest, listed).await?;
        kept.union(latest)?
    } else {
        latest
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
    let tied = latest
        .clone()
        .aggregate(
            keys.iter().map(ident).collect(),
            vec![count(lit(1)).alias("n")],
        )?
        .filter(ident("n").gt(lit(1i64)))?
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

/// The rows of the existing output whose key is not in `latest`, in `latest`'s
/// columns and types: a column added by `append_new_columns` is missing (NULL),
/// text reads back as a view type, and a partition column written before
/// `partition_types` reads back as text.
async fn existing_rows_without(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    latest: &DataFrame,
    listed: Option<&[String]>,
) -> Result<DataFrame> {
    let old = read_model(ctx, model, out, listed)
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
