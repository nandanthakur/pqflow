//! Reading, registering and replacing the outputs of models.

use crate::dag::Model;
use crate::location::Location;
use crate::output_paths::output_url;
use crate::output_types::{read_output, register_output};
use crate::parquet_footer::read_footer;
use crate::parquet_write::sort_exprs;
use crate::partition_types;
use crate::remote_output::{self, listed_objects};
use crate::vars;
use anyhow::{bail, Context, Result};
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::parquet::file::metadata::PageIndexPolicy;
use datafusion::prelude::*;

/// A finished rebuild replaces the previous output, so stale partitions are
/// never read. The staged output is moved to `out`, then the other layout
/// (`<name>.parquet` or `<name>/`) is removed, so a layout switch leaves no
/// second copy. Touches only those two paths.
pub(crate) async fn swap_in(
    ctx: &SessionContext,
    root: &Location,
    model: &Model,
    staging: &Location,
    out: &Location,
) -> Result<()> {
    swap_layout(
        ctx,
        root,
        &model.name,
        model.writes_directory(),
        staging,
        out,
    )
    .await
}

/// `swap_in` for a named output in the given layout: a directory when
/// `directory`, a `.parquet` file otherwise. `out` is the path of that layout.
pub(crate) async fn swap_layout(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    directory: bool,
    staging: &Location,
    out: &Location,
) -> Result<()> {
    // `rename_to` clears `out` first, so without this nothing would be left.
    if !staging.exists(ctx).await? {
        bail!("nothing was written to {staging}");
    }
    staging.rename_to(ctx, out).await?;
    if directory {
        root.join(&format!("{name}.parquet")).remove(ctx).await
    } else {
        root.join(name).remove(ctx).await
    }
}

/// The largest `column` value in a model's existing output (NULL if none).
pub(crate) async fn max_value(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    column: &str,
    listed: Option<&[String]>,
) -> Result<ScalarValue> {
    let batches = read_model(ctx, model, out, listed)
        .await?
        .aggregate(vec![], vec![max(ident(column))])?
        .collect()
        .await
        .with_context(|| format!("reading the newest {column} of model '{}'", model.name))?;
    match batches.first() {
        Some(batch) if batch.num_rows() > 0 => Ok(ScalarValue::try_from_array(batch.column(0), 0)?),
        _ => Ok(ScalarValue::Null),
    }
}

async fn read_options(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
) -> Result<ParquetReadOptions<'static>> {
    let partition_cols = partition_types::read(ctx, model, out).await?;
    Ok(ParquetReadOptions::default().table_partition_cols(partition_cols))
}

/// Make a model's output queryable by name. Partition columns come back from
/// the directory names, in the types the files record (`partition_types`). An
/// output directory with no files (every partition removed by a lookback run) has no schema to read, so
/// it is not registered and models reading it fail as if it were unbuilt.
///
/// `sorted` says the output was written with the model's current `sort_by`.
/// Only then does a single-file table declare that order, so DataFusion can
/// skip a sort; a stale output would otherwise be returned unsorted. A
/// directory's files are sorted one by one, not across files, so it declares none.
///
/// An output with a `listed` list (a directory in remote storage) is read from
/// exactly the objects on it, not from everything under its path.
pub(crate) async fn register_model(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    sorted: bool,
    listed: Option<&[String]>,
) -> Result<()> {
    let listed = listed.filter(|_| model.writes_directory());
    if model.writes_directory() && !has_data(ctx, out, listed).await? {
        return Ok(());
    }
    let registered = match listed {
        Some(list) => {
            let table = remote_output::listed_table(ctx, model, out, list).await?;
            ctx.register_table(model.name.as_str(), table).map(drop)
        }
        None => {
            let mut options = read_options(ctx, model, out)
                .await
                .with_context(|| format!("registering model '{}'", model.name))?;
            if sorted && !model.writes_directory() && !model.sort_by.is_empty() {
                options = options.file_sort_order(vec![sort_exprs(model)]);
            }
            register_output(ctx, &model.name, &output_url(model, out), options).await
        }
    };
    registered.with_context(|| format!("registering model '{}'", model.name))
}

/// Plan a view's SQL and register it by name; it is read, not stored, so every
/// query sees the current rows of its inputs.
pub(crate) async fn register_view(ctx: &SessionContext, model: &Model) -> Result<()> {
    let df = vars::bind(
        ctx.sql(&model.sql)
            .await
            .with_context(|| format!("planning model '{}'", model.name))?,
        model,
    )?;
    ctx.register_table(model.name.as_str(), df.into_view())
        .with_context(|| format!("registering view '{}'", model.name))?;
    Ok(())
}

/// True if the output directory holds at least one file; an empty one (left
/// by a lookback run that removed every partition) counts as no output. An
/// output with a `listed` list has data when an object on it is there.
pub(crate) async fn has_data(
    ctx: &SessionContext,
    out: &Location,
    listed: Option<&[String]>,
) -> Result<bool> {
    match listed {
        Some(list) => Ok(!listed_objects(ctx, out, list).await?.is_empty()),
        None => Ok(!out.files(ctx).await?.is_empty()),
    }
}

/// `has_data`, but false for an output whose run returned no rows. It is one
/// file without any (`write_empty`), which the next run replaces as if there
/// were no output, so what it holds then is what a first run would write.
pub(crate) async fn has_rows(
    ctx: &SessionContext,
    out: &Location,
    listed: Option<&[String]>,
) -> Result<bool> {
    let files: Vec<(Location, u64)> = match listed {
        Some(list) => listed_objects(ctx, out, list)
            .await?
            .into_iter()
            .map(|(path, meta)| (out.join(&path), meta.size))
            .collect(),
        None if out.local_path().is_none() => out
            .object_metas(ctx)
            .await?
            .into_iter()
            .map(|(object, meta)| (object, meta.size))
            .collect(),
        None => {
            let mut files = Vec::new();
            for file in out.files(ctx).await? {
                let size = file.size(ctx).await?;
                files.push((file, size));
            }
            files
        }
    };
    match files.as_slice() {
        [] => Ok(false),
        [(file, size)] => {
            let footer = read_footer(ctx, file, *size, PageIndexPolicy::Skip)
                .await
                .with_context(|| format!("counting the rows in {file}"))?;
            Ok(footer.file_metadata().num_rows() > 0)
        }
        _ => Ok(true),
    }
}

/// A model's output as a DataFrame: the objects on `listed` when the output
/// has a list, else everything under its path.
pub(crate) async fn read_model(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    listed: Option<&[String]>,
) -> Result<DataFrame> {
    match listed {
        Some(list) => {
            Ok(ctx.read_table(remote_output::listed_table(ctx, model, out, list).await?)?)
        }
        None => {
            let options = read_options(ctx, model, out).await?;
            Ok(read_output(ctx, &output_url(model, out), options).await?)
        }
    }
}

/// Rows in an output of `partitions` partitions; reading one with no files is an error.
pub(crate) async fn total_rows(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    listed: Option<&[String]>,
    partitions: u64,
) -> Result<u64> {
    match partitions {
        0 => Ok(0),
        _ => count_rows(ctx, model, out, listed).await,
    }
}

pub(crate) async fn count_rows(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    listed: Option<&[String]>,
) -> Result<u64> {
    let rows = read_model(ctx, model, out, listed)
        .await?
        .count()
        .await
        .with_context(|| format!("counting rows of model '{}'", model.name))?;
    Ok(rows as u64)
}
