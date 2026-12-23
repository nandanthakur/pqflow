use crate::config::{Compression, Source};
use crate::location::list_meta;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::{plan_err, Column, ScalarValue};
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;
use datafusion::prelude::*;

/// One CSV file of a folder: where to read it and the schema its own header gives.
struct CsvFile {
    path: String,
    url: String,
    schema: SchemaRef,
}

/// Register the CSV folder `url` as `name`, matching columns across files by
/// header name, when its files' headers differ. Returns false, registering
/// nothing, when the files agree (or there are fewer than two): the caller then
/// reads the folder with one listing table.
///
/// With `has_header = false` columns stay positional, so files with different
/// column counts are an error.
pub(crate) async fn register_by_name(
    ctx: &SessionContext,
    name: &str,
    source: &Source,
    url: &str,
    compression: Compression,
) -> Result<bool> {
    let files = read_files(ctx, source, url, compression).await?;
    if files.len() < 2 {
        return Ok(false);
    }
    if !source.has_header {
        check_same_count(name, &files)?;
        return Ok(false);
    }
    // Files that agree in names, order and types are read as one listing table.
    let columns = |f: &CsvFile| -> Vec<(String, DataType)> {
        (f.schema.fields().iter())
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect()
    };
    let first = columns(&files[0]);
    if files.iter().all(|f| columns(f) == first) {
        return Ok(false);
    }
    let union = union_columns(name, &files)?;
    let mut parts = Vec::with_capacity(files.len());
    for file in &files {
        let options = CsvReadOptions::new()
            .has_header(true)
            .delimiter(source.delimiter)
            .file_compression_type(compression.to_file_compression())
            .file_extension("")
            .schema(&file.schema);
        let exprs = union
            .iter()
            .map(|(column, data_type)| {
                Ok(match file.schema.index_of(column) {
                    Ok(_) => Expr::Column(Column::new_unqualified(column)),
                    Err(_) => lit(ScalarValue::try_from(data_type)?),
                }
                .alias(column))
            })
            .collect::<Result<Vec<_>>>()?;
        parts.push(ctx.read_csv(&file.url, options).await?.select(exprs)?);
    }
    let mut parts = parts.into_iter();
    let mut frame = parts.next().expect("two or more files");
    for part in parts {
        frame = frame.union(part)?;
    }
    ctx.register_table(name, frame.into_view())?;
    Ok(true)
}

/// The folder's non-empty `.csv` (or `.csv.<compression>`) files in path order, each with the
/// schema of its own header and rows.
async fn read_files(
    ctx: &SessionContext,
    source: &Source,
    url: &str,
    compression: Compression,
) -> Result<Vec<CsvFile>> {
    let table_url = ListingTableUrl::parse(url)?;
    let store = ctx.runtime_env().object_store(&table_url)?;
    let state = ctx.state();
    let mut metas = list_meta(&store, table_url.prefix())
        .await
        .map_err(|e| DataFusionError::External(e.into()))?;
    let suffix = format!(".csv{}", compression.extension());
    metas.retain(|meta| meta.location.as_ref().ends_with(&suffix));
    // Empty files have no header to read.
    metas.retain(|meta| meta.size > 0);
    metas.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
    let format = CsvFormat::default()
        .with_has_header(source.has_header)
        .with_delimiter(source.delimiter)
        .with_file_compression_type(compression.to_file_compression());
    let store_url = table_url.object_store();
    let mut files = Vec::with_capacity(metas.len());
    for meta in metas {
        let schema = format
            .infer_schema(&state, &store, std::slice::from_ref(&meta))
            .await?;
        let root = store_url.as_str().trim_end_matches('/');
        files.push(CsvFile {
            path: format!("{root}/{}", meta.location),
            url: format!("{root}/{}", encode_path(meta.location.as_ref())),
            schema,
        });
    }
    Ok(files)
}

/// `path` as the path of a URL: each segment percent-encoded, so a `#`, `?`,
/// space or `%` in a file name stays part of the name.
fn encode_path(path: &str) -> String {
    path.split('/')
        .map(|segment| {
            segment
                .bytes()
                .map(|b| match b {
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                        (b as char).to_string()
                    }
                    _ => format!("%{b:02X}"),
                })
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn check_same_count(name: &str, files: &[CsvFile]) -> Result<()> {
    let first = &files[0];
    let expected = first.schema.fields().len();
    match files.iter().find(|f| f.schema.fields().len() != expected) {
        Some(file) => plan_err!(
            "source '{name}' has no header, so its columns are matched by position, but {} \
             has {} columns and {} has {expected}",
            file.path,
            file.schema.fields().len(),
            first.path
        ),
        None => Ok(()),
    }
}

/// Every column of every file, the first file's in header order, then each new
/// one as it first appears. A column's type must be the same in every file.
fn union_columns(name: &str, files: &[CsvFile]) -> Result<Vec<(String, DataType)>> {
    let mut columns: Vec<(String, DataType, &str)> = Vec::new();
    for file in files {
        for field in file.schema.fields() {
            match columns.iter().find(|(n, _, _)| n == field.name()) {
                Some((column, data_type, first)) if data_type != field.data_type() => {
                    return plan_err!(
                        "source '{name}' column '{column}' is {data_type} in {first} but {} in {}",
                        field.data_type(),
                        file.path
                    );
                }
                Some(_) => {}
                None => columns.push((
                    field.name().clone(),
                    field.data_type().clone(),
                    file.path.as_str(),
                )),
            }
        }
    }
    Ok(columns.into_iter().map(|(n, t, _)| (n, t)).collect())
}
