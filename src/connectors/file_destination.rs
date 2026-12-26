//! Publishing to a file: on the local disk or in a bucket, in the formats of a file source but
//! Excel.
//!
//! The rows go to a staging file next to the published one, which then takes its place in one
//! step: `file_copy` says why. A bucket has no rename, so there the store copies the staged
//! object. Nothing in a file says that pqflow wrote it, so `engine::publish` refuses a path that
//! the project needs, and any other file at the path is replaced.

use crate::project::config::{Compression, FileFormat, FileOf, SourceFormat};
use crate::project::connector::{BoxFuture, Destination, DestinationType, Rows, Settings, Written};
use crate::storage::location::{register_object_stores, Location};
use crate::util::column_types::portable_types;
use crate::util::file_copy::copy_to;
use anyhow::{bail, Context, Error, Result};
use datafusion::common::config::{CsvOptions, JsonOptions};
use datafusion::common::file_options::file_type::FileType;
use datafusion::common::parsers::CompressionTypeVariant;
use datafusion::datasource::file_format::arrow::ArrowFormatFactory;
use datafusion::datasource::file_format::csv::CsvFormatFactory;
use datafusion::datasource::file_format::json::JsonFormatFactory;
use datafusion::datasource::file_format::parquet::ParquetFormatFactory;
use datafusion::datasource::file_format::{format_as_file_type, FileFormatFactory};
use datafusion::prelude::{DataFrame, SessionContext};
use std::path::Path;
use std::sync::Arc;

pub(crate) struct File;

struct PublishedFile {
    /// As written.
    path: String,
    format: FileFormat,
    compression: Compression,
}

impl DestinationType for File {
    fn name(&self) -> &str {
        "file"
    }

    fn variables(&self) -> &[&str] {
        &["path"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>> {
        settings.only(&["path", "format", "compression", "has_header", "delimiter"])?;
        let path = settings.text("path")?;
        check_path(path)?;
        let format = FileFormat::read(settings.table(), path, FileOf::Destination);
        let format = format.map_err(Error::msg)?;
        let compression = format.compression.unwrap_or(Compression::guess(path));
        Ok(Arc::new(PublishedFile {
            path: path.to_string(),
            format,
            compression,
        }))
    }
}

/// Whether `path` can be one file that pqflow writes. DataFusion takes the refused characters for
/// a pattern, or for a part of a URL.
fn check_path(path: &str) -> Result<()> {
    if path.ends_with('/') {
        bail!("path \"{path}\" is a folder; name one file");
    }
    if path.contains(['*', '?', '[', ']', '#', '%']) {
        bail!("path \"{path}\" must not have any of * ? [ ] # %");
    }
    let location = Location::parse(Path::new(""), path)?;
    if location.is_web() {
        bail!("path is a web address, which pqflow only reads");
    }
    if folder_and_name(path).is_none() {
        bail!("path \"{path}\" names no file");
    }
    Ok(())
}

/// The folder of a file, empty when `path` has none, and the file's name. `None` for a bucket.
fn folder_and_name(path: &str) -> Option<(&str, &str)> {
    let start = path.find("://").map_or(0, |at| at + 3);
    match path.rfind('/').filter(|at| *at >= start) {
        Some(at) => Some((&path[..at + 1], &path[at + 1..])),
        None if start > 0 => None,
        None => Some(("", path)),
    }
    .filter(|(_, name)| ![".", ".."].contains(name))
}

impl Destination for PublishedFile {
    fn table(&self) -> &str {
        &self.path
    }

    /// The format is in it, so a changed one publishes the file again.
    fn target(&self) -> String {
        let FileFormat {
            format,
            compression: _,
            has_header,
            delimiter,
        } = &self.format;
        format!(
            "file {:?} {} {} {has_header} {delimiter}",
            self.path,
            format.name(),
            self.compression.name()
        )
    }

    fn file(&self) -> Option<&str> {
        Some(&self.path)
    }

    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        Box::pin(async move {
            let (df, ctx) = in_order(rows.all)?;
            let df = portable_types(df)?;
            self.check_columns(&df)?;
            let to = Location::parse(rows.project, &self.path)?;
            register_object_stores(&ctx, [&to])?;
            if let Some(path) = to.local_path() {
                // Moving a file onto a folder would replace the folder.
                if path.is_dir() {
                    bail!("there is a folder at the path; nothing was changed");
                }
                if let Some(folder) = path.parent() {
                    std::fs::create_dir_all(folder)
                        .with_context(|| format!("creating {}", folder.display()))?;
                }
            }
            let (folder, name) = folder_and_name(&self.path).context("the path names no file")?;
            let staged = format!("{folder}.{name}.staging");
            let staged = Location::parse(rows.project, &staged)?;
            let put = async {
                let (written, _) =
                    copy_to(df, &staged.url(), self.file_type(), Some(true), Vec::new()).await?;
                staged.rename_to(&ctx, &to).await?;
                Ok(written)
            };
            match put.await {
                Ok(rows) => Ok(Written {
                    rows,
                    replaced: true,
                }),
                Err(e) => Err(discard(&staged, &ctx, e).await),
            }
        })
    }
}

/// The error `e`, once the staged file is gone. When it can't be removed, the error says so.
async fn discard(staged: &Location, ctx: &SessionContext, e: Error) -> Error {
    match staged.remove(ctx).await {
        Ok(()) => e,
        Err(left) => e.context(format!("{staged} is left behind ({left:#})")),
    }
}

/// `df` read by one task, which keeps the order of the rows it reads from files, and a context
/// that shares its object stores.
fn in_order(df: DataFrame) -> Result<(DataFrame, SessionContext)> {
    let (mut state, plan) = df.into_parts();
    let options = state.config_mut().options_mut();
    options.set("datafusion.execution.target_partitions", "1")?;
    let ctx = SessionContext::new_with_state(state.clone());
    Ok((DataFrame::new(state, plan), ctx))
}

impl PublishedFile {
    fn check_columns(&self, df: &DataFrame) -> Result<()> {
        if self.format.format != SourceFormat::Csv {
            return Ok(());
        }
        let fields = df.schema().fields();
        if let Some(field) = fields.iter().find(|f| f.data_type().is_nested()) {
            bail!(
                "column '{}' has the type {}, which CSV can't hold; cast it in the model's SQL",
                field.name(),
                field.data_type()
            );
        }
        Ok(())
    }

    fn file_type(&self) -> Arc<dyn FileType> {
        let compression = match self.compression {
            Compression::None => CompressionTypeVariant::UNCOMPRESSED,
            Compression::Gzip => CompressionTypeVariant::GZIP,
            Compression::Bzip2 => CompressionTypeVariant::BZIP2,
            Compression::Xz => CompressionTypeVariant::XZ,
            Compression::Zstd => CompressionTypeVariant::ZSTD,
        };
        let factory: Arc<dyn FileFormatFactory> = match self.format.format {
            SourceFormat::Csv => Arc::new(CsvFormatFactory::new_with_options(CsvOptions {
                has_header: Some(self.format.has_header),
                delimiter: self.format.delimiter,
                compression,
                ..CsvOptions::default()
            })),
            SourceFormat::Json => Arc::new(JsonFormatFactory::new_with_options(JsonOptions {
                compression,
                ..JsonOptions::default()
            })),
            SourceFormat::Arrow => Arc::new(ArrowFormatFactory::new()),
            // `FileFormat::read` refuses Excel.
            SourceFormat::Parquet | SourceFormat::Excel => Arc::new(ParquetFormatFactory::new()),
        };
        format_as_file_type(factory)
    }
}
