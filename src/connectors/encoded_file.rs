//! Writing rows as one file, in the format that a destination's settings name: what `file` and
//! `http` share. Where the file goes, and how it takes the place of an old one, is theirs.

use crate::project::config::{Compression, FileFormat, FileOf, SourceFormat};
use crate::project::connector::Settings;
use crate::util::column_types::{as_text_advice, portable_types};
use crate::util::file_copy::copy_to;
use anyhow::{bail, Error, Result};
use datafusion::common::config::{CsvOptions, JsonOptions};
use datafusion::common::file_options::file_type::FileType;
use datafusion::common::parsers::CompressionTypeVariant;
use datafusion::datasource::file_format::arrow::ArrowFormatFactory;
use datafusion::datasource::file_format::csv::CsvFormatFactory;
use datafusion::datasource::file_format::json::JsonFormatFactory;
use datafusion::datasource::file_format::parquet::ParquetFormatFactory;
use datafusion::datasource::file_format::{format_as_file_type, FileFormatFactory};
use datafusion::prelude::{DataFrame, SessionContext};
use std::sync::Arc;

/// The keys that `Encoding::read` reads.
pub(super) const KEYS: [&str; 4] = ["format", "compression", "has_header", "delimiter"];

pub(super) struct Encoding {
    format: FileFormat,
    compression: Compression,
}

impl Encoding {
    /// What the settings say, else what the name of the file at `path` says.
    pub(super) fn read(settings: &Settings, path: &str) -> Result<Self> {
        let format = FileFormat::read(settings.table(), path, FileOf::Destination);
        let format = format.map_err(Error::msg)?;
        let compression = format.compression.unwrap_or(Compression::guess(path));
        Ok(Self {
            format,
            compression,
        })
    }

    /// Differs for each encoding. It is part of a `target`, which the run state keeps a hash of.
    pub(super) fn target(&self) -> String {
        let FileFormat {
            format,
            compression: _,
            has_header,
            delimiter,
        } = &self.format;
        format!(
            "{} {} {has_header} {delimiter}",
            format.name(),
            self.compression.name()
        )
    }

    /// The `Content-Type` of the file.
    pub(super) fn media_type(&self) -> &'static str {
        match (self.compression, self.format.format) {
            (Compression::Gzip, _) => "application/gzip",
            (Compression::Bzip2, _) => "application/x-bzip2",
            (Compression::Xz, _) => "application/x-xz",
            (Compression::Zstd, _) => "application/zstd",
            (Compression::None, SourceFormat::Csv) => "text/csv",
            (Compression::None, SourceFormat::Json) => "application/x-ndjson",
            (Compression::None, SourceFormat::Arrow) => "application/vnd.apache.arrow.file",
            (Compression::None, SourceFormat::Parquet | SourceFormat::Excel) => {
                "application/vnd.apache.parquet"
            }
        }
    }

    /// `df` as the file holds it, and a context that shares its object stores.
    pub(super) fn prepare(&self, df: DataFrame) -> Result<(DataFrame, SessionContext)> {
        let (df, ctx) = in_order(df)?;
        let df = portable_types(df)?;
        self.check_columns(&df)?;
        Ok((df, ctx))
    }

    /// Writes what `prepare` gave to the file at `url`, and returns the number of rows.
    pub(super) async fn write(&self, df: DataFrame, url: &str) -> Result<u64> {
        let (written, _) = copy_to(df, url, self.file_type(), Some(true), Vec::new()).await?;
        Ok(written)
    }

    fn check_columns(&self, df: &DataFrame) -> Result<()> {
        if self.format.format != SourceFormat::Csv {
            return Ok(());
        }
        let fields = df.schema().fields();
        if let Some(field) = fields.iter().find(|f| f.data_type().is_nested()) {
            bail!(
                "column '{}' has the type {}, which CSV can't hold; {}",
                field.name(),
                field.data_type(),
                as_text_advice(field.name(), field.data_type())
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

/// `df` read by one task, which keeps the order of the rows it reads from files, and a context
/// that shares its object stores.
pub(super) fn in_order(df: DataFrame) -> Result<(DataFrame, SessionContext)> {
    let (mut state, plan) = df.into_parts();
    let options = state.config_mut().options_mut();
    options.set("datafusion.execution.target_partitions", "1")?;
    let ctx = SessionContext::new_with_state(state.clone());
    Ok((DataFrame::new(state, plan), ctx))
}
