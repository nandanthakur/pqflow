//! `columns` of a file source: the types of its columns, how their values are written, and in a
//! `fixed` file where they are.

use super::{Place, SourceFormat, Written};
use crate::util::declared_types::{declared, file_column_type, table_of};
use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::datatypes::DataType;
use std::collections::BTreeMap;

/// What `columns` says.
#[derive(Default)]
pub(super) struct FileColumns {
    /// The type that each is read with: text for one with a format.
    pub(super) types: BTreeMap<String, DataType>,
    pub(super) formats: BTreeMap<String, (DataType, Written)>,
    /// In the order that they have in a line.
    pub(super) places: Vec<Place>,
}

pub(super) fn columns(table: &toml::Table, format: SourceFormat) -> Result<FileColumns, String> {
    let Some(columns) = table.get("columns") else {
        return match format {
            SourceFormat::Fixed => {
                Err("a fixed file needs columns, each with a start and a width".into())
            }
            _ => Ok(FileColumns::default()),
        };
    };
    let columns = table_of(columns).and_then(|columns| {
        let mut read = FileColumns::default();
        for (name, column) in columns {
            read.add(name, column, format)?;
        }
        read.places.sort_by_key(|place| place.start);
        Ok(read)
    });
    columns.map_err(|e| format!("{e:#}"))
}

impl FileColumns {
    fn add(&mut self, name: &str, column: &toml::Value, format: SourceFormat) -> Result<()> {
        let is_fixed = format == SourceFormat::Fixed;
        let Some(settings) = column.as_table() else {
            if is_fixed {
                bail!(
                    "column \"{name}\" of a fixed file must be a table with a start and a width, \
                     such as {{ start = 1, width = 10 }}"
                );
            }
            let data_type = declared(name, column, file_column_type)?;
            self.types.insert(name.to_string(), data_type);
            return Ok(());
        };
        let keys: &[&str] = match is_fixed {
            true => &["type", "format", "start", "width"],
            false => &["type", "format"],
        };
        if let Some(key) = settings.keys().find(|k| !keys.contains(&k.as_str())) {
            let keys = keys.join(", ");
            bail!("column \"{name}\" has the unknown key \"{key}\"; the keys are {keys}");
        }
        let data_type = match settings.get("type") {
            Some(data_type) => declared(name, data_type, file_column_type)?,
            None if is_fixed => DataType::Utf8,
            None => bail!("column \"{name}\" has no type"),
        };
        let read_as = match settings.get("format") {
            None => data_type,
            Some(written) => {
                let written = written
                    .as_str()
                    .with_context(|| format!("format of column \"{name}\" must be a text"))?;
                let written = Written::read(written, &data_type);
                let written = written.map_err(|e| anyhow!("column \"{name}\": {e}"))?;
                self.formats.insert(name.to_string(), (data_type, written));
                DataType::Utf8
            }
        };
        self.types.insert(name.to_string(), read_as);
        if is_fixed {
            self.places.push(Place {
                column: name.to_string(),
                start: count(name, settings, "start")?,
                width: count(name, settings, "width")?,
            });
        }
        Ok(())
    }
}

fn count(name: &str, settings: &toml::Table, key: &str) -> Result<usize> {
    let value = settings
        .get(key)
        .with_context(|| format!("column \"{name}\" has no {key}"))?;
    let count = value.as_integer().and_then(|n| usize::try_from(n).ok());
    count.filter(|n| *n > 0).ok_or_else(|| {
        anyhow!("{key} of column \"{name}\" must be a whole number above zero; the first character of a line is 1")
    })
}
