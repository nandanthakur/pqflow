//! `columns` of a file source: the types of its columns, and in a `fixed` file where they are.

use super::{Layout, Place, SourceFormat};
use crate::util::declared_types::{declared, file_column_type, table_of};
use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::datatypes::DataType;
use std::collections::BTreeMap;

/// The types by the name of their column, and the places in `layout`.
pub(super) fn columns(
    table: &toml::Table,
    format: SourceFormat,
    layout: &mut Layout,
) -> Result<BTreeMap<String, DataType>, String> {
    let is_fixed = format == SourceFormat::Fixed;
    let Some(columns) = table.get("columns") else {
        return match is_fixed {
            true => Err("a fixed file needs columns, each with a start and a width".into()),
            false => Ok(BTreeMap::new()),
        };
    };
    let mut read = || -> Result<_> {
        let mut types = BTreeMap::new();
        for (name, column) in table_of(columns)? {
            let settings = column.as_table().filter(|_| is_fixed);
            let Some(settings) = settings else {
                if is_fixed {
                    bail!("column \"{name}\" of a fixed file must be a table with a start and a width, such as {{ start = 1, width = 10 }}");
                }
                types.insert(name.clone(), declared(name, column, file_column_type)?);
                continue;
            };
            if let Some(key) =
                (settings.keys()).find(|k| !["type", "start", "width"].contains(&k.as_str()))
            {
                bail!(
                    "column \"{name}\" has an unknown key \"{key}\"; expected type, start or width"
                );
            }
            let data_type = match settings.get("type") {
                Some(data_type) => declared(name, data_type, file_column_type)?,
                None => DataType::Utf8,
            };
            types.insert(name.clone(), data_type);
            layout.places.push(Place {
                column: name.clone(),
                start: count(name, settings, "start")?,
                width: count(name, settings, "width")?,
            });
        }
        layout.places.sort_by_key(|place| place.start);
        Ok(types)
    };
    read().map_err(|e| format!("{e:#}"))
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
