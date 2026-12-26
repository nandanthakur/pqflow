//! The database types as types of source: what `[sources]` sets for a table of one.

use crate::connectors::database::{open, postgres, Database, DatabaseAt, DatabaseType};
use crate::project::connector::{BoxFuture, Opening, Place, Settings, Source, SourceType};
use crate::util::sql::is_table_name;
use anyhow::{anyhow, bail, Error, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::TableProvider;
use std::sync::Arc;

impl SourceType for &'static DatabaseType {
    fn name(&self) -> &str {
        self.name
    }

    fn variables(&self) -> &[&str] {
        &["connection"]
    }

    fn schemes(&self) -> &[&str] {
        DatabaseType::schemes(self)
    }

    /// `{ type = "postgres", connection, table }`, and `columns` where they can be declared.
    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        let takes = match self.column_type() {
            Some(_) => "type, connection, table and columns",
            None => "type, connection and table",
        };
        for key in [
            "path",
            "format",
            "compression",
            "has_header",
            "delimiter",
            "freshness",
        ] {
            if settings.value(key).is_some() {
                bail!(
                    "{key} does not apply to a {} source; it takes only {takes}",
                    self.name
                );
            }
        }
        let connection = settings.text("connection")?;
        let columns = declared_columns(self, settings.value("columns"))?;
        let table = settings.text("table")?;
        if self.takes_any_name() {
            if table.is_empty() || table.contains('\0') {
                bail!("table must be the name of a collection");
            }
        } else if !is_table_name(table) {
            bail!(
                "table \"{table}\" must be an identifier (letters, digits and _, not starting \
                 with a digit), optionally prefixed with one schema name and a dot"
            );
        }
        Ok(Arc::new(Database {
            kind: self,
            table: table.to_string(),
            columns,
            at: self.locate(connection).map_err(Error::msg)?,
        }))
    }
}

impl Source for Database {
    fn open<'a>(&'a self, opening: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        Box::pin(async move { Ok(open(opening.project, opening.name, self).await?) })
    }

    fn place(&self) -> Place {
        Place::Table(self.table.clone())
    }

    fn file(&self) -> Option<&str> {
        self.path()
    }

    fn target(&self) -> Option<String> {
        match &self.at {
            DatabaseAt::Server(connection) if *self.kind == postgres::TYPE => {
                Some(postgres::target(connection, &self.table))
            }
            _ => None,
        }
    }
}

/// `columns = { name = "type" }`, in the order of their names; none when it is absent.
fn declared_columns(
    kind: &DatabaseType,
    columns: Option<&toml::Value>,
) -> Result<Vec<(String, DataType)>> {
    let Some(columns) = columns else {
        return Ok(Vec::new());
    };
    let column_type = kind.column_type().ok_or_else(|| {
        anyhow!(
            "columns does not apply to a {} source: its tables have columns of their own",
            kind.name
        )
    })?;
    let columns = match columns {
        toml::Value::Table(columns) if !columns.is_empty() => columns,
        toml::Value::Table(_) => bail!("columns is empty"),
        other => bail!(
            "columns must be a table such as {{ id = \"bigint\" }}, got {}",
            other.type_str()
        ),
    };
    columns
        .iter()
        .map(|(name, declared)| {
            let text = declared.as_str().ok_or_else(|| {
                let got = declared.type_str();
                anyhow!("column \"{name}\" must have a type in quotes, got {got}")
            })?;
            let data_type = column_type(text).map_err(|e| anyhow!("column \"{name}\": {e}"))?;
            Ok((name.clone(), data_type))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_columns_keep_their_names_and_types() {
        let columns = "\"Odd name\" = \"Decimal(10, 2)\"\nid = \"bigint\"";
        let columns = toml::Value::Table(columns.parse().unwrap());
        let mongodb = DatabaseType::find("mongodb").unwrap();
        let expected = [
            ("Odd name".to_string(), DataType::Decimal128(10, 2)),
            ("id".to_string(), DataType::Int64),
        ];
        assert_eq!(declared_columns(mongodb, Some(&columns)).unwrap(), expected);
    }
}
