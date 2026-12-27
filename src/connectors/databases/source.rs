//! A type of database as a type of source: what `[sources]` sets for a table of one.

use crate::connectors::databases::Database;
use crate::project::connector::{BoxFuture, Opening, Place, Settings, Source, SourceType};
use crate::util::errors::ErrorKind;
use crate::util::sql::is_table_name;
use anyhow::{anyhow, bail, Error, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::TableProvider;
use datafusion::error::DataFusionError;
use std::marker::PhantomData;
use std::sync::Arc;

/// The type of source that reads from a type of database.
pub(crate) struct ReadsFrom<D>(PhantomData<D>);

impl<D> ReadsFrom<D> {
    pub(super) fn new() -> Self {
        Self(PhantomData)
    }
}

/// Connects to the database and gives the table.
pub(crate) type Open<D> = for<'a> fn(&'a DatabaseSource<D>, Opening<'a>) -> Opened<'a>;

type Opened<'a> = BoxFuture<'a, Result<Arc<dyn TableProvider>, DataFusionError>>;

/// One table of a database.
pub(crate) struct DatabaseSource<D: Database> {
    /// An identifier, optionally prefixed with `schema.`; any name in a database of documents.
    pub(super) table: String,
    /// As the source declares them; empty when the database is asked.
    #[cfg_attr(not(feature = "mongodb"), allow(dead_code))]
    pub(super) columns: Vec<(String, DataType)>,
    pub(super) at: D::At,
}

impl<D: Database> SourceType for ReadsFrom<D> {
    fn name(&self) -> &str {
        D::NAME
    }

    fn variables(&self) -> &[&str] {
        &["connection"]
    }

    fn schemes(&self) -> &[&str] {
        D::SCHEMES
    }

    /// `{ type = "postgres", connection, table }`, and `columns` where they can be declared.
    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        let takes = match D::COLUMN_TYPE {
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
                    D::NAME
                );
            }
        }
        let connection = settings.text("connection")?;
        let columns = declared_columns::<D>(settings.value("columns"))?;
        let table = settings.text("table")?;
        if D::COLUMN_TYPE.is_some() {
            if table.is_empty() || table.contains('\0') {
                bail!("table must be the name of a collection");
            }
        } else if !is_table_name(table) {
            bail!(
                "table \"{table}\" must be an identifier (letters, digits and _, not starting \
                 with a digit), optionally prefixed with one schema name and a dot"
            );
        }
        Ok(Arc::new(DatabaseSource::<D> {
            table: table.to_string(),
            columns,
            at: D::locate(connection).map_err(Error::msg)?,
        }))
    }
}

impl<D: Database> Source for DatabaseSource<D> {
    fn open<'a>(&'a self, opening: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        Box::pin(async move {
            let open = D::OPEN.ok_or_else(|| {
                ErrorKind::MissingFeature.error(DataFusionError::Plan(format!(
                    "source '{}' is a {name} source, but this build has no {} support; \
                     rebuild with `cargo build --features {name}`",
                    opening.name,
                    D::TITLE,
                    name = D::NAME
                )))
            })?;
            Ok(open(self, opening).await?)
        })
    }

    fn place(&self) -> Place {
        Place::Table(self.table.clone())
    }

    fn file(&self) -> Option<&str> {
        D::file(&self.at)
    }

    fn target(&self) -> Option<String> {
        D::WRITE.map(|how| (how.target)(&self.at, &self.table))
    }
}

/// `columns = { name = "type" }`, in the order of their names; none when it is absent.
fn declared_columns<D: Database>(columns: Option<&toml::Value>) -> Result<Vec<(String, DataType)>> {
    let Some(columns) = columns else {
        return Ok(Vec::new());
    };
    let column_type = D::COLUMN_TYPE.ok_or_else(|| {
        anyhow!(
            "columns does not apply to a {} source: its tables have columns of their own",
            D::NAME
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
    use crate::connectors::databases::mongodb::Mongodb;

    #[test]
    fn declared_columns_keep_their_names_and_types() {
        let columns = "\"Odd name\" = \"Decimal(10, 2)\"\nid = \"bigint\"";
        let columns = toml::Value::Table(columns.parse().unwrap());
        let expected = [
            ("Odd name".to_string(), DataType::Decimal128(10, 2)),
            ("id".to_string(), DataType::Int64),
        ];
        assert_eq!(
            declared_columns::<Mongodb>(Some(&columns)).unwrap(),
            expected
        );
    }
}
