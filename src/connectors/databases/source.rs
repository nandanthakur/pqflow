//! A type of database as a type of source: what `[sources]` sets for a table of one.

use crate::connectors::databases::shared::waits::Waits;
use crate::connectors::databases::Database;
use crate::project::connector::{
    BoxFuture, Opening, Place, Settings, Source, SourceType, FRESHNESS_NEEDS_COLUMN,
};
use crate::util::declared_types;
use crate::util::errors::ErrorKind;
use crate::util::sql::is_table_name;
use anyhow::{anyhow, bail, Result};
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
    #[cfg_attr(
        not(any(
            feature = "postgres",
            feature = "mysql",
            feature = "clickhouse",
            feature = "mssql",
            feature = "oracle"
        )),
        allow(dead_code)
    )]
    pub(super) waits: Waits,
}

impl<D: Database> SourceType for ReadsFrom<D> {
    fn name(&self) -> &str {
        D::NAME
    }

    fn variables(&self) -> &[&str] {
        D::KEYS
    }

    fn schemes(&self) -> &[&str] {
        D::SCHEMES
    }

    /// `{ type = "postgres", connection, table }`, and `columns` where they can be declared.
    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        let keys = D::KEYS.join(", ");
        let takes = match D::COLUMN_TYPE {
            Some(_) => format!("type, {keys}, table and columns"),
            None => format!("type, {keys} and table"),
        };
        for key in ["path", "format", "compression", "has_header", "delimiter"] {
            if settings.value(key).is_some() {
                bail!(
                    "{key} does not apply to a {} source; it takes only {takes}",
                    D::NAME
                );
            }
        }
        if settings.value("freshness").is_some() {
            bail!(FRESHNESS_NEEDS_COLUMN);
        }
        let at = D::place(settings)?;
        let columns = declared_columns::<D>(settings)?;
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
            at,
            waits: Waits::read(settings, D::KEYS)?,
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

/// The `columns` that a source declares; none when it leaves them out.
fn declared_columns<D: Database>(settings: &Settings) -> Result<Vec<(String, DataType)>> {
    let Some(columns) = settings.value("columns") else {
        return Ok(Vec::new());
    };
    let column_type = D::COLUMN_TYPE.ok_or_else(|| {
        anyhow!(
            "columns does not apply to a {} source: its tables have columns of their own",
            D::NAME
        )
    })?;
    let columns = declared_types::table_of(columns)?.iter();
    columns
        .map(|(name, declared)| {
            let data_type = declared_types::declared(name, declared, column_type)?;
            Ok((name.clone(), data_type))
        })
        .collect()
}
