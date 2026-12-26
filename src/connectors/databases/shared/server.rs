//! What the databases that take pqflow's own SQL share, DuckDB's file among them: listing a
//! table's columns with their declared types, and the connections of
//! `datafusion-table-providers`, which connects and streams rows for most.

use super::select::{failure, label, provider, Abilities, Column, LibraryError, Limit, Pool};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::error::Result;
use std::future::Future;
use std::sync::Arc;

/// What each server does its own way. It holds its connection. The names it is given
/// were checked to be identifiers.
pub(crate) trait Server: Send + Sync + Sized + 'static {
    fn connect(
        &mut self,
    ) -> impl Future<Output = std::result::Result<Box<dyn Pool>, LibraryError>> + Send;

    /// An error's text with nothing of the connection in it.
    fn clean(&self, error: &str) -> String;

    /// The table's quoted name.
    fn quoted(&self, schema: Option<&str>, table: &str) -> String;

    /// A query for the name and the declared type of every column, in order.
    fn columns_sql(&self, schema: Option<&str>, table: &str) -> String;

    /// `None` for a type that can't be read.
    fn column(&self, name: &str, declared: &str) -> Option<Column>;

    /// Whether it gets the keys of a join.
    fn join_keys(&self) -> bool {
        false
    }

    /// The literal a filter compares with, given as standard SQL. `None` keeps the filter
    /// here.
    fn literal(&self, _value: &ScalarValue, standard: String) -> Option<String> {
        Some(standard)
    }
}

#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "duckdb",
    feature = "mssql"
))]
pub(crate) use library::pool;

#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "duckdb",
    feature = "mssql"
))]
mod library {
    use crate::connectors::databases::shared::select::{Pool, Rows};
    use datafusion_table_providers::sql::db_connection_pool::DbConnectionPool;

    struct LibraryPool<T, P>(Box<dyn DbConnectionPool<T, P> + Send + Sync>);

    pub(crate) fn pool<T: 'static, P: 'static>(
        pool: impl DbConnectionPool<T, P> + Send + Sync + 'static,
    ) -> Box<dyn Pool> {
        Box::new(LibraryPool(Box::new(pool)))
    }

    impl<T: 'static, P: 'static> Pool for LibraryPool<T, P> {
        fn query<'a>(&'a self, sql: &'a str) -> Rows<'a> {
            Box::pin(async move {
                let connection = self.0.connect().await?;
                if let Some(connection) = connection.as_async() {
                    return connection.query_arrow(sql, &[], None).await;
                }
                connection
                    .as_sync()
                    .ok_or("the connection can't run queries")?
                    .query_arrow(sql, &[], None)
            })
        }
    }
}

/// Opens the table for the source `name`; `kind` is its `type`.
pub(crate) async fn open(
    mut server: impl Server,
    kind: &str,
    name: &str,
    table: &str,
) -> Result<Arc<dyn TableProvider>> {
    let label = label(name, kind, table);
    let (schema, table) = match table.split_once('.') {
        Some((schema, table)) => (Some(schema), table),
        None => (None, table),
    };
    let connected = server.connect().await;
    let fail = |e: LibraryError| failure(&label, &server.clean(&e.to_string()));
    let pool = connected.map_err(fail)?;
    let listed = names_and_types(pool.as_ref(), &server.columns_sql(schema, table)).await;
    let columns = listed
        .map_err(fail)?
        .into_iter()
        .map(|(column, declared)| {
            server.column(&column, &declared).ok_or_else(|| {
                fail(
                    format!("column '{column}' has the type {declared}, which can't be read")
                        .into(),
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    if columns.is_empty() {
        return Err(fail("table not found, or this user may not see it".into()));
    }
    let from = server.quoted(schema, table);
    let join_keys = server.join_keys();
    let server = Arc::new(server);
    let for_literals = Arc::clone(&server);
    Ok(provider(
        pool,
        Box::new(move |error| server.clean(error)),
        Box::new(move |value, standard| for_literals.literal(value, standard)),
        Abilities {
            limit: Limit::There,
            join_keys,
        },
        label,
        from,
        columns,
    ))
}

/// The Arrow type of `decimal(precision, scale)`; `None` for one Arrow can't hold.
pub(crate) fn decimal(precision: &str, scale: &str) -> Option<DataType> {
    let (precision, scale) = (
        precision.trim().parse().ok()?,
        scale.trim().parse::<i8>().ok()?,
    );
    if scale < 0 {
        return None;
    }
    match precision {
        1..=38 => Some(DataType::Decimal128(precision, scale)),
        39..=76 => Some(DataType::Decimal256(precision, scale)),
        _ => None,
    }
}

/// The one value of a query.
#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
pub(crate) async fn text(pool: &dyn Pool, sql: &str) -> std::result::Result<String, LibraryError> {
    let stream = pool.query(sql).await?;
    let batches = datafusion::physical_plan::common::collect(stream).await?;
    let batch = batches
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .ok_or("the query returned no row")?;
    Ok(array_value_to_string(batch.column(0), 0)?)
}

/// The rows of a query with two text columns.
async fn names_and_types(
    pool: &dyn Pool,
    sql: &str,
) -> std::result::Result<Vec<(String, String)>, LibraryError> {
    let stream = pool.query(sql).await?;
    let mut rows = Vec::new();
    for batch in datafusion::physical_plan::common::collect(stream).await? {
        for row in 0..batch.num_rows() {
            rows.push((
                array_value_to_string(batch.column(0), row)?,
                array_value_to_string(batch.column(1), row)?,
            ));
        }
    }
    Ok(rows)
}
