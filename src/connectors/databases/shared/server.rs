//! What the databases that take pqflow's own SQL share, DuckDB's file among them: listing a
//! table's columns with their declared types, and the connections of
//! `datafusion-table-providers`, which connects and streams rows for most.

use super::select::{failure, label, provider, Abilities, Column, LibraryError, Limit, Pool};
use super::waits::Waits;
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
    /// The `waits` are for the connections that the queries open later.
    fn connect(
        &mut self,
        waits: Waits,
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
    use crate::connectors::databases::shared::select::{LibraryError, Pool, Rows};
    use crate::connectors::databases::shared::waits::Waits;
    use datafusion_table_providers::sql::db_connection_pool::DbConnectionPool;
    use futures::future::BoxFuture;
    use std::future::Future;
    use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

    type Opened<T, P> = Arc<dyn DbConnectionPool<T, P> + Send + Sync>;
    type Opening<T, P> = BoxFuture<'static, Result<Opened<T, P>, LibraryError>>;

    struct LibraryPool<T, P> {
        /// `None` after a connection stopped answering: the library would give it out again.
        opened: Mutex<Option<Opened<T, P>>>,
        open: Box<dyn Fn() -> Opening<T, P> + Send + Sync>,
        waits: Waits,
    }

    /// The pool that `open` gives, now and after a connection of it stopped answering.
    pub(crate) async fn pool<T: 'static, P: 'static, D, F>(
        open: impl Fn() -> F + Send + Sync + 'static,
        waits: Waits,
    ) -> Result<Box<dyn Pool>, LibraryError>
    where
        D: DbConnectionPool<T, P> + Send + Sync + 'static,
        F: Future<Output = Result<D, LibraryError>> + Send + 'static,
    {
        let first: Opened<T, P> = Arc::new(open().await?);
        Ok(Box::new(LibraryPool {
            opened: Mutex::new(Some(first)),
            open: Box::new(move || {
                let opening = open();
                Box::pin(async move { Ok(Arc::new(opening.await?) as Opened<T, P>) })
            }),
            waits,
        }))
    }

    impl<T: 'static, P: 'static> LibraryPool<T, P> {
        fn kept(&self) -> MutexGuard<'_, Option<Opened<T, P>>> {
            self.opened.lock().unwrap_or_else(PoisonError::into_inner)
        }

        async fn opened(&self) -> Result<Opened<T, P>, LibraryError> {
            let kept = self.kept().clone();
            if let Some(pool) = kept {
                return Ok(pool);
            }
            let pool = (self.open)().await?;
            *self.kept() = Some(Arc::clone(&pool));
            Ok(pool)
        }
    }

    impl<T: 'static, P: 'static> Pool for LibraryPool<T, P> {
        fn query<'a>(&'a self, sql: &'a str) -> Rows<'a> {
            Box::pin(async move {
                let connecting = async { self.opened().await?.connect().await };
                let connection = self.waits.connecting(connecting).await?;
                if let Some(connection) = connection.as_async() {
                    return connection.query_arrow(sql, &[], None).await;
                }
                connection
                    .as_sync()
                    .ok_or("the connection can't run queries")?
                    .query_arrow(sql, &[], None)
            })
        }

        fn forget(&self) {
            *self.kept() = None;
        }
    }
}

/// Opens the table for the source `name`; `kind` is its `type`.
pub(crate) async fn open(
    mut server: impl Server,
    kind: &str,
    name: &str,
    table: &str,
    waits: Waits,
) -> Result<Arc<dyn TableProvider>> {
    let label = label(name, kind, table);
    let (schema, table) = match table.split_once('.') {
        Some((schema, table)) => (Some(schema), table),
        None => (None, table),
    };
    let sql = server.columns_sql(schema, table);
    let opened = waits.connecting(async {
        let pool = server.connect(waits).await?;
        let listed = names_and_types(pool.as_ref(), &sql).await?;
        Ok((pool, listed))
    });
    let opened = opened.await;
    let fail = |e: LibraryError| failure(&label, &server.clean(&e.to_string()));
    let (pool, listed) = opened.map_err(fail)?;
    let columns = listed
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
            waits,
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
