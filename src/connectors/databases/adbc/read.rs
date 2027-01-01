//! A table read through an ADBC driver: finding the driver, its connection, the query, and which
//! of its errors may be shown.
//!
//! Databases differ, so nothing is taken on trust: no filter or `LIMIT` is pushed down.
//!
//! A driver is loaded once and never unloaded: those written in Go, such as Snowflake's, leave
//! threads behind that crash the process when their code is gone.

use super::hidden::Hidden;
use super::Driver as Place;
use crate::connectors::databases::shared::select::{
    self, blocking, Abilities, Column, LibraryError, Limit, Pool, Rows,
};
use crate::connectors::databases::shared::waits::Waits;
use adbc_core::error::Error;
use adbc_core::options::{AdbcVersion, OptionDatabase};
use adbc_core::{
    Connection, Database, Driver, Statement, LOAD_FLAG_SEARCH_ENV, LOAD_FLAG_SEARCH_SYSTEM,
    LOAD_FLAG_SEARCH_USER,
};
use adbc_driver_manager::{ManagedConnection, ManagedDatabase, ManagedDriver, ManagedStatement};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::arrow::record_batch::RecordBatchReader;
use datafusion::catalog::TableProvider;
use datafusion::error::Result;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

type Library<T> = std::result::Result<T, LibraryError>;

/// Parts of the names of drivers whose databases quote a name with a backtick. ADBC has no way to
/// ask.
const BACKTICK: [&str; 5] = ["bigquery", "databricks", "mariadb", "mysql", "spark"];

pub(super) async fn open(
    source: &str,
    kind: &str,
    table: &str,
    place: &Place,
) -> Result<Arc<dyn TableProvider>> {
    let label = select::label(source, kind, table);
    let hidden = Arc::new(Hidden::new(&place.options, table));
    let quote = quote(&place.name);
    let from: Vec<_> = table.split('.').map(|part| quoted(part, quote)).collect();
    let from = from.join(".");
    let connect = Connect::new(place, Arc::clone(&hidden));
    let sql = format!("SELECT * FROM {from} WHERE 1 = 0");
    let (adbc, columns) = blocking(move || {
        let adbc = connect.database()?;
        let columns = adbc.columns(&sql, quote)?;
        Ok((adbc, columns))
    })
    .await
    .map_err(|e| select::failure(&label, &hidden.clean(&e.to_string())))?;
    Ok(select::provider(
        Box::new(adbc),
        Box::new(move |error| hidden.clean(error)),
        Box::new(|_, _| None),
        Abilities {
            limit: Limit::Here,
            join_keys: false,
            waits: Waits::default(),
        },
        label,
        from,
        columns,
    ))
}

fn quote(driver: &str) -> char {
    let file = Path::new(driver).file_name().unwrap_or_default();
    let name = file.to_string_lossy().to_ascii_lowercase();
    match BACKTICK.iter().any(|part| name.contains(part)) {
        true => '`',
        false => '"',
    }
}

fn quoted(name: &str, quote: char) -> String {
    let escaped = name.replace(quote, &format!("{quote}{quote}"));
    format!("{quote}{escaped}{quote}")
}

/// The driver of this name, which stays loaded.
fn driver(name: &str) -> std::result::Result<ManagedDriver, Error> {
    static LOADED: LazyLock<Mutex<HashMap<String, ManagedDriver>>> = LazyLock::new(Mutex::default);
    let mut loaded = LOADED.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(driver) = loaded.get(name) {
        return Ok(driver.clone());
    }
    let places = LOAD_FLAG_SEARCH_ENV | LOAD_FLAG_SEARCH_USER | LOAD_FLAG_SEARCH_SYSTEM;
    let driver = ManagedDriver::load_from_name(name, None, AdbcVersion::V110, places, None)?;
    loaded.insert(name.to_string(), driver.clone());
    Ok(driver)
}

pub(super) struct Connect {
    driver: String,
    options: Vec<(OptionDatabase, String)>,
    hidden: Arc<Hidden>,
}

impl Connect {
    pub(super) fn new(place: &Place, hidden: Arc<Hidden>) -> Self {
        let options = place.options.iter();
        Self {
            driver: place.name.clone(),
            options: options
                .map(|(k, v)| (OptionDatabase::from(k.as_str()), v.clone()))
                .collect(),
            hidden,
        }
    }

    pub(super) fn database(self) -> Library<Adbc> {
        let name = &self.driver;
        let mut driver = driver(name)
            .map_err(|e| format!("could not load the ADBC driver '{name}': {}", e.message))?;
        let options = self.options.into_iter().map(|(k, v)| (k, v.into()));
        let database = driver
            .new_database_with_opts(options)
            .map_err(|e| self.hidden.error(&e))?;
        Ok(Adbc {
            database,
            hidden: self.hidden,
        })
    }
}

/// A database that a driver has opened. Every query has a connection of its own.
#[derive(Clone)]
pub(super) struct Adbc {
    pub(super) database: ManagedDatabase,
    hidden: Arc<Hidden>,
}

/// The rows of a query. They go first: not every driver keeps what they come from open for them.
struct Answer {
    rows: Box<dyn RecordBatchReader + Send>,
    _statement: ManagedStatement,
    _connection: ManagedConnection,
}

impl Adbc {
    fn execute(&self, sql: &str) -> Library<Answer> {
        let fail = |e: Error| self.hidden.error(&e);
        let mut connection = self.database.new_connection().map_err(fail)?;
        let mut statement = connection.new_statement().map_err(fail)?;
        statement.set_sql_query(sql).map_err(fail)?;
        let rows = statement.execute().map_err(fail)?;
        Ok(Answer {
            rows,
            _statement: statement,
            _connection: connection,
        })
    }

    /// The columns of what `sql` selects.
    fn columns(&self, sql: &str, quote: char) -> Library<Vec<Column>> {
        let schema = self.execute(sql)?.rows.schema();
        let columns = schema.fields().iter().map(|field| Column {
            name: field.name().clone(),
            data_type: stored(field.data_type()),
            select: quoted(field.name(), quote),
            filter: None,
        });
        Ok(columns.collect())
    }
}

/// The type of a column, given the one its driver reports: Parquet has no seconds.
fn stored(reported: &DataType) -> DataType {
    match reported {
        DataType::Timestamp(TimeUnit::Second, zone) => {
            DataType::Timestamp(TimeUnit::Millisecond, zone.clone())
        }
        DataType::Time32(TimeUnit::Second) => DataType::Time32(TimeUnit::Millisecond),
        other => other.clone(),
    }
}

impl Pool for Adbc {
    fn query<'a>(&'a self, sql: &'a str) -> Rows<'a> {
        let (adbc, sql) = (self.clone(), sql.to_string());
        Box::pin(async move {
            let mut answer = blocking(move || adbc.execute(&sql)).await?;
            let mut builder = RecordBatchReceiverStream::builder(answer.rows.schema(), 2);
            let tx = builder.tx();
            builder.spawn_blocking(move || {
                // All of it, or the thread would take only the rows and the query would end.
                let answer = &mut answer;
                for batch in &mut answer.rows {
                    if tx.blocking_send(Ok(batch?)).is_err() {
                        // The query was dropped, or has all the rows it needs.
                        break;
                    }
                }
                Ok(())
            });
            Ok(builder.build())
        })
    }
}
