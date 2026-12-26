//! DuckDB tables, read from a local file (feature `duckdb`). DuckDB runs inside pqflow, so
//! the connection also keeps it from writing next to the file and from downloading
//! extensions.

use super::{DatabaseType, Form};

const NAME: &str = "duckdb";

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: NAME,
    title: "DuckDB",
    form: Form::File {
        #[cfg(feature = "duckdb")]
        open: Some(|source, table, path, written| {
            Box::pin(read::open(source, table, path, written))
        }),
        #[cfg(not(feature = "duckdb"))]
        open: None,
    },
};

#[cfg(feature = "duckdb")]
pub(crate) use read::{locked, spill_directory};

#[cfg(feature = "duckdb")]
mod read {
    use crate::connectors::databases::shared::select::{Column, Comparable, LibraryError, Pool};
    use crate::connectors::databases::shared::server::{self, decimal, Server};
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::catalog::TableProvider;
    use datafusion::error::DataFusionError;
    use datafusion_table_providers::sql::db_connection_pool::duckdbpool::DuckDbConnectionPoolBuilder;
    use duckdb::AccessMode;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    const DEFAULT_SCHEMA: &str = "main";

    struct DuckDb {
        path: String,
        /// The path as in pqflow.toml.
        written: String,
        /// DuckDB's name for the file. Without it, `sales.orders` in `sales.duckdb` is
        /// ambiguous.
        catalog: String,
    }

    /// `path` is resolved and `written` is as in pqflow.toml; neither may appear in an
    /// error.
    pub(super) async fn open(
        name: &str,
        table: &str,
        path: &str,
        written: &str,
    ) -> datafusion::error::Result<Arc<dyn TableProvider>> {
        if !Path::new(path).is_file() {
            return Err(DataFusionError::Plan(format!(
                "source '{name}': database file not found"
            )));
        }
        let file = DuckDb {
            path: path.to_string(),
            written: written.to_string(),
            catalog: String::new(),
        };
        server::open(file, super::NAME, name, table).await
    }

    /// Where DuckDB may put rows that don't fit in memory; by default that is next to the
    /// file. Each open file needs its own, because the names in it repeat.
    pub(crate) fn spill_directory() -> String {
        static OPENED: AtomicUsize = AtomicUsize::new(0);
        let id = OPENED.fetch_add(1, Ordering::Relaxed);
        let name = format!("pqflow-duckdb-{}-{id}", std::process::id());
        std::env::temp_dir().join(name).display().to_string()
    }

    /// What to say instead of an error about the file's lock, which names the process.
    pub(crate) fn locked(error: &str) -> Option<&'static str> {
        error
            .contains("Could not set lock")
            .then_some("another process has the file open for writing; close it there first")
    }

    impl Server for DuckDb {
        async fn connect(&mut self) -> Result<Box<dyn Pool>, LibraryError> {
            let spill = spill_directory().replace('\'', "''");
            let pool = DuckDbConnectionPoolBuilder::file(&self.path)
                .with_access_mode(AccessMode::ReadOnly)
                .with_min_idle(Some(0))
                .with_instance_setup_query(format!("SET temp_directory = '{spill}'"))
                .with_instance_setup_query("SET autoinstall_known_extensions = false")
                .build()?;
            let pool = server::pool(pool);
            self.catalog = server::text(pool.as_ref(), "SELECT current_database()").await?;
            Ok(pool)
        }

        fn clean(&self, error: &str) -> String {
            if let Some(locked) = locked(error) {
                return locked.into();
            }
            // What follows quotes pqflow's own SQL, which has the file's name in it.
            let error = error.split("\n\nLINE ").next().unwrap_or_default();
            let mut paths = vec![self.path.clone(), self.written.clone()];
            // DuckDB may print the path it resolved itself.
            paths.extend(
                std::fs::canonicalize(&self.path)
                    .ok()
                    .map(|p| p.display().to_string()),
            );
            paths.sort_by_key(|p| std::cmp::Reverse(p.len()));
            paths
                .iter()
                .fold(error.to_string(), |text, path| text.replace(path, "(file)"))
        }

        fn quoted(&self, schema: Option<&str>, table: &str) -> String {
            let catalog = self.catalog.replace('"', "\"\"");
            let schema = schema.unwrap_or(DEFAULT_SCHEMA);
            format!("\"{catalog}\".\"{schema}\".\"{table}\"")
        }

        // DuckDB ignores the case of names, quoted ones too.
        fn columns_sql(&self, schema: Option<&str>, table: &str) -> String {
            let schema = schema.unwrap_or(DEFAULT_SCHEMA);
            format!(
                "SELECT column_name, data_type FROM duckdb_columns() \
                 WHERE database_name = current_database() \
                 AND lower(schema_name) = lower('{schema}') \
                 AND lower(table_name) = lower('{table}') ORDER BY column_index"
            )
        }

        fn column(&self, name: &str, declared: &str) -> Option<Column> {
            Some(column(name, declared))
        }
    }

    /// Any type without an Arrow counterpart is read as DuckDB prints it.
    fn column(name: &str, declared: &str) -> Column {
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        let as_is = |data_type| (data_type, quoted.clone());
        // `infinity` is a day or an instant like any other in the file's encoding.
        let finite = |value: &str| {
            format!("CASE WHEN isinf({quoted}) THEN error('infinite date') ELSE {value} END")
        };
        let timestamp = |unit| (DataType::Timestamp(unit, None), finite(&quoted));
        let ((data_type, select), filter) = match declared {
            "TINYINT" => (as_is(DataType::Int8), true),
            "SMALLINT" => (as_is(DataType::Int16), true),
            "INTEGER" => (as_is(DataType::Int32), true),
            "BIGINT" => (as_is(DataType::Int64), true),
            "UTINYINT" => (as_is(DataType::UInt8), true),
            "USMALLINT" => (as_is(DataType::UInt16), true),
            "UINTEGER" => (as_is(DataType::UInt32), true),
            "UBIGINT" => (as_is(DataType::UInt64), true),
            // Up to 39 digits; the cast fails on a value with more than 38.
            "HUGEINT" | "UHUGEINT" => (
                (
                    DataType::Decimal128(38, 0),
                    format!("CAST({quoted} AS DECIMAL(38, 0))"),
                ),
                false,
            ),
            "BOOLEAN" => (as_is(DataType::Boolean), true),
            "FLOAT" => (as_is(DataType::Float32), false),
            "DOUBLE" => (as_is(DataType::Float64), false),
            "VARCHAR" => (as_is(DataType::Utf8), true),
            "BLOB" => (as_is(DataType::Binary), false),
            "DATE" => ((DataType::Date32, finite(&quoted)), true),
            "TIMESTAMP" => (timestamp(TimeUnit::Microsecond), true),
            "TIMESTAMP_S" => (timestamp(TimeUnit::Second), false),
            "TIMESTAMP_MS" => (timestamp(TimeUnit::Millisecond), false),
            "TIMESTAMP_NS" => (timestamp(TimeUnit::Nanosecond), false),
            "TIMESTAMP WITH TIME ZONE" => (
                (
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    finite(&format!("epoch_us({quoted})")),
                ),
                false,
            ),
            _ => (
                digits(declared).map_or_else(
                    || (DataType::Utf8, format!("CAST({quoted} AS VARCHAR)")),
                    as_is,
                ),
                false,
            ),
        };
        Column {
            name: name.to_string(),
            select: format!("{select} AS {quoted}"),
            filter: filter.then(|| Comparable {
                text: data_type == DataType::Utf8,
                sql: quoted,
                slack: 0,
            }),
            data_type,
        }
    }

    /// `DECIMAL(p,s)`, and not a list of them.
    fn digits(declared: &str) -> Option<DataType> {
        let (precision, scale) = declared
            .strip_prefix("DECIMAL(")?
            .strip_suffix(')')?
            .split_once(',')?;
        decimal(precision, scale)
    }
}
