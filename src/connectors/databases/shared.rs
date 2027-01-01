//! What several databases use: the connection, reading, and publishing.
//!
//! - `connection`: a server's URL, and errors without its secrets; `file`: the path of a file;
//! - `waits`: how long pqflow waits for an answer;
//! - `scan`: the table DataFusion sees, and which filters the database runs; `join_keys` sends it
//!   the keys of a join;
//! - `select`: the SELECT of those that take SQL; `server`: listing a table's columns first;
//! - `replace`: replacing a table's rows in one transaction; `swap`: for those that can't.

pub(crate) mod connection;
pub(crate) mod file;
#[cfg(feature = "database-scan")]
#[cfg_attr(
    not(any(feature = "database-table", feature = "mongodb")),
    allow(dead_code)
)]
pub(crate) mod join_keys;
#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "sqlite",
    feature = "duckdb",
    feature = "mssql",
    feature = "oracle",
    feature = "clickhouse",
    feature = "mongodb",
    feature = "adbc"
))]
#[cfg_attr(
    not(any(
        feature = "postgres",
        feature = "mysql",
        feature = "sqlite",
        feature = "duckdb",
        feature = "mssql",
        feature = "oracle"
    )),
    allow(dead_code)
)]
pub(crate) mod replace;
// Cassandra uses only how it names a source in errors.
#[cfg(feature = "database-scan")]
#[cfg_attr(
    not(any(feature = "database-table", feature = "mongodb")),
    allow(dead_code)
)]
pub(crate) mod scan;
#[cfg(feature = "database-table")]
pub(crate) mod select;
#[cfg(feature = "database-server")]
pub(crate) mod server;
#[cfg(any(feature = "clickhouse", feature = "mongodb", feature = "adbc"))]
#[cfg_attr(
    not(any(feature = "clickhouse", feature = "mongodb")),
    allow(dead_code)
)]
pub(crate) mod swap;
pub(crate) mod waits;
