//! A connection to the Postgres of `docker-compose.yml`, to look at what a publish left there.

use datafusion_table_providers::sql::db_connection_pool::dbconnection::postgresconn::PostgresConnection;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;
use pqflow::internals::database::{postgres, Connection};
use std::collections::HashMap;

pub struct Postgres(PostgresConnection);

impl Postgres {
    /// Connected as the login that publishes, so it owns the tables.
    pub async fn connect(url: &str) -> Self {
        let c = Connection::parse(&postgres::URL, url).unwrap();
        let params = HashMap::from([
            ("host".to_string(), c.host),
            ("port".to_string(), c.port.to_string()),
            ("user".to_string(), c.user),
            ("pass".to_string(), c.password.unwrap_or_default()),
            ("db".to_string(), c.database),
            ("sslmode".to_string(), c.sslmode.unwrap_or("prefer".into())),
        ]);
        let pool = PostgresConnectionPool::new(to_secret_map(params))
            .await
            .unwrap();
        Self(pool.connect_direct().await.unwrap())
    }

    pub async fn exec(&self, sql: &str) {
        self.0.conn.batch_execute(sql).await.unwrap();
    }

    /// The rows of `SELECT <one text expression>`.
    pub async fn rows(&self, sql: &str) -> Vec<String> {
        let rows = self.0.conn.query(sql, &[]).await.unwrap();
        rows.iter().map(|r| r.get(0)).collect()
    }

    /// The rows of a table in the schema `bi`.
    pub async fn table(&self, table: &str) -> Vec<String> {
        self.rows(&format!("SELECT r::text FROM bi.{table} r ORDER BY 1"))
            .await
    }
}
