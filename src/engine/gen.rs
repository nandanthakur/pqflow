//! Sample data generator — uses DataFusion SQL + COPY TO, so the data
//! generation itself is a tiny demo of SQL -> Parquet.

use anyhow::Result;
use datafusion::prelude::*;
use std::path::{Path, PathBuf};

/// One file of sample data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SampleFile {
    pub path: PathBuf,
    pub rows: i64,
}

/// Write the sample data below `project` and return its files.
pub async fn generate(project: &Path, orders: i64, customers: i64) -> Result<Vec<SampleFile>> {
    let data = project.join("data");
    std::fs::create_dir_all(&data)?;
    // Plain text columns: other tools can't read the view type VARCHAR maps to.
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false),
    );

    let customers_path = data.join("customers.parquet");
    let sql = format!(
        "COPY (
            SELECT
                value AS customer_id,
                'customer_' || CAST(value AS VARCHAR) AS name,
                CASE value % 4 WHEN 0 THEN 'SE' WHEN 1 THEN 'NO' WHEN 2 THEN 'DK' ELSE 'FI' END AS country
            FROM generate_series(1, {customers})
        ) TO '{}' STORED AS PARQUET",
        customers_path.display()
    );
    ctx.sql(&sql).await?.collect().await?;

    let orders_path = data.join("orders.parquet");
    let sql = format!(
        "COPY (
            SELECT
                value AS order_id,
                CAST(1 + floor(random() * {customers}) AS BIGINT) AS customer_id,
                -- random second within 2026, as milliseconds (1767225600 = 2026-01-01T00:00:00Z)
                to_timestamp_millis(CAST(1767225600 + floor(random() * 31536000) AS BIGINT) * 1000) AS order_ts,
                -- exact money: DECIMAL avoids float noise in sums
                CAST(random() * 500.0 AS DECIMAL(10, 2)) AS amount,
                CASE WHEN random() < 0.05 THEN 'CANCELLED'
                     WHEN random() < 0.2  THEN 'PENDING'
                     ELSE 'COMPLETE' END AS status
            FROM generate_series(1, {orders})
        ) TO '{}' STORED AS PARQUET",
        orders_path.display()
    );
    ctx.sql(&sql).await?.collect().await?;

    let file = |path, rows| SampleFile { path, rows };
    Ok(vec![
        file(customers_path, customers),
        file(orders_path, orders),
    ])
}
