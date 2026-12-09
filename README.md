# pqflow

A tiny **dbt-for-Parquet** written in Rust on [Apache DataFusion](https://datafusion.apache.org/).
You point it at Parquet files, write SQL models, and get Parquet back. It needs no warehouse, JVM or Python.

```
data/orders.parquet ─┐
                     ├─▶ stg_orders ─▶ customer_revenue ─▶ top_customers
data/customers.parquet ┘                (each model → target/pqflow/<model>.parquet)
```

## Quick start
```bash
cargo build                     # the first build takes ~4 min (DataFusion is big)
cargo run -- gen-data           # 100k orders + 1k customers as Parquet
cargo run -- run                # runs every model
cargo run -- query "SELECT country, SUM(revenue) FROM customer_revenue GROUP BY 1"
```

## Add a model
1. Write `models/my_model.sql`. It can select from any source or any earlier model.
2. Add `"my_model"` to `[models].order` in `pqflow.toml` (milestone M2 makes this step automatic).

See `CLAUDE.md` for the architecture and the roadmap.
