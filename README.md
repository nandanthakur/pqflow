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
cargo run -- dag                # shows run order and what each model reads
cargo run -- run                # runs every model in dependency order
cargo run -- run -s stg_orders+  # one model and everything downstream of it
cargo run -- test               # column checks from [tests.*] in pqflow.toml
cargo run -- query "SELECT country, SUM(revenue) FROM customer_revenue GROUP BY 1"
```

## Add a model
Write `models/my_model.sql`. It can select from any source or any other model; pqflow
parses the SQL, works out the dependencies and runs models in order. A dependency cycle
is an error that names the models involved.

See `CLAUDE.md` for the architecture and the roadmap.

## Run part of the DAG
`--select` (`-s`) takes one selector:

| Selector    | Runs |
|-------------|------|
| `model`     | just that model |
| `model+`    | the model and everything downstream of it |
| `+model`    | the model and everything upstream of it |
| `+model+`   | both |

Models outside the selection aren't rebuilt; their last outputs are read instead. If one
hasn't been built yet, pqflow stops before running anything and suggests `+model`.

## Tests
Declare column checks per table (model or source) in `pqflow.toml` and run them with
`pqflow test` after `pqflow run`:

```toml
[tests.stg_orders]
order_id = ["not_null", "unique"]
status   = [{ accepted_values = ["complete", "pending"] }]
```

Each check compiles to a SQL query that returns the bad rows; it passes when that returns
nothing. `unique` and `accepted_values` ignore NULLs (pair them with `not_null`), and
`accepted_values` compares as text, so numeric columns use `["1", "2"]`. Failures print
the query, and `pqflow test` exits non-zero if any check fails.
