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
cargo run -- run --full-refresh  # rebuild incremental models from scratch
cargo run -- run --explain      # print each model's physical plan before running it
cargo run -- run -j 1           # one model at a time (default: one per CPU)
cargo run -- run --watch        # rerun what changes until Ctrl-C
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

## Partitioned output
Set `partition_by` to write a model as Hive-style directories
(`<output_dir>/<name>/country=SE/…parquet`) instead of one file, either in `pqflow.toml`:

```toml
[models.top_customers]
partition_by = ["country"]
```

or in a header comment at the top of the model (`partition_by=country,region` and
`partition_by = ["country", "region"]` also work):

```sql
-- pqflow: partition_by=country
SELECT ...
```

Setting it in both places is an error. Each run replaces the model's previous output, so
stale partitions don't linger. Downstream models, `query` and `test` read the directory as
one table; partition columns come back from the directory names, so they're read as text
and appear last.

## Incremental models
An incremental model appends only new rows instead of rebuilding:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
SELECT id, ts, country FROM events
```

(or `materialized = "incremental"` and `updated_at = "ts"` under `[models.<name>]`). The
first run builds everything into `<output_dir>/<name>/`. Later runs find the newest `ts`
already written and append only rows with a strictly greater `ts`, as a new file in that
directory. It combines with `partition_by`.

This is append-only, like dbt's basic incremental mode:
- a changed row with a newer `updated_at` is appended again, not merged in place;
- rows whose `updated_at` equals the current maximum, or is NULL, are not picked up;
- existing files are never rewritten, so after changing the model's SQL or columns run
  `pqflow run --full-refresh` to rebuild incremental models from scratch.

## Run output
Each model prints a line as it finishes, then a summary:

```
✓ stg_orders                 94,961 rows   861.3 KB    132ms  -> ./target/pqflow/stg_orders.parquet
✓ customer_revenue            1,000 rows    14.7 KB     37ms  -> ./target/pqflow/customer_revenue.parquet
✓ top_customers                  12 rows     9.8 KB     11ms  -> ./target/pqflow/top_customers
done: 3 models, 95,973 rows written, 885.8 KB, 206ms
```

Models that don't depend on each other run at the same time, up to `--jobs` (`-j`,
default one per CPU), so their lines can print in any order. If a model fails, the ones
already running finish, nothing new starts, and the run reports the first error.

Rows are what this run wrote (`+146 of 1,146 rows` for an incremental append), size is
bytes on disk across every file of the output, and time covers planning and writing.
`--explain` prints DataFusion's physical plan for each selected model before it runs.

## Watch mode
`pqflow run --watch` runs every model, then checks once a second for changes to
`pqflow.toml`, `models/*.sql` and local source files:

- a changed or new model reruns with everything downstream of it (`model+`);
- a changed source reruns the models that read it, and everything downstream;
- a changed `pqflow.toml` or a deleted model reruns everything.

A failing run prints its error and keeps watching. Sources on S3 aren't watched.
`--watch` combines with `--jobs` but not with `--select`, `--full-refresh` or `--explain`.

## Money is DECIMAL
`gen-data` writes `amount` as `DECIMAL(10, 2)`, so `revenue` sums exactly instead of
printing float noise. Data generated by an older pqflow has a float `amount`; run
`pqflow gen-data` again.

## Object storage (S3)
Sources and `output_dir` can be `s3://bucket/key` instead of local paths:

```toml
output_dir = "s3://my-lake/pqflow"

[sources]
orders = "s3://my-lake/raw/orders.parquet"
```

Everything works the same on S3: selection, partitioned and incremental models, `test`,
`query`, `--explain` and the run stats. Credentials and endpoint come only from the
standard `AWS_*` environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
`AWS_REGION`, and for S3-compatible servers `AWS_ENDPOINT` plus `AWS_ALLOW_HTTP=true`);
pqflow.toml has no place for them. Other schemes (`gs://`, `az://`) aren't supported yet.

### Testing against MinIO
`tests/s3.rs` runs against a local MinIO and is ignored by a plain `cargo test`:

```bash
docker compose up -d        # MinIO on :9000 plus a pqflow-test bucket
scripts/s3-test.sh          # sets MinIO's local defaults and runs the S3 tests
```

MinIO no longer publishes public images, so `docker-compose.yml` uses a release that must
already be in your Docker cache. CI (`.github/workflows/s3-tests.yml`) builds that same
release from source instead.
