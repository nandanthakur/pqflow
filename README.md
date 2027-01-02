# <img src="docs/logo.svg" alt="pqflow" width="320">

**Turn files, spreadsheets and database tables into clean, tested Parquet tables with SQL.**

pqflow is a dbt-style transformation runner written in Rust on
[Apache DataFusion](https://datafusion.apache.org/). You write one `SELECT` per model,
and pqflow works out the order, runs the models and writes the results as Parquet. It can
also publish them to a database, a file, a Google Sheet or a web service. It runs as a
single binary: no database server, warehouse, JVM or Python needed.

![How pqflow works: it reads files, Google Sheets, web APIs and databases, from local disk, the web, Amazon S3, Google Cloud or Azure; plans, builds, swaps in and tests the models you write in SQL, on Apache DataFusion; and writes Parquet tables, with optional copies in databases, files, Google Sheets and web services](docs/workflow.svg)

- **Only what changed is rebuilt**, and [incremental models](docs/models.md) rewrite only the rows or
  partitions that need it.
- **A failed run keeps the old tables.** Each output is [swapped in](docs/outputs.md#output-safety) once it is
  complete, and [snapshots](docs/outputs.md#snapshots-and-rollback) can bring back an earlier one.
- **Bad rows stop early.** `pqflow run --test` [tests each model](docs/testing.md#test-during-the-run)
  before anything is published or built from it, and a check can put
  [only the bad rows aside](docs/testing.md#bad-rows-in-quarantine).
- **Try a change before production has it.** See [what a run would do](docs/running.md#see-what-a-run-would-do) and why, build
  [only what differs](docs/running.md#try-a-change-without-building-everything), and
  [compare the rows](docs/running.md#compare-with-another-output).
- **Large models have a place to go**: spill to disk within a [memory limit](docs/running.md#memory-limits), or
  run on a [Ballista cluster](docs/running.md#large-models-on-a-cluster).
- **Use it from Rust** as a [library](docs/library.md), with
  [sources and destinations of your own](docs/connectors.md).

## What it connects to

| | Reads | Writes |
|---|---|---|
| **Files** | Parquet, CSV, JSON, Arrow, Excel, XML | Parquet, CSV, JSON, Arrow |
| **Databases** | Postgres, MySQL, SQLite, DuckDB, ClickHouse, SQL Server, Oracle, MongoDB, Cassandra, and any with Arrow Flight SQL or an ADBC or ODBC driver | Postgres, MySQL, SQLite, DuckDB, ClickHouse, SQL Server, Oracle, MongoDB, and Postgres through an ADBC driver |
| **Spreadsheets and web** | Google Sheets, web APIs with JSON, files over `https://` | Google Sheets, a web service over HTTP |
| **Storage** | local disk, Amazon S3, Google Cloud Storage, Azure | the same |

Files, storage and web APIs work in every build. Google Sheets and each database are Cargo features, off by default, to
keep the build small: `cargo build --features postgres,google-sheets`. The
[container image](docs/deploying.md) has the most common ones. See [sources](docs/sources.md) and
[publishing](docs/outputs.md#publishing-to-postgres).

## Quick start
You need a [Rust toolchain](https://rustup.rs). Then, from the repository root:

```bash
cargo build              # the first build takes about 4 minutes (DataFusion is big)
cargo run -- gen-data    # sample data: 100k orders and 1k customers
cargo run -- run         # build every model
```

You'll see one line per model and a summary:

```
✓ stg_orders                 94,948 rows   827.3 KB    143ms  -> ./target/pqflow/stg_orders.parquet
✓ customer_revenue            1,000 rows    13.7 KB     39ms  -> ./target/pqflow/customer_revenue.parquet
✓ top_customers                  12 rows     9.9 KB     11ms  -> ./target/pqflow/top_customers
done: 3 models, 95,960 rows written, 850.8 KB, 218ms
```

Then check the data and look at it:

```bash
cargo run -- test
cargo run -- query "SELECT country, SUM(revenue) AS revenue FROM customer_revenue GROUP BY 1"
```

> **Tip:** `cargo install --path .` puts a `pqflow` binary on your `PATH`, so you can
> type `pqflow run` instead of `cargo run -- run`. The rest of the docs use `pqflow`.
> Without Rust, take the program of a [release](docs/deploying.md#without-a-container).

## Your first model
A model is a file in `models/` holding a single `SELECT`. Its file name is its table name.

1. Create `models/orders_by_status.sql`:

   ```sql
   -- Orders and revenue per status
   SELECT status, COUNT(*) AS orders, SUM(amount) AS revenue
   FROM stg_orders
   GROUP BY status
   ```

2. Check where it fits. pqflow reads the SQL, sees `stg_orders`, and places the new
   model after it:

   ```bash
   pqflow dag
   ```

3. Build it, plus anything it needs that hasn't been built yet:

   ```bash
   pqflow run --select +orders_by_status
   ```

4. Query it like any other table:

   ```bash
   pqflow query "SELECT * FROM orders_by_status"
   ```

That's the whole loop. A model can read sources, other models, or both, and there is no
run order to maintain by hand.

## Commands

| Command | What it does |
|---------|--------------|
| `pqflow run` | Builds the models that changed, in dependency order; `--test` also tests them, `--dry-run` only shows what would be built, `--watch` repeats when a file changes |
| `pqflow test` | Runs unit tests, data tests and freshness checks |
| `pqflow query "<sql>"` | Runs SQL against sources and built models |
| `pqflow metric <name>` | Runs a named aggregate |
| `pqflow dag`, `compile`, `catalog` | Show the run order, the plans, or JSON describing the project |
| `pqflow inspect`, `compact`, `rollback`, `rename` | Look into, tidy, restore or rename a built output |
| `pqflow diff <model> <output_dir>` | Shows how an output differs from the one in another `output_dir` |
| `pqflow clean` | Lists and removes what deleted models have left |

[All commands and flags](docs/commands.md)

## Documentation

New to pqflow? The [wiki](https://github.com/nandanthakur/pqflow/wiki) has a [tutorial](https://github.com/nandanthakur/pqflow/wiki/Tutorial), a guide for
[dbt users](https://github.com/nandanthakur/pqflow/wiki/Coming-from-dbt) and [how a run works](https://github.com/nandanthakur/pqflow/wiki/How-a-Run-Works). The guides
below are the reference.

| Guide | What's in it |
|-------|--------------|
| [Commands](docs/commands.md) | every command and flag |
| [Configuration](docs/configuration.md) | `pqflow.toml`, every model setting, environment variables |
| [Sources and storage](docs/sources.md) | Parquet, CSV, JSON, Arrow, Excel, XML, `https://`, Google Sheets, web API and database sources; S3, Google Cloud and Azure storage |
| [Models](docs/models.md) | partitioned output, incremental models, `lookback`, tiered refresh, views, variables |
| [Running models](docs/running.md) | selecting models, trying a change, skipping unchanged ones, parallel runs, memory limits, Ballista clusters, watch mode, run results, telling a data catalogue |
| [Outputs](docs/outputs.md) | safe writes, snapshots and rollback, renamed and deleted models, compaction, sorting, Parquet options, publishing to databases, files and Google Sheets, and over HTTP |
| [Testing](docs/testing.md) | column checks, SQL tests, source freshness, bad rows in quarantine, unit tests, testing during the run |
| [Using pqflow as a library](docs/library.md) | running projects from a Rust program, with results as values and progress as events |
| [Your own sources and destinations](docs/connectors.md) | adding a type of source or of `publish` from a Rust program |
| [Metrics, catalog and plans](docs/metrics-and-catalog.md) | named aggregates, the project as JSON with column lineage, query plans |
| [Deploying](docs/deploying.md) | container image, Kubernetes, AWS, Azure and Google Cloud |
| [Running in production](docs/production.md) | a guide by workflow, with [an example project](examples/production/) |
| [Troubleshooting](docs/troubleshooting.md) | error messages and what to do about them |
| [What stays the same](docs/compatibility.md) | what you can rely on from one release to the next, and how something goes away; the [changelog](CHANGELOG.md) |
| [Development](docs/development.md) | building, testing and changing pqflow itself, in Docker |
| [Architecture](docs/architecture.md) | the layers and modules of the code, and where new code goes |
| [Security](SECURITY.md) | how to report a vulnerability |
| [Roadmap](docs/roadmap.md) | the milestones pqflow was built in |

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE). The names and logos of other products belong
to their owners; showing them means only that pqflow works with them.
