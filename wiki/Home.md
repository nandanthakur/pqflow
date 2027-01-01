<img src="https://raw.githubusercontent.com/nandanthakur/pqflow/main/docs/logo.svg" alt="pqflow" width="320">

**Turn files, spreadsheets and database tables into clean, tested Parquet tables with SQL.**

pqflow is a dbt-style transformation runner written in Rust on [Apache DataFusion](https://datafusion.apache.org/). You write one `SELECT` per model. pqflow works out the order, runs the models and writes each result as Parquet, from a single binary with no database server, warehouse, JVM or Python.

## Start here

| You want to… | Read |
|--------------|------|
| build a small project from an empty folder | [[Tutorial]] |
| know what the words mean | [[Concepts]] |
| pick between table, incremental, `unique_key`, `lookback` and `refresh` | [[Choosing an Update Strategy]] |
| map what you know from dbt | [[Coming from dbt]] |
| know what happens during `pqflow run`, and what a crash leaves behind | [[How a Run Works]] |
| find your way around the code | [[Architecture]] |
| add a model setting or a type of source | [[Extending pqflow]] |
| get a quick answer | [[FAQ]] |

## The wiki and the docs

This wiki explains: a tutorial, the ideas, and how the inside works. The reference for every command, setting and limit is in [`docs/`](https://github.com/nandanthakur/pqflow/tree/main/docs), next to the code. Both change with it: the pages of this wiki are in [`wiki/`](https://github.com/nandanthakur/pqflow/tree/main/wiki), and `main` publishes them. If the two disagree, `docs/` is right.

| Reference | What's in it |
|-----------|--------------|
| [Commands](https://github.com/nandanthakur/pqflow/blob/main/docs/commands.md) | every command and flag |
| [Configuration](https://github.com/nandanthakur/pqflow/blob/main/docs/configuration.md) | `pqflow.toml`, model settings, environment variables |
| [Sources and storage](https://github.com/nandanthakur/pqflow/blob/main/docs/sources.md) | file formats, Google Sheets, web APIs, databases, S3, Google Cloud and Azure |
| [Models](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md) | partitions, incremental models, views, variables |
| [Running models](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md) | selection, trying a change, skipping, memory limits, clusters, watch mode |
| [Outputs](https://github.com/nandanthakur/pqflow/blob/main/docs/outputs.md) | safe writes, snapshots, renamed and deleted models, compaction, Parquet options, publishing to databases, files and Google Sheets, and over HTTP |
| [Testing](https://github.com/nandanthakur/pqflow/blob/main/docs/testing.md) | column checks, SQL tests, freshness, bad rows in quarantine, unit tests, testing during the run |
| [Using pqflow as a library](https://github.com/nandanthakur/pqflow/blob/main/docs/library.md) | running projects from a Rust program |
| [Your own sources and destinations](https://github.com/nandanthakur/pqflow/blob/main/docs/connectors.md) | adding a type from a Rust program |
| [Metrics, catalog and plans](https://github.com/nandanthakur/pqflow/blob/main/docs/metrics-and-catalog.md) | named aggregates, project JSON, query plans |
| [Deploying](https://github.com/nandanthakur/pqflow/blob/main/docs/deploying.md) and [production](https://github.com/nandanthakur/pqflow/blob/main/docs/production.md) | container image, cloud recipes, runbooks |
| [Troubleshooting](https://github.com/nandanthakur/pqflow/blob/main/docs/troubleshooting.md) | error messages and fixes |
