# Configuration

A project is a folder with a `pqflow.toml` and a `models/` directory:

```toml
# Where model outputs go: a local folder or s3://, gs://, az://
output_dir = "target/pqflow"   # or "${PQFLOW_OUTPUT_DIR:-target/pqflow}" (see "Environment variables")

# Optional: cap the memory `pqflow run` uses, in MB or GB (see "Memory limits")
memory_limit = "2GB"

# Optional: one run at a time on a remote output_dir (see "Locking a remote output_dir")
# remote_lock = true

# Optional: calculate amounts with numbers such as 1.19 exactly (see "Exact amounts")
# exact_decimals = true

# Optional: leave the tests of sources out of `pqflow run --test` (see "Test the sources first")
# test_sources = false

# Optional: compute large models on a Ballista cluster (see "Large models on a cluster")
# [cluster]
# scheduler = "${PQFLOW_SCHEDULER}"
# min_input = "10GB"

# Optional: keep the last N replaced outputs of every model (see "Snapshots and rollback")
keep_snapshots = 3

# Optional: keep what the last N runs did, for queries (see "A history of runs")
# keep_runs = 100

# Optional: defaults for `$key` in model SQL (see "Variables")
# [vars]
# country = "US"

# Optional: keys for `hmac` in SQL, each from the environment (see "Pseudonyms")
# [keys]
# pseudonyms = "${PSEUDONYM_KEY}"

# Optional: Parquet write defaults for every model (see "Parquet write options")
compression = "zstd(3)"
max_row_group_size = 100000
bloom_filter_columns = ["customer_id"]
statistics = "page"
max_page_rows = 20000
writer_version = "1.0"

# Each source becomes a table models can select from. Optional, as is every other table
[sources]
orders    = "data/orders.parquet"
customers = "data/customers.parquet"
# or a table with a freshness limit for `pqflow test`
events    = { path = "data/events.parquet", freshness = "24h" }
# CSV, JSON, Arrow, Excel and XML files work too (see "Sources and formats")
refunds   = { path = "data/refunds.csv", delimiter = ";", has_header = true }
# one tab of a Google Sheet (see "Google Sheets"; needs the google-sheets feature)
budget    = { type = "google_sheet", url = "https://docs.google.com/spreadsheets/d/<id>/edit#gid=0" }
# what a web API answers (see "Web APIs")
tickets   = { type = "http_api", url = "https://api.example.com/tickets", token = "${API_TOKEN}" }
# one database table (see "Databases"; each type needs its Cargo feature)
sales     = { type = "postgres", connection = "${SALES_DB_URL}", table = "public.sales" }
# the same with a connection that has a name (see "Connections")
invoices  = { connection = "billing", table = "public.invoices" }

# Optional: databases that several sources or models use
[connections]
billing = { type = "postgres", connection = "${BILLING_DB_URL}" }

# Optional per-model settings (or put them in a `-- pqflow:` header in the model)
[models.customer_revenue]
partition_by = ["country"]

# Optional checks of columns and their values for `pqflow test`
[tests.customer_revenue]
customer_id = ["not_null", "unique"]
revenue = [{ range = { min = 0 } }]

# Optional model unit tests for `pqflow test` (see Unit tests)
[unit_tests.stg_orders_drops_cancelled]
model = "stg_orders"
```

A source is a path string or a table with `path` and the optional keys `freshness`, [`sample_by`](running.md#try-a-project-with-a-few-days-of-data), `format`, [`file_name`](sources.md#the-file-of-each-row),
`compression` and [`encoding`](sources.md#files-that-arent-utf-8) (CSV and JSON), `has_header` (CSV and Excel), `delimiter` (CSV), `columns` ([CSV](sources.md#the-types-of-csv-columns), [fixed columns](sources.md#fixed-columns), [XML](sources.md#xml) and [JSON](sources.md#the-types-of-json-columns)), `sheet` (Excel), [`rows`](sources.md#xml) (XML), [`skip_lines`, `leave_out_lines`](sources.md#lines-that-are-no-rows) (CSV and [fixed columns](sources.md#fixed-columns)), [`uneven_lines`](sources.md#lines-that-are-no-rows) (CSV), [`files`](sources.md#files-with-other-names) (folders) and [`all_files`](sources.md#delta-and-iceberg-tables);
no other key is allowed ([formats](sources.md#sources-and-formats)). A table with `type = "google_sheet"` is
a [Google Sheet](sources.md#google-sheets) and takes only `type`, `url`, `sheet`, `freshness` and `sample_by`; one with `type = "http_api"` is a [web API](sources.md#web-apis); one with `type =
"postgres"`, `"mysql"`, `"sqlite"`, `"duckdb"`, `"clickhouse"`, `"mssql"`, `"oracle"`, `"flight_sql"`, `"odbc"`, `"adbc"`, `"mongodb"` or `"cassandra"` is a [database table](sources.md#databases) and takes only `type`,
`connection`, `table`, `freshness` and `sample_by`, with `columns` for [MongoDB](sources.md#mongodb), and `driver` and `options` for [ADBC](sources.md#adbc). `freshness` is a whole number above zero: `24h`, `6 hours`, `3 days` (`1 hour` and
`1 day` for one). For a source with a `type` it is
`{ column = "updated_at", within = "24h" }` ([freshness of databases, web APIs and sheets](testing.md#freshness-of-databases-web-apis-and-sheets)). `sample_by` is the
column that `run --sample` goes by, or `false` to read the source whole. A bad value fails every command that loads the project.

`keep_runs` is a whole number, 0 by default: how many runs and tests the [history of runs](running.md#a-history-of-runs) has.

`remote_lock` is `true` or `false`, the default: whether commands lock a remote `output_dir` while they write to it
([locking a remote output_dir](outputs.md#locking-a-remote-output_dir)).

`exact_decimals` is `true` or `false`, the default: whether a number with a point is a `DECIMAL` where it is calculated with
one ([exact amounts](models.md#for-the-whole-project-exact_decimals)). Changing it builds every table once.

`test_sources` is `true`, the default, or `false`: whether `pqflow run --test` [tests the sources](testing.md#test-the-sources-first) before
the models that read them. `pqflow test` always does.

A key or a table that pqflow doesn't know is an error. At the top level it names the known one that is nearest:
`[test.stg_orders]` instead of `[tests.stg_orders]` would otherwise pass for a project whose checks run. So don't keep settings
of your own in this file.

| Model setting | Values | Default |
|---------------|--------|---------|
| `partition_by` | column names ([some characters](models.md#partitioned-output) can't be in them) | none: one `.parquet` file |
| `materialized` | `table`, `incremental` or `view` | `table` |
| `updated_at` | the timestamp column incremental runs filter on | required when incremental, unless `unique_key` is set: then a run [compares the rows](models.md#without-a-column-that-says-when-a-row-changed) |
| `lookback` | `"N days"`: rebuild the newest N days of a date partition | none: plain append |
| `refresh` | `[{ within = "N days", every = "run" or "N days" }, ...]`: age tiers for a date partition ([tiered refresh](models.md#tiered-refresh-refresh)) | none; not with `lookback` |
| `target_rows_per_file` | most rows in one file (directory outputs only) | none: DataFusion decides |
| `on_schema_change` | `fail`, `append_new_columns` or `widen`: whether an incremental append may add columns, and with `widen` also give one a [wider type](models.md#adding-columns-on_schema_change) | `fail` |
| `on_vars_change` | `rebuild` or `append`: whether a new value of a variable rebuilds an incremental model or [adds to it](models.md#a-day-per-run-on_vars_change) | `rebuild`; not with `refresh` |
| `full_refresh` | `false`: `--full-refresh` and a new value of a variable don't rebuild the model, which keeps [rows that its source no longer has](models.md#keeping-rows-that-the-source-forgets-full_refresh) | `true`; incremental only |
| `memory_limit` | a quoted size in MB or GB, such as `"512MB"`: this model's own memory pool ([memory limits](running.md#memory-limits)) | none: the run-wide limit, if any; not with `view` |
| `keep_snapshots` | whole number: replaced outputs to keep ([snapshots](outputs.md#snapshots-and-rollback)) | the top-level `keep_snapshots`, else 0; not with `view` |
| `compression` | a Parquet codec: `uncompressed`, `snappy`, `gzip(n)`, `brotli(n)`, `lz4`, `zstd(n)`, `lz4_raw` ([Parquet write options](outputs.md#parquet-write-options)) | the top-level value, else DataFusion's (`zstd(3)`); not with `view` |
| `max_row_group_size` | positive whole number: most rows in a row group | the top-level value, else DataFusion's (1,048,576); not with `view` |
| `bloom_filter_columns` | non-empty list of output columns that get a bloom filter | the top-level value, else none; not with `view` |
| `statistics` | `none`, `chunk` or `page` | the top-level value, else DataFusion's (`page`); not with `view` |
| `max_page_rows` | most rows in one data page, a positive whole number ([when it helps](outputs.md#which-write-options-help)) | the top-level value, else DataFusion's (20,000); not with `view` |
| `writer_version` | `"1.0"` or `"2.0"`, the Parquet format version | the top-level value, else `"1.0"`; not with `view` |
| `encodings` | column to encoding, e.g. `{ order_id = "delta_binary_packed" }`; per model only | DataFusion's (dictionary first); not with `view` |
| `sort_by` | non-empty list of output columns, each with an optional direction: `["col", "col DESC"]` ([sorted outputs](outputs.md#sorted-outputs-sort_by)) | none; not with `view` |
| `unique_key` | non-empty list of output columns that identify a row ([merging changed rows](models.md#merging-changed-rows-unique_key)) | none: plain append; incremental only, not with `lookback` or `refresh` |
| `delete_when` | an SQL condition on the output's columns, such as `"deleted_at IS NOT NULL"`: a key whose newest row meets it leaves the output ([removing deleted rows](models.md#removing-deleted-rows)) | none: deleted rows stay; only with `unique_key` |
| `delete_missing` | `true`: a key that the SELECT doesn't have any more leaves the output ([removing deleted rows](models.md#removing-deleted-rows)) | `false`; only with `unique_key` |
| `max_deleted` | how many rows a run may delete because the SELECT doesn't have them any more, a number or a share such as `"20%"` ([a limit for what a run deletes](models.md#a-limit-for-what-a-run-deletes-max_deleted)) | none; only with `delete_missing`, `lookback` or `refresh` |
| `erase_when` | an SQL condition like `delete_when`: a key with a row that meets it is removed from the output and the [quarantine](testing.md#bad-rows-in-quarantine) with all versions, and the snapshots that have it are deleted ([erasing a person](models.md#erasing-a-person-erase_when)) | none; only with `unique_key` |
| `keep_history` | `true`: the versions of a row that newer ones replace stay, with `valid_from` and `valid_to` ([keeping the history of a row](models.md#keeping-the-history-of-a-row-keep_history)). Or a list of columns: only a change of one of these [makes a version](models.md#a-history-of-some-columns) | `false`; only with `unique_key` |
| `late` | `"N days"`, or a number such as `1000` for an `updated_at` that is a whole number: how far before its newest row a merge reads again, for rows that arrive after newer ones ([rows that arrive late](models.md#rows-that-arrive-late-late)) | none: from the newest row on; only with `unique_key` |
| `replace` | `before_tests` or `after_tests`: whether `run --test` tests a new output [before it replaces the old one](testing.md#test-before-replacing-replace) | `before_tests`; `after_tests` only for a table or with `unique_key` |
| `max_quarantined` | how many bad rows a run accepts, a number or a share such as `"5%"` of the rows it read ([when too much is bad](testing.md#bad-rows-in-quarantine)) | none: only a build whose rows are all bad fails, if it replaces something; only with a check that has `severity = "quarantine"` |
| `cluster` | `always` or `never`: whether a Ballista cluster computes the model, whatever its input size ([large models](running.md#large-models-on-a-cluster)) | the size decides, when there is a `[cluster]`; not with `view` |
| `tags` | non-empty list of names for groups of models, for `--select tag:hourly` ([tags](models.md#tags)) | none |
| `description`, `owner` | what a row of the model is, and who answers for it, for the [catalog](metrics-and-catalog.md#what-a-table-and-its-columns-mean) | none |
| `publish` | `{ type = "postgres", connection, table }` ([publishing to Postgres](outputs.md#publishing-to-postgres)), the same for `"mysql"`, `"sqlite"`, `"duckdb"`, `"mssql"`, `"oracle"`, `"clickhouse"` and `"mongodb"`, and `{ type = "adbc", driver, connection, options, table }` ([to other databases](outputs.md#publishing-to-other-databases)), `{ type = "file", path, format, compression, has_header, delimiter }` ([to a file](outputs.md#publishing-to-a-file)), `{ type = "google_sheet", url, sheet }` ([to a Google Sheet](outputs.md#publishing-to-a-google-sheet)), or `{ type = "http", url, method, token, headers, batch_rows, only_new, delete_url, errors }` with the format keys of a file ([over HTTP](outputs.md#publishing-over-http)); for some databases also `together`, a name, to publish [several tables in one transaction](outputs.md#publishing-several-tables-together); or a list of these, to publish [to several places](outputs.md#publishing-to-several-places); not in a model header | none |

## Columns
`[columns.<table>]` says what the columns of a source or a model mean, and can hide their values
([what a table and its columns mean](metrics-and-catalog.md#what-a-table-and-its-columns-mean)):

```toml
[columns.customers]
email = { description = "Where invoices go", tags = ["personal"], mask = "'***'" }
```

| Key | What it is | Default |
|---|---|---|
| `description` | a text for the catalog | none |
| `tags` | a list of names, such as `personal`. The catalog shows which columns of other models are made from a tagged one | none |
| `mask` | an SQL expression that takes the place of each value but NULL ([hide a column](metrics-and-catalog.md#hide-a-column-mask)); only for a model | none |

## Functions
`[functions]` gives an expression a name that SQL can use ([functions of the project](models.md#functions-of-the-project)):

```toml
[functions]
net_amount = { args = ["gross", "rate"], sql = "round(gross / (1 + rate), 2)" }
```

| Key | What it is | Default |
|---|---|---|
| `sql` | one SQL expression, with no names but the `args` | required |
| `args` | the names of its arguments, each of which `sql` uses | none |

## Connections
`[connections]` gives a database a name, so its address is written once, however many tables of it the project
reads or publishes to:

```toml
[connections]
shop    = { type = "postgres", connection = "${SHOP_DB_URL}" }
billing = { type = "postgres", connection = "${BILLING_DB_URL}" }
bi      = { type = "postgres", connection = "${BI_DB_URL}" }

[sources]
shop_orders    = { connection = "shop", table = "public.orders" }
billing_orders = { connection = "billing", table = "public.orders" }

[models.daily_revenue]
publish = { connection = "bi", table = "bi.daily_revenue" }
```

- **Without a `type`, `connection` is a name.** With a `type` it is the address, as in a project that has no
  `[connections]`. Both can be used in one project.
- A connection takes the `type` and `connection` of any [database](sources.md#databases), for
  [ADBC](sources.md#adbc) also `driver` and `options`, and for Postgres, MySQL, ClickHouse, SQL Server and Oracle `timeout`:
  [how long pqflow waits](sources.md#databases) for an answer. `table`, and `columns` for MongoDB, stay with the source or
  `publish`. A key that the connection sets can't be set again next to its name.
- One connection can serve sources and `publish`, if its type can do both. Two are safer: one with a login that may
  only read, and one for publishing.
- Its variables are read only when a source or a model uses it, so one that nothing uses doesn't need them set.
- Moving an address into `[connections]` builds and publishes nothing again.
- It saves writing, not connecting: each source still opens its own connections to the database.

## Environment variables
`output_dir`, each source `path` (short or table form), `url` and `connection`, the `token`, `user`, `password`, `headers`,
`oauth` and `body` of a [web API](sources.md#web-apis), the `driver` and `options` of an [ADBC](sources.md#adbc) source, the top-level
`memory_limit`, the `connection`, `driver` and `options` of [`[connections]`](#connections), and each `[models.<name>]` `memory_limit` and `publish` `connection`, `driver`, `options`, `path`, `url`, `token` or text of `headers` or `oauth`, and the `[cluster]` `scheduler` expand environment variables, so one `pqflow.toml` can serve
every environment:

```toml
output_dir = "${PQFLOW_OUTPUT_DIR:-target/pqflow}"

[sources]
orders = "${PQFLOW_SOURCE_ROOT}/orders/"
```

- `${NAME}` is the variable's value. If it is unset, loading fails naming the key and the variable.
- `${NAME:-default}` uses `default` when the variable is unset or empty. The default is literal
  text up to the first `}`.
- In [`[keys]`](models.md#pseudonyms) a value is `${NAME}` and nothing else, and the variable may be unset until a model uses it.
- `$$` is a literal `$`; a `$` followed by anything else stays as written.
- A value is inserted as text and never expanded again, and it can't change other keys.
- An `output_dir`, source `path`, `url` or `connection`, or `scheduler` that ends up empty fails loading.
- Nothing else expands: model SQL, `[vars]` (use `--vars`), tests, unit tests, metrics and
  `-- pqflow:` headers keep `$` and `${` as written.
- Variables are read when the process starts, so `run --watch` does not pick up a changed one.
- Credentials still come only from the `AWS_*`, `GOOGLE_*` and `AZURE_*` variables.
