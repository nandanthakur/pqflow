# <img src="docs/logo.svg" alt="pqflow" width="320">

**Turn Parquet files into clean, tested Parquet tables with nothing but SQL.**

pqflow is a small, dbt-style transformation runner written in Rust on
[Apache DataFusion](https://datafusion.apache.org/). You write one `SELECT` per model,
and pqflow works out the order, runs the models and writes each result as Parquet. It
needs no database, warehouse, JVM or Python: one binary and your files.

![How pqflow works: you write sources, models and pqflow.toml; pqflow builds the DAG, runs the models stage by stage, and writes Parquet outputs](docs/workflow.svg)

## Contents
- [Quick start](#quick-start)
- [Your first model](#your-first-model)
- [Commands](#commands)
- [Features](#features)
- [Configuration](#configuration)
- [Deploying](#deploying)
- [Running in production](docs/production.md): a guide by workflow, with [an example project](examples/production/)
- [Troubleshooting](#troubleshooting)
- [Development](#development)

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
> type `pqflow run` instead of `cargo run -- run`. The rest of this README uses `pqflow`.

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
| `pqflow gen-data` | Writes sample `orders` and `customers` Parquet files to `data/` |
| `pqflow run` | Builds every model in dependency order |
| `pqflow run -s <selector>` | Builds part of the graph ([selectors](#run-part-of-the-graph)) |
| `pqflow run -j <N>` | Builds at most N models at once (default: one per CPU) |
| `pqflow run --watch` | Rebuilds what changes until you press Ctrl-C |
| `pqflow run --full` | Rebuilds every selected model, even one that is up to date |
| `pqflow run --full-refresh` | Rebuilds incremental models from scratch (`refresh` models: refreshes every partition that is not frozen) |
| `pqflow run --include-frozen` | Also rebuilds the frozen partitions of `refresh` models ([tiered refresh](#tiered-refresh-refresh)) |
| `pqflow run --vars key=value` | Sets a model variable `$key`; repeatable. Also on `compile`, `query` and `test` ([variables](#variables)) |
| `pqflow run --explain` | Prints each model's physical plan before running it |
| `pqflow run --analyze` | Prints each built model's executed plan with per-operator metrics after it writes |
| `pqflow run --results <file>` | Also writes a JSON account of every model's outcome to a local file ([results file](#results-file)) |
| `pqflow inspect <model> [--json]` | Shows how a built output is laid out and which settings its numbers point to ([inspect](#inspect-an-output)) |
| `pqflow compact [model]` | Rewrites directory outputs into fewer files ([compaction](#compaction)) |
| `pqflow test [--unit] [--vars key=value]` | Runs the model unit tests, column checks and source freshness limits from `pqflow.toml`; `--unit` runs only the unit tests ([data tests](#data-tests), [unit tests](#unit-tests)) |
| `pqflow test --results <file>` | Also writes a JSON account of every test's outcome to a local file; works with `--unit` ([results file](#results-file)) |
| `pqflow query [--vars key=value] "<sql>"` | Runs any SQL against sources and built models |
| `pqflow query --as-of <run-id> "<sql>"` | Same, with models read from their snapshot of that run ([snapshots](#snapshots-and-rollback)) |
| `pqflow rollback <model>` | Restores a model's newest snapshot as its output ([snapshots](#snapshots-and-rollback)) |
| `pqflow metric <name> [--by <dimension>]...` | Runs a named aggregate from `pqflow.toml`, optionally grouped ([metrics](#metrics)) |
| `pqflow dag` | Shows the run order and what each model reads |
| `pqflow catalog` | Prints JSON describing every source, model and metric ([catalog](#catalog)) |
| `pqflow compile [--substrait] [--vars key=value]` | Prints each model's reads and optimised plan; `--substrait` also writes Substrait plans ([compile](#compile)) |

To work on a project outside the current directory, put `-p <dir>` before the command:
`pqflow -p ../my-project run`.

## Features

| Feature | What you get |
|---------|--------------|
| [Run part of the graph](#run-part-of-the-graph) | `--select model+`, `+model` and friends |
| [Skipping up-to-date models](#skipping-up-to-date-models) | unchanged models aren't rebuilt |
| [Parallel runs](#parallel-runs) | independent models run at once |
| [Memory limits](#memory-limits) | cap memory per run or model; spill instead of crash |
| [Large models on a cluster](#large-models-on-a-cluster) | a Ballista cluster computes the models that outgrow one machine |
| [Watch mode](#watch-mode) | rebuild on save |
| [Partitioned output](#partitioned-output) | Hive-style `col=value/` directories |
| [Incremental models](#incremental-models) | append only new rows |
| [Merging changed rows](#merging-changed-rows-unique_key) | `unique_key` replaces rows by key |
| [Adding columns](#adding-columns-on_schema_change) | incremental appends may add columns |
| [Late-arriving data: lookback](#late-arriving-data-lookback) | rewrite the last N days' partitions |
| [Tiered refresh](#tiered-refresh-refresh) | rewrite old partitions less often, freeze the oldest |
| [Views](#views) | computed on read, nothing written |
| [Publishing to Postgres](#publishing-to-postgres) | copy a model's result into a database table |
| [Variables](#variables) | `$key` in model SQL, set in `[vars]` or with `--vars` |
| [Compaction](#compaction) | merge small files; cap rows per file |
| [Data tests](#data-tests) | column checks and source freshness |
| [Unit tests](#unit-tests) | test a model's SQL on rows written in `pqflow.toml` |
| [Metrics](#metrics) | named aggregates, grouped on demand |
| [Catalog](#catalog) | JSON of every source, model and metric, with column lineage |
| [Compile](#compile) | plans without running; optional Substrait export |
| [Output safety](#output-safety) | staged writes; raw data can't be overwritten |
| [Snapshots and rollback](#snapshots-and-rollback) | keep replaced outputs, restore one, query it |
| [Run stats and query plans](#run-stats-and-query-plans) | rows, size, time, `--explain` and `--analyze` |
| [Sorted outputs](#sorted-outputs-sort_by) | `sort_by` sorts every write |
| [Parquet write options](#parquet-write-options) | compression, row-group and page size, bloom filters, statistics, column encodings |
| [Inspect an output](#inspect-an-output) | file, column and sort-order facts, with suggested settings |
| [Portable column types](#column-types-other-tools-can-read) | text and timestamps other Parquet tools can read |
| [Exact money](#exact-money) | `DECIMAL` amounts |
| [Sources and formats](#sources-and-formats) | Parquet, CSV, JSON, Arrow and [Excel](#excel-workbooks) sources, local, remote or over HTTPS; CSV and JSON may be compressed; [Postgres, MySQL and SQLite tables](#databases); [Google Sheets](#google-sheets) |
| [Object storage](#object-storage) | `s3://`, `gs://` and `az://` sources and outputs |

### Run part of the graph
`--select` (`-s`) takes one selector:

| Selector  | Runs |
|-----------|------|
| `model`   | just that model |
| `model+`  | the model and everything downstream of it |
| `+model`  | the model and everything upstream of it |
| `+model+` | both |

Models outside the selection aren't rebuilt; their last outputs are read instead. If one
of them hasn't been built yet, pqflow stops before running anything and suggests `+model`.

### Skipping up-to-date models
After a run, pqflow writes `.pqflow-state.toml` into `output_dir`. The next `pqflow run`
skips a model (printing `- name  up to date`) when all of this still holds:

- its SQL and settings (`partition_by`, `materialized` with `updated_at`, `lookback`,
  `refresh`, `target_rows_per_file`) are the same;
- every source it reads has the same path in `pqflow.toml` and the same files, each
  with the same modification time and size (a remote source's objects are listed, and their
  ETags are compared too);
- the outputs of the models it reads have the same files, modification times and sizes,
  and none of them was rebuilt in this run (a `refresh` model that rewrote no partition
  does not count as rebuilt);
- its own output still exists.

A view is never skipped: it is planned on every run, and the models that read it are
skipped or rebuilt by what is under it. A `refresh` model is never skipped either: its
partitions come due as time passes. A model downstream of a `refresh` model is skipped
when its inputs are unchanged, and rebuilt when a partition of that model changed. The file also keeps, for each `refresh` model, when
each of its partitions was last refreshed (a `refreshed` table of date to unix seconds).
A model that fails loses its entry, so it runs again next time. `--select` only considers
the selected models and leaves the other entries in the file as they are.

Upgrading to a pqflow that adds a setting to the fingerprint (as `refresh` did) rebuilds
each model once, because its stored fingerprint no longer matches.

`pqflow run --full` ignores the state: every selected model is rebuilt and the file is
replaced with this run's entries. If the state file can't be parsed (or comes from another
version), `pqflow run` stops before building anything; `--full` rebuilds everything and fixes
it. So does deleting the file of a local `output_dir`.

Good to know:

- A remote `output_dir` (`s3://`, `gs://`, `az://`) keeps the state in the object
  `<output_dir>/.pqflow-state.toml`, loaded at the start of a run and saved after each
  stage. Before a stage builds, the entries of its models are dropped and saved, so a run
  that dies mid-build rebuilds them next time. The save is a conditional put: if the object
  changed since this run read it, the run fails with `two runs overlapped` and the other
  run's state stays. A store that rejects conditional puts (S3 needs `AWS_CONDITIONAL_PUT=etag`)
  gets a plain put and one warning per run; overlaps then go unnoticed. So does a Google
  Cloud Storage server that sends no object generation (the conditional update needs it; pqflow
  asks for it with a head request after a put, and treats an object with another ETag than
  the one just written as an overlap). `--full` still reads
  the object's version first, so it replaces only the state it started from.
- A source that can't be listed (a failed request) is never skipped: the model is built, and
  the build reports what is wrong. A new, changed or deleted object under a remote source
  rebuilds its readers.
- Only modification time and size are compared, not contents. A file whose timestamp is
  put back to an older value with the same size (`cp -p`, `rsync -t`) is not noticed; use
  `--full` after that.
- `--full` is separate from `--full-refresh`, which only restarts incremental models.

### Parallel runs
Models that don't depend on each other run at the same time, up to `--jobs` (`-j`,
default one per CPU). Their lines can print in any order. If a model fails, the models
already running finish, nothing new starts, and you get the first error. Use `-j 1` to
run one model at a time. To cap their memory, see [Memory limits](#memory-limits).

### Memory limits
`memory_limit = "2GB"` at the top of `pqflow.toml` caps the memory `pqflow run` gives
DataFusion's operators. A model can set its own with `memory_limit` in `[models.<name>]`
or a `-- pqflow: memory_limit="512MB"` header (not both; not on a view). A limit is a whole
number above zero and `MB` or `GB` (1024-based), such as `"512MB"` or `"2 GB"`.

- Sorts and aggregates that outgrow the limit spill to the OS temp directory and
  finish. Operators that can't spill, such as the build side of a hash join, fail when
  they reach the limit.
- Each operator uses one partition per 256 MB of the limit, up to the number of CPUs: one
  below `512MB`, which is slower, and all eight on an 8-core machine from `2GB`. Models that
  a stage runs at once divide the run-wide limit first, so three of them under `"2GB"` get
  two partitions each. Fewer `--jobs` or a limit of its own gives a heavy model more.
- A model that fails on its limit stops the run with
  `model '<name>' exceeded its memory_limit of <limit>` (or `the memory_limit of` for the
  run-wide limit) and keeps its previous output.
- The rows that `lookback`, `refresh`, `target_rows_per_file` and `unique_key` models hold
  between steps go to the OS temp directory too. Without a limit they stay in memory.
- The limit covers the memory DataFusion's operators and the Parquet writer track. It
  doesn't cover remote uploads or the process as a whole, which can use two to four times a
  small limit while operators spill, so check a job's real peak before sizing its container.
  A limit of a few MB is too small for the Parquet writer.
- Models without their own limit run in parallel (`--jobs`) and share the run-wide limit.
- A model with its own limit gets a separate pool, so the total can exceed the run-wide
  limit while it runs next to other models.
- Only `run` (and `run --watch`) applies the limit; `query`, `test`, `metric`, `catalog`,
  `compile` and `compact` don't.

### Large models on a cluster
A model that reads more than one machine can handle can run its SELECT on a
[Ballista](https://datafusion.apache.org/ballista/) cluster, DataFusion's distributed engine:

```toml
[cluster]
scheduler = "${PQFLOW_SCHEDULER}"   # df://host:50050
min_input = "10GB"                  # the default

[models.daily_revenue]
cluster = "always"                  # or "never"; also a `-- pqflow:` header
```

It needs a pqflow built with `--features cluster` (the release image isn't) and a Ballista
56 scheduler and workers, which you run ([Kubernetes example](deploy/kubernetes/ballista.yaml)).

**Which models run there.** Those whose input files add up to `min_input` or more, counted
through views. Everything the model reads must be on `s3://`: a local file, `gs://`, `az://`,
`https://`, a database, a Google Sheet or an Excel workbook keeps it on this machine.
`cluster = "always"` skips the size check and fails when workers can't read an input;
`"never"` keeps the model here. A view has no setting: it is computed where the model reading
it runs. `run` ends a cluster model's line with `(cluster)`, and `run --explain` says which
rule decided. `query`, `test`, `metric` and `compile` always work on this machine.

**Workers only compute.** pqflow receives the model's rows, then sorts, writes and swaps the
output itself, so a worker that dies can't leave files or duplicates behind. The scheduler
plans lost work again; if the query still fails, pqflow runs the model once more, then fails
the run and keeps the previous output. A scheduler that can't be reached fails the run and
names the address: pqflow never falls back to this machine.

Before you set one up:

- **Every result row passes through the pqflow machine.** A cluster helps models that read a
  lot and return little, such as aggregates. It doesn't help one that copies most of its input.
  `lookback`, `refresh` and `unique_key` models fetch the rows of their window, then compare here.
- **Small models are often slower there** than on one machine, which is why `min_input` is high.
- **One model uses at most 16 tasks at a time**, so more than 16 worker vCPUs only help
  models that run together.
- **The scheduler has no login or encryption.** Whoever reaches its port can run queries with the
  workers' permissions. Keep it on a private network.
- **Scheduler and workers read S3 with their own identity**, set through `AWS_*` or their
  cloud role. pqflow never sends its credentials. Give them read access to the sources and to
  `output_dir`, and nothing else.
- **pqflow connects to the workers too**, to fetch results, so it must run in their network.
- `memory_limit` covers only what pqflow does here. Workers have their own `--memory-pool-size`.

To try it on this machine, `docker compose --profile cluster up -d` starts MinIO, a scheduler on
`df://localhost:50050` and two workers. Without Docker, `cargo install --locked
ballista-scheduler@56.0.0 ballista-executor@56.0.0` installs both programs.

### Watch mode
`pqflow run --watch` builds everything once, then checks once a second for changes:

| You change | pqflow reruns |
|------------|---------------|
| a model, or add a new one | that model and everything downstream |
| a local source file | the models that read it, and everything downstream |
| `pqflow.toml`, or delete a model | everything |

Watch mode never skips a model, but it records what it builds in `.pqflow-state.toml`,
so a later `pqflow run` can skip them.

Each rebuild takes the [run lock](#output-safety) and releases it afterwards, so an idle
watch holds none. If another command holds it, the rebuild fails with the lock error and
the same changes run again at the next poll.

A failing run prints its error and keeps watching, so you can fix the SQL and save
again. Remote sources and Google Sheets aren't watched. `--watch` works with `--jobs`, but not with
`--select`, `--full`, `--full-refresh`, `--explain` or `--analyze`.

### Partitioned output
Set `partition_by` to write a model as Hive-style directories
(`<output_dir>/<name>/country=SE/…parquet`) instead of one file. Put it in a header
comment at the top of the model:

```sql
-- pqflow: partition_by=country
SELECT ...
```

or in `pqflow.toml`:

```toml
[models.top_customers]
partition_by = ["country"]
```

Use one place or the other, not both. `partition_by=country,region` and
`partition_by = ["country", "region"]` both work for several columns. Each run replaces
the previous output, so stale partitions don't linger. Partition columns appear last and
keep the type the model gave them: dates, whole numbers and booleans, else text. The
directory names hold only text, so each Parquet file records the types in its metadata.

Older versions of pqflow read every partition column back as text. After upgrading:

- A partitioned table is rebuilt once. An incremental model's output reads as text until a
  run writes a new file to it, or `--full-refresh` rebuilds it.
- `day = '2026-01-01'` and `CAST(day AS DATE)` still work. SQL that needs text, such as
  `LIKE`, needs `CAST(day AS VARCHAR)`.
- An incremental model that stored such a column as text fails with `changed type`: run it
  with `--full-refresh`, or cast the column to `VARCHAR` in its SQL.

### Incremental models
An incremental model appends new rows instead of rebuilding everything:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
SELECT id, ts, country FROM events
```

(or `materialized = "incremental"` and `updated_at = "ts"` under `[models.<name>]`).

The first run builds the whole model into `<output_dir>/<name>/`. Each later run finds
the newest `ts` already written and appends only rows with a strictly greater `ts`, as a
new file in that directory. It works together with `partition_by`.

By default this is append-only, like dbt's basic incremental mode:
- a changed row with a newer `updated_at` is appended again, not updated in place;
- rows whose `updated_at` equals the current maximum, or is NULL, aren't picked up;
- existing files are only rewritten by [`pqflow compact`](#compaction) (same rows, fewer
  files), so after changing a model's SQL or columns run
  `pqflow run --full-refresh`. An append checks that the new rows have the same column
  names and types as the existing output (order and nullability don't matter) and
  fails before writing anything, naming the column, if they don't. To let a model grow
  new columns instead, see `on_schema_change` below.

A model can't be both a view and incremental.

#### Adding columns: `on_schema_change`
With the default `on_schema_change = "fail"`, an append whose SELECT adds a column fails.
Set `on_schema_change = "append_new_columns"` (header, or `[models.<name>]`; not both) and
the append writes the added columns instead:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
-- pqflow: on_schema_change=append_new_columns
SELECT id, ts, country, channel FROM events
```

Limits:
- Only added columns are allowed. A column missing from the new rows, or one that changed
  type, still fails with the `--full-refresh` hint, and the output is left untouched.
- Rows in older files read the added column as NULL, even if the SELECT declares it
  `NOT NULL`. Queries, later models, `pqflow catalog`, `lookback` runs and
  `pqflow compact` all see the merged columns.
- With `partition_by`, newly written partitions carry the column and older ones read NULL.
  With `lookback`, the rewritten window carries it and partitions outside the window
  read NULL until they are rewritten.
- On a model that is not incremental the setting has no effect, and `--full-refresh`
  rebuilds with the new columns under either value.

#### Merging changed rows: `unique_key`
Set `unique_key` (header, or `[models.<name>]`; not both) to the columns that identify a
row, and an incremental run merges instead of appending, like dbt's `merge` strategy:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
-- pqflow: unique_key=order_id
SELECT order_id, ts, status FROM orders
```

A run reads the SELECT's rows with `updated_at` at or after the output's newest
`updated_at` (so a row *at* the watermark is read again), removes the existing rows that
share a key with them, and writes the remaining rows plus the new ones as the whole new
output, swapped in like a table (so `keep_snapshots` and `pqflow rollback` work).
A composite key (`unique_key=["a", "b"]`) matches only when every column does.

- Among rows with the same key, the newest `updated_at` wins; rows identical in every
  column count once. Two different rows with the same key and the same newest
  `updated_at` fail the model, naming the key columns, because pqflow can't tell which
  wins. A NULL in a key column of a row the run reads fails it too. Both checks also
  apply to the first run and to `--full-refresh`, which build the whole output from the
  SELECT. A failed model keeps its previous output.
- A changed `[vars]` value rebuilds the whole output, as for other incremental models.
- With `partition_by`, the whole output is rewritten, so a key that moves to another
  partition ends up once, in the new one. `sort_by`, the Parquet write options and
  `target_rows_per_file` apply as for a table. `on_schema_change` works as for appends.
- `unique_key` is part of the run state and shows in `pqflow catalog` as
  `settings.unique_key`. It can't be combined with `lookback` or `refresh`, and needs
  `materialized = "incremental"`.

Limits:
- Rows deleted from the source stay in the output until `pqflow run --full-refresh`.
- Each merge rewrites the whole output, so it costs more as the output grows.
- A run that reads no new rows still rewrites the whole output, so with `keep_snapshots`
  it takes a snapshot and can rotate an old one out.
- Adding `unique_key` to a model that already appended doesn't rebuild it: duplicate keys
  already in the output stay for keys that are not read again, until
  `pqflow run --full-refresh`.
- A correction whose `updated_at` is older than the watermark is missed: only rows at or
  after the newest `updated_at` already in the output are read. Use `lookback` or
  `refresh` for late corrections, or `--full-refresh`.

### Late-arriving data: `lookback`
Add `lookback` to an incremental model partitioned by one date column and each run
rebuilds the newest days instead of appending:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
-- pqflow: partition_by=day
-- pqflow: lookback="3 days"
SELECT id, day, amount, ts FROM events
```

(or `lookback = "3 days"` under `[models.<name>]`; `"1 day"` also works). `day` must be a
`DATE` column. After the first run, pqflow takes the newest partition date in the output,
subtracts the lookback, and re-runs the SELECT for every partition from that date on.
One query compares the rows of all those partitions with what is on disk, in any row order;
a partition that differs is replaced whole, one the SELECT no longer produces is removed, and
an identical one is left alone. Late rows and rows that share
the newest `updated_at` therefore land exactly once. The run line reports it as
`rewrote 2 of 7 partitions`: partitions written or removed, out of all partitions in the
output. The first run and `--full-refresh` build everything as usual.

A partition is replaced by staging the new files, moving them in and then deleting the old
ones, so a failed write keeps the old partition (the run fails and names it; partitions
already replaced stay replaced). If the SELECT itself fails, nothing is written. `updated_at` is
still required but a lookback run does not filter on it.

Limitations of `lookback`:
- rows dated before the window (and changes to them) are not picked up until a
  `--full-refresh`;
- the window is relative to the newest partition in the output, not to today's date;
- it needs exactly one `DATE` partition column; a NULL date is an error;
- the SELECT runs once and the rows inside the window are held in memory, or in temporary
  files with a [`memory_limit`](#memory-limits), so keep the window small;
- if moving a partition's new files in fails halfway, that partition briefly holds old and
  new rows; the next run sees the difference and rewrites it.
- if the SELECT returns nothing for a window that covers the whole output, every partition
  is removed (`rewrote 7 of 0 partitions`) and the next run with rows rebuilds the output.

### Tiered refresh: `refresh`
`lookback` rebuilds one fixed window every run. `refresh` gives a date-partitioned
incremental model age tiers instead: recent partitions are checked on every run, older
ones less often, and the oldest are frozen. A model sets `lookback` or `refresh`, not both.

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
-- pqflow: partition_by=day
-- pqflow: refresh=[{ within = "3 days", every = "run" }, { within = "30 days", every = "7 days" }]
SELECT id, day, amount, ts FROM events
```

or, under `[models.<name>]` (the same tiers):

```toml
[models.events_clean]
materialized = "incremental"
updated_at = "ts"
partition_by = ["day"]
refresh = [{ within = "3 days", every = "run" }, { within = "30 days", every = "7 days" }]
```

In the header it is a TOML inline array on one line. `within` and `every = "N days"` are
whole days (`"1 day"` works); `every` can also be `"run"`. The `within` values must go up
(`3 days`, then `30 days`). `day` must be a `DATE` column, and the model needs
`materialized = "incremental"` and exactly one `partition_by` column.

- **Age.** After the first run, a partition's age is the newest partition date in the
  output (before the run) minus its own date, in days, not wall-clock time. It belongs to
  the first tier whose `within` is at least its age. Older than the last tier means
  **frozen**. A date newer than the newest partition is new, and always written.
- **Due.** A partition that is not frozen is due when its tier says `every = "run"`, when
  its last-refreshed time is unknown, or when that time is at least `N * 86400` seconds
  ago. Due partitions go through the `lookback` compare-and-replace: the SELECT's rows
  and the partitions' files are compared row by row in one query, a changed one is
  replaced whole, a due partition the SELECT no longer produces is removed, and an
  identical one keeps its files. A partition that is not due is not read, and the
  SELECT's rows for it are ignored. A date in the SELECT but not in the output is written
  unless it is frozen.
- **Times.** `.pqflow-state.toml` keeps each partition's last-refreshed time. Every due
  partition that still exists gets the run's time, whether or not it was rewritten. If
  the model's definition changed, the model failed last time, or you ran `--full`, the
  times are unknown and every partition that is not frozen is due. A remote `output_dir`
  keeps the times in its state object, so they work the same.
- **`--full-refresh`** refreshes every partition that is not frozen, due or not, and
  never rebuilds the whole output or removes frozen partitions (the first run is the only
  full build). **`--include-frozen`** makes frozen partitions due too, so one that
  changed is rewritten and one that did not keeps its files; it can be combined with
  `--full-refresh`, and has no effect on models without `refresh`.

The run line reports `checked 9, rewrote 2, 7 unchanged`: due partitions (including new
and removed ones), those written or removed, and the rest. The first run reports every
partition as checked and rewritten.

Limitations of `refresh`:
- changes to frozen partitions are not picked up without `--include-frozen`;
- ages are relative to the newest partition, not today's date, and `every` counts 86400
  seconds per day, ignoring time zones;
- like `lookback`, the SELECT runs once for the due partitions and their rows are held in
  memory, and a NULL date is an error;
- an interrupted run leaves some partitions rewritten and no new times; they come due
  again next run.

### Views
`materialized=view` (or `materialized = "view"` under `[models.<name>]`) registers the
model's SQL as a DataFusion view instead of writing Parquet:

```sql
-- pqflow: materialized=view
SELECT id, country FROM events WHERE country = 'SE'
```

A view writes no output, so `run` prints it as `view` with no rows, size or path, and
switching a model to a view deletes its old output. It is recomputed on every read:
other models, `pqflow query` and `pqflow test` always see the current rows of its inputs.
A view can read other views. It can't set `partition_by` or `updated_at`.

### Publishing to Postgres
`publish` copies a model's result into a Postgres table, for dashboards and apps to query:

```toml
[models.mart_daily_revenue]
publish = { type = "postgres", connection = "${BI_DB_URL}", table = "bi.daily_revenue" }
```

It is set in `pqflow.toml` only, needs the `postgres` Cargo feature (on in the release image), and
takes the same `connection` and TLS options as a [Postgres source](#postgres-and-mysql). The
Parquet file stays the model's real output; the copy is made from it once it is in place.

- **The table.** pqflow creates it on the first publish, with a primary key on `unique_key` if the
  model has one. The schema must exist. pqflow marks the table with a comment and **writes only to a
  table that has its mark for that model**: any other table is refused and left as it is, so keep
  the comment. It never drops a table, so removing `publish` or changing `table` leaves the old one.
- **Rows.** Every publish is one transaction: readers see the old rows until the new ones are
  committed. All rows are replaced, except that a model with `unique_key` only updates the rows
  its run added or changed. It replaces them all after a first build, `--full-refresh`, a rollback,
  `compact` or a publish that failed.
- **Columns.** A new column is added to the table, which makes readers wait until that publish
  commits. A removed or retyped column, or a changed `unique_key`, fails and asks you to drop the
  table; the next run creates it again.
- **When.** A model that is up to date isn't published again. A view is published on every run.
- **If it fails**, the table keeps its old rows, `run` exits non-zero naming the model and table,
  and models that read this one still build. The next run publishes again without rebuilding.
  `--results` records the model as `failed`, with its rows and size.
- `pqflow rollback` doesn't change the table and says so. The next run publishes the model again.
- **Types.** Whole numbers, floats, booleans, dates, times, binary, text and decimals arrive
  unchanged. Timestamps are cut to microseconds, all Postgres keeps, and one with a time zone is a
  `timestamptz`. Lists, structs and intervals fail, naming the column: cast them in the SQL.
- Two models can't publish to one table, nor a model to a table that is also a source. Hosts are
  compared as written, so `localhost` and `127.0.0.1` count as different.

### Variables
A model can use `$key` for a value you set from the outside:

```toml
[vars]
country = "US"
min_amount = 100
```

```sql
SELECT * FROM customers WHERE country = $country
```

`pqflow run --vars country=DE` overrides the default for one command. `--vars` is
repeatable and also works on `compile`, `query` and `test`; `catalog`, `metric` and the
other commands use the `[vars]` defaults only.

- **Names.** A key is `[A-Za-z_][A-Za-z0-9_]*`. A `[vars]` value is a string, integer,
  float or boolean. A TOML date is an error: put it in quotes.
- **Types.** A `--vars` value takes the type of the key's default: an integer default
  parses an integer, a float a float, a boolean `true` or `false`; a value that does not
  parse fails naming the key. A string default, or a key with no default, stays a string.
  `k=a=b` is the value `a=b`; `k=` is the empty string.
- **Binding.** Values are bound as DataFusion parameters, never pasted into the SQL, so
  a quote or `;` in a value is just data. A `$` inside a string or a comment is not a
  variable. A text value compared with a date or timestamp column is converted by
  DataFusion (`WHERE ts >= $start` with `start = "2026-01-01"` works).
- **Limits.** Variables work only in model SQL and in `pqflow query`. Table and column
  names, `partition_by`, `sort_by`, `lookback`, `refresh`, `[models.<name>]` settings and
  metric definitions can't use them (a metric containing `$` is rejected). `LIMIT $n`
  works with an integer value; a text value fails naming the model. `$1` (positional) is
  rejected.
- **Missing values.** A model that uses `$key` with no default and no `--vars` value
  fails naming the model and the variable. `run` checks every selected model first, so
  nothing is written or removed. A view counts: so does a view a model reads.
- **Unused keys.** A `--vars` key no model uses prints a warning and the command goes on.
- **State.** The values a model uses (its own, and those of the views it reads) are part
  of its fingerprint, so changing one rebuilds that model and everything downstream; a
  model that doesn't use it stays skipped. An *incremental* model whose values changed
  is rebuilt whole, as `--full-refresh` would, so `--vars start=2026-01-01` backfills
  instead of appending after the old watermark; the same goes for an incremental model
  that reads a table rebuilt for that reason. Values are written to `.pqflow-state.toml` and shown in errors, so
  don't pass secrets through `--vars`. A `refresh` model is never rebuilt whole:
  a changed value reaches the partitions its tiers rebuild, and older frozen partitions
  keep the old value until `--include-frozen` rebuilds them.
- **Watch.** `run --watch --vars k=v` keeps `k=v` over any default changed in
  `pqflow.toml`.
- **Compile.** `compile` prints each plan with the values bound; `--substrait` writes
  the bound plan.

### Compaction
Each incremental run adds a file, so a directory output slowly fills with small files.
`pqflow compact` rewrites them into fewer, keeping the partitions and the rows:

```
$ pqflow compact orders_daily
✓ orders_daily  14 -> 3 files  98,214 rows
```

With no name it compacts every model that writes a directory (`partition_by` or
incremental). A single-file table has nothing to merge, so it and a model that has not
been built are reported with a `- name  nothing to compact (...)` line and left alone.
`pqflow compact <name>` fails if that model was never built (run `pqflow run` first).
Only that model's files change: nothing upstream or downstream is rebuilt, and sources
are not read. The next `pqflow run` does rebuild the models that read a compacted output,
because its files changed.

Set `target_rows_per_file` (header or `[models.<name>]`, a positive whole number) on a
model that writes a directory to cap the size of its files. It applies to every write of
that output: ordinary runs, lookback rewrites and compaction. Every file holds at most
`target_rows_per_file` rows; a partition of n rows gets ceil(n / N) files per write.
Without it, compaction writes one file per partition (one file in total for an
unpartitioned output). Setting it on a single-file table is an error. DataFusion has no
per-file row cap for partitioned writes, so pqflow numbers the rows and writes them in
passes; the model's result is held in memory once per run (in temporary files with a
[`memory_limit`](#memory-limits)), and each pass scans it, so a very small target on a large partition makes the write slower.

Compaction is not automatic, and it must not run at the same time as `pqflow run` for the
same project. With `sort_by`, each file is sorted within itself after compaction (not across files). If the model's `partition_by` no longer
matches the output, compaction fails before changing anything; run
`pqflow run --full-refresh`.

### Data tests
Declare column checks per table (a model or a source) in `pqflow.toml`:

```toml
[tests.stg_orders]
order_id = ["not_null", "unique"]
status   = [{ accepted_values = ["complete", "pending"] }]
```

Run them with `pqflow test` after `pqflow run`. Each check becomes a SQL query that
returns the bad rows, and it passes when that query returns nothing. A failure prints its
query so you can run it yourself, and `pqflow test` exits non-zero so CI notices.

A source can also set a `freshness` limit (see Configuration). `pqflow test` then checks
that the newest file under the source is no older than the limit, with no `[tests]` entry
and no `pqflow run` needed. Each checked source gets a line before the column checks:

```
✓ freshness  orders  age 3h, limit 24h
✗ freshness  customers  age 48h, limit 24h
```

A missing source or one with no files fails too. A file dated in the future counts as age
zero. Freshness checks count in the `N of M tests failed` total.

`relationships` checks that every non-NULL value of a column exists in a column of
another model or source, compared as text. The target must be a model or a source, or
`pqflow` refuses to load the project:

```toml
[tests.stg_orders]
customer_id = ["not_null", { relationships = { table = "customers", column = "customer_id" } }]
```

Its failing rows are the distinct missing values. NULLs on either side are ignored. Values
are compared as text, so cast both sides to one type in the model when they differ (a
`DECIMAL(10, 2)` `1.00` never matches the integer `1`).

Any check can take a `severity`: `{ check = "unique", severity = "warn" }` (`"error"` is
the default). A failing `warn` check prints `⚠ ... (warn)` with its query, and
`pqflow test` still exits 0; the last line says `all 5 tests passed, 1 warning`. A warn
check that can't run (an unknown column, an unbuilt model) still fails the command.
Freshness checks are always errors.

#### Tests written in SQL
A rule about several columns or tables goes in `data_tests/<name>.sql`: one SELECT that
returns the rows that break it. `pqflow test` runs every file in that folder after the column
checks, and a test passes when it returns no rows.

```sql
-- pqflow: severity=warn
-- Orders over the credit limit.
SELECT o.order_id, o.amount
FROM stg_orders o
WHERE o.amount > $credit_limit
```

It reads models and sources by name and uses `$key` [variables](#variables) as a model does.
`severity` is the only header key; the default is `error`. A failure prints the row count and
the file:

```
✗ sql  over_credit_limit  3 failing rows
    data_tests/over_credit_limit.sql
```

A test that can't run (a syntax error, an unknown table, an unbuilt model, anything but one
SELECT) prints `could not run` with the reason. It counts as failed whatever its severity, and
the other SQL tests still run. `pqflow test --unit` runs none of them.

Good to know: `unique` and `accepted_values` ignore NULLs, so pair them with `not_null`.
`accepted_values` compares as text, so a numeric column uses `["1", "2"]`.

### Unit tests
A unit test runs one model's SQL on rows you write in `pqflow.toml` and compares the output
with the rows you expect. It reads no data files and no built outputs, and writes nothing.

```toml
[unit_tests.stg_orders_drops_cancelled]
model = "stg_orders"
ordered = false          # optional; true compares rows in sequence
given.orders = [
  { order_id = 1, customer_id = 10, order_ts = "2026-01-05", amount = 12.5, status = "COMPLETE" },
  { order_id = 2, customer_id = 11, order_ts = "2026-01-06", amount = 7.0, status = "CANCELLED" },
]
expect = [
  { order_id = 1, customer_id = 10, order_date = 2026-01-05, amount = 12.5, status = "complete" },
]
```

`given.<table>` holds the rows of each source or model the model reads; a model it reads is
only given rows, its own SQL is never run. A table with no `given` entry fails that case.
Run the cases with `pqflow test --unit`, or with plain `pqflow test`, which prints them
first and counts them in the same `N of M tests failed` total. `--unit` runs no freshness or
column checks. `--vars` values bind a model's `$key` as in a run.

**Types.** A cell is a string, integer, float, boolean or local date (`2026-01-05`); TOML
has no null, so none can be written. A column's type comes from the source's files when they
exist, or from the model planned in run order, so a `DECIMAL(10, 2)` column reads `12.5` as a
decimal. Otherwise it comes from the values: integer, float (integer with float is float),
string, boolean or date. With a known schema each given row must list exactly its columns.
A value that does not fit its type fails that case, naming the column. This means the same
case can type a column differently in a checkout with data files and one without.

**Comparison.** Expected cells are cast to the output column's type, then both sides are
printed the same way, so `"12.50"` matches a `DECIMAL(10, 2)` of 12.5. Output columns and
expected keys must be the same set. Rows match as a multiset unless `ordered = true`.

**Load errors.** A test with no `model` or no `expect`, an unknown model, a `given` table
the model does not read, or a cell that is not one of the types above fails every command
that loads the project, naming the test.

**Output.**

```
✓ unit  stg_orders_drops_cancelled  (stg_orders)
✗ unit  other  (stg_orders)
    expected, not produced: {order_id: 1, ...}
    produced, not expected: {order_id: 1, ...}
```

A failure lists the expected rows not produced and the produced rows not expected (with
`ordered = true`, the first differing row), or the error that stopped the case.

### Metrics
A metric is a named aggregate over a source or model, with the columns it may be grouped by:

```toml
[metrics.revenue]
table = "customer_revenue"
expression = "SUM(revenue)"
dimensions = ["country"]
```

```
pqflow metric revenue --by country
```

This runs `SELECT "country", SUM(revenue) AS "revenue" FROM "customer_revenue" GROUP BY
"country" ORDER BY "country"` against the same data `pqflow query` sees and prints the
result the same way. `--by` can repeat; each value must be listed in `dimensions`.
Without `--by` you get one row over the whole table. A model table must be built first;
nothing is written. The `expression` is inserted as written, so it is trusted config.

### Catalog
`pqflow catalog` prints one JSON document describing the project, for editors, docs
and LLM tools. It is read-only: it writes no file, runs no model and runs no check.

```
pqflow catalog
```

```json
{
  "sources": [
    {
      "name": "orders",
      "location": "data/orders.parquet",
      "exists": true,
      "columns": [{ "name": "order_id", "type": "Int64", "nullable": true }],
      "tests": [{ "column": "order_id", "checks": [{ "kind": "unique" }] }],
      "reason": null
    }
  ],
  "models": [
    {
      "name": "top_customers",
      "sql": "SELECT ...",
      "reads": { "models": ["stg_orders"], "sources": [] },
      "settings": {
        "materialized": "table",
        "partition_by": null,
        "updated_at": null,
        "lookback": null,
        "refresh": null,
        "target_rows_per_file": null
      },
      "output": "target/pqflow/top_customers.parquet",
      "built": true,
      "columns": [
        {
          "name": "customer_id",
          "type": "Int64",
          "nullable": true,
          "lineage": [{ "table": "stg_orders", "column": "customer_id" }],
          "lineage_reason": null
        },
        {
          "name": "rank",
          "type": "UInt64",
          "nullable": true,
          "lineage": null,
          "lineage_reason": "subquery in expression"
        }
      ],
      "tests": [],
      "reason": null
    }
  ],
  "metrics": [
    {
      "name": "revenue",
      "table": "customer_revenue",
      "expression": "SUM(revenue)",
      "dimensions": ["country"],
      "sql": "SELECT SUM(revenue) AS \"revenue\" FROM \"customer_revenue\""
    }
  ]
}
```

- `sources` and `models` are sorted by name; the output is the same on every run.
- `data_tests` lists each `data_tests/<name>.sql` sorted by name, with its `sql`, `severity`,
  `reads` and `variables`; `reason` says why a file can't run, else null.
- `metrics` lists each `[metrics.<name>]` sorted by name. `sql` is the ungrouped SQL that
  `pqflow metric <name>` runs without `--by`.
- `columns` come from the built output (partition columns last). A model that
  isn't built is planned instead, in run order, so models reading other unbuilt models
  still get columns. A view is always planned.
- Each model column has `lineage`: the `{ "table", "column" }` entries it reads, sorted,
  one hop. A source or model is named as the table and the walk stops there, so a model
  reading a view lists the view's columns, never the view's own sources. `[]` means no
  column is read (a literal, `COUNT(*)`, `ROW_NUMBER() OVER ()`). `null` means it can't
  be followed, with the one-line reason in `lineage_reason` (a subquery in an expression,
  a node the walk doesn't handle, or a built model whose SQL no longer plans). Lineage
  comes from planning the SQL, so built and unbuilt models agree. Source columns have
  neither key.
- `built` is true only for a table or incremental model whose output exists. `output`
  is `null` for a view.
- `settings.lookback` is a number of days. `settings.refresh` is `null`, or the tiers in
  order as `{ "within_days": 3, "every_days": null }` (`null` means every run). `settings.sort_by` is
  `null` or `{ "column": ..., "direction": "ASC" | "DESC" }` entries. `settings.unique_key` is `null` or the key columns. `settings.publish` is `null` or
  `{ "type": "postgres", "table": ... }`, never the connection. `tests` lists the checks from `pqflow.toml`
  (`not_null`, `unique`, `accepted_values` with its `values`); they are not run.
- A source that doesn't exist has `exists: false`, `columns: null` and no `reason`.
  Any other failure (a model that doesn't plan, a source that can't be read) leaves
  `columns` as `null` and puts the error on one line in `reason`; the command still
  succeeds. Only a project that fails to load, as for `pqflow dag`, makes it fail.

### Compile
`pqflow compile` plans every model in run order and prints what it reads and its
optimised logical plan. It needs the sources but no `run`, never reads built outputs
and writes nothing. A model that doesn't plan prints its error in its place, the others
still print, and the command exits non-zero.

```
$ pqflow compile
top_customers  <- orders (source)
Aggregate: groupBy=[[orders.customer_id]], aggr=[[sum(orders.amount)]]
  TableScan: orders projection=[customer_id, amount]
```

`--substrait` also writes each model's plan (views too) as a binary
[Substrait](https://substrait.io) file, `<output_dir>/substrait/<model>.substrait`, a
portable plan other engines can run. A model that fails keeps its previous file. It is
local only: with a remote `output_dir` it fails. The default build does not include
it; build with the `substrait` feature, which pulls in `datafusion-substrait`:

```
cargo build --features substrait
pqflow compile --substrait
```

`cargo test --features substrait` also runs the round-trip test, which reads each written
plan back and checks it returns the same rows as the model's SQL.

### Output safety
A model is written to `<output_dir>/.<name>.staging` first and moved into place only
after the write succeeds, so a model that fails (a bad cast, say) keeps its previous
output, and a failed append adds no files. Leftover staging from an interrupted run is
removed the next time that model runs.

On `s3://`, `gs://` and `az://` a single file is replaced in one copy. A directory output
(partitioned or incremental) can't be renamed there, so the run state, `.pqflow-state.toml`,
lists the objects each one consists of, and pqflow reads only those:

1. A run uploads the new objects under names no other run uses (`pqflow-<run id>-<n>.parquet`).
2. It saves the state with the new list. The output changes at this moment, all at once,
   including every partition a `lookback` or `refresh` run replaces.
3. It deletes the objects the list no longer names.

A run that dies before step 2 leaves the old rows, and one that dies after it the new ones;
the model's next run deletes what was left behind. Files you put in the folder yourself are
neither read nor deleted. The first run on an output that an older pqflow wrote lists every
`.parquet` file in it.

- **Another tool that lists the folder** (Spark, DuckDB, a warehouse) doesn't see the list, so
  during a run, or after one that died, it can see old and new files together. Let it read
  between runs.
- **Don't delete the state object** of a remote `output_dir`; use `pqflow run --full`, which
  keeps the lists. Without them pqflow reads every file in the folder again, and takes files a
  dead run left behind for output.
- An incremental model adds a few objects per run, and reading it costs one listing per run
  recorded. `pqflow compact` brings that back to one.

`pqflow compact` writes to the same staging directory and replaces the old files only
after the new ones are written, so a failed compaction leaves the output as it was.

`pqflow run` also refuses to start when `output_dir`, or any model's output or staging
path, overlaps a source (the same path, or one inside the other, local or remote, with the same scheme and bucket; `..`
and symlinks are resolved). It checks paths only, before anything is written or removed,
so a mistyped `output_dir` can't delete your raw data.

`run`, `compact` and `rollback` on a local `output_dir` first take an exclusive OS lock on
`<output_dir>/.pqflow.lock` (`File::try_lock`). If another command holds it they fail,
after retrying for about 250 ms, naming the directory, with nothing changed; they never
wait for the other command to finish. The file stays on disk and is never read, and the lock goes away when the command ends or is killed, so there is
nothing stale to clean up. `query`, `test`, `metric`, `dag`, `catalog` and `compile` take no
lock. A remote `output_dir` is not locked; two overlapping runs are only noticed when the
second saves the state object (`two runs overlapped`), after its models may have written.
On a filesystem without lock support pqflow warns
once and runs unlocked, and a network filesystem may not enforce the lock between machines.

### Snapshots and rollback
`keep_snapshots = 3` at the top of `pqflow.toml` keeps the last 3 outputs a model
replaced. A model can set its own with `keep_snapshots` in `[models.<name>]` or a
`-- pqflow: keep_snapshots=1` header (not both; not on a view, though the project default
doesn't touch views). It is a whole number of 0 or more; the default, 0, keeps nothing and
creates no `.snapshots/` directory.

When a run replaces a model's whole output (a table rebuild, `--full-refresh` of an
incremental model, or a change of layout such as adding `partition_by`), the old output moves to
`<output_dir>/.snapshots/<model>/<run-id>/`, as the `<model>.parquet` file or `<model>/`
directory it was. Only the newest N snapshots of a model are kept. These make no snapshot:
incremental appends, `lookback` and `refresh` partition rewrites (they change an output
rather than replace it), views (a table that becomes a view just loses its output),
`pqflow compact`, a model's first build, and a build that fails (it keeps its output and
every snapshot).

Every run prints `run id: <id>` (a UTC timestamp with microseconds, such as
`20261209T205543123456`) and, for each snapshot kept, `snapshot orders -> .snapshots/orders/<id>`.

- `pqflow rollback orders` restores the newest snapshot of `orders`. The output it replaces
  becomes a new snapshot when `orders` keeps any (otherwise it is deleted). Rollback drops the
  model's entry from `.pqflow-state.toml`, so the next `pqflow run` rebuilds it; models
  downstream of it are not touched, and rebuild through the usual up-to-date check.
- `pqflow query --as-of <run-id> "<sql>"` reads each model that has a snapshot for that run
  from it, and every other model from its current output; views are computed on top. It
  fails when no model has a snapshot for the run id.

Run ids and model names are checked before any path is built; one that is empty or
contains `/`, `\` or `..` is refused. Snapshots are local only: with a remote
`output_dir` (`s3://`, `gs://`, `az://`), a run that would keep snapshots, `rollback` and `query --as-of` fail with a
message saying so. `pqflow run` also refuses to start when a source overlaps `.snapshots`.

### Run stats and query plans
Each model line shows the rows this run wrote (`+146 of 1,146 rows` for an incremental
append), its size on disk across every file, and the time spent planning and writing.
`--explain` prints DataFusion's physical plan for each selected model before it runs.

`--analyze` prints, after each built model's run line, the plan that wrote it, with
DataFusion's metrics per operator (output rows, elapsed compute, spill, `bytes_scanned`,
`row_groups_pruned_statistics`, page pruning). Each block starts with
`── analyze: <model> · <label> ──`. The label is `write` for a single write,
`pass k of N` for a `target_rows_per_file` write, `partition <column>=<day>` for each
partition a `lookback` or `refresh` run replaces, and `select` for the SELECT those models
run first (and `target_rows_per_file` runs to number its rows); a partition that was kept
prints nothing. The SELECT runs once, and the plan shown is the one that wrote the output, so
a run with `--analyze` writes the same files as one without. Views and models skipped as up
to date print no block, and a failed model prints none. It can't be combined with `--watch`.

### Results file
`pqflow run --results <file>` and `pqflow test --results <file>` also write one JSON document
for the command, for a scheduler or a dashboard to read. The path must be local (a value
with `://` is refused) and its directory must exist; `--results` can't be combined with
`--watch`. The file is written to `<file>.tmp` and renamed into place, so a reader never sees
half a document, and it is written when the command fails too. Printed output and exit codes
don't change. A pqflow.toml that doesn't load, or bad `--vars`, writes no file. If the file
can't be written the command exits non-zero, with the command's own error first when it
failed.

| Field | Type | Meaning |
|-------|------|---------|
| `version` | integer | Always `1` |
| `command` | string | `run` or `test` |
| `started_at` | string | UTC start, `YYYY-MM-DDTHH:MM:SSZ`, taken before the config loads |
| `elapsed_ms` | integer | Milliseconds from then to the end of the command |
| `success` | boolean | Whether the command exited 0 |
| `error` | string or null | The error text when it failed |
| `models` | array | `run` only: one entry per selected model, in run order |
| `tests` | array | `test` only: unit tests, then freshness checks, column checks and SQL tests |

A `models` entry has `name`, `status`, `rows`, `bytes`, `elapsed_ms` and `error`. `status` is
`built`, `skipped` (up to date), `failed` or `not_run` (never started, because an earlier
model failed or the run stopped first). `rows` (the rows the output holds after the run, so an incremental append counts old rows
too) and `bytes` are set for a built table only (a view is `built` with both null),
`elapsed_ms` for a built model and for a failed one that was being built, `error` for a
failed one. A model that built but couldn't be [published](#publishing-to-postgres) is `failed`
with all of them set, or without `rows` and `bytes` if it was up to date. Two models in one stage can both fail with `-j 2`.
A selection that matches nothing writes `models: []`.

A `tests` entry has `kind` (`unit`, `freshness`, `column` or `sql`), `name`, `status` (`passed` or
`failed`), `failing_rows` and `error`. The name is the unit test's name, the source's name,
`<table>.<column> <check>` for a column check, or the file name without `.sql` for a SQL test.
`failing_rows` is set for column checks and SQL tests that ran; `error` holds a failed unit
test's detail, a failed freshness check's detail (`missing at <path>`) or why a SQL test
couldn't run. When the source of a freshness check is missing, the column checks
can't run, so the file ends after the freshness entries and `error` says why. A warn-severity
check that finds rows is recorded as `failed`; it doesn't make the command fail.

### Sorted outputs: `sort_by`
`sort_by = ["order_date", "customer_id DESC"]` (header or `[models.<name>]`, not both) sorts
the rows of every write by those columns: whole, partitioned, appended, lookback and refresh
rewrites, chunks and `pqflow compact`. ASC puts NULLs last and DESC first, as `ORDER BY` does.
A column the SELECT doesn't produce fails the run before anything is written.

- A single-file table is also registered with that order, so `ORDER BY` on the sort column in
  a downstream model or `pqflow query` plans without a sort. The order is declared only when
  `.pqflow-state.toml` records the model as built with its current `sort_by`; otherwise a
  stale output would be returned unsorted.
- A directory output (`partition_by`, incremental, `target_rows_per_file`) is sorted within
  each file only. DataFusion declares one order per table, so pqflow declares none across
  files; an append adds a sorted file, not rows merged into the old ones. DataFusion does
  read each file's own order from its Parquet footer and merges the files for a query.
- Snapshots (`query --as-of`), `compile` and remote outputs declare no order. Remote writes
  are still sorted.
- `sort_by` is part of the run state, so changing it rebuilds the model. A view can't set it.

### Inspect an output
`pqflow inspect <model>` shows how a built output is laid out, and suggests settings its own
numbers point to. It reads only the files' metadata, never their rows, and changes nothing. It
works on local and remote outputs.

```console
$ pqflow inspect orders_sorted
orders_sorted -> ./target/pqflow/orders_sorted.parquet

1 file, 400,000 rows, 4.8 MB, 1 row group
400,000 rows per file, 400,000 per row group on average

column       type                 size      share  ratio  encodings                 bloom  page stats  row group overlap  page overlap
order_id     INT64                1.2 MB    27.3%  2.8x   PLAIN RLE_DICTIONARY      yes    yes         n/a                100.0%
customer_id  INT64                5.7 KB    0.1%   2.1x   PLAIN RLE RLE_DICTIONARY  no     yes         n/a                11.8%
order_ts     INT64 (Timestamp)    2.2 MB    50.9%  1.5x   PLAIN RLE RLE_DICTIONARY  no     yes         n/a                100.0%
amount       INT64 (Decimal)      898.2 KB  20.3%  1.3x   PLAIN RLE RLE_DICTIONARY  no     yes         n/a                100.0%
status       BYTE_ARRAY (String)  60.0 KB   1.4%   1.7x   PLAIN RLE_DICTIONARY      no     yes         n/a                100.0%

sort order in the files: customer_id ASC
sort_by setting: customer_id ASC

Suggestions
1. The bloom filter on order_id covers a single row group of 400,000 rows, so a match skips nothing. 50,000 rows a group is a starting point.
   max_row_group_size = 50000
2. The files are sorted by customer_id, and its pages hold 23,529 rows on average. A lookup reads whole pages; 5,000 rows is a starting point.
   max_page_rows = 5000
```

- **Overlap** says whether a filter on a column can skip data: how much of the other row groups
  or pages share values with one of them, on average. Near 0% a filter skips almost
  everything; at 100% it reads everything. `n/a` means there is only one, or no usable
  statistics.
- **Suggestions** are starting points to measure, not promised savings. An output under 1 MB
  gets none.
- `--json` prints the same facts and suggestions as one JSON document.

Which settings for which output:

| Output | Settings |
|--------|----------|
| looked up by one key | `sort_by` the key, then a lower `max_page_rows` |
| time series | `partition_by` the date, `sort_by` the time |
| looked up by random IDs | `bloom_filter_columns` on the ID and a smaller `max_row_group_size` |
| many small appends | [`pqflow compact`](#compaction) |
| small summary tables | the defaults |

[Parquet write options](#which-write-options-help) explains each setting.

### Column types other tools can read
Three column types have no portable form in Parquet, so every write converts them, inside
lists, structs and maps too:

| In the model | In the file | Why |
|--------------|-------------|-----|
| `Utf8View` text | `Utf8` | other tools, such as pyarrow, may not know the view types and refuse the file |
| `BinaryView` | `Binary` | the same |
| a timestamp in whole seconds, such as `to_timestamp_seconds(...)` | milliseconds, same time zone | Parquet timestamps have no seconds unit, so other tools would see a plain integer |

Values, column names and order don't change, and there is nothing to configure.

Outputs written before this conversion existed stay readable by pqflow and are not rebuilt.
`pqflow run --full` rewrites table outputs and `pqflow compact` rewrites directory outputs.
Until then an incremental output can hold old and new files, which pqflow reads together but
other tools may not. An old incremental output with a timestamp in seconds has to be rewritten,
with either `pqflow compact` or `--full-refresh`, before it takes new rows.

### Exact money
The sample `amount` column is `DECIMAL(10, 2)`, so revenue sums exactly, with no
`33288.019999999` float noise.

### Sources and formats
A source can be Parquet, CSV, JSON (one object per line), Arrow (the IPC file format) or an
[Excel workbook](#excel-workbooks). When
`format` is absent it comes from the last part of the path, ignoring case and a trailing `/`:
`.csv` is CSV; `.json`, `.ndjson` and `.jsonl` are JSON; `.arrow` and `.ipc` are Arrow;
`.xlsx`, `.xls`, `.xlsb` and `.ods` are Excel;
anything else, including no extension, is Parquet. An explicit `format` always wins:

```toml
[sources]
orders = "data/orders.csv"
events = { path = "data/events.dat", format = "csv", delimiter = ";", has_header = false }
```

CSV takes two options: `has_header` (default `true`) and `delimiter` (default `,`, one ASCII
character). `has_header` also applies to Excel; setting either on any other source fails when the
project loads. Column names and types are inferred from the data.

#### Files whose columns differ
The files of one source folder may add, drop, reorder and widen columns, in every format:

- **Columns are matched by name.** The source has every column of every file: the first file's
  columns, then each new one as it first appears. Files are taken in path order, whatever order
  the file system lists them in. A file that lacks a column reads `NULL` there.
- **Whole numbers widen.** Two integer types become the narrowest integer that holds both, an
  integer and a floating-point number become `DOUBLE`, and an integer and a `DECIMAL` become a
  `DECIMAL` that holds both exactly.
- **A column with no values** in a CSV or JSON file takes the other files' type.
- **Any other type difference fails**, for example text in one file and a number in another. The
  error names the source, the column, and a file (as a full path or URL) for each type.

A CSV header that repeats a column name fails, naming the file, and a zero-byte file is ignored.
CSV with `has_header = false` is **positional**: files must have the same number of columns, and
one with a different count fails, naming it.

CSV and Arrow folders whose files differ are read file by file, without projection or filter
pushdown; Parquet and JSON keep theirs. Types come from the first 1,000 rows of each file. For a
remote JSON folder that means every file is downloaded once to find its columns.

A project with an Arrow source on `az://` doesn't split large files between threads, in any
format: Azure refuses the request that reading part of an Arrow file needs. Separate files are
still read in parallel.

A directory source reads only the files that end in the format's extension: `.parquet`,
`.csv`, `.json` or `.arrow` (any of the four for Excel). A single file is read whatever it is called. Local and remote
sources work the same way. Freshness, `pqflow catalog` (which shows each source's `format`),
watch mode and the output guard treat every format like Parquet. Changing a source's `format`,
`has_header`, `delimiter` or `sheet` rebuilds the models that read it. Outputs are always Parquet.

**Web sources.** A source can be one file at an `https://` address, in any format:

```toml
[sources]
orders = "https://data.example.com/exports/orders.parquet"
rates = { path = "https://data.example.com/rates", format = "csv", freshness = "24h" }
```

Each web source is **one file**: no folders, no query string or fragment, and no user name or
password in the URL (all refused when the project loads, naming the source; a URL with
credentials is never printed). `http://` is accepted only for `localhost` and `127.0.0.1`.
Web sources are read-only (`output_dir` can't be a web address), and pqflow sends no
credentials or headers. The server must answer `HEAD` and ranged `GET` requests (`Range`
with a `206` response). A model that reads a web source is **never skipped**, because there
is no listing to compare. `freshness` uses the server's `Last-Modified` header; a server
that sends none fails the check with `server gave no date`. `pqflow test --unit` never
contacts a web source: its column types come from the TOML values, as for a source with no
files. `pqflow catalog` and `pqflow query` read it over the network. Excel files aren't
supported yet.

#### Excel workbooks
A source can be one sheet of an Excel (`.xlsx`, `.xls`, `.xlsb`) or OpenDocument (`.ods`)
workbook, local, in object storage or at an `https://` address:

```toml
[sources]
budget = { path = "data/budget.xlsx", sheet = "2026" }
targets = { path = "data/targets", format = "excel", sheet = "Plan" }  # a folder
```

- `sheet` defaults to the first sheet; an unknown one fails and lists the sheets there are.
- **The header** is the first row with a value, wherever it is on the sheet. Names are kept as
  written (quote `"Unit Price"` in SQL). A repeated name, or values under an empty header cell,
  fail. With `has_header = false` the columns are `column_1`, `column_2` and so on. Rows without
  any value are skipped.
- **Types come from the cells:** only whole numbers are `BIGINT`, whole and decimal numbers
  `DOUBLE`, `TRUE` / `FALSE` `BOOLEAN`, days `DATE`, and days with a time `TIMESTAMP` in
  milliseconds. Any other mix is text, as are a time without a day (`08:30:00`), a duration and a
  column without values. An empty cell is `NULL`.
- A formula gives the value the workbook was saved with. An error such as `#REF!` anywhere on the
  sheet fails, naming the sheet and cell.
- **A folder** reads that sheet from every workbook in it and
  [matches columns by name](#files-whose-columns-differ).
- A workbook is loaded into memory whole each time a command reads the sources, so this suits files
  up to about 100 MB. One over 500 MB is refused: export the sheet as CSV.

#### Databases
A source can be one table or view of a Postgres, MySQL or SQLite database:

```toml
[sources]
orders = { type = "postgres", connection = "${ORDERS_DB_URL}", table = "public.orders" }
stock = { type = "mysql", connection = "${STOCK_DB_URL}", table = "stock" }
stores = { type = "sqlite", connection = "data/stores.db", table = "stores" }
```

Each type is a Cargo feature, off by default and on in the release image:
`cargo build --features postgres,mysql,sqlite`. Without it, `run`, `query`, `compile` and `metric`
fail on a project with such a source, naming the source and the feature; `dag`, `test --unit`
with `given` rows and `catalog` still work.

What all three share:

- **pqflow only reads.** It never writes to, creates or alters anything in a source database.
- `table` is a name made of letters, digits and `_`, optionally `schema.table`. For anything
  else, or to pick columns or rows, read a view. `type` can't be combined with `path`, `format`,
  `compression`, `has_header`, `delimiter` or `freshness`.
- A database has no modification time, so a model that reads one, directly or through a view, is
  rebuilt on every `run` and never skipped. `--watch` doesn't watch it.
- Every command that reads data connects to **every** database source, also for models left out
  by `--select`. Two sources of one database are read separately, not in one transaction.
- The connection never appears in output, errors, plans, the catalog or the state file. The
  catalog shows the `type` and `table`.

##### Postgres and MySQL
`connection` is `postgres://user:password@host:5432/database` or
`mysql://user:password@host:3306/database`; the port is optional. Keep it in an environment
variable: a password written in `pqflow.toml` gives a warning. Percent-encode special characters
in the user and password (`@` is `%40`, `/` is `%2F`, `%` is `%25`). Use a login that may only
`SELECT`.

**TLS is on, and the server's certificate is checked**, unless the URL says otherwise with
`?sslmode=`:

| | Postgres | MySQL |
|---|---|---|
| check the certificate and host name (default) | `verify-full` | `required` |
| check the certificate only | `verify-ca` | |
| encrypt without checking | `require` | `preferred` |
| encrypt if the server can | `prefer` | |
| no TLS | `disable` | `disabled` |

For a private certificate authority add `&sslrootcert=/path/to/ca.pem`.

- `table` without a schema is in `public` for Postgres and in the URL's database for MySQL.
  Postgres names are matched exactly, so `Orders` is not `orders`.
- **Types.** Whole numbers, floats, booleans, dates, binary and `numeric(p, s)` / `decimal(p, s)`
  keep their type. Timestamps have microseconds; a Postgres `timestamptz` and a MySQL `timestamp`
  are read in UTC. A Postgres `numeric` without a precision is `DECIMAL(38, 20)`: more decimals
  are rounded, and a value with more than 18 digits before the point fails. MySQL's `boolean` is a
  `tinyint`, so it is read as 0 and 1. Everything else (`uuid`, `json`, enums, arrays, `time`,
  `interval`) is read as the text the database prints. A MySQL `geometry` column fails the source,
  naming the column.
- A Postgres `infinity` date or a `NaN` numeric fails the model. MySQL's zero date is NULL.
- **Filters.** Only the columns a model uses are selected. Comparisons, `BETWEEN` and `IN` between
  a column and a constant run in the database for whole numbers, dates, booleans and timestamps
  without a time zone, and `=` and `IN` for text. DataFusion checks every row again, so a
  case-insensitive MySQL collation doesn't change a result. Other filters run in pqflow, which
  then reads the whole table; a view in the database avoids that.

##### SQLite
- `connection` is a local path (`${NAME}` and `${NAME:-default}` expand; a relative path is
  relative to the project; a URL is an error).
- The file is only read: it must exist (pqflow never creates it), and pqflow doesn't switch it to
  WAL mode. A database that is already in WAL mode may still get `-wal` and `-shm` files while read.
- Types come from the declared column types (SQLite's affinity rules), not from the data: a
  type containing `INT` is `Int64`; `CHAR`, `CLOB` or `TEXT` is text; `BLOB` is binary; `REAL`,
  `FLOA` or `DOUB` is `Float64`; `DATE` or `TIME` is text; `BOOL` is `Int64`; anything else
  (`DECIMAL`, `NUMERIC`) is `Float64`. Cast in the model to get other types
  (`CAST(amount AS DECIMAL(10, 2))`, `CAST(placed AS TIMESTAMP)`). A column with no declared
  type fails the run, naming the source and the column. An empty table works, and a NULL in the
  first row is read as NULL. A value that doesn't fit its declared type (text in an `INTEGER`
  column) fails the model and keeps its previous output; so does a `DATE` or `TIMESTAMP` column
  that holds integers (Unix times), with a message like `Invalid column type Integer at index: 1,
  name: placed`. Errors found while reading rows come from the SQLite library, so they name the
  column and the model but not the source.
- Filters run in pqflow, not in SQLite: only the columns a model uses are selected, and every
  `WHERE` is evaluated by DataFusion, because SQLite's casts, date handling and case-insensitive
  `LIKE` would return other rows. A filter therefore reads the whole table.
- A SQLite file inside `output_dir`, or inside a model's output, fails the run before anything is written.

#### Compressed CSV and JSON
CSV and JSON sources can be gzip, bzip2, xz or zstd files, local or remote. A single file's
compression comes from the last part of its name, ignoring case (`.gz`, `.bz2`, `.xz`,
`.zst`), and its format from the part before it: `orders.csv.gz` is gzip CSV and
`events.ndjson.zst` is zstd JSON. The `compression` key (`none`, `gzip`, `bzip2`, `xz` or
`zstd`) overrides the name:

```toml
[sources]
orders = "data/orders.csv.gz"
legacy = { path = "data/orders.dat", format = "csv", compression = "gzip" }
```

A compressed name whose remaining part names no format, such as a bare `orders.gz` or
`orders.dat` with `compression = "gzip"`, fails at load until you set `format`.
`compression` on a Parquet or Arrow source (including `x.parquet.gz`) fails at load. This
`compression` is how a source is read; it is not the Parquet write option of the same name.

A folder's compression is never guessed from its name. It reads the files ending in `.csv` or
`.json` plus the compression's extension (`.csv.gz`, `.json.zst`, ...), case-sensitively, and
all of them must be of one kind. A folder that holds several kinds (`orders.csv` and
`orders.csv.gz`) fails when it is read, naming a file of each kind; set `compression` to read
one kind and ignore the rest. Folder matching still covers `.json` only, not `.ndjson` or
`.jsonl`. `has_header`, `delimiter` and the by-name column matching work on compressed CSV.
Freshness reads the newest file under the path. `pqflow catalog` shows each source's
`compression`. Changing a source's `compression` rebuilds the models that read it.

### Google Sheets
A source can be one tab of a Google Sheet, read through the Sheets API with a service account.
It is read-only, and needs a build with the `google-sheets` Cargo feature (the release image has
it; with `cargo`, build with `--features google-sheets`):

```toml
[sources]
budget = { type = "google_sheet", url = "https://docs.google.com/spreadsheets/d/<id>/edit#gid=0", sheet = "2026" }
```

`type` and `url` are required. `url` must be `https://docs.google.com/spreadsheets/d/<id>/...`;
`${NAME}` works in it like in a path. pqflow reads only the spreadsheet id and the `gid` from
it (`#gid=N` or `?gid=N`) and never requests the URL itself. The tab is `sheet` (a tab title),
else the URL's `gid`, else the first tab; an unknown title or `gid` fails and lists the tabs
there are. `path`, `format`, `has_header`, `delimiter` and `freshness` are load errors: a sheet
has no file age to check.

**Set up a service account:**

1. In the [Google Cloud console](https://console.cloud.google.com/), create a project (or pick
   one) and enable the **Google Sheets API** for it.
2. Create a **service account** in that project (IAM & Admin, Service Accounts).
3. Open the account's **Keys** tab and add a key of type **JSON**. Keep the file; it is a
   secret.
4. **Share the sheet** with the service account's email address (`...@...iam.gserviceaccount.com`),
   with view access. Nothing else in your Google account is reachable.
5. Set `GOOGLE_APPLICATION_CREDENTIALS` to the path of the key file:
   `export GOOGLE_APPLICATION_CREDENTIALS=/run/secrets/sheets-key.json`.

pqflow asks only for the `spreadsheets.readonly` scope, reads the key file's path from
`GOOGLE_APPLICATION_CREDENTIALS` and nowhere else, and sends the token only to Google's Sheets
API (`sheets.googleapis.com`). A missing variable, an unreadable key file and an HTTP 403 (the
sheet is not shared with the account) each fail with a message that names the source and says
what to do. No error, log, catalog entry or state file holds the token or the key.

**Typing.** The first row is the header, with names kept exactly as written
(`Unit Price` stays `Unit Price`; quote it in SQL). An empty or repeated header cell fails,
naming the source and the column's position, and so does a row with more values than the
header has. Column types come from the values the API returns:

| Values in the column | Type |
|----------------------|------|
| only whole numbers | `BIGINT` |
| whole and decimal numbers | `DOUBLE` |
| only `TRUE` / `FALSE` | `BOOLEAN` |
| anything else, or only text | text |

An empty cell (and the cells a short row leaves out) is `NULL` and never changes a column's
type. A column with no values at all is text; so is every column of a sheet that has a header
and no rows. Numbers and booleans in a text column become their plain text (`1`, `1.5`, `true`).
Dates arrive as text, as the sheet shows them; convert them in SQL:

```sql
SELECT CAST("Lease Expiration" AS DATE) AS expires FROM budget
```

**What it does and doesn't do.**
- A sheet is fetched only when the command reads it: a selected model (or a view) reads it, a
  column check or metric names it, or the `query` SQL names it (through views too). A sheet
  nothing reads is never fetched, so it needs no credentials for that command; `pqflow
  catalog` lists every source, so it fetches every sheet. `compile` plans every model.
- Each sheet is fetched at most once per command, however many models, checks or catalog
  entries read it; a failed fetch is not tried again. A 429 or 5xx answer is retried three
  times.
- A model that reads a sheet, directly or through other models, is **never skipped** as up to
  date: pqflow cannot tell that a sheet changed without fetching it. The run state holds no
  sheet URL or data.
- `run --watch` does not watch sheets, and `freshness` is not allowed on them.
- `test --unit` needs no credentials: the `given` rows of a unit test replace the sheet.
- Without the `google-sheets` feature a project with a sheet source still loads, but a command
  that has to read it fails naming the source and the feature, and `pqflow catalog` gives that
  as the source's `reason`.
- Limits: one tab per source, no A1 ranges or named ranges, no formulas (the API gives each
  cell's value), no merged cell handling, no writing back. In a column that mixes decimals with whole numbers
  (`DOUBLE`), whole numbers above 2^53 lose precision.

### Object storage
Sources and `output_dir` can be object storage URLs instead of local paths:

| Cloud | URL | Credentials and endpoint from |
|-------|-----|-------------------------------|
| Amazon S3 | `s3://bucket/key` | `AWS_*`: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`; `AWS_ENDPOINT` and `AWS_ALLOW_HTTP=true` for S3-compatible servers such as MinIO |
| Google Cloud Storage | `gs://bucket/key` | `GOOGLE_*`: `GOOGLE_SERVICE_ACCOUNT` or `GOOGLE_SERVICE_ACCOUNT_PATH`, `GOOGLE_APPLICATION_CREDENTIALS`; `GOOGLE_BASE_URL`, `GOOGLE_SKIP_SIGNATURE=true` and a `GOOGLE_SERVICE_ACCOUNT_KEY` with `"disable_oauth": true` for emulators |
| Azure Blob Storage | `az://container/key` | `AZURE_*`: `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ACCESS_KEY`; `AZURE_STORAGE_USE_EMULATOR=true` or `AZURE_STORAGE_ENDPOINT` for emulators |

```toml
output_dir = "gs://my-lake/pqflow"

[sources]
orders = "gs://my-lake/raw/orders.parquet"
```

Everything works the same on all three, and a project can mix them. Each bucket or
container gets one store, built only from its own cloud's environment variables;
`pqflow.toml` has no place for secrets. `abfss://` and other Azure forms are not
supported. A remote `output_dir` keeps its run state in `.pqflow-state.toml` at its root
(see [skipping up-to-date models](#skipping-up-to-date-models)) but no snapshots. A crash never
leaves pqflow a mix of old and new rows, but another tool reading the folder during a run can
see one (see [output safety](#output-safety)).

## Configuration
A project is a folder with a `pqflow.toml` and a `models/` directory:

```toml
# Where model outputs go: a local folder or s3://, gs://, az://
output_dir = "target/pqflow"   # or "${PQFLOW_OUTPUT_DIR:-target/pqflow}" (see "Environment variables")

# Optional: cap the memory `pqflow run` uses, in MB or GB (see "Memory limits")
memory_limit = "2GB"

# Optional: compute large models on a Ballista cluster (see "Large models on a cluster")
# [cluster]
# scheduler = "${PQFLOW_SCHEDULER}"
# min_input = "10GB"

# Optional: keep the last N replaced outputs of every model (see "Snapshots and rollback")
keep_snapshots = 3

# Optional: defaults for `$key` in model SQL (see "Variables")
# [vars]
# country = "US"

# Optional: Parquet write defaults for every model (see "Parquet write options")
compression = "zstd(3)"
max_row_group_size = 100000
bloom_filter_columns = ["customer_id"]
statistics = "page"
max_page_rows = 20000
writer_version = "1.0"

# Each source becomes a table models can select from
[sources]
orders    = "data/orders.parquet"
customers = "data/customers.parquet"
# or a table with a freshness limit for `pqflow test`
events    = { path = "data/events.parquet", freshness = "24h" }
# CSV, JSON, Arrow and Excel files work too (see "Sources and formats")
refunds   = { path = "data/refunds.csv", delimiter = ";", has_header = true }
# one tab of a Google Sheet (see "Google Sheets"; needs the google-sheets feature)
budget    = { type = "google_sheet", url = "https://docs.google.com/spreadsheets/d/<id>/edit#gid=0" }
# one database table (see "Databases"; needs the postgres, mysql or sqlite feature)
sales     = { type = "postgres", connection = "${SALES_DB_URL}", table = "public.sales" }

# Optional per-model settings (or put them in a `-- pqflow:` header in the model)
[models.customer_revenue]
partition_by = ["country"]

# Optional column checks for `pqflow test`
[tests.customer_revenue]
customer_id = ["not_null", "unique"]

# Optional model unit tests for `pqflow test` (see Unit tests)
[unit_tests.stg_orders_drops_cancelled]
model = "stg_orders"
```

A source is a path string or a table with `path` and the optional keys `freshness`, `format`,
`has_header` and `delimiter`; no other key is allowed. A table with `type = "google_sheet"` is
a [Google Sheet](#google-sheets) and takes only `type`, `url` and `sheet`; one with `type =
"postgres"`, `"mysql"` or `"sqlite"` is a [database table](#databases) and takes only `type`,
`connection` and `table`. `freshness` is a whole number above zero: `24h`, `6 hours`, `3 days` (`1 hour` and
`1 day` for one). A bad value fails every command that loads the project.

| Model setting | Values | Default |
|---------------|--------|---------|
| `partition_by` | column names | none: one `.parquet` file |
| `materialized` | `table`, `incremental` or `view` | `table` |
| `updated_at` | the timestamp column incremental runs filter on | required when incremental |
| `lookback` | `"N days"`: rebuild the newest N days of a date partition | none: plain append |
| `refresh` | `[{ within = "N days", every = "run" or "N days" }, ...]`: age tiers for a date partition ([tiered refresh](#tiered-refresh-refresh)) | none; not with `lookback` |
| `target_rows_per_file` | most rows in one file (directory outputs only) | none: DataFusion decides |
| `on_schema_change` | `fail` or `append_new_columns`: whether an incremental append may add columns | `fail` |
| `memory_limit` | a quoted size in MB or GB, such as `"512MB"`: this model's own memory pool ([memory limits](#memory-limits)) | none: the run-wide limit, if any; not with `view` |
| `keep_snapshots` | whole number: replaced outputs to keep ([snapshots](#snapshots-and-rollback)) | the top-level `keep_snapshots`, else 0; not with `view` |
| `compression` | a Parquet codec: `uncompressed`, `snappy`, `gzip(n)`, `brotli(n)`, `lz4`, `zstd(n)`, `lz4_raw` ([Parquet write options](#parquet-write-options)) | the top-level value, else DataFusion's (`zstd(3)`); not with `view` |
| `max_row_group_size` | positive whole number: most rows in a row group | the top-level value, else DataFusion's (1,048,576); not with `view` |
| `bloom_filter_columns` | non-empty list of output columns that get a bloom filter | the top-level value, else none; not with `view` |
| `statistics` | `none`, `chunk` or `page` | the top-level value, else DataFusion's (`page`); not with `view` |
| `max_page_rows` | most rows in one data page, a positive whole number ([when it helps](#which-write-options-help)) | the top-level value, else DataFusion's (20,000); not with `view` |
| `writer_version` | `"1.0"` or `"2.0"`, the Parquet format version | the top-level value, else `"1.0"`; not with `view` |
| `encodings` | column to encoding, e.g. `{ order_id = "delta_binary_packed" }`; per model only | DataFusion's (dictionary first); not with `view` |
| `sort_by` | non-empty list of output columns, each with an optional direction: `["col", "col DESC"]` ([sorted outputs](#sorted-outputs-sort_by)) | none; not with `view` |
| `unique_key` | non-empty list of output columns that identify a row ([merging changed rows](#merging-changed-rows-unique_key)) | none: plain append; incremental only, not with `lookback` or `refresh` |
| `cluster` | `always` or `never`: whether a Ballista cluster computes the model, whatever its input size ([large models](#large-models-on-a-cluster)) | the size decides, when there is a `[cluster]`; not with `view` |
| `publish` | `{ type = "postgres", connection, table }` ([publishing](#publishing-to-postgres)); not in a model header | none |

### Environment variables
`output_dir`, each source `path` (short or table form) and `connection`, the top-level
`memory_limit` and each `[models.<name>]` `memory_limit` and `publish` connection, and the `[cluster]` `scheduler` expand environment variables, so one `pqflow.toml` can serve
every environment:

```toml
output_dir = "${PQFLOW_OUTPUT_DIR:-target/pqflow}"

[sources]
orders = "${PQFLOW_SOURCE_ROOT}/orders/"
```

- `${NAME}` is the variable's value. If it is unset, loading fails naming the key and the variable.
- `${NAME:-default}` uses `default` when the variable is unset or empty. The default is literal
  text up to the first `}`.
- `$$` is a literal `$`; a `$` followed by anything else stays as written.
- A value is inserted as text and never expanded again, and it can't change other keys.
- An `output_dir` or source path that ends up empty fails loading.
- Nothing else expands: model SQL, `[vars]` (use `--vars`), tests, unit tests, metrics and
  `-- pqflow:` headers keep `$` and `${` as written.
- Variables are read when the process starts, so `run --watch` does not pick up a changed one.
- Credentials still come only from the `AWS_*`, `GOOGLE_*` and `AZURE_*` variables.

### Parquet write options
`compression`, `max_row_group_size`, `bloom_filter_columns`, `statistics`, `max_page_rows`,
`writer_version` and `encodings` control how every Parquet file a model writes is built: whole,
partitioned, appended, lookback and refresh rewrites, and `pqflow compact`. Set them in a model's header or `[models.<name>]` (not both), or
as top-level keys in `pqflow.toml` for every model that doesn't set its own (all but
`encodings`, which is per model). Settings left unset
anywhere keep DataFusion's defaults, and a view can't set them (it ignores the top-level ones).

```sql
-- pqflow: compression=zstd(6)
-- pqflow: max_row_group_size=100000
-- pqflow: bloom_filter_columns=["customer_id"]
-- pqflow: statistics=chunk
SELECT ...
```

```toml
compression = "snappy"           # top level: every model without its own
[models.customer_revenue]
bloom_filter_columns = ["customer_id"]
```

A bloom column must be a column of the output and not a `partition_by` column, or the run
fails naming the model; a top-level `bloom_filter_columns` therefore applies to every model,
and a model without that column needs its own list. Changing a setting reruns the model, but
only files written from then on use it: an incremental append keeps its older files as they
are, and a `lookback` or `refresh` partition changes only when its rows do (`--full-refresh`
rebuilds a `lookback` model).

#### Which write options help
None of these is on by default, because each helps some data and hurts other data. The numbers
are from 1,000,000 generated order rows in one `zstd(3)` file; measure on your own.

1. **Sort first.** [`sort_by`](#sorted-outputs-sort_by) the column most queries filter on. A
   lookup of one customer went from reading 29.3 MB to 1.88 MB. Without sorting, the options
   below barely change what a filter reads.
2. **`max_page_rows`** makes lookups on a *sorted* column read less: 1.59 MB with pages of
   5,000 rows, for the same file size.
3. **`encodings`** shrink columns whose neighbouring values are alike:

   ```sql
   -- pqflow: encodings={ order_id = "delta_binary_packed" }
   ```

   | Encoding | For | Column types |
   |----------|-----|--------------|
   | `delta_binary_packed` | IDs and timestamps in or near order: an ordered ID went from 1,279 KB to 2 KB | integers, dates, timestamps, `DECIMAL` up to 18 digits |
   | `delta_length_byte_array`, `delta_byte_array` | long text with few repeats; the second when neighbours share a prefix, such as sorted URLs | text and binary; the second also wide `DECIMAL` |
   | `byte_stream_split` | measurements that rarely repeat | numbers and wide `DECIMAL` |
   | `plain` | columns that don't compress at all | all |
   | `dictionary` | repeated values; the default | all but boolean |

   Any encoding but `dictionary` turns the dictionary off for that column, so the wrong one
   makes files bigger: `byte_stream_split` took a price column with repeated values from
   2,110 KB to 5,130 KB. Lists, structs, maps and `partition_by` columns can't be given one.
   `alp` is refused, because it is still in preview in the Parquet spec.
4. **`writer_version = "2.0"`** made files 6 to 8% smaller, but every tool that reads them has
   to support Parquet's version 2 data pages.

Metrics for `pqflow metric` go in `[metrics.<name>]`. A name uses letters, digits, `_` and `-`.
A bad entry fails every command that loads the project.

```toml
[metrics.revenue]
table = "customer_revenue"
expression = "SUM(revenue)"
dimensions = ["country"]
```

| Metric key | Values | Default |
|------------|--------|---------|
| `table` | a source or model name | required |
| `expression` | an aggregate such as `SUM(amount)` | required |
| `dimensions` | columns `--by` may group by, no repeats | none: only the ungrouped metric |

## Deploying
For best practices across the whole workflow (project layout, testing, environments,
scheduling, backfills and runbooks) read [Running pqflow in production](docs/production.md),
and start from [`examples/production/`](examples/production/).

pqflow is a batch job: it starts, builds the models, writes Parquet and exits. In
production you run it on a schedule from a container image.

```bash
docker build -t pqflow .                                  # release binary + models/ + pqflow.toml
docker run --rm pqflow                                    # pqflow run
docker run --rm pqflow test                               # any other pqflow command
docker build --build-arg FEATURES=google-sheets,substrait -t pqflow .   # also compile --substrait
docker build --build-arg FEATURES= -t pqflow .            # without sheets and databases
docker build --build-arg FEATURES=postgres,cluster -t pqflow .          # large models on a cluster
```

The image is built with the `google-sheets`, `postgres`, `mysql` and `sqlite` features by default,
so it reads [Google Sheets](#google-sheets) and [database](#databases) sources. For a sheet, mount
the service account key file as a secret and set `GOOGLE_APPLICATION_CREDENTIALS` to its path; for a
database, pass its URL in an environment variable.

The image runs from `/project` as a non-root user. `models/`, `data_tests/` and `pqflow.toml` are built
into it, so each release is one image; tag it with the git commit. For production, point
`[sources]` and `output_dir` at `s3://`, `gs://` or `az://` and give the container a cloud
identity instead of keys in config: on AWS an IAM role (ECS task role, EKS service account
or EC2 instance profile) through the `AWS_*` environment; on Google Cloud a service
account (Workload Identity on GKE, the attached account on Cloud Run) found through
`GOOGLE_*` / `GOOGLE_APPLICATION_CREDENTIALS`; on Azure `AZURE_STORAGE_ACCOUNT_NAME` with
its access key or a managed identity setup the `AZURE_*` variables describe. A local run needs
the data mounted: `docker run --rm -v "$PWD/data:/project/data" pqflow`.

`.github/workflows/image.yml` builds the image on every pull request and runs the sample
pipeline inside it. Pull requests never log in or push. On `main` and on `v*` tags it pushes
the one image it built to GitHub Container Registry, and to each of Amazon ECR, Azure
Container Registry and Google Artifact Registry whose repository variables are all set
(Settings > Secrets and variables > Actions > Variables). A registry with a variable missing
is skipped with a notice naming it; an enabled registry that fails makes the run fail.
Every registry gets the same tags: the commit SHA, plus the tag name on a `v*` tag or
`latest` on `main`. No keys are stored: every cloud login is OIDC, so the job gets
short-lived credentials.

| Registry | Enabled by | Image |
|----------|------------|-------|
| GHCR | always | `ghcr.io/<owner>/pqflow` |
| Amazon ECR | `AWS_REGION`, `AWS_ROLE_ARN`, `ECR_REPOSITORY` | `<account>.dkr.ecr.<region>.amazonaws.com/<ECR_REPOSITORY>` |
| Azure Container Registry | `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID`, `ACR_NAME` | `<ACR_NAME>.azurecr.io/pqflow` |
| Google Artifact Registry | `GCP_WORKLOAD_IDENTITY_PROVIDER`, `GCP_SERVICE_ACCOUNT`, `GAR_REPOSITORY` | `<GAR_REPOSITORY>/pqflow` |

One-off setup. For each cloud, trust GitHub's OIDC issuer
(`https://token.actions.githubusercontent.com`) for this repository, with a subject that
allows `ref:refs/heads/main` and `ref:refs/tags/v*`.

- **GHCR:** nothing beyond the first push, which creates the package. It is private by
  default; make it public in the package settings if you want. The repository (or
  organisation) setting *Workflow permissions* must let the workflow's `GITHUB_TOKEN`
  write packages.
- **ECR:** create the repository (`aws ecr create-repository --repository-name pqflow`)
  and an IAM role whose trust policy allows `sts:AssumeRoleWithWebIdentity` from GitHub's
  OIDC provider for this repository. Give it push rights on the repository
  (`ecr:GetAuthorizationToken` and the `ecr:BatchCheckLayerAvailability`,
  `InitiateLayerUpload`, `UploadLayerPart`, `CompleteLayerUpload` and `PutImage` actions).
  Set `AWS_REGION`, `AWS_ROLE_ARN` (the role's ARN) and `ECR_REPOSITORY`.
- **ACR:** create the registry. Register a Microsoft Entra app with a federated
  credential for this repository and assign it the `AcrPush` role on the registry. Set
  `AZURE_CLIENT_ID` (the app), `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` and `ACR_NAME`
  (the registry name, without `.azurecr.io`).
- **GAR:** create a Docker-format Artifact Registry repository. Create a workload
  identity pool and a GitHub OIDC provider in it, mapping `attribute.repository` from the
  token's `repository` claim. Create a service account, give it
  `roles/artifactregistry.writer` on the repository, and let GitHub impersonate it by
  granting `roles/iam.workloadIdentityUser` on the service account to
  `principalSet://iam.googleapis.com/<pool resource name>/attribute.repository/<owner>/<repo>`.
  Set `GCP_WORKLOAD_IDENTITY_PROVIDER` (the provider's full resource name),
  `GCP_SERVICE_ACCOUNT` (its email) and `GAR_REPOSITORY`
  (`<region>-docker.pkg.dev/<project>/<repository>`).

A typical setup runs `pqflow run && pqflow test` on a schedule and alarms when the run
exits non-zero. Examples, each overriding the image entrypoint to run both commands:

- [Kubernetes CronJob](deploy/kubernetes/cronjob.yaml) (EKS, AKS, GKE identity examples)
- [Ballista cluster on Kubernetes](deploy/kubernetes/ballista.yaml) for [large models](#large-models-on-a-cluster), with worker autoscaling
- [AWS ECS Fargate + EventBridge Scheduler](deploy/aws-ecs.md)
- [Azure Container Apps Jobs](deploy/azure-container-apps.md)
- [Google Cloud Run Jobs + Cloud Scheduler](deploy/gcp-cloud-run.md)

Plan for these:

- **Never let two runs overlap.** A local `output_dir` is locked on one machine
  (`.pqflow.lock`), so a second `run`, `compact` or `rollback` fails (after a retry of about 250 ms); a remote
  `output_dir` has no lock. Keep `concurrencyPolicy: Forbid` on a CronJob, or a schedule
  longer than a run.
- **A remote (`s3://`, `gs://`, `az://`) `output_dir` keeps its run state** in
  `.pqflow-state.toml` at its root, so unchanged models are skipped, but snapshots and
  rollback are unavailable: use the bucket's object versioning to recover old outputs. There
  is no lock; overlapping runs are only detected on the state file.
- **S3 does conditional writes only when asked**: set `AWS_CONDITIONAL_PUT=etag`, or a run
  warns and saves its state with a plain put.
- **Tools that read a remote directory output directly should read between runs**: during one
  they can see old and new files together ([output safety](#output-safety)). pqflow itself doesn't.
- **Set `memory_limit` below the container's memory** (`"3GB"` in a 4 GB task) so a large
  model spills or fails with a clear message instead of being killed.

If the data fits on one machine and only pqflow reads the outputs, a VM with a local
`output_dir` and a cron job is simpler, and keeps snapshots, the run lock and atomic swaps.

## Troubleshooting

**``source 'orders' not found at ./data/orders.parquet (try `pqflow gen-data` first)``**
The sample data isn't generated yet. Run `pqflow gen-data`, or point `[sources]` at your
own files.

**`model 'x' reads 'y', which is not selected and has not been built; try --select +x`.**
You selected a model whose input has never been built. Add `+` in front of the selector
to build the inputs too.

**`cannot reach the Ballista scheduler at ...`.** Nothing answers at `[cluster]` `scheduler`. Check
the address and that this machine may connect to it; pqflow doesn't fall back to running the
model here. To run without the cluster, remove `[cluster]`.

**`the cluster could not finish the query`.** The message ends with the scheduler's reason. An
S3 `403` means the scheduler's or the workers' own identity can't read the files; pqflow's
login is never used there.

**`configuring S3 for bucket 'x' from AWS_* variables`** (or `Google Cloud Storage ... GOOGLE_*`,
`Azure Blob Storage ... AZURE_*`). The store for that bucket or container could not be
built, usually because a required variable is missing, such as `AWS_REGION`,
`GOOGLE_SERVICE_ACCOUNT_PATH` or `AZURE_STORAGE_ACCOUNT_NAME`. Set it in the environment;
pqflow.toml is never read for credentials.

**`unsupported location '...': use a local path or one of s3://bucket/key, ...`.** The
URL scheme isn't `s3`, `gs`, `az`, `https` or (for `localhost`) `http`. `abfss://` isn't
supported.

**`freshness` fails with `server gave no date at https://...`.** The server's response has no
`Last-Modified` header, so pqflow can't tell how old the file is. Remove `freshness` from
that source, or have the server send the header.

**`model 'x' cannot append to its output: column 'ts' changed type from Timestamp(s) to
Timestamp(ms)`.** The output was written before pqflow stored timestamps in milliseconds. Run
`pqflow compact x` to convert it without losing rows, then run again
([column types](#column-types-other-tools-can-read)).

**A directory source returns no rows.** A directory reads only files ending in its format's
extension (`.parquet`, `.csv`, `.json` or `.arrow`). Rename the files, or point the source at
one file.

**`source 'x' column 'c' is Int64 in <folder>/a.csv but Utf8 in <folder>/b.csv`.** Files in one
source folder give a column types that can't be combined
([files whose columns differ](#files-whose-columns-differ)). Fix the value that made the second
file's column text, or cast the column where that file is made. A repeated CSV header name, or a
`has_header = false` file with a different column count, also fails naming the file.

**A CSV source's columns are `column_1`, `column_2`.** The first line was read as data. Either
the file has no header line (set `has_header = false` to say so), or the header is missing.

**`source 'x': has_header only applies to csv sources`** (or `delimiter ...`). These keys are
CSV-only; remove them, or set `format = "csv"` if the file is CSV. A `delimiter` must be one
ASCII character.

**`registering source 'x'`, caused by `Error during planning: source 'x' holds files of more than one compression, such as <folder>/a.csv (none) and <folder>/b.csv.gz (gzip); set compression = "none", "gzip", "bzip2", "xz" or "zstd" to read one kind`.** A folder
mixes plain and compressed files (or two codecs). Set `compression` on the source to read one
kind, or move the other files out.

**`source 'x': the name of a compressed file does not say its format; set format = "csv" or "json"`.**
The name ends in `.gz`, `.bz2`, `.xz` or `.zst` (or `compression` is set) but the part before
it is not a known format, as in `orders.gz`. Add `format = "csv"` or `format = "json"`.

**`cycle detected: a -> b -> a`.** Two or more models read each other. Break the loop,
usually by moving the shared logic into a new model that both read.

**A model can't find a table you know exists.** SQL folds unquoted names to lower case,
so `SELECT * FROM In_DK` looks for `in_dk`. Use lowercase model file names.

**`sets partition_by in both its header and [models.x]`.** Each setting lives in one
place. Delete it from the header or from `pqflow.toml`.

**Revenue prints float noise like `1234.5699999`.** Your `data/` was generated by an older
pqflow that wrote `amount` as a float. Run `pqflow gen-data` again.

**`source 'orders' (...) overlaps output_dir (...)`.** `output_dir` or a model's output
would land on (or inside) a source, so pqflow refused to start and wrote nothing. Point
`output_dir` somewhere else, or move the source.

**`.pqflow-state.toml cannot be used`.** The run state is damaged or from another pqflow
version. Run `pqflow run --full` once.

**A model says `up to date` but you expected a rebuild.** Only file times and sizes are
compared. Run `pqflow run --full`, or `--select` the model with `--full`.

**``model 'x' has not been built; run `pqflow run` first``** (from `pqflow compact`). There
is nothing to compact yet. Build the model first.

**`unknown metric 'x'; known metrics: ...`.** Check the name under `[metrics.<name>]` in
`pqflow.toml`. `--by` values must be listed in that metric's `dimensions`.

**`model 'x' cannot append to its output: ...`.** The new rows' columns don't match the
existing output. Run `pqflow run --full-refresh` (a `refresh` model: delete its output),
or set `on_schema_change = "append_new_columns"` if the change only adds columns.

**`model 'x' exceeded its memory_limit of ...`.** An operator that can't spill (often a
hash join) hit the limit. Raise `memory_limit`, or reshape the SQL to join less at once.
If the error names `ParquetSink` and the model has `partition_by`, the write hit it: every
open partition buffers a row group. Set a smaller
[`max_row_group_size`](#parquet-write-options), such as `10000`; the files get slightly
larger (about 3% in one test with 90 partitions). The model keeps its previous output.

**`model 'x' has no snapshots to roll back to`.** `keep_snapshots` was 0 when the output
was last replaced, so nothing was kept. Set it before the run you may want to undo.

**`no model has a snapshot for run id '...'`** (from `query --as-of`). Run ids are printed
by `pqflow run`; old ones are pruned once more than `keep_snapshots` exist.

**`warning: [models].order is ignored`.** Run order is now worked out from the SQL.
Delete the old `[models] order = [...]` line.

## Development

```bash
cargo fmt && cargo clippy -- -D warnings && cargo test
cargo clippy --all-targets --features google-sheets -- -D warnings && cargo test --features google-sheets
cargo clippy --all-targets --features postgres,mysql,sqlite -- -D warnings && cargo test --features postgres,mysql,sqlite
cargo clippy --all-targets --features cluster -- -D warnings && cargo test --features cluster
```

The second line builds the optional Google Sheets reader and runs its tests against a local fake
of Google's API. One more test reads a real sheet and is `#[ignore]`d: set `PQFLOW_TEST_SHEET_URL`
and `GOOGLE_APPLICATION_CREDENTIALS`, then run
`cargo test --features google-sheets -- --ignored reads_a_real_sheet`. The third line needs the
`sqlite3` command and, on Linux, OpenSSL's headers (`libssl-dev`).

Tests live in `tests/`. Each one builds a throwaway project from small generated Parquet
files, so there are no binary fixtures. The object storage tests run against local emulators and are
skipped by a plain `cargo test`:

```bash
docker compose up -d     # MinIO :9000, fake-gcs-server :4443, Azurite :10000, each with a pqflow-test bucket or container
scripts/s3-test.sh       # MinIO (S3)
scripts/gcs-test.sh      # fake-gcs-server (Google Cloud Storage)
scripts/azure-test.sh    # Azurite (Azure Blob Storage)
docker compose up -d --wait postgres mysql && scripts/db-test.sh   # Postgres :5433, MySQL :3307
scripts/cluster-test.sh  # Ballista schedulers and workers it starts itself, over MinIO
```

`cluster-test.sh` needs the two Ballista programs
(`cargo install --locked ballista-scheduler@56.0.0 ballista-executor@56.0.0`); CI runs it in
 `.github/workflows/cluster-tests.yml`.

Each script sets the emulator's local defaults for any variable you haven't set. MinIO no
longer publishes public images, so `docker-compose.yml` uses a release that must already be
in your Docker cache; CI (`.github/workflows/s3-tests.yml`) builds that same release from
source instead. fake-gcs-server runs from the `tustvold/fake-gcs-server` fork, the one
`object_store`'s own CI uses, because upstream doesn't accept the XML API uploads
`object_store` sends. It and Azurite are public images, run by
`.github/workflows/remote-tests.yml`.

`CLAUDE.md` describes the code layout, conventions and roadmap. The diagram at the top
is `docs/workflow.svg`, and the logo is `docs/logo.svg` (mark only: `docs/logo-mark.svg`); edit them as text.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
