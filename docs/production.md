# Running pqflow in production

The other pages in this folder explain each feature. This guide puts them in order: how to lay
out a project, test it, ship it, run it on a schedule, and recover when something goes
wrong. [`examples/production/`](../examples/production/) follows every recommendation here
and runs in pqflow's own test suite, so copy it to start a new project.

Each section gives a recommendation, then the reason for it. Links go to the
reference pages for the details.

## Contents

1. [Lay out the project in layers](#1-lay-out-the-project-in-layers)
2. [Choose a materialization](#2-choose-a-materialization)
3. [Test in two layers](#3-test-in-two-layers)
4. [Check every pull request](#4-check-every-pull-request)
5. [Separate dev, staging and prod](#5-separate-dev-staging-and-prod)
6. [Ship one image per change](#6-ship-one-image-per-change)
7. [Run it on a schedule](#7-run-it-on-a-schedule)
8. [Choose local or remote outputs](#8-choose-local-or-remote-outputs)
9. [Backfill and reprocess](#9-backfill-and-reprocess)
10. [Size and tune](#10-size-and-tune)
11. [Secure it](#11-secure-it)
12. [Runbooks](#12-runbooks)
13. [Upgrade pqflow](#13-upgrade-pqflow)
14. [Checklist](#checklist)

## 1. Lay out the project in layers

Name every model after its layer:

| Layer | Prefix | Reads | Usually |
|-------|--------|-------|---------|
| Staging | `stg_` | one source | a view that renames, casts and filters |
| Intermediate | `int_` | staging and other intermediate models | a view, or a table when several models read it |
| Facts | `fct_` | staging and intermediate models | a table or an incremental model |
| Marts | `mart_` | facts | a table: what people, dashboards and `pqflow metric` read |

- **One staging model per source.** Casting, renaming and dropping bad rows happen once, so
  no model downstream repeats them or forgets one.
- **Marts never read sources directly.** When a source changes shape, only its staging model
  changes.
- **Web sources are read-only and never skipped.** A source at an `https://` address is one
  file the server must answer `HEAD` and ranged `GET` for; a model that reads it rebuilds on
  every run, and `freshness` needs the server to send `Last-Modified`.
- **Excel suits small, hand-kept tables.** Set `sheet` rather than relying on the first one, and
  test the columns: one text cell in a number column makes the whole column text. A workbook is
  loaded into memory whole; past about 100 MB, export it as CSV.
- **Source files may change shape.** In a folder, columns are matched by name in every format:
  a reordered column is still the same column, one a file doesn't have reads `NULL`, and whole
  numbers widen to decimals. A column that is a number in one file and text in another fails the
  run naming the source and both files. CSV with `has_header = false` is positional, and its
  files must have the same number of columns
  ([details](sources.md#files-whose-columns-differ)).
- **The prefix sorts the files.** `pqflow dag` and `models/` then read in layer order.

pqflow finds the run order from each model's SQL, so the prefixes are a convention for
people, not something pqflow checks.

## 2. Choose a materialization

| The model's data… | Use | Why |
|-------------------|-----|-----|
| is cheap to compute and read by one or two models | `materialized = "view"` | nothing written; always current |
| is small, or must be recomputed in full each time | a table (the default) | simplest; skipped when nothing changed |
| only ever grows (events, logs) | `incremental` with `updated_at` | appends new rows only |
| changes rows in place and has a key (orders, customers) | `incremental` with `updated_at` and `unique_key` | merges changed rows into the output by key; rewrites the whole output each run |
| changes rows in place, and you ask how they were (a customer's address then) | the same with `keep_history` | keeps every version with the time it was valid; back the output up, as it [can't be rebuilt](models.md#keeping-the-history-of-a-row-keep_history) |
| is only today's state, and each run should add a day (stock, balances) | `incremental` with `updated_at` and [`on_vars_change = "append"`](models.md#a-day-per-run-on_vars_change) | keeps the days before when `--vars today=…` changes |
| has a key, and changes can arrive after newer ones | add [`late = "7 days"`](models.md#rows-that-arrive-late-late) to either | reads the last days again; without it such a change is missed |
| gets late corrections within a few days | `incremental` + `partition_by` a date + `lookback = "3 days"` | rewrites the recent partitions that changed |
| is long history with rare old corrections | `incremental` + `partition_by` a date + `refresh` tiers | checks recent days every run, older ones less often, freezes the oldest |

Things to know before you choose:

- **A view is recomputed on every read**: by every model, test and query that reads it. Make
  it a table once several models read it or it is expensive.
- **A plain incremental model never updates a row in place.** A changed row with a newer
  `updated_at` is appended again. Add `unique_key` to merge changed rows by key (it
  rewrites the whole output on every run, and rows deleted from the source stay until
  `--full-refresh`, unless the model [removes them](models.md#removing-deleted-rows)), or use `lookback` or `refresh` when rows change after they are first
  written ([incremental models](models.md#incremental-models)).
- **A `refresh` model is never skipped**, because its partitions come due as time passes.
  Put `refresh` on the fact tables that need it, and keep what reads them cheap.
- **A model downstream of an incremental one is rebuilt only when rows changed.** A run that
  appended no rows, or rewrote no partition with `lookback` or `refresh`, leaves its readers
  up to date. After a change of a table's SQL, only those are built [for which its rows are others](running.md#when-only-a-models-sql-has-changed). A `unique_key` model rewrites its output whenever it runs, so its readers are rebuilt too.
- **Every write is Parquet.** Set `sort_by` to the columns queries filter or join on most,
  and `bloom_filter_columns` to high-cardinality lookup keys
  ([sorted outputs](outputs.md#sorted-outputs-sort_by),
  [Parquet write options](outputs.md#parquet-write-options)).

## 3. Test in two layers

| Layer | What | When | Needs |
|-------|------|------|-------|
| Unit tests (`[unit_tests.<name>]`) | a model's logic on rows you write | every pull request | nothing: no data files, no credentials |
| Data tests (`[tests.<table>]`, `data_tests/*.sql`, source `freshness`) | the real data | after every scheduled run | the built outputs and the sources |

**Unit tests** catch logic changes: a filter dropped, a join key changed, a status renamed.
Write one for each rule a model encodes, with a row that the rule keeps and a row it drops.
`given.<table>` takes the rows of each table the model reads, including other models, so a
mart can be tested without building the fact table under it
([unit tests](testing.md#unit-tests)).

**Data tests** catch bad data: a duplicate key, a NULL where there must be none, a new
country code, a source that stopped arriving.

- Test the **sources** as well as the models, so bad raw data fails at the edge instead of
  quietly inside a mart.
- Give every source a `freshness` limit a little longer than its delivery interval. It
  checks the newest file's modification time, or a column with the time of a change in a
  [database, web API or sheet](testing.md#freshness-of-databases-web-apis-and-sheets), and needs no run.
- Every primary key gets `["not_null", "unique"]`.
- `unique` and `accepted_values` ignore NULLs, so pair them with `not_null`.
- Give a source that others change its [expected columns](testing.md#expected-columns), so a renamed column is named before
  the models that read it fail.
- Foreign keys get `{ relationships = { table = "customers", column = "customer_id" } }`;
  NULLs are ignored on both sides, so pair it with `not_null` too. Values compare as
  text: cast both sides to one type in the model when they differ.
- A check you want to watch before it can block a run takes
  `{ check = "unique", severity = "warn" }`: it prints `⚠ ... (warn)` and
  `pqflow test` still exits 0.
- When a few bad rows shouldn't hold back the good ones, `severity = "quarantine"` puts them into a file of their own. Set
  `max_quarantined` too, so a source that changes its format fails the model
  ([Bad rows in quarantine](testing.md#bad-rows-in-quarantine)).
- A delivery that broke off deletes rows in a model with `delete_missing`, `lookback` or `refresh`. Set `max_deleted` there, such
  as `"20%"` ([A limit for what a run deletes](models.md#a-limit-for-what-a-run-deletes-max_deleted)).
- A `--full-refresh` of the whole project drops what a source has deleted since. Set `full_refresh = false` on the models that are
  the only place with those rows ([Keeping rows that the source forgets](models.md#keeping-rows-that-the-source-forgets-full_refresh)).
- A rule that spans columns or tables goes in `data_tests/<name>.sql`, a SELECT that returns the
  rows that break it. Reconcile totals this way: two marts built from one fact table must add
  up to the same revenue ([SQL tests](testing.md#tests-written-in-sql)). Copy the folder into
  your image with `models/`.

`pqflow test` runs the unit tests, the freshness checks, the column checks and the SQL tests, and exits
non-zero when any of them fails ([data tests](testing.md#data-tests)).

`pqflow run --test` runs the column checks and SQL tests of the models while it builds them, and those of the sources before, and keeps a
model that fails out of Postgres and out of the models that read it
([test during the run](testing.md#test-during-the-run)). Use it when somebody reads a published table: a
separate `pqflow test` finds the bad rows only after they are there.

## 4. Check every pull request

Run `pqflow test --unit` on every pull request. It reads no data and needs no credentials,
so it is safe to run on code from any branch.
[`examples/production/ci/pull-request.yml`](../examples/production/ci/pull-request.yml)
is a GitHub Actions workflow to copy: unit tests in the pinned pqflow image, then the
project image.

`pqflow compile` plans every model without running it, which catches SQL errors and type
mismatches that unit tests don't cover. It needs to read the sources' schemas, so it fails
without data files. Run it in CI only if CI can read a small copy of the sources: a fixture
committed to the repository, or a read-only role on staging storage.

With a role that may read the output of production, CI can also show what a change does. Give the job an `output_dir` of its own:

- `pqflow run --defer s3://prod-bucket/pqflow --dry-run` names the models that the change builds, and why. It opens no source.
- The same without `--dry-run`, and with `--no-publish` and `--test`, builds and tests only those. It reads their sources.
- `pqflow diff <model> s3://prod-bucket/pqflow` then shows [which rows are different](running.md#compare-with-another-output);
  with `--exit-code` a difference is an error, for a change that should make none.

## 5. Separate dev, staging and prod

Keep one `pqflow.toml` and supply what differs per environment as environment variables:
`output_dir`, each source path or connection, and `memory_limit` accept `${NAME}` and `${NAME:-default}`
(see [environment variables](configuration.md#environment-variables)). Unset variables without a default fail the run
before anything is written.

- **Dev** uses the defaults: `output_dir = "${PQFLOW_OUTPUT_DIR:-target/pqflow}"`, and a local
  copy under `data/` from `pqflow gen-data`. [`pqflow run --sample "3 days"`](running.md#try-a-project-with-a-few-days-of-data) reads only the last days of the real sources. Every feature works
  locally, including snapshots and skipping. With `pqflow run --defer s3://prod-bucket/pqflow --no-publish` a change is
  tried [without building the other models](running.md#try-a-change-without-building-everything): reading that
  bucket is all it needs.
- **Staging and prod** set the variables in the job definition, for example
  `PQFLOW_OUTPUT_DIR=s3://staging-bucket/pqflow` and a source path variable such as
  `PQFLOW_SOURCE_ROOT`, used as `orders = "${PQFLOW_SOURCE_ROOT}/orders/"`. The same image,
  built from the same commit, runs in every environment. On AWS, each can be one use of the
  [Terraform module](../deploy/terraform/aws/README.md) with other values.
- **The tests, unit tests and metrics are the same everywhere**, because there is one file.

Never point a dev or staging `output_dir` at production storage. pqflow refuses an output
that overlaps a source, but it can't know that two different prefixes belong to the same
production system.

## 6. Ship one image per change

Build your own image from the released pqflow image, with your models and config in it:
[`examples/production/Dockerfile`](../examples/production/Dockerfile).

- **Pin the pqflow version** (`FROM ghcr.io/nandanthakur/pqflow:v0.5.0`), never `latest`.
  Upgrade it in its own pull request (see [Upgrade pqflow](#13-upgrade-pqflow)).
- **Tag your image with the commit SHA** and deploy that tag. The image then says exactly
  which models produced an output, and rolling back is deploying the previous tag.
- The image runs as the non-root user `pqflow` (uid 10001). When you mount a local folder
  into it on Linux, run it with `--user "$(id -u):$(id -g)"` so it can write there.

## 7. Run it on a schedule

pqflow is a batch job: it starts, builds the models, writes Parquet and exits. Run
`pqflow run && pqflow test` on a schedule.

- **Exit codes are the signal.** `run` exits non-zero when a model fails, and `test` when
  any check fails. 75 says only that another command has the `output_dir`, so try again later. Alert on a failed job. Don't parse the output.
- **The scheduler sends the alert**, not pqflow: a run that was killed, or never started, can't send one. The recipes in
  [`deploy/`](../deploy/) show how. To see later when a model failed or got slower, set
  [`keep_runs`](running.md#a-history-of-runs).
- **Read the results file when you want more than the exit code.** `pqflow run --results
  /path/run.json` and `pqflow test --results /path/test.json` write one JSON document per
  command with every model's or test's status, rows, bytes and error, so a scheduler wrapper
  can report which model failed without parsing output. The file is written when the command
  fails too (models that never started are `not_run`), not at all when `pqflow.toml` doesn't
  load; the path must be local ([results file](running.md#results-file)). Its `error_kind` tells a
  source that didn't answer, which is worth another try, from SQL that somebody has to repair.
  To follow a long run while it goes on, add
  [`--events`](running.md#follow-a-run-from-a-program). For a data catalogue such as Marquez or DataHub, add
  [`--openlineage`](running.md#tell-a-data-catalogue).
- **Never let two runs overlap.** A local `output_dir` is locked on one machine
  (`<output_dir>/.pqflow.lock`): a second `pqflow run`, `compact`, `rollback`, `rename` or `clean --yes` fails
  after retrying for about 250 ms instead of waiting for the first to finish. Where two schedules can meet, let the
  second one wait with [`run --wait "10 minutes"`](running.md#wait-for-another-run). For a remote `output_dir`, set
  [`remote_lock = true`](outputs.md#locking-a-remote-output_dir). Also keep
  `concurrencyPolicy: Forbid` on a Kubernetes CronJob, and a schedule interval longer than
  the longest run.
- **Run `test` after every `run`**, even when the run succeeded: the tests are what catch
  wrong data in a source.
- **Set [`replace = "after_tests"`](testing.md#test-before-replacing-replace) on the models whose Parquet files others read**,
  so that a new output is in place only once it has passed. It needs `run --test`.
- **Schedule `pqflow run --test && pqflow test` when you publish to Postgres.** The first stops bad rows
  before they are published. The second adds what `--test` leaves out: `freshness` and
  unit tests. It runs the other tests a second time.
- **Go easy on a source database.** A model that reads one is rebuilt on every run, and every
  command that reads its source connects to it. Schedule runs outside busy hours,
  point the connection at a read replica if you have one, and land big tables in a `stg_` model
  first: an incremental model whose filter is a comparison on a date or number reads only the new
  rows, because the filter runs in the database.
- **Give pqflow its own copy of a DuckDB file** when another program writes to it: DuckDB lets
  either one writer or several readers open a file, so a run fails while the writer has it open.
- **Compact on its own schedule.** Incremental models add a file per run; run
  `pqflow compact` weekly, in a slot where no run is scheduled.

The [`deploy/`](../deploy/) folder has a Kubernetes CronJob with identity examples for EKS,
AKS and GKE, and recipes for AWS ECS Fargate, Azure Container Apps Jobs, Google Cloud Run
Jobs and [Apache Airflow](../deploy/airflow.md) ([deploying](deploying.md)).

## 8. Choose local or remote outputs

This is the most important choice in a deployment. Run state, and so skipping, works with
either, and so do snapshots and replacing an output all at once.

| | Local `output_dir` (a disk or a mounted volume) | Remote `output_dir` (`s3://`, `gs://`, `az://`) |
|---|---|---|
| Skips unchanged models | yes | yes: the state is the object `<output_dir>/.pqflow-state.toml`, saved with a conditional write, so a run that finds it changed by another run fails with `two runs overlapped` |
| `refresh` remembers when each partition was refreshed | yes | yes, in the same state object |
| Snapshots, `rollback`, `query --as-of` | yes (`keep_snapshots`) | yes; the store [copies](outputs.md#snapshots-and-rollback) each output that is replaced whole |
| Replacing a directory output | an atomic rename | all at once for pqflow, through the list of objects in the state; a tool that lists the folder itself can see old and new files together during a run ([output safety](outputs.md#output-safety)) |
| Run lock (`.pqflow.lock`) | yes, on one machine; a network filesystem may not enforce it between machines | with [`remote_lock = true`](outputs.md#locking-a-remote-output_dir), also between machines; a killed run holds it for two more minutes. Without it, overlapping runs are only detected on the state file |
| Who can read the outputs | the machine with the disk | anything with access to the bucket |

Models that read a **remote source** are skipped too when its objects are unchanged (same
paths, sizes, modification times and ETags in the listing), whichever `output_dir` you use.
A source that can't be listed is never skipped.

On a remote `output_dir` the state is written with a conditional put. A store that rejects
conditional puts gets a plain put and one warning per run, and then overlapping runs are not
detected at all. S3, MinIO, Google Cloud Storage and Azure Blob Storage support them. For an older server that
speaks S3 but doesn't, set `AWS_CONDITIONAL_PUT=disabled`.

- **Choose local** when the data fits on one machine and only that machine (or a volume it
  shares) reads the outputs. Every feature works.
- **Choose remote** when other systems (a warehouse, a notebook, a BI tool) read the
  outputs. Then:
  - unchanged models are skipped as locally, and a run that dies never leaves pqflow a mix of
    old and new rows, but let those systems read between runs: during one they can see old and
    new files together;
  - set `keep_snapshots`, to be able to roll back. Object versioning of the bucket also covers
    appends and a lost state file;
  - never delete `.pqflow-state.toml`, which says which files are the output; to rebuild
    everything use `pqflow run --full --full-refresh` (`--full` alone still adds to
    incremental models);
  - set `remote_lock = true`, so that a second run fails before it changes anything. Without it the state
    file is the only place an overlap is noticed.

**Dashboards and apps** usually want a database, not files. Give the marts they read a
[`publish`](outputs.md#publishing-to-postgres) setting: pqflow copies each one into a Postgres
table in one transaction after it builds, wherever `output_dir` is. Publish small marts, not raw
or staging models: every row is written again each time the model changes, except in an
[incremental model](outputs.md#publishing-to-postgres) that merges or appends.

```toml
[models.mart_daily_revenue]
publish = { type = "postgres", connection = "${BI_DB_URL}", table = "bi.daily_revenue" }
```

Give pqflow its own login and schema, and let the readers' role see what it creates:

```sql
CREATE ROLE pqflow_writer LOGIN;  -- set its password from your secret store
CREATE SCHEMA bi;
GRANT USAGE, CREATE ON SCHEMA bi TO pqflow_writer;
GRANT USAGE ON SCHEMA bi TO dashboards;
ALTER DEFAULT PRIVILEGES FOR ROLE pqflow_writer IN SCHEMA bi GRANT SELECT ON TABLES TO dashboards;
```

The login that creates a table must stay the one that publishes to it: only the owner may add
columns. Point each environment at its own database through `${BI_DB_URL}`; two environments
that share a table overwrite each other's rows.

## 9. Backfill and reprocess

| You need to… | Run | What happens |
|--------------|-----|--------------|
| rebuild one model and what depends on it | `pqflow run --select model+ --full` | only those models, ignoring the run state; incremental ones still add to their output |
| restart incremental models after changing their SQL | `pqflow run --full-refresh` | each incremental model is rebuilt whole, [without the rows that the source no longer has](models.md#incremental-models) (a `refresh` model refreshes every partition that isn't frozen, a `keep_history` model keeps its history, and one with [`full_refresh = false`](models.md#keeping-rows-that-the-source-forgets-full_refresh) keeps its rows) |
| reprocess a different date range | `pqflow run --vars start_date=2026-06-01` | an incremental model whose values changed is rebuilt whole, as with `--full-refresh`, and the run warns; one with [`on_vars_change = "append"`](models.md#a-day-per-run-on_vars_change) adds to its output |
| … on a `refresh` model | add `--include-frozen` | without it, only partitions due under the tiers see the new value; frozen ones keep the old rows |
| see first what a run would do | `pqflow run --dry-run`, with the same flags | prints each model with [the reason](running.md#see-what-a-run-would-do), and writes nothing |
| give a model another name | rename its file, then `pqflow rename <old> <new>` before the next run | the new name [gets the output](outputs.md#renaming-a-model), its snapshots and its quarantine; a model that keeps a history would start a new one otherwise |
| remove a model | delete its file, then `pqflow clean`, and `pqflow clean --yes` when the list is right | the [files it left](outputs.md#what-deleted-models-leave) are deleted, and with `--tables` its published table too |
| forget a person | mark the row in the source, then `pqflow run` | with [`erase_when`](models.md#erasing-a-person-erase_when), the person leaves the output, its snapshots, its quarantine and its published copy; set it on each model that keeps rows or snapshots |
| pick up corrections to old partitions of a `refresh` model | `pqflow run --include-frozen` | frozen partitions are compared and rewritten if they changed |

- **Bound history with a variable.** A `$start_date` in the fact table's `WHERE`, with a
  default in `[vars]`, turns a backfill into one `--vars` flag
  ([variables](models.md#variables)).
- **Run a large backfill by hand, between scheduled runs**, so it can't overlap one.
- **Variables are written to `.pqflow-state.toml` and printed in errors.** Never pass a
  secret through `--vars`.

## 10. Size and tune

- **Set `memory_limit` below the container's memory**: `"3GB"` in a 4 GB container. A model
  that outgrows it spills sorts and aggregates to disk, or fails with
  `model '<name>' exceeded its memory_limit` and keeps its previous output, instead of the
  whole job being killed. Give the one heavy model its own limit in `[models.<name>]`
  ([memory limits](running.md#memory-limits)).
- **`-j N` caps how many models run at once.** Lower it if parallel models compete for
  memory.
- **Find the slow model** with `pqflow run --analyze`, which prints each model's executed
  plan with rows, time and spill per operator.
- **Keep `lookback` and `refresh` windows small.** The rows inside the window are held in
  memory during the compare.
- **Let the files tell you what to tune.** `pqflow inspect <model>` shows a built output's
  size per column, sort order and how much a filter can skip, and suggests settings
  ([inspect](outputs.md#inspect-an-output)).
- **Make lookups cheaper in this order**: `sort_by` the column people filter on, then a lower
  `max_page_rows`. Give ordered ID and timestamp columns
  `encodings = { … = "delta_binary_packed" }` to shrink them. Set `writer_version = "2.0"`
  only when every reader supports it ([which options help](outputs.md#which-write-options-help)).
- **Watch the file count.** `pqflow compact` merges small files; `target_rows_per_file` caps
  file size on every write.
- **Snapshots use space.** `keep_snapshots = 2` keeps two extra copies of every table that is
  replaced whole, and downstream of an incremental model
  (without `unique_key`) those tables are replaced only when its rows changed.

### When one machine isn't enough

First try a larger machine, `memory_limit` (sorts and aggregates spill to disk), `incremental`
models and `partition_by`: they are simpler than a cluster and cover most projects. A
[Ballista cluster](running.md#large-models-on-a-cluster) is worth running when a model
reads tens of gigabytes or more from S3 every time, returns far fewer rows than it reads, and
takes too long on the largest machine you want to pay for. pqflow receives every result row, so
a model that copies most of its input gains nothing.

- **Start with [`deploy/kubernetes/ballista.yaml`](../deploy/kubernetes/ballista.yaml)**: a
  scheduler, workers that scale with CPU use, and a network policy. With
  [Apache Airflow](../deploy/airflow.md#with-a-ballista-cluster), they run only while pqflow does.
- **Notice lost workers sooner.** The scheduler waits 180 seconds by default. The example sets
  `--executor-timeout-seconds=30`, with `--executor-heartbeat-interval-seconds=5` on the workers.
  Lower both: at the default heartbeat of 60 seconds, a 30-second timeout drops healthy workers.
- **Avoid spot machines for all workers.** Lost work runs again, but losing several workers in one
  query can fail the model. It then keeps its previous output, and the next run tries again.
- **Leave `min_input` high** and use `cluster = "always"` for a model you have measured to be
  faster there. `pqflow run --explain` shows where each model runs and why.
- **Upgrade together.** Scheduler, workers and pqflow must be on the same Ballista major version.

## 11. Secure it

- **No keys in `pqflow.toml` or the image.** Give the container a workload identity: an IAM
  role (ECS task role, EKS service account), a GKE or Cloud Run service account, or an Azure
  managed identity. pqflow reads credentials only from the `AWS_*`, `GOOGLE_*` and `AZURE_*`
  environment variables.
- **A Google Sheets key is a secret.** `GOOGLE_APPLICATION_CREDENTIALS` names a service
  account key file: keep the file in a secret store and mount it into the container (a
  Kubernetes secret, ECS or Cloud Run secret, a key vault), never in the image, the repository
  or `pqflow.toml`, which has no key setting for it. pqflow asks only for the read-only
  `spreadsheets.readonly` scope, unless it [publishes to a sheet](outputs.md#publishing-to-a-google-sheet),
  and sends the token only to Google's Sheets API. Share each sheet with the service account's email
  address and nobody else, with view access, or as an editor for one that a model is published to.
- **A database URL is a secret.** Write `connection = "${ORDERS_DB_URL}"` and set the variable
  from a secret store; pqflow warns about a password written in `pqflow.toml` and never prints
  one. Give pqflow its own login that may only `SELECT` the tables or views it reads, and another for publishing:
  two entries of [`[connections]`](configuration.md#connections). TLS with
  certificate checking is the default; add `sslrootcert` for a private authority rather than
  turning the check off ([databases](sources.md#databases)).
- **Personal data leaves as a pseudonym, if at all.** [`hmac`](models.md#pseudonyms) makes one with a key of `[keys]`. Keep the key in
  the secret store, and apart from whoever reads the output. Losing it means new pseudonyms for everybody.
  Put it in a [`mask`](metrics-and-catalog.md#hide-a-column-mask) on the first model that has the column, and tag the column, so that the
  catalog shows what is made from it.
- **An ADBC or ODBC driver is code that you trust.** It runs inside pqflow, with its rights and its environment
  variables. Install it from its publisher, at a fixed version, and give the user that runs pqflow no right to change it
  ([ADBC](sources.md#adbc)).
- **The login that publishes is a different one.** It needs `CREATE` and `USAGE` on one schema and
  nothing else: no superuser, and no rights on tables pqflow didn't create.
- **Least privilege:** read-only on the source prefixes, read-write only on the `output_dir`
  prefix. The pipeline should not be able to delete raw data even if misconfigured.
- **A Ballista cluster has no login.** Whoever reaches the scheduler's port can run queries with
  the workers' permissions: keep it on a private network that only pqflow can enter. Give
  scheduler and workers their own role with read access to the sources and `output_dir` and no
  write or delete permission; only pqflow writes. pqflow never sends them its credentials.
- **Keep sources and outputs in separate prefixes or buckets.** pqflow refuses to start when
  an output overlaps a source, and the IAM split makes it impossible rather than refused.
- **Metric `expression`s are inserted into SQL as written.** Treat `pqflow.toml` as code:
  review changes to it like changes to `models/`.
- **The image is non-root** and runs under `tini`; keep it that way in your own image.

## 12. Runbooks

**A model failed.** Its previous output is still in place, because every write goes to a
staging location first, and models downstream of it didn't run. Read the error, which names
the model, fix the SQL or data, and run again. The models that succeeded are skipped next
time.

**A model failed its tests in `run --test`.** The output names the test and prints its query. The model's
table still has its old rows, and the models that read it still have their old output. Its own
Parquet output is the new, bad one: `pqflow query "<the printed query>"` shows the rows. With
[`replace = "after_tests"`](testing.md#test-before-replacing-replace) it is the old one too. Fix the source, the SQL or the
test, and run again with `--test`: only what changed is rebuilt, and what was held back is built and
published once the tests pass. If the rows are right after all, `pqflow run` without `--test`
publishes them.

**A bad output was published.**
- With `keep_snapshots`: `pqflow rollback <model>` restores the previous
  output. Models downstream rebuild from it on the next run. Use
  `pqflow query --as-of <run-id> "<sql>"` to compare runs first; every run prints its run id.
- Without it, on a remote `output_dir` with object versioning: restore the previous object versions from the bucket, then run
  `pqflow run --select <model>+ --full`.
- Either way, deploy the previous image tag if a code change caused it.

**A model built but wasn't published.** The error names the table, which still has its old rows.
Fix the cause and run again: only the copy is repeated. If a column was removed or changed type,
drop the table first; views and grants on it go too, so recreate those.

**A source is stale.** `pqflow test` fails its `freshness` check, naming the source and its
age, or the column without a new enough time. Fix the delivery upstream. Don't widen the limit to make the alert go away.

**A model ran out of memory.** The error names the model and its limit. Raise that model's
`memory_limit` (and the container's memory), lower `-j`, or reduce what the model holds: a
smaller `lookback` window, or an aggregation pushed into an upstream model. If the error names
`ParquetSink` on a partitioned model, set a smaller `max_row_group_size`, such as `10000`: every
open partition buffers a row group, and the files get only slightly larger.

**An incremental append failed a schema check.** The SELECT's columns no longer match the
existing output. Nothing was written. Either run `pqflow run --select <model> --full-refresh`
to rebuild it, which drops the rows that the source no longer has, or, if the change only adds columns, set
`on_schema_change = "append_new_columns"`, or `"widen"` if a type also got wider ([adding columns](models.md#adding-columns-on_schema_change)).

**The state file is unreadable.** `pqflow run` stops before building anything. Run
`pqflow run --full`, which runs every model and writes a new state file. Incremental models keep
their rows and add the new ones.

## 13. Upgrade pqflow

1. In a pull request, change the version in your Dockerfile's `FROM` line (and in CI).
2. Read the release notes for changes that rebuild models once on the first run after the
   upgrade, and expect a longer run. A new setting isn't one: it rebuilds only the models that set it.
3. Run `pqflow compact` once after upgrading from a version that wrote text as a view type or
   timestamps in seconds: it makes old incremental files readable by other tools, and an
   incremental model with a timestamp in seconds can't append until it's done
   ([column types](outputs.md#column-types-other-tools-can-read)).
4. Know that going back can need a step: once a pqflow that keeps hashes of file lists has
   saved the run state (`version = 2`), an older one stops with
   `.pqflow-state.toml cannot be used` until you run `pqflow run --full` once with it.
5. Let CI run the unit tests, then run the new image against staging and its data tests
   before prod.

## Checklist

- [ ] Models named by layer; one staging model per source
- [ ] Each model's materialization chosen from the table in section 2
- [ ] A unit test for every rule a model encodes, run on every pull request
- [ ] `not_null` + `unique` on every key; `freshness` on every source
- [ ] One `pqflow.toml`, with per-environment paths and limits supplied as environment variables
- [ ] Your own image, `FROM` a pinned pqflow version, tagged with the commit SHA
- [ ] `pqflow run && pqflow test` on a schedule that can't overlap, with an alert on failure
- [ ] `pqflow run --test` in that schedule if anyone reads a published table
- [ ] Local or remote `output_dir` chosen knowing what each gives up; versioning on a remote output bucket
- [ ] `memory_limit` below the container's memory
- [ ] A workload identity with read-only sources and read-write only on the output prefix; no keys in config
- [ ] `pqflow compact` on its own schedule if there are incremental models
