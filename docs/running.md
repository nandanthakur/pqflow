# Running models

What `pqflow run` builds, in what order, with how much memory, and what it reports.

- [Run part of the graph](#run-part-of-the-graph)
- [See what a run would do](#see-what-a-run-would-do)
- [Try a change without building everything](#try-a-change-without-building-everything)
- [Compare with another output](#compare-with-another-output)
- [Try a project with a few days of data](#try-a-project-with-a-few-days-of-data)
- [Skipping up-to-date models](#skipping-up-to-date-models)
  - [When only a model's SQL has changed](#when-only-a-models-sql-has-changed)
- [Models that ask for the time](#models-that-ask-for-the-time)
- [Parallel runs](#parallel-runs)
- [When something fails](#when-something-fails)
- [Memory limits](#memory-limits)
- [Large models on a cluster](#large-models-on-a-cluster)
- [Watch mode](#watch-mode)
- [Run stats and query plans](#run-stats-and-query-plans)
- [Results file](#results-file)
- [A history of runs](#a-history-of-runs)
- [Follow a run from a program](#follow-a-run-from-a-program)
- [Tell a data catalogue](#tell-a-data-catalogue)

## Run part of the graph
`--select` (`-s`) takes one selector:

| Selector  | Runs |
|-----------|------|
| `model`   | just that model |
| `model+`  | the model and everything downstream of it |
| `+model`  | the model and everything upstream of it |
| `+model+` | both |

In place of `model`, a selector can name a group:

| Group | Models |
|-------|--------|
| `tag:hourly` | those with this [tag](models.md#tags) |
| `path:staging` | those in `models/staging/`, at any depth |
| `path:staging/shop` | the same for `models/staging/shop/` |

- **A `+` works for each model of the group**: `+tag:hourly` also runs everything that they read, and `path:staging+`
  everything that reads them.
- **A group without models is an error**, as an unknown model is, so a typo in a schedule doesn't pass as a run with
  nothing to do.
- **A path starts in `models/`**, without naming it, and has `/` on every system.
- **A model with exactly that name comes first**: if there is a file `tag:x.sql`, `tag:x` is that model.

pqflow doesn't start anything by itself, so a tag is no schedule. Two schedules can use one project, such as
`--select tag:hourly` and `--select tag:daily`, but [only one of them can run at a time](outputs.md#output-safety). [`--wait`](#wait-for-another-run) lets the second
one wait for the first.

Models outside the selection aren't rebuilt; their last outputs are read instead. If one
of them hasn't been built yet, pqflow stops before running anything and suggests a selector that
builds it, such as `+model` or `+tag:hourly`. Only the [sources that the selected models read](sources.md#which-sources-a-command-opens)
are opened, and none for a model that is [up to date](#skipping-up-to-date-models). So a missing source stops a run only
when one of those models reads it, and then before anything is built.
`pqflow test` takes the same selectors ([testing part of the graph](testing.md#test-part-of-the-graph)), and `pqflow run --test` runs the
tests of the selected models, and of the sources they read, as it builds them ([test during the run](testing.md#test-during-the-run)).

## See what a run would do
`pqflow run --dry-run` decides about each model as a run does, prints it with the reason, and stops there:

```text
$ pqflow run --dry-run
build  stg_orders     its SQL has changed
skip   stg_customers  up to date
maybe  daily_revenue  reads 'stg_orders', which is built
maybe  order_report   reads 'order_log', which is built
dry run: 1 to build, 2 maybe, 1 up to date; nothing was written
```

- `build`: the model is built. With several reasons, all of them are there.
- `maybe`: it reads a model that is built, and is itself built only if that one gets new rows, for an incremental model, or other rows in [what
  it uses](#when-only-a-models-sql-has-changed), for one whose SQL or settings have changed.
- `skip`: it is [up to date](#skipping-up-to-date-models).
- `view`: every run plans it.

The reasons name what is different from the last build: the SQL, a setting, a variable, a source, a model that it reads, or an output that is
gone. Or they say why the model is built by every run, such as a database source, which can't be checked for changes.

It works with `--select`, `--defer`, `--no-publish`, `--sample`, `--full`, `--full-refresh`, `--include-frozen`, `--test`, `--keep-going`, `--jobs`, `--vars` and `--events`. With `--select` it also warns about a
model outside the selection that is out of date and that a selected one reads, as the run would read its old output. A run
itself doesn't look for that.

Nothing is written, the run state included, and no [lock](outputs.md#output-safety) is taken, so it can run during another run; it then sees what that one has saved so far.
It makes the checks that come before the first model, but opens no source and plans no SQL: a missing
database or a wrong column is only found by the run, or by [`pqflow compile`](commands.md).

The run gives the same reasons in `why` of its [results file](#results-file) and in the event [`decided`](#follow-a-run-from-a-program).

## Try a change without building everything
`pqflow run --defer <output_dir>` builds what you changed in an `output_dir` of your own, and reads all other models from
the `output_dir` of another run, such as that of production:

```text
$ pqflow run --defer s3://warehouse/prod --no-publish
reading 11 models from s3://warehouse/prod: stg_orders, stg_customers, ...
run id: 20260105T060002417000
✓ daily_revenue                97 rows     2.1 KB     12ms  -> out/daily_revenue.parquet
done: 1 model, 97 rows written, 2.1 KB, 0.41s
```

`output_dir` in `pqflow.toml` is where this run writes, and has to be another folder: `output_dir = "${PQFLOW_OUTPUT_DIR}"` lets each
[environment](configuration.md#environment-variables) have its own. Nothing is ever written to the folder that `--defer` names.

- **A model is read from there** if its SQL, its settings, its variables and the views that it reads are as they were when it was built
  there, and so are all the models that it reads. Comments and spaces don't count.
- **All others are built here**: those you changed, and what reads them. Once a model is built here, it stays so: the next
  run with `--defer` reads and updates the one that is here. Delete your `output_dir` to start again.
- **The data isn't compared.** If a source has new files since production ran, a model that is read from there doesn't have them.
- **With `--select` the selected models are built**, changed or not, and the models outside the selection that aren't built
  here are read from there. One that has other SQL or settings there is read with a warning.
- `--full` builds every selected model here, and `--full-refresh` every incremental one.
- `--dry-run` shows what would be built.
- **A renamed model that keeps a history starts empty here**, with a warning that names the old output over there.
  [Rename it](outputs.md#renaming-a-model) in production first, then try the change.
- A model that reads a view and that production built with pqflow 0.4 is built here, as its run state doesn't have the SQL of the
  views. That ends when production builds it again.

Only the run reads from there. A `pqflow query` afterwards, or `pqflow test`, sees the models that are in your own `output_dir`;
`pqflow run --defer ... --test` tests what it builds.

**`--no-publish` publishes nothing.** Without it, a model with a [`publish`](outputs.md#publishing-to-postgres) setting that is built here is
also copied to its table, which may be the one of production. What is built with `--no-publish` is published by the next run
without it. It works without `--defer` too.

## Compare with another output
Before a change goes live, `pqflow diff <model> <output_dir>` shows what it does to the rows. It compares the output that you have built
with the one of the same model in another `output_dir`:

```text
$ pqflow diff customers s3://warehouse/prod
customers: 1,204 rows here, 1,203 rows in s3://warehouse/prod
column segment is only here
1 row is only here:
+------+---------+
| id   | country |
+------+---------+
| 1204 | AT      |
+------+---------+
2 rows have other values (country in 2):
+----+--------------+--------------------------------+
| id | country here | country in s3://warehouse/prod |
+----+--------------+--------------------------------+
| 17 | DE           | AT                             |
| 90 |              | AT                             |
+----+--------------+--------------------------------+
```

- **A model with a `unique_key`** has its rows paired by that key, so a row with another value shows as changed, with the columns in which it is. For a model
  with `keep_history` the key is that of a version.
- **For any other model** a row is the same if all its values are, and a row that is there twice is not the same as one that is there once. A
  changed row is then one only here and one only there. So are those of a model in which a key is repeated.
- **Columns** that only one of them has are named, and so are other types. The rows are compared in the columns that both have.
- Of each kind it shows at most five rows. The order of the rows doesn't count.
- With `--exit-code` the command ends with exit code 1 if there is a difference, for a check in CI. Without it, only an
  error does.

It only reads, in both folders, so it can run at any time. It reads both outputs whole, within the
[`memory_limit`](#memory-limits) of the project. A view has no output to compare, and a model that is one file here and a folder there, as after a change of
`partition_by`, can't be compared.

## Try a project with a few days of data
`pqflow run --sample "3 days"` reads of each source only its last three days, so that a project can be tried
in a moment. The length is written as in `freshness`: `24h`, `6 hours`, `3 days`.

```text
$ pqflow run --sample "3 days"
sampling clicks: day > 2026-02-27
reading all of shops: it has no column of dates or times
```

**A sample needs an `output_dir` of its own.** Its run state says that it is a sample, and it isn't mixed with whole
outputs: `--sample` refuses an `output_dir` that has others, and a run without it, or a `--defer` from it, refuses one that has
a sample. Let your [environment](configuration.md#environment-variables) name the folder, such as `output_dir = "${OUT:-output}"`, and run
`OUT=try pqflow run --sample "3 days"`. `query`, `inspect` and `test` then read the sample with the same `OUT`. Delete the folder when you are done.

- **The days count back from the newest row** of each source, not from today, so a copy of last month's data
  gives a sample too. Rows that are more than a day in the future, such as `9999-12-31`, don't count as the newest, and are left out.
  So are rows without a time.
- **The column** is the one that `sample_by` of the [source](configuration.md) names, then that of its `freshness`, then its only column of dates or
  times. A source without one, or with several and no name, is read whole, and the run says so:

  ```toml
  [sources]
  orders    = { path = "data/orders.parquet", sample_by = "ordered_at" }
  customers = { path = "data/customers.parquet", sample_by = false }   # all of them
  ```

  Use `false` for a list that the others are joined to. If it has a column such as `created_at`, only the newest customers would be in
  the sample otherwise. A column of text is read as a time.
- **Less is read**: a database filters the rows itself, if it [does so for models](sources.md#databases), and of Parquet files only the parts that can have such days
  are read. CSV and JSON files are read whole to find the newest row, and filtered after that.
- **Every selected model is built anew**, also an incremental one or one with `keep_history`. Nothing of an earlier sample is left in it.
- **Nothing is published**, no [snapshot](outputs.md#snapshots-and-rollback) is kept, and no model is sent to a [cluster](#large-models-on-a-cluster).
- The [results file](#results-file) has the length in `sample`.

With `--select` the models outside the selection are read as the last sample left them. `--sample` doesn't work with `--defer`, whose
models have all the data, or with `--watch`.

## Skipping up-to-date models
After a run, pqflow writes `.pqflow-state.toml` into `output_dir`. The next `pqflow run`
skips a model (printing `- name  up to date`) when all of this still holds:

- its SQL without comments and spaces, the variable values it uses and the settings that decide its output are the same:
  `partition_by`, `materialized` with `updated_at`, `lookback`, `refresh`, `target_rows_per_file`,
  `sort_by`, `unique_key`, `delete_when`, `delete_missing`, `erase_when`, `keep_history`, `late` and the [Parquet write options](outputs.md#parquet-write-options),
  and its checks with [`severity = "quarantine"`](testing.md#bad-rows-in-quarantine).
  [`exact_decimals`](models.md#for-the-whole-project-exact_decimals) is one for all models.
  Changing `on_schema_change`, `on_vars_change`, `full_refresh`, `memory_limit`, `keep_snapshots`, `max_quarantined`, `max_deleted`, `cluster`, `tags`, `replace` or `publish` rebuilds nothing;
- every source has the same path and [settings](sources.md#sources-and-formats) in `pqflow.toml`, and [the files that it reads](sources.md#subfolders)
  are the same, each with the same modification time and size (a remote source's objects are
  listed, and their ETags are compared too);
- the outputs of the models it reads have the same files, modification times and sizes,
  and none of them was rebuilt in this run (an incremental model that added no rows, or a
  `lookback` or `refresh` model that rewrote no partition, does not count as rebuilt, and nor does one whose
  [new SQL gives this model the same rows](#when-only-a-models-sql-has-changed));
- its own output still exists.

A view is never skipped: it is planned on every run, and the models that read it are
skipped or rebuilt by what is under it. A `refresh` model is never skipped either: its
partitions come due as time passes. A model downstream of an incremental model is skipped
when a run of that model changed nothing, and rebuilt when it added rows or changed a
partition. A model that [asks for the time](#models-that-ask-for-the-time) isn't skipped either, or only on the same day.
A `unique_key` model rewrites its whole output, so its readers are always rebuilt
after it runs. The file also keeps, for each `refresh` model, when
each of its partitions was last refreshed (a `refreshed` table of date to unix seconds), and a
hash of the SQL each model was last built with, for the
[warning about changed SQL](models.md#incremental-models). Each entry has a hash of every part of the model's definition that is set, to [say which one
changed](#see-what-a-run-would-do), and the columns that it used of each model it read. Of the files a model read it keeps
one hash per source or model, not a list, so a source of thousands of files doesn't make it large.
A model that fails loses its entry, so it runs again next time. `--select` only considers
the selected models and leaves the other entries in the file as they are.

A setting that a newer pqflow adds counts only once a model sets it, so upgrading doesn't rebuild
the models that don't use it. A state file with lists of
files (version 1) is still read, and rebuilds nothing; the next save writes version 2.

`pqflow run --full` ignores the state: every selected model runs and the file is
replaced with this run's entries. Tables are rebuilt, but an incremental model still adds to the
output it has; `--full-refresh` rebuilds it. If the state file can't be parsed (or comes from another
version), `pqflow run` stops before building anything; `--full` runs everything and fixes
it. So does deleting the file of a local `output_dir`.

Good to know:

- A remote `output_dir` (`s3://`, `gs://`, `az://`) keeps the state in the object
  `<output_dir>/.pqflow-state.toml`, loaded at the start of a run and saved when
  models start and when all of a stage are done. Before models are built, their entries are
  dropped and saved, so a run that dies mid-build rebuilds them next time. The save is a conditional put: if the object
  changed since this run read it, the run fails with `two runs overlapped` and the other
  run's state stays. The object's first line names the run that wrote it, so a put that is
  sent again because its answer got lost is not taken for an overlap. To stop the second run before it
  builds anything, [lock the `output_dir`](outputs.md#locking-a-remote-output_dir). A store that rejects
  conditional puts, or S3 with `AWS_CONDITIONAL_PUT=disabled`,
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
- `--full` is separate from `--full-refresh`, which only restarts incremental models, except those with [`full_refresh = false`](models.md#keeping-rows-that-the-source-forgets-full_refresh).

### When only a model's SQL has changed
A new column in a model doesn't build everything downstream. If the SQL or the settings of a table have changed, but not the
sources behind it, the run builds it and compares the new output with the old one, in the columns that each reader uses, also in a
filter or a join. A reader for which all rows are the same is skipped, and so is what reads that one. So these build only the model itself:

- a new column, if the reader doesn't use it. `SELECT *` uses every column;
- another `sort_by`, `target_rows_per_file` or `compression`: the order of the rows doesn't count;
- SQL that is written in another way and gives the same rows.

When in doubt, the reader is built: if a source or a variable has changed too, if the reader wasn't part of the run that built
the model, if an older pqflow built it last, if a column has another
type, or if the output becomes a folder or a file, as with a new `partition_by`. The comparison reads those columns of both outputs, and only
happens after such a change. An incremental model isn't compared, but can be the reader.

## Models that ask for the time
A model such as `SELECT id, due < now() AS late FROM invoices` has another result later, although no file has changed. So
the functions that ask for the time decide too whether a model is skipped:

| In the model's SQL, or in a view that it reads | The model is built |
|---|---|
| `now()`, `current_timestamp`, `current_time` | on every run |
| `current_date`, `today()`, `CAST(now() AS DATE)`, `date_trunc('month', now())` (also `day`, `week`, `quarter`, `year`) | on the first run of each day |
| a column that is just `now()`, as in `SELECT *, now() AS loaded_at FROM orders` | as any other: it says when the table was built, which stays true |

- A table that is built again also builds the models that read it, and is [published](outputs.md) again. If a day is exact
  enough, ask for `current_date` and not for `now()`.
- `now() AS loaded_at` counts as such a column only in the outermost `SELECT` of a table. In a `WITH`, a subquery or a view,
  the rest of the SQL can compare it, so the model is built on every run. Move it to the outermost `SELECT`.
- The day changes at midnight UTC, as `current_date` does.
- An incremental model looks for new rows on such a run. If it adds none, what reads it is skipped.
- `random()` and `uuid()` don't count. Nor does a time in `delete_when`, which is only compared with new rows.
- `run --watch` waits for files, not for the time.

## Parallel runs
A model starts as soon as the models it reads are done, and up to `--jobs` run at the same
time (`-j`, default one per CPU). A test and a publish count as one each. Their lines can
print in any order. Use `-j 1` to run one model at a time. To cap their memory, see [Memory limits](#memory-limits).

## Wait for another run
Only one command at a time writes to an `output_dir`. Another one fails at once, and nothing is changed. With `--wait` a run waits
for the other one first:

```bash
pqflow run --select tag:daily --wait "10 minutes"
```

It says so in one line, looks again every second, or every five for a remote `output_dir`, and starts as soon as it
can. What is out of date is decided then, so it doesn't build again what the other run has built. The length is a number of
`seconds`, `minutes` or `hours`.

- **Exit code 75** means that another command still had the `output_dir`, with and without `--wait`, for `run`, `compact`, `rollback`,
  `rename` and `clean --yes`. A scheduler can take it for "try again later". Any other failure ends with 1, and
  wrong arguments with 2.
- It is no queue: of two runs that wait, either can be first.
- The project is read before the wait. A model that is changed meanwhile is built by the next run.
- With [`remote_lock`](outputs.md#locking-a-remote-output_dir), a run that was killed still holds the lock for up to three
  minutes. Wait for longer than that, and the next run takes it over.

## When something fails
If a model fails, the models already running finish, nothing new starts, and you get the first error. A source that can't
be opened stops the run before the first model. Every model that wasn't built keeps its output.

With `--keep-going` a failure holds back only the models that read it, through others too:

```console
$ pqflow run --keep-going
✓ stg_orders     1000 rows    24.0 KB     12ms  -> target/pqflow/stg_orders.parquet
- finance        not built: reads 'stg_invoices', which failed
✓ sales            31 rows     2.1 KB      8ms  -> target/pqflow/sales.parquet
Error: 1 model failed; not built because of that: finance
stg_invoices: registering source 'invoices': could not connect to the server
```

- **The run still ends with an error**, with one line for each model that failed, so a scheduler notices. The
  [results file](#results-file) has `failed` for those, and `not_run` with the reason for the ones that read them.
- The other models are tested and published as usual. The next run builds what is missing and skips the rest.
- With `--test`, a test that also reads a model that wasn't built isn't run, and
  [holds nothing back](testing.md#tests-that-compare-models-of-different-days).
- **The outputs can be of different days**: `sales` is of today, and `finance` of the last run that built it. Without the
  flag that happens too, but only for models that were done before the failure. If a report compares two models that
  don't read each other, add a [test](testing.md#data-tests) for their dates.
- What isn't about one model still stops the run: a wrong setting, a lock, or a run state that can't be saved.
- `--watch` doesn't take it.

## Memory limits
`memory_limit = "2GB"` at the top of `pqflow.toml` caps the memory `pqflow run` gives
DataFusion's operators. A model can set its own with `memory_limit` in `[models.<name>]`
or a `-- pqflow: memory_limit="512MB"` header (not both; not on a view). A limit is a whole
number above zero and `MB` or `GB` (1024-based), such as `"512MB"` or `"2 GB"`.

- Sorts and aggregates that outgrow the limit spill to the OS temp directory and
  finish. Operators that can't spill fail when they reach the limit.
- A join holds one of its sides in memory, which is fast. When that side is larger than the limit, pqflow says so and
  builds the model once more with a join that sorts both sides and can spill. It is slower, so when it
  happens in each run, a higher limit saves time. Below about `256MB` a large join can still fail: the sorts need some memory
  themselves. 12 million rows with a key of 32 characters on both sides failed with `256MB` and worked with `384MB`. `NOT IN`
  and a join without an `=` have no such second way.
- Each operator uses one partition per 256 MB of the limit, up to the number of CPUs: one
  below `512MB`, which is slower, and all eight on an 8-core machine from `2GB`. Models that
  can run at once divide the run-wide limit first, so three of them under `"2GB"` get
  two partitions each. What counts is how many models that don't read each other can still
  overlap, up to `--jobs`, and with `--test` one test more. Fewer `--jobs` or a limit of its own gives a heavy model more.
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
- Tests that `run --test` runs share the run-wide limit with the models that are built then.
- Only `run` (and `run --watch`) applies the limit; `query`, `test`, `metric`, `catalog`,
  `compile` and `compact` don't.

## Large models on a cluster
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
56 scheduler and workers, which you run ([Kubernetes example](../deploy/kubernetes/ballista.yaml)).

**Which models run there.** Those whose input files add up to `min_input` or more, counted
through views. Everything the model reads must be on `s3://`: a local file, `gs://`, `az://`,
`https://`, a database, a Google Sheet, a web API, an Excel workbook or a source with an `encoding` keeps it on this machine.
So does [JSON in a column of text](models.md#json-in-a-column-of-text), whose functions only pqflow has.
`cluster = "always"` skips the size check and fails when workers can't read an input;
`"never"` keeps the model here. A view has no setting: it is computed where the model reading
it runs. `run` ends a cluster model's line with `(cluster)`, and `run --explain` says which
rule decided. `query`, `test`, `metric` and `compile` always work on this machine.

**Workers only compute.** pqflow receives the model's rows, then sorts, writes and swaps the
output itself, so a worker that dies can't leave files or duplicates behind. The scheduler
plans lost work again; if the query still fails, pqflow runs the model once more, then fails
the run and keeps the previous output. A scheduler that can't be reached fails the run and
names the address: pqflow never falls back to this machine. A table whose SELECT ends
with `ORDER BY` is written in that order, [as without a cluster](outputs.md#sorted-outputs-sort_by).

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
`df://localhost:50050` and two workers. They run until
`docker compose --profile cluster down --volumes` removes them. Without Docker, `cargo install --locked
ballista-scheduler@56.0.0 ballista-executor@56.0.0` installs both programs.

## Watch mode
`pqflow run --watch` builds everything once, then checks once a second for changes:

| You change | pqflow reruns |
|------------|---------------|
| a model, or add a new one | that model and everything downstream |
| only the folder of a model | nothing |
| a local file that a source reads | the models that read the source, and everything downstream |
| `pqflow.toml`, or delete a model | everything |

Watch mode never skips a model, but it records what it builds in `.pqflow-state.toml`,
so a later `pqflow run` can skip them.

Each rebuild takes the [run lock](outputs.md#output-safety) and releases it afterwards, so an idle
watch holds none. If another command holds it, the rebuild fails with the lock error and
the same changes run again at the next poll.

A failing run prints its error and keeps watching, so you can fix the SQL and save
again. Remote sources, databases, Google Sheets, web APIs and `data_tests/` aren't watched; with `--test`, the test files are
read again on each rebuild. `--watch` works with `--jobs`, `--vars`, `--test` and `--events`, but with no other flag
of `run`, such as `--select`, `--full`, `--keep-going`, `--defer` or `--results`.

## Run stats and query plans
Each model line shows the rows this run wrote (`+146 of 1,146 rows` for an incremental
append), its size on disk across every file, and the time spent planning and writing.
`--explain` prints DataFusion's physical plan for each selected model before it runs.

`--analyze` prints, after each built model's run line, the plan that wrote it, with
DataFusion's metrics per operator (output rows, elapsed compute, spill, `bytes_scanned`,
`row_groups_pruned_statistics`, page pruning). Each block starts with
`── analyze: <model> · <label> ──`. The label is `write` for a single write,
`pass k of N` for a `target_rows_per_file` write, `partition <column>=<day>` or
`<n> partitions <column>=<day> to <column>=<day>` for each write of a `lookback` or `refresh`
run, which replaces one or several partitions, and `select` for the SELECT those models
run first (and `target_rows_per_file` runs to number its rows); a partition that was kept
prints nothing. The SELECT runs once, and the plan shown is the one that wrote the output, so
a run with `--analyze` writes the same files as one without. Views and models skipped as up
to date print no block, and a failed model prints none. It can't be combined with `--watch`.

## Results file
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
| `error_kind` | string or null | What kind of failure it is, for a program: `invalid_project`, `sql`, `source_unavailable`, `storage`, `lock_held`, `tests_failed`, `missing_feature`, `publish` or `other`. [Errors](library.md#errors) says what each means and whether trying again can help |
| `sample` | string | Only for `run --sample`: [how much of the data](#try-a-project-with-a-few-days-of-data) was read, such as `3 days` |
| `models` | array | `run` only: one entry per selected model, in run order |
| `tests` | array | `test`: unit tests, then freshness checks, column checks and SQL tests. `run --test`: column checks and SQL tests, in the order they ran |

A `models` entry has `name`, `status`, `rows`, `bytes`, `elapsed_ms`, `error`, `error_kind`, `warning`, `quarantined`, `rows_left_out` and `why`. `status` is
`built`, `skipped` (up to date), `failed`, `tests_failed` or `not_run` (never started, because an earlier
model failed or the run stopped first). `rows` (the rows the output holds after the run, so an incremental append counts old rows
too) and `bytes` are set for a built table only (a view is `built` with both null),
`elapsed_ms` for a built model and for a failed one that was being built, `error` and its `error_kind` for a
failed one, `warning` for a model whose [old rows were written by other
SQL](models.md#incremental-models) or that lost its old rows to
[a new value of a variable](models.md#a-day-per-run-on_vars_change), or that left rows out. `why` is a list of the [reasons](#see-what-a-run-would-do) for which the run built the model or was going to, empty for a view and for a
skipped one. `rows_left_out` is their number: rows that
an incremental run found, but [can't tell are new](models.md#rows-that-a-run-leaves-out), 0 for any other table that was built. `quarantined` is the number of rows that the model has in [quarantine](testing.md#bad-rows-in-quarantine), also when
it was skipped, and null for a model without such a check. A model that built but couldn't be [published](outputs.md#publishing-to-postgres) is `failed`
with all of them set, or without `rows` and `bytes` if it was up to date. `run --test` makes a model
that was built or skipped `tests_failed`, with the tests in `error`; the models it keeps from being built
are `not_run` with the reason in `error`, and one it keeps from being published has it in `warning`. Two models that run at once can both fail with `-j 2`.
A selection that matches nothing writes `models: []`, or `tests: []` for `pqflow test`.

A `tests` entry has `kind` (`unit`, `freshness`, `column` or `sql`), `name`, `status` (`passed`,
`failed` or, in `run --test` only, `not_run` when a model it reads isn't built or a source can't be opened), `failing_rows` and `error`. The name is the unit test's name, the source's name,
`<table>.<column> <check>` for a column check, `<table> columns` for the [expected columns](testing.md#expected-columns), or the file name without `.sql` for a SQL test.
`failing_rows` is set for SQL tests and column checks that ran, but not for the expected columns; `error` holds a failed unit
test's detail, the columns that are wrong, a failed freshness check's detail (`missing at <path>`), why a SQL test
couldn't run, or why a failure is [only a warning](testing.md#tests-that-compare-models-of-different-days). When a source that a column check reads is missing, the column checks
can't run, so the file ends after the freshness entries and `error` says why. A warn-severity
check that finds rows is recorded as `failed`; it doesn't make the command fail.

## A history of runs
A results file is replaced by the next one. With `keep_runs` in `pqflow.toml`, pqflow keeps what the last runs did, as tables:

```toml
keep_runs = 100
```

```
$ pqflow query "SELECT started_at, status, rows, elapsed_ms FROM pqflow.run_models WHERE name = 'orders' ORDER BY started_at"
```

| Table | A row for each | Columns |
|---|---|---|
| `pqflow.runs` | `pqflow run` and `pqflow test` | `run_id`, `command`, `started_at`, `elapsed_ms`, `success`, `error_kind`, `sample` |
| `pqflow.run_models` | model of a run | `run_id`, `started_at`, `name`, `status`, `rows`, `bytes`, `elapsed_ms`, `error_kind`, `quarantined`, `rows_left_out` |
| `pqflow.run_tests` | test of `run --test` or `test` | `run_id`, `started_at`, `kind`, `name`, `status`, `failing_rows` |

The columns mean what they do in the [results file](#results-file). `run_id` is the one that a run prints, and that
[`query --as-of`](outputs.md#snapshots-and-rollback) takes.

- **It doesn't have the text of an error**, only its kind, because a text can quote a value of a row. The text is in the log of
  the run and in its results file.
- A query and a [SQL test](testing.md#compare-with-earlier-runs) can read the tables. A model can't: it would change with every run.
- Each run writes a small file to `<output_dir>/.runs/` when it is over, also to a remote `output_dir`, and deletes the oldest ones.
  If that fails, the run has a warning and ends as it would have.
- What isn't there: a project that doesn't load, `--dry-run`, `--watch`, and a run that was killed. So let the scheduler send the
  [alerts](production.md#7-run-it-on-a-schedule).

## Follow a run from a program
`pqflow run`, `test` and `compact` take `--events <file>`: a line of JSON for each thing that happens,
written as it happens. A program can show which model is being built, and the lines stay when the
process is killed.

```json
{"v":1,"time":"2026-01-05T06:00:01.250Z","event":"run_started","run_id":"20260105T060001250113","models":["stg_orders"]}
{"v":1,"time":"2026-01-05T06:00:01.251Z","event":"building","model":"stg_orders","reads":["orders"]}
{"v":1,"time":"2026-01-05T06:00:02.100Z","event":"built","model":"stg_orders","view":false,"location":"target/pqflow/stg_orders.parquet","rows":94948,"rows_written":94948,"bytes":847155,"on_cluster":false,"elapsed_ms":849}
{"v":1,"time":"2026-01-05T06:00:02.120Z","event":"run_finished","built":1,"skipped":0,"elapsed_ms":870,"tests":null}
{"v":1,"time":"2026-01-05T06:00:02.121Z","event":"finished","success":true,"error":null,"error_kind":null}
```

- The command replaces the file when it starts. The path must be local and its directory must exist.
- With `--events -` the lines go to standard output, and what `pqflow` prints for people goes to standard error.
- The last line is `finished`, also of a project that doesn't load. A file without it is from a command that
  was killed or is still running. With `--watch` there is none, but a `run_started` for each run.
- A line that can't be written is one warning, and doesn't stop the run.

Every line has `v`, `time` (UTC) and `event`. These come from every run:

| `event` | Its other fields |
|---|---|
| `run_started` | `run_id`, and `models`, the selected ones in run order |
| `decided` | `model`, `action` (`build`, `maybe`, `skip` or `view`) and `why`, a list of [reasons](#see-what-a-run-would-do). Sent for each selected model before the first one starts, and by `--dry-run` |
| `building` | `model`, and `reads`, the sources and models that its SQL names. It is followed by `built` or `model_failed` |
| `built` | `model`, `view`, `location`, `rows` (in the output), `rows_written` (by this run), `bytes`, `on_cluster`, `elapsed_ms`; the numbers of rows and bytes are null for a view |
| `skipped` | `model`, which is up to date |
| `model_failed` | `model`, `error` and `error_kind`. A model that was `built` before it couldn't be [published](outputs.md#publishing-to-postgres) |
| `published` | `model`, `table`, `rows`, `replaced` (the whole table, not only changed rows), `elapsed_ms` |
| `run_finished` | `built` and `skipped`, the numbers of models, `elapsed_ms`, and `tests`: `passed`, `warned`, `failed`, `not_run`, or null. A run that stops early has no such line |
| `finished` | `success`, `error` and `error_kind`, as in the [results file](#results-file) |

These come from some:

| `event` | Its other fields |
|---|---|
| `deferred` | `models`, `from`: the models that the run reads [from another `output_dir`](#try-a-change-without-building-everything), before `run_started` |
| `sampled` | `source`, `column`, `after`, `why`: the run reads only the rows of a source whose `column` is later than `after`, or all of them and `why` ([`--sample`](#try-a-project-with-a-few-days-of-data)) |
| `left_out` | `model`, `rows`: how many rows an incremental run [left out](models.md#rows-that-a-run-leaves-out). The `warning` before it says why |
| `warning`, `waiting` | `text`; `waiting` names a step that takes long |
| `retrying` | `model`, `why`: its build is tried once more. A lost [database](sources.md#databases) can send it three times for a model, a lost cluster query once |
| `tested` | `kind`, `name`, `status`, `failing_rows`, `error`, as in the results file |
| `not_built`, `not_published` | `model`, and `why`: a [failed test](testing.md#test-during-the-run) or, with `--keep-going`, a model that failed holds it back |
| `tests_finished` | `passed`, `warned`, `failed`, `not_run`: the end of `pqflow test`. All are 0 in a project without tests |
| `no_tests` | `why` |
| `quarantined` | `model`, `rows`, and `checks`, an object with the number of rows for each: what the model has in [quarantine](testing.md#bad-rows-in-quarantine), also when that is nothing. A model without such a check sends none |
| `snapshot_kept` | `model`, `path` below the output directory |
| `erased` | `model`, `keys` that [`erase_when`](models.md#erasing-a-person-erase_when) erased from its output and its [quarantine](testing.md#bad-rows-in-quarantine), or null if one of them has other columns, and `snapshots`, the number deleted |
| `traced` | `model`, and `columns`: of each its `name`, its `type` and what it `reads`, a list of `table` and `column`, or null if that can't be told. Only with [`--openlineage`](#tell-a-data-catalogue) |
| `planned`, `placed`, `analyzed` | `model`, and what `--explain` and `--analyze` print: `plan`; `on_cluster` and `why`; `label` and `plan` |
| `compacted`, `not_compacted` | `model`, with `files_before`, `files_after` and `rows`, or `why` |
| `run_failed`, `watching` | `--watch` only: `error`, after which it goes on; it waits for the next change |

A new version can add an event, or a field to one, so skip what you don't know. Anything else gets another `v`.
No line has rows of your data or a password.

## Tell a data catalogue
`pqflow run --openlineage <address>` tells a data catalogue what each model reads and writes, in the form of
[OpenLineage](https://openlineage.io), which Marquez, DataHub, OpenMetadata and others take:

```sh
pqflow run --openlineage http://localhost:5000/api/v1/lineage
pqflow run --openlineage lineage.jsonl
```

With the path of a local file, the events go there, a line for each, and the file is replaced. Nothing is sent or
written without the flag.

- Each model that is built, and each view, is a job with a `START` and then a `COMPLETE`, a `FAIL` with the error, or an
  `ABORT` when the run stopped before the model was done. A model that is up to date sends nothing.
- The events have the sources and the models that it reads, and its output with the types of its columns, the
  columns that each is made of, and the number of rows written. A column that [can't be
  followed](metrics-and-catalog.md#catalog) is left out of the lineage.
- **A catalogue never stops a run.** One that can't be reached, or answers with an error, is one warning, and the run sends
  it nothing more. An event may take 10 seconds, and the events that are left at the end of the run 30 in all. An
  address that can't be one, or a file that can't be made, is an error before anything is built.
- The job's namespace is `pqflow`. Set `OPENLINEAGE_NAMESPACE` to give each project its own.
- `OPENLINEAGE_API_KEY` is sent as a bearer token if it is set, only to an `https://` address or to
  `localhost`. Redirects aren't followed.

Other tools find the same data by its name, so a file is called what OpenLineage calls it: `s3://bucket` and the key,
or `file` and the absolute path. A source with a `type`, such as a database, and a view are called by the job's
namespace and their name in the project. A table that a model is
[published](outputs.md#publishing-to-postgres) to isn't in the events.
