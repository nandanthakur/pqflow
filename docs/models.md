# Models

How a model is built: whole, partitioned, incrementally or as a view.

Every `.sql` file in `models/` is a model, also in subfolders at any depth ([Folders](#folders)).

- [Names](#names)
- [Folders](#folders)
- [Tags](#tags)
- [Partitioned output](#partitioned-output)
- [Incremental models](#incremental-models)
  - [Only the new files of a folder](#only-the-new-files-of-a-folder)
  - [Adding columns: `on_schema_change`](#adding-columns-on_schema_change)
  - [A day per run: `on_vars_change`](#a-day-per-run-on_vars_change)
  - [Keeping rows that the source forgets: `full_refresh`](#keeping-rows-that-the-source-forgets-full_refresh)
  - [Merging changed rows: `unique_key`](#merging-changed-rows-unique_key)
  - [Removing deleted rows](#removing-deleted-rows)
  - [A limit for what a run deletes: `max_deleted`](#a-limit-for-what-a-run-deletes-max_deleted)
  - [Keeping the history of a row: `keep_history`](#keeping-the-history-of-a-row-keep_history)
  - [Rows that arrive late: `late`](#rows-that-arrive-late-late)
  - [Erasing a person: `erase_when`](#erasing-a-person-erase_when)
- [Late-arriving data: `lookback`](#late-arriving-data-lookback)
- [Tiered refresh: `refresh`](#tiered-refresh-refresh)
- [Views](#views)
- [Variables](#variables)
- [Functions of the project](#functions-of-the-project)
- [Pseudonyms](#pseudonyms)
- [Exact amounts](#exact-amounts)
  - [For the whole project: `exact_decimals`](#for-the-whole-project-exact_decimals)
- [JSON in a column of text](#json-in-a-column-of-text)
- [The same name in two spellings](#the-same-name-in-two-spellings)
- [Rows to columns: `PIVOT`](#rows-to-columns-pivot)
- [Names in a UNION](#names-in-a-union)

## Names
A model has the name of its file, and SQL reads it by that name: `FROM Top` reads `models/Top.sql`. Without quotes,
capital letters don't matter in SQL, so `FROM top` reads it too, but `FROM "Top"` finds nothing. The same holds for
sources. In `pqflow.toml` and on the command line, write a name as it is.

Don't use two names that differ only in capital letters. If one of them is all small letters, SQL reads that one;
otherwise reading either is an error that names both.

## Folders
Subfolders are only for you: `models/staging/stg_orders.sql` is the model `stg_orders`, in SQL, in `pqflow.toml`, on the
command line and as an output. So a file can move to another folder, and nothing is built again.

- **Two files can't have the same name**, also in different folders. The error names both.
- **A folder that starts with a dot** is an error when it holds a `.sql` file, because editors keep copies in such folders.
- **A link to a folder isn't followed.** pqflow warns when the folder has a `.sql` file.

All of this holds for [`data_tests/`](testing.md#tests-written-in-sql) too.

`--select path:staging` runs only the models of a folder ([selectors](running.md#run-part-of-the-graph)).

## Tags
A tag puts a model into a group that a run can pick, whatever folder it is in. Set `tags` in the header:

```sql
-- pqflow: tags=hourly,finance
SELECT ...
```

or in `pqflow.toml` (not both):

```toml
[models.daily_revenue]
tags = ["hourly", "finance"]
```

`pqflow run --select tag:hourly` then runs the models with that tag ([selectors](running.md#run-part-of-the-graph)).

- A tag has letters, digits, `_`, `-` and `.`, and capital letters matter.
- Every model can have tags, also a view. SQL tests have none: they run when they read a selected model.
- Adding, changing or removing a tag builds nothing again, although another change to the text of a model does. Only
  [watch mode](running.md#watch-mode) builds a model again when its file changes, whatever the change is.
- Columns have [tags of their own](metrics-and-catalog.md#what-a-table-and-its-columns-mean), such as `personal`, for the catalog.

## Partitioned output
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

A partition column's name is part of a path, so it can't contain letters outside ASCII,
control characters or any of ``" # % * / < = > ? [ \ ] ^ ` { | } ~``. Such a model is refused
when the project loads: rename the column in its SQL. The values may contain any of them.

Older versions of pqflow read every partition column back as text. After upgrading:

- A partitioned table is rebuilt once. An incremental model's output reads as text until a
  run writes a new file to it, or `--full-refresh` rebuilds it.
- `day = '2026-01-01'` and `CAST(day AS DATE)` still work. SQL that needs text, such as
  `LIKE`, needs `CAST(day AS VARCHAR)`.
- An incremental model that stored such a column as text fails with `changed type`: run it
  with `--full-refresh`, or cast the column to `VARCHAR` in its SQL.

Two values that differ only by case, such as `a` and `A`, need two directories. Remote storage
and case-sensitive disks have both. On a disk that ignores case, the default on macOS and
Windows, the run fails, names the two values and keeps the old output; this includes an append
of `A` to an output that has `a`. Give them one case in the model's SQL, as with `lower(v)`
(and rebuild an incremental model with `--full-refresh`). Older versions lost rows there or
read both values as one: `pqflow run --full` rebuilds such an output or fails with this error.

## Incremental models
An incremental model appends new rows instead of rebuilding everything:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
SELECT id, ts, country FROM events
```

(or `materialized = "incremental"` and `updated_at = "ts"` under `[models.<name>]`).

The first run builds the whole model into `<output_dir>/<name>/`. Each later run finds
the newest `ts` already written and appends only rows with a strictly greater `ts`, as a
new file in that directory. It works together with `partition_by`. A database sends only those rows where it can
filter them itself, and so does a [web API](sources.md#only-the-new-rows-of-a-web-api) with `incremental`.

By default this is append-only, like dbt's basic incremental mode:
- a changed row with a newer `updated_at` is appended again, not updated in place;
- rows whose `updated_at` equals the current maximum, or is NULL, [aren't picked up](#rows-that-a-run-leaves-out);
- existing files are only rewritten by [`pqflow compact`](outputs.md#compaction) (same rows, fewer
  files), so after changing a model's SQL or columns run
  `pqflow run --full-refresh`. An append checks that the new rows have the same column
  names and types as the existing output (order and nullability don't matter) and
  fails before writing anything, naming the column, if they don't. To let a model grow
  new columns instead, see `on_schema_change` below.

**`--full-refresh` drops the rows that the source no longer has.** The output then has only what the SELECT returns today. If
the source keeps only the newest rows, as a log that is rotated does, the older ones are gone. Set
[`keep_snapshots`](outputs.md#snapshots-and-rollback) first, so that you can go back, or keep them for good with
[`full_refresh = false`](#keeping-rows-that-the-source-forgets-full_refresh).

When the SQL has changed since the model's last run and older rows stay, the run says so once and
goes on:

```
warning: the SQL of model 'fct' has changed, but its existing rows were written by the old SQL; run `pqflow run --select fct --full-refresh` to rebuild them from what the source still has
```

It is also in the [results file](running.md#results-file). `lookback` models warn when they have
partitions older than the window, and `refresh` models when they have frozen partitions; for those
the command to run has `--include-frozen`. Changed comments, spacing and settings don't
warn, and neither does a change to a view or table the model reads.

A model can't be both a view and incremental.

### Rows that a run leaves out
A run can't always tell whether a row is new. It then leaves the row out, and says so:

```
warning: model 'fct' left out 2 rows without a value in ts, as it only reads newer rows; give each row one in the model's SQL, such as coalesce(ts, <another column>)
warning: model 'fct' left out 1 row with the same ts as its newest row, as it only reads newer rows; with a unique_key it would read that ts again
```

The warning comes with each run until the rows are in the output, have a new `updated_at`, or newer rows were added. The number is also
in the [results file](running.md#results-file), as `rows_left_out`, and in the
[event](running.md#follow-a-run-from-a-program) `left_out`. `--full-refresh` reads all of them.

**A row whose `updated_at` is NULL**, also with [`unique_key`](#merging-changed-rows-unique_key):

- Give it a value in the SQL, as in `coalesce(changed_at, created_at) AS ts`. A run then reads it if that is newer than its newest
  row.
- A `not_null` check with [`severity = "quarantine"`](testing.md#bad-rows-in-quarantine) keeps such rows only when the whole
  SELECT is built. Later runs don't read them, so they can't put them into quarantine.
- They aren't counted in a source that can't search for them, as that would read all of it: a
  [web API](sources.md#only-the-new-rows-of-a-web-api) with `incremental`, and some databases.
- `keep_history`, `lookback` and `refresh` need a value: a build of the whole SELECT, and any run with `lookback` or `refresh`, fails.

**A row with the time of the newest one**, in a model that only appends. This happens when the source writes whole seconds or
days, and a run comes between two rows. The next run adds those that aren't there yet: if the SELECT has more rows of that time than the
output and the quarantine, it compares them by all their columns. Two equal rows in the source are two in the output. It leaves
them out, with the warning above, when it can't tell which ones are new:

- a column has another value in each run, such as `now() AS loaded_at`, `random()` or a variable: every row looks new;
- a row was changed and kept its time. If the number of rows is the same, as when one took the place of another, the run doesn't notice.

A [`unique_key`](#merging-changed-rows-unique_key) solves both: a run then reads the newest time again, and replaces the rows it has. With [a file's name](#only-the-new-files-of-a-folder) as `updated_at` it doesn't look at all, as it would read the newest file again.

### Only the new files of a folder
CSV and JSON files don't say which rows are in them, so a filter on `ts` reads every file of a folder to find the new rows.
A filter on the file's name doesn't. Give the source a [column with the name](sources.md#the-file-of-each-row), and take it
as `updated_at`:

```toml
[sources]
clicks = { path = "s3://bucket/clicks", format = "json", file_name = "file" }
```

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=file
SELECT user_id, page, file FROM clicks
```

A run then reads only the files whose name comes after the newest one in the output. This suits a folder whose files never
change and whose names sort by time, such as `2026-07-01.json` or `dt=2026-07-01/part-0.json`:

- **Names are compared as text**, so `10.json` comes before `9.json` and would be missed. Write `09.json`.
- **A file that is replaced, or that arrives with an earlier name, is missed**, until a `--full-refresh`.

If files can arrive late or be replaced, take the day from the name and use [`lookback`](#late-arriving-data-lookback). Each run then
reads the folders of the last days, and rewrites the days that changed:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=day
-- pqflow: partition_by=day
-- pqflow: lookback="3 days"
SELECT user_id, page, CAST(substr(file, 4, 10) AS DATE) AS day FROM clicks  -- dt=2026-07-01/part-0.json
```

### Adding columns: `on_schema_change`
With the default `on_schema_change = "fail"`, an append whose SELECT adds a column fails.
Set `on_schema_change = "append_new_columns"` (header, or `[models.<name>]`; not both) and
the append writes the added columns instead:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
-- pqflow: on_schema_change=append_new_columns
SELECT id, ts, country, channel FROM events
```

With `on_schema_change = "widen"` a column can also get a wider type, as when the first file of a CSV source has only
whole amounts and a later one has `5.5`. The new rows and the output get the type that holds the values of both, and no value changes:

| Types | Become |
|---|---|
| two integers | the longer one; `BIGINT` with `BIGINT UNSIGNED` becomes `DECIMAL(20, 0)` |
| an integer and a `DECIMAL`, or two `DECIMAL`s | the `DECIMAL` with enough digits before and after the point, at most 38 |
| `REAL` and `DOUBLE` | `DOUBLE` |
| an integer and a `REAL` or `DOUBLE` | `DOUBLE`, while every whole number is at most 2^53 (9007199254740992) |

It works the other way too: whole amounts that come after the column has become `DOUBLE` are written as `DOUBLE`. The run in which
a type grows writes the whole output again, once, and keeps no snapshot of it, as the rows are the same. Every other change of a type
fails as before, such as `DECIMAL` to `DOUBLE` or a number to text, and so does that of a `partition_by` column. A
[published table](outputs.md#publishing-to-postgres) keeps its type: if the publish fails for it, drop the table, and the next run
creates it again.

Limits of both:
- Only added columns are allowed, and wider types with `widen`. A column missing from the new rows, or one that changed
  type, still fails with the `--full-refresh` hint, and the output is left untouched.
- Rows in older files read the added column as NULL, even if the SELECT declares it
  `NOT NULL`. Queries, later models, `pqflow catalog`, `lookback` runs and
  `pqflow compact` all see the merged columns.
- With `partition_by`, newly written partitions carry the column and older ones read NULL.
  With `lookback`, the rewritten window carries it and partitions outside the window
  read NULL until they are rewritten.
- On a model that is not incremental the setting has no effect, and `--full-refresh`
  rebuilds with the new columns under either value.

### A day per run: `on_vars_change`
A source often has only today's state, such as the stock of a warehouse, and each run should add a day. The scheduler
passes the date as a [variable](#variables):

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=day
-- pqflow: on_vars_change=append
SELECT CAST($today AS DATE) AS day, sku, pieces FROM stock
```

```bash
pqflow run --vars today=2026-01-02
```

A new value rebuilds an incremental model whole by default (`on_vars_change = "rebuild"`), which is right for a
`$start_date` but would drop all days before this one. With `append` the model keeps its rows and adds those that are newer.

- It also keeps them when a table that it reads was rebuilt for a new value, such as one that reads `stock` for `$today`. An
  incremental model that reads this one doesn't start again either.
- Only rows with an `updated_at` after the newest one are added, so the same day twice adds nothing, and neither does a day
  that was missed. Add [`unique_key`](#merging-changed-rows-unique_key)`=day, sku` to replace a day that is run again, and
  [`late`](#rows-that-arrive-late-late)`="30 days"` to also add a missed one under its own date.
- Rows that an older value wrote stay as they are. `pqflow run --full-refresh` rebuilds the model from what the source has now.
- It needs `materialized = "incremental"`, and can't be combined with `refresh`, whose tiers say which partitions get a new
  value.

Without it, a run in which a new value drops rows says so, also in the [results file](running.md#results-file):

```
warning: variable 'today' of model 'stock_days' has changed, so its output was rebuilt from what the source still has; to keep the rows and add the new ones, set on_vars_change = "append"
```

### Keeping rows that the source forgets: `full_refresh`
If the source deletes old rows, an incremental model can be the only place that still has them, and one `--full-refresh` for
the whole project would drop them. `full_refresh = false` keeps the model out of it:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=changed
-- pqflow: full_refresh=false
SELECT id, changed FROM orders
```

With `--full-refresh` such a model gets an ordinary run, the others are rebuilt, and a warning says so:

```
warning: --full-refresh leaves model 'orders_kept' as it is, because of full_refresh = false: it gets an ordinary run
```

- With `--select`, when every model that it picks has the setting, `--full-refresh` is an error and nothing runs.
- A new value of a [variable](#variables) doesn't rebuild the model either, and neither does a table that it reads and that was
  rebuilt for one. It adds to its rows, as with [`on_vars_change = "append"`](#a-day-per-run-on_vars_change), and warns if that
  isn't set.
- **To rebuild it all the same**, take the setting out, run `pqflow run --select <model> --full-refresh`, and put it back. The
  rows that the source no longer has are gone then, so set [`keep_snapshots`](outputs.md#snapshots-and-rollback) first.
- It doesn't stop what an ordinary run does: `delete_missing`, `delete_when`, `erase_when` and the window of `lookback` or
  `refresh` still remove rows, and `--include-frozen` still rebuilds frozen partitions. An output that was deleted is built from
  what the source has, so back it up.
- It needs `materialized = "incremental"`. Setting it or taking it out rebuilds nothing.

### Merging changed rows: `unique_key`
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
  wins. A NULL in a key column of a row the run reads fails it too, unless `not_null` puts it into
  [quarantine](testing.md#bad-rows-in-quarantine). Both checks also apply to the first run and to
  `--full-refresh`, which build the whole output from the SELECT. A failed model keeps its previous
  output.
- A changed `[vars]` value rebuilds the whole output, as for other incremental models, unless
  [`on_vars_change`](#a-day-per-run-on_vars_change) or [`full_refresh`](#keeping-rows-that-the-source-forgets-full_refresh) says
  otherwise.
- With `partition_by`, the whole output is rewritten, so a key that moves to another
  partition ends up once, in the new one. `sort_by`, the Parquet write options and
  `target_rows_per_file` apply as for a table. `on_schema_change` works as for appends.
- `unique_key` is part of the run state and shows in `pqflow catalog` as
  `settings.unique_key`. It can't be combined with `lookback` or `refresh`, and needs
  `materialized = "incremental"`.

Limits:
- Rows deleted from the source stay in the output until `pqflow run --full-refresh`, unless the model
  says [how to find them](#removing-deleted-rows).
- Each merge rewrites the whole output, so it costs more as the output grows.
- A run that reads no new rows still rewrites the whole output, so with `keep_snapshots`
  it takes a snapshot and can rotate an old one out.
- Adding `unique_key` to a model that already appended doesn't rebuild it: duplicate keys
  already in the output stay for keys that are not read again, until
  `pqflow run --full-refresh`.
- A correction whose `updated_at` is older than the watermark is missed: only rows at or
  after the newest `updated_at` already in the output are read, whichever key has it. Set
  [`late`](#rows-that-arrive-late-late), or run with `--full-refresh`.

### Without a column that says when a row changed
Some sources have a key and no such column. Leave out `updated_at`, and a run finds the changes by comparing:

```sql
-- pqflow: materialized=incremental
-- pqflow: unique_key=customer_id
SELECT customer_id, city FROM customers
```

| customer_id | city | changed_at |
|---|---|---|
| 1 | Hamburg | 2026-03-01 06:00 |
| 2 | Kiel | 2026-01-01 06:00 |

pqflow adds `changed_at`: the time of the run that first saw the row as it is, in UTC. A row that is the same in every column
keeps its time. So another incremental model can read this one with `updated_at=changed_at`, a
[publish](outputs.md#publishing-to-postgres) sends only what changed, and `keep_history`, `delete_when` and `delete_missing` work as with
an `updated_at`.

- **Each run reads the whole SELECT**, and holds the compared columns of the output in memory. With an `updated_at` a run reads less, so use one if it
  can be trusted.
- **The time is when pqflow saw the change**, not when it happened.
- **A column that is only about the run isn't compared**, such as `now() AS loaded_at` or `random()`. It keeps the value it had
  until something else in the row changes. A value made of the time and a column, such as `now() > due_at`, is compared.
- Two different rows with the same key fail the model, as nothing says which one is right.
- It can't have `lookback`, `refresh`, `late` or `erase_when`, which need an `updated_at`, nor a column named `changed_at`.
- A model that had an `updated_at` before needs one `--full-refresh`, as its output gets another column.

### Removing deleted rows
A model with `unique_key` can also drop the rows that were deleted in the source. How depends on what the source does
with them.

**It marks them**, for example with a time in `deleted_at`. Say how to tell with `delete_when`, a condition on the
columns of the model:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=updated_at
-- pqflow: unique_key=order_id
-- pqflow: delete_when="deleted_at IS NOT NULL"
SELECT order_id, status, updated_at, deleted_at FROM orders
```

- If the newest version of a key meets the condition, the key leaves the output. It comes back with a newer version that
  doesn't.
- The mark must come with a new `updated_at`, as only new rows are read. Don't leave the marked rows out in the SELECT:
  then nothing tells the run to drop the old copy.
- A condition that is NULL isn't met. It can't have a `$key` of `[vars]`, a subquery or an aggregate.
- After adding or changing it, run the model once with `--full-refresh`: rows that are already in the output aren't
  compared with it.

**It removes them.** Then only a look at all keys shows it, which `delete_missing` asks for:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=updated_at
-- pqflow: unique_key=order_id
-- pqflow: delete_missing=true
SELECT order_id, status, updated_at FROM orders
```

- Each run also reads the columns of `unique_key` for **all** rows of the SELECT, and drops the rows of the output whose key
  isn't there. From a database that is one more query, for those columns only. A source that can't be asked for less, such
  as a web API or a sheet, is read whole.
- The SELECT must have every row that should stay. One with `WHERE updated_at > now() - INTERVAL '7 days'` would drop
  everything older.
- A SELECT without any rows fails the model and keeps its output, as an empty source is more often a fault than the truth.
  `--full-refresh` empties it.
- A SELECT with **some** of its rows deletes all the others: a file that broke off after 3 of 1,000 rows leaves 3.
  [`max_deleted`](#a-limit-for-what-a-run-deletes-max_deleted) stops that.
- All keys are held in memory while they are compared.
- A row that is deleted during a run may stay until the next one.

Both can be set, and both need `unique_key`. `lookback` and `refresh` need neither: they drop what the SELECT doesn't
have any more in the partitions that they check. A model with one of the two settings
[publishes](outputs.md#publishing-to-postgres) which rows went away, so they leave a table in a database too. Any other
destination gets all the rows that are left.

### A limit for what a run deletes: `max_deleted`
A delivery that broke off looks like one in which most rows were deleted. `max_deleted` says how much a run may delete because
the SELECT doesn't have it any more, as a share or a number of rows:

```sql
-- pqflow: delete_missing=true
-- pqflow: max_deleted=20%
```

A run that would delete more fails, keeps the output, its quarantine and its published copy, and says how many rows were missing.

- It is for models with `delete_missing`, `lookback` or `refresh`. **There is no limit unless you set one.**
- The share is of the rows that the run compares: the whole output with `delete_missing`, the versions that are valid with
  `keep_history`, and with `lookback` and `refresh` the partitions that it checks. There it also counts what a day loses that
  still has rows.
- Rows that say they were deleted, with `delete_when` or `erase_when`, don't count.
- If so many are right: `pqflow run --select <model> --full-refresh` has no limit with `delete_missing` and `refresh`. With
  `lookback` it would also drop older days that the source no longer has, so raise `max_deleted` for one run instead.
- A changed limit builds nothing again.

### Keeping the history of a row: `keep_history`
A model with `unique_key` replaces a row that changed. With `keep_history` it keeps the old version too, and says from when
until when each was valid, which is known as a slowly changing dimension of type 2, or a snapshot in dbt:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=updated_at
-- pqflow: unique_key=customer_id
-- pqflow: keep_history=true
SELECT customer_id, city, updated_at FROM customers
```

| customer_id | city | updated_at | valid_from | valid_to |
|---|---|---|---|---|
| 1 | Berlin | 2026-01-01 | 2026-01-01 | 2026-03-01 |
| 1 | Hamburg | 2026-03-01 | 2026-03-01 | |

pqflow adds the last two columns: `valid_from` is the `updated_at` of the version, and `valid_to` that of the next one.
The current version has no `valid_to`. Other models read the output as any other:

```sql
-- Each customer as it is now
SELECT * FROM customer_history WHERE valid_to IS NULL
```

```sql
-- Each order with the city that the customer lived in then
SELECT o.order_id, c.city
FROM orders o JOIN customer_history c ON c.customer_id = o.customer_id
  AND o.ordered_at >= c.valid_from AND (o.ordered_at < c.valid_to OR c.valid_to IS NULL)
```

**This leaves out an order from before the customer's first version**, which begins at the `updated_at` that the row had on
the first run. A customer who last changed in March has no version for an order of February. Nobody knows where they lived
then, so choose: a `LEFT JOIN` keeps the order with an empty city, and this counts the first version for the time before it:

```sql
SELECT o.order_id, c.city
FROM orders o
JOIN (
  SELECT *, valid_from = min(valid_from) OVER (PARTITION BY customer_id) AS is_first FROM customer_history
) c ON c.customer_id = o.customer_id
  AND (o.ordered_at >= c.valid_from OR c.is_first) AND (o.ordered_at < c.valid_to OR c.valid_to IS NULL)
```

A history that says "until 9999-12-31" instead can be joined as it is, and `coalesce(valid_to, TIMESTAMP '9999-12-31')` makes
one of this. A time in the SQL that is too late for nanoseconds, which end in 2262, is read with microseconds. Beside a
column with nanoseconds it fails: write `CAST(valid_to AS TIMESTAMP(6))` around that.

- **The output is never rebuilt**, as the source doesn't have the old versions any more. `--full-refresh` and a changed
  `[vars]` value read the whole SELECT, write the versions that it has again, add those that are missing, and keep all
  others. To start a new history, delete the output, or move it away. **It is the only copy**, so have a backup or set
  [`keep_snapshots`](outputs.md#snapshots-and-rollback).
- **A model with another name starts a new history.** The run warns about it and names the output that has the old one. To
  keep that, run [`pqflow rename`](outputs.md#renaming-a-model) before the next run.
- **`--full-refresh` can change the past.** If the source now has another value under the `updated_at` of an old version, it
  replaces what the version had. So does a changed `[vars]` value. A normal run reads only rows from the newest `updated_at`
  on, so it leaves older versions alone.
- **Deleted rows** end instead of leaving the output. With `delete_when`, the last version ends at the `updated_at` of the row
  that meets the condition, and that row isn't kept. With `delete_missing`, it ends at the time of the run, in UTC, for which
  `updated_at` has to be a timestamp or a date. A row that comes back with a newer `updated_at` starts a new version.
  To remove the versions too, use [`erase_when`](#erasing-a-person-erase_when).
- **Only what a run reads is kept.** A table with the newest row of each key shows one of several changes between two runs.
  A log with all of them gives all versions, also on the first run.
- **A change that arrives after a newer one is missed**, also when the newer one is of another key: the history then lacks that
  version, and stays wrong. Set [`late`](#rows-that-arrive-late-late) if the source can deliver rows late.
- A row with a new `updated_at` is a new version, even if nothing else in it changed. To have one only when certain columns
  change, [name them](#a-history-of-some-columns). Without an `updated_at`, a row [that differs](#without-a-column-that-says-when-a-row-changed) is a new version.
- Two different rows with the same key and the same `updated_at` fail the model. If they come in different runs, the later
  one replaces the version. A NULL in `updated_at` fails a build of the whole SELECT; later runs [leave it out](#rows-that-a-run-leaves-out).
- On a model that has an output already, its rows are the first versions. To turn it off, remove the setting and run the
  model with `--full-refresh`, which drops the history.
- `on_schema_change = "append_new_columns"` adds a column, which is NULL in the older versions. `"widen"` also lets a
  type [grow](#adding-columns-on_schema_change). Any other change of a column fails the model.
- It [publishes](outputs.md#publishing-to-postgres) the versions that a run added or ended, with `unique_key` and
  `valid_from` as the key.
- `unique` in `[tests]` on the key alone fails, as the key has several versions. Write an
  [SQL test](testing.md#tests-written-in-sql) on the current ones instead. [Unit tests](testing.md#unit-tests) see the SELECT, without the two columns.
- Each run rewrites the whole output, which only grows.

#### A history of some columns
Often the history of one column matters, and the others only need to be right. Name the columns that make a new version:

```sql
-- pqflow: keep_history=["city"]
SELECT customer_id, city, phone, updated_at FROM customers
```

| customer_id | city | phone | updated_at | valid_from | valid_to |
|---|---|---|---|---|---|
| 1 | Berlin | 0444 | 2026-01-01 | 2026-01-01 | 2026-03-01 |
| 1 | Hamburg | 0444 | 2026-03-01 | 2026-03-01 | |

A new phone number makes no version. It replaces the old one in all versions of the customer, also in those that have ended
(type 1 and type 2 in one table).

- `updated_at` stays that of the row that began the version.
- On a model that kept the history of all columns before, the versions of a key are put together when it has a new row, or all
  with `--full-refresh`. What the other columns had in them is gone then.
- It publishes all rows each time, as a change can be in an old version.

### Rows that arrive late: `late`
A model with `unique_key` reads the rows from the newest `updated_at` of its output on. A row that arrives after a newer one,
such as the change of a shop that was offline, is older than that and never read. `late` says how many days before the newest
one a run starts to read:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=updated_at
-- pqflow: unique_key=customer_id
-- pqflow: keep_history=true
-- pqflow: late="7 days"
SELECT customer_id, city, updated_at FROM customers
```

The history has Berlin from January and Hamburg from March 1. On March 3 the move to Munich on February 26 arrives:

| city | valid_from | valid_to |
|---|---|---|
| Berlin | 2026-01-01 | 2026-02-26 |
| Munich | 2026-02-26 | 2026-03-01 |
| Hamburg | 2026-03-01 | |

- **Without `keep_history`**, a late row replaces an older one, and never a newer one. The same goes for a late row that meets
  `delete_when`.
- The days count from the newest `updated_at` in the output, not from today. A row that is later than that is still missed;
  `--full-refresh` reads it, if the source still has it.
- `updated_at` has to be a timestamp or a date. For one that is a whole number, such as the counter in the change log of a
  database, `late` is a number without a unit: with `late=1000` a run reads from the newest number minus 1000 on.
- **A deleted key stays deleted** when an older row of it arrives. In a history, that version ends when the key was deleted.
  Without one nothing remembers the delete, so the source must still have the row that meets `delete_when`. With
  `delete_missing` a key that the SELECT has again is there again.
- Rows that are read again and haven't changed change nothing. In a history, one that now has another value under the same
  `updated_at` replaces that version, as far back as `late` says.
- The rows of those days are held in memory, or in temporary files with a `memory_limit`.
- Adding the setting builds nothing from the start: the next run reads from that many days back.
- It needs `unique_key`. For a model that is partitioned by a date, use [`lookback`](#late-arriving-data-lookback).

### Erasing a person: `erase_when`
A person can ask to be forgotten, as the GDPR allows. `delete_when` isn't enough for that: a history keeps the old versions,
and [snapshots](outputs.md#snapshots-and-rollback) keep the old outputs. `erase_when` is a condition on the columns of the
model, like `delete_when`. When a run reads a row that meets it, everything about its key goes:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=updated_at
-- pqflow: unique_key=customer_id
-- pqflow: keep_history=true
-- pqflow: erase_when="is_erased"
SELECT customer_id, name, is_erased, updated_at FROM customers
```

```
⌫ customer_history  erased 1 key, deleted 2 snapshots with them
```

- **From the output**: all rows of the key up to the `updated_at` of the row that meets the condition, and that row itself. A
  newer row of the key is kept.
- **The snapshots of the model** that have the key are deleted, with everything else in them. The output that the run replaces
  isn't kept as a snapshot either, so `pqflow rollback` has nothing from before that run to go back to.
- **From [quarantine](testing.md#bad-rows-in-quarantine)**: the bad rows of the key, up to the same `updated_at`.
- **From where the model is [published](outputs.md#publishing-to-postgres)**: a table or a file is written whole again. A web
  server needs a [`delete_url`](outputs.md#telling-the-server-what-was-deleted), and `method = "post"` without one is an error.
  If the publish fails, or a [test](testing.md#test-during-the-run) holds it back, the old rows stay there until a run gets
  through. From a SQLite or DuckDB file the rows also go from its bytes, which anyone who has the file can read: pqflow writes
  the whole file anew, with the tables of others in it. That needs [room for a second copy](outputs.md#publishing-to-other-databases).
- **Not from anywhere else.** A model that reads this one is built again, but its own snapshots, and the rows of an incremental
  one, still have the person: it needs `erase_when` too, so pass the column on. Backups, the source files, the log of a
  database, copies made by others and the old versions that a bucket keeps of its objects aren't reached.
- The mark must come with a new `updated_at`, as only new rows are read. After adding the setting, run the model once with
  `--full-refresh` to erase what was marked before.
- **Keep the mark in the source, or remove all rows of the key there.** If an old row is left without it, `--full-refresh` reads
  the person again.
- A run that is stopped halfway is finished by the next one. The snapshots go before the output is replaced.
- A condition that would erase every key of an output with several fails the model and changes nothing, as it is more often
  wrong than right. With `--full-refresh` it does so.
- A snapshot from before the model had these column names is deleted too, as it can't be compared.

## Late-arriving data: `lookback`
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

Partitions are written several at a time, as many as memory allows. Each is replaced by staging
the new files, moving them in and then deleting the old ones, so a failed write keeps the old
partitions (the run fails and names them; partitions already replaced stay replaced). If the
SELECT itself fails, nothing is written. `updated_at` is still required but a lookback run does
not filter on it.

Limitations of `lookback`:
- rows dated before the window (and changes to them) are not picked up until a
  `--full-refresh`;
- the window is relative to the newest partition in the output, not to today's date;
- it needs exactly one `DATE` partition column; a NULL date is an error, unless `not_null` puts the row into
  [quarantine](testing.md#bad-rows-in-quarantine);
- the SELECT runs once and the rows inside the window are held in memory, or in temporary
  files with a [`memory_limit`](running.md#memory-limits), so keep the window small;
- if moving a partition's new files in fails halfway, that partition briefly holds old and
  new rows; the next run sees the difference and rewrites it.
- a SELECT without any rows fails the model and keeps its output, as an empty source is more often a fault than the truth.
  With `max_deleted = "100%"` it is accepted: the partitions of the window are removed (`rewrote 7 of 0 partitions`), and if
  those were all, the next run with rows rebuilds the output;
- a source that has only some of its rows removes the others from the window, unless
  [`max_deleted`](#a-limit-for-what-a-run-deletes-max_deleted) stops it;
- [`replace = "after_tests"`](testing.md#test-before-replacing-replace) is refused, as the partitions are changed in place and there is no
  whole new output to test. To protect the days of the window, read the source in a model of its own and test that one: `run --test`
  doesn't build what reads a model whose tests failed.

## Tiered refresh: `refresh`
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
  changed is rewritten, one that did not keeps its files, and one that the source no longer
  has is removed; it can be combined with
  `--full-refresh`, and has no effect on models without `refresh`.

The run line reports `checked 9, rewrote 2, 7 unchanged`: due partitions (including new
and removed ones), those written or removed, and the rest. The first run reports every
partition as checked and rewritten.

Limitations of `refresh`:
- changes to frozen partitions are not picked up without `--include-frozen`;
- ages are relative to the newest partition, not today's date, and `every` counts 86400
  seconds per day, ignoring time zones;
- like `lookback`, the SELECT runs once for the due partitions and their rows are held in
  memory, and a NULL date is an error without a `not_null` that puts it into quarantine;
- an interrupted run leaves some partitions rewritten and no new times; they come due
  again next run.

## Views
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

## Variables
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
  is rebuilt whole, as `--full-refresh` would, which [drops the rows that the source no longer has](#incremental-models).
  So `--vars start=2026-01-01` backfills
  instead of appending after the old watermark, also when the first run with them failed; the same goes for an incremental model
  that reads a table rebuilt for that reason. The run warns when an output is rebuilt so, and
  [`on_vars_change = "append"`](#a-day-per-run-on_vars_change) or
  [`full_refresh = false`](#keeping-rows-that-the-source-forgets-full_refresh) adds to it instead. Values are written to `.pqflow-state.toml` and shown in errors, so
  don't pass secrets through `--vars`. A `refresh` model is never rebuilt whole:
  a changed value reaches the partitions its tiers rebuild, and older frozen partitions
  keep the old value until `--include-frozen` rebuilds them.
- **Watch.** `run --watch --vars k=v` keeps `k=v` over any default changed in
  `pqflow.toml`.
- **Compile.** `compile` prints each plan with the values bound; `--substrait` writes
  the bound plan.

## Functions of the project
An expression that several models need has a name in `[functions]`, so a correction is made once:

```toml
[functions]
net_amount = { args = ["gross", "rate"], sql = "round(gross / (1 + rate), 2)" }
tax_amount = { args = ["gross", "rate"], sql = "gross - net_amount(gross, rate)" }
```

```sql
SELECT order_id, net_amount(amount, 0.19) AS net, tax_amount(amount, 0.19) AS tax FROM orders
```

pqflow puts the expression in the place of the call when it loads the project, with each argument where its name is. So:

- **A changed function rebuilds the models that use it**, and no others. Another way to write the same spaces or comments rebuilds none.
- Models, [SQL tests](testing.md#tests-written-in-sql), [metrics](metrics-and-catalog.md) and `pqflow query` can use them, and so can other functions. The
  [lineage](metrics-and-catalog.md) sees through them, and a [cluster](running.md#large-models-on-a-cluster) can run a model that has them.
- **A function is one expression.** It can have an aggregate, such as `sum(amount) / count(*)`, or a [variable](#variables), but no `SELECT`, and it can
  name nothing but its `args`. To share a `SELECT`, write a [view](#views).
- An argument that the expression has twice is there twice: `random()` then gives two values.
- The name has small letters, digits and `_`. It can't be one that SQL has already, such as `round`.
- A column without `AS` has the name of the function.
- An error about the types names the model and its functions, as the expression is then part of the model.

## Pseudonyms
A report that counts people needs one value per person, but not their email address. `sha256(email)` isn't safe for that: whoever has
a list of addresses can make the same hashes. `hmac` makes a hash that needs a key too:

```toml
[keys]
pseudonyms = "${PSEUDONYM_KEY}"
```

```sql
SELECT encode(hmac(email, 'pseudonyms'), 'hex') AS person, country
FROM customers
```

It is HMAC with SHA-256, as bytes, so `openssl dgst -sha256 -hmac` gives the same.

- **The SQL has only the name of the key**, as a fixed text: not a column or a `$key`. The value is in a variable of the
  environment, and `pqflow.toml` can't have it. Make it long and random, such as with `openssl rand -hex 32`, because somebody who
  knows one address can try short keys.
- The key is in no output, error, log or plan. `.pqflow-state.toml` has a mark of it, which takes 10,000 hashes to compare with a
  guess.
- **Another key makes other pseudonyms**, so the models that use it, also through a view, are built again. An incremental model starts
  again with what the source still has. One that would keep old rows, because of `on_vars_change = "append"`,
  `full_refresh = false`, `refresh` or `keep_history`, fails instead and says how to make all its rows again: the same person would
  be two in it. A model that only reads the pseudonyms from another model, and keeps old rows, needs `--full-refresh` too.
- Only a model that uses a key needs its variable. Without it, the run fails before it writes anything.
- `NULL` stays `NULL`. `Ann@example.com` and `ann@example.com` are two people, so use `lower` first.
- The same key gives the same pseudonym in every model, which makes joins possible. For data that must not be joined, use two
  keys.
- A pseudonym is still personal data: with the key, it can be found again.

A model that uses it runs on this machine and [not on a cluster](running.md#large-models-on-a-cluster).

## Exact amounts
A number with a point in SQL, such as `1.19`, is a `DOUBLE`, and a `DECIMAL` calculated with a `DOUBLE` is one too. A
`DOUBLE` can't hold most amounts exactly, so some get another cent when they are rounded:

```sql
SELECT CAST(2.50 AS DECIMAL(10, 2)) * 1.19                         -- 2.9749999999999996, rounded 2.97
SELECT CAST(2.50 AS DECIMAL(10, 2)) * CAST(1.19 AS DECIMAL(4, 2))  -- 2.9750, rounded 2.98
```

So cast each number that an amount is calculated with. A whole number needs no cast: `amount * 2` and `amount / 3` are
`DECIMAL` already. A [variable](#variables) with a point is a `DOUBLE` as well: write `CAST($rate AS DECIMAL(4, 2))`.

### For the whole project: `exact_decimals`
With `exact_decimals = true` at the top of `pqflow.toml`, a number with a point is a `DECIMAL` where it is added to,
subtracted from, multiplied with or divided by one, or the other way round. Then `amount * 1.19` is 2.9750 without a cast.
It holds for models, checks, metrics, unit tests and `pqflow query`.

- **What stays a `DOUBLE`.** A number anywhere else: beside a `DOUBLE` or a whole number, in a comparison, or in a function
  such as `coalesce(price, 0.0)`. So does a rate from a column, a variable, or a function or division of numbers, as in
  `amount * (19 / 100.0)`. Cast those. To keep a `DOUBLE`, write `amount * CAST(1.19 AS DOUBLE)`.
- **Digits.** A product has the decimals of both sides, and a quotient four more than the amount: `amount / 1.19` is
  2.100840. A `DECIMAL` has 38 digits. A result that needs more fails the model with `Arithmetic overflow` or
  `would exceed max scale`, where a `DOUBLE` lost digits without a word. A Postgres `numeric` without a precision is
  `DECIMAL(38, 20)`: times 1.19 it has 16 digits left before the point, and times 0.3333333333333333 only two. Cast it to
  the digits that it needs, such as `DECIMAL(18, 2)`. Dividing by `0.0` fails too, as by `0`, and isn't infinite.
- **Turning it on or off** builds every table once, as the numbers of any can change. An incremental model keeps the rows it
  has. If the type of a column changes, it fails and asks for `--full-refresh`, which needs all rows to be in the source
  still; to keep the type instead, cast the column to `DOUBLE`.

## JSON in a column of text
A database, a web API or a CSV file often gives a list or an object as text. The operators `->` and `->>` look into it, as in
Postgres:

```sql
SELECT id, variants->0->>'sku' AS first_sku
FROM products
```

| | Gives |
|---|---|
| `text->'key'`, `text->0` | the value at a key, or at a place in a list, as JSON: `"S"` with its quotes. Places count from 0, and from the end with `-1` |
| `text->>'key'`, `text->>0` | the same as plain text: `S`. A `null` in the JSON is `NULL` |
| `json_items(text)` | the items of a list, each as JSON; `UNNEST` makes a row of each |
| `is_json(text)` | whether the text is JSON |
| `to_json(value)` | any value as JSON: a list, a struct, a number, a date |

What isn't there is `NULL`, and so is a key of a list. Everything comes as text, so convert it:

```sql
SELECT id, item->>'sku' AS sku, CAST(item->>'stock' AS BIGINT) AS stock
FROM (SELECT id, UNNEST(json_items(variants)) AS item FROM products)
```

`to_json` goes the other way. A database table, a sheet or a CSV file can't hold a list or a struct, so
[publish](outputs.md#publishing-to-postgres) it as a text:

```sql
SELECT country, to_json(array_agg(name ORDER BY name)) AS names
FROM customers
GROUP BY country
```

Numbers keep every digit, also an amount such as `12345678901234567890.10`; a program that reads them as floats may not. Dates and
timestamps become texts as `"2026-01-02"` and `"2026-01-02T10:00:00"`, and bytes a text of their hex digits. `to_json(NULL)` is
`NULL`, and a `NULL` inside is `null`, as are `NaN` and infinities.

A text that isn't JSON fails the model. To leave such rows empty, write `CASE WHEN is_json(j) THEN j->>'a' END`. An object in a
[JSON file](sources.md#sources-and-formats) needs none of this: its columns have fields, as in `address['city']`. A model that
uses these runs on this machine and [not on a cluster](running.md#large-models-on-a-cluster).

## The same name in two spellings
Two systems rarely write a name alike. Two functions help to find the person that is in both:

| | Gives |
|---|---|
| `unaccent(text)` | the text with plain letters: `Muller` for `Müller` |
| `jaro_winkler_similarity(a, b)` | how alike two texts are, from 0 (nothing) to 1 (the same): 0.98 for `Martha Jones` and `Marhta Jones` |

```sql
SELECT a.id, b.id AS same_as
FROM customers a
JOIN customers b ON a.postcode = b.postcode AND a.id < b.id
WHERE jaro_winkler_similarity(lower(unaccent(a.name)), lower(unaccent(b.name))) > 0.9
```

- **Compare only within a group**, here a postcode. Every name with every other takes a hundred times as long for ten times as many
  names.
- `unaccent` gives one letter for one with an accent, also where the accent is a character of its own after it. So `ü` becomes `u`
  and not `ue`, which Germans write too. Letters that are no letter with an accent become what Postgres makes of them: `ø` is `o`,
  `ł` is `l`, `đ` is `d`, `æ` is `ae`, `þ` is `th` and `ß` is `ss`. Greek and Cyrillic lose their accents too, but `й` stays, as it
  is a letter of its own. Capitals stay capitals.
- `jaro_winkler_similarity` counts the same characters at about the same place, and more for the same first four. It compares
  characters as they are, so use `lower` and `unaccent` first. Two empty texts are the same, which gives 1.
- `NULL` gives `NULL`.

A model that uses them runs on this machine and [not on a cluster](running.md#large-models-on-a-cluster).

## Rows to columns: `PIVOT`
`PIVOT` makes a column of each value that it lists, and `UNPIVOT` is the way back:

```sql
SELECT * FROM (SELECT account, month, amount FROM budget)
PIVOT (SUM(amount) FOR month IN ('jan', 'feb' AS february))
```

| account | jan | february |
|---|---|---|
| rent | 10 | 20 |

```sql
SELECT * FROM budget_wide UNPIVOT (amount FOR month IN (jan, feb))
```

- **Every other column is a group**, so read only those that you need, as the subquery does here.
- The values are in the SQL. `IN (ANY)` and `IN (SELECT …)` are errors, as the columns of a table can't depend on its rows.
- With several aggregates, as in `SUM(amount) AS total, COUNT(*) AS n`, the columns are `jan_total`, `jan_n` and so on.
- Without rows for a value there is a `NULL`, or what `DEFAULT ON NULL (0)` after the list says.
- `UNPIVOT` leaves out rows without a value. `UNPIVOT INCLUDE NULLS` keeps them.

## Names in a UNION
In a `UNION`, name the columns of every part, not only of the first:

```sql
SELECT day, euros, 0 AS earned FROM paid
UNION ALL
SELECT day, 0 AS euros, euros AS earned FROM earned
```

Without the names, `SELECT day, 0, euros FROM earned` fails with `Schema contains qualified field name earned.euros and
unqualified field name euros which would be ambiguous`: DataFusion gives the `0` the name that the first part has at that
place, and `earned` has a column `euros` already. `EXCEPT` does the same.
