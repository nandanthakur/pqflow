# Outputs

How outputs are written, kept, tuned and copied elsewhere.

- [Output safety](#output-safety)
  - [Locking a remote output_dir](#locking-a-remote-output_dir)
- [Rows in quarantine](#rows-in-quarantine)
- [Snapshots and rollback](#snapshots-and-rollback)
- [Renaming a model](#renaming-a-model)
- [What deleted models leave](#what-deleted-models-leave)
- [Compaction](#compaction)
- [Sorted outputs: `sort_by`](#sorted-outputs-sort_by)
- [Parquet write options](#parquet-write-options)
  - [Which write options help](#which-write-options-help)
- [Inspect an output](#inspect-an-output)
- [Column types other tools can read](#column-types-other-tools-can-read)
- [Exact money](#exact-money)
- [Publishing to Postgres](#publishing-to-postgres)
- [Publishing to other databases](#publishing-to-other-databases)
  - [Publishing several tables together](#publishing-several-tables-together)
  - [Publishing to several places](#publishing-to-several-places)
- [Publishing to a file](#publishing-to-a-file)
  - [A file for each value](#a-file-for-each-value)
- [Publishing over HTTP](#publishing-over-http)
- [Publishing to a Google Sheet](#publishing-to-a-google-sheet)

## Output safety
A model is written to `<output_dir>/.<name>.staging` first and moved into place only
after the write succeeds, so a model that fails (a bad cast, say) keeps its previous
output. Leftover staging from an interrupted run is removed the next time that model runs.

Moving a directory output into place takes more than one step on a local disk. A run that
fails or is killed between them loses no rows:

- **An append** first renames its complete files to `.<name>.append`, then moves them in one by
  one. If that stops halfway, the output has some of the new rows until the model's next run
  moves in the rest. An append that fails before that adds no files.
- **A replacement** keeps the old directory as `.<name>.old` until the new one is in place. If the
  run is killed in between, there is no output until the model's next run puts the old one back.

`pqflow compact` and `pqflow rollback` finish or undo these too, before they change the model.
Don't delete the two paths yourself: they can hold rows that are nowhere else.

A SELECT that returns no rows leaves an empty table with the model's columns, so models,
tests and queries that read it still work. For a directory output that is one Parquet file
without rows, under `<column>=__HIVE_DEFAULT_PARTITION__/` when it is partitioned. The next run of
an incremental model on it builds the output as a first run does. An append that finds
nothing new adds no file.

On `s3://`, `gs://` and `az://` a single file is replaced in one copy. A directory output
(partitioned or incremental) can't be renamed there, so the run state, `.pqflow-state.toml`,
lists the objects each one consists of, and pqflow reads only those:

1. A run uploads the new objects under names no other run uses (`pqflow-<run id>-<n>.parquet`).
2. It saves the state with the new list. The output changes at this moment, all at once,
   including every partition a `lookback` or `refresh` run replaces.
3. It deletes the objects the list no longer names.

Within steps 1 and 3 a model makes up to 16 requests at the same time.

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

**Files over 5 GB on S3.** Every remote file is written to a staging path and then copied into
place. The store does that by itself, but S3 refuses to copy more than 5 GB in one request, so
pqflow then reads the file back and uploads it again in parts. The model takes longer, the data
crosses the network twice more, and about 64 MB of memory is used on top of the model's own,
however many such files it has: they are sent one after the other. To avoid it,
keep files smaller with `target_rows_per_file` (directory outputs) or `partition_by`.

- One file can't be larger than about 100 GB on S3: it is uploaded in parts of 10 MB, and S3
  takes 10,000 of them.
- A run that is killed during an upload can leave its parts in the bucket, which S3 bills but
  doesn't list. A lifecycle rule that aborts incomplete multipart uploads removes them.

**Copies that Azure finishes later.** Azure may accept a copy and do it in the background.
pqflow then asks once a second until the copy is done, and deletes the staged file only after
that. If Azure gives up on the copy, the model fails. A directory output keeps its previous
rows. A single file is empty from the moment Azure accepts the copy until it is done, so after
such a failure it stays empty until the next `pqflow run`, which builds it again.

`pqflow compact` writes to the same staging directory and replaces the old files only
after the new ones are written, so a failed compaction leaves the output as it was.

`pqflow run` also refuses to start when `output_dir`, or any model's output or staging
path, overlaps a source (the same path, or one inside the other, local or remote, with the same scheme and bucket; `..`
and symlinks are resolved). It checks paths only, before anything is written or removed,
so a mistyped `output_dir` can't delete your raw data.

`run`, `compact`, `rollback`, `rename` and `clean --yes` on a local `output_dir` first take an exclusive OS lock on
`<output_dir>/.pqflow.lock` (`File::try_lock`). If another command holds it they fail,
after retrying for about 250 ms, naming the directory, with nothing changed, and exit code 75. Only
`run --wait` [waits](running.md#wait-for-another-run) for the other command to finish. The file stays on disk and is never read, and the lock goes away when the command ends or is killed, so there is
nothing stale to clean up. `query`, `test`, `metric`, `dag`, `catalog`, `compile`, `inspect`,
`diff`, `run --dry-run` and `clean` without `--yes` take no lock. On a filesystem without lock support pqflow warns
once and runs unlocked, and a network filesystem may not enforce the lock between machines.

### Locking a remote output_dir
Without a lock, two runs that overlap on a remote `output_dir` are only noticed when the second saves the state
object (`two runs overlapped`), after its models may have written. Turn the lock on at the top of `pqflow.toml`:

```toml
output_dir  = "s3://warehouse/pqflow"
remote_lock = true
```

`run`, `compact`, `rename` and `clean --yes` then take the object `<output_dir>/.pqflow.lock` before they change anything, and write it again
every 20 seconds while they work. A second command fails at once, as with a local folder. The object stays in the
bucket and says `free` after the command.

- **A command that is killed can't free the lock.** It expires two minutes after it was last written, and until then
  every other command fails. The next one after that watches it for 45 seconds, to be sure that nobody writes it
  anymore, and takes it over with a warning. So a scheduler that starts a killed run again needs to wait for more than two
  minutes, to try more than once, or to use [`run --wait "5 minutes"`](running.md#wait-for-another-run).
- **`pqflow rollback` doesn't take this lock yet.** Run it when nothing else writes to the `output_dir`.
- **Every command needs the setting.** One with an older pqflow, or without `remote_lock`, takes no notice of the lock.
- **The store has to do conditional writes.** S3, Google Cloud Storage and Azure do, unless
  `AWS_CONDITIONAL_PUT=disabled` is set. Without them the command fails before it builds anything.
- **A machine that sleeps for more than two minutes can lose the lock** in the middle of a run. The run warns that
  two may overlap, and fails with `two runs overlapped` when it saves its state after the other one did.
- It is off by default, because of the first point. A local `output_dir` always has its own lock, whatever this says.

## Rows in quarantine
The rows that a model [leaves out of its output](testing.md#bad-rows-in-quarantine) are in `<output_dir>/.quarantine/<model>.parquet`, one
file per model, local or remote. The file is there while the model has a check with `severity = "quarantine"`, without rows when
nothing is bad. `pqflow query` reads it as `quarantine.<model>`. [What stays in it](testing.md#bad-rows-in-quarantine) depends on the kind
of model.

- It is replaced in one step, just before the output. When a run is killed between the two, the next run reads the same rows
  again and replaces them there, so none is lost or there twice.
- Snapshots, `rollback` and `query --as-of` don't cover it. After a rollback, the next run replaces what it reads again.
- [`erase_when`](models.md#erasing-a-person-erase_when) erases a person from it.
- `pqflow run` refuses to start when a source is in `.quarantine`.

## Snapshots and rollback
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
`pqflow compact`, a model's first build, a run that [erases a key](models.md#erasing-a-person-erase_when), which also deletes the snapshots with it, and a build that fails (it keeps its output and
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
contains `/`, `\` or `..` is refused. `pqflow run` also refuses to start when a source overlaps `.snapshots`.

All of this holds for a remote `output_dir` (`s3://`, `gs://`, `az://`) too. There an output can't be moved, so:

- **A run copies the old output before it replaces it.** The store does that itself, so nothing is downloaded, except for an
  object over 5 GB in S3. The copies are requests and storage that you pay for.
- **An object `.snapshot` in the folder of each snapshot** names what was copied. It is written last: a folder without it, of
  a run that was killed, is ignored, and deleted with a later snapshot. If one of the objects it names is gone,
  `rollback` and `query --as-of` fail and name it.
- Only objects that belong to the output are copied, no other files in its folder.
- Don't let a rule of the bucket delete old objects below `.snapshots/`; `keep_snapshots` does that.

## Renaming a model
The name of a model is the name of its file, and of its output. After you rename the file, the model is a new one to pqflow:
it is built from nothing, and the output of the old name stays where it is. A table loses nothing by that. A model with
[`keep_history`](models.md#keeping-the-history-of-a-row-keep_history) or `full_refresh = false` loses the rows that its source
no longer has, so `pqflow run` and `pqflow run --dry-run` warn when one starts empty while such an output is still there:

```text
warning: model 'report' starts empty, but the output of 'customers' is still there, which had the same SQL and is no model any more. If 'report' is its new name, `pqflow rename customers report` brings back its rows
```

Rename the file in `models/` and what names the model elsewhere, then give it the output before the next run:

```sh
pqflow rename customers report
```

- The snapshots, the rows in [quarantine](testing.md#bad-rows-in-quarantine) and what the run state knows of the model move with
  the output. If only the name has changed, the next run finds the model up to date.
- **After a run with the new name**, the model has an output of its own, and the command fails. `--replace` **deletes that one,
  with its snapshots and its rows in quarantine**, and puts the old one in its place. The next run adds what has changed since.
- The warning names an output with the same SQL. If there is none, it names those that kept a history, or that may have: for a
  model that only an older pqflow has built, the run state doesn't say.
- A table or a file that the model [published](#publishing-to-postgres) to has the name from its `publish` setting, and keeps
  it. The next run goes on writing to it. pqflow's mark on a table still has the old name of the model, which the run state remembers.
- In object storage each object is copied and then deleted, by the store itself.
- **If the command is killed**, `run`, `compact`, `rollback` and `clean` fail until the same command has run again, which goes on where it stopped.

## What deleted models leave
After you delete a model, its output stays, and so does the table it was [published](#publishing-to-postgres) to. Nobody
updates them any more, so whoever still reads them reads old numbers. No run deletes them. `pqflow clean` lists them, and
changes nothing:

```text
old_report  file   old_report.parquet
old_report  file   .snapshots/old_report/
old_report  table  old_report
?           file   stray.parquet  (the run state doesn't know it, so it may not be from pqflow; delete it yourself)
nothing was removed; `pqflow clean --yes` deletes the files, and with --tables also drops the tables
```

- **`pqflow clean --yes` deletes the files for good**: the outputs, their snapshots and their rows in
  [quarantine](testing.md#bad-rows-in-quarantine). If a model has only got another name, [rename it](#renaming-a-model) first.
  Look at the list before: on a branch without some of the models, or with the wrong `output_dir`, it names outputs that are still needed.
- **`pqflow clean --yes --tables` also drops the published tables.** A table has to have pqflow's mark for that model. Any
  other is left, and the command fails.
- **A table can only be dropped while another model publishes to the same database**, as the run state doesn't keep the
  connection. Otherwise, and for a file, a Google Sheet, a web server and a table that only 0.4.4 or older has published, the
  list says so. Delete these yourself: `--tables` names them one last time, and then forgets them.
- Only what the run state names is removed. An output of a model that was deleted before pqflow remembered them has a `?`.
- **A table that a model isn't published to any more is listed too**, when its `publish` has another `table`, has lost an
  entry, or is gone. If a variable in `connection` or `table` decides where a model goes, give each environment an
  `output_dir` of its own. Otherwise the table of the other one is in the list, and `--tables` drops it.
- A published view isn't listed.

## Compaction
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
[`memory_limit`](running.md#memory-limits)), and each pass scans it, so a very small target on a large partition makes the write slower.

Compaction is not automatic, and it must not run at the same time as `pqflow run` for the
same project. With `sort_by`, each file is sorted within itself after compaction (not across files). If the model's `partition_by` no longer
matches the output, compaction fails before changing anything; run
`pqflow run --full-refresh`.

## Sorted outputs: `sort_by`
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

Without `sort_by`, a table whose SELECT ends with `ORDER BY` is written in that order, and so is
each file of a directory output. Nothing else relies on that order or keeps it: `pqflow compact`,
`target_rows_per_file`, `lookback`, `refresh` and `unique_key` can write the rows in another one.
Use `sort_by` when the order matters.

## Parquet write options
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

### Which write options help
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

## Inspect an output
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

## Column types other tools can read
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

## Exact money
The sample `amount` column is `DECIMAL(10, 2)`, so revenue sums exactly, with no
`33288.019999999` float noise.

## Publishing to Postgres
`publish` copies a model's result into a Postgres table, for dashboards and apps to query:

```toml
[models.mart_daily_revenue]
publish = { type = "postgres", connection = "${BI_DB_URL}", table = "bi.daily_revenue" }
```

It is set in `pqflow.toml` only, needs the `postgres` Cargo feature (on in the release image), and
takes the same `connection` and TLS options as a [Postgres source](sources.md#postgres-and-mysql). When several models
publish to one database, name it once in [`[connections]`](configuration.md#connections). The
Parquet file stays the model's real output; the copy is made from it once it is in place.

- **The table.** pqflow creates it on the first publish, with a primary key on `unique_key` if the
  model has one. The schema must exist. pqflow marks the table with a comment and **writes only to a
  table that has its mark for that model**: any other table is refused and left as it is, so keep
  the comment. No run drops a table, so removing `publish` or changing `table` leaves the old one. It can go with
  [`pqflow clean`](#what-deleted-models-leave), and so can that of a deleted model.
- **Rows.** Every publish is one transaction: readers see the old rows until the new ones are
  committed. All rows are replaced, except that a model with `unique_key` only updates the rows
  its run added or changed and deletes those it [removed](models.md#removing-deleted-rows), and any other incremental
  model, without `lookback` or `refresh`, only inserts the rows it added. Don't change the rows of such a table yourself.
  pqflow replaces them all after a first build, `--full-refresh`, an [erased key](models.md#erasing-a-person-erase_when), a rollback, `compact` or a publish that failed. The key
  of a model that [keeps the history](models.md#keeping-the-history-of-a-row-keep_history) has `valid_from` too.
  With [`late`](models.md#rows-that-arrive-late-late), a run writes the rows of those days again.
- **Columns.** A new column is added to the table, which makes readers wait until that publish
  commits. A removed or retyped column, or a changed `unique_key`, fails and asks you to drop the
  table; the next run creates it again.
- **When.** A model that is up to date isn't published again. A view is published on every run.
- **If it fails**, the table keeps its old rows, `run` exits non-zero naming the model and table,
  and models that read this one still build. The next run publishes again without rebuilding.
  `--results` records the model as `failed`, with its rows and size. A server that doesn't answer for 30 seconds while pqflow
  connects fails it too; [`timeout`](sources.md#databases) changes that.
- `pqflow rollback` doesn't change the table and says so. The next run publishes the model again.
- **Types.** Whole numbers, floats, booleans, dates, times, binary, text and decimals arrive
  unchanged. Timestamps are cut to microseconds, all Postgres keeps, and one with a time zone is a
  `timestamptz`. Lists and structs fail, naming the column: write them with
  [`to_json`](models.md#json-in-a-column-of-text). So do intervals: cast them in the SQL.
- Two models can't publish to one table, nor a model to a table that is also a source. Hosts are
  compared as written, so `localhost` and `127.0.0.1` count as different.

## Publishing to other databases
`publish` also takes the `type`, `connection` and `table` of a MySQL, SQLite, DuckDB, SQL Server,
Oracle, ClickHouse or MongoDB [source](sources.md#databases), and those of an [ADBC](#publishing-through-adbc) one:

```toml
[models.daily_revenue]
publish = { type = "mysql", connection = "${BI_DB_URL}", table = "bi.daily_revenue" }

[models.regions]
publish = { type = "sqlite", connection = "exports/bi.db", table = "regions" }
```

Each needs the Cargo feature of its name; a build without it stops the run before it builds anything.
Everything said for [Postgres](#publishing-to-postgres) holds, except:

| `type` | pqflow's mark on the table | While a publish runs, readers | Differences in types |
|---|---|---|---|
| `mysql` | the table's comment | see the old rows | a timestamp with a time zone is a `datetime(6)` in UTC; a boolean is a `tinyint(1)` |
| `sqlite` | a comment in its `CREATE TABLE`, which `.schema` shows | see the old rows, and may have to wait | see below |
| `duckdb` | the table's comment | can't open the file from another process | none |
| `mssql` | the table's description (`MS_Description`) | wait, unless the database has `READ_COMMITTED_SNAPSHOT` on | none |
| `oracle` | the table's comment | see the old rows | a boolean is a `NUMBER(1)`; see below |
| `clickhouse` | the table's comment | see the old rows | see below |
| `mongodb` | the description in the collection's validator | see the old rows | see below |

- **MySQL and Oracle** commit by themselves when a table is created or gets a column. If the publish
  then fails, a new empty table or a new column of `NULL`s stays, and the old rows do too. The next
  run writes the rows.
- **SQLite and DuckDB** create the file if it isn't there, but not its folder. The path is relative to
  the project.
- **DuckDB** can't have its file open twice, so a model can't publish to a file that a source of the
  project reads, not even to another table in it.
- **SQLite overwrites what it deletes**, so that a row that is gone can't be read in the bytes of the file. DuckDB doesn't, so
  there an old row can stay readable until the file is written anew.
- **After a run of a model with [`erase_when`](models.md#erasing-a-person-erase_when) that wrote all its rows**, such as one that
  erased somebody, the whole file is written anew, with the tables of others in it, so nothing that was erased is left in its
  bytes. This needs as much free disk as the file has data. For DuckDB it is a new file with the same name, mode and DuckDB version,
  which belongs to the user that runs pqflow. It is made beside the old one, as `<file>.pqflow-new`, so the folder must be
  writable. If it can't be made, the publish fails, the old file stays, and the next run tries again.
- **SQLite's types.** Dates and times are text, such as `2026-01-05T08:00:00Z`, and so is a decimal of
  more than 15 digits, which SQLite would round. All floats have 64 bits. `NaN` fails the publish, because
  SQLite would store `NULL`.
- **MySQL and SQL Server** have no `NaN` or infinity either: the publish fails.
- **Oracle's types.** A text has at most 4,000 bytes and a binary value 2,000; a longer one fails the
  publish. An empty text becomes `NULL`, as always in Oracle. A time of day has no type: cast it to
  text. A column whose name has no capitals is created as if unquoted, so a query finds it in any case.
- **Text in `unique_key`** is compared exactly, `a` and `A` being two keys, and has a limit: 255
  characters in MySQL, 450 in SQL Server and 1,000 bytes in Oracle.
- **The login** needs to create, alter, read and write tables in that database or schema, and nothing
  else.

### Publishing several tables together
Each model is published by itself, so readers can see a new `orders` next to old `order_lines`, and if one of the two
fails, that stays until the next run. Models with the same `together` are published in one transaction:

```toml
[models.orders]
publish = { connection = "bi", table = "bi.orders", together = "shop" }

[models.order_lines]
publish = { connection = "bi", table = "bi.order_lines", together = "shop" }
```

- **Readers see all of the new tables or none.** A failure in one leaves every table as it was, and the next run tries
  again. The name is yours; it only says which models belong together.
- **pqflow waits for all of them.** They are published once the last is built, and with `--test` once it is tested. If one
  isn't built or is held back by a test, the others aren't published either, and the run says which it was.
- **Only the models of the run count.** `--select orders` publishes `orders` without the others, so select them
  together. A table that is up to date already isn't written again.
- **They need the same `type` and `connection`**, login included, because a transaction has one connection. It works with
  `postgres`, `mysql`, `sqlite`, `duckdb`, `mssql` and `oracle`; any other type is refused.
- In MySQL and Oracle a table that is created or gets a column stays so after a failure, as
  [with one table](#publishing-to-other-databases).

### Publishing to several places
`publish` can be a list, to copy one model to a database and to a file, for example:

```toml
[models.report]
publish = [
  { connection = "bi", table = "bi.report" },
  { type = "file", path = "exports/report.csv" },
]
```

- **Each place succeeds or fails by itself.** If one fails, the run fails and names it, the others have the new rows, and
  the next run sends them only to the one that failed.
- **What changed is counted for each.** One that missed a run gets all the rows, while the others get only the new ones.
- **Adding an entry publishes only to that one.** Neither the order of the list nor changing one table into a list
  publishes anything again.
- Removing an entry leaves its table there, and [`pqflow clean`](#what-deleted-models-leave) lists it.
- `together` belongs to one entry. It says nothing about the others, and two entries of a model can't have the same one.
- The same place twice is an error.

### Publishing to ClickHouse and MongoDB
These two can't replace a table's rows in one transaction. pqflow fills a second table,
named `<table>__pqflow_<number>`, and swaps the two in one step. So:

- When only some rows are sent, as said for [Postgres](#publishing-to-postgres), the server copies the others
  from the table to the second one. If it can't, for example because the model has a new column or the login may not
  delete rows, pqflow sends all rows instead.
- MongoDB needs room for all rows twice. So does ClickHouse when all rows are sent; otherwise the two tables share the
  files of the rows that didn't change.
- What you add to the table stays: indexes, and in ClickHouse also constraints, a TTL and settings.
  Rows you add yourself are gone after the next publish that sends all rows.
- A publish that is killed can leave the second table, and in ClickHouse others whose names end in `_new` and
  `_gone`. The next one drops them.

**ClickHouse:**

- The database must have the engine `Atomic`, the default, or `Replicated` or `Shared`.
- The table is a `MergeTree`, sorted by `unique_key` if the model has one. ClickHouse doesn't check
  that a key is unique; pqflow does, for the model's rows.
- Every column but those of the key is `Nullable`. Timestamps are `DateTime64(6, 'UTC')`, binary
  is a `String`, and so is a time of day. A date outside the years 1900 to 2299 fails the publish.
- The login needs `SELECT, INSERT, CREATE TABLE, DROP TABLE, ALTER ADD COLUMN` on the database, and `ALTER DELETE` to
  send only the changed rows of a model with `unique_key`. Without it, every publish sends all rows.

**MongoDB:**

- `table` is the collection. A row is a document with a field for each column, `null` included, and
  an `_id` that MongoDB makes, unless the model has a column `_id`.
- Columns may come, go and change type, and so may `unique_key`, which gets a unique index named
  `pqflow_key`.
- A date is an instant at midnight UTC, and timestamps are cut to milliseconds, all MongoDB keeps. A
  time of day is text. A decimal of more than 34 digits fails the publish.
- A column whose name has a `.` or starts with `$` fails: rename it in the SQL.
- A sharded collection is refused, because the swap would leave it on one shard.
- The swap ends queries that are still returning rows of the collection, with an error, and its change
  streams.
- The login needs the role `readWrite` on the database.

### Publishing through ADBC
`type = "adbc"` publishes through an [ADBC](sources.md#adbc) driver that you install, with the same `driver`,
`connection` and `options` as a source:

```toml
[models.daily_revenue]
publish = { type = "adbc", driver = "postgresql", connection = "${BI_DB_URL}", table = "bi.daily_revenue" }
```

**Only drivers that pqflow was tested with can publish, and so far that is `postgresql`.** For Postgres itself
[`postgres`](#publishing-to-postgres) is the better type, as it needs no driver and sends only the changed rows. The
code for `snowflake` is there, but it is refused until it has been tested with an account
([issue 127](https://github.com/nandanthakur/pqflow/issues/127)). Any other driver can only be read with.

- `driver` is the name of the installed driver, not a path. `connection` must be a URL that names the host and the
  database.
- pqflow loads the rows into a second table, named `<table>__pqflow_<number>`, counts them, and replaces the rows of
  the table with them in one transaction. Readers see the old rows until it commits. The rows are written twice, and need
  the room for it.
- Every publish sends all rows, also with `unique_key`, and the table gets no primary key.
- The driver picks the types of the columns. pqflow's mark is the table's comment.
- A new column is added to the table before the transaction, so if that fails, the column stays, with `NULL`s.
- What you add to the table stays, such as an index. A publish that is killed can leave the second table; the next one
  drops it.
- The login needs to create, alter, read and write tables in the schema.
- `localhost` and `127.0.0.1` count as different, and so do a table published to through `adbc` and through `postgres`.

## Publishing to a file
`publish` can also copy a model's result into one file, on the local disk or in a bucket, for people
and tools that take a file:

```toml
[models.mart_daily_revenue]
publish = { type = "file", path = "s3://exports/daily_revenue.csv" }

[models.orders_feed]
publish = { type = "file", path = "exports/orders.dat", format = "csv", delimiter = ";", compression = "gzip" }
```

It works in every build. When a model is published, and what happens when that fails, is the same as
for Postgres.

- **`path`** is one file: relative to the project, or `s3://`, `gs://` or `az://`, with the
  [credentials](sources.md#object-storage) that sources and outputs use. Missing local folders are
  created. The path can't have any of `* ? [ ] # %`, and braces only for
  [a file for each value](#a-file-for-each-value).
- **The format** is Parquet, CSV, JSON (one object per line) or Arrow. The name says which, as for a
  [file source](sources.md#sources-and-formats), or else `format` must. `compression` (CSV and JSON),
  `has_header` and `delimiter` (CSV) are those of a source too, so a source with the same settings
  reads the file back. Excel can't be written.
- **Rows.** Every publish writes all the rows, also with `unique_key`, in the order of the output.
  Without rows, a CSV file has only its header.
- **In one step.** Readers see the old file until the new one is complete, and a failed publish leaves
  the old one. The rows go to `.<name>.staging` in the same folder first. A run that is killed can
  leave that file there; the next publish replaces it. In a bucket, the login therefore has to read
  and delete objects, not only write them.
- **Any file at the path is replaced**, whoever wrote it, because nothing in a file says that it is
  pqflow's. But a path that is, contains or is inside a source, `output_dir`, the file of another
  model, `models/`, `data_tests/` or `pqflow.toml` fails when the project loads, and a folder at the
  path fails the publish.
- **Types.** Parquet and Arrow keep them. CSV and JSON have text for dates, times and decimals, and hex
  digits for binary. JSON leaves out a column that is `NULL`. CSV can't hold lists or structs: the
  publish fails, naming the column.
- Changing the path or the format publishes again without a build. The old file stays.

### A file for each value
A column in braces in the name of the file makes a file for each of its values, such as one for each
customer or country:

```toml
[models.open_orders]
publish = { type = "file", path = "exports/{country}.csv" }
```

With the countries `AT` and `DE`, the run writes `exports/AT.csv` and `exports/DE.csv`. Everything above
is true for each file, and the column is in the files too. What is different:

- **A value that is gone.** When the output has no row with `DE` any more, the next publish deletes `DE.csv`.
  To know its files, pqflow keeps their names in `.country.csv.files` next to them. It never deletes a file
  that is not in this list. Don't delete the list yourself, or the files of values that are gone by then stay.
- **The folder** is for these files alone: no source, output or file of another model can be in it, as a value
  could have the same name.
- **Each file is replaced in one step, but not all of them together.** They are all written to the folder
  `.country.csv.staging` first, so rows that fail change no file. Somebody who reads two files during the
  publish can still see a new one and an old one.
- **Names.** The publish fails, and changes nothing, for a row without a value, a value that can't be in a
  name (`/ \ : * ? " < > | [ ] # % { } ^ ~` and the backtick), and two values that differ only in upper and lower case. Replace
  them in the SQL, such as with `COALESCE(country, 'none')` or `replace(name, '/', '-')`.
- **How many.** At most 10,000 values. The output is read once for each, so thousands of files of a large
  output take a while. A view runs its SQL as often; use a table.

There is one column, and only in the name of the file, not in a folder. For two, make one in the SQL:
`concat(country, '-', year) AS name`.

## Publishing over HTTP
`publish` can also send a model's result to a web server, as one file or as JSON rows:

```toml
[models.mart_daily_revenue]
publish = { type = "http", url = "https://files.example.com/daily.csv", token = "${FILES_TOKEN}" }

[models.new_orders]
publish = { type = "http", url = "${HOOK_URL}", method = "post", batch_rows = 500 }
```

It works in every build. When a model is published, and what happens when that fails, is the same as
for Postgres.

- **`method = "put"`**, the default, sends all the rows as one file in one request. The formats and
  their settings are those of [a file](#publishing-to-a-file); the name at the end of the URL's path says
  which, or `format` must. The file is written to the system's temporary folder first, so rows that fail
  part way send nothing. A run that is killed can leave it there, in a folder `pqflow-http-...` that only
  its user can read.
- **`method = "post"`** sends JSON arrays of at most `batch_rows` rows (1000), one request after
  another. A row is an object with every column, `null` included, and values as in a JSON file. A model
  with `unique_key` sends only new and changed rows when pqflow knows which they are, else all; some
  can be ones that the server has. Without rows, nothing is sent. The server isn't told which rows went away, and a
  model that [removes deleted rows](models.md#removing-deleted-rows) sends all that are left, unless there is a `delete_url`.
- **`delete_url`**, with `post` and a model with `unique_key`, gets the [keys of deleted rows](#telling-the-server-what-was-deleted).
- **`only_new = true`**, with `post`, sends only the rows that a run added, not all of them each time. The model has to be
  [incremental](models.md#incremental-models) without `unique_key`, `lookback` or `refresh`; one with `unique_key` sends only its
  changed rows anyway. All rows are still sent after the first build, `--full-refresh`, a changed variable, a rollback,
  `compact` or a publish that failed. Turning it on or off sends nothing by itself.
- **`url`** is `https://`, or `http://` for `localhost` and `127.0.0.1`. It can have a query.
- **Login.** `token` is sent as `Authorization: Bearer <token>`. `headers = { X-Api-Key = "${KEY}" }` adds
  any others, and can replace the `Content-Type`. `oauth` gets a token that lasts an hour or so, with the settings that
  a [web API](sources.md#logging-in-with-oauth) has. When the server answers 401, pqflow gets a new one and sends the
  request again, once. `url`, `delete_url`, `token` and the texts of `headers` and `oauth` take `${NAME}`. pqflow shows
  only the scheme and host of the URL, and never a token or a header.

**What it promises is less than for a database or a file**, because the rest is up to the server:

- Whether readers see the old file until a `put` is complete.
- A server may have taken some batches of a `post` when one fails, and the next run sends all of them
  again. So a row arrives **at least once**: update by a key, or drop the repeats.
- Every request has an `Idempotency-Key`, by which a server can tell a repeat. It is the same when the
  same rows of the same output are sent again, and another after every build. A view has no output, so
  its keys are new on every run.

Only a `2xx` answer is a success, except `207`: see [rows that the server refused](#rows-that-the-server-refused). After `429` and `503` pqflow tries three more times, after 1, 2 and
4 seconds or the seconds that `Retry-After` asks for; when those are more than 60, the publish fails.
Any other answer fails it at once. That includes a redirect, so a token never goes to another host. The
answer's text is not shown, except when the server refused rows.

Two models can't send to one URL, nor `put` to the URL of a source. Changing `url`, `method` or the
format publishes again without a build.

### Rows that the server refused
Some services take a request, refuse some of its rows, and still answer with a success. pqflow fails the publish when it can tell:

- **`207 Multi-Status`** means that each part has a result of its own, so it fails the publish.
- **`errors`** names where the answer lists the refused rows, as a JSON pointer. The publish fails if something is there, whatever
  the `2xx`, and a `207` with nothing in that place is a success. An empty list, object or text, `null`, `false` and `0` are nothing
  too. A wrong place is never an error, so try it once with a row that the service refuses.

```toml
[models.contacts]
publish = { type = "http", url = "${CONTACTS_URL}", method = "post", errors = "/errors" }
```

| Answer | Without `errors` | With `errors = "/errors"` |
|---|---|---|
| `207` and `{"errors": [{"message": "invalid email"}]}` | fails | fails |
| `207` and `{"errors": []}`, or JSON without `errors` | fails | success |
| `200` and `{"errors": [{"message": "invalid email"}]}` | success | fails |
| `200` without `errors` in it, or an empty answer | success | success |
| `200` and a text that isn't JSON | success | fails |
| `207` and no JSON | fails | fails |

The message has the first 300 characters of what the server wrote, as that says which rows it refused. **It can have values of
your rows**, which then are in the log and the results file too. The token, the headers and the parts of the URL are
replaced by `***`.

The next run sends the rows again, those that the server took too. A row that it always refuses fails every run: leave it out
in the model, or put it in [quarantine](testing.md#bad-rows-in-quarantine).

### Telling the server what was deleted
```toml
[models.customers]
unique_key = "customer_id"
delete_missing = true
publish = { type = "http", url = "https://api.example.com/customers", method = "post", delete_url = "https://api.example.com/customers/deleted" }
```

pqflow sends `delete_url` a `POST` with a JSON array of the keys, such as `[{"customer_id": 7}]`: at most `batch_rows` in
each, with the same `token`, `headers` or `oauth`, and an `Idempotency-Key`. They go **before** the rows, because a new row can
have a value of a deleted one that must be unique, such as an email address.

- **Which keys.** All that the server may have and the output doesn't, whatever removed them: `delete_when`,
  `delete_missing`, `--full-refresh`, a changed variable or a rollback. After a failed publish they are sent again, so
  answer `2xx` for a key that you don't have.
- **What is kept for this.** The keys that the server may have are in `<output_dir>/.published/`, a Parquet file for each
  model and `url` with only the columns of `unique_key`. Every publish compares it with the output: 5 million whole numbers
  take a few seconds and some 260 MB, or less with a [`memory_limit`](running.md#memory-limits), under which they go to
  temporary files. If the file is deleted, or `output_dir`, `url` or `unique_key` changes, the rows deleted by
  the next publish stay on the server.
- **Turning it on** sends all rows once. Rows that were deleted before, or in that run, stay on the server. Changing its address
  later sends nothing.
- **The address** must have the scheme, host and port of `url`, as the token goes there too, and no other model may use it.
- Between the two kinds of requests, readers can see the deletes without the new rows; if the rows fail, until the next run.

## Publishing to a Google Sheet
`publish` can also put a model's result in a tab of a Google Sheet:

```toml
[models.mart_daily_revenue]
publish = { type = "google_sheet", url = "${REPORT_SHEET_URL}", sheet = "Daily revenue" }
```

It needs a build with the `google-sheets` feature, which the release image has, and the
[service account](sources.md#google-sheets) that reads sheets. Share the spreadsheet with that account's
email address **as an editor**. When a model is published, and what happens when that fails, is the same
as for Postgres.

- **`sheet`** is the title of the tab. pqflow creates it on the first publish, and marks it with
  developer metadata that nobody sees. A tab without that mark, or of another model, fails the publish,
  so pqflow never overwrites what somebody typed. A `gid` in the URL means nothing here.
- **In one step.** The rows go to a hidden second tab first, `pqflow_staging_...`. One request, of which
  Google applies all or nothing, then copies them over the old ones. The tab itself stays, and so do
  its formats and the charts and formulas in other tabs that point to it. A run that is killed can leave
  the hidden tab; the next publish deletes it.
- **Everything in the tab is replaced**, and its size becomes that of the rows. Keep notes and formulas in
  other tabs.
- **Rows.** Every publish writes all the rows, also with `unique_key`, below a header with the names of
  the columns.
- **Values** are written as they are: a text that starts with `=` is no formula. Whole numbers above
  2^53, and decimals of more than 15 digits, are written as text, because a cell would round them; so
  are `NaN` and infinities. Dates and times are text, as `2026-01-02`; in a sheet, `DATEVALUE` makes a
  date of one. An empty text is an empty cell, as is `NULL`. Lists and structs fail the publish, naming
  the column ([`to_json`](models.md#json-in-a-column-of-text) makes a text of them), and so does a text of more than 50,000 characters.
- **Size.** Google allows 10 million cells in a spreadsheet, and for a moment the new rows are there twice.
  pqflow counts first and changes nothing when they don't fit. A view is therefore read twice, and fails
  if it gives another number of rows the second time.
- **Speed.** One request has about 2 MB. Google allows 60 a minute; after an answer that says so, pqflow
  waits and tries again for up to a minute.
- Two models can't publish to one tab, nor a model to one that a source names by its `sheet`. pqflow can't
  tell that for a source that names its tab by `gid`.
