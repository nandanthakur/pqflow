# Troubleshooting

**``source 'orders' not found at ./data/orders.parquet (try `pqflow gen-data` first)``**
The sample data isn't generated yet. Run `pqflow gen-data`, or point `[sources]` at your
own files. Only a command that [reads the source](sources.md#which-sources-a-command-opens)
needs it.

**`model 'x' reads 'y', which is not selected and has not been built; try --select +x`.**
You selected a model whose input has never been built. Add `+` in front of the selector
to build the inputs too.

**`no model has the tag 'x'`** and **`no model is in models/x/`.** The group in `--select` has no models. Capital letters
matter in a tag, and a path starts below `models/`: `path:staging`, not `path:models/staging`.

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

**`the server sent the same page again, so it doesn't understand what asks for the next one`.** A
[web API](sources.md#web-apis) ignored the `parameter` of `paging`, or it has another name. Look it up in the
documentation of the service. For a service that signals the end in the answer, set `more` too.

**`the answer has no rows at /data`** (or `the answer is an object, not a list of rows`). `rows` doesn't lead to
the list of rows in what the web API answers. Some services answer a wrong login or a wrong filter like this, with
a 200, so look at an answer with `curl` first.

**`freshness` fails with `server gave no date at https://...`.** The server's response has no
`Last-Modified` header, so pqflow can't tell how old the file is. Remove `freshness` from
that source, or have the server send the header.

**`model 'x' cannot append to its output: column 'ts' changed type from Timestamp(s) to
Timestamp(ms)`.** The output was written before pqflow stored timestamps in milliseconds. Run
`pqflow compact x` to convert it without losing rows, then run again
([column types](outputs.md#column-types-other-tools-can-read)).

**A directory source returns no rows.** A directory reads only files ending in its format's
extension (`.parquet`, `.csv`, `.json` or `.arrow`). Rename the files, or point the source at
one file.

**A directory source misses some files.** Files in a subfolder whose name starts with `.` or `_` are left out
([Subfolders](sources.md#subfolders)). Up to version 0.4.1, so were most files in other subfolders: run
`pqflow run --full` once. An incremental model needs `--full-refresh`, which drops rows that the source no longer has and leaves models with
[`full_refresh = false`](models.md#keeping-rows-that-the-source-forgets-full_refresh) alone.

**`source 'x' column 'c' is Int64 in <folder>/a.csv but Utf8 in <folder>/b.csv`.** Files in one
source folder give a column types that can't be combined
([files whose columns differ](sources.md#files-whose-columns-differ)). Fix the value that made the second
file's column text, or, for CSV, [declare the column](sources.md#the-types-of-csv-columns) as `text`. A repeated CSV header name, or a
`has_header = false` file with a different column count, also fails naming the file.

**`Error while parsing value 'N/A' as type 'Int64' for column 1 at line 1201`.** A value of a CSV file doesn't fit the type of
its column, which is guessed from the first 1,000 rows if you don't declare it. Columns count from 0. Declare the column as `text`
and use `TRY_CAST` in the model ([the types of CSV columns](sources.md#the-types-of-csv-columns)).

**`source 'x' has no column 'c' to give a type to; its columns are ...`.** `columns` names a column that no file has. Write it as
the header does, or as the objects of a JSON file do, with its capital letters.

**`source 'x' column 'c' has whole numbers of more than 64 bits, which are read as DOUBLE and lose digits`.** A warning for a JSON
file. Declare the column as `decimal(38, 0)` to keep them all. `source 'x' column 'c' is declared bigint, but has numbers with decimals`
and the like are errors, as the type would change the values ([the types of JSON columns](sources.md#the-types-of-json-columns)).

**`there is more after the end of the JSON array`**, or `the JSON array has no end; the file may be cut off`. A JSON file that
starts with `[` must be one whole array. Two exports in one file belong in two files of a folder. Else export the file again.

**`source 'x' has files of two kinds: ... is one JSON array, and ... has a line for each row`.** Put the arrays in a folder and a
source of their own.

**`invalid utf-8`**, or `Encountered non UTF-8 data`, for a CSV or JSON source. The file is written in another encoding, often
Windows-1252. Set [`encoding`](sources.md#files-that-arent-utf-8) on the source.

**A CSV source's columns are `column_1`, `column_2`.** The first line was read as data. Either
the file has no header line (set `has_header = false` to say so), or the header is missing.

**`source 'x': has_header only applies to csv and excel sources, but this one is parquet`** (or
`delimiter ... csv sources`, `sheet ... excel sources`). Remove the key, or set `format` if the
file's name doesn't say what it is. A `delimiter` must be one ASCII character.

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

**`model 'x' has partition_by 'day#1', but a partition column's name can't contain '#'`.**
Rename the column, as in `SELECT ... AS day_1`. Older versions wrote such a model and then
read it as empty, so rebuild it once with `pqflow run --full-refresh` (a `refresh` model:
delete its output).

**Revenue prints float noise like `1234.5699999`.** Your `data/` was generated by an older
pqflow that wrote `amount` as a float. Run `pqflow gen-data` again.

**An amount is one cent off, or prints like `2.9749999999999996`.** It was multiplied with a number such as `1.19`,
which is a `DOUBLE`. Cast the number: `amount * CAST(1.19 AS DECIMAL(4, 2))`, or set `exact_decimals = true`
([Exact amounts](models.md#exact-amounts)).

**`source 'orders' (...) overlaps output_dir (...)`.** `output_dir` or a model's output
would land on (or inside) a source, so pqflow refused to start and wrote nothing. Point
`output_dir` somewhere else, or move the source.

**`output_dir '...' has a sample of 3 days`**, or `has outputs that are no sample`. A [sample](running.md#try-a-project-with-a-few-days-of-data)
and whole outputs aren't mixed. Set `output_dir` to another folder for one of them, or delete the one with the sample.

**`--defer ...: there is no run state in ...`.** No run has built anything in that folder, or its name is wrong. It has to be the
`output_dir` of the other run, with its `.pqflow-state.toml`
([Try a change](running.md#try-a-change-without-building-everything)).

**`model 'x' starts empty, but the output of 'y' is still there`.** A warning for a model that keeps rows its source may no longer
have. If `x` is the new name of `y`, run `pqflow rename y x` [before the next run](outputs.md#renaming-a-model).

**`the rename of '…' to '…' was not finished`.** `pqflow rename` was killed, and the rows are still in two places. Run the
command that the message names; it [goes on where it stopped](outputs.md#renaming-a-model).

**Several errors at once.** A project with mistakes in several models names the first of each, a line for each model, so fix
them all before the next run. A table or column that isn't there is only found when the SQL is planned: a run stops at the first
one, and [`pqflow compile`](metrics-and-catalog.md#compile) names them all.

**`model 'x' has a time outside the years 1678 to 2261 beside one with nanoseconds`.** Such as `9999-12-31` in a `coalesce` or a
`CASE` with a column of nanoseconds, which `CAST(... AS TIMESTAMP)` gives. Write `CAST(... AS TIMESTAMP(6))` around the
column ([more](models.md#keeping-the-history-of-a-row-keep_history)).

**`.pqflow-state.toml cannot be used`.** The run state is damaged or from another pqflow
version. Run `pqflow run --full` once.

**`output_dir s3://... is locked: another pqflow command is using it`.** Another run or compaction holds the
[lock](outputs.md#locking-a-remote-output_dir) that `remote_lock` turns on. Wait for it, which `pqflow run --wait "10 minutes"` does. If it was killed, the lock
expires two minutes later, and the next command takes it over. There is nothing to delete.

**`remote_lock needs a store with conditional writes`.** Something set `AWS_CONDITIONAL_PUT=disabled`,
or the server can't do them. It then can't have the lock: remove `remote_lock` and keep runs apart with the scheduler.

**A model says `up to date` but you expected a rebuild**, or the other way round. [`pqflow run --dry-run`](running.md#see-what-a-run-would-do)
gives the reason for each model. Only file times and sizes are
compared, and whether the SQL [asks for the time](running.md#models-that-ask-for-the-time). Run `pqflow run --full`, or
`--select` the model with `--full`.

**``model 'x' has not been built; run `pqflow run` first``** (from `pqflow compact`). There
is nothing to compact yet. Build the model first.

**`unknown metric 'x'; known metrics: ...`.** Check the name under `[metrics.<name>]` in
`pqflow.toml`. `--by` values must be listed in that metric's `dimensions`.

**`model 'x' cannot append to its output: ...`.** The new rows' columns don't match the
existing output. Run `pqflow run --full-refresh` (a `refresh` model: delete its output),
or set `on_schema_change = "append_new_columns"` if the change only adds columns. With `"widen"` a type
can also [grow](models.md#adding-columns-on_schema_change), such as `BIGINT` to `DOUBLE`.

**`model 'x' exceeded its memory_limit of ...`.** An operator that can't spill, or a sort with too
little memory to merge what it spilled, hit the limit. A join was [tried in two ways](running.md#memory-limits) by then. Raise
`memory_limit`, or reshape the SQL to join less at once.
If the error names `ParquetSink` and the model has `partition_by`, the write hit it: every
open partition buffers a row group. Set a smaller
[`max_row_group_size`](outputs.md#parquet-write-options), such as `10000`; the files get slightly
larger (about 3% in one test with 90 partitions). The model keeps its previous output.

**`model 'x' has no snapshots to roll back to`.** `keep_snapshots` was 0 when the output
was last replaced, so nothing was kept. Set it before the run you may want to undo.

**`no model has a snapshot for run id '...'`** (from `query --as-of`). Run ids are printed
by `pqflow run`; old ones are pruned once more than `keep_snapshots` exist.

**`the snapshot ... of model 'x' can't be used: ... is missing`.** Something other than pqflow deleted an object of this
snapshot in the bucket, such as a lifecycle rule. Bring the object back from the bucket's versions, or delete the
snapshot's folder, so that `rollback` takes the one before.

**`warning: [models].order is ignored`.** Run order is now worked out from the SQL.
Delete the old `[models] order = [...]` line.

**`--full-refresh can't rebuild model 'x', which sets full_refresh = false`.** The model keeps rows that its source may not have
any more. Run without `--full-refresh` to add the new ones. To rebuild it all the same, take the setting out for that run
([Keeping rows that the source forgets](models.md#keeping-rows-that-the-source-forgets-full_refresh)).

**`unknown key 'x'`.** Nothing reads that key or table at the top level of `pqflow.toml`, so what is under it would have no
effect: checks under `[test.orders]` would never run. Correct the name, or remove it if it is yours. Until 0.4.3 this was a
warning. If the key is one of the documentation, this pqflow is older than the key
([Configuration](configuration.md)).

**`Schema contains qualified field name x.y and unqualified field name y which would be ambiguous`.** Often from a `UNION`
whose second part has a value without a name, such as `0`. Name the columns of every part
([Names in a UNION](models.md#names-in-a-union)).
