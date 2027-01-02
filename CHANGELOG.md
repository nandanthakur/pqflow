# Changelog

What a user of pqflow notices, by release. [What stays the same between releases](docs/compatibility.md) says
what a new version may change.

A pull request that changes `src/` adds a line to "Next": what is different, not how it was done, with a link to
the page that describes it. The headings, in this order, are **Breaking**, **Deprecated**, **Added**, **Changed** and
**Fixed**. Under Breaking, say what to do about it, and name models that are built once more.

## Next

### Added
- `publish` writes a file for each value of a column when the name of the file has the column in braces:
  `path = "exports/{country}.csv"` ([A file for each value](docs/outputs.md#a-file-for-each-value))
- `newest_rows = { at_least = 0.5 }` in `[tests]` fails when the newest day of a table has too few rows
  ([A day with too few rows](docs/testing.md#a-day-with-too-few-rows))
- `keep_runs` in `pqflow.toml` keeps what the last runs and tests did, as the tables `pqflow.runs`, `pqflow.run_models` and
  `pqflow.run_tests` for `pqflow query` and SQL tests ([A history of runs](docs/running.md#a-history-of-runs))
- `description` and `owner` of a model, and `[columns.<table>]` with a `description` and `tags` such as `personal` for columns. The
  catalog shows them, and which other columns are made from a tagged one
  ([What a table and its columns mean](docs/metrics-and-catalog.md#what-a-table-and-its-columns-mean))
- `mask` in `[columns.<model>]` puts an expression in the place of a column's values, so that the output, its snapshots, a published
  copy and the models that read it don't have them ([Hide a column](docs/metrics-and-catalog.md#hide-a-column-mask))
- `PIVOT` and `UNPIVOT` in SQL ([Rows to columns](docs/models.md#rows-to-columns-pivot))
- `[functions]`: an expression with a name and arguments, which models, SQL tests, metrics and queries share
  ([Functions of the project](docs/models.md#functions-of-the-project))
- XML files as sources: `rows` is the path of the elements that are rows, and each column has its value `from` the row or
  what is around it ([XML](docs/sources.md#xml))
- `format` in the `columns` of a source, for dates and numbers such as `31.12.2026` and `1.234,56`
  ([Dates and numbers written in another way](docs/sources.md#dates-and-numbers-written-in-another-way))
- `skip_lines`, `leave_out_lines` and `uneven_lines` for CSV files with other lines around the table, totals in it, or lines that end early
  ([Lines that are no rows](docs/sources.md#lines-that-are-no-rows))
- `format = "fixed"` reads files whose columns are always at the same place of a line ([Fixed columns](docs/sources.md#fixed-columns))
- `files` of a source, a pattern for the names of the files in a folder, for those that don't end in `.csv` or are mixed with others
  ([Files with other names](docs/sources.md#files-with-other-names))
- `changed` in the `each` of a web API: with `keep = true`, a value is asked for again when another column of its source changes, such as the
  messages of a ticket when its `updated_at` does ([Ask again for what has changed](docs/sources.md#ask-again-for-what-has-changed))
- `unique_key` without `updated_at`, for a source that doesn't say when a row changed: a run compares the rows with the output, and adds
  the time of the change as `changed_at` ([Without a column that says when a row changed](docs/models.md#without-a-column-that-says-when-a-row-changed))
- `keep_history` can be a list of columns, so that only a change of one of these makes a new version. The others have their newest value
  in all versions ([A history of some columns](docs/models.md#a-history-of-some-columns))
- `publish` can be a list, to copy one model to several places. Each succeeds or fails by itself, and the next run sends the rows only
  to the one that failed ([Publishing to several places](docs/outputs.md#publishing-to-several-places))
- `hmac(text, 'name')` in SQL makes a pseudonym with a key that only the environment has. `[keys]` in `pqflow.toml` gives the key its
  name ([Pseudonyms](docs/models.md#pseudonyms))
- `to_json(value)` in SQL writes a list, a struct or any other value as text, so that it can go to a database, a sheet or a CSV file
  ([JSON in a column of text](docs/models.md#json-in-a-column-of-text))
- `unaccent(text)` and `jaro_winkler_similarity(a, b)` in SQL, to find the same name in two spellings
  ([The same name in two spellings](docs/models.md#the-same-name-in-two-spellings))
- `pqflow run --wait "10 minutes"` waits for another command that writes to the same `output_dir`, instead of failing at once. It then
  builds only what that one hasn't. `RunOptions::wait` does the same ([Wait for another run](docs/running.md#wait-for-another-run))
- `late` can be a number, such as `late=1000`, for an `updated_at` that is a whole number: a counter in a change log, whose rows
  can arrive out of order too ([Rows that arrive late](docs/models.md#rows-that-arrive-late-late))
- `parameter` of `paging` and `incremental` can be a place inside the body of a `POST`, such as `/variables/after`, so that a
  GraphQL API can be read page by page ([Web APIs](docs/sources.md#web-apis))

### Changed
- A model whose join needs more than the `memory_limit` is built once more with a join that sorts both sides and spills to disk,
  instead of failing at once ([Memory limits](docs/running.md#memory-limits))
- The `path` of a published file can have `{` and `}` only around a column, see above. So far they were part of the name
- `pqflow clean` also lists the tables that a model still in the project isn't published to any more, and drops them with
  `--yes --tables` ([What deleted models leave](docs/outputs.md#what-deleted-models-leave))
- An incremental model without a `unique_key` adds rows that came later with the same `updated_at` as its newest row. So far it left
  them out with a warning, which it still does when it can't tell which ones are new ([Rows that a run leaves out](docs/models.md#rows-that-a-run-leaves-out))
- A command that fails because another one has the `output_dir` ends with exit code 75 instead of 1, so that a scheduler can tell
  "try again later" from a failure that somebody has to look at ([Wait for another run](docs/running.md#wait-for-another-run))

### Fixed
- In a bucket, a name with a letter such as `ö` works for an `output_dir`, which failed with `nothing was written to ...`, and for a
  published file: the run said that it was published, but it was not in the bucket, only a `.<name>.staging` next to its place. Delete
  that one, and publish again with `pqflow run --full` ([Publishing to a file](docs/outputs.md#publishing-to-a-file))
- A run with `--defer` warns too when a renamed model that keeps a history starts empty, and names the old output in the other folder
  ([Try a change without building everything](docs/running.md#try-a-change-without-building-everything))

## 0.5.0

Try a change before production has it: see what a run would do and why, build only what differs, compare two outputs, or run on a few
days of data. Deleted and renamed models no longer leave anything behind without a word, and a change of a model builds less.

**Before you upgrade:** only a Rust program that reads events has to change something. Two other things can behave differently.
`run --test` now tests the sources first, so a check on a source that fails stops the models that read it. And a web API with `each`
puts the value wherever its `body` has the name of the column in braces.

No model is built again by the upgrade. To go back to 0.4.4, first remove what it doesn't know: `test_sources`, `sample_by`, `keep` in
`each`, `"widen"`, `numerator` and `denominator`, and the `columns` of a JSON source. The outputs and the state can stay, but
delete an `output_dir` of `--sample`: 0.4.4 can't tell that it is one.

### Breaking
- Rust: `Event::Building` has a new field, `reads`. A `match` that names its fields without `..` no longer compiles: write
  `Event::Building { model, .. }` ([Events](docs/library.md#events))

### Added
- `pqflow run --dry-run` shows what a run would do with each model, and why, without writing anything: `build  stg_orders  its SQL
  has changed`. The reasons are also in `why` of the results file and in the event `decided`, and `Project::plan` returns them. A
  model that an older pqflow built says only `its definition has changed` until a run has skipped or built it once
  ([See what a run would do](docs/running.md#see-what-a-run-would-do))
- A run warns when a model with `keep_history` or `full_refresh = false` starts empty while the output of a model that is gone is
  still there, as happens when it gets another name. `pqflow rename <old> <new>`, and `Project::rename`, give that output to the
  new name, with its snapshots and its rows in quarantine ([Renaming a model](docs/outputs.md#renaming-a-model))
- `pqflow clean` lists the outputs and published tables of models that were deleted. `--yes` deletes the files, and with `--tables`
  also drops the tables. `Project::leftovers` and `Project::clean` do the same, and a destination of your own can drop its tables with
  `target_of` and `drop_table` ([What deleted models leave](docs/outputs.md#what-deleted-models-leave))
- A JSON source can declare the types of its `columns`, as a CSV source can, so that long ids and amounts keep all their digits.
  Without it, a run warns of whole numbers of more than 64 bits, which it reads as `DOUBLE`
  ([The types of JSON columns](docs/sources.md#the-types-of-json-columns))
- `pqflow run --defer <output_dir>` tries a change without building everything: the models that are as they were when production built
  them are read from its `output_dir`, and only the others are built. `--no-publish` leaves the published tables alone. They are
  `defer` and `no_publish` in `RunOptions` ([Try a change](docs/running.md#try-a-change-without-building-everything))
- `pqflow diff <model> <output_dir>` shows how the output of a model differs from the one in another `output_dir`, such as that of
  production: the rows that only one has, those with other values for a model with a `unique_key`, and the columns. With `--exit-code` a
  difference is an error, for CI. `Project::diff` returns the same
  ([Compare with another output](docs/running.md#compare-with-another-output))
- `pqflow run --sample "3 days"` tries a project with the last days of its data, in an `output_dir` of its own. It publishes nothing, and
  a sample and whole outputs are never mixed. `sample_by` of a source names the column of its time, or is `false` to read it whole.
  It is `sample` in `RunOptions`
  ([Try a project with a few days of data](docs/running.md#try-a-project-with-a-few-days-of-data))
- `on_schema_change = "widen"` lets a column of an incremental model grow when no value changes by it, such as `BIGINT` to `DOUBLE` or
  `DECIMAL(5, 2)` to `DECIMAL(9, 2)`. It also adds new columns, as `append_new_columns` does
  ([Adding columns](docs/models.md#adding-columns-on_schema_change))
- `keep = true` in the `each` of a web API asks only for the values that an incremental model doesn't have yet, for a service that wants
  money for each request. The value can also be in the `body`, as `{id}`, where that text was sent as it is until now
  ([Ask for each value only once](docs/sources.md#ask-for-each-value-only-once))
- A metric can be the ratio of two others, each of its own table, with `numerator` and `denominator`
  ([The ratio of two metrics](docs/metrics-and-catalog.md#the-ratio-of-two-metrics))
- `pqflow run --openlineage <file or address>` tells a data catalogue such as Marquez or DataHub what each model reads and writes, its
  columns and what each of them is made of. A catalogue that can't be reached is a warning. It is `openlineage` in `RunOptions`. The
  event `building` now has the sources and models that the model `reads`
  ([Tell a data catalogue](docs/running.md#tell-a-data-catalogue))

### Changed
- `pqflow run --test` also runs the column checks of a source, and the SQL tests that read only sources, before the first model that
  reads it. When one fails, such as the check of its `columns` after a file came with a renamed one, no model that reads the source is
  built. A project whose checks on sources fail can therefore end with an error where it didn't before: `test_sources = false` leaves
  them to `pqflow test` as until now ([Test the sources first](docs/testing.md#test-the-sources-first))
- A change builds less. A model of which only comments or spaces have changed is up to date. When the SQL or the settings of a table
  have changed and its sources haven't, its readers are built only if its rows are others in the columns that they use, so a new
  column builds only what reads it. `run --dry-run` says `maybe` for them. A model that was built by an older pqflow is built as before, once
  ([When only a model's SQL has changed](docs/running.md#when-only-a-models-sql-has-changed))
- A run opens no source for a model that is up to date, so one with nothing to do no longer reads the start of each file of a CSV
  or JSON folder. A selected view is still planned every time, which opens what it reads
  ([Skipping up-to-date models](docs/running.md#skipping-up-to-date-models))
- All mistakes of a project are named at once, one for each model, metric and unit test, and not only the first
  ([Troubleshooting](docs/troubleshooting.md))

### Fixed
- Who was erased by `erase_when` can no longer be read in the bytes of a published DuckDB file. The file is written anew after such
  a run, with the tables of others in it, which needs room for a second copy
  ([Erasing a person](docs/models.md#erasing-a-person-erase_when))
- `TIMESTAMP '9999-12-31'`, the usual end of a row that is still valid, no longer fails. A time in the SQL that is too late for
  nanoseconds is read with microseconds; others keep their type
  ([Keeping the history of a row](docs/models.md#keeping-the-history-of-a-row-keep_history))
- A JSON file can start with a byte order mark, as Windows programs write it
  ([Files that aren't UTF-8](docs/sources.md#files-that-arent-utf-8)). `pqflow.toml` needs no `[sources]`. `accepted_values` takes
  whole numbers and booleans without quotes ([Data tests](docs/testing.md#data-tests))

## 0.4.4

**This release can stop a project that ran with 0.4.3**, although only the last number is raised, which
[otherwise](docs/compatibility.md#version-numbers) means that nothing breaks. What is under "Breaking" passed for a success before
while checks didn't run, rows were refused or numbers were too high. Read it, and the two entries under "Changed", before you
upgrade.

No model is built again by the upgrade. To go back to 0.4.3, first remove `timeout`, `errors`, `max_deleted`, `all_files` and
`full_refresh`, which it doesn't know. The outputs can stay. Without `full_refresh = false`, a `--full-refresh` rebuilds those
models too, and drops the rows that their source no longer has.

### Breaking
- **A key or a table at the top level of `pqflow.toml` that pqflow doesn't know is an error**, such as `[test.orders]` instead of
  `[tests.orders]`, whose checks never ran. Since 0.4.2 it gave a warning. Correct it, or remove it if it is yours. Checks that now
  run for the first time can fail ([Configuration](docs/configuration.md))
- **A source folder that is a Delta or Iceberg table is refused.** It was read with the rows that were changed or deleted, so the
  numbers were too high. Export the table to a folder of its own and read that, or set `all_files = true` if rows were only ever
  added to it. A model that is up to date isn't opened, so it can keep wrong numbers until its source changes: `pqflow run --full`
  finds it at once ([Delta and Iceberg tables](docs/sources.md#delta-and-iceberg-tables))
- **Publishing over HTTP fails when the server answers `207 Multi-Status`**, with the start of what it wrote. It means that parts of
  the request can have failed, and was taken for success. If the service always answers so, set `errors` to where its answer lists
  the refused rows ([Rows that the server refused](docs/outputs.md#rows-that-the-server-refused))

### Added
- `timeout = "5m"` on a connection, source or `publish` of Postgres, MySQL, ClickHouse, SQL Server or Oracle sets how long pqflow
  waits for the database: to connect, and then each time for the next rows. A model whose rows stop coming is built again
  ([Databases](docs/sources.md#databases))
- `errors = "/errors"` in `publish` over HTTP fails the publish when the answer lists refused rows in that place, also with a `200`
  ([Rows that the server refused](docs/outputs.md#rows-that-the-server-refused))
- `max_deleted = "20%"` on a model with `delete_missing`, `lookback` or `refresh` stops a run that would delete more, such as after a
  delivery that broke off. The output stays as it was. Without the setting there is no limit
  ([A limit for what a run deletes](docs/models.md#a-limit-for-what-a-run-deletes-max_deleted))
- `full_refresh = false` on an incremental model keeps its rows when the project is run with `--full-refresh` or a variable has a new
  value, for a source that deletes old rows. Such a run adds to the model and says so
  ([Keeping rows that the source forgets](docs/models.md#keeping-rows-that-the-source-forgets-full_refresh))
- `all_files = true` on a source reads a folder that is a Delta or Iceberg table as it is, with every file in it
  ([Delta and Iceberg tables](docs/sources.md#delta-and-iceberg-tables))

### Changed
- **A database that takes the connection and then never answers fails the run after 30 seconds** with `timed out`. Before, the run
  waited without end and kept the next one out. If yours needs longer to wake up, set `timeout`. Rows still have no limit unless you
  set one ([Databases](docs/sources.md#databases))
- **A `lookback` model whose SELECT has no rows at all fails** and keeps its output, as one with `delete_missing` does. Before, it
  lost every day of its window, and the run was green. If that is what you want, set `max_deleted = "100%"`
  ([Late-arriving data](docs/models.md#late-arriving-data-lookback))

## 0.4.3

No model is built again by the upgrade itself, so an output that lost rows or columns of a JSON source stays wrong until you
correct it: see the first entry under "Fixed". To go back to 0.4.2, nothing has to be removed, and the outputs can stay. But 0.4.2
finds the columns of a JSON source as before, so a model whose column became `DOUBLE` with 0.4.3 can fail there or lose the
decimals again.

### Added
- An incremental run that leaves out rows says so in a warning, with their number: rows whose `updated_at` is NULL, and, in a model
  that only appends, rows with the same `updated_at` as its newest one. It is also `rows_left_out` in the results file and the
  event `left_out`. The rows are left out as before ([Rows that a run leaves out](docs/models.md#rows-that-a-run-leaves-out))

### Changed
- Opening a large JSON file takes longer, as all of it is read for its columns: a run over 1 GB took 2.7 s instead of 0.5 s with one
  file, and 0.9 s with 8 ([Sources and formats](docs/sources.md#sources-and-formats))

### Fixed
- A JSON source lost what first appeared after row 1,000 of a file, without an error: `2.75` was read as `2` in a column that had
  only whole numbers before, and a new field wasn't a column. Now the columns come from all rows. **A column can become `DOUBLE`,
  and `SELECT *` can have more columns** ([Sources and formats](docs/sources.md#sources-and-formats)). To correct what was built before:
  - A table is corrected when its source changes, or at once with `pqflow run --full`.
  - An incremental model keeps its old rows as they are, also with `--full`. If its columns changed, it fails with `cannot append to
    its output`. `pqflow run --select <model> --full-refresh` builds it again from the source, so **rows that the source no longer has
    are lost**.
  - With `keep_history`, `--full-refresh` doesn't build it again. If it fails, cast the column to its old type to go on, or move the
    output away to start a new history.
  - A table in a database isn't changed to the new type, and the publish fails. Drop the table, and the next run creates it again.
- A person that `erase_when` erased could still be read in the bytes of a published SQLite file. Now deleted rows are
  overwritten, and the file is written anew when a key is erased. Of those erased before, the names go with the next erased key,
  or when you delete the file and run `pqflow run --full`. **A DuckDB file can still have them**: delete it before the run
  that erases ([Erasing a person](docs/models.md#erasing-a-person-erase_when))
- A run took seconds before it started in a project with many sources and models, most of all in a deep folder, also with nothing
  to do: 200 of each took 2 seconds. A source folder with very many files still takes long to open
- The error about `unique_key="day, sku"`, which is one column of that name, says how to write two. The documentation had it wrong
  ([A day per run](docs/models.md#a-day-per-run-on_vars_change))

## 0.4.2

No model is built again after the upgrade, except once those with a source folder that also has files that aren't read,
and those that use the time (the fourth and the second entry under "Fixed"). To go back to 0.4.1, first move all models
and SQL tests out of their subfolders and remove `tags`, the `columns` of CSV sources, the web API sources with `each`,
`file_name`, `encoding`, `late`, `erase_when`, `on_vars_change`, `replace`, `max_quarantined`, each `severity =
"quarantine"`, and `oauth` and `together` in `publish`: 0.4.1 refuses all of them. It ignores `exact_decimals` without a
warning, so cast the numbers first. The outputs can stay.

### Deprecated
- A key or a table at the top level of `pqflow.toml` that pqflow doesn't know, such as `[test.orders]` instead of
  `[tests.orders]`, was ignored without a word, so its checks never ran. Now a warning names it and the nearest known one.
  **A later version will refuse it**: correct it, or remove it if it is yours ([Configuration](docs/configuration.md))

### Added
- CSV and JSON files that aren't UTF-8 can be read: `encoding = "latin-1"`, `"windows-1252"` or `"utf-16"`
  ([Files that aren't UTF-8](docs/sources.md#files-that-arent-utf-8))
- A JSON source can be one array, `[{...}, {...}]`, and not only a line for each object. Until now it failed with "Expected
  JSON record to be an object" ([Sources and formats](docs/sources.md#sources-and-formats))
- A source can have a column with the file that each row comes from: `file_name = "file"` gives `berlin.csv`, or
  `hamburg/monday.csv` for a file in a subfolder ([The file of each row](docs/sources.md#the-file-of-each-row))
- SQL can look into JSON in a column of text: `variants->0->>'sku'` as in Postgres, `json_items` for the items of a list and
  `is_json` ([JSON in a column of text](docs/models.md#json-in-a-column-of-text))
- A CSV source can declare the types of its columns: `columns = { postcode = "text" }` keeps the zeros of `00123`, which was
  always read as `123`. Columns that aren't named are guessed as before
  ([The types of CSV columns](docs/sources.md#the-types-of-csv-columns))
- `publish = { type = "http" }` can log in with `oauth`, as a web API source can: pqflow gets a token when it publishes, and a
  new one when it runs out ([Publishing over HTTP](docs/outputs.md#publishing-over-http))
- `run --keep-going` builds all it can after a failure: a source that is down or a model that fails holds back only the models
  that read it. The run still ends with an error, which names all that failed
  ([When something fails](docs/running.md#when-something-fails))
- A web API can be read for each row of another source, such as the messages of every ticket:
  `each = { source = "tickets", column = "id" }` with `{id}` in the address
  ([A request for each row of another source](docs/sources.md#a-request-for-each-row-of-another-source)). A source of
  another program can do the same with `reads_source` ([Your own sources and destinations](docs/connectors.md#a-source))
- Models and SQL tests can be in subfolders of `models/` and `data_tests/`. The folder isn't part of the name, so moving a
  file builds nothing again. The catalog has the file of each in the new `path` ([Folders](docs/models.md#folders))
- `run` and `test` can pick a group of models: `--select tag:hourly` those with the new setting `tags`, and
  `--select path:staging` those in a folder. `+` on either side works as for one model. A changed tag builds nothing again
  ([Run part of the graph](docs/running.md#run-part-of-the-graph), [Tags](docs/models.md#tags))
- `publish` can have the type `adbc`, to publish through an ADBC driver. So far only PostgreSQL's is tested, and others
  are refused ([Publishing through ADBC](docs/outputs.md#publishing-through-adbc))
- `exact_decimals = true` in `pqflow.toml` calculates a `DECIMAL` with a number such as `1.19` exactly. Without it the result
  is a `DOUBLE`, as before, and some amounts get another cent when they are rounded. Turning it on builds every table once
  ([Exact amounts](docs/models.md#exact-amounts))
- `late = "7 days"` on a model with `unique_key` also reads the rows from a week before its newest one. Without it, a change
  that arrives after a newer one is missed, and a history with `keep_history` stays wrong. Models that don't set it work as
  before ([Rows that arrive late](docs/models.md#rows-that-arrive-late-late))
- `erase_when = "is_erased"` on a model with `unique_key` forgets a person: the output loses every row of the key, also with
  `keep_history`, the snapshots that have it are deleted, and the published copy is written again
  ([Erasing a person](docs/models.md#erasing-a-person-erase_when))
- `on_vars_change = "append"` on an incremental model adds rows when a variable has a new value, such as the date of the run,
  instead of rebuilding the output without the days before ([A day per run](docs/models.md#a-day-per-run-on_vars_change))
- `replace = "after_tests"` on a model has `run --test` test its new output before it replaces the old one. If it fails, the
  Parquet files stay as they were ([Test before replacing](docs/testing.md#test-before-replacing-replace))
- `publish` can have `together = "<name>"`: the models with the same name are published to one database in one transaction, so
  readers never see new orders with old lines, also not after a failure. For `postgres`, `mysql`, `sqlite`, `duckdb`, `mssql`
  and `oracle` ([Publishing several tables together](docs/outputs.md#publishing-several-tables-together))
- `keep_snapshots`, `pqflow rollback` and `query --as-of` work with an `output_dir` in object storage, where a run with
  `keep_snapshots` was refused. The store copies the old output before it is replaced
  ([Snapshots and rollback](docs/outputs.md#snapshots-and-rollback))
- A check can have `severity = "quarantine"`: `pqflow run` then leaves the rows that fail it out of the output, and keeps them in a
  file of their own that `pqflow query` reads as `quarantine.<model>`. The model setting `max_quarantined` limits how many. A model
  with `unique_key` keeps the last good version of a row whose new one is bad, and `erase_when` erases a person there too
  ([Bad rows in quarantine](docs/testing.md#bad-rows-in-quarantine))

### Changed
- A run downloads only new and changed files of a CSV, JSON or Arrow folder in remote storage to find its columns, and none
  when nothing is new. Before, every run downloaded each file for that, and those of a CSV folder twice. What it found is
  in the new folder `.columns` of `output_dir`, which can be deleted at any time
  ([Files whose columns differ](docs/sources.md#files-whose-columns-differ))
- A filter on the column that `file_name` adds opens only the files whose name can match, where every file was read. With
  that column as `updated_at` an incremental model reads only the new files of a folder, and with `lookback` on a day in the name only
  those of the last days ([Only the new files of a folder](docs/models.md#only-the-new-files-of-a-folder))
- `run --test` no longer holds a model back for a test that also reads a model that the run left out: one that failed or
  wasn't built, or one that isn't selected and may be out of date. The test isn't run, or its failure is a warning, and **the
  model is published**. Other tests decide as before
  ([Tests that compare models of different days](docs/testing.md#tests-that-compare-models-of-different-days))
- A link in `models/` or `data_tests/` to a folder with `.sql` files gives a warning, as they aren't read
  ([Folders](docs/models.md#folders))
- `pqflow test` prints `no tests defined` instead of `all 0 tests passed` when a project has none. It still exits with 0
  ([Data tests](docs/testing.md#data-tests))
- The warning about an incremental model whose SQL changed says that `--full-refresh` and `--include-frozen` rebuild it from
  what the source still has. Rows that are gone there are dropped ([Incremental models](docs/models.md#incremental-models))
- A run warns when a new value of a variable rebuilds an incremental model that has rows, and names both. The results file has
  the warning too ([A day per run](docs/models.md#a-day-per-run-on_vars_change))

### Fixed
- A mistake in the syntax of a line of `pqflow.toml` with a `client_secret`, a `refresh_token` or a `password` showed the line,
  and so the secret. Now the error has only its number, as it had for tokens. One of `oauth` that is written in the file, not
  in an environment variable, gives a warning ([Configuration](docs/configuration.md#environment-variables))
- A model that uses `now()` or `current_date` was skipped while its sources stayed the same, so an invoice that became
  overdue overnight was missing. Now one with `now()` is built on **every run**, with what reads it, and one with
  `current_date` on the first run of each day. A column that is just `now()`, such as `now() AS loaded_at`, builds nothing
  again in the outermost `SELECT` of a table, but does in a view or a `WITH`: move it out if such a model needn't be built
  each time ([Models that ask for the time](docs/running.md#models-that-ask-for-the-time))
- A source that is a folder left out the files in its subfolders without a word, except where the columns of CSV files
  differed. Now it reads them, in every format. **This can add rows.** A model that is up to date gets them when its source
  changes; to have them at once, run `pqflow run --full`. An incremental model needs `--full-refresh`, which drops rows that
  the source no longer has. Subfolders whose name starts with `.` or `_` are left out, now also for Excel
  ([Subfolders](docs/sources.md#subfolders))
- A file that a source folder doesn't read, such as `.DS_Store` or `notes.txt`, made the source fresh and its models build
  again, also in watch mode. Now only the files that are read count. **`freshness` can fail where it passed**, also where a
  program touches a marker such as `_SUCCESS` each time it ran, as that isn't read ([Data tests](docs/testing.md#data-tests))
- `run --watch` printed a warning about the project, such as one about a password written in `pqflow.toml`, every second. Now
  it does so only when it builds ([Watch mode](docs/running.md#watch-mode))
- A model whose SELECT ends with `ORDER BY` was often written with its rows out of order when it had a column of text,
  binary or timestamps in seconds. Build such a model again with `run --full` to correct its file
  ([Sorted outputs](docs/outputs.md#sorted-outputs-sort_by))

## 0.4.1

Only the models that the second entry under "Breaking" names are built again after the upgrade. The first entry there can
break a project with a table `[connections]` of its own, although only the last number of the version is higher.

To go back to 0.4.0, first remove the settings that came with 0.4.1. 0.4.0 refuses to run a model that has one of the new
settings, but ignores `remote_lock` without a warning. Copy the output of a model with `keep_history` before that: without
the setting, 0.4.0 builds it anew, and the older versions are lost.

### Breaking
- A table `[connections]` in `pqflow.toml` has a meaning now. It was ignored, so a project that has one for something else
  gets an error: rename it
- A model that reads a view whose name has a capital letter is built once more if the view reads a source or a table. It
  wasn't built again so far when those changed. There is nothing to do ([Names](docs/models.md#names))

### Added
- A database can have a name: write its `type` and `connection` once in `[connections]`, and `connection = "<name>"`
  in the sources and the `publish` that use it. Everything that worked before still does ([Connections](docs/configuration.md#connections))
- A model whose database hangs up while its rows are read is built again, up to three more times after 1, 4 and 10
  seconds, instead of failing at once. This holds for Postgres, MySQL, ClickHouse, SQL Server, Oracle and MongoDB
  ([Databases](docs/sources.md#databases))
- A model with `unique_key` can drop the rows that were deleted in the source: `delete_when = "deleted_at IS NOT NULL"` for a
  source that marks them, and `delete_missing = true` for one that removes them. The catalog has both in the settings of
  each model ([Removing deleted rows](docs/models.md#removing-deleted-rows))
- An incremental model that only appends sends a database only its new rows when it is published, not all of them. This holds
  for Postgres, MySQL, SQLite, DuckDB, SQL Server and Oracle, and for ClickHouse and MongoDB as said below. A
  connector of your own finds them in the new `Rows::appended` ([Publishing to Postgres](docs/outputs.md#publishing-to-postgres))
- `keep_history = true` keeps every version of a row in a model with `unique_key`, and adds `valid_from` and `valid_to` (a
  slowly changing dimension of type 2). `--full-refresh` doesn't rebuild such an output
  ([Keeping the history of a row](docs/models.md#keeping-the-history-of-a-row-keep_history))
- Publishing to ClickHouse and MongoDB sends only the rows that a run added or changed, also for a model with `unique_key`;
  the server copies the others. In ClickHouse, a model with `unique_key` needs the grant `ALTER DELETE` for this, and
  sends all rows without it ([Publishing to ClickHouse and MongoDB](docs/outputs.md#publishing-to-clickhouse-and-mongodb))
- A model that removes deleted rows or keeps the history of a row sends a database only what changed too, with the keys of
  the rows to delete. It sent all rows. A connector of your own gets those keys in the new `Rows::deleted` once its new method
  `deletes()` returns `true` ([Publishing to Postgres](docs/outputs.md#publishing-to-postgres), [A destination](docs/connectors.md#a-destination))
- `only_new = true` for publishing over HTTP with `method = "post"` sends only the rows that a run added to a model that
  only appends. Without it, all rows are sent each time, as before. A destination of your own can ask for the same with the new
  method `only_new()` ([Publishing over HTTP](docs/outputs.md#publishing-over-http))
- `delete_url` for publishing over HTTP with `method = "post"` gets the keys of deleted rows, and the model sends only its
  changed rows with them. A key arrives also when a publish failed in between. A destination of your own can have the same
  with the new method `deletes_apart()` ([Telling the server what was deleted](docs/outputs.md#telling-the-server-what-was-deleted))
- Checks for a range of values, a pattern, and the columns and types that a table should have
  ([Ranges and patterns](docs/testing.md#ranges-and-patterns), [Expected columns](docs/testing.md#expected-columns)).
  In the catalog, the entry of the expected columns has `null` as its `column`
- `freshness` for databases, web APIs, Google Sheets and connectors of your own:
  `freshness = { column = "updated_at", within = "24h" }` looks for a new enough row
  ([Freshness of databases, web APIs and sheets](docs/testing.md#freshness-of-databases-web-apis-and-sheets))
- `remote_lock = true` locks a remote `output_dir` while `run` or `compact` writes to it, so that a second one fails
  before it changes anything ([Locking a remote output_dir](docs/outputs.md#locking-a-remote-output_dir))
- An incremental model can ask a web API for its new rows only: `incremental = { column = "updated_at", parameter = "since" }`
  in the source ([Only the new rows of a web API](docs/sources.md#only-the-new-rows-of-a-web-api))
- pqflow can log in to a web API with OAuth: `oauth` in the source gets the token, with a client's own login or a refresh
  token ([OAuth](docs/sources.md#logging-in-with-oauth))

### Fixed
- A column check works on a model or source whose name has a capital letter, such as `Top`, also as the target of
  `relationships`. It failed with `table 'datafusion.public.Top' not found` ([Data tests](docs/testing.md#data-tests))
- `pqflow metric` and `pqflow compile --substrait` work on such a name too. They failed with the same message
  ([Metrics](docs/metrics-and-catalog.md#metrics), [compile](docs/metrics-and-catalog.md#compile))
- A model can read a model or source whose name has a capital letter: `FROM Top` is known to read `Top`, so it is built
  after it and again when it changes. It failed with `table 'datafusion.public.top' not found`. `run --test` and
  `test --select` left out a SQL test that reads such a model, and `query` didn't find such a source ([Names](docs/models.md#names))

## 0.4.0

Models are not built again after the upgrade. Going back to 0.3.0 takes nothing either, unless you then change a variable
that an incremental model uses: 0.3.0 doesn't know the value that 0.4.0 built it with, so run that model with `--full-refresh`.

### Breaking
- A release no longer has the program for macOS, which 0.3.0 had. Use the image, or build it from the source
  ([Without a container](docs/deploying.md#without-a-container))

### Added
- A web API that answers with JSON can be a source: `type = "http_api"`, with a login, six ways to ask for the next page, and
  columns with types ([Web APIs](docs/sources.md#web-apis)). For GitHub, HubSpot, Jira, Notion and Stripe `service` sets
  most of it ([Known services](docs/sources.md#known-services))
- Any database with an ADBC driver can be a source: `type = "adbc"`, for Snowflake, BigQuery, Redshift, Databricks and
  others. You install the driver, and the Cargo feature `adbc` is off by default ([ADBC](docs/sources.md#adbc))
- Rust: a connector can be tested without a project, with `Settings::from_toml`, `Opening::new` and `Rows::new`, and
  `examples/connector.rs` is one to start from. `connector::testing` checks what a correct one does ([Testing a connector](docs/connectors.md#testing-a-connector))
- Rust: `connector::sql` has the quoting, the filters and the hiding of a login that pqflow's own databases use
  ([Asking a server for less](docs/connectors.md#asking-a-server-for-less))

### Changed
- A model starts as soon as the models it reads are done, so a slow model only holds up what reads it. Tests of
  `run --test` and publishes run next to the builds. With a `memory_limit` a model shares it with all that can run at
  the same time, which can be more than before; fewer `--jobs` or a limit of its own gives it more
  ([Parallel runs](docs/running.md#parallel-runs))
- A command opens and measures up to eight sources at the same time, and reads the files of a folder's columns the
  same way, so a project with many remote sources starts sooner. A run measures each source once, however many models
  read it. In Rust, `Source::open` may be called for several sources at once
  ([Your own sources and destinations](docs/connectors.md))
- The released program is almost a third smaller, about 170 MB instead of 240, because it has no symbols. A
  crash still names the file and the line, but a full backtrace no longer names the functions
  ([Deploying](docs/deploying.md#without-a-container))

### Fixed
- `SELECT count(*)` on a SQLite source works. It failed with an internal error of DataFusion
  ([Databases](docs/sources.md#databases))
- An incremental model is rebuilt whole when a variable it uses has a new value, also after a run in which it failed, and
  also when it reads a database, a Google Sheet or an `https://` file. It kept the rows of the old value and added those
  of the new one ([Variables](docs/models.md#variables))

## 0.3.0

Models are not built again after the upgrade, and going back to 0.2.0 takes nothing.

### Breaking
- Rust: `ModelResult` and `Results` have a new field and can no longer be written out with all their fields, so
  the next new field breaks nothing. Take a `ModelResult` from a report, and make `Results` with `Results::run` or
  `Results::test`

### Added
- An error has a kind, so that a program can decide whether to try again, tell the author or tell the owner of the
  data: `Failed::kind`, `pqflow::kind` and `ErrorKind` in Rust ([Errors](docs/library.md#errors)), and `error_kind` in
  the [results file](docs/running.md#results-file)
- `run`, `test` and `compact` take `--events <file>` and write a line of JSON for each thing that happens, while it
  happens ([Follow a run from a program](docs/running.md#follow-a-run-from-a-program)). In Rust there are two new
  events, `Event::Building` and `Event::ModelFailed`, and `event::to_json`
- Rust: a project can be loaded from text instead of files, with `config`, `model` and `data_test` of the `Loader`
  ([A project without files](docs/library.md#a-project-without-files))
- Each release has the program for Linux (amd64 and arm64) and for macOS on Apple silicon, and the image runs on
  arm64 machines too ([Without a container](docs/deploying.md#without-a-container))

### Fixed
- The columns of a JSON source have the same order in every build. With the feature `substrait` they
  were in the order of the file, so `SELECT *` gave another table than without it
  ([Sources](docs/sources.md))
- A folder in S3, Google Cloud Storage or Azure can be a source when its files are JSON, or CSV or Arrow files with the
  same columns. The run failed with "does not match the expected extension" ([Sources](docs/sources.md))

## 0.2.0

Databases, spreadsheets and web services as sources and destinations, tests during the run, and the Rust library:
[the notes of the release](https://github.com/nandanthakur/pqflow/releases/tag/v0.2.0), with what to do when you
upgrade from 0.1.0.

## 0.1.0

The first release: [its notes](https://github.com/nandanthakur/pqflow/releases/tag/v0.1.0).
