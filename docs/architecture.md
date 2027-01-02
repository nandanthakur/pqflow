# Architecture

How pqflow is put together, and where new code goes. How a single module works is in the `//!`
comment at its top (`dev/run exec cargo doc --no-deps --document-private-items`); this page is the map.

## What happens in a run

1. `interface/project.rs` or `main.rs` asks `engine/load.rs` for the project: `pqflow.toml`, the
   models, their order, their settings, and every check that needs no data.
2. `engine/runner.rs` takes the lock of the output folder, opens the sources that the selected models
   read, and reads the state of the last run.
3. `engine/runner/run_loop.rs` starts each model as soon as the models it reads are done, up to
   `--jobs` at a time. A model whose SQL, settings and inputs are unchanged is skipped.
4. `outputs/` writes a model's rows to a staging file and then puts it in place, so a reader sees the
   old rows or the new ones and never a part.
5. The state is saved after each result; a remote one when the next models start and when a stage
   is done, as each save is a request. A run that is killed loses at most what came after that.
6. Tests (`run --test`) and publishing of a model come after its result, next to the builds of others. The tests of a source come before the models that read it.

## Where new code goes

| To add | Change |
|---|---|
| a command | `main.rs` for its arguments, a method in `interface/project.rs`, the work in `engine/` or, if it changes nothing, `describe/` |
| a model setting | the list in `project/config/models.rs`, its meaning in `project/settings.rs`, and the table in [Configuration](configuration.md). The compiler asks whether it is part of the fingerprint |
| a key of `pqflow.toml` | the module of its table in `project/config/` |
| a database to read | a module in `connectors/databases/` with its `Database` and its `read.rs`, its line in `with_databases` of `connectors/databases.rs`, its feature in `Cargo.toml` and in `dev/compose.yml` |
| a database to publish to | the same module: the `WRITE` of its `Database`, and its `write.rs` |
| another type of source or destination | a file in `connectors/` and its line in `connectors/built_in.rs` |
| an encoding of text | `project/config/sources/encoding.rs` |
| a file format | `project/config/sources/file_format.rs`, `inputs/sources.rs` to read it, `connectors/encoded_file.rs` to publish it |
| a kind of remote storage | `storage/location.rs` |
| a line that `pqflow` prints | an `Event` in `events/event.rs`, its text in `events/report.rs` and its JSON in `events/json.rs` |
| something two layers need | the lower of the two, or one below both |

A program can add its own types of source and destination without changing pqflow:
[Your own sources and destinations](connectors.md).

## The layers

`src/` is in layers, listed here from the lowest. A module imports its own layer and earlier ones,
never a later one, and the modules of a layer don't import each other in a loop.
`inputs/` and `connectors/` don't import each other either: the traits in `project/connector.rs` are
between them, and `engine/load.rs` alone names pqflow's own types. `tests/it/layers.rs` and
`tests/it/structure.rs` check this. In `src/` write the layer in the path (`crate::storage::location`):
`lib.rs` has the public names, which `main.rs` uses alone, and `internals`, which only `tests/` may use.

`util/` — knows nothing of configs, models or files:
- `sql.rs` — quoting and placeholders; `filters.rs` — the filters of a query as conditions that a server can run; `connection_text.rs` — passwords written in a connection, and errors without a login; `expand.rs` — `${NAME}` in config values; `column_types.rs` — types as compared, as written and as a project names them; `declared_types.rs` — the types that `columns` can give a source that has none of its own, and a CSV or JSON file; `units.rs` — counts, sizes and times as printed; `wildcard.rs` — patterns for the names of files; `errors.rs` — the kind of an error (`ErrorKind`), which every layer can attach, and `ConnectionLost`, after which a model is built again; `mistakes.rs` — all that is wrong with a project in one error; `time.rs` — times as text; `time_window.rs` — the newest time of a column, and the rows before it; `clock.rs` — whether SQL asks for the time; `file_copy.rs` — writing a DataFrame to files with DataFusion's `COPY`, in the order of its last `ORDER BY`; `files.rs` — times and sizes of local files, and the `.sql` files at any depth in a folder; `json_columns.rs` — the columns of JSON rows, from all of them and in one order, and which of them have numbers that a type would change; `requests.rs` — asking for several things at once and taking the answers in order

`events/` — what a command reports while it works:
- `event.rs` — `Event`, and `Events`, where it is sent; `outcomes.rs` — results of models and tests; `report.rs` — the line `pqflow` prints for each event; `json.rs` — the line `--events` writes; `openlineage.rs` — the same events for a data catalogue

`storage/` — paths and what is at them:
- `location.rs` — local and remote paths; `web.rs` (`https://`); `lock.rs` — one writer per local `output_dir`; `remote_lock.rs` — the same for a remote one, with an object that expires; `parquet_footer.rs` — reading a footer; `file_schemas.rs` — the files of a folder, each with its schema; `known_columns.rs` — the schemas of remote files, kept from run to run in `<output_dir>/.columns/`; `folder_files.rs` — the files of a folder and its subfolders that may be read; which of them a source reads, by name, is `FileSource::reads` in `project/config/sources.rs`; `table_formats.rs` — telling a Delta or Iceberg table from a folder of files
- `object_copy.rs` — copying an object, in parts when S3 finds it too large; `azure_copy.rs` — waiting for a copy that Azure finishes later

`project/` — what a project says:
- `config.rs` + `config/` — `pqflow.toml`, one module per table: `sources` (`sources/parse`, `sources/file_columns` for the types and places of columns, `sources/written` for how their values are written, `sources/xml_rows` for where an XML file has them, `sources/layout` for the lines of a file that is no table as it is, `sources/encoding` for text that isn't UTF-8, and `sources/file_format`, which destinations share), `models` (the one list of model settings), `columns` (what columns mean, and the masks, which go into the SQL), `functions` (the same for the functions of the project), `header` (`-- pqflow:` lines), `tests`, `cluster`, `publish`, `connections` (puts each named one where it is used, so nothing after it knows of names), `vars`, `values`, `expansion`, `unknown` (refuses a top-level key that isn't known)
- `connector.rs` — the traits of a source and a destination type, and `Connectors`, the types a project can name; `connector/settings.rs` — the keys one of them reads
- `settings.rs` — what a model's settings mean and the rules between them, with `settings/tiers` for `refresh`; `dag.rs` — models, their order, stages and what each reads; `selector.rs` — which models `--select` picks; `vars.rs` — `$key` variables in SQL; `history.rs` — the columns that pqflow adds to an output, for `keep_history` and for a model without `updated_at`; `quarantine.rs` — which checks can put rows into quarantine, and how many
- `files.rs` — `ProjectFiles`: where the text of the config, the models and the SQL tests comes from, a folder with its subfolders or the program that uses the library
- `loaded.rs` — `Loaded`: the folder, the config, the models and the variables of one load, which never change after it, and the outputs that are read elsewhere
- `output_paths.rs` — where outputs are; `lineage.rs` — what each column of a model is made of, from its plan; `session.rs` — DataFusion sessions and memory limits; `functions.rs` — the functions that pqflow adds to SQL; `pivot.rs` — `PIVOT` and `UNPIVOT`; `run_order.rs` — the order of the models; `column_notes.rs` — whether `[columns]` fits the project; `json_text.rs` — those for JSON in a text; `similar_text.rs` — those that compare names, with the letters in `accents.rs`; `keyed_hash.rs` — `hmac`, with the keys of `[keys]`; `kept_values.rs` — the filter that keeps a source from being asked again for what a model has; `far_times.rs` — times in the SQL after the year 2262, and where all SQL of a project is planned; `exact_decimals.rs` — reads the numbers in SQL as `exact_decimals` says

`inputs/` — opening what a project reads:
- `work.rs` — `Work`: a loaded project and the sources that one command has opened, so that it asks for none twice
- `sources.rs` — opens the sources a command reads, files and those with a `type`; `source_columns.rs` — folders whose files differ; `decoded.rs` — files that aren't UTF-8 or no table as they are, and JSON with a byte order mark; `lines.rs` — the lines of such a file as a clean CSV file; `xml.rs` — the rows of an XML file as a CSV file; `written.rs` — dates and numbers with a `format`; `file_names.rs` — the column with the file of each row, and which files a filter on it leaves out; `json_source.rs` — the columns of a JSON file; `json_array.rs` — a JSON file that is one array, as lines; `arrow_source.rs` — remote Arrow files; `sampled.rs` — the last days of a source (`run --sample`); `excel.rs`

`connectors/` — the types of source and destination, which know nothing of a project:
- `built_in.rs` — the list of pqflow's own types: a new one is a file here and a line there
- `databases.rs` + `databases/` — what a type of database is, the list of them, and one module per type (`postgres`, `mysql`, `sqlite`, `duckdb`, `clickhouse`, `mssql`, `oracle`, `flight_sql`, `odbc`, `adbc` with `hidden` (what its errors may not show) and `dialect` (what publishing knows about the database behind a driver), `mongodb`, `cassandra` with its `tls`; a feature each) with `read` (reading a table) and, for those that can be published to, `write`; `source` (a type as a type of source), `destination` (as a type of destination)
- `databases/shared/` — what several databases use: `connection` (the URLs), `file` (the path of a database that is a file), `waits` (how long pqflow waits for an answer), `scan` (what DataFusion sees, which filters are pushed down, and which errors are a lost connection), `join_keys` (sends the keys of a join to Postgres and MySQL), `select` (the SELECT, filters and casts of those pqflow writes a SELECT for), `server` (what those that take SQL share), `replace` (what publishing shares), `swap` (publishing without a transaction)
- `google_sheet.rs` + `google_sheet/` (`publish`, and with the feature `google-sheets` `client`, the requests, `api`, reading, and `write`); `file_destination.rs` (publishing to a file, with `per_value`, a file for each value of a column) and `http_destination.rs` (over HTTP, with `refusals`, the answers that say that rows were refused), which share `encoded_file.rs` (the formats)
- `oauth.rs` — getting a token, for web APIs and for publishing over HTTP
- `http_api.rs` + `http_api/` — web APIs as sources: `pages` (the requests), `paging` (what asks for the next page), `answer` (finding values in JSON), `rows` (the table), `incremental` (asking only for the rows since a time), `each` (an address for every value of another source), `keep` (asking only for the values that a model lacks) and `services` (the settings of well-known APIs, a file each in `services/`)
- `http.rs` — the login, the client and the tries of what speaks HTTP; `column_builder.rs` — reading values into the types that `columns` gives a source of documents

`outputs/` — the Parquet outputs:
- `output.rs` — `Output`: whether a model is built, and reading it; `output_write.rs` — staging rows and putting them in place; `parquet_write.rs` — the only writer of outputs; `write_checks.rs` — column checks before a write; `widen.rs` — the types of an output that grow for new rows; `quarantine.rs` — takes the bad rows out of what is written, and keeps them in a file of their own (`quarantine/split`, the step of the query that does so)
- `local_output.rs` — adding to and replacing directory outputs on a local disk; `remote_output.rs` — directory outputs in remote storage, and `Commits`, the run state while a run changes it; `snapshot.rs` — keeping snapshots, rollback; `remote_snapshot.rs` — the copies that are the snapshots in remote storage; `rename.rs` — giving the output of a model that is gone to another; `compact.rs`; `output_lock.rs` — holding the lock while a command writes
- `published_keys.rs` — the keys that a destination may have, for one where a failed publish can leave some rows
- `state.rs` + `state/` — the run state and what makes a model up to date: `fingerprint` (its definition, as a hash), `inputs` (what it read, measured), `changes` (what is different from the last build, in words), `definition` (the same definition, to compare with the run of another `output_dir`), `uses` (the columns that it took from other models), `lost` (outputs without a model, and renames), `file` (loading and saving the state)
- `output_types.rs`, `partition_types.rs` — the types files are written and read with; `partition_case.rs` — partitions a disk that ignores case takes for one
- `run_history.rs` — the result of each run, as `keep_runs` asks, in `<output_dir>/.runs/`; `row_cache.rs` — rows computed once, read several times; `executed_plans.rs` — the plans `--analyze` prints

`engine/` — what the commands do:
- `load.rs` — `Loading`, what a project is loaded from, and `load`: config, DAG, settings and every check, as a `Loaded`
- `runner.rs` + `runner/` — `run_loop` (what starts when, and what makes a crash safe), `schedule` (which models are ready), `due` (which models are built and why, decided before the first one starts), `dry_run` (`run --dry-run`), `up_to_date` (opens the sources of those that aren't skipped), `prepare` (skips a model or gets it ready), `untouched` (skips the readers of a changed model whose rows are the same to them), `apart` (keeps a sample and whole outputs in folders of their own), `renamed` (warns when a history starts empty under a new name), `build`, `write` (picks how), `merge` (`unique_key`), `by_value` (finds what changed when there is no `updated_at`), `history` (`keep_history`), `history_columns` (the same for some columns), `late` (rows that arrive after newer ones), `left_out` (counts the rows that a run can't tell are new), `max_deleted` (stops a run that would delete too much), `full_refresh` (what `--full-refresh` leaves alone), `erase` (`erase_when`), `deciding` (`replace = "after_tests"`), `partitions` (`lookback`, `refresh`), `bad_rows` (which rows stay in quarantine, by the kind of model), `publishing`, `together` (the models that are published in one transaction), `testing` (`run --test`), `out_of_date` (whether a test compares models of different days), `failures` (`run --keep-going`)
- `defer.rs` — `run --defer`: which models are read from the `output_dir` of another run, decided before the run starts
- `diff.rs` — `pqflow diff`: compares an output with the one in another `output_dir`
- `clean.rs` — `pqflow clean`: what deleted models have left, and removing it
- `cluster.rs` + `cluster/remote.rs` — SELECTs on Ballista (feature `cluster`); `publish.rs` — copies an output to its destination
- `test_run.rs` — what `test` runs, in order; `watch.rs` — `run --watch`; `results.rs` — the `--results` file
- `query.rs` (and `Reader`, the context other commands read in), `as_of.rs` (`query --as-of`), `history.rs` (the schema `pqflow`, with the last runs), `metrics.rs`, `compile.rs` (plans; Substrait with feature `substrait`), `gen.rs` — sample data
- `checks.rs` (column checks, freshness of files), `freshness.rs` (of a source with a `type`, from a column), `data_tests.rs` (SQL tests), `unit_tests.rs`, `test_select.rs` (`test --select`)

`describe/` — describing a project without changing it:
- `catalog.rs` + `model_lineage.rs`, `check_entries.rs`, `column_tags.rs` (the tags that a column has from what it is made of), `inspect.rs` + `inspect/` (`facts`, `suggest`)

`interface/` — the library interface (`docs/library.md`):
- `project.rs` — `Project`, a method per command, and `Loader`; `options.rs`; `lineage_log.rs` — writes or sends what `--openlineage` asks for; `report.rs` — what commands return, and `Failed`; `connector_testing.rs` — the checks that authors of connectors call, `connector::testing`

Above the layers: `main.rs` — the clap CLI; `lib.rs` — the layers and the public names.

## What the code is held to

`tests/it/structure.rs` keeps what was put in order that way:

- No function takes a project, its config and its models as three arguments: it takes a `Loaded`, or a `Work` when it opens sources.
- Only `engine/load.rs` imports `connectors/`.
- No file of `src/` has more than 750 lines before its tests. Split a longer one by what it does.

Why it was done, and in which order, is in [issue 231](https://github.com/nandanthakur/pqflow/issues/231), which is closed.
