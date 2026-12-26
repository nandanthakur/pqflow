# pqflow — project guide for Claude

## What this is
A tiny **dbt-style transformation runner** in Rust on Apache DataFusion:
Parquet sources → SQL models (`models/*.sql`) → one Parquet file per model.
It is becoming a product that other projects run and build on. Keep it readable and fast to build,
and keep its behaviour stable: the command line, `pqflow.toml`, the output files and the state file.

## Layout
One line per module. How a module works, and why, is in the `//!` comment at its top: read that
before changing it, and keep it true. A new module gets a line here and its own `//!` comment.

Project files:
- `pqflow.toml` — the project's config; every key is in `docs/configuration.md` and `docs/sources.md`
- `models/<name>.sql` — one SELECT per model, reading sources and other models by name. Optional `-- pqflow: key=value` header lines: `partition_by`, `materialized`, `updated_at`, `lookback`, `refresh`, `target_rows_per_file`, `on_schema_change`, `memory_limit`, `keep_snapshots`, `compression`, `max_row_group_size`, `bloom_filter_columns`, `statistics`, `sort_by`, `unique_key`, `max_page_rows`, `writer_version`, `encodings`, `cluster` (`publish` only in `pqflow.toml`)
- `data_tests/<name>.sql` — one SELECT per test, which must return no rows
- `data/` — generated inputs, `target/pqflow/` — model outputs (both gitignored)

`src/` is in layers, listed here from the lowest. A module imports its own layer and earlier ones,
never a later one, and the modules of a layer don't import each other in a loop;
`tests/it/layers.rs` checks both. In `src/` write the layer in the path (`crate::storage::location`):
`lib.rs` has the public names, which `main.rs` uses alone, and `internals`, which only `tests/` may use.

`util/` — knows nothing of configs, models or files:
- `sql.rs` — quoting and placeholders; `connection_text.rs` — passwords written in a connection; `expand.rs` — `${NAME}` in config values; `column_types.rs` — types as compared and as written; `units.rs` — counts, sizes and times as printed; `file_copy.rs` — writing a DataFrame to files with DataFusion's `COPY`; `files.rs` — times and sizes of local files, and the `.sql` files of a folder

`events/` — what a command reports while it works:
- `event.rs` — `Event`, and `Events`, where it is sent; `outcomes.rs` — results of models and tests; `report.rs` — the line `pqflow` prints for each event

`storage/` — paths and what is at them:
- `location.rs` — local and remote paths; `web.rs` (`https://`); `lock.rs` — one writer per local `output_dir`; `parquet_footer.rs` — reading a footer
- `object_copy.rs` — copying an object, in parts when S3 finds it too large; `azure_copy.rs` — waiting for a copy that Azure finishes later

`project/` — what a project says:
- `config.rs` + `config/` — `pqflow.toml`, one module per table: `sources` (`sources/parse`, and `sources/file_format`, which destinations share), `models` (the one list of model settings), `header` (`-- pqflow:` lines), `tests`, `cluster`, `publish`, `vars`, `values`, `expansion`
- `connector.rs` — the traits of a source and a destination type, and `Connectors`, the types a project can name; `connector/settings.rs` — the keys one of them reads
- `settings.rs` — what a model's settings mean and the rules between them; `dag.rs` — models, their order, stages, what each reads and `--select`; `vars.rs` — `$key` variables in SQL
- `output_paths.rs` — where outputs are; `session.rs` — DataFusion sessions and memory limits

`connectors/` — what a project reads from and publishes to:
- `sources.rs` — opens the sources a command reads; `source_columns.rs` — folders whose files differ; `arrow_source.rs` — remote Arrow files; `excel.rs`
- `built_in.rs` — the list of pqflow's own types: a new one is a file here and a line there
- `database.rs` + `database/` — what a database type is, and one file per type (`postgres`, `mysql`, `sqlite`, `duckdb`, `clickhouse`, `mssql`, `oracle`, `flight_sql`, `odbc`, `mongodb`, `cassandra`, a feature each), `scan` (what DataFusion sees and which filters are pushed down), `join_keys` (sends the keys of a join to Postgres and MySQL), `table` (the SELECT, filters and casts of those pqflow writes a SELECT for), `server` (what those that take SQL share), `connection` (the URLs)
- `database_source.rs` — the database types as sources; `google_sheet.rs` + `google_sheet/` (`publish`, and with the feature `google-sheets` `client`, the requests, `api`, reading, and `write`); `database_destination.rs` + `database_destination/` (publishing to a database: `table`, what they share, `swap`, for those without a transaction, and one file per type); `file_destination.rs` (publishing to a file) and `http_destination.rs` (over HTTP), which share `encoded_file.rs` (the formats)

`outputs/` — the Parquet outputs:
- `output.rs` — `Output`: whether a model is built, and reading it; `output_write.rs` — staging rows and putting them in place; `parquet_write.rs` — the only writer of outputs; `write_checks.rs` — column checks before a write
- `local_output.rs` — adding to and replacing directory outputs on a local disk; `remote_output.rs` — directory outputs in remote storage; `snapshot.rs` — keeping snapshots, rollback; `compact.rs`
- `state.rs` — the run state and what makes a model up to date
- `output_types.rs`, `partition_types.rs` — the types files are written and read with; `partition_case.rs` — partitions a disk that ignores case takes for one
- `row_cache.rs` — rows computed once, read several times; `executed_plans.rs` — the plans `--analyze` prints

`engine/` — what the commands do:
- `load.rs` — `Loading`, what a project is loaded from, and `load`: config, DAG, settings and every check
- `runner.rs` + `runner/` — `stages` (the loop, in crash-safe order), `build`, `write` (picks how), `merge` (`unique_key`), `partitions` (`lookback`, `refresh`), `publishing`, `testing` (`run --test`)
- `cluster.rs` + `cluster/remote.rs` — SELECTs on Ballista (feature `cluster`); `publish.rs` — copies an output to its destination
- `test_run.rs` — what `test` runs, in order; `watch.rs` — `run --watch`; `results.rs` — the `--results` file
- `query.rs` (and `Reader`, the context other commands read in), `as_of.rs` (`query --as-of`), `metrics.rs`, `compile.rs` (plans; Substrait with feature `substrait`), `gen.rs` — sample data
- `checks.rs` (column checks, freshness), `data_tests.rs` (SQL tests), `unit_tests.rs`, `test_select.rs` (`test --select`)

`describe/` — describing a project without changing it:
- `catalog.rs`, `lineage.rs`, `inspect.rs` + `inspect/` (`facts`, `suggest`)

`interface/` — the library interface (`docs/library.md`):
- `project.rs` — `Project`, a method per command, and `Loader`; `options.rs`; `report.rs` — what commands return, and `Failed`

Above the layers: `main.rs` — the clap CLI; `lib.rs` — the layers and the public names.

Outside `src/`:
- `README.md` — quick start and an index of `docs/`. A feature is documented in its topic page there, not in the README; `tests/it/doc_links.rs` checks the links (`scripts/docs-test.sh`, in a second)
- `examples/production/` — the project `docs/production.md` describes; `tests/it/examples.rs` runs it
- `tests/it/` — one test program with a module per feature (a new file gets a `mod` line in `main.rs`; its `//!` says what needs a program of its own), helpers in `tests/common/`; `scripts/` + `docker-compose.yml` run the tests that need servers (`docs/development.md`)
- `Dockerfile`, `.github/workflows/image.yml`, `deploy/` — image, registries and recipes (`docs/deploying.md`)
- `deny.toml` — known vulnerabilities in dependencies that CI lets pass, and why (`docs/development.md`)

## Commands
- Build: `cargo build` (the first build takes about 4 minutes because DataFusion is large; later builds are fast)
- Sample data: `cargo run -- gen-data`
- Run pipeline: `cargo run -- run` (skips models whose state is unchanged; `--full` runs all and resets the state, but incremental models still append; `--full-refresh` rebuilds incremental models, `--explain` prints physical plans, `--analyze` prints each built model's executed plan with metrics, `-j N` limits parallel models, `--watch` reruns on change, `--test` keeps a model that fails its tests from being published or read, `--results FILE` writes a JSON account of every model); part of it with `--select model`, `model+`, `+model` or `+model+`
- Query: `cargo run -- query "SELECT * FROM top_customers LIMIT 10"`
- Compact outputs: `cargo run -- compact [model]`
- Inspect an output: `cargo run -- inspect <model> [--json]`
- Metric: `cargo run -- metric revenue --by country`
- Show the DAG: `cargo run -- dag`
- Catalog JSON: `cargo run -- catalog`
- Plans: `cargo run -- compile`; Substrait files: `cargo run --features substrait -- compile --substrait`
- Variables: `cargo run -- run --vars country=DE` (also `compile`, `query`, `test`)
- Unit tests: `cargo run -- test --unit` (no data files needed); `test --results FILE` writes a JSON account of every test
- Data tests: `cargo run -- test` (column checks need `run` first; source freshness checks need no `run`); the tests of some models with `--select`, which takes what `run --select` takes
- Object storage tests: `scripts/storage-test.sh` starts the emulators and runs all three; with them running, `scripts/s3-test.sh` (MinIO), `scripts/gcs-test.sh` (fake-gcs-server) or `scripts/azure-test.sh` (Azurite) runs one
- Cluster tests: `scripts/cluster-test.sh` (MinIO running, `ballista-scheduler` and `ballista-executor` 56.0.0 installed)
- Database servers: `docker compose up -d --wait clickhouse && scripts/db-test.sh clickhouse` (or `postgres`, `mysql`, `mssql`, `mongodb`, `cassandra`, `oracle`; no name means all but `oracle`, which needs Oracle Instant Client); SQLite: `cargo test --features sqlite`; DuckDB: `cargo test --features duckdb` (its first build compiles DuckDB); Flight SQL: `cargo test --features flight_sql flight_sources::` (a server in the test); ODBC: `scripts/odbc-test.sh` (needs unixODBC and its SQLite driver)
- Google Sheets: `cargo test --features google-sheets` (local fake APIs; the ignored tests of `tests/google_sheets.rs` use a real sheet: `docs/development.md`)
- Timings: `scripts/bench.sh` prints a table, to compare before and after a change to how outputs are read or written
- Before you call a task done: `cargo fmt && cargo clippy -- -D warnings && cargo test`

## Conventions
- DataFusion **56**. Check the API in `~/.cargo/registry/src/*/datafusion-56*` before you guess at one; it changes between major versions.
- Errors: `anyhow::Result` with `.with_context(...)` naming the model or source.
- Keep using async/tokio; don't call `block_on` inside async code.
- Only `main.rs` prints; `lib.rs` and `clippy.toml` refuse it elsewhere. Return a result, or send an `Event` and give it a line in `events/report.rs`.
- Prefer DataFusion SQL and DataFrame APIs over hand-rolled Arrow code.
- Add new dependencies only when there is a clear reason, and say why in the commit message.
- Tests go in `tests/` and use a temp dir with small generated Parquet files. Don't commit binary fixtures.
- Imports go one way, towards the start of the list of layers (see Layout). `tests/it/layers.rs` names an import that breaks this. To fix it, move the shared item to an earlier layer; don't add an exception.

## Roadmap
M52 is GitHub issue 127: ADBC sources. M65 is issue 210: publishing to
Cassandra, Flight SQL and ODBC. The finished ones (M1–M51 and M53–M64) are in `docs/roadmap.md`. Write a new one here as
`- [ ] **M66 — Name.** What to build and its limits`, work through them one at a time (finish it,
test it, then commit), and move it to `docs/roadmap.md` when it is done.

## Software factory

The software factory is installed outside this repo, in its factory home
(`factory-home` from the superpowers-factory plugin prints it). `/factory run`
builds every open issue labeled `factory`, one PR per issue. Issues labeled
`factory:planned` carry a spec and plan approved before filing, usually
filed with `/factory-handoff`; they skip intake and the spec writer. The
checks the factory runs are the home's `factory/checks.sh`; CI runs the same
commands from `.github/workflows/factory-checks.yml`.

A fresh checkout needs only a Rust toolchain: `cargo build`, then
`cargo run -- gen-data` for sample inputs. There is no dev server.
