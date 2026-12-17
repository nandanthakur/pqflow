# pqflow — project guide for Claude

## What this is
A tiny **dbt-style transformation runner** in Rust on Apache DataFusion:
Parquet sources → SQL models (`models/*.sql`) → one Parquet file per model.
It is a learning and portfolio project. Keep it small, readable and fast to build.

## Layout
- `pqflow.toml` — project config: `output_dir`, `[sources]` (table → parquet path, or `{ path, freshness = "24h" }`; both may be local, `s3://`, `gs://` or `az://`), `[tests.<table>]` column checks, `[metrics.<name>]` (`table`, `expression`, `dimensions`), `[models.<name>]` settings (`partition_by`, `materialized` = table / incremental / view, `updated_at`, `lookback`, `refresh`, `on_schema_change` = fail / append_new_columns, `memory_limit`, `keep_snapshots`), top-level `memory_limit = "2GB"` and `keep_snapshots = N`. A legacy `[models].order` is ignored with a warning
- `models/<name>.sql` — one SELECT per model; it can reference sources and other models by name. Optional `-- pqflow: key=value` header lines (`partition_by`, `materialized`, `updated_at`, `lookback`, `refresh`, `on_schema_change`, `memory_limit`, `keep_snapshots`) set per-model settings; a view can't set `partition_by` or `keep_snapshots`
- `src/main.rs` — clap CLI: `gen-data`, `run [--select] [--jobs N] [--include-frozen] [--watch]`, `query [--as-of <run-id>] "<sql>"`, `rollback <model>`, `dag`, `catalog`, `compile [--substrait]`, `test`, `compact [model]`
- `src/catalog.rs` — `pqflow catalog`: JSON of every source, model and metric (columns and types, reads, settings (`refresh` as `within_days` / `every_days` tiers), tests, output, `built`; a metric's `sql` is `metrics::sql` without `--by`); read-only, with its own context: columns come from a built output or from planning the SQL in run order, and a failing source or model gets a one-line `reason` instead of stopping the command
- `src/compile.rs` — `pqflow compile`: plans every model in run order in one context (sources registered, each model's plan printed then registered as a view; never reads outputs, writes nothing) and returns a `Report` (text, failed, total); a model that fails to plan prints its error in place. `--substrait` needs the optional Cargo feature `substrait` (`datafusion-substrait`, off by default, not built by `factory/checks.sh`): it checks the feature, then that `output_dir` is local, then writes `<output_dir>/substrait/<model>.substrait` via a temp file + rename, so a failed model keeps its old file. Tests: `tests/compile.rs`, and `tests/substrait.rs` (feature build only, `cargo test --features substrait`)
- `src/checks.rs` — compiles `not_null` / `unique` / `accepted_values` checks to SQL (quoted identifiers and literals), runs them, formats the report; also `run_freshness` (each source with `freshness`: newest file age vs limit, needs only `base_context`) and `full_report` (freshness lines first)
- `src/lib.rs` — exposes the modules to `tests/`; `load_project` loads config + DAG with settings applied
- `src/location.rs` — `Location` (local path, or `Remote { scheme: Scheme (S3 `s3` / Gcs `gs` / Azure `az`), bucket (the container for Azure), key }`; `abfss://` is rejected): `overlaps` (same place or one inside the other; local paths resolved through `..` and symlinks, remote by scheme, bucket and `/` boundary), exists / size / `newest_modified` (newest mtime of a file, directory or prefix, for freshness) / files / remove / `rename_to` / `move_into` (rename locally, copy-then-delete remotely, refused across schemes or buckets) through the bucket's object store; `register_object_stores` builds one store per (scheme, bucket) from `AWS_*`, `GOOGLE_*` or `AZURE_*` env vars only
- `src/report.rs` — `ModelStats` (rows, bytes on disk, time, partitions rewritten by a `lookback` run) and the per-model / summary lines `run` prints
- `src/compact.rs` — `pqflow compact`: reads a directory output back and rewrites it to `.<name>.staging`, then swaps it in (a failure removes the staging and keeps the old files); one file per partition, or `target_rows_per_file` chunks; a plain unpartitioned write uses a clone of the session state with `minimum_parallel_output_files = 1`; `Outcome` formats the per-model line
- `src/settings.rs` — parses `-- pqflow:` model headers (`partition_by`, `materialized`, `updated_at`, `lookback`, `refresh`, `target_rows_per_file`, `on_schema_change`, `memory_limit`), merges them with `[models.<name>]` (a setting in both is an error) and resolves `Materialization` (table / incremental / view) the `lookback` window (`lookback_days`) and the `refresh` tiers (`refresh_tiers`: `Tier { within_days, Every::Run | Days }`, validated at load: ascending `within`, incremental, one `partition_by` column, not with `lookback`)
- `src/dag.rs` — discovers `models/*.sql`, parses table references with sqlparser, topologically sorts, detects cycles; `Selector` + `Dag::select` for `--select`; `Dag::stages` groups models that can run together; `Model.memory_limit` is the model's own limit
- `src/metrics.rs` — `[metrics.<name>]`: `validate` (called by `load_project`), `lookup`, `sql` (checks `--by` against `dimensions`, quotes identifiers with `checks::quote_ident`) and `run` (same context as `query`, writes nothing)
- `src/config.rs` — loads pqflow.toml with serde; `Source` (`path`, optional `Freshness` limit parsed from `24h` / `N hours` / `N days`, errors name the source); `ModelSettings.refresh` holds the raw `RefreshTier { within, every }` strings; `MemoryLimit::parse` (`512MB` / `2 GB`, 1024-based), `Config.memory_limit` and the raw `RawLimit` in `ModelSettings.memory_limit` (validated in `settings`, where the model name is known)
- `src/runner.rs` — registers sources, runs models stage by stage (models in a stage run concurrently as tokio tasks on one SessionContext, up to `--jobs`), writes Parquet (one file, or a directory for `partition_by`/incremental; tables replace the previous output, incremental models append rows newer than the `updated_at` watermark unless `--full-refresh`; with `lookback` it runs the SELECT once and replaces only the date partitions inside the window whose row count or content hash changed; with `refresh` (`refresh_partitions`) it does the same for the *due* partitions only: a partition's age is `newest - day`, `RefreshRun::is_due` checks its tier and its last-refreshed time, partitions past the last tier are frozen unless `RunOptions.include_frozen`, and a refresh model with an output is never rebuilt whole, `--full-refresh` included; `RunOptions.now` injects the clock; counts go to `ModelStats.refresh`), `check_append_schema` fails an append that drops or retypes a column and, unless `on_schema_change = "append_new_columns"`, one that adds a column (an added column is written as is; DataFusion's directory read merges the files' schemas and old files read it as NULL, so no explicit read schema is needed); `write_staged` enforces `target_rows_per_file` itself (DataFusion has no row cap for partitioned writes): it numbers rows per partition with ROW_NUMBER, caches the result and writes one chunk per pass; registers each output as a table, returns `ModelStats`; a `materialized = "view"` model is only planned and registered as a DataFusion view in the stage loop (no output, old output removed; `ModelStats.view`), and `context_with_models` registers views that plan after the built outputs; every write goes to `<output_dir>/.<name>.staging` first and is swapped in only after it succeeds (a failed model keeps its previous output; an append checks the schema against the existing output first and moves the staged files in; stale staging is removed at the start of the model's write); `run_with` first calls `check_outputs_apart_from_sources`, which refuses to run (before anything is registered, written or removed) when `output_dir` or any model's output or staging path overlaps a source; with `RunOptions.skip_up_to_date` a selected model whose `state::is_up_to_date` holds (and whose output exists and no upstream was rebuilt this run) is registered but not built, and the state is saved after each stage (`reset_state` = `--full`); with `memory_limit`, `run_with` builds its context on a `FairSpillPool` (never `with_memory_limit`, which doesn't spill) with one partition and a capped sort reservation, and a model with its own limit builds in `model_context`, a copy on a new `RuntimeEnv` that shares the catalog and object stores; a `ResourcesExhausted` failure becomes `model '<name>' exceeded its memory_limit of <text>`; `explain` / `--explain` for physical plans; `render_dag` for `pqflow dag`. Its SessionContext disables DataFusion's list-files cache because outputs are re-read after being appended to
- `src/gen.rs` — sample data built with DataFusion `COPY (...) TO ... STORED AS PARQUET`; `amount` is `DECIMAL(10, 2)`
- `src/state.rs` — `.pqflow-state.toml` in a local `output_dir`: per model a fingerprint (SQL + `partition_by` / `materialized` + `updated_at` / `lookback` / `refresh` / `target_rows_per_file`), per `refresh` model a `refreshed` map (partition date → unix seconds, `State::refreshed` / `record`; unknown when the fingerprint changed) and its inputs (path text + mtime/size of each source file it reads, through views; mtime/size of upstream outputs). `State::load` / `save` (atomic: temp file then rename), `measure`, `is_up_to_date` (never true for a `refresh` model); remote inputs are never up to date
- `src/snapshot.rs` — M21 snapshots, local outputs only: `new_run_id` (UTC timestamp with microseconds, strictly increasing in a process), `check_name` (run id / model name: no empty, `/`, `\`, `..`, NUL), `replace` (called by `write_model` for a whole-output replacement: moves the old output, either layout, into `<output_dir>/.snapshots/<model>/<run-id>/<model>.parquet|<model>/` only after staging succeeded, puts it back if a later step fails, then prunes to `keep_snapshots` without failing the model), `rollback` (restores the newest snapshot through staging, the replaced output becomes a new snapshot or is deleted, `State::forget`), `context_as_of` / `query_as_of` (`pqflow query --as-of`), `check_run_local` (remote `output_dir` with `keep_snapshots` > 0 fails before anything is written); `check_outputs_apart_from_sources` also covers `.snapshots` and `.snapshots/<model>`
- `src/watch.rs` — `run --watch`: polls file mtimes/sizes once a second (no `notify` crate), maps changes to models (`model+`, source readers, or everything for pqflow.toml / a deleted model) and reruns them; `step` is one testable iteration
- `data/` — generated inputs (gitignored); `target/pqflow/` — model outputs
- `Dockerfile` + `.github/workflows/image.yml` — release image (binary + `models/` + `pqflow.toml`, `ENTRYPOINT pqflow`, default `run`, non-root, tini); the workflow builds it, runs the sample pipeline in it and pushes to ECR on main / `v*` tags when the `AWS_REGION`, `AWS_ROLE_ARN` and `ECR_REPOSITORY` repository variables are set
- `docker-compose.yml` + `scripts/s3-test.sh` — local MinIO and the S3 integration tests (`tests/s3.rs`, `#[ignore]`d by default); CI builds MinIO from source in `.github/workflows/s3-tests.yml`; fake-gcs-server and Azurite tests (`tests/gcs.rs`, `tests/azure.rs`, shared body in `tests/common/remote.rs`, run by `scripts/gcs-test.sh` / `scripts/azure-test.sh` and `.github/workflows/remote-tests.yml`; `scripts/create-azurite-container.sh` makes the container)

## Commands
- Build: `cargo build` (the first build takes about 4 minutes because DataFusion is large; later builds are fast)
- Sample data: `cargo run -- gen-data`
- Run pipeline: `cargo run -- run` (skips models whose state is unchanged; `--full` rebuilds all and resets the state; `--full-refresh` rebuilds incremental models, `--explain` prints physical plans, `-j N` limits parallel models, `--watch` reruns on change); part of it with `--select model`, `model+`, `+model` or `+model+`
- Query: `cargo run -- query "SELECT * FROM top_customers LIMIT 10"`
- Compact outputs: `cargo run -- compact [model]`
- Metric: `cargo run -- metric revenue --by country`
- Show the DAG: `cargo run -- dag`
- Catalog JSON: `cargo run -- catalog`
- Plans: `cargo run -- compile`; Substrait files: `cargo run --features substrait -- compile --substrait`
- Data tests: `cargo run -- test` (column checks need `run` first; source freshness checks need no `run`)
- Object storage tests: `docker compose up -d && scripts/s3-test.sh` (MinIO), `scripts/gcs-test.sh` (fake-gcs-server), `scripts/azure-test.sh` (Azurite)
- Before you call a task done: `cargo fmt && cargo clippy -- -D warnings && cargo test`

## Conventions
- DataFusion **56**. Check the API in `~/.cargo/registry/src/*/datafusion-56*` before you guess at one; it changes between major versions.
- Errors: `anyhow::Result` with `.with_context(...)` naming the model or source.
- Keep using async/tokio; don't call `block_on` inside async code.
- Prefer DataFusion SQL and DataFrame APIs over hand-rolled Arrow code.
- Add new dependencies only when there is a clear reason, and say why in the commit message.
- Tests go in `tests/` and use a temp dir with small generated Parquet files. Don't commit binary fixtures.

## Roadmap (work through these one at a time; finish each, test it, then commit)
- [x] **M1** — Ordered model runs, Parquet in/out, `gen-data`, `query`
- [x] **M2 — Automatic DAG.** Parse each model with `datafusion::sql::sqlparser`, collect the table references, topologically sort them, detect cycles and drop `[models].order` from the config. Add `pqflow dag` to print the graph.
- [x] **M3 — Selection.** `--select model+` runs the model and everything downstream; `+model` runs it and everything upstream.
- [x] **M4 — Tests (dbt-style).** A `tests/` section in the config with `not_null`, `unique` and `accepted_values` checks per column, run with `pqflow test`. Each check compiles to a SQL query that must return 0 rows.
- [x] **M5 — Partitioned output.** A per-model `partition_by = ["country"]` writes Hive-style directories. Model files support a TOML header comment (`-- pqflow: partition_by=country`).
- [x] **M6 — Incremental models.** `materialized = "incremental"` with an `updated_at` watermark; append only new rows.
- [x] **M7 — Observability.** Row counts, output size and timings per model, plus `--explain` to print each model's physical plan.
- [x] **M8 — Object storage.** Read and write `s3://` paths through `object_store` (test against MinIO in docker-compose).
- [x] **Nice to have** — use DECIMAL for money columns (revenue currently prints float noise); run independent models in parallel; add a `--watch` mode.

M9–M17 are inspired by Funnel's engineering posts
(https://funnel.io/devblog/building-funnels-data-platform-for-marketing-analytics and
https://funnel.io/devblog/the-data-that-wont-sit-still-engineering-at-the-edge-of-marketing-data).

- [x] **M14 — Safe outputs.** Today `write_model` deletes a model's old output before writing, so a runtime failure (a bad cast, say) loses the last good output. Write to a temporary location next to the output and swap it in only after the write succeeds, locally and on `s3://`; a failed model keeps its previous output. Before an incremental append, check the new rows' schema matches the existing output and fail with a message suggesting `--full-refresh`. Regression tests for both. (Snapshot isolation and schema checks without the Iceberg crates.)
- [x] **M9 — Late-arriving data.** A `lookback` setting (e.g. `lookback = "3 days"`) for incremental models partitioned by a date column: each run rebuilds every partition inside the window and replaces it whole instead of appending, so corrected and same-timestamp rows land exactly once (dbt's insert_overwrite). Only partitions whose contents changed are rewritten (compare row count and a content hash with the existing partition), and the run line reports it (`rewrote 2 of 7 partitions`). Plain appends stay the default; update the README's incremental limitations.
- [x] **M10 — Views.** `materialized = "view"` registers the model as a DataFusion view instead of writing Parquet; downstream models, `query` and `test` compute it on read. `run` reports it without rows or size, and switching to a view removes the old output.
- [x] **M11 — Compaction and file sizes.** `pqflow compact [model]` rewrites a directory output (incremental appends add one file per run) into few files, keeping partitions; a per-model `target_rows_per_file`/row-group setting passed through DataFusion's Parquet write options.
- [x] **M12 — Skip up-to-date models and source freshness.** After a run, store a state file in `output_dir` with each model's SQL/settings hash and its inputs' modification times; `pqflow run` skips models whose state is unchanged (`--full` forces all), reusing the change detection in `src/watch.rs`. An optional per-source `freshness = "24h"` makes `pqflow test` fail when a source is older than that.
- [x] **M13 — Guard the raw data.** Refuse to run when `output_dir`, or any model output, overlaps a source path (local or `s3://`), before anything is deleted; add a regression test.
- [x] **M15 — Catalog export.** `pqflow catalog` prints JSON describing every source and model: columns and types, what it reads, settings, tests and output location, for editors, docs and LLM tools (like dbt's manifest). Read schemas from built outputs, or plan the SQL when a model isn't built.
- [x] **M16 — Metrics.** A small semantic layer: `[metrics.<name>]` in pqflow.toml with a table, an aggregate expression (`revenue = "SUM(amount)"`) and allowed dimensions; `pqflow metric revenue --by country` compiles it to SQL and runs it. Include metrics in the M15 catalog.
- [x] **M17 — Substrait plans (optional).** `pqflow compile --substrait` writes each model's plan as Substrait via the `datafusion-substrait` crate, a portable plan any engine can run. Needs a new dependency: ask first, and skip it if the crate doesn't match DataFusion 56.

M16b and M18–M21 come from a summary of Funnel's platform (restated data, tiered refresh, Iceberg-style storage, resource limits).

- [x] **M16b — Metrics in the catalog.** M16 left metrics out of `pqflow catalog`. Add a sorted `metrics` array: name, table, expression, dimensions and the SQL the ungrouped metric runs, so the catalog is complete schema context for editors and LLM tools.
- [x] **M18 — Tiered refresh.** `lookback` rebuilds one fixed window every run. Add a per-model `refresh` setting with age tiers (e.g. partitions up to 3 days old every run, up to 30 days every 7 days, older frozen), keep each partition's last-refreshed time in `.pqflow-state.toml`, and leave frozen partitions alone even on `--full-refresh` unless `--include-frozen` is passed. The run line reports partitions checked, rewritten and skipped as unchanged.
- [x] **M19 — Schema evolution.** `on_schema_change = "fail"` (default) or `"append_new_columns"` for incremental models: an append whose rows add nullable columns writes them, and older files read them as NULL; dropped or retyped columns still fail with the `--full-refresh` hint.
- [x] **M20 — Memory limits.** `memory_limit = "2GB"` in pqflow.toml (and per model) through DataFusion's memory pool, with spill to a temp dir, so a runaway model fails with a message naming it instead of exhausting the machine.
- [x] **M21 — Snapshots and rollback (optional).** Keep the last N outputs of a model (`keep_snapshots = 3`), `pqflow rollback <model>` restores the previous one, and `pqflow query --as-of <run>` reads an older snapshot. Local outputs first; say what S3 does.

M22–M24 make pqflow run on any cloud (AWS, Azure, GCP), not only AWS.

- [x] **M22 — Generic object storage.** Replace `Location::S3` with a remote variant holding the scheme (`s3`, `gs`, `az`), bucket or container and key; build each store from its own environment (`AmazonS3Builder` / `GoogleCloudStorageBuilder` / `MicrosoftAzureBuilder::from_env`) by turning on `object_store`'s `gcp` and `azure` features (same crate, no new dependency). Overlap guard, staged swaps, freshness and "no run state on remote outputs" behave as on S3. Integration tests against Azurite and fake-gcs-server, `#[ignore]`d like `tests/s3.rs`, run in CI.
- [ ] **M23 — Registry-neutral image workflow.** `image.yml` always pushes to GHCR on main and `v*` tags; ECR, Azure Container Registry and Google Artifact Registry are each optional, enabled by their own repository variables and logged in through OIDC (no stored keys).
- [ ] **M24 — Deployment examples.** A `deploy/` folder: a Kubernetes CronJob (`concurrencyPolicy: Forbid`, identity annotations for EKS / AKS / GKE) and short recipes for ECS Fargate + EventBridge Scheduler, Azure Container Apps Jobs and Cloud Run Jobs + Cloud Scheduler; README Deploying section updated.

## Software factory

`/factory run` builds every open GitHub issue labeled `factory` through
intake → spec → build → gate → review → approve, one PR per issue. State is in
`factory/jobs/` (gitignored); `factory/bin/job` is its only writer. Checks:
`factory/checks.sh`. Dashboard: `cd factory && python3 -m http.server`, then
open http://localhost:8000/dashboard.html.

Each job works in its own git worktree, a full checkout of the repo at
`.worktrees/<job-id>` (gitignored). A tool run from the repo root that doesn't
read `.gitignore` sees those copies too; exclude `.worktrees/` in its config.

Issues labeled `factory:planned` carry a spec and plan approved before
filing (with Superpowers or any other planning tool), usually filed with
`/factory-handoff`. They skip intake and the spec writer: the factory
copies the committed spec and plan, and the builder carries out the plan.

A fresh checkout needs only a Rust toolchain: `cargo build`, then
`cargo run -- gen-data` for sample inputs. There is no dev server.
