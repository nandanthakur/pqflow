# pqflow — project guide for Claude

## What this is
A tiny **dbt-style transformation runner** in Rust on Apache DataFusion:
Parquet sources → SQL models (`models/*.sql`) → one Parquet file per model.
It is a learning and portfolio project. Keep it small, readable and fast to build.

## Layout
- `pqflow.toml` — project config: `output_dir`, `[sources]` (table → parquet path; both may be local or `s3://`), `[tests.<table>]` column checks, `[models.<name>]` settings (`partition_by`, `materialized`, `updated_at`). A legacy `[models].order` is ignored with a warning
- `models/<name>.sql` — one SELECT per model; it can reference sources and other models by name. Optional `-- pqflow: key=value` header lines (`partition_by`, `materialized`, `updated_at`) set per-model settings
- `src/main.rs` — clap CLI: `gen-data`, `run [--select] [--jobs N] [--watch]`, `query "<sql>"`, `dag`, `test`
- `src/checks.rs` — compiles `not_null` / `unique` / `accepted_values` checks to SQL (quoted identifiers and literals), runs them, formats the report
- `src/lib.rs` — exposes the modules to `tests/`; `load_project` loads config + DAG with settings applied
- `src/location.rs` — `Location` (local path or `s3://bucket/key`): exists / size / remove through the bucket's object store; `register_s3_stores` builds S3 clients from `AWS_*` env vars only
- `src/report.rs` — `ModelStats` (rows, bytes on disk, time) and the per-model / summary lines `run` prints
- `src/settings.rs` — parses `-- pqflow:` model headers, merges them with `[models.<name>]` (a setting in both is an error) and resolves `Materialization` (table / incremental)
- `src/dag.rs` — discovers `models/*.sql`, parses table references with sqlparser, topologically sorts, detects cycles; `Selector` + `Dag::select` for `--select`; `Dag::stages` groups models that can run together
- `src/config.rs` — loads pqflow.toml with serde
- `src/runner.rs` — registers sources, runs models stage by stage (models in a stage run concurrently as tokio tasks on one SessionContext, up to `--jobs`), writes Parquet (one file, or a directory for `partition_by`/incremental; tables replace the previous output, incremental models append rows newer than the `updated_at` watermark unless `--full-refresh`), registers each output as a table, returns `ModelStats`; `explain` / `--explain` for physical plans; `render_dag` for `pqflow dag`. Its SessionContext disables DataFusion's list-files cache because outputs are re-read after being appended to
- `src/gen.rs` — sample data built with DataFusion `COPY (...) TO ... STORED AS PARQUET`; `amount` is `DECIMAL(10, 2)`
- `src/watch.rs` — `run --watch`: polls file mtimes/sizes once a second (no `notify` crate), maps changes to models (`model+`, source readers, or everything for pqflow.toml / a deleted model) and reruns them; `step` is one testable iteration
- `data/` — generated inputs (gitignored); `target/pqflow/` — model outputs
- `docker-compose.yml` + `scripts/s3-test.sh` — local MinIO and the S3 integration tests (`tests/s3.rs`, `#[ignore]`d by default); CI builds MinIO from source in `.github/workflows/s3-tests.yml`

## Commands
- Build: `cargo build` (the first build takes about 4 minutes because DataFusion is large; later builds are fast)
- Sample data: `cargo run -- gen-data`
- Run pipeline: `cargo run -- run` (`--full-refresh` rebuilds incremental models, `--explain` prints physical plans, `-j N` limits parallel models, `--watch` reruns on change); part of it with `--select model`, `model+`, `+model` or `+model+`
- Query: `cargo run -- query "SELECT * FROM top_customers LIMIT 10"`
- Show the DAG: `cargo run -- dag`
- Data tests: `cargo run -- test` (after `run`)
- S3 tests: `docker compose up -d && scripts/s3-test.sh`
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
