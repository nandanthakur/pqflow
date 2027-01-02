pqflow borrows dbt's way of working: one `SELECT` per model, a graph worked out for you, tests next to the models. The main difference is where the SQL runs. dbt sends it to a warehouse; pqflow **is** the engine, and its tables are Parquet files.

## The same idea, by name

| In dbt | In pqflow |
|--------|-----------|
| `dbt_project.yml`, `profiles.yml` | `pqflow.toml`, with `${NAME}` for what differs per environment |
| `{{ ref('stg_orders') }}`, `{{ source('raw', 'orders') }}` | the plain name: `FROM stg_orders`, `FROM orders` |
| `{{ config(materialized='incremental') }}` | `-- pqflow: materialized=incremental` |
| `{{ var('country') }}` | `$country`, bound as a query parameter |
| `table`, `view`, `incremental` | the same three |
| `is_incremental()` and a hand-written filter | `updated_at=<column>`; pqflow adds the filter |
| `unique_key` with the `merge` strategy | `unique_key`; the output is rewritten with the changed rows merged in. `delete_when` and `delete_missing` drop deleted rows |
| `dbt snapshot` with the `timestamp` strategy | `keep_history = true` on a model with `unique_key`; `valid_from` and `valid_to` are `dbt_valid_from` and `dbt_valid_to`. `delete_missing` is `hard_deletes: invalidate` |
| `on_schema_change` | `on_schema_change`, with `fail` (default), `append_new_columns` and `widen`, which also lets a type grow |
| generic tests: `not_null`, `unique`, `accepted_values`, `relationships` | the same four, under `[tests.<table>]`, and `range`, `pattern` and `newest_rows` |
| `store_failures` | `severity = "quarantine"` on a check, which also takes the rows out of the model |
| the columns of a model contract | `[tests.<table>.columns]`, checked by `test` and `run --test` after the model is built |
| subfolders of `models/` | the same. Settings for a whole folder don't exist |
| singular tests | `data_tests/<name>.sql` |
| unit tests | `[unit_tests.<name>]` |
| `dbt source freshness` | `freshness = "24h"` on a source of files, checked by `pqflow test` |
| `loaded_at_field` | `freshness = { column = "updated_at", within = "24h" }` on a database, a web API or a sheet |
| `dbt run --select +model+` | `pqflow run --select +model+` |
| `dbt test --select model+` | `pqflow test --select model+` |
| `dbt run --select tag:hourly` | `pqflow run --select tag:hourly` |
| `dbt run --select path:models/staging` | `pqflow run --select path:staging` |
| `dbt build` | `pqflow run --test`, for column checks and SQL tests on sources and models |
| `dbt run --defer --state <path>` | `pqflow run --defer <output_dir>`, which also finds out by itself which models have changed: see [Try a change](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md#try-a-change-without-building-everything) |
| `dbt ls --select state:modified+` | `pqflow run --dry-run`, with the reason for each model. With `--defer` it compares with the other `output_dir` |
| `dbt run --sample="3 days"` | [`pqflow run --sample "3 days"`](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md#try-a-project-with-a-few-days-of-data) |
| the package `audit_helper` | [`pqflow diff <model> <output_dir>`](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md#compare-with-another-output) |
| `dbt run --full-refresh` | `pqflow run --full-refresh` |
| `full_refresh: false` in a model's config | [`full_refresh = false`](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md#keeping-rows-that-the-source-forgets-full_refresh) |
| a metric of the type `ratio` | [`numerator` and `denominator`](https://github.com/nandanthakur/pqflow/blob/main/docs/metrics-and-catalog.md#the-ratio-of-two-metrics) |
| `dbt compile` | `pqflow compile`, which prints query plans |
| `manifest.json`, `catalog.json` | `pqflow catalog`, which includes column lineage |
| `run_results.json` | `--results <file>` |
| `openlineage-dbt` | `pqflow run --openlineage <address>` |
| `--log-format json` | `--events <file>`, or `--events -` for standard output |

## Same word, different thing

- **Snapshots.** In dbt a snapshot records how rows change over time (SCD type 2). In pqflow it is a kept copy of a whole replaced output, for `rollback` and `query --as-of`. What dbt calls a snapshot is `keep_history` here, a setting of an ordinary model that `pqflow run` builds. There is no `check` strategy: the source needs a column that says when a row changed.
- **`--full` and `--full-refresh`.** `--full-refresh` restarts incremental models, as in dbt, except those with `keep_history` or `full_refresh = false`. `--full` ignores the run state, so models that are up to date run too; an incremental one still only adds to its output.

## Habits to change

- **`run` skips models by default.** A model whose SQL, settings and inputs are unchanged isn't built again. Use `--full` to run it anyway.
- **No Jinja, macros or packages.** Model files are plain SQL. Shared logic goes in a model that others read.
- **A setting has one home.** Setting a key in both the model header and `pqflow.toml` is an error; neither overrides the other.
- **There is no `build` command.** `pqflow run --test` tests each model as it is built, doesn't publish one that fails, and doesn't build what reads it. It tests a source before the models that read it. It leaves out unit tests and `freshness`, so schedule `pqflow run --test && pqflow test`.
- **`--select` takes one selector**: a model, `tag:<tag>` or `path:<folder>`, with `+` on either side. A path starts below `models/`. There is no list of selectors, no `--exclude`, and a folder can't have settings or tags of its own.
- **A new name for a model with a history needs a command.** [`pqflow rename <old> <new>`](https://github.com/nandanthakur/pqflow/blob/main/docs/outputs.md#renaming-a-model) gives it the old output. What deleted models have left, [`pqflow clean`](https://github.com/nandanthakur/pqflow/blob/main/docs/outputs.md#what-deleted-models-leave) lists and removes.
- **The dialect is DataFusion's.** See its [SQL reference](https://datafusion.apache.org/user-guide/sql/index.html).
- **A number with a point is a `DOUBLE`**, not an exact number as in most warehouses, so `amount * 1.19` can be a cent off. Set `exact_decimals = true`, or cast the number: see [Exact amounts](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md#exact-amounts).

## Porting a model

```sql
-- dbt
{{ config(materialized='incremental', unique_key='order_id') }}
SELECT order_id, updated_at, status
FROM {{ source('shop', 'orders') }}
{% if is_incremental() %}
WHERE updated_at > (SELECT MAX(updated_at) FROM {{ this }})
{% endif %}
```

```sql
-- pqflow
-- pqflow: materialized=incremental
-- pqflow: updated_at=updated_at
-- pqflow: unique_key=order_id
SELECT order_id, updated_at, status
FROM orders
```

## When dbt is the better choice

Stay with dbt when the data already lives in a warehouse, or when you rely on macros, packages or its integrations. pqflow fits when the data is files, sheets, web APIs or tables from several databases, and one machine can do the work.
