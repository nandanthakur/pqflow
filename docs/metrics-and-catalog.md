# Metrics, catalog and plans

Named aggregates, and commands that describe the project.

- [Metrics](#metrics)
- [Catalog](#catalog)
- [What a table and its columns mean](#what-a-table-and-its-columns-mean)
  - [Hide a column: `mask`](#hide-a-column-mask)
- [Compile](#compile)

## Metrics
A metric is a named aggregate over a source or model, with the columns it may be grouped by:

```toml
[metrics.revenue]
table = "customer_revenue"
expression = "SUM(revenue)"
dimensions = ["country"]
```

```
pqflow metric revenue --by country
```

This runs `SELECT "country", SUM(revenue) AS "revenue" FROM "customer_revenue" GROUP BY
"country" ORDER BY "country"` against the same data `pqflow query` sees and prints the
result the same way. `--by` can repeat; each value must be listed in `dimensions`.
Without `--by` you get one row over the whole table. A model table must be built first;
nothing is written. The `expression` is inserted as written, so it is trusted config.

A name uses letters, digits, `_` and `-`. A bad entry fails every command that loads the
project.

| Metric key | Values | Default |
|------------|--------|---------|
| `table` | a source or model name, as the project writes it; the query has `Top` as `"top"`, so a metric over it fails if there is also a `top` | required |
| `expression` | an aggregate such as `SUM(amount)` | required |
| `dimensions` | columns `--by` may group by, no repeats | none: only the ungrouped metric |
| `numerator`, `denominator` | the names of two other metrics, in place of the three keys above: see [the ratio of two metrics](#the-ratio-of-two-metrics) | |

### The ratio of two metrics
A ratio such as orders per visit can be of two tables. Name a metric of each, and a third one that divides them:

```toml
[metrics.orders]
table = "orders"
expression = "COUNT(*)"
dimensions = ["country", "product"]

[metrics.visits]
table = "visits"
expression = "SUM(visits)"
dimensions = ["country"]

[metrics.orders_per_visit]
numerator = "orders"
denominator = "visits"
```

- Each metric is computed by itself, and the two results are joined by the dimensions. So no row counts twice, as it would if the
  tables were joined first.
- `--by` takes the dimensions that both metrics have, here `country`. They need the same name in both tables.
- A group that only one of the two has is there with NULL, and so is one whose denominator is 0. The result is a `DOUBLE`.
- The two are metrics of one table, and not ratios themselves.

## Catalog
`pqflow catalog` prints one JSON document describing the project, for editors, docs
and LLM tools. It is read-only: it writes no file, runs no model and runs no check.

```
pqflow catalog
```

```json
{
  "vars": [{ "name": "country", "default": "US" }],
  "sources": [
    {
      "name": "orders",
      "format": "parquet",
      "compression": "none",
      "location": "./data/orders.parquet",
      "exists": true,
      "columns": [{ "name": "order_id", "type": "Int64", "nullable": true }],
      "tests": [{ "column": "order_id", "checks": [{ "kind": "unique" }] }],
      "reason": null
    }
  ],
  "models": [
    {
      "name": "top_customers",
      "path": "models/top_customers.sql",
      "sql": "SELECT ...",
      "variables": [],
      "reads": { "models": ["stg_orders"], "sources": [] },
      "settings": {
        "materialized": "table",
        "partition_by": null,
        "updated_at": null,
        "lookback": null,
        "refresh": null,
        "target_rows_per_file": null,
        "compression": null,
        "max_row_group_size": null,
        "bloom_filter_columns": null,
        "statistics": null,
        "max_page_rows": null,
        "writer_version": null,
        "encodings": null,
        "sort_by": null,
        "unique_key": null,
        "delete_missing": null,
        "max_deleted": null,
        "full_refresh": null,
        "delete_when": null,
        "erase_when": null,
        "keep_history": null,
        "history_columns": null,
        "late": null,
        "late_number": null,
        "max_quarantined": null,
        "cluster": null,
        "tags": ["finance"],
        "publish": null,
        "destinations": null
      },
      "output": "./target/pqflow/top_customers.parquet",
      "built": true,
      "columns": [
        {
          "name": "customer_id",
          "type": "Int64",
          "nullable": true,
          "lineage": [{ "table": "stg_orders", "column": "customer_id" }],
          "lineage_reason": null
        },
        {
          "name": "rank",
          "type": "UInt64",
          "nullable": true,
          "lineage": null,
          "lineage_reason": "subquery in expression"
        }
      ],
      "tests": [],
      "reason": null
    }
  ],
  "metrics": [
    {
      "name": "revenue",
      "table": "customer_revenue",
      "expression": "SUM(revenue)",
      "dimensions": ["country"],
      "sql": "SELECT SUM(revenue) AS \"revenue\" FROM \"customer_revenue\""
    }
  ],
  "data_tests": []
}
```

- `sources` and `models` are sorted by name; the output is the same on every run.
- `vars` lists the `[vars]` defaults, and `variables` the `$key`s a model or SQL test uses.
- A database source has its `type` and `table` instead of `compression`, `location` and `exists`,
  which would show its connection. A Google Sheet or a web API has its type as `format`, and a web API only the
  server's address as `location`. An Excel source also has its `sheet`, if one is set.
- `path` is the file of a model or a SQL test, from the project's folder. It is null when a program
  [gave the text](library.md).
- `data_tests` lists each `.sql` file of `data_tests/` sorted by name, with its `path`, `sql`, `severity`,
  `reads` and `variables`; `reason` says why a file can't run, else null.
- `metrics` lists each `[metrics.<name>]` sorted by name. `sql` is the ungrouped SQL that
  `pqflow metric <name>` runs without `--by`. A [ratio](#the-ratio-of-two-metrics) has `numerator` and `denominator` in place of
  `table` and `expression`.
- `columns` come from the built output (partition columns last). A model that
  isn't built is planned instead, in run order, so models reading other unbuilt models
  still get columns. A view is always planned.
- Each model column has `lineage`: the `{ "table", "column" }` entries it reads, sorted,
  one hop. A source or model is named as the table and the walk stops there, so a model
  reading a view lists the view's columns, never the view's own sources. `[]` means no
  column is read (a literal, `COUNT(*)`, `ROW_NUMBER() OVER ()`). `null` means it can't
  be followed, with the one-line reason in `lineage_reason` (a subquery in an expression,
  a node the walk doesn't handle, or a built model whose SQL no longer plans). Lineage
  comes from planning the SQL, so built and unbuilt models agree. Source columns have
  neither key.
- `built` is true only for a table or incremental model whose output exists. `output`
  is `null` for a view.
- `settings.updated_at` is `changed_at` for a model that [compares its rows](models.md#without-a-column-that-says-when-a-row-changed). `settings.keep_history` is `true` for every
  history, and `settings.history_columns` has the columns if it is one [of some](models.md#a-history-of-some-columns).
- `settings.lookback` and `settings.late` are numbers of days. `settings.late_number` has a `late` without a unit. `settings.refresh` is `null`, or the tiers in
  order as `{ "within_days": 3, "every_days": null }` (`null` means every run). `settings.sort_by` is
  `null` or `{ "column": ..., "direction": "ASC" | "DESC" }` entries. `settings.unique_key` is `null` or the key columns. `settings.publish` is `null` or
  `{ "type": "postgres", "table": ... }`, never the connection, and `settings.destinations` is `null` or a list of these:
  all the [places](outputs.md#publishing-to-several-places) that the model is published to, of which `settings.publish` is the first. The Parquet write options include the
  top-level defaults. `tests` lists the checks from `pqflow.toml`
  (`not_null`, `unique`, `accepted_values` with its `values`, `relationships` with its `table` and
  `column`, `range` with its `min` and `max`, `pattern` with its `pattern`, `newest_rows` with its `at_least`, and `columns` with its `types`, whose entry has `null` as its `column`), each with its `severity` if it is `warn` or `quarantine`; they are not run.
- A source that doesn't exist has `exists: false`, `columns: null` and no `reason`.
  Any other failure (a model that doesn't plan, a source that can't be read) leaves
  `columns` as `null` and puts the error on one line in `reason`; the command still
  succeeds. Only a project that fails to load, as for `pqflow dag`, makes it fail.

## What a table and its columns mean
The catalog can also say what a table is, who answers for it, and which columns are personal data:

```toml
[models.customers]
description = "One row per customer"
owner = "sales"

[columns.crm_people]                        # a source
email = { tags = ["personal"] }

[columns.customers]                         # a model
email = { description = "Where invoices go" }
```

`description` and `owner` can be in the header of the model too. In the catalog, each is next to the name of the model or
column. All of these keys are only there when there is something to say:

| Key | Of | What it has |
|---|---|---|
| `description`, `owner` | a model | as written |
| `description`, `tags`, `mask` | a column | as written |
| `inherited_tags` | a column of a model | the tags of the columns that it is made of, through all models between them |
| `inherited_tags_reason` | a column of a model | why there may be more of them: its lineage can't be followed, so don't take it for harmless |
| `unknown_columns` | a source or a model | names in `[columns]` that it has no column for, such as a misspelled one |

- **Descriptions, owners and tags build nothing again**, and only the catalog has them. They don't go to
  [OpenLineage](running.md#tell-a-data-catalogue), nor to the databases that models are published to.
- A tag follows what a column is made of. A column that only decides which rows there are, in `WHERE` or in a join, counts as
  little as in `lineage`.
- This lists the published models with personal data that nobody masked:

```
pqflow catalog | jq -r '.models[] | select(.settings.publish) | .name as $m | .columns[]?
  | select(.mask == null and ((.tags // []) + (.inherited_tags // []) | index("personal"))) | "\($m).\(.name)"'
```

### Hide a column: `mask`
`mask` is an SQL expression that takes the place of each value of a model's column. NULL stays NULL.

```toml
[columns.customers]
email = { tags = ["personal"], mask = "encode(hmac(email, 'pseudonyms'), 'hex')" }
phone = { mask = "'***'" }
born  = { mask = "date_trunc('year', born)" }
```

- **The value isn't in the output**, so it isn't in new snapshots, the quarantine or a published copy either, and no model that reads
  this one can have it. Nobody has to think of it in the SQL of each model.
- **Put it on the first model that reads the source.** A source can't have one: pqflow reads it as it is, and other models that read
  the source still get the value.
- With [`hmac`](models.md#pseudonyms), the same person still has the same value, for joins and counts. With a fixed text they don't.
- The expression can use the columns of the model, all functions of SQL and those of
  [`[functions]`](models.md#functions-of-the-project). The column gets the type of the expression.
- Everything else sees the masked column: `unique_key`, `partition_by`, tests, unit tests and metrics.
- **A new mask builds the model again**, as a change of its SQL does. What was written before stays: an
  [incremental model](models.md#incremental-models) keeps its old rows until `--full-refresh`, and
  [snapshots](outputs.md#snapshots-and-rollback) from before keep the value until you delete them in `.snapshots/<model>/`.
- `ORDER BY` at the end of a masked model's SQL has no effect. Use [`sort_by`](outputs.md#sorted-outputs-sort_by).

## Compile
`pqflow compile` plans every model in run order and prints what it reads and its
optimised logical plan. It needs the sources but no `run`, never reads built outputs
and writes nothing. A model that doesn't plan prints its error in its place, the others
still print, and the command exits non-zero.

```
$ pqflow compile
top_customers  <- orders (source)
Aggregate: groupBy=[[orders.customer_id]], aggr=[[sum(orders.amount)]]
  TableScan: orders projection=[customer_id, amount]
```

`--substrait` also writes each model's plan (views too) as a binary
[Substrait](https://substrait.io) file, `<output_dir>/substrait/<model>.substrait`, a
portable plan other engines can run. A model that fails keeps its previous file, and one whose name
differs from another table's only in capital letters fails. It is
local only: with a remote `output_dir` it fails. The default build does not include
it; build with the `substrait` feature, which pulls in `datafusion-substrait` and needs `protoc`
(on Debian and Ubuntu the packages `protobuf-compiler` and `libprotobuf-dev`):

```
cargo build --features substrait
pqflow compile --substrait
```

`cargo test --features substrait` also runs the round-trip test, which reads each written
plan back and checks it returns the same rows as the model's SQL.
