# Testing

Checks on the data, and tests of the SQL.

- [Data tests](#data-tests)
  - [Freshness of databases, web APIs and sheets](#freshness-of-databases-web-apis-and-sheets)
  - [Ranges and patterns](#ranges-and-patterns)
  - [Expected columns](#expected-columns)
  - [Tests written in SQL](#tests-written-in-sql)
- [Unit tests](#unit-tests)
- [Test part of the graph](#test-part-of-the-graph)
- [Test during the run](#test-during-the-run)
  - [Test before replacing: `replace`](#test-before-replacing-replace)

## Data tests
Declare column checks per table (a model or a source) in `pqflow.toml`:

```toml
[tests.stg_orders]
order_id = ["not_null", "unique"]
status   = [{ accepted_values = ["complete", "pending"] }]
```

Run them with `pqflow test` after `pqflow run`. Each check becomes a SQL query that
returns the bad rows, and it passes when that query returns nothing. A failure prints its
query so you can run it yourself, and `pqflow test` exits non-zero so CI notices.

A project without a test gets `no tests defined`, and exit code 0. If yours has some, look for a warning about an unknown
key such as `[test.stg_orders]`: the table is called `tests`.

Write the table's name as the project does. The printed query has it in lower case, as a query reads `Top`
as `top`. So a check of `Top` can't run in a project that also has a `top`: rename one.

A source of files can also set a `freshness` limit (see Configuration). `pqflow test` then checks
that the newest file that the source reads is no older than the limit, with no `[tests]` entry
and no `pqflow run` needed. Other files in its folder don't count, such as a `_SUCCESS` marker; an empty file with the
right extension does. Each checked source gets a line before the column checks:

```
✓ freshness  orders  age 3h, limit 24h
✗ freshness  customers  age 48h, limit 24h
```

A missing source or one with no files to read fails too. A file dated in the future counts as age
zero. Freshness checks count in the `N of M tests failed` total.

`relationships` checks that every non-NULL value of a column exists in a column of
another model or source, compared as text. The target must be a model or a source, or
`pqflow` refuses to load the project:

```toml
[tests.stg_orders]
customer_id = ["not_null", { relationships = { table = "customers", column = "customer_id" } }]
```

Its failing rows are the distinct missing values. NULLs on either side are ignored. Values
are compared as text, so cast both sides to one type in the model when they differ (a
`DECIMAL(10, 2)` `1.00` never matches the integer `1`).

Any check can take a `severity`: `{ check = "unique", severity = "warn" }` (`"error"` is
the default). A failing `warn` check prints `⚠ ... (warn)` with its query, and
`pqflow test` still exits 0; the last line says `all 5 tests passed, 1 warning`. A warn
check that can't run (an unknown column, an unbuilt model) still fails the command.
Freshness checks are always errors.

### Freshness of databases, web APIs and sheets
A source with a `type` has no file whose age could be checked, so its limit names a column that says when a row was
added or changed:

```toml
[sources.orders]
type = "postgres"
connection = "${SHOP_DB_URL}"
table = "public.orders"
freshness = { column = "updated_at", within = "24h" }
```

It is fresh when at least one row has a time within the limit. Otherwise the check fails, also for an empty table:

```
✓ freshness  orders  age 3h, limit 24h
✗ freshness  orders  no updated_at within 24h
```

- pqflow asks only for the rows within the limit, so a failure can't say how old the newest one is.
- **The column** holds dates, times, or texts that are one, such as `2026-01-05T10:00:00Z`. A time without a zone is
  read as UTC, and a date as the start of its day: with `24h`, yesterday's date is too old. A time up to a day in the
  future counts as age zero. A later one is ignored, as it is usually a placeholder such as `9999-12-31`.
- **The cost.** A server that [filters](sources.md#postgres-and-mysql) dates and times itself sends only the new rows.
  Of a column with a time zone, such as `timestamptz`, or with texts, pqflow reads every value, and so it does where
  filters don't run in the server. A web API or a sheet is read whole, once for all the tests of a command; a web API with
  [`incremental`](sources.md#only-the-new-rows-of-a-web-api) for the same column sends only the new rows. For a large
  table, a view with the newest rows is cheaper.
- A source that can't be read, or has no such column, fails the command after the freshness of the files was printed.

### Ranges and patterns

```toml
[tests.stg_orders]
amount     = [{ range = { min = 0, max = 100000 } }]
order_date = [{ range = { min = "2020-01-01" } }]
country    = [{ pattern = "^[A-Z]{2}$" }]
```

- **`range`** fails for each row whose value is below `min` or above `max`. The ends belong to the range, and one of them can
  be left out. Each is a number, or a date, a time or a text in quotes.
- **`pattern`** fails for each row whose value, as text, doesn't match a
  [regular expression](https://docs.rs/regex/latest/regex/#syntax). It may match any part of the value, so write `^` and `$`
  to mean all of it. In single quotes, TOML leaves a backslash alone: `'^\d+$'`.

Both ignore NULLs, so pair them with `not_null`. A range that doesn't fit the type of its column, or a pattern that isn't a
regular expression, can't run and fails the command.

### Expected columns
`[tests.<table>.columns]` names every column that a model or a source should have, with its type:

```toml
[tests.stg_orders.columns]
order_id   = "bigint"
order_date = "date"
amount     = "decimal(10, 2)"
status     = "text"
```

A column that is missing, has another type or isn't in the list fails the check. The order doesn't matter:

```
✗ columns  stg_orders  2 wrong columns
    amount is double, expected decimal(10, 2)
    note is not expected, a column of type text
```

- **Types**: `text`, `boolean`, `tinyint`, `smallint`, `int`, `bigint` (and each of these four with `unsigned`), `real`, `double`,
  `decimal(p, s)`, `date`, `time`, `timestamp`, `timestamptz`, `interval`, `binary`, `struct` and `map`. With `[]` after it, a
  type is a list. `decimal` alone stands for any digits, and `timestamp` for a time with or without a zone.
- It takes no `severity`: wrong columns are always an error.
- A column that is itself called `columns` has a list of checks, as any other. Its table can't have expected columns too.

### Tests written in SQL
A rule about several columns or tables, or one that the checks above can't express, goes in `data_tests/<name>.sql`: one SELECT that
returns the rows that break it. `pqflow test` runs every file in that folder and its [subfolders](models.md#folders) after
the column checks, and a test passes when it returns no rows.

```sql
-- pqflow: severity=warn
-- Orders over the credit limit.
SELECT o.order_id, o.amount
FROM stg_orders o
WHERE o.amount > $credit_limit
```

It reads models and sources by name and uses `$key` [variables](models.md#variables) as a model does.
`severity` is the only header key; the default is `error`. A failure prints the row count and
the file:

```
✗ sql  over_credit_limit  3 failing rows
    data_tests/over_credit_limit.sql
```

A test that can't run (a syntax error, an unknown table, an unbuilt model, anything but one
SELECT) prints `could not run` with the reason. It counts as failed whatever its severity, and
the other SQL tests still run. `pqflow test --unit` runs none of them.

Good to know: `unique` and `accepted_values` ignore NULLs, so pair them with `not_null`.
`accepted_values` compares as text, so a numeric column uses `["1", "2"]`.

## Unit tests
A unit test runs one model's SQL on rows you write in `pqflow.toml` and compares the output
with the rows you expect. It reads no data files and no built outputs, and writes nothing.

```toml
[unit_tests.stg_orders_drops_cancelled]
model = "stg_orders"
ordered = false          # optional; true compares rows in sequence
given.orders = [
  { order_id = 1, customer_id = 10, order_ts = "2026-01-05", amount = 12.5, status = "COMPLETE" },
  { order_id = 2, customer_id = 11, order_ts = "2026-01-06", amount = 7.0, status = "CANCELLED" },
]
expect = [
  { order_id = 1, customer_id = 10, order_date = 2026-01-05, amount = 12.5, status = "complete" },
]
```

`given.<table>` holds the rows of each source or model the model reads; a model it reads is
only given rows, its own SQL is never run. A table with no `given` entry fails that case.
Run the cases with `pqflow test --unit`, or with plain `pqflow test`, which prints them
first and counts them in the same `N of M tests failed` total. `--unit` runs no freshness or
column checks. `--vars` values bind a model's `$key` as in a run.

**Types.** A cell is a string, integer, float, boolean or local date (`2026-01-05`); TOML
has no null, so none can be written. A column's type comes from the source's files when they
exist, or from the model planned in run order, so a `DECIMAL(10, 2)` column reads `12.5` as a
decimal. Otherwise it comes from the values: integer, float (integer with float is float),
string, boolean or date. With a known schema each given row must list exactly its columns.
A value that does not fit its type fails that case, naming the column. This means the same
case can type a column differently in a checkout with data files and one without.

**Comparison.** Expected cells are cast to the output column's type, then both sides are
printed the same way, so `"12.50"` matches a `DECIMAL(10, 2)` of 12.5. Output columns and
expected keys must be the same set. `valid_from` and `valid_to` of a
model with [`keep_history`](models.md#keeping-the-history-of-a-row-keep_history) aren't among them. Rows match as a multiset unless `ordered = true`.

**Load errors.** A test with no `model` or no `expect`, an unknown model, a `given` table
the model does not read, or a cell that is not one of the types above fails every command
that loads the project, naming the test.

**Output.**

```
✓ unit  stg_orders_drops_cancelled  (stg_orders)
✗ unit  other  (stg_orders)
    expected, not produced: {order_id: 1, ...}
    produced, not expected: {order_id: 1, ...}
```

A failure lists the expected rows not produced and the produced rows not expected (with
`ordered = true`, the first differing row), or the error that stopped the case.

## Test part of the graph
`pqflow test --select` (`-s`) runs only the tests of some models. It takes the same
[selectors](running.md#run-part-of-the-graph) as `run`, so `pqflow run -s stg_orders+` and
`pqflow test -s stg_orders+` go together.

| Test | Runs when |
|------|-----------|
| unit test | its model is selected |
| column checks on a model | the model is selected |
| SQL test | it reads a selected model, directly or through views |
| column checks and `freshness` of a source | a selected model reads the source, directly or through views |

`--unit --select` runs only the unit tests of the selected models. An unknown model and a group without models are errors, as in `run`.
If the selected models have no tests, pqflow prints `no tests selected` and exits 0. Only the
sources that the tests need are opened, and `--results` lists only the tests that ran.

A SQL test that also reads a model that isn't built fails, as it does without `--select`. One that
can't be parsed is reported with every selection, because pqflow can't tell what it reads.

## Test during the run
`pqflow run && pqflow test` finds bad rows after they have been published. `pqflow run --test`
runs the tests as it builds, and stops the bad rows on their way:

- a model that fails a test isn't [published](outputs.md#publishing-to-postgres), so its table keeps
  the rows it had;
- the models that read it aren't built, and keep their previous output;
- the models that don't depend on it are built, tested and published as usual, and the run
  exits non-zero at the end.

```
✓ stg_orders        1,000 rows    24.1 KB     12ms  -> target/pqflow/stg_orders.parquet
✗ unique  stg_orders.order_id  2 failing rows
    SELECT "order_id", COUNT(*) FROM "stg_orders" WHERE "order_id" IS NOT NULL GROUP BY "order_id" HAVING COUNT(*) > 1
- orders_by_status  not built: reads 'stg_orders', which failed its tests
tests: 3 passed, 1 failed
```

**Which tests.** The column checks of the selected models, and the [SQL tests](#tests-written-in-sql)
that read one, directly or through views. Unit tests, `freshness` and column checks on sources
stay in `pqflow test`, so keep that on the schedule too. A check with `severity = "warn"` is printed and
stops nothing. One that can't run counts as failed, and a SQL test that can't be parsed stops the
run before it builds anything, because pqflow can't tell which models it is about.

**When.** A test runs after the last model it reads is built (a `relationships` target counts too). If
it fails, every selected model it reads is held back. So a test over an early and a late model holds
back the early one's publish until the late one is built; models built in between stay
built, but aren't published if they read a model that failed.

**The next run** tests a model again even when it is up to date, so one that failed stays blocked until
it passes. It is rebuilt only when its SQL, settings or inputs changed. A run without `--test`
doesn't look at tests: it publishes the model and builds what reads it.

Good to know:

- **The model's own Parquet output is replaced before it is tested.** Whoever reads the files directly
  sees the bad rows until the model is fixed or [rolled back](outputs.md#snapshots-and-rollback). To test it first, set
  [`replace`](#test-before-replacing-replace).
- **An incremental model keeps the bad rows it appended**, even after the source is fixed. Rebuild it
  with `--full-refresh`, or roll it back.
- **With `--select mart`, the models `mart` reads aren't tested**, so it can be built from one that failed
  before. `--select +mart` tests them too.
- A SQL test that reads a model that is neither selected nor built is reported as `not run`. It blocks nothing.
- Tests run one at a time and count toward the run's [`memory_limit`](running.md#memory-limits).

### Test before replacing: `replace`
If others read the Parquet files directly, have the model tested before its new output takes the place of the old one:

```sql
-- pqflow: replace=after_tests
SELECT sku, cents FROM prices
```

`pqflow run --test` then builds the new output next to the old one, tests it there, and puts it in place only when it passes:

```
✗ unique  prices_now.sku  1 failing row
    SELECT "sku", COUNT(*) FROM "prices_now" WHERE "sku" IS NOT NULL GROUP BY "sku" HAVING COUNT(*) > 1
- prices_now  not built: its new output failed its tests, so the one before stays
Error: 1 of 1 tests failed
```

The old files are untouched, also in a remote `output_dir` and when the run is killed during the tests. What reads the model
isn't built and it isn't published, as after any failed test. The next run builds and tests it again.

- **Which tests decide.** Those of this model that otherwise read only what is there before it is built: sources, and models
  that it is made from. A test that also reads another model, such as a `relationships` check with one that this model doesn't
  read, or a view of this model, runs after the output is replaced, and holds back what it always does.
- **Only with `--test`.** A plain `pqflow run` replaces the output untested, and warns.
- **Which models.** Tables, and incremental models with [`unique_key`](models.md#merging-changed-rows-unique_key), as they
  write their whole output. Any other model with the setting is an error.
- A check with `severity = "warn"` rejects nothing. One that can't run does.
- The rejected rows aren't kept. To look at them, run the model's SELECT with `pqflow query`.
- The disk holds both outputs during the tests, as during any build.
