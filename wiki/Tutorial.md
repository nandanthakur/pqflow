Build a small project from an empty folder: two models, tests, a metric. You need a [Rust toolchain](https://rustup.rs), or the program of a release.

## 1. Install pqflow

```bash
git clone https://github.com/nandanthakur/pqflow.git
cd pqflow
cargo install --path .
```

The first build takes a few minutes, because DataFusion is large. From 0.3.0 on, each [release](https://github.com/nandanthakur/pqflow/releases) also has the finished program for Linux, which needs no Rust: see [Without a container](https://github.com/nandanthakur/pqflow/blob/main/docs/deploying.md#without-a-container).

## 2. Make a project

A project is a folder with a `pqflow.toml` and a `models/` directory.

```bash
mkdir -p shop/models shop/data_tests
cd shop
```

Create `pqflow.toml`:

```toml
output_dir = "target/pqflow"

[sources]
orders    = "data/orders.parquet"
customers = "data/customers.parquet"
```

Generate sample data for those two sources:

```console
$ pqflow gen-data
wrote ./data/customers.parquet (1000 rows)
wrote ./data/orders.parquet (100000 rows)
```

The data is random, so your numbers will differ from the ones below.

```console
$ pqflow query "SELECT * FROM orders LIMIT 3"
+----------+-------------+---------------------+--------+----------+
| order_id | customer_id | order_ts            | amount | status   |
+----------+-------------+---------------------+--------+----------+
| 1        | 363         | 2026-09-20T19:58:13 | 442.79 | COMPLETE |
| 2        | 161         | 2026-03-03T21:08:18 | 50.96  | PENDING  |
| 3        | 216         | 2026-04-10T04:51:42 | 6.09   | COMPLETE |
+----------+-------------+---------------------+--------+----------+
```

## 3. Clean the orders

Create `models/stg_orders.sql`. The file name is the table name.

```sql
-- pqflow: materialized=view
SELECT order_id, customer_id, CAST(order_ts AS DATE) AS order_date, amount, LOWER(status) AS status
FROM orders
WHERE status <> 'CANCELLED'
```

The first line is a setting: this model is a view, so nothing is written for it.

## 4. Build something on top

Create `models/daily_revenue.sql`. It reads the model above and a source, both by name:

```sql
SELECT o.order_date, c.country, COUNT(*) AS orders, SUM(o.amount) AS revenue
FROM stg_orders o
JOIN customers c ON c.customer_id = o.customer_id
WHERE o.status = 'complete'
GROUP BY o.order_date, c.country
```

You never declare the order. pqflow reads it from the SQL:

```console
$ pqflow dag
stg_orders     <- orders (source)
daily_revenue  <- customers (source), stg_orders
```

## 5. Run it, twice

```console
$ pqflow run
run id: 20261224T233028629630
✓ stg_orders                     view                 1ms
✓ daily_revenue            1,460 rows    12.0 KB    103ms  -> ./target/pqflow/daily_revenue.parquet
done: 2 models, 1,460 rows written, 12.0 KB, 110ms
```

Run it again and the table is skipped, because its SQL, settings and inputs are the same:

```console
$ pqflow run
run id: 20261224T233028756961
✓ stg_orders                     view                 0ms
- daily_revenue  up to date
done: 1 model, 0 rows written, 0 B, 6ms, 1 skipped
```

To see what a run would do, and why, without doing it:

```console
$ pqflow run --dry-run
view   stg_orders     planned by every run
skip   daily_revenue  up to date
dry run: 1 up to date, 1 planned as a view; nothing was written
```

The result is an ordinary Parquet file. Query it with pqflow, or open it with any tool that reads Parquet.

## 6. Test the data

Add column checks to `pqflow.toml`:

```toml
[tests.orders]
order_id = ["not_null", "unique"]

[tests.stg_orders]
order_id    = ["not_null", "unique"]
status      = [{ accepted_values = ["complete", "pending"] }]
customer_id = [{ relationships = { table = "customers", column = "customer_id" } }]
```

A rule about several columns or tables is a `SELECT` that returns the bad rows. Create `data_tests/no_negative_revenue.sql`:

```sql
-- Revenue can't be negative on any day.
SELECT order_date, country, revenue
FROM daily_revenue
WHERE revenue < 0
```

## 7. Test the logic

A unit test runs a model's SQL on rows you write, with no data files. This one says that pending orders don't count as revenue. Add it to `pqflow.toml`:

```toml
[unit_tests.daily_revenue_counts_completed_only]
model = "daily_revenue"
given.stg_orders = [
  { order_id = 1, customer_id = 10, order_date = 2026-03-05, amount = 12.5, status = "complete" },
  { order_id = 2, customer_id = 10, order_date = 2026-03-05, amount = 99.0, status = "pending" },
]
given.customers = [
  { customer_id = 10, name = "customer_10", country = "SE" },
]
expect = [
  { order_date = 2026-03-05, country = "SE", orders = 1, revenue = 12.5 },
]
```

Run everything:

```console
$ pqflow test
✓ unit  daily_revenue_counts_completed_only  (daily_revenue)
✓ not_null         orders.order_id
✓ unique           orders.order_id
✓ relationships    stg_orders.customer_id
✓ not_null         stg_orders.order_id
✓ unique           stg_orders.order_id
✓ accepted_values  stg_orders.status
✓ sql  no_negative_revenue
all 8 tests passed
```

Now see it fail. Delete the `WHERE` line from `daily_revenue.sql` and run only the unit tests:

```console
$ pqflow test --unit
✗ unit  daily_revenue_counts_completed_only  (daily_revenue)
      expected, not produced: {order_date: 2026-03-05, country: SE, orders: 1, revenue: 12.50}
      produced, not expected: {order_date: 2026-03-05, country: SE, orders: 2, revenue: 111.50}
Error: 1 of 1 tests failed
```

The command exits non-zero, so CI notices. Put the line back.

`pqflow test` looks at what a run has built. `pqflow run --test` runs the column checks and SQL tests of the sources and models while it builds them, and stops at one that fails: what reads it isn't built.

## 8. Name a metric

One definition of revenue for everyone:

```toml
[metrics.revenue]
table      = "daily_revenue"
expression = "SUM(revenue)"
dimensions = ["country", "order_date"]
```

```console
$ pqflow metric revenue --by country
+---------+------------+
| country | revenue    |
+---------+------------+
| DK      | 4731977.25 |
| FI      | 4716760.35 |
| NO      | 4739468.78 |
| SE      | 4706504.42 |
+---------+------------+
```

## Next

- `pqflow run --watch` rebuilds what changes as you edit.
- [[Choosing an Update Strategy]] covers data that is too big to rebuild every time.
- [`examples/production/`](https://github.com/nandanthakur/pqflow/tree/main/examples/production) is a complete project to copy, and [Running pqflow in production](https://github.com/nandanthakur/pqflow/blob/main/docs/production.md) explains its choices.
