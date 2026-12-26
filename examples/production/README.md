# A production-shaped pqflow project

A small pipeline laid out the way [docs/production.md](../../docs/production.md)
recommends. Copy this folder to start your own project.

```
orders ────> stg_orders (view) ─────┐
                                    ├─> fct_orders ──┬─> mart_customer_revenue
customers ─> stg_customers (view) ──┘   (incremental) └─> mart_daily_revenue
```

| Piece | What it shows |
|-------|---------------|
| `models/stg_*.sql` | staging views: one per source, typed and cleaned, nothing written |
| `models/fct_orders.sql` | an incremental fact table partitioned by day, with `refresh` tiers for late data, `sort_by`, a bloom filter and a `$start_date` variable |
| `models/mart_*.sql` | the tables people and dashboards read |
| `pqflow.toml` | source freshness limits, `memory_limit`, `keep_snapshots`, `compression`, `[vars]`, data tests on sources and models, unit tests, metrics |
| `data_tests/*.sql` | a data test written in SQL: the two marts must agree on total revenue |
| `ci/pull-request.yml` | a GitHub Actions workflow: unit tests on every pull request, then the project image |
| `Dockerfile` | the project image: the pinned pqflow release plus these models, data tests and config |

## Try it

From the pqflow repository root:

```bash
cargo run -- -p examples/production gen-data
cargo run -- -p examples/production test --unit
cargo run -- -p examples/production run
cargo run -- -p examples/production test
cargo run -- -p examples/production metric revenue --by country
```

Or with the released image, from this folder:

```bash
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/project" -w /project ghcr.io/nandanthakur/pqflow:v0.2.0 gen-data
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/project" -w /project ghcr.io/nandanthakur/pqflow:v0.2.0 run
```

`tests/it/examples.rs` in the pqflow repository runs this project on every change, so it
keeps working as pqflow changes.
