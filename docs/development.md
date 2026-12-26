# Development

```bash
cargo fmt && cargo clippy -- -D warnings && cargo test
cargo clippy --all-targets --features google-sheets -- -D warnings && cargo test --features google-sheets
cargo clippy --all-targets --features postgres,mysql,sqlite -- -D warnings && cargo test --features postgres,mysql,sqlite
cargo clippy --all-targets --features duckdb -- -D warnings && cargo test --features duckdb --test it -- duckdb_sources:: publish_databases::
cargo clippy --all-targets --features flight_sql -- -D warnings && cargo test --features flight_sql --test it flight_sources::
cargo clippy --all-targets --features clickhouse,mssql -- -D warnings   # their tests need the servers, below
cargo clippy --all-targets --features cluster -- -D warnings && cargo test --features cluster
cargo clippy --all-targets --features substrait -- -D warnings && cargo test --features substrait   # needs protoc
```

The second line builds the optional Google Sheets support and runs its tests against local fakes
of Google's API. Two more tests use a real sheet and are `#[ignore]`d. Set
`GOOGLE_APPLICATION_CREDENTIALS`, and `PQFLOW_TEST_SHEET_URL` for a sheet to read or
`PQFLOW_TEST_PUBLISH_SHEET_URL` for one that the service account can edit, in which the test makes a tab
`pqflow test`. Then run `cargo test --features google-sheets --test google_sheets -- --ignored
reads_a_real_sheet` or `publishes_to_a_real_sheet`. The third line needs the
`sqlite3` command and, on Linux, OpenSSL's headers (`libssl-dev`). The fourth compiles DuckDB from
C++ the first time.

Tests live in `tests/it/`, one program with a module per feature, because every test program
links all of DataFusion. `cargo test --test it lookback::` runs one module. A test that changes
something process-wide, such as an environment variable, needs a file of its own in `tests/`.

Each test builds a throwaway project from small generated Parquet files, so there are no binary
fixtures. The object storage tests run against local emulators and are skipped by a plain
`cargo test`:

```bash
scripts/storage-test.sh  # starts the three storage emulators and runs all their tests; or one at a time:
docker compose up -d     # MinIO :9000, fake-gcs-server :4443, Azurite :10000, each with a pqflow-test bucket or container
scripts/s3-test.sh       # MinIO (S3)
scripts/gcs-test.sh      # fake-gcs-server (Google Cloud Storage)
scripts/azure-test.sh    # Azurite (Azure Blob Storage)
scripts/db-test.sh       # database servers: Postgres :5433, MySQL :3307, ClickHouse :8124, SQL Server :1434, MongoDB :27018, Cassandra :9043
scripts/db-test.sh oracle # Oracle :1522; needs Oracle Instant Client
scripts/odbc-test.sh     # ODBC through the SQLite driver; needs unixODBC and libsqliteodbc, no container
scripts/cluster-test.sh  # Ballista schedulers and workers it starts itself, over MinIO
```

`db-test.sh` tests every server but Oracle unless you name some, in a build that reads only those:

```bash
docker compose up -d --wait clickhouse && scripts/db-test.sh clickhouse
```

Oracle isn't among them because its tests also need Oracle Instant Client, where the
system looks for libraries or in `LD_LIBRARY_PATH`.

`cluster-test.sh` needs the two Ballista programs
(`cargo install --locked ballista-scheduler@56.0.0 ballista-executor@56.0.0`); CI runs it in
 `.github/workflows/cluster-tests.yml`.

Each script sets the emulator's local defaults for any variable you haven't set. MinIO no
longer publishes public images, so `docker-compose.yml` uses a release that must already be
in your Docker cache; CI (`.github/workflows/storage-tests.yml`) builds that same release from
source instead. fake-gcs-server runs from the `tustvold/fake-gcs-server` fork, the one
`object_store`'s own CI uses, because upstream doesn't accept the XML API uploads
`object_store` sends. The fork's published image is amd64 only, so `docker-compose.yml`
builds it from source for your machine, while CI runs the published one in the same workflow.
Azurite is a public image in both.

The three object storages share one test body, `tests/common/remote.rs`, and
`scripts/create-azurite-container.sh` makes Azurite's container.

CI tests a pull request in `factory-checks` (no features), `database-tests` (the image's
features with `cassandra`, `flight_sql` and `odbc`, then Oracle and DuckDB), `storage-tests`,
`cluster-tests` and `substrait-tests`. All but the first start only when a file under their `paths`
changes, so a new file such a workflow needs has to match them. `factory-checks` always starts, and
skips its steps when only files that `cargo test` doesn't read have changed: a check that is
required to merge must report on every pull request. `docs-checks` always runs too: it is
`scripts/docs-test.sh`, which checks the links between the documents in a second. On `main`,
`database-tests`, `storage-tests` and `substrait-tests` run only when the dependencies change, and
weekly, and a newer merge cancels the tests of the one before. `codeql-rust` and `codeql-actions` scan the
Rust code and the workflows for security problems when those change, and weekly.

`scripts/bench.sh` prints how long a few fixed runs take, in a release build: about a minute once it
is built. Run it before and after a change to how outputs are read or written, on the same machine
with nothing else running, and compare the medians; if their ranges overlap, the change may be
noise. CI doesn't run it, because its machines are too uneven. What a run asks of remote storage can
be counted exactly, so `tests/it/remote_requests.rs` checks that in `cargo test`.

`dependency-checks` looks for known vulnerabilities in the packages of `Cargo.lock` when it changes,
and weekly, with `cargo deny check advisories`. If it finds one, update the package. If you can't, or
it doesn't affect pqflow, add it to `deny.toml` with the reason and when the exception can go.

[`examples/production/`](../examples/production/) is run by `tests/it/examples.rs`, so a change that
breaks it fails `cargo test`.

`CLAUDE.md` maps the code and holds the conventions; how a module works is in the comment at its
top (`cargo doc --no-deps --document-private-items --open` shows them all). Finished milestones are in the
[roadmap](roadmap.md). The diagram in the README is `docs/workflow.svg`, and the logo is `docs/logo.svg` (mark only: `docs/logo-mark.svg`); edit them as text.

The modules of `src/` are in layers that import only downwards. `cargo test --test it layers::` checks
it; without building DataFusion, so does

```bash
mkdir -p target/layers && CARGO_MANIFEST_DIR="$PWD" rustc --test --edition 2021 -o target/layers/test tests/it/layers.rs && target/layers/test
```

Only `src/main.rs` prints. Clippy refuses it in the library, where a command returns its result and
reports progress as an `Event`. Tests that need more than the [public names](library.md) take them
from `pqflow::internals`.
