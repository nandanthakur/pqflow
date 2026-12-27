How to set up, and the steps for the two most common kinds of change.

## Set up

You need Docker with 8 GB of memory and about 40 GB of disk, and no Rust toolchain:

```bash
git clone https://github.com/nandanthakur/pqflow.git
cd pqflow
dev/run exec sh -c 'cargo run -- gen-data && cargo run -- run'
```

Before you open a pull request:

```bash
dev/run changed
```

It runs format, lints and the tests of what you changed, and starts a database or a storage server only when one of them needs it. `dev/run test --test it lookback::` runs one module of the tests.

Tests are modules of one program in `tests/it/`, because every test program links all of DataFusion. A new file there needs a `mod` line in `tests/it/main.rs`. Tests build small projects in a temporary folder; no binary fixtures are committed.

[Development](https://github.com/nandanthakur/pqflow/blob/main/docs/development.md) has the rest, and [AGENTS.md](https://github.com/nandanthakur/pqflow/blob/main/AGENTS.md) the conventions.

## Add a model setting

1. **Declare it**: a field of `ModelSettings` in [`project/config/models.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/project/config/models.rs). That alone makes it readable from a header and from `[models.<name>]`.
2. **Give it meaning**: its checks, and how it combines with other settings, in [`settings.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/project/settings.rs). An error names the model.
3. **Decide on the fingerprint** in [`state/fingerprint.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/outputs/state/fingerprint.rs). `fingerprint` names every field of a model, so the code doesn't compile until you hash the new one or leave it out with a reason. Hash it if it changes the output, and only when it is set, so an upgrade doesn't rebuild models that don't use it.
4. **Show it** in the catalog, in [`catalog.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/describe/catalog.rs).
5. **Use it** where it acts, often in `engine/runner/` or `outputs/parquet_write.rs`.
6. **Document it**: the table in `docs/configuration.md`. A test fails if it lacks the name.
7. **Test it**: a module in `tests/it/`, and the messages in `tests/it/model_settings.rs`.

## Add a database to read

A database type is one module in [`connectors/databases/`](https://github.com/nandanthakur/pqflow/tree/main/src/connectors/databases), plus a few lines elsewhere: its `mod` line, its line in `with_databases` of [`databases.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/connectors/databases.rs) and its feature in `Cargo.toml` and `dev/compose.yml`. The module implements the trait `Database`: the names of the type, what its `connection` says, and how a table is opened when the feature is on. The code for that is in its `read.rs`.

Which code you share depends on the database:

| The database… | Build on | The feature turns on | Example |
|---------------|----------|----------------------|---------|
| is a server that takes SQL | `shared::server::Server` | `database-server` | `postgres/read.rs` |
| takes SQL but lists its columns another way | `shared::select::provider` | `database-table` | `flight_sql/read.rs` |
| has a query language of its own | `shared::scan::Source` | `database-scan` | `mongodb/read.rs` |

Rules every type follows:

- It only reads. Nothing is created or changed in a source database.
- A project that uses it still loads in a build without the feature. Commands that need the table fail and name the feature.
- The connection never appears in output, errors, plans or the state file.
- A filter is pushed down only when the database would return every row pqflow would keep. DataFusion checks the rows again.

Add its section to [`docs/sources.md`](https://github.com/nandanthakur/pqflow/blob/main/docs/sources.md) and its tests to `tests/it/`.

A database to publish to also has a `WRITE` in its `Database`, and a `write.rs` in the same module, such as [`postgres/write.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/connectors/databases/postgres/write.rs). For other types, [Architecture](https://github.com/nandanthakur/pqflow/blob/main/docs/architecture.md#where-new-code-goes) says where new code goes. A type that only your program needs can stay in it, and [`examples/connector.rs`](https://github.com/nandanthakur/pqflow/blob/main/examples/connector.rs) is one to start from: see [Your own sources and destinations](https://github.com/nandanthakur/pqflow/blob/main/docs/connectors.md).

## Ideas and bugs

[Issues](https://github.com/nandanthakur/pqflow/issues) has what is planned. When you report a bug, the model's SQL, its settings and the output of `pqflow run` are usually enough to reproduce it.
