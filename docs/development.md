# Development

pqflow is built and tested in Docker. You need Docker with 8 GB of memory and about 40 GB of disk, and
nothing else: no Rust toolchain, database client or server.

```bash
dev/run check            # format and lints
dev/run test             # every test that needs no server
dev/run all              # those, and every suite that needs servers, a driver or a Ballista cluster
```

The first run builds the image with the tools, which takes several minutes because it compiles
Ballista, and then DataFusion with every connector. Later runs compile only what changed.

## The cycle of a change

1. **Issue.** It says what is wrong or missing, the limits, and when it is done. The architecture work and
   its order are in [issue 231](https://github.com/nandanthakur/pqflow/issues/231).
2. **Branch** from `main`, one per issue.
3. **Change**, with a test. [Architecture](architecture.md) says where new code goes. While you work,
   `dev/run up` keeps the container, and `dev/run test --test it lookback::` runs one module.
4. **Check.** `dev/run check`, `dev/run test` and the suite of what you touched:

   | You changed | Run |
   |---|---|
   | how files are written or read, or `src/storage/` | `dev/run storage` |
   | a database connector | `dev/run databases`, and `oracle` or `odbc` for those two |
   | `src/engine/cluster*` | `dev/run cluster` |
   | the version of DataFusion, Ballista or Rust | `dev/run all` |
   | documents only | `scripts/docs-test.sh` (a second) |

5. **Pull request** to `main`, with the template filled in. CI runs the same tests; `checks` has to pass.
   If it is based on another pull request's branch, point it at `main` before that one is merged.
6. **Clean up.** `dev/run down` if you used `up`.

## Building and testing in Docker

`dev/run help` lists the commands. What they use is in `dev/`:

- `Dockerfile` — the tools: Rust, the database clients, and Ballista's scheduler and executor, built from
  source because its images are for amd64 only. MinIO is built from its release, as it has no public
  images any more.
- `compose.yml` — the build container, next to the servers of `docker-compose.yml`. It publishes no
  ports, so nothing on your machine is in its way.
- `container.sh` — makes each server answer on `localhost` inside the build container, at the port that
  `docker-compose.yml` publishes. That way the scripts below work in it unchanged.
- `ld.sh` — the linker, which links one program at a time to stay within the memory.

**Servers don't stay.** A command starts the ones it needs and removes them with their data when it ends,
also when it fails or is killed.

**There are two builds**: without features, and with all of them. Each set of features compiles its own
copy of DataFusion, and with one per suite `target/` grew past 50 GB
([issue 217](https://github.com/nandanthakur/pqflow/issues/217)). So every suite uses the build with all
features, whose list is `FEATURES` in `dev/compose.yml`. `tests/it/structure.rs` compares it with
`Cargo.toml`.

**What stays** is two images and two volumes: `pqflow-dev-target`, the compiled code of all checkouts,
and `pqflow-dev-cargo`, the downloaded packages. `dev/run disk` shows their sizes. The first is emptied
when it holds more than 30 GB (`PQFLOW_DEV_CACHE_GB`), and `dev/run clean` removes everything.
A command stops before it starts if less than 15 GB is free.

If the compiler is killed, Docker has too little memory: set `PQFLOW_DEV_JOBS=3`, or give it more.

You can still use Cargo on your own machine. A hook in `.claude/` keeps coding agents from it on macOS.

## Tests

Tests live in `tests/it/`, one program with a module per feature, because every test program
links all of DataFusion. `dev/run test --test it lookback::` runs one module. A test that changes
something process-wide, such as an environment variable, needs a file of its own in `tests/`.

Each test builds a throwaway project from small generated Parquet files, so there are no binary
fixtures. Those that need a server are `#[ignore]`d, and `scripts/` has a script for each kind.
`dev/run` calls them, and so does CI. They run without Docker around the compiler too, where the
servers of `docker-compose.yml` answer:

| Script | Tests | Needs |
|---|---|---|
| `s3-test.sh`, `gcs-test.sh`, `azure-test.sh`; `storage-test.sh` starts the emulators and runs all three | object storage | MinIO, fake-gcs-server, Azurite |
| `db-test.sh [name...]` | databases, all but Oracle unless you name some | their servers; for `oracle` also Oracle Instant Client |
| `odbc-test.sh` | ODBC through the SQLite driver | unixODBC and `libsqliteodbc` |
| `cluster-test.sh` | Ballista schedulers and workers that it starts itself | MinIO, and `cargo install --locked ballista-scheduler@56.0.0 ballista-executor@56.0.0` |

Each script sets the emulator's local defaults for any variable you haven't set. fake-gcs-server runs
from the `tustvold/fake-gcs-server` fork, the one `object_store`'s own CI uses, because upstream doesn't
accept the XML API uploads `object_store` sends. The fork's published image is amd64 only, so
`docker-compose.yml` builds it from source for your machine, while CI runs the published one.

Two tests of Google Sheets use a real sheet. Set `GOOGLE_APPLICATION_CREDENTIALS`, and
`PQFLOW_TEST_SHEET_URL` for a sheet to read or `PQFLOW_TEST_PUBLISH_SHEET_URL` for one that the service
account can edit, in which the test makes a tab `pqflow test`. Then run
`cargo test --features google-sheets --test google_sheets -- --ignored reads_a_real_sheet` or
`publishes_to_a_real_sheet`. All others use local fakes of Google's API.

The three object storages share one test body, `tests/common/remote.rs`, and
`scripts/create-azurite-container.sh` makes Azurite's container.

## CI

CI tests a pull request in `factory-checks` (no features), `database-tests` (the image's
features with `cassandra`, `flight_sql` and `odbc`, then Oracle and DuckDB), `storage-tests`,
`cluster-tests` and `substrait-tests`. All but the first start only when a file under their `paths`
changes, so a new file such a workflow needs has to match them. `factory-checks` always starts, and
skips its steps when only files that `cargo test` doesn't read have changed: a check that is
required to merge must report on every pull request. `docs-checks` always runs too: it is
`scripts/docs-test.sh`, which checks the links between the documents, the layers and the structure of
the code in a second. On `main`,
`database-tests`, `storage-tests` and `substrait-tests` run only when the dependencies change, and
weekly, and a newer merge cancels the tests of the one before. `codeql-rust` and `codeql-actions` scan the
Rust code and the workflows for security problems when those change, and weekly.

## Speed

`scripts/bench.sh` prints how long a few fixed runs take, in a release build: about a minute once it
is built. Run it before and after a change to how outputs are read or written, on the same machine
with nothing else running, and compare the medians; if their ranges overlap, the change may be
noise. CI doesn't run it, because its machines are too uneven. What a run asks of remote storage can
be counted exactly, so `tests/it/remote_requests.rs` checks that in `cargo test`.

## Dependencies

`dependency-checks` looks for known vulnerabilities in the packages of `Cargo.lock` when it changes,
and weekly, with `cargo deny check advisories`. If it finds one, update the package. If you can't, or
it doesn't affect pqflow, add it to `deny.toml` with the reason and when the exception can go.
Dependabot opens a pull request when a crate in `Cargo.lock` gets a security fix.

The workflows name each action by its commit, with the version behind it, because a tag can be moved to
other code. Write a new one the same way. Dependabot moves them on once a week
(`.github/dependabot.yml`). How to report a vulnerability is in [SECURITY.md](../SECURITY.md).

[`examples/production/`](../examples/production/) is run by `tests/it/examples.rs`, so a change that
breaks it fails `cargo test`.

## The code

[Architecture](architecture.md) maps the code, and [AGENTS.md](../AGENTS.md), which `CLAUDE.md` links to,
holds the conventions. Finished milestones are in the [roadmap](roadmap.md). The diagram in the README is
`docs/workflow.svg`, and the logo is `docs/logo.svg` (mark only: `docs/logo-mark.svg`); edit them as text.

`tests/it/layers.rs` checks that the modules of `src/` import only downwards, and `tests/it/structure.rs`
that known problems don't grow. `scripts/docs-test.sh` runs both without building DataFusion.

Only `src/main.rs` prints. Clippy refuses it in the library, where a command returns its result and
reports progress as an `Event`. Tests that need more than the [public names](library.md) take them
from `pqflow::internals`.
