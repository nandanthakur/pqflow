# Agent Guidelines for pqflow

pqflow is a dbt-style transformation runner in Rust on Apache DataFusion: Parquet sources → SQL models (`models/*.sql`) → one Parquet output per model. Other projects run it and build on it, so its behaviour is a promise: the command line, `pqflow.toml`, the output files, the state file and the public Rust interface don't change by accident.

| Directory | Purpose |
|---|---|
| `src/` | the library and the `pqflow` program, in layers: [Architecture](docs/architecture.md) |
| `tests/it/` | the integration tests, one program with a module per feature; helpers in `tests/common/` |
| `dev/` | building and testing in Docker |
| `scripts/` | the suites that need servers, and `bench.sh`; `dev/run` and CI call them |
| `docs/` | the user documentation, a page per topic; `README.md` is its index |
| `models/`, `data_tests/`, `pqflow.toml` | the sample project of the quick start |
| `examples/production/` | the project of [Running in production](docs/production.md) |
| `deploy/`, `Dockerfile` | the released container image and recipes for it |

Read before you change something:

- [Architecture](docs/architecture.md): the layers, every module, and where new code goes
- [Development](docs/development.md): the development cycle, the test suites, CI, benchmarks
- the `//!` comment at the top of the module: how it works and why. Keep it true

## Building and testing

**Everything is compiled and tested in Docker, through `dev/run`.** Don't run `cargo build`, `test`, `clippy`, `check` or `run` on the host: each set of features builds another copy of DataFusion, which has filled the disk before. A hook in `.claude/` refuses it. `cargo fmt` compiles nothing and is fine.

```sh
dev/run changed                             # what your change can affect: format, lints, tests, suites
dev/run changed --list                      # only show what that is, and why
dev/run check                               # format and clippy, without and with every feature
dev/run test                                # every test that needs no server, without and with every feature
dev/run test --test it lookback::           # one module, with every feature
dev/run gcs                                 # one suite with its server; or several: dev/run s3 postgres
dev/run all                                 # everything: storage, databases, odbc, cluster too
dev/run exec cargo run -- run               # any other command
```

- Test what your change can affect, not everything: `dev/run changed`. It looks up each file you changed in `dev/affected.map`; a file without a line there can affect anything, so everything runs. Keep the map true when you add or move a file.
- Nothing keeps running. A suite starts the one server it needs and removes it with its data before the next one. Don't start a server with `docker compose up`; the hook refuses that too.
- There are two builds: no features, and all of them. Don't pass a `--features` list of your own, as that is a third copy.
- Don't make other `target` folders, and don't copy the repository to build it somewhere else.
- Low on disk: `dev/run disk` shows what this takes, and `dev/run clean` removes all of it.

## Before committing

1. `dev/run changed` passes. It includes the suites, such as `gcs` or `postgres`, of what you touched.
2. A bug fix has a test that fails without it.
3. The topic page in `docs/` describes what changed for users. A new setting is in the table of `docs/configuration.md`.
4. A new module has a `//!` comment, a line in `docs/architecture.md`, and one in `dev/affected.map` if little else uses it.

`cargo clippy` warnings are errors. A dependency change includes `Cargo.lock`. Don't skip, disable or loosen a test to make it pass.

## Rules that tests enforce

- **Layers** (`tests/it/layers.rs`): a module of `src/` imports its own layer and earlier ones, never a later one. To fix a violation, move the shared item to an earlier layer; don't add an exception.
- **Structure** (`tests/it/structure.rs`): known problems have a limit that may only go down. If your change goes over one, the message names the issue that explains the better place. Don't raise a limit.
- **Output** (`clippy.toml`, `lib.rs`): only `main.rs` prints. Return a result, or send an `Event` and give it a line in `events/report.rs`.
- **Documentation** (`tests/it/docs.rs`, `tests/it/doc_links.rs`): settings are documented, links lead somewhere.

## Conventions

- **DataFusion 56.** Check an API in the source of that version before you guess: `dev/run exec sh -c 'ls -d /cache/cargo/registry/src/*/datafusion*-56*'`. It changes between major versions.
- Prefer DataFusion SQL and the DataFrame API to hand-written Arrow code.
- Errors are `anyhow::Result` with `.with_context(...)` naming the model or the source. Never put a connection's password in one.
- Async all the way: no `block_on` inside async code.
- An output, a state file or a published table is replaced in one step or not at all. The order in `engine/runner/stages.rs` makes a crash safe; read its comments before moving a line.
- A model's fingerprint decides whether it is rebuilt. If a pinned hash in the tests of `outputs/state.rs` changes, every user's models are rebuilt: that needs a reason in the pull request.
- Comments say why, not what. Match the code around you.

## Tests

- A module in `tests/it/` per feature, with a `mod` line in `tests/it/main.rs`. The tests share one process: one that changes an environment variable or anything else process-wide needs a file of its own in `tests/`.
- Each test makes a project in a temporary folder from small generated Parquet files (`tests/common/`). No binary fixtures.
- A test that needs a server is `#[ignore]`d, and a script in `scripts/` runs it.

## Dependencies

- Ask before you add one, and say in the commit message why it is needed and what else was considered. What only a connector needs goes behind that connector's feature.
- `datafusion`, `datafusion-substrait`, `ballista` and `datafusion-table-providers` must agree on one version of DataFusion and Arrow. Upgrade them together, with the Ballista version in `dev/Dockerfile` and the workflows.
- A new feature goes into `FEATURES` in `dev/compose.yml`, or no suite tests it.
- A known vulnerability that can't be fixed yet goes into `deny.toml`, with the reason and when it can go.

## Issues, commits and pull requests

- Work starts from an issue and ends in one pull request for it, on its own branch from `main`. Put unrelated fixes in another one.
- Commit messages and pull request titles are `<type>: <what it does>`, with `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `perf` or `ci`. Fill in the pull request template.
- A pull request on top of another one's branch must be pointed at `main` before the lower one is merged. Otherwise it is merged into a branch that is already done, and never reaches `main`.
- Commit, push and publish only when the person you work for asks.

Open work is in the issues: [231](https://github.com/nandanthakur/pqflow/issues/231) for the architecture. Milestones on hold, not to be started unasked: M52, ADBC sources ([127](https://github.com/nandanthakur/pqflow/issues/127)), and M65, publishing to Cassandra, Flight SQL and ODBC ([210](https://github.com/nandanthakur/pqflow/issues/210)). Finished ones are in the [roadmap](docs/roadmap.md); the next number is M66.

## Software factory

The software factory is installed outside this repository, in its factory home (`factory-home` of the superpowers-factory plugin prints it). `/factory run` builds every open issue labeled `factory`, one pull request per issue. Issues labeled `factory:planned` carry a spec and a plan approved before filing, usually filed with `/factory-handoff`; they skip intake and the spec writer. Add these labels only when asked to. The factory's checks are the home's `factory/checks.sh`, which uses `dev/run`; CI runs the same commands in `.github/workflows/factory-checks.yml`.
