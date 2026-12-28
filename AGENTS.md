# Agent Guidelines for pqflow

pqflow is a dbt-style transformation runner in Rust on Apache DataFusion: Parquet sources → SQL models (`models/*.sql`) → one Parquet output per model. Other projects run it and build on it, so its behaviour is a promise: the command line, `pqflow.toml`, the output files, the state file and the public Rust interface don't change by accident. [What stays the same](docs/compatibility.md) says what is promised and how something goes away.

| Directory | Purpose |
|---|---|
| `src/` | the library and the `pqflow` program, in layers: [Architecture](docs/architecture.md) |
| `tests/it/` | the integration tests, one program with a module per feature; helpers in `tests/common/` |
| `dev/` | building and testing in Docker |
| `scripts/` | the suites that need servers, and `bench.sh`; `dev/run` and CI call them |
| `docs/` | the user documentation, a page per topic; `README.md` is its index |
| `wiki/` | the pages of the wiki: a tutorial, the ideas, how it works inside. `main` publishes them |
| `models/`, `data_tests/`, `pqflow.toml` | the sample project of the quick start |
| `examples/connector.rs` | a source and a destination of another program, to start from: [Your own sources and destinations](docs/connectors.md) |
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
dev/run interface                           # whether the Rust interface still has all of the last release
dev/run test                                # every test that needs no server, without and with every feature
dev/run test --test it lookback::           # one module, with every feature
dev/run checkouts                           # whether two checkouts each run their own code
dev/run gcs                                 # one suite with its server; or several: dev/run s3 postgres
dev/run features                            # lints with each connector's feature alone, as CI does
dev/run terraform                           # the Terraform module, with a stand-in for AWS
dev/run program                             # the released program, in a release build: slow
dev/run all                                 # everything: storage, databases, mixed, odbc, adbc, cluster, upgrade too
dev/run exec cargo run -- run               # any other command
```

- Test what your change can affect, not everything: `dev/run changed`. It looks up each file you changed in `dev/affected.map`; a file without a line there can affect anything, so everything runs. Keep the map true when you add or move a file.
- Nothing keeps running. A suite starts the server it needs (`mixed` starts two) and removes it with its data at its end; the next one's starts meanwhile. Don't start a server with `docker compose up`; the hook refuses that too.
- CI runs the same `dev/run` commands, chosen by the same map (`dev/run jobs`). Put a new check into `dev/run`, not into a workflow. `checks`, `links`, `image` and `codeql-rust` have to pass before a merge, so each has to report on every pull request.
- There are two builds: no features, and all of them. Don't pass a `--features` list of your own, as that is a third copy.
- Several worktrees can use `dev/run` at the same time: each runs its own build of pqflow, and they share the packages.
- Don't make other `target` folders, and don't copy the repository to build it somewhere else.
- Low on disk: `dev/run disk` shows what this takes, and `dev/run clean` removes all of it.

## Before committing

1. `dev/run changed` passes. It includes the suites, such as `gcs` or `postgres`, of what you touched.
2. A bug fix has a test that fails without it.
3. The documentation is true again, in the same pull request: see [Documentation](#documentation).
4. A new module has a `//!` comment, a line in `docs/architecture.md`, and one in `dev/affected.map` if little else uses it.

`cargo clippy` warnings are errors. A dependency change includes `Cargo.lock`. Don't skip, disable or loosen a test to make it pass.

## Documentation

A change to behaviour, structure or components includes its documentation. `dev/docs.map` names the pages for each file, and a change to `src/` that a user can notice has a line in `CHANGELOG.md`; `dev/run changed` prints what a change left untouched, and the check `links` fails for it.

| You changed | Update |
|---|---|
| a command, flag, setting, type of source or destination, output or message | its page in `docs/`, and `README.md` if it names it |
| how a run works, what a crash leaves behind, or how models are updated | `wiki/How-a-Run-Works.md`, `wiki/Choosing-an-Update-Strategy.md` |
| a module, a layer, or where something is | `docs/architecture.md`, `wiki/Architecture.md` |
| the steps to add something | `wiki/Extending-pqflow.md`, "Where new code goes" in `docs/architecture.md` |
| building, testing or CI | `docs/development.md`, this file |

- Search `docs/`, `wiki/` and `README.md` for the name of what you changed. One changed page satisfies the check, but every page has to stay true.
- When nobody can notice the change, the pull request says so on a line of its own: `Docs: not needed, because <the reason>`. Don't use it for something that you didn't look up.
- Change the wiki in `wiki/`, never on GitHub, where the next merge overwrites it.

## Rules that tests enforce

- **Layers** (`tests/it/layers.rs`): a module of `src/` imports its own layer and earlier ones, never a later one. To fix a violation, move the shared item to an earlier layer; don't add an exception.
- **Structure** (`tests/it/structure.rs`): a project is passed as one `Loaded` or `Work`, only `engine/load.rs` imports the connectors, and files stay short. The message says where the code belongs. Don't raise a limit or add an exception.
- **Output** (`clippy.toml`, `lib.rs`): only `main.rs` prints. Return a result, or send an `Event` and give it a line in `events/report.rs` and in `events/json.rs`.
- **Documentation** (`tests/it/docs.rs`, `doc_links.rs`, `structure.rs`): every command, flag, setting, type and module is documented, documents name files that exist, and links lead somewhere, also in the wiki.

## Conventions

- **DataFusion 56.** Check an API in the source of that version before you guess: `dev/run exec sh -c 'ls -d /cache/cargo/registry/src/*/datafusion*-56*'`. It changes between major versions.
- Prefer DataFusion SQL and the DataFrame API to hand-written Arrow code.
- Errors are `anyhow::Result` with `.with_context(...)` naming the model or the source. Never put a connection's password in one.
- Async all the way: no `block_on` inside async code.
- An output, a state file or a published table is replaced in one step or not at all. What makes a crash safe is at the top of `engine/runner/run_loop.rs`; read it before moving a line.
- A model's fingerprint decides whether it is rebuilt. If a pinned hash in the tests of `outputs/state/fingerprint.rs` changes, every user's models are rebuilt: that needs a reason in the pull request, and the models in `REBUILT_ONCE` of `tests/it/upgrade.rs`.
- Comments say why, not what. Match the code around you.

## Tests

- A module in `tests/it/` per feature, with a `mod` line in `tests/it/main.rs`. The tests share one process: one that changes an environment variable or anything else process-wide needs a file of its own in `tests/`.
- Each test makes a project in a temporary folder from small generated Parquet files (`tests/common/`). No binary fixtures.
- A test that needs a server is `#[ignore]`d, and a script in `scripts/` runs it.

## Dependencies

- Ask before you add one, and say in the commit message why it is needed and what else was considered. What only a connector needs goes behind that connector's feature.
- `datafusion`, `datafusion-substrait`, `ballista` and `datafusion-table-providers` must agree on one version of DataFusion and Arrow. Upgrade them together, with the Ballista version in `dev/ballista.Dockerfile` and `docker-compose.yml`.
- The version of Rust is `RUST_VERSION` in `dev/Dockerfile`, with its patch release. Raise it together with the `Dockerfile` and `rust-version` in `Cargo.toml`, in a pull request of its own.
- A new feature goes into `FEATURES` in `dev/compose.yml`, or no suite tests it.
- A known vulnerability that can't be fixed yet goes into `deny.toml`, with the reason and when it can go.

## Issues, commits and pull requests

- Work starts from an issue and ends in one pull request for it, on its own branch from `main`. Put unrelated fixes in another one.
- Commit messages and pull request titles are `<type>: <what it does>`, with `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `perf` or `ci`. Fill in the pull request template.
- A pull request on top of another one's branch must be pointed at `main` before the lower one is merged. Otherwise it is merged into a branch that is already done, and never reaches `main`.
- Commit, push and publish only when the person you work for asks.

Open work is in the issues: [231](https://github.com/nandanthakur/pqflow/issues/231) for the architecture. Publishing to Snowflake through ADBC is written and refused until it is tested with an account: `tested` in `src/connectors/databases/adbc/dialect.rs` ([127](https://github.com/nandanthakur/pqflow/issues/127)). Milestones on hold, not to be started unasked: M65, publishing to Cassandra, Flight SQL and ODBC ([210](https://github.com/nandanthakur/pqflow/issues/210)), and M67, Iceberg ([243](https://github.com/nandanthakur/pqflow/issues/243)). Finished ones are in the [roadmap](docs/roadmap.md); the next number is M68.
