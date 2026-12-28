# Development

pqflow is built and tested in Docker. You need Docker with 8 GB of memory and about 40 GB of disk, and
nothing else: no Rust toolchain, database client or server.

```bash
dev/run changed          # format, lints, and the tests of what you changed
dev/run gcs              # one suite, with the server it needs
dev/run all              # everything
```

The first run builds the image with the tools, which takes several minutes because it compiles
Ballista, and then DataFusion with every connector. Later runs compile only what changed.

## The cycle of a change

1. **Issue.** It says what is wrong or missing, the limits, and when it is done. The architecture work and
   its order are in [issue 231](https://github.com/nandanthakur/pqflow/issues/231).
2. **Branch** from `main`, one per issue.
3. **Change**, with a test. [Architecture](architecture.md) says where new code goes. While you work,
   `dev/run test --test it lookback::` runs one module.
4. **Check** with `dev/run changed`, described [below](#only-what-changed-is-tested).
5. **Documentation**, in the same pull request, described [below](#documentation-changes-with-the-code).
6. **Pull request** to `main`, with the template filled in. CI runs the same commands; `checks`, `links`, `image` and
   `codeql-rust` have to pass.
   If it is based on another pull request's branch, point it at `main` before that one is merged.

## Building and testing in Docker

`dev/run help` lists the commands. What they use is in `dev/`:

- `Dockerfile` — the tools: Rust, the database clients and a linter for shell scripts. MinIO is built from
  its release, as it has no public images any more.
  Its `RUST_VERSION` is what pqflow is tested and released with, see [Dependencies](#dependencies).
- `ballista.Dockerfile` — Ballista's scheduler and executor, built from source because its images are for
  amd64 only. It is an image of its own, so a change to the other tools doesn't compile it again.
- `compose.yml` — the build container, next to the servers of `docker-compose.yml`. It publishes no
  ports, so nothing on your machine is in its way.
- `container.sh` — makes each server answer on `localhost` inside the build container, at the port that
  `docker-compose.yml` publishes. That way the scripts below work in it unchanged.
- `ld.sh` — the linker, which links one program at a time to stay within the memory.
- `rustc.sh` and `bin/cargo-clippy` — the compiler and the lints for pqflow's own code, which
  [keep the checkouts apart](#several-checkouts).

**Nothing keeps running.** Each suite starts the server it needs, and removes it with its data at its end.
While a suite is tested, the server of the next one starts, so at most two run at once. `mixed`, a model over
Postgres and MySQL, starts two itself and runs next to no other. Two that are too large for
that together, Cassandra and Oracle, never do, and nothing starts next to `cluster-1` and `cluster-2`, whose tests depend on time.
The build container goes when the command ends, also when that fails or is killed. What a restart of the
machine leaves behind, the next command removes. The servers of
`docker-compose.yml` have profiles, so a plain `docker compose up` starts none.

**There are two builds**: without features, and with all of them. Each set of features compiles its own
copy of DataFusion, and with one per suite `target/` grew past 50 GB
([issue 217](https://github.com/nandanthakur/pqflow/issues/217)). So every suite uses the build with all
features, whose list is `FEATURES` in `dev/compose.yml`. `tests/it/structure.rs` compares it with
`Cargo.toml`.

**What stays** is the images and two volumes: `pqflow-dev-target`, the compiled code of all checkouts,
and `pqflow-dev-cargo`, the downloaded packages. `dev/run disk` shows their sizes. When the first holds
more than 20 GB (`PQFLOW_DEV_CACHE_GB`), the builds of pqflow itself are removed, and all of it only if
that isn't enough. What a command in another checkout is using stays. `dev/run clean` removes everything.
A command stops before it starts if less than 15 GB is free.

If the compiler is killed, Docker has too little memory: set `PQFLOW_DEV_JOBS=3`, or give it more.

You can still use Cargo on your own machine. A hook in `.claude/` keeps coding
agents to `dev/run` on macOS.

### Several checkouts

Git worktrees and clones can use `dev/run` in turn and at the same time. They share the compiled packages, which are
most of the work, so a new one compiles only pqflow. What is built of pqflow belongs to one checkout:

- Cargo names a build after the package, its features and the path of the compiler's wrapper, but not after the
  package's folder. It then only looks whether a source is newer than the build, so two checkouts with the same names
  would run each other's tests. The wrapper `dev/rustc.sh` is at another path in each checkout, which gives each its
  own names. `cargo clippy` brings a wrapper of its own, so `dev/bin/cargo-clippy` does the same for it.
- The finished programs, such as the `pqflow` that the tests start, are in `/cache/target/work/<checkout>`.
- Cargo lets one checkout compile at a time. The other one waits, but its tests go on.
- Each build notes its checkout, and each checkout its folder. The next `dev/run` in any other removes the builds of
  a folder that is gone.

`dev/run checkouts` tests this with two small packages, in a minute. Start Cargo in the container only as
`dev/run exec` does: without the variables of `dev/compose.yml`, the builds have shared names again.

### Only what changed is tested

`dev/run changed` takes the files that differ from `origin/main`, committed or not, and looks each up in
`dev/affected.map`. `dev/run changed HEAD` takes only what isn't committed, and `--list` shows the
result without running it:

| You changed | It runs, after format and lints |
|---|---|
| `tests/it/gcs.rs` or `scripts/gcs-test.sh` | `gcs` |
| the Postgres connector | `postgres`, and the test modules that load and publish with it |
| `src/storage/` | every test, and the suites for storage and Ballista |
| `src/outputs/state.rs`, `src/outputs/state/` | the same, and `upgrade` |
| `src/describe/` | every test that needs no server |
| `Cargo.lock`, `src/lib.rs`, or any file without a line in the map | everything |
| documents only | `docs`, a second |

So a file that is missing from the map costs time, but is never left untested.
`tests/it/structure.rs` checks that the map names only files and tests that exist.

### Documentation changes with the code

`docs/` is the reference and `wiki/` has the pages of the [wiki](https://github.com/nandanthakur/pqflow/wiki),
which the workflow `wiki` publishes from `main`. Don't edit the wiki on GitHub: the next change to `wiki/`
overwrites it, though its history keeps every version.

- **`dev/docs.map`** names the pages that describe each file. `scripts/docs-needed.sh` fails when a file
  changed and none of its pages did; it is part of the check `links`, which has to pass. `dev/run changed`
  prints the same list. A pull request that needs no page has a line
  `Docs: not needed, because <the reason>`.
- **`CHANGELOG.md`** has a line under "Next" for each change to `src/` that a user can notice; the same check asks
  for it. [What stays the same between releases](compatibility.md) says what such a change may be.
- **Tests** compare the pages with the code: `tests/it/docs.rs` the commands, flags, settings and types of
  source and destination; `tests/it/structure.rs` that the architecture page has every module and that
  the documents name files that exist; `tests/it/doc_links.rs` every link, also between the wiki and the
  repository.

They can't tell whether a page is right, so read it.

`scripts/ci-test.sh` tests the scripts that decide what CI does, with a stand-in for GitHub.

## Tests

Tests live in `tests/it/`, one program with a module per feature, because every test program
links all of DataFusion. `dev/run test --test it lookback::` runs one module. A test that changes
something process-wide, such as an environment variable, needs a file of its own in `tests/`.

Each test builds a throwaway project from small generated Parquet files, so there are no binary
fixtures. One that needs an address where nothing answers takes a `ClosedPort` of `tests/common/`, as a port that was
given back can answer again. One that needs a server to hang up in the middle of an answer puts the `Proxy` of
`tests/common/cut.rs` in front of it. Those that need a server are `#[ignore]`d, and `scripts/` has a script for each kind.
`tests/common/postgres.rs` looks at what a publish left in Postgres. `dev/run` calls them, and so does CI. They run without Docker around the compiler too, where the
servers of `docker-compose.yml` answer:

| Script | Tests | Needs |
|---|---|---|
| `s3-test.sh`, `gcs-test.sh`, `azure-test.sh` | object storage | MinIO, fake-gcs-server, Azurite |
| `db-test.sh [name...]` | databases, all but Oracle unless you name some | their servers; for `oracle` also Oracle Instant Client |
| `db-test.sh postgres mysql -- mixed_sources::` | one model over two servers, which is `dev/run mixed` | both servers |
| `odbc-test.sh` | ODBC through the SQLite driver | unixODBC and `libsqliteodbc` |
| `adbc-test.sh` | ADBC through DuckDB's and PostgreSQL's driver, and publishing through the second | both drivers and the server `postgres` |
| `cluster-test.sh` | Ballista schedulers and workers that it starts itself | MinIO, and `cargo install --locked ballista-scheduler@56.0.0 ballista-executor@56.0.0` |
| `upgrade-test.sh` | this code on a project that the last release built | that project, which `last-release` in `dev/compose.yml` makes, and `sqlite3` |

Each script sets the emulator's local defaults for any variable you haven't set. fake-gcs-server runs
from the `tustvold/fake-gcs-server` fork, the one `object_store`'s own CI uses, because upstream doesn't
accept the XML API uploads `object_store` sends. The fork's published image is amd64 only, so
`docker-compose.yml` builds it from source.

Two tests of Google Sheets use a real sheet. Set `GOOGLE_APPLICATION_CREDENTIALS`, and
`PQFLOW_TEST_SHEET_URL` for a sheet to read or `PQFLOW_TEST_PUBLISH_SHEET_URL` for one that the service
account can edit, in which the test makes a tab `pqflow test`. Then run
`cargo test --features google-sheets --test google_sheets -- --ignored reads_a_real_sheet` or
`publishes_to_a_real_sheet`. All others use local fakes of Google's API.

The three object storages share one test body, `tests/common/remote.rs`, and
`scripts/create-azurite-container.sh` makes Azurite's container.

### The Terraform module

`dev/run terraform` checks the format of `deploy/terraform`, validates the module and its example, and runs
`deploy/terraform/aws/tests`, in HashiCorp's image. The tests use a stand-in for AWS, so they show which
resources and permissions the module asks for, not that AWS accepts them. Before a release that changes the module, somebody
applies it to a real account by hand, which costs a little.

### Upgrading from the last release

`dev/run upgrade` has the image of the last release run a small project, `tests/fixtures/upgrade/`, with a
model of each kind. Then `tests/it/upgrade.rs` runs the current code on it, at the same path, and fails when:

- a model is rebuilt or published again although nothing changed, or a `refresh` model checks a partition
  that isn't due;
- an output, a snapshot, the state file or a published table of the release can't be used any more.

If a change has to rebuild something, name the models in `REBUILT_ONCE` of that file in the same pull request,
with the reason.

`dev/run interface` does the same for the Rust interface: [cargo-semver-checks](https://github.com/obi1kenobi/cargo-semver-checks)
compares it with that of the same release, and fails when something is gone or takes other arguments. It takes a few
seconds, so `dev/run changed` runs it whenever code changed. A break that has to be goes into `CHANGELOG.md` under
"Breaking", and the check then lists it and passes.

## CI

CI does what `dev/run` does, in the same images, so what passes on your machine passes there. The
workflow `tests` has these jobs:

1. **`plan`** runs `dev/run jobs`, which looks the changed files up in `dev/affected.map` and answers with
   the jobs to run. For a change to documents only, that is none.
2. **`images`** builds the images of `dev/` that `ghcr.io/nandanthakur/pqflow-ci` doesn't have yet, which is
   only after a change to one of their Dockerfiles. All the others pull them.
3. **The tests**, side by side, each a `dev/run` command that you can run as well:
   `dev/run changed --only lints` and `--only tests`, `dev/run test --no-features` when a change can affect everything,
   `dev/run features` in two halves, the suites in four groups, and `dev/run terraform`. They are divided to take about
   equally long, as the slowest one decides how long a pull request waits. That is why the tests of Ballista are two
   suites, `cluster-1` and `cluster-2`: `dev/run cluster` runs both.
4. **`checks`** passes when all of them did. A pull request can't be merged without it, so a failing
   database or cluster suite stops one too.

`dev/run changed` leaves out one thing that CI does, and says so: `dev/run features`, which lints with each
connector's feature alone and with those of the released image. It finds code that compiles only next to
another connector, and takes several minutes.

The jobs share a cache of the compiled packages, which only `main` writes. `dev/run cache-key` prints its key, in
two parts:

- **the tools**: the versions of Rust and Debian, the stage `toolchain` and the settings for Cargo in
  `dev/Dockerfile`, and the profiles in `Cargo.toml`. After a change to them, everything is compiled again.
- **the packages**: `Cargo.lock` and `Cargo.toml` without pqflow's version, and the lists of features. After a change
  to them, a pull request starts from the last cache of `main` and compiles what is new. The first run on `main`
  compiles everything and saves a new cache.

A tool that only a test or a script uses goes into the stage `dev`, which isn't part of the key.

GitHub keeps 10 GB for the repository, so don't add a cache for one job; what is large and rarely changes goes to
the registry.

On `main`, `plan` first asks `scripts/tested-before.sh` whether the pull request has already tested exactly the files of
the merge. Then only what fills a missing cache runs, and `plan` links to the run that passed. When the files differ, or
GitHub can't answer, the merge is tested to the end. Once a week everything is, because the servers' images change
without a commit here. The other workflows:

| Workflow | What it does |
|---|---|
| `docs-checks` | the check `links`: `scripts/docs-test.sh` and `scripts/docs-needed.sh`, in seconds |
| `image` | builds the released image and [tests it](#the-released-program); `main` and tags push the image, and a tag makes the [release](#releasing) |
| `codeql-rust`, `codeql-actions` | look for security problems in the code and the workflows |
| `weekly-numbers` | [speed](#speed) and [coverage](#coverage), as a report on the page of its run |
| `dependency-checks` | known vulnerabilities, see [Dependencies](#dependencies) |
| `wiki` | publishes `wiki/` |

**A pull request can't be merged** before `checks`, `links`, `image` and `codeql-rust` have passed. Each reports on every
pull request, also when it has nothing to do, and `tests/it/structure.rs` checks that. `image` builds only
when `dev/run release-key` has a new answer, which is after a change to a dependency, a feature, the compiler or the
`Dockerfile`, or when the workflow itself or what it tests with changed. pqflow's version and its code are no reason, as
`main` builds those. There, a newer commit replaces a build that hasn't started. `codeql-rust` scans when Rust code or a
dependency changed, and fails for an error or for a security problem that is high or critical.

### The released program

The suites test a debug build with every feature. The released program is optimized, has fewer features and no symbols, so
`dev/run program` builds its image and tests that: it reads a table of Postgres and of MySQL and publishes it, and goes on
with a project of the last release without building anything again. CI does the same with `scripts/program-test.sh` for both
Linux images before it publishes one. Nothing is built or tested for macOS.

## Speed

`scripts/bench.sh` prints how long a few fixed runs take, in a release build: about a minute once it
is built. Run it before and after a change to how outputs are read or written, on the same machine
with nothing else running, and compare the medians; if their ranges overlap, the change may be
noise. `dev/run bench` does that for the last release and your code, in turns, and says which differences may be noise.
CI runs it once a week and only reports, because its machines are too uneven for a limit. What a run asks of remote storage can
be counted exactly, so `tests/it/remote_requests.rs` checks that in `cargo test`.

## Coverage

`dev/run coverage` runs every test and suite, and prints how many lines of `src/` ran and the files with the fewest. It counts
pqflow's own lines alone, so it compiles no package again. A line that ran isn't one that is checked: this shows where to
look, and is no goal. `weekly-numbers` compares it with the week before.

## Dependencies

`dependency-checks` looks for known vulnerabilities in the packages of `Cargo.lock` when it changes,
and weekly, with `cargo deny check advisories`. If it finds one, update the package. If you can't, or
it doesn't affect pqflow, add it to `deny.toml` with the reason and when the exception can go.
Dependabot opens a pull request when a crate in `Cargo.lock` gets a security fix.

A new version of Rust is a pull request too. `RUST_VERSION` in `dev/Dockerfile` decides it, down to the patch
release. The `Dockerfile` of the released image has the same number, and `rust-version` in `Cargo.toml` the first
two parts of it; `tests/it/structure.rs` compares them. `cargo-semver-checks` there may need a newer release as well.

The workflows name each action by its commit, with the version behind it, because a tag can be moved to
other code. Write a new one the same way. Dependabot moves them on once a week
(`.github/dependabot.yml`). How to report a vulnerability is in [SECURITY.md](../SECURITY.md).

[`examples/production/`](../examples/production/) is run by `tests/it/examples.rs`, so a change that
breaks it fails `cargo test`.

## Releasing

1. A pull request sets the version in `Cargo.toml`, `Cargo.lock` and every page and example that names the
   last one: `git grep -nF 0.1.0`. A change under "Breaking" raises the middle number. In
   `CHANGELOG.md`, "Next" gets the version as its name, and an empty "Next" goes above it.
   Leave the image of `last-release` in `dev/compose.yml`: the new one doesn't exist yet.
2. `dev/run upgrade` passes. The changelog says what is rebuilt once, which `REBUILT_ONCE` in
   `tests/it/upgrade.rs` lists, and what going back takes.
3. Once `main` is green, push an annotated tag: `git tag -a v0.4.1 -m "pqflow v0.4.1"`. `image.yml` does the
   rest. `main` has built and tested the image and the programs of this commit and keeps them for 14 days, so the tag
   publishes those, and makes the release with the text of the version in the changelog. It waits for a run on `main` that
   hasn't finished. When there is none that passed, it builds and tests everything itself, which takes as long as
   on `main`. A tag that isn't the version in `Cargo.toml` fails before all that. When a job fails for a reason outside the
   code, run it again.
4. A pull request sets the image of `last-release` in `dev/compose.yml` to the new version, and empties
   `REBUILT_ONCE`.

## The code

[Architecture](architecture.md) maps the code, and [AGENTS.md](../AGENTS.md), which `CLAUDE.md` links to,
holds the conventions. Finished milestones are in the [roadmap](roadmap.md). The diagram in the README is
`docs/workflow.svg`, and the logo is `docs/logo.svg` (mark only: `docs/logo-mark.svg`); edit them as text.
The diagram has a tile for each type of source and destination, `read-<type>` and `publish-<type>`, and a test
fails without it. A tool's logo is a `<symbol>` at the end of the file, because GitHub loads nothing that a
picture links to. Take the tool's own logo, unchanged, and name where it comes from in `NOTICE`.

`tests/it/layers.rs` checks that the modules of `src/` import only downwards, and `tests/it/structure.rs`
that [what was put in order](architecture.md#what-the-code-is-held-to) stays so. `scripts/docs-test.sh` runs both without building DataFusion, and lints
`dev/run` and the scripts with `shellcheck`.

Only `src/main.rs` prints. Clippy refuses it in the library, where a command returns its result and
reports progress as an `Event`. Tests that need more than the [public names](library.md) take them
from `pqflow::internals`.
