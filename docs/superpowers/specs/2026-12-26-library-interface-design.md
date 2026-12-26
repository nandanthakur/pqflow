# Library interface

Step 2 of 3 towards pqflow as a library that other projects build on (M58). Step 1 put `src/` in
[layers](2026-12-26-module-layers-design.md). Step 3, connectors that other crates can add, has its
own spec and is not part of this one.

## Problem

Another Rust program can call pqflow today, but not well:

- **It prints.** 36 places in 16 modules write to stdout or stderr, so a program that runs a project
  gets pqflow's lines in its own output and no way to follow a run except by reading them.
- **Parts of the commands are in `main.rs`.** The order of `pqflow test`, its counts and the
  warnings about unused `--vars` exist only there. Another program would have to copy them.
- **Everything is public.** `lib.rs` exports 33 modules under flat names, because `main.rs` and the
  tests need them. Nothing says which of them another project may rely on.

## Goal

```rust
let project = pqflow::Project::load("path/to/project")?;
let report = project.run(&pqflow::RunOptions::default()).await?;
```

- `Project` has a method for every command that works on a project.
- Results are returned as values, and progress arrives as events. The library prints nothing.
- `main.rs` uses only what another program can use, so the interface can't fall behind the command
  line. A test checks it.

The command line, `pqflow.toml`, the output files, the results file and the state file stay as they
are, apart from the [three differences](#what-a-user-sees) below.

## The interface

```rust
Project::load(path) -> Result<Project>
Project::loader(path)               // Loader
    .vars(["country=DE"])           // as --vars
    .on_event(|event| ...)          // without one, events are dropped
    .load() -> Result<Project>
Loader::watch(&WatchOptions)        // run --watch; ends when its future is dropped
```

| Method of `Project` | Returns |
|---|---|
| `run(&RunOptions)` | `Result<RunReport, Failed<RunReport>>` |
| `test(&TestOptions)` | `Result<TestReport, Failed<TestReport>>` |
| `query(sql)`, `query_as_of(run_id, sql)`, `metric(name, by)` | `Result<DataFrame>` |
| `compact(model)` | `Result<Vec<Compaction>>` |
| `rollback(model)` | `Result<String>`, the run id of the snapshot |
| `compile(substrait)`, `catalog()`, `inspect(model)` | the reports of today |
| `models()`, `render_dag()`, `path()` | without reading data |

- **Options** are structs with a `Default` that does what the plain command does. `RunOptions` has
  `select`, `full`, `full_refresh`, `include_frozen`, `test`, `jobs`, `explain` and `analyze`.
- **Reports** hold what the results file holds: `RunReport { models, tests }` and
  `TestReport { tests }`.
- **`Failed { error, report }`** is what `run` and `test` fail with, because a run that fails halfway
  has built models that the caller wants to know of. `?` turns it into an ordinary error.
- **Options, reports and `Event` are `#[non_exhaustive]`**, so later versions can add to them.
- **Errors stay `anyhow`**, as everywhere in pqflow. The one that a program has to tell apart is
  another command holding the output directory: `failed.error.downcast_ref::<LockHeld>()`.

Three rules follow from a `Project` living longer than one command:

- It is its files as they were at load. Load it again to see a change.
- Each command works on its own copy of the config, because the config keeps the Google Sheets it
  has fetched. Otherwise a second run would read the first run's sheets.
- Its `Debug` text is only its path. The config and the variables can hold passwords.

## Events

`Event` is an enum with a variant for each thing pqflow prints today: `Warning`, `RunStarted`,
`Built`, `UpToDate`, `Tested`, `Published`, `RunFinished` and 14 more. They carry values, not text.
`Lines` turns an event into the line `pqflow` prints for it, and `main.rs` is a handler that prints
those lines.

**How events travel.** Functions that a command calls directly take an `&Events` argument. The code
that moves files and saves the state is many calls deeper, but it always has the DataFusion
session, so it takes the events from there. Alternatives:

| Alternative | Why not |
|---|---|
| An argument everywhere | every function between a command and a file copy would pass on something it doesn't use |
| A task-local or global handler | gets lost in spawned tasks; a global one mixes two projects in one process |
| `log` or `tracing` | text again instead of values, and still no order or results to rely on |

A handler is a plain function that the command waits for. That keeps events in order and needs no
channel or extra dependency. With parallel models it can be called from several threads.

## Layers

Two new ones, so there are ten: `util`, **`events`**, `storage`, `database`, `project`,
`connectors`, `outputs`, `engine`, `describe`, **`interface`**.

| Module | What it holds |
|---|---|
| `events/event.rs` | `Event`, `Events` |
| `events/outcomes.rs` | results of models and tests; from `results`, `report` and `compact` |
| `events/report.rs` | all printed text; from `engine/report.rs` |
| `engine/test_run.rs` | what `pqflow test` runs, in order; from `main.rs` |
| `interface/project.rs` | `Project`, `Loader` |
| `interface/options.rs`, `interface/report.rs` | options; reports and `Failed` |

`events` is almost at the bottom because `storage` already reports: it warns about a disk without locks,
and says when it waits for Azure.

## Public names

- At the root: `Project`, `Loader`, the options, the reports, `Failed`, `Selector`, `LockHeld` and
  `datafusion`, so that callers use the same version.
- In modules: `event`, `catalog`, `inspect`, `compile`, `results` (the JSON file) and `sample`
  (`gen-data`), each with only the names a caller needs.
- `pqflow::internals`, hidden from the documentation, has the flat names of today. About 80 test
  files look inside pqflow and keep doing so through it. It promises nothing.

The old flat names go away. pqflow isn't on crates.io, and I know of no program that uses it.

## Enforcement

- Clippy fails on `println!` and `eprintln!` in the library (`#![deny]` in `lib.rs`) and on
  DataFusion's `DataFrame::show` (`clippy.toml`). CI already runs it.
- `tests/it/layers.rs` checks the two new layers, and that `main.rs` doesn't use `internals`.
- `tests/it/library.rs` is a program that uses only public names. It checks results and events in
  order, a failed run's report, the lock error, two projects running at once, and that a run can be
  spawned.

## What a user sees

Three small differences, each an improvement:

1. `pqflow compile` gives a warning about `pqflow.toml` once. It loads the project twice today and
   warns twice. `run --watch` also stops repeating them when it starts.
2. `pqflow test` prints its freshness lines before it finds that the column checks can't run, for
   example because no model is built. Today they are only in the results file.
3. `--results` also writes its file when a file in `data_tests/` can't be read.

## Risks

- **A changed fingerprint would rebuild every user's models.** The state hashes the `Debug` text of
  settings. No setting is renamed or gets a field, and the tests in `state` pin the hashes.
- **A lost or reordered line.** 50 commands were run with the program before and after, with their
  output, errors and exit codes compared. Only difference 1 showed.
- **Tests that CI alone can run.** Those with servers aren't run on this machine. Their code
  type-checks with every feature but `duckdb`.

## Done when

- The three checks pass (`cargo fmt`, Clippy, `cargo test`), and Clippy with
  `--features postgres,cluster,google-sheets,substrait`.
- No test is removed or skipped. Existing tests change in names and arguments, and where they
  matched the final newline of a report.
- `docs/library.md` explains the interface, and `CLAUDE.md` says that only `main.rs` prints.

## Left out

- Connectors from other crates (step 3).
- Error types to match on, beyond `LockHeld`. They need a list of what callers want to tell apart.
- Publishing to crates.io, and leaving `clap` out of the library's dependencies.
- Splitting pqflow into several crates.
