# What stays the same between releases

A project that depends on a version of pqflow can move to the next one without surprises. This page says
what is promised, and [the changelog](../CHANGELOG.md) what changed.

- [Version numbers](#version-numbers)
- [What is promised](#what-is-promised)
- [What isn't](#what-isnt)
- [How something goes away](#how-something-goes-away)

## Version numbers
- **0.3.1 after 0.3.0** fixes and adds. Nothing that is promised below breaks.
- **0.4.0 after 0.3.0** may break something. The changelog names it under "Breaking", with what to do.
- **0.4.4 is an exception.** It breaks three things although only its last number is raised: unknown keys at the top level of
  `pqflow.toml`, source folders that are a Delta or Iceberg table, and a `207` when publishing over HTTP are errors. Each
  passed for a success before. Read "Breaking" in the [changelog](../CHANGELOG.md) before you move to it.

Pin a version: the tag in `Cargo.toml` or `cargo install`, and the image `ghcr.io/nandanthakur/pqflow:v0.4.4`,
not `latest`, which is the newest commit of `main`.

## What is promised

| | What you can rely on |
|---|---|
| **Command line** | The commands and flags of [Commands](commands.md) keep their names and what they do. A command exits with 0 when it succeeded, and with another number when not |
| **`pqflow.toml`** and `-- pqflow:` lines | A key keeps its name, its default and its meaning. A new version reads every file that the one before accepted without a warning |
| **SQL** | Models run on Apache DataFusion, and a new version of it can change a function or the type of a result. The changelog names the version of DataFusion |
| **Outputs** | A model's output stays at the same path, in Parquet that other tools read, partitioned in folders `column=value`. A new version reads, appends to and merges into what the one before wrote |
| **State file** | A new version reads the state of the one before, so a model that hasn't changed isn't built again. Where one has to be built once more, the changelog says which |
| **Snapshots** | `rollback` and `query --as-of` work on the snapshots of the version before |
| **[Results file](running.md#results-file)** | A field keeps its name, type and meaning while `version` is the same. New fields and new values of `status` can come at any time |
| **[Events](running.md#follow-a-run-from-a-program)** | As the results file, for the lines of `--events` and their `v`. New events and new fields can come at any time |
| **[Catalog](metrics-and-catalog.md)** | As the results file, but without a `version` |
| **[Rust interface](library.md)** | What `pqflow` exports, apart from `internals`, breaks only where the middle number is raised. Structs and enums can grow at any time, so start from `default()` and end a `match` with `_` |

The suite `upgrade` ([Development](development.md)) holds the outputs, the state and the snapshots to this:
it runs the new version on a project that the last release has built. `dev/run interface` compares the Rust
interface with that of the last release.

## What isn't
- **The text a command prints**, also of errors, of `--explain`, `compile` and `inspect`. For a program there are
  the exit code, `--results` and `catalog`.
- **The names of the files inside an output's folder**, how many there are, and their row groups. Read the folder.
- **What is inside the state file.** It is written for pqflow alone.
- **Going back to an older version.** It may refuse the newer state, and says so; `pqflow run --full` then starts
  again. Outputs aren't lost.
- **`pqflow::internals`**, which is for pqflow's own tests.
- **The version of Rust** that pqflow is built with. `rust-version` in `Cargo.toml` names the oldest one that works,
  and any release can raise it.

## How something goes away
1. A release brings what replaces it. The old way still works, prints a warning that names the new one, and is in
   the changelog under "Deprecated".
2. The next release that raises the middle number may take it out, under "Breaking".

A fix for wrong results or for a security problem doesn't wait for this. The changelog says so.
