# Module layers

Step 1 of 3 towards pqflow as a library that other projects build on. Step 2 is a library
interface (`Project::load(path)?.run(options)`, no printing outside the command line). Step 3 is
connectors that other crates can add. Each has its own spec; neither is part of this one.

## Problem

`src/` has 52 modules side by side, and nothing says which may import which.

- Three groups of modules import each other in a loop, so none of their members can be read, tested
  or moved alone:
  1. `outputs`, `parquet_write`, `partition_case`, `write_checks`, `row_cache`, `local_output`,
     `snapshot`, `query`
  2. `output_types`, `source_columns`
  3. `compile`, `unit_tests` and the crate root, through `load_project`
- Code that opens or stores data imports code that runs commands: `sources` and `snapshot` need
  the run state and `query`, `state` needs `publish`, `compact` needs `report`.

## Goal

A folder per layer. A module imports its own layer and the ones below it, never one above, and the
modules of a layer have no loops. A test fails when either rule is broken.

Behaviour does not change: not the command line, `pqflow.toml`, the printed lines, the output files,
or the state file.

## Layers

Lowest first.

| Layer | What it is | Modules |
|---|---|---|
| `util` | Knows nothing of configs, models or files | `column_types`*, `expand`, `files`, `sql`, `units`* |
| `storage` | Paths and what is at them, local or remote | `azure_copy`, `location`, `lock`, `object_copy`, `parquet_footer`, `web` |
| `database` | The database types and their tables | unchanged, stays in `src/database/` |
| `project` | What a project says | `config`, `dag`, `output_paths`, `session`, `settings`, `vars` |
| `connectors` | Opening sources as tables | `arrow_source`, `excel`, `google_sheets`, `sheet_source`, `source_columns`, `sources` |
| `outputs` | The Parquet outputs and the state that describes them | `compact`, `executed_plans`*, `local_output`, `output`, `output_types`, `output_write`, `parquet_write`, `partition_case`, `partition_types`, `remote_output`, `row_cache`, `snapshot`, `state`, `write_checks` |
| `engine` | What the commands do | `as_of`*, `checks`, `cluster`, `compile`, `data_tests`, `gen`, `load`*, `metrics`, `publish`, `query`, `report`, `results`, `runner`, `test_select`, `unit_tests`, `watch` |
| `describe` | Describing a project without changing it | `catalog`, `inspect`, `lineage` |

\* New, made only of code that moves out of an existing module. `src/main.rs` (the command line) and
`src/lib.rs` are above every layer.

Three placements are less obvious:

- **`database` is below `project`**, not in `connectors`. The config is checked against the list of
  database types, and a type keeps its description and its reader in one file. Splitting them now
  would be undone by step 3, which replaces the list with a registry.
- **`session` is in `project`.** It turns the project's `memory_limit` into a DataFusion session,
  and both `connectors` and `outputs` need one.
- **`outputs.rs` becomes `outputs/output.rs`.** It holds `Output`, and Clippy refuses a module inside
  one of the same name.

## What moves between modules

No function changes what it does. These move so that imports go down:

| Item | From | To | Ends |
|---|---|---|---|
| `Plans`, `Blocks` | `parquet_write` | `executed_plans` (new) | loop 1 |
| `sort_exprs(model)` | `parquet_write` | `Model::sort_exprs` in `dag` | loop 1 |
| `move_to_keep` | `snapshot` | `local_output` | loop 1 |
| `context_as_of`, `query_as_of` | `snapshot` | `as_of` (new) | loop 1; `snapshot` → `query`, `sources` |
| `comparable`, `portable_type` | `output_types` | `column_types` (new) | loop 2 |
| `plan` | `compile` | `plan_as_view` in `query` | loop 3 |
| `load_project`, `load_project_with` | `lib` | `load` (new) | loop 3 |
| `Reads`, `reads` | `state` | `dag` | `sources` → `state` |
| `Published` | `publish` | `state` | `state` → `publish` |
| `thousands`, `human_bytes`, `duration` | `report` | `units` (new) | `compact` → `report` |

## Public names

The layers are private, except `database`. `lib.rs` re-exports every module that is public today
under the name it has today, so `pqflow::runner`, `pqflow::config` and the rest still work.
`main.rs` and `tests/` keep those names.

One name moves: `snapshot::context_as_of` and `snapshot::query_as_of` become `as_of::…`. Two test
files and `main.rs` follow. The re-exports are a bridge to step 2, which decides what is public.

Code in `src/` must not use the re-exports, because they hide the layer. The test refuses them.

## Enforcement

`tests/it/layers.rs` reads the files of `src/` and fails when:

- a file is in no layer,
- a `crate::` path names a higher layer, or doesn't start with a layer,
- modules of the layers import each other in a loop.

It uses the standard library alone and names the file and the import in its message. It looks at
`crate::` paths only: `super::` stays inside a module and its submodules in this code.

Crates would enforce the layers in the compiler. They would also make most `pub(crate)` items public
before steps 2 and 3 settle the interfaces, so they wait until after step 3.

## Risks

- **A changed fingerprint would rebuild every user's models.** The state hashes the `Debug` text of
  settings, which holds type names but not module paths, so moving a type is safe. Renaming one is
  not, and nothing here is renamed. Tests in `state` pin the hashes.
- **Unmerged branches conflict.** There are no open pull requests. Git follows a moved file when it is
  otherwise unchanged, so the moves are a commit of their own with only import lines changed.
- **Optional features hide errors.** `postgres`, `cluster`, `substrait` and `google-sheets` gate code
  in files that move, so Clippy runs with them too.

## Done when

- `cargo fmt --all -- --check`, `cargo clippy --all-targets --locked -- -D warnings` and
  `cargo test --locked` pass, with every test that exists today and none skipped.
- Clippy passes with `--features postgres,cluster,google-sheets,substrait`.
- The only changes to existing tests are the two `as_of` paths, the `mod layers;` line and a
  path in a comment of `tests/it/lock.rs`.
- `CLAUDE.md` describes the layers and calls pqflow a product, not a learning project.

## Left out

- Any change to the interface of the library, or to where it prints (step 2).
- `Source` and `Destination` traits, and a registry (step 3).
- Splitting large files. `state.rs` is 1,460 lines, but 600 of them are its tests, and splitting it
  here would hide its move in the diff.
