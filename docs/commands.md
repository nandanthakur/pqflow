# Commands

Every command and flag. The [README](../README.md) has the short list.

| Command | What it does |
|---------|--------------|
| `pqflow gen-data [--orders N] [--customers N]` | Writes sample `orders` and `customers` Parquet files to `data/` (default: 100,000 and 1,000 rows) |
| `pqflow run` | Builds every model in dependency order |
| `pqflow run -s <selector>` | Builds part of the graph: a model, `tag:<tag>` or `path:<folder>`, with `+` for what it reads or what reads it ([selectors](running.md#run-part-of-the-graph)) |
| `pqflow run -j <N>` | Builds at most N models at once (default: one per CPU) |
| `pqflow run --watch` | Rebuilds what changes until you press Ctrl-C ([watch mode](running.md#watch-mode)) |
| `pqflow run --full` | Runs every selected model, even one that is up to date; incremental models still add to their output |
| `pqflow run --full-refresh` | Rebuilds incremental models from scratch, [without the rows that the source no longer has](models.md#incremental-models) (`refresh` models: refreshes every partition that is not frozen; `keep_history` models: keeps the history; models with [`full_refresh = false`](models.md#keeping-rows-that-the-source-forgets-full_refresh): an ordinary run) |
| `pqflow run --include-frozen` | Also rebuilds the frozen partitions of `refresh` models ([tiered refresh](models.md#tiered-refresh-refresh)) |
| `pqflow run --test` | Also runs the tests of the sources, before a model reads them, and of the models: one that fails isn't published, and what reads it isn't built ([test during the run](testing.md#test-during-the-run)) |
| `pqflow run --keep-going` | After a failure, still builds the models that don't read what failed; the run ends with an error as well ([when something fails](running.md#when-something-fails)) |
| `pqflow run --vars key=value` | Sets a model variable `$key`; repeatable. Also on `compile`, `query` and `test` ([variables](models.md#variables)) |
| `pqflow run --dry-run` | Shows which models a run would build and why, and writes nothing ([see what a run would do](running.md#see-what-a-run-would-do)) |
| `pqflow run --defer <output_dir>` | Reads the models that haven't changed from another `output_dir`, such as that of production, and builds only the others ([try a change](running.md#try-a-change-without-building-everything)) |
| `pqflow run --sample <length>` | Reads only the last days of each source, such as `"3 days"`, into an `output_dir` of its own, and publishes nothing ([try a project with a few days of data](running.md#try-a-project-with-a-few-days-of-data)) |
| `pqflow run --no-publish` | Publishes nothing; what is built waits for a run without it ([try a change](running.md#try-a-change-without-building-everything)) |
| `pqflow run --wait <length>` | If another command writes to the `output_dir`, waits for it, such as `"10 minutes"`, instead of failing at once ([wait for another run](running.md#wait-for-another-run)) |
| `pqflow run --explain` | Prints each model's physical plan before running it |
| `pqflow run --analyze` | Prints each built model's executed plan with per-operator metrics after it writes |
| `pqflow run --results <file>` | Also writes a JSON account of every model's outcome to a local file ([results file](running.md#results-file)) |
| `pqflow run --events <file>` | Also writes a line of JSON for each thing that happens, as it happens; `-` is standard output. ([follow a run](running.md#follow-a-run-from-a-program)) |
| `pqflow run --openlineage <file or address>` | Also tells a data catalogue what each model reads and writes, as OpenLineage events ([tell a data catalogue](running.md#tell-a-data-catalogue)) |
| `pqflow inspect <model> [--json]` | Shows how a built output is laid out and which settings its numbers point to ([inspect](outputs.md#inspect-an-output)) |
| `pqflow compact --events <file>`, `pqflow test --events <file>` | The same for these two |
| `pqflow compact [model]` | Rewrites directory outputs into fewer files ([compaction](outputs.md#compaction)) |
| `pqflow test [--unit] [--vars key=value]` | Runs the unit tests, source freshness limits and column checks from `pqflow.toml`, then the SQL tests in `data_tests/`; `--unit` runs only the unit tests ([data tests](testing.md#data-tests), [unit tests](testing.md#unit-tests)) |
| `pqflow test -s <selector>` | Runs only the tests of part of the graph ([selectors](testing.md#test-part-of-the-graph)) |
| `pqflow test --results <file>` | Also writes a JSON account of every test's outcome to a local file; works with `--unit` ([results file](running.md#results-file)) |
| `pqflow query [--vars key=value] "<sql>"` | Runs any SQL against sources and built models; `quarantine.<model>` has the rows a model [left out](testing.md#bad-rows-in-quarantine) |
| `pqflow query --as-of <run-id> "<sql>"` | Same, with models read from their snapshot of that run ([snapshots](outputs.md#snapshots-and-rollback)) |
| `pqflow diff <model> <output_dir> [--exit-code]` | Shows how a built output differs from the one in another `output_dir`; with `--exit-code` a difference is an error ([compare](running.md#compare-with-another-output)) |
| `pqflow rollback <model>` | Restores a model's newest snapshot as its output ([snapshots](outputs.md#snapshots-and-rollback)) |
| `pqflow rename <old> <new> [--replace]` | Gives the output of a model that is no longer in the project to the one with its new name ([renaming a model](outputs.md#renaming-a-model)) |
| `pqflow clean [--yes] [--tables]` | Lists what deleted models have left, and the tables that a model isn't published to any more. `--yes` deletes their files, and with `--tables` it also drops the tables ([deleted models](outputs.md#what-deleted-models-leave)) |
| `pqflow metric <name> [--by <dimension>]...` | Runs a named aggregate from `pqflow.toml`, optionally grouped ([metrics](metrics-and-catalog.md#metrics)) |
| `pqflow dag` | Shows the run order and what each model reads |
| `pqflow catalog` | Prints JSON describing every variable, source, model, metric and SQL test ([catalog](metrics-and-catalog.md#catalog)) |
| `pqflow compile [--substrait] [--vars key=value]` | Prints each model's reads and optimised plan; `--substrait` also writes Substrait plans ([compile](metrics-and-catalog.md#compile)) |

To work on a project outside the current directory, put `-p <dir>` before the command:
`pqflow -p ../my-project run`.
