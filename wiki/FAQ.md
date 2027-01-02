### Do I need a database or a warehouse?

No. pqflow is one program that reads your data, runs the SQL and writes Parquet. Databases can be sources, and a result can be [published](https://github.com/nandanthakur/pqflow/blob/main/docs/outputs.md#publishing-to-postgres) to one, to a file, over HTTP or to a Google Sheet, but neither is needed.

### How big can the data be?

One machine does the work, and sorts and aggregates [spill to disk](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md#memory-limits) when a `memory_limit` is set. A join whose one side doesn't fit is built once more by sorting both, which is slower and spills too. For models that read tens of gigabytes from S3 and return little, there is an optional [Ballista cluster](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md#large-models-on-a-cluster).

### Why was my model skipped?

Its SQL, settings and inputs are the same as in the last run, going by file times and sizes, and it doesn't ask for the time with `now()`. `pqflow run --full` runs it regardless. `pqflow run --dry-run` gives the reason for each model, and [[How a Run Works]] has the exact rule.

### Why is my model never skipped?

It reads something pqflow can't check from outside (a database, a Google Sheet, a web API, an `https://` file), it uses `refresh`, it asks for the time with `now()`, or it is a view.

### My incremental model has the same row twice. Why?

A plain incremental model appends. A changed row with a newer `updated_at` is added as another row. Set `unique_key` to merge by key; see [[Choosing an Update Strategy]].

### I changed an incremental model's SQL. What now?

Run `pqflow run --select <model> --full-refresh`. Existing rows aren't recomputed otherwise, and `--full` doesn't do it either. The run after the change warns when rows written by the old SQL stay. The rebuilt output has only what the source still has: if older rows are gone there, set `keep_snapshots` first, or don't rebuild. With `full_refresh = false` the model is safe from a `--full-refresh` by mistake.

### How do I try a change without touching production?

Give the run an `output_dir` of its own, and read the models that haven't changed from production: `pqflow run --defer s3://warehouse/prod --no-publish`. Then `pqflow diff <model> s3://warehouse/prod` shows which rows are different. With `pqflow run --sample "3 days"` a project is tried with the last days of its data. See [Try a change](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md#try-a-change-without-building-everything).

### I renamed or deleted a model. What about its output?

It stays. After a rename, `pqflow rename <old> <new>` gives it to the new name, which matters for a model that keeps a history: do it before the next run. After a delete, `pqflow clean` lists what is left, and `--yes` removes the files: see [What deleted models leave](https://github.com/nandanthakur/pqflow/blob/main/docs/outputs.md#what-deleted-models-leave).

### Can I undo a run?

With `keep_snapshots` set beforehand, yes: `pqflow rollback <model>`. It covers outputs that were replaced whole, not appends. For those, in object storage, use the bucket's versioning.

### Can I keep bad rows away from a dashboard?

Yes. With `pqflow run --test`, a model that fails a column check or a SQL test isn't published, and the models that read it aren't built. Its own Parquet file is replaced before it is tested, unless the model sets [`replace = "after_tests"`](https://github.com/nandanthakur/pqflow/blob/main/docs/testing.md#test-before-replacing-replace). Without that, this doesn't protect tools that read the files directly.

To leave out only the bad rows, give the check `severity = "quarantine"`. They go into a file of their own, and the output, the published table and later models get the good ones. A model with `unique_key` keeps the last good version of a row whose new one is bad: [Bad rows in quarantine](https://github.com/nandanthakur/pqflow/blob/main/docs/testing.md#bad-rows-in-quarantine).

### Can two runs happen at once?

Not on one `output_dir`. A local one is locked, and the second run fails. A remote one is locked too if the project sets `remote_lock = true`; without it, keep your scheduler from overlapping runs.

### Can other tools read the outputs?

Yes, they are ordinary Parquet files, with Hive-style folders when partitioned. In object storage, let other tools read directory outputs between runs, because they can see old and new files together during one.

### Where do credentials go?

In environment variables, never in `pqflow.toml`: `AWS_*`, `GOOGLE_*` and `AZURE_*` for storage, and `connection = "${ORDERS_DB_URL}"` for a database. Don't pass secrets through `--vars`: those values are written to the state file.

### Can I use several databases of the same type?

Yes, any number. Give each a name in `[connections]`, such as `shop` and `billing`, and write `connection = "shop"` in the sources that read it. A model can join tables of all of them: see [Connections](https://github.com/nandanthakur/pqflow/blob/main/docs/configuration.md#connections).

### My database source says it needs a feature. What does that mean?

Database support is compiled in by choice. Build with the feature named in the message, for example `cargo install --path . --features postgres`. The container image already has [several of them](https://github.com/nandanthakur/pqflow/blob/main/docs/sources.md#databases).

### How do I schedule it?

pqflow has no scheduler. Run `pqflow run && pqflow test` from cron, a Kubernetes CronJob or a cloud job; both exit non-zero on failure. If you publish models, use `pqflow run --test && pqflow test`. [Deploying](https://github.com/nandanthakur/pqflow/blob/main/docs/deploying.md) has recipes.

### Is there a container image?

Yes: `ghcr.io/nandanthakur/pqflow`. Pin a version, such as `v0.5.0`, rather than `latest`. From 0.3.0 on it runs on amd64 and arm64 machines, and each [release](https://github.com/nandanthakur/pqflow/releases) has the program by itself, for Linux.

### Can I upgrade without surprises?

A release whose middle number stays the same breaks nothing, except 0.4.4. When it is raised, the [changelog](https://github.com/nandanthakur/pqflow/blob/main/CHANGELOG.md) says under "Breaking" what to do. [What stays the same between releases](https://github.com/nandanthakur/pqflow/blob/main/docs/compatibility.md) lists what you can rely on.

### Something else went wrong

[Troubleshooting](https://github.com/nandanthakur/pqflow/blob/main/docs/troubleshooting.md) lists error messages with their fixes. If yours isn't there, [open an issue](https://github.com/nandanthakur/pqflow/issues).
