The words the docs and the code use, in the order they build on each other.

```mermaid
flowchart LR
  src[(Sources)] --> stg[Models]
  stg --> out[(Parquet outputs)]
  out --> q[query / metric]
  out --> t[test]
  out --> pub[(Databases, files,<br/>HTTP, sheets)]
  out -. read by .-> stg
  t ~~~ gap["&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;"]
  style gap fill:none,stroke:none
```

**Project.** A folder with a `pqflow.toml` and a `models/` directory.

**Source.** A table pqflow reads and never writes: a file, a folder of files, a sheet, what a web API answers, or a database table. Each has a name under `[sources]`, and SQL uses that name.

**Model.** One `SELECT` in `models/<name>.sql`, or in a subfolder. The file name, without the folder, is the table name, and other models read it by that name.

**Setting.** How a model is built. It goes in a `-- pqflow: key=value` line at the top of the model file or under `[models.<name>]` in `pqflow.toml`. Setting the same key in both is an error, so there is one place to look.

**DAG.** The graph of which model reads which. pqflow parses each model's SQL to build it. A cycle is an error.

**Stage.** How deep a model is in the graph: one more than the deepest model it reads. A run doesn't wait for a stage to end. A model starts as soon as the models it reads are done, up to `--jobs` at a time; only with `-j 1` does one stage follow the other.

**Materialization.** What a model leaves behind:

- `table` (the default): the whole result, rewritten whenever it is rebuilt;
- `incremental`: an output that later runs add to or partly rewrite;
- `view`: nothing. The SQL is computed again by every reader.

**Output.** The Parquet a model wrote under `output_dir`: one file, or a directory if the model is partitioned or incremental.

**Publishing.** Copying a model's output, after it is built, to a database table, a file, an HTTP address or a Google Sheet, with the setting `publish`.

**Partition.** One `<column>=<value>/` folder of a directory output, set with `partition_by`.

**Watermark.** The newest `updated_at` value already in an incremental output. A plain append takes only rows after it.

**Run state.** `.pqflow-state.toml` in `output_dir`: for each model, a fingerprint of its definition and a hash of its inputs' files. It is how pqflow knows a model is **up to date** and can be skipped.

**Fingerprint.** A hash of a model's SQL, the settings that decide its output and the variable values it uses. A new fingerprint means a rebuild, unless only comments or spaces in the SQL have changed. The models that read a changed table are rebuilt only if its rows are others [in the columns that they use](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md#when-only-a-models-sql-has-changed).

**Snapshot.** A replaced output that was kept, with `keep_snapshots`. `pqflow rollback` restores one, and `pqflow query --as-of <run-id>` reads one.

**Quarantine.** The rows that a check with `severity = "quarantine"` has left out of a model's output. They are in a file of their own, which `pqflow query` reads as `quarantine.<model>`.

**Deferred model.** With `pqflow run --defer <output_dir>`, a model that hasn't changed and is read from the output of another run, such as that of production, instead of being built.

**Sample.** The outputs of `pqflow run --sample "3 days"`, which reads only the last days of each source. It has an `output_dir` of its own.

**Variable.** A `$key` in SQL with a value from `[vars]` or `--vars`. Values are bound as query parameters, not pasted into the text.

**Data test.** A check on real data: a column check, a SQL file in `data_tests/`, or a source's `freshness`. `pqflow test` runs them after a run. `pqflow run --test` runs the first two on the models it builds and the sources they read, and holds back what fails and what reads it.

**Unit test.** A check on a model's SQL, using rows written in `pqflow.toml`. It needs no data.

**Metric.** A named aggregate over one table, with the columns it may be grouped by, or the ratio of two such metrics.
