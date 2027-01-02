What `pqflow run` does from start to finish, and what is left behind if it stops halfway.

```mermaid
flowchart TD
  load[Load the project<br/>config, DAG, settings] --> guard[Check that no output overlaps a source]
  guard --> lock[Lock output_dir]
  lock --> check[Check variables,<br/>destinations and SQL tests]
  check --> open[Read the run state, and open the sources<br/>of the models that aren't up to date]
  open --> ready
  subgraph loop [For each model, up to --jobs at a time]
    direction TB
    ready{The models it reads are done.<br/>Is it up to date?} -- no --> build[Build it:<br/>stage the rows, then put them in place]
    build --> save[Save the run state]
    save --> test[With --test: run the tests<br/>that waited for it]
    ready -- yes, skip it --> test
    test --> publish[Publish it, unless its table has these rows<br/>or a test holds it back]
    test -. the models that read it can start .-> ready
  end
  publish --> done[Summary]
```

## Before anything is written

Loading a project checks all of it: every setting, the rules between settings, the graph, the tests and metrics. A typo in one model fails before another is built, and so does a key of `pqflow.toml` that pqflow doesn't know. When several models have mistakes, the error names the first of each.

Then, in this order, `run`:

1. refuses to start if an output would land on or inside a source, so a mistyped `output_dir` can't delete raw data;
2. locks `output_dir` (a remote one only with `remote_lock = true`), so a second `run`, `compact`, `rollback`, `rename` or `clean --yes` fails instead of interfering, unless it waits with `--wait`. Of a remote one, `rollback` doesn't take the lock yet;
3. checks that every `$key` the selected models use has a value;
4. refuses a `publish` to a type that this build has no feature for;
5. with `--test`, reads the SQL tests, and stops if one can't be parsed;
6. reads the run state, stops if a `pqflow rename` was killed before its end, and decides which models are up to date;
7. opens the sources that the others read, and only those, up to eight at the same time. Nothing is opened for a model that is
   skipped, so a run with nothing to do is quick however many files a source has. A view is planned by every run, so what a
   selected one reads is always opened. Of a folder in remote storage pqflow downloads only the files that no run has seen, to find their columns;
8. checks that the unselected models they read have been built.

`run --defer <output_dir>` comes before all of them. It reads the run state of that other folder, compares the definition of each model with the one it was built with there, and leaves out the models that are the same, with all they read, and aren't built here. The run then reads their files over there, as it reads those of models outside a selection, and measures them like any input: when production builds one again, what was built here from it is out of date. Nothing is written there, and no lock is taken: a run over there that replaces a local output at that moment can make this one fail, and the next one repairs it.

`run --sample <length>` changes what the sources are: each is registered with a filter on its newest days, so everything after that works as always. It starts from an empty run state and builds every selected model. The run state says that it is a sample, and is saved before the first output changes, so that a run which dies halfway can't leave a sample that looks like the whole. An ordinary run stops when it finds that mark, and a sample stops when it finds outputs without it.

`run --dry-run` does these steps without the lock and without opening a source, and prints what it decided in step 6 with the reasons.

## Which model runs when

A model starts as soon as every model it reads is built or skipped, so a slow one holds up only what reads it. Up to `--jobs` things happen at a time: builds, one test and one publish. Of several that are ready, those with the fewest models before them start first; with `-j 1` the run goes through the graph stage by stage. Models that are published `together` wait for the last of them, and count as one publish.

## Deciding what to skip

A model is up to date when its fingerprint matches the run state, its source files and upstream outputs are the same as last time, nothing it reads was changed by this run, and its output still exists. An incremental model that ran but added no rows, or a `lookback` or `refresh` model that rewrote no partition, changed nothing, so its readers are still skipped.

Comments and spaces in the SQL don't count. When the SQL or the settings of a table have changed and its sources haven't, its staged output is compared with the old one just before it takes its place, for each reader in the columns that it used in its last build. The comparison is a sum of hashes of the rows, so it takes one look at each output and the order doesn't matter. A reader with the same sum is skipped if its SQL still gives the same plan, which a new column can change, as with `SELECT *`. If the run ends before that, the reader is built next time.

Of a source that is a folder, only the files that it reads count, so a `.DS_Store` or a marker file builds nothing again. Files are compared by **modification time and size**, plus the ETag in object storage. Contents aren't read. That makes the check quick, and it is why a file changed without a new time or size goes unnoticed. `--full` is the way around it. The state keeps one hash per source or model read, not the list of files, so a source of thousands of files doesn't make it large.

Some models can't be judged from outside, so they are never skipped: those that read a database, a Google Sheet, a web API or an `https://` file, and `refresh` models, whose partitions come due with time. A model that uses `now()` is built on every run and one that uses `current_date` once a day: see [Models that ask for the time](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md#models-that-ask-for-the-time).

Inputs are measured **before** a model is built. A file that changes while the model runs therefore looks changed next time, and the model is built again. Each is measured before the first model that reads it, so a source that ten models read is listed once for all of them. One that has changed is listed twice: at the start, which shows that its models aren't up to date, and before they are built.

The state also remembers models that have gone from the project. When a model that keeps a history is built for the first time and the output of such a one is still there, the run warns, as it may be the same model under [another name](https://github.com/nandanthakur/pqflow/blob/main/docs/outputs.md#renaming-a-model). No run deletes what they left: [`pqflow clean`](https://github.com/nandanthakur/pqflow/blob/main/docs/outputs.md#what-deleted-models-leave) lists it, and removes it when asked to.

## Writing safely

Rows are never written straight into an output. They go to a staging place first and move only when the whole write has succeeded, so a model that fails keeps its previous output.

How they move depends on where the output is:

| Output | How it is replaced |
|--------|--------------------|
| Local | files or directories are renamed into place |
| One file in object storage | one copy over the old object; S3 can't copy more than 5 GB at once, so a larger file is uploaded again in parts |
| A directory in object storage | by the run state, below |

Object stores can't rename a directory. So for those outputs the run state lists the exact objects that make up each one, and pqflow reads only what is listed:

```mermaid
sequenceDiagram
  participant R as pqflow run
  participant B as Bucket
  participant S as Run state
  R->>B: upload new objects under fresh names
  Note over B: readers still see the old list
  R->>S: save the state with the new list
  Note over S: the output changes here, all at once
  R->>B: delete the objects no longer listed
```

A run that dies before the save leaves the old rows. One that dies after it leaves the new rows, and the model's next run removes the leftovers. pqflow never reads a mix. Another tool that lists the folder itself can, so let it read between runs.

## Leaving bad rows out

A check with `severity = "quarantine"` takes the rows that fail it out of the SELECT's result as they pass, and writes them to `.quarantine/<model>.parquet`. The SELECT runs once.

The two files can't change in one step, so the quarantine goes first. An append finds its new rows by the newest `updated_at` of the output. Were the output first and the run killed in between, no later run would read the bad rows again. This way round, the next run reads the same rows and replaces them in the quarantine. The rows are taken out before a merge looks for the newest of each key, so a bad new version doesn't replace the last good one. What a run replaces in the quarantine follows what it reads: a table all of it, a `lookback` or `refresh` the bad rows of the partitions it computes, a merge those of the keys for which it knows a newer version. A history keeps each bad version until it is read again and is good. [Bad rows in quarantine](https://github.com/nandanthakur/pqflow/blob/main/docs/testing.md#bad-rows-in-quarantine) has the rules, and says which checks can do this.

## Testing on the way

`pqflow run --test` puts the column checks and SQL tests of the selected models inside the loop. A test runs as soon as the last model it reads is built, next to the builds of models that don't read what it tests. A model waits for the tests of what it reads, except for a test that also reads something built later. The tests that read only sources come first, before any model that reads one of those, and when one fails none of these models is built ([Test the sources first](https://github.com/nandanthakur/pqflow/blob/main/docs/testing.md#test-the-sources-first)). When a test of a model fails:

- the models it reads aren't published, so the tables, files and sheets they are copied to keep the old rows;
- the models that read those aren't built, and keep their previous output;
- everything else is built, tested and published as usual, and the run exits non-zero at the end.

A test that compares a model with one that the run left out can't say which side is wrong. If the other one failed or wasn't built, the test doesn't run. If it isn't selected, pqflow compares its files and those of its sources with the run state, and only warns if they have changed or can't tell. In both cases nothing is held back: [Tests that compare models of different days](https://github.com/nandanthakur/pqflow/blob/main/docs/testing.md#tests-that-compare-models-of-different-days).

```
✓ stg_orders                     view                 2ms
✓ daily_revenue            1,460 rows    12.4 KB    467ms  -> ./target/pqflow/daily_revenue.parquet
✗ sql  no_negative_revenue  477 failing rows
    data_tests/no_negative_revenue.sql
- by_country     not built: reads 'daily_revenue', which failed its tests
tests: 4 passed, 1 failed
```

The failing model's own Parquet output has already been replaced by then, so whoever reads the files directly sees the bad rows. A model with [`replace = "after_tests"`](https://github.com/nandanthakur/pqflow/blob/main/docs/testing.md#test-before-replacing-replace) is tested between its last staged row and the first change to its output, so a failure leaves the old one in place. The run state knows nothing of tests: a model that is up to date is tested again on the next `run --test`, and stays held back until it passes. [Test during the run](https://github.com/nandanthakur/pqflow/blob/main/docs/testing.md#test-during-the-run) has the details.

## If something stops halfway

| What happened | What is left |
|---------------|--------------|
| A model's SQL fails | its previous output. Models already running finish, and nothing new starts. With `--keep-going` only what reads the model isn't built |
| A source can't be opened | everything, as no model has started. With `--keep-going` only what reads the source isn't built |
| A database hangs up while a model reads it, or sends nothing for longer than its `timeout` | the previous output, while the model is built again, up to three more times. [Databases](https://github.com/nandanthakur/pqflow/blob/main/docs/sources.md#databases) says which ones |
| The process is killed while writing | staged files, removed the next time that model runs |
| The process is killed between the quarantine and the output | the new bad rows, next to the old output. The next run of the model replaces them |
| A model fails its tests with `--test` | its new output, but the old rows where it is published and in the models that read it |
| The same, with `replace = "after_tests"` | its old output, everywhere. The next run builds and tests it again |
| The process is killed while others are built | the outputs that were done, recorded in the state, so the next run skips them |
| A `lookback` or `refresh` run fails between partitions of a local output | some partitions new, some old; the next run compares again and finishes |
| The process is killed while `erase_when` erases a key | the old output, perhaps without its snapshots, or the new one. The quarantine may have lost the key already. The next run finishes, the published copy included |
| Publishing fails | the Parquet output is in place, and a Postgres table keeps its old rows; the next run only repeats the copy. [Publishing](https://github.com/nandanthakur/pqflow/blob/main/docs/outputs.md#publishing-to-postgres) says what each other destination keeps |
| Publishing over HTTP fails between two requests | what the server took. The next run sends all rows again, and with `delete_url` the keys of all rows that are gone: pqflow keeps those that the server may have |
| Azure gives up on a copy it had accepted | a directory output keeps its rows; a single file stays empty until the next run builds it again |
| The data catalogue of `--openlineage` can't be reached | nothing: the run warns once and goes on without it |
| Two runs overlap on a remote `output_dir` | the one that saves second fails with `two runs overlapped`. With `remote_lock = true` the second one fails at its start instead |

A local state is saved after each model, and before its tests and its publish, so a test or a publish that is cut short never costs a build. With a remote `output_dir` each save is a request, so results are saved together: when the next models start, when a stage of the graph is done, and at the end. A run that is killed in between builds those models again.

**Reference:** [Running models](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md) and [Output safety](https://github.com/nandanthakur/pqflow/blob/main/docs/outputs.md#output-safety). In the code: [`runner/run_loop.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/runner/run_loop.rs), [`runner/testing.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/runner/testing.rs) and [`remote_output.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/outputs/remote_output.rs).
