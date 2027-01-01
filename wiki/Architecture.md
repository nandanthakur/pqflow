A map of the code: which part does what, and the rules that keep the parts apart. Each module explains itself in the `//!` comment at its top. To read them all as one site:

```bash
dev/run exec cargo doc --no-deps --document-private-items
```

## The parts

```mermaid
flowchart LR
  cli[main.rs<br/>command line] --> api[interface/<br/>Project]
  api --> load[engine/load.rs]
  load --> config[project/config/<br/>pqflow.toml and headers]
  load --> dag[dag.rs<br/>models and what they read]
  load --> settings[settings.rs<br/>rules between settings]
  load --> types[connectors/<br/>databases, Google Sheets,<br/>web APIs, files, HTTP]
  api --> runner[engine/runner/<br/>run_loop.rs]
  api --> read[query, test, metrics,<br/>catalog, compile, inspect]
  runner --> schedule[schedule.rs<br/>which model is next]
  runner --> state[state.rs<br/>what is up to date]
  runner --> sources[inputs/sources.rs]
  read --> sources
  sources --> files[files: local, https://,<br/>object storage]
  sources --> traits[project/connector.rs<br/>the traits Source<br/>and Destination]
  runner --> gate[testing.rs<br/>run --test]
  gate --> tests[checks.rs<br/>data_tests.rs]
  read --> tests
  runner --> cluster[cluster.rs<br/>SELECTs on Ballista]
  runner --> write[output_write.rs<br/>parquet_write.rs]
  write --> remote[remote_output.rs]
  runner --> pub[publish.rs] --> traits
  types -. implement .-> traits
  runner --> events[events/<br/>lines and JSON]
```

| Part | Start reading at |
|------|------------------|
| Command line | [`main.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/main.rs) |
| The library, a method per command | [`interface/project.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/interface/project.rs) |
| Loading and checking a project | [`load.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/load.rs), [`config.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/project/config.rs), [`settings.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/project/settings.rs) |
| The graph | [`dag.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/project/dag.rs) |
| Sources | [`sources.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/inputs/sources.rs), [`databases.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/connectors/databases.rs) |
| Running models | [`runner/run_loop.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/runner/run_loop.rs) and [`schedule.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/runner/schedule.rs), then [`build.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/runner/build.rs) and [`write.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/runner/write.rs) |
| Types of source and destination | [`connector.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/project/connector.rs), the traits, and [`built_in.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/connectors/built_in.rs), the list |
| Publishing | [`publish.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/publish.rs), [`databases/destination.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/connectors/databases/destination.rs) |
| Skipping | [`runner/prepare.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/runner/prepare.rs), [`state.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/outputs/state.rs) |
| Trying a change | [`runner/due.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/runner/due.rs), which models are built and why, [`runner/dry_run.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/runner/dry_run.rs), [`defer.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/defer.rs), [`diff.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/diff.rs) and [`sampled.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/inputs/sampled.rs) |
| Outputs | [`output.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/outputs/output.rs), [`output_write.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/outputs/output_write.rs), [`remote_output.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/outputs/remote_output.rs) |
| Tests | [`checks.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/checks.rs), [`data_tests.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/data_tests.rs), [`unit_tests.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/unit_tests.rs), then [`runner/testing.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/runner/testing.rs) for `run --test` and [`test_select.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/test_select.rs) for `test --select` |
| What a command reports | [`event.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/events/event.rs), [`report.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/events/report.rs) for the printed lines [`json.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/events/json.rs) for `--events` and [`openlineage.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/events/openlineage.rs) for a data catalogue |

The full list, one line per module, and where new code goes are in [Architecture](https://github.com/nandanthakur/pqflow/blob/main/docs/architecture.md) in the docs.

## Rules worth knowing

**One place per job.** Several modules exist so that a rule can't be forgotten:

- `parquet_write::write_staged` is the only Parquet writer, so every kind of write gets the model's Parquet settings, sort order and portable column types.
- `Output` in `outputs/output.rs` is the one place that knows whether a model is built and which files count as its output.
- `ModelSettings` in `project/config/models.rs` is the one list of model settings. Headers and `pqflow.toml` are both read from it.
- `connectors/built_in.rs` is the one list of pqflow's own types of source and destination. A program that uses pqflow as a library adds its own in the same way.
- `object_copy::copy` is the one way to copy a remote object, so every copy handles files over 5 GB on S3 and copies Azure finishes later.

**Imports go one way.** The code is in layers: `util`, `events`, `storage`, `project`, `inputs`, `connectors`, `outputs`, `engine`, `describe` and `interface`. A module imports its own layer and earlier ones, never a later one, and a test checks it. `inputs`, which opens the sources of a project, and `connectors`, the types of source and destination, know each other only by the traits in `project/connector.rs`.

**What was put in order stays so.** [`structure.rs`](https://github.com/nandanthakur/pqflow/blob/main/tests/it/structure.rs) fails when a function takes a project in pieces, when a module other than `engine/load.rs` imports the connectors, or when a file grows too long. [Issue 231](https://github.com/nandanthakur/pqflow/issues/231) has what is left of it.

**DataFusion first.** SQL and the DataFrame API are preferred over hand-written Arrow code.

## Design decisions

**Why does the run state list the files of remote outputs?** Object stores can't rename a directory. A list that is saved in one step makes the replacement a single moment. See [[How a Run Works]].

**Why does pqflow write its own SQL for databases?** The library's own query read out-of-range Postgres timestamps as 1970, refused a whole table over one column type, and compared text by the database's rules. pqflow writes the `SELECT` and pushes down only the filters that are safe ([`shared/select.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/connectors/databases/shared/select.rs)).

**Why does a Postgres or MySQL scan wait for the join?** A large table joined to a small one is asked only for the rows that can match. The keys are known once the join has read its small side, so the query is written when the join first asks for rows ([`shared/join_keys.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/connectors/databases/shared/join_keys.rs)).

**Why do cluster workers only compute?** A worker that writes files leaves duplicates behind when it dies. So the rows come back, and pqflow sorts, writes and swaps the output itself ([`cluster.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/cluster.rs)).

**Why does watch mode poll?** Comparing times and sizes needs no extra dependency, and tests don't depend on timing ([`watch.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/engine/watch.rs)).

**Why is `lookback` held in memory?** The SELECT runs once, then its rows are compared with what is on disk and written. With a `memory_limit` they go to temporary files instead ([`row_cache.rs`](https://github.com/nandanthakur/pqflow/blob/main/src/outputs/row_cache.rs)).

## How it got here

pqflow was built in numbered milestones, from ordered runs (M1) on. The [roadmap](https://github.com/nandanthakur/pqflow/blob/main/docs/roadmap.md) lists them as they were planned. Comments and tests sometimes mention those numbers.
