# Using pqflow as a library

A Rust program can load a project and run it without starting the `pqflow` program. It gets the
results as values and the progress as events, and the library prints nothing.

- [Add it](#add-it)
- [Run a project](#run-a-project)
- [A project without files](#a-project-without-files)
- [Errors](#errors)
- [Events](#events)
- [Other commands](#other-commands)
- [Your own sources and destinations](connectors.md)
- [What to expect](#what-to-expect)

## Add it
pqflow isn't on crates.io yet, so depend on the repository, at a release:

```toml
[dependencies]
anyhow = "1"
pqflow = { git = "https://github.com/nandanthakur/pqflow", tag = "v0.5.0" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The [optional sources](sources.md) are Cargo features here too, such as `features = ["postgres"]`.
Take DataFusion from `pqflow::datafusion`, so that both use the same version.

## Run a project
```rust
use pqflow::{Project, RunOptions};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let project = Project::load("path/to/project")?;
    let mut options = RunOptions::default();
    options.select = Some("top_customers+".parse()?);
    options.test = true;
    let report = project.run(&options).await?;
    for model in &report.models {
        println!("{}: {:?}, {:?} rows", model.name, model.status, model.rows);
    }
    Ok(())
}
```

The default options do what a plain `pqflow run` does, and each field is a
[flag of `run`](commands.md). To set [variables](models.md#variables), load the project with
`Project::loader("path/to/project").vars(["country=DE"]).load()?`.

## A project without files
A program that makes its models, from a database or a template, can give the loader their text:

```rust
let project = Project::loader("/data/warehouse")
    .config("[sources]\norders = \"raw/orders.parquet\"")
    .model("daily", "SELECT day, count(*) AS orders FROM orders GROUP BY day")
    .data_test("no_empty_day", "SELECT * FROM daily WHERE orders = 0")
    .load()?;
```

The texts are those that `pqflow.toml`, `models/daily.sql` and `data_tests/no_empty_day.sql` would have, with
`-- pqflow:` lines, `${NAME}` and variables, and the project does what it would do with these files. The
folder is still needed: relative paths start there, and the outputs go there. As these texts are in no file,
`path` in the catalog is null for them, and no `path:` selector finds them. Their tags work.

As soon as one of the three is called, no file of a project is read from the folder, so `config` is always
needed. `watch` needs files, and fails for such a project.

## Errors
`run` and `test` can fail halfway, so their error, `Failed`, has two fields: `error`, and the
`report` of what was done until then. `?` turns it into an ordinary error.

```rust
use pqflow::ErrorKind;

if let Err(failed) = project.run(&options).await {
    match failed.kind() {
        ErrorKind::LockHeld | ErrorKind::SourceUnavailable => retry_later(),
        ErrorKind::TestsFailed => tell_the_owner_of_the_data(&failed.report),
        _ => tell_the_author(&failed.error),
    }
    for model in &failed.report.models {
        // `status` says which models were built, which failed and which were not reached.
    }
}
```

The other methods return an `anyhow::Error`, whose text names the model or the source;
`pqflow::kind(&error)` gives its kind. The text can change in any release, the kinds don't:

| Kind | What happened | Can trying again help? |
|---|---|---|
| `InvalidProject` | `pqflow.toml`, a file of the project or a variable is wrong | no |
| `Sql` | the SQL of a model, a query or a test doesn't plan: a syntax error, an unknown column | no, unless a source has changed its columns |
| `SourceUnavailable` | a source is missing, didn't answer, or isn't in the form the project says | yes, when it is a server or a file that comes later |
| `Storage` | the output directory or the run state couldn't be read or written, or another run wrote there meanwhile | yes |
| `LockHeld` | another command is writing to this output directory; nothing was changed | yes, when it is done; `RunOptions::wait` waits for it |
| `TestsFailed` | everything ran, and a [test](testing.md) failed | when the data is repaired |
| `MissingFeature` | this build of pqflow lacks the [feature](#add-it) that the project needs | no, build it with the feature |
| `Publish` | the models are built, and one couldn't be written to its [destination](outputs.md#publishing-to-postgres) | yes, the next run publishes it again |
| `Other` | anything else, such as a value that can't be cast, or a server that failed while its rows were read | look at the text |

A run in which tests failed and publishes too is `TestsFailed`. In the report, the `error_kind` of a model is
that of its own `error`. A `LockHeld` can also be taken out of the error with
`downcast_ref::<pqflow::LockHeld>()`, to see which directory it is about.

## Events
Give the loader a handler to follow a command while it works. It gets warnings too, which are
dropped without one.

```rust
use pqflow::event::Event;

let project = Project::loader("path/to/project")
    .on_event(move |event| match event {
        Event::Built(stats) => metrics.record(&stats.name, stats.elapsed),
        Event::Warning(text) => log::warn!("{text}"),
        _ => {}
    })
    .load()?;
```

A command waits for the handler, so a slow one should pass the event on, for example to a channel.
To print what `pqflow` prints, give each event to a `pqflow::event::Lines`. `pqflow::event::to_json` makes the
line that `pqflow --events` writes ([its form](running.md#follow-a-run-from-a-program)), and `finished` the last one.

`Building` comes when the build of a model starts, and `Built` or `ModelFailed` when it ends. A model that was built but
couldn't be published sends both.

With `openlineage` in `RunOptions`, a run also [tells a data catalogue](running.md#tell-a-data-catalogue) what each model reads
and writes, and the handler gets a `Traced` with the columns of each.

## Other commands
| Method of `Project` | Command |
|---|---|
| `run(&RunOptions)` | `run` |
| `plan(&RunOptions)` | `run --dry-run`; the `RunPlan` has each model's `Action` and reasons, and prints as the command does |
| `test(&TestOptions)` | `test` |
| `query(sql)`, `query_as_of(run_id, sql)`, `metric(name, by)` | `query`, `metric`; they return a DataFusion `DataFrame` |
| `diff(model, output_dir)` | `diff`; the `Diff` has the numbers and some rows, and prints as the command does |
| `compact(model)`, `rollback(model)` | `compact`, `rollback` |
| `rename(from, to, replace)` | `rename` |
| `leftovers()`, `clean(tables)` | `clean`, `clean --yes`; they return the `Leftovers`, which print as the command does |
| `compile(substrait)` | `compile` |
| `catalog()`, `inspect(model)` | `catalog`, `inspect` |
| `models()`, `render_dag()` | `dag` |

`Loader::watch(&WatchOptions)` is `run --watch`; drop its future to stop it. `pqflow::results` writes the
[results file](running.md#results-file), and `pqflow::sample` the sample data.

## What to expect
- **A `Project` is its files as they were when it was loaded.** Load it again to see a change in
  `pqflow.toml` or `models/`. Data is read by each command.
- **One command writes at a time.** Commands that write take the
  [lock](outputs.md#output-safety) of a local output directory, and of a remote one with
  [`remote_lock`](outputs.md#locking-a-remote-output_dir), which `rollback` doesn't take yet, and a second one fails with `LockHeld`. Projects with
  different output directories can run at the same time.
- **Structs and enums grow.** Options, reports and events get new fields and variants without
  notice, so start from `default()` and end a `match` with `_`.
- **`pqflow::internals` is not for you.** pqflow's own tests use it, and it can change in any version.
- **Before 1.0 the names here can still change** when the middle number of the version does. [What stays the
  same between releases](compatibility.md) has the rules, and the [changelog](../CHANGELOG.md) names each change.
