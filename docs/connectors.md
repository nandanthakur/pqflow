# Your own sources and destinations

A Rust program that [uses pqflow as a library](library.md) can add types of source and of
destination. A project then names them in `pqflow.toml` like the ones pqflow has:

```toml
[sources]
tickets = { type = "helpdesk", url = "https://help.example.com", token = "${HELPDESK_TOKEN}" }

[models.daily_tickets]
publish = { type = "chat", url = "${HOOK_URL}" }
```

- [A source](#a-source)
- [A destination](#a-destination)
- [Settings and secrets](#settings-and-secrets)
- [Asking a server for less](#asking-a-server-for-less)
- [Testing a connector](#testing-a-connector)
- [What to expect](#what-to-expect)

[`examples/connector.rs`](../examples/connector.rs) is a small source and destination in one file, to start from.
pqflow's own [databases](sources.md#databases), [Google Sheets](sources.md#google-sheets) and
[publishing](outputs.md#publishing-to-other-databases), also [over HTTP](outputs.md#publishing-over-http), are written with the same traits, in
`src/connectors/`.

## A source
A source is two things: a `SourceType`, which has the name and reads the settings when the project is
loaded, and a `Source`, which gives the table when a command needs it.

```rust
use anyhow::Result;
use pqflow::connector::{BoxFuture, Opening, Place, Settings, Source, SourceType};
use pqflow::datafusion::{catalog::TableProvider, datasource::MemTable};
use std::sync::Arc;

struct Helpdesk;

struct Tickets {
    url: String,
    token: String,
}

impl SourceType for Helpdesk {
    fn name(&self) -> &str {
        "helpdesk"
    }

    fn variables(&self) -> &[&str] {
        &["url", "token"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        settings.only(&["url", "token"])?;
        Ok(Arc::new(Tickets {
            url: settings.text("url")?.to_string(),
            token: settings.text("token")?.to_string(),
        }))
    }
}

impl Source for Tickets {
    fn open<'a>(&'a self, _: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        Box::pin(async move {
            // Your client: it returns an Arrow `RecordBatch`.
            let rows = fetch_tickets(&self.url, &self.token).await?;
            let table = MemTable::try_new(rows.schema(), vec![vec![rows]])?;
            Ok(Arc::new(table) as Arc<dyn TableProvider>)
        })
    }

    fn place(&self) -> Place {
        Place::Url(self.url.clone())
    }

    fn reads_on_open(&self) -> bool {
        true
    }
}
```

pqflow calls `open` for up to eight sources of a command at the same time. A service that takes fewer calls has
to be asked in turn by the source itself, for example with a `Mutex` that all sources of the type share.

Give it to the loader, and use the project as any other:

```rust
let project = pqflow::Project::loader("path/to/project")
    .source_type(Helpdesk)
    .load()?;
project.run(&pqflow::RunOptions::default()).await?;
```

`open` returns a DataFusion `TableProvider`. One that asks a server for only the rows and columns a
query needs is better than a `MemTable` for a large table; leave out `reads_on_open` then. With it,
pqflow opens the source once in a command, however many models read it, and `SHOW TABLES` leaves it out.

A source that needs the rows of another one, such as the ids to ask for, names it in `reads_source`. pqflow then
calls `open_with` in place of `open`, with those rows as a DataFrame.

One whose rows should not be read twice, as each costs money, names a column in `keeps`. pqflow then reads it only for incremental
models that have the column, and filters it by the values that their output has already. With a second column in `keeps_until`, such as the time of the last
change, a value is read again when that column says something else.

Two more methods matter to some sources: `file` names the local file it reads, so that no output
replaces it, and `target` says which destination is the same table, so that no model publishes to it.

## A destination
A `DestinationType` reads the settings of a model's `publish`, and a `Destination` writes the rows:

| Method of `Destination` | |
|---|---|
| `table()` | the table's name, as pqflow prints it |
| `target()` | the same text for the same table, whoever logs in; start it with the type's name |
| `check()` | whether a run can publish at all; an error stops the run before it builds anything |
| `write(rows)` | writes the output of one model, and returns how many rows it wrote |
| `deletes()` | whether `write` deletes the rows in `deleted`; `false` unless you write it |
| `keeps_old_rows()` | whether rows from an earlier `write` stay whatever this one does; pqflow then refuses a model with `erase_when`. `false` unless you write it |
| `deletes_apart()` | where the keys of deleted rows go, when a write that fails can leave some of its rows; `None` unless you write it |
| `only_new()` | whether the settings ask for only the rows in `appended`; `false` unless you write it. `load` then refuses a model that doesn't only append |
| `target_of(table)`, `drop_table(project, table, model)` | the `target()` that another table of the same database has, and dropping that table, if it is the one of `model`, for [`pqflow clean --tables`](outputs.md#what-deleted-models-leave). Without them it only names the table |
| `transaction()` | the same text for all tables that one `write_together` can write; `None` unless you write it. `load` then refuses [`together`](outputs.md#publishing-several-tables-together) |
| `write_together(tables)` | as `write`, for the tables of several models in one step |

Two more methods matter to a destination that writes a file: `file` names it, as a path relative to the
project or a URL such as `s3://bucket/key`. A path that the project needs, such as a source or an
output, then fails `load`. `alone_in` names a database file that nothing else may have open during the
write, and refuses a source that reads it.

`write` gets the project's directory, the model's name (after a [`rename`](outputs.md#renaming-a-model) the one that it had first), its `unique_key`, a `version` that names the output (`None` for a view), `all` its rows as a DataFrame, and `changed`: only the
rows that are new or changed since the output the table holds, or `None` when the whole table must be
replaced. A model without `unique_key` that only appends has them in `appended` instead. A destination that ignores both
and writes `all` is right too.

A model can [remove rows](models.md#removing-deleted-rows). `changed` doesn't show that, so a destination then gets
`all` only. One whose `deletes()` returns `true` gets `changed` and, in `deleted`, the keys of the rows that went away: delete
those rows in the same write.

A destination that can't write all or nothing would miss deletes this way, as only the failed run knew them. With
`deletes_apart()`, a text like that of `target()`, pqflow remembers every key that the destination may have. `deleted` then has
all those that the output doesn't, also when all rows are written, and again after a failure.

Two rules keep a table right:

- **All or nothing.** Its readers see the old rows until all the new ones are there, and a failure
  leaves the old ones. pqflow keeps the output and publishes it again on the next run.
  pqflow's own `http` can't promise this, because its server decides; a destination like it should
  say so, and send the `version` along so that the server can tell a repeat.
- **Any row can come twice.** Rows in `changed` may be in the table already, so update by
  `unique_key`; never append. Those in `appended` are never in the table, provided that a write either happens as a whole
  or not at all: insert them.

pqflow decides when to publish: after the model's [tests](testing.md), and only when its output or `target()`
changed since the last time.

## Settings and secrets
`Settings` has the keys of one table of `pqflow.toml`: `text(key)`, `optional_text(key)`, `get(key)` for
a number, a list or a type of your own, and `only(keys)`, which refuses any other key.

- **Name the keys that take `${NAME}` in `variables()`**, or the text stays as written. For a key with a
  table, that is every text in the table. pqflow never quotes their text in an error, except for `path`.
- **Keep secrets out of what you return**: your errors, `table()`, `target()` and `place()` are printed, or
  written to files. Errors of a client often have its URL.
- pqflow adds the name of the source or the model to your errors, so they needn't have it.

## Asking a server for less
A source whose server can filter should send it the filters of a query, or every row comes over the network. The
table that `open` returns is a `TableProvider` of DataFusion, which gets them in `scan`. `connector::sql` has what
pqflow's own databases use for that:

| | |
|---|---|
| `Filters` | a trait that turns the filters into conditions. You write how one comparison looks; it takes the filters apart and leaves out those that could lose rows |
| `quote_ident`, `quote_literal` | names and texts in SQL |
| `is_table_name` | whether a setting is `table` or `schema.table`, which needs no quotes |
| `without_login` | the error of a client without the user, and without its text when that has the password |

Answer `Inexact` in `supports_filters_pushdown`, so that DataFusion checks the rows again: a server may compare text
or round numbers in another way. The [checks](#testing-a-connector) find a filter that loses rows.

## Testing a connector
What pqflow gives a connector can be made in a test, so its parts can be tested without a project:

```rust
let settings = Settings::from_toml("a helpdesk source", r#"url = "http://localhost:9000"
token = "test""#)?;
let source = Helpdesk.parse(&settings)?;
let table = source.open(Opening::new("tickets", Path::new("."))).await?;

let mut rows = Rows::new(Path::new("."), "daily_tickets", all_rows);
rows.changed = Some(new_rows);
destination.write(rows).await?;
```

`connector::testing` has checks for the mistakes that are easy to make and hard to notice:

- `testing::source(source, folder)` reads the table in many ways, with filters on every column, limits and some of the
  columns, and compares each answer with the same query over all the rows in memory. A filter that a server
  applies in another way than DataFusion is found here. It returns the rows, to compare with what should be there.
- `testing::destination(destination, folder, read_back)` replaces rows, updates the changed ones, deletes some if `deletes()` says so, sends rows twice and
  fails halfway, and reads the table back after each with your `read_back`. A destination whose server decides what
  readers see, such as `http`, can't pass it.

pqflow's databases pass both. A later version may check more, so a new version of pqflow can find a mistake that
was there before.

`Rows::new` has all the rows of an output that is published for the first time; set `changed`, `unique_key` and `version`
for the other cases. `${NAME}` is only replaced when a project is loaded. The tests of the example,
[`tests/it/connector_example.rs`](../tests/it/connector_example.rs), do all of this and then run a project.

## What to expect
- A name that is taken, by pqflow or by another of your types, fails `load`.
- A model that reads a source with a `type` is never skipped as
  [up to date](running.md#skipping-up-to-date-models): what is behind the source can change unseen.
- `freshness = { column = "...", within = "24h" }` works for every type
  ([Testing](testing.md#freshness-of-databases-web-apis-and-sheets)). pqflow takes it out of the settings, so `parse`
  doesn't see it. So it does with `sample_by`, the column of [`run --sample`](running.md#try-a-project-with-a-few-days-of-data).
- `run --watch` and [clusters](running.md#large-models-on-a-cluster) are for file sources only.
- The `pqflow` program knows only its own types; a project that names yours needs your program.
- Before 1.0 these traits can change between versions. New methods get a default.
