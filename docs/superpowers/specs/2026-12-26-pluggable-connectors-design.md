# Pluggable connectors

Step 3 of 3 towards pqflow as a library that other projects build on (M59). Step 1 put `src/` in
[layers](2026-12-26-module-layers-design.md), step 2 added the
[library interface](2026-12-26-library-interface-design.md). This step lets another crate add a type of
source or destination.

## Problem

A program that uses pqflow can only read and publish to what pqflow has:

- **Sources are a closed list.** `config::Source` is an enum of files, databases and Google Sheets.
  Adding a type means changing the config, the expansion of `${NAME}`, opening, the catalog and the
  cluster check, all inside pqflow.
- **There is one destination.** `publish` reads Postgres settings, and `engine/publish` calls the Postgres
  code by name.
- **`database` is in an odd place.** It is a layer below `project` only because the config has to
  know every database type to read `pqflow.toml`.

## Goal

```rust
let project = pqflow::Project::loader("path/to/project")
    .source_type(Helpdesk)
    .destination_type(Webhook)
    .load()?;
```

```toml
[sources]
tickets = { type = "helpdesk", url = "https://help.example.com", token = "${HELPDESK_TOKEN}" }

[models.daily_tickets]
publish = { type = "webhook", url = "${HOOK_URL}" }
```

- pqflow's 11 databases, Google Sheets and publishing to Postgres use the same traits, so the traits
  can't fall behind what a connector needs.
- One file, `connectors/built_in.rs`, lists pqflow's own types. No code below `connectors` depends on
  one; an error text only shows Postgres as its example.
- `pqflow.toml`, the command line, the output files and the state file stay as they are, apart from the
  [error texts](#what-a-user-sees) below.

## The traits

They are in `project/connector.rs` and public as `pqflow::connector`. Each kind of connector has two: a
**type**, which reads settings once when the project is loaded, and the **thing** those settings
describe, which connects later. A mistake in `pqflow.toml` so fails at load, as today.

```rust
trait SourceType {
    fn name(&self) -> &str;
    fn variables(&self) -> &[&str];     // keys that take ${NAME}; none by default
    fn schemes(&self) -> &[&str];       // URL schemes only it reads; none by default
    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>>;
}

trait Source {
    fn open<'a>(&'a self, opening: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>>;
    fn place(&self) -> Place;           // for the catalog: a table or a URL
    fn reads_on_open(&self) -> bool;    // false by default
    fn file(&self) -> Option<&str>;     // a local file no output may replace; None by default
    fn target(&self) -> Option<String>; // the destination that is this same table; None by default
}

trait DestinationType {
    fn name(&self) -> &str;
    fn variables(&self) -> &[&str];     // none by default
    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>>;
}

trait Destination {
    fn table(&self) -> &str;            // as printed
    fn target(&self) -> String;         // the same text for the same table
    fn check(&self) -> Result<()>;      // whether a run can publish; Ok by default
    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>>;
}
```

- **`Opening`** has the source's name and the project's directory. **`Rows`** has the model's name, its
  `unique_key`, all rows, and the changed rows when they are known. Both are `#[non_exhaustive]`, so later
  versions can add to them. **`Written`** says how many rows, and whether the whole table was replaced.
- **`Settings`** is one table of `pqflow.toml`: `text`, `optional_text`, `get::<T>`, `keys`, and `only`,
  which refuses other keys. Its errors and its `Debug` text never have a value, which may be a password.
- **`Connectors`** is the registry: the types a project can name. Two types of one kind with the same name
  fail the load, because which one a project gets would depend on their order.
- **pqflow adds the names.** An error of a connector gets the source's or model's name around it, and
  the connector keeps secrets out of it.

What the core keeps deciding: which sources a command opens, when an output is published, the hash
that is saved for it, and that no two models publish to one table.

**`reads_on_open`** is for sources without queries, such as a sheet or an API. pqflow opens such a source
once in a command, however many models read it, and keeps a failure too. This replaces the cache that
only Google Sheets had.

## Alternatives

| Alternative | Why not |
|---|---|
| Closures instead of traits | a source has five things to say, four of them optional; defaults need a trait |
| One trait for the type and the thing | settings would be read again on each use, or kept unread until then |
| A global registry | two projects in one process would share it, and order at start-up would matter |
| `async-trait` | a new dependency for what `BoxFuture`, which pqflow has through `futures`, does |
| Giving a connector the `toml::Value` | pqflow's version of `toml` would become part of the interface |
| Opening every source once in a command | changes what a database is asked today, for no gain |
| Files as connectors | `freshness`, `--watch`, skipping and clusters need more than a table: age, format, location |
| Plugins that the `pqflow` program loads at run time | Rust has no stable binary interface; a program of a few lines does it |

## Layers

`database` is no longer a layer, so there are nine: `util`, `events`, `storage`, `project`, `connectors`,
`outputs`, `engine`, `describe`, `interface`.

| Module | What it holds |
|---|---|
| `project/connector.rs`, `connector/settings.rs` | the traits, `Connectors`, `Settings` |
| `connectors/built_in.rs` | the list of pqflow's own types |
| `connectors/database.rs` + `database/` | the database types; from `src/database` |
| `connectors/database_source.rs` | a database table as a `Source` |
| `connectors/google_sheet.rs` + `google_sheet/api.rs` | sheets; from `sheet_source.rs` and `google_sheets.rs` |
| `connectors/postgres_destination.rs` + `postgres_destination/write.rs` | publishing; from `engine/publish/postgres.rs` |
| `util/connection_text.rs` | finding passwords in connection texts; from `database` |

- **`Loading`** in `engine/load.rs` is what a project is loaded from: path, `--vars`, connectors and events.
  Loading, `--watch` and `Loader` share it, so the registry is not one more argument to each.
- **`Config.sources`** is read after the rest of `pqflow.toml`, because `serde` can't be given the registry.
  A model's `publish` is kept as written until the DAG is made.

## What a user sees

A project that loads and runs today gives the same output. Some errors change:

1. Errors in `publish` read `model 'm': publish: …`, with a colon, and an unknown `type` is reported before
   other keys. A key it doesn't know is `unknown key 'x'`.
2. Publishing with a build that has no Postgres support says ``model 'a' can't be published to T: this build
   has no Postgres support; rebuild with …``.
3. A sheet that can't be opened starts with `registering source 'x':`, like a database.
4. With `[cluster]`, the reason that a source stays local is `is not a file source` for databases and sheets
   alike.
5. With two mistakes in one `pqflow.toml`, another one may be named first.

## Risks

- **A changed hash would publish every model again.** The state has a hash of the Postgres target's
  `Debug` text. `target()` returns that same text, and a test pins it.
- **A password in an error.** Types from outside can put one there, and pqflow can't check it. The traits
  and `docs/connectors.md` say so, `Settings` never quotes a value, and `${NAME}` errors quote only `path` and `url`.
- **A trait that has to change.** Before 1.0 it may. New methods get a default.
- **A changed line.** 50 commands, run with the program before and after, gave no different line.
- **Tests that need servers.** Sources and publishing were run against a Postgres server. The other
  servers, the storage emulators and a cluster are left to CI, and so are the `duckdb`, `odbc` and
  `oracle` builds. The tests that need no server pass with every other feature on.

## Done when

- The checks pass: `cargo fmt`, `cargo test`, and Clippy with and without
  `--features postgres,cluster,google-sheets,substrait`.
- `tests/it/connectors.rs` adds a source and a destination with public names only. It checks that a source
  is opened once, the catalog, when an output is published again, errors, and names that are taken.
- No test is removed or skipped, and the hashes that tests pin don't change.
- `docs/connectors.md` explains how to write both, and its code was run in a program of its own.

## Left out

- Skipping a model that reads a connector when nothing changed. It needs a version of the data that a
  source can report; today no such model is ever skipped, and that stays.
- ADBC sources (M52, GitHub issue 127). They can be a `SourceType` after this.
- File formats and storage systems from other crates.
- Errors to match on, publishing to crates.io, and splitting pqflow into several crates, as in step 2.
