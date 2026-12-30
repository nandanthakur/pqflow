# Files in Subfolders of a Source Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A source that is a folder reads the files of its subfolders too, in every format and whether their columns differ or not ([330](https://github.com/nandanthakur/pqflow/issues/330)).

**Architecture:** One new module, `storage/folder_files.rs`, answers which files of a folder a source reads. All of `inputs/` asks it. DataFusion keeps leaving out subfolders, so pqflow gives its table one address per folder that has files, instead of one for all.

**Tech Stack:** Rust, DataFusion 56.0.0, object_store 0.14.2. No new dependency.

---

**Done** on 2026-12-30. The code below was written before anything was compiled; what differs is in the commits.

## The rule

- A folder is read with all its subfolders, at any depth.
- **A subfolder whose name starts with `.` or `_` is left out**, with everything in it. Examples are `.ipynb_checkpoints`, `_delta_log` and `_temporary`. Spark and Hive have the same rule.
- A name with `=`, such as `_day=2026-07-01`, is always read. As now, it gives no column.
- Files at the top are read as now, also `_a.csv` and `.b.csv`. Leaving them out would lose rows that projects have today.
- Only names below the source count. `path = "_landing/tills"` is read.

## What changes for users

| | Today | Then |
|---|---|---|
| files at the top and below, CSV, JSON, Parquet, Arrow | the lower ones are left out | all are read |
| CSV files whose columns differ | the lower ones are read, also those in `.ipynb_checkpoints` | all are read, but none in `.x` and `_x` |
| files only below | CSV: `No files found`. JSON: 0 rows, no error | all are read |
| Excel | all depths, also `.x` and `_x` | none in `.x` and `_x` |
| no subfolders | | nothing changes |

- **A model that is up to date stays so after the upgrade.** The state already has the lower files, so nothing looks changed. Its missing rows come with the next change of the source, or with `run --full`. An incremental model needs `--full-refresh`. The changelog says so. A rebuild for everybody would break the promise at the top of "Next".
- `pqflow.toml`, the state file and the Rust interface stay the same.

## Why not DataFusion's setting

`listing_table_ignore_subdirectory = false` would be one line, but:

- It has no exceptions. `.ipynb_checkpoints/a-checkpoint.csv` would add its rows a second time without a word, and a Delta table's `_delta_log/*.checkpoint.parquet` would mix with the data.
- It counts for the whole session, so also for how pqflow reads its own outputs.
- A Ballista session is separate, so workers would need it too.

With one address per folder, a flat folder has one address, as now. `ListingTable` takes several, reads a file only once if two of them have it (`collect_files_for_scan`), and `datafusion-proto` sends all of them to a cluster.

**The cost:** one more listing for each subfolder that has files, all at the same time. There is at least one file to read in each, so this adds at most one request per file.

## Not in this plan

- [332](https://github.com/nandanthakur/pqflow/issues/332): `freshness` and the state still look at every file. `read_files` is what that fix can use, and it comes next.
- [331](https://github.com/nandanthakur/pqflow/issues/331), and `day=2026-07-01/` as a column.

## Files

| Task | New | Changed |
|---|---|---|
| 1 | `tests/it/source_folders.rs`, `src/storage/folder_files.rs` | `tests/it/main.rs`, `src/storage.rs`, `src/storage/file_schemas.rs`, `src/inputs/sources.rs`, `src/inputs/excel.rs` |
| 2 | | `tests/it/remote_folders.rs`, `tests/it/cluster.rs` |
| 3 | | `docs/sources.md`, `docs/troubleshooting.md`, `docs/architecture.md`, `CHANGELOG.md` |

## Before you start

The branch `source-subfolders` starts from `main`, not from the branch that is checked out:

```bash
git fetch origin
git switch -c source-subfolders origin/main
```

Everything is compiled through `dev/run`. The commits below are made only if the person you work for asked for them.

---

### Task 1: Read the files of subfolders

**Files:**
- Create: `tests/it/source_folders.rs`, `src/storage/folder_files.rs`
- Modify: `tests/it/main.rs`, `src/storage.rs`, `src/storage/file_schemas.rs`, `src/inputs/sources.rs`, `src/inputs/excel.rs`

- [x] **Step 1: Write the failing tests**

In `tests/it/main.rs`, after `mod source_config;`:

```rust
mod source_folders;
```

`tests/it/source_folders.rs`:

```rust
//! A source that is a folder reads its subfolders too, by the same rule in every format,
//! whether the columns of its files differ or not.

use crate::common::workbook::{xlsx, Cell};
use crate::common::{ids, TempProject};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::parquet::arrow::ArrowWriter;
use pqflow::{Project, RunOptions};
use std::sync::Arc;

const FORMATS: [&str; 5] = ["csv", "json", "parquet", "arrow", "xlsx"];

/// A file with the row `id`, and with a column `n` as well when it is `wide`.
fn file(format: &str, id: &'static str, wide: bool) -> Vec<u8> {
    let number = |text: &str| Arc::new(Int64Array::from(vec![text.parse::<i64>().unwrap()]));
    let mut columns = vec![("id", number(id) as ArrayRef)];
    if wide {
        columns.push(("n", number("7")));
    }
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    match (format, wide) {
        ("csv", false) => format!("id\n{id}\n").into(),
        ("csv", true) => format!("id,n\n{id},7\n").into(),
        ("json", false) => format!("{{\"id\": {id}}}\n").into(),
        ("json", true) => format!("{{\"id\": {id}, \"n\": 7}}\n").into(),
        ("parquet", _) => {
            let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.into_inner().unwrap()
        }
        ("arrow", _) => {
            let mut writer = FileWriter::try_new(Vec::new(), &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
            writer.into_inner().unwrap()
        }
        ("xlsx", false) => xlsx(&[("a", vec![vec![Cell::Text("id")], vec![Cell::Number(id)]])]),
        ("xlsx", true) => xlsx(&[(
            "a",
            vec![
                vec![Cell::Text("id"), Cell::Text("n")],
                vec![Cell::Number(id), Cell::Number("7")],
            ],
        )]),
        _ => unreachable!("{format}"),
    }
}

/// A project whose model `m` has the ids of the source `t`, the folder `data`.
fn project(format: &str, options: &str) -> TempProject {
    let p = TempProject::new();
    let name = if format == "xlsx" { "excel" } else { format };
    let source = format!("{{ path = \"data\", format = \"{name}\"{options} }}");
    let config = format!("output_dir = \"out\"\n[sources]\nt = {source}\n");
    p.write("pqflow.toml", &config);
    p.write("models/m.sql", "SELECT id FROM t");
    p
}

fn save(p: &TempProject, path: &str, bytes: &[u8]) {
    let path = p.path().join("data").join(path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

async fn run(p: &TempProject) -> Vec<i64> {
    let project = Project::load(p.path()).unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    ids(&p.path().join("out/m.parquet")).await
}

/// The ids that are read from `files`: the path of each without its extension, its id, and
/// whether it is wide.
async fn read(format: &str, files: &[(&str, &'static str, bool)]) -> Vec<i64> {
    let p = project(format, "");
    for (path, id, wide) in files {
        save(&p, &format!("{path}.{format}"), &file(format, id, *wide));
    }
    run(&p).await
}

#[tokio::test]
async fn files_below_are_read_when_all_agree() {
    for format in FORMATS {
        let files = [
            ("a", "1", false),
            ("x/a", "2", false),
            ("x/y/a", "3", false),
        ];
        assert_eq!(read(format, &files).await, [1, 2, 3], "{format}");
    }
}

#[tokio::test]
async fn files_below_are_read_when_their_columns_differ() {
    for format in FORMATS {
        let files = [("a", "1", false), ("x/a", "2", true), ("x/y/a", "3", false)];
        assert_eq!(read(format, &files).await, [1, 2, 3], "{format}");
    }
}

#[tokio::test]
async fn files_only_below_are_read() {
    for format in FORMATS {
        let files = [("x/a", "1", false), ("y/a", "2", false)];
        assert_eq!(read(format, &files).await, [1, 2], "{format}");
    }
}

#[tokio::test]
async fn folders_that_start_with_a_dot_or_an_underscore_are_left_out() {
    for format in FORMATS {
        for wide in [false, true] {
            let files = [
                ("a", "1", false),
                ("x/a", "2", wide),
                (".ipynb_checkpoints/a", "8", false),
                ("x/_temporary/y/a", "9", false),
            ];
            assert_eq!(read(format, &files).await, [1, 2], "{format} {wide}");
        }
    }
}

#[tokio::test]
async fn files_at_the_top_are_read_whatever_they_are_called() {
    for format in FORMATS {
        let files = [("a", "1", false), ("_b", "2", false), (".c", "3", false)];
        assert_eq!(read(format, &files).await, [1, 2, 3], "{format}");
    }
}

/// DataFusion lets folders with a `=` through by itself, so their files must not come twice.
#[tokio::test]
async fn files_in_folders_of_a_partition_are_read_once() {
    for format in FORMATS {
        let files = [
            ("a", "1", false),
            ("_day=1/a", "2", false),
            ("_day=1/x/a", "3", false),
            ("x/day=1/a", "4", false),
        ];
        assert_eq!(read(format, &files).await, [1, 2, 3, 4], "{format}");
    }
}

#[tokio::test]
async fn a_folder_can_have_any_name() {
    for format in FORMATS {
        let files = [
            ("a", "1", false),
            ("Köln #1/a", "2", false),
            ("50% [new]?/a", "3", false),
        ];
        assert_eq!(read(format, &files).await, [1, 2, 3], "{format}");
    }
}

/// Without a header the columns go by position, which is a way of its own through the code.
#[tokio::test]
async fn files_without_a_header_are_read_below_too() {
    let p = project("csv", ", has_header = false");
    p.write("models/m.sql", "SELECT column_1 AS id FROM t");
    save(&p, "a.csv", b"1,x\n");
    save(&p, "x/a.csv", b"2,y\n");
    assert_eq!(run(&p).await, [1, 2]);
}

#[tokio::test]
async fn compressed_files_in_a_folder_that_is_left_out_dont_count() {
    let p = project("csv", "");
    save(&p, "a.csv", b"id\n1\n");
    save(&p, "_old/a.csv.gz", b"never read");
    assert_eq!(run(&p).await, [1]);
}
```

- [x] **Step 2: See them fail**

Run: `dev/run test --test it source_folders::`

Expected: these fail, the first with `left: [1]`, `right: [1, 2, 3]`:

- `files_below_are_read_when_all_agree`, `..._when_their_columns_differ`, `files_only_below_are_read`
- `folders_that_start_with_a_dot_or_an_underscore_are_left_out`
- `files_in_folders_of_a_partition_are_read_once`, `a_folder_can_have_any_name`
- `files_without_a_header_are_read_below_too`
- `compressed_files_in_a_folder_that_is_left_out_dont_count`, with `more than one compression`

`files_at_the_top_are_read_whatever_they_are_called` passes. It guards what stays.

- [x] **Step 3: Write the module**

In `src/storage.rs`, after `pub(crate) mod file_schemas;`:

```rust
pub(crate) mod folder_files;
```

`src/storage/folder_files.rs`:

```rust
//! Which files of a folder a source reads: those at the top, and those of its subfolders at
//! any depth, except in one whose name starts with `.` or `_`. Other tools keep there what
//! isn't data, such as `.ipynb_checkpoints`, `_delta_log` or `_temporary`, often as a copy
//! with the same extension. A name with a `=` is a partition, whatever it starts with.
//!
//! DataFusion leaves out subfolders, but lets those with a `=` through. Its setting for that
//! has no exceptions and also counts for pqflow's own outputs, so it stays as it is, and a
//! table gets the address of each folder that has files (`folders`).

use crate::storage::location::list_meta;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use object_store::path::Path as ObjectPath;
use object_store::ObjectMeta;
use std::collections::BTreeSet;

/// The files under `folder` that may be read, in path order.
pub(crate) async fn list(
    ctx: &SessionContext,
    folder: &ListingTableUrl,
) -> Result<Vec<ObjectMeta>> {
    let store = ctx.runtime_env().object_store(folder)?;
    let mut files = list_meta(&store, folder.prefix())
        .await
        .map_err(|e| DataFusionError::External(e.into()))?;
    files.retain(|file| is_read(&file.location, folder.prefix()));
    files.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
    Ok(files)
}

/// Those of `list` that end in `suffix` and aren't empty: an empty file has no columns.
pub(crate) async fn read_files(
    ctx: &SessionContext,
    folder: &ListingTableUrl,
    suffix: &str,
) -> Result<Vec<ObjectMeta>> {
    let mut files = list(ctx, folder).await?;
    files.retain(|file| file.size > 0 && file.location.as_ref().ends_with(suffix));
    Ok(files)
}

fn is_read(file: &ObjectPath, folder: &ObjectPath) -> bool {
    let below: Vec<_> = file.prefix_match(folder).into_iter().flatten().collect();
    let subfolders = below.split_last().map_or(&[][..], |(_, folders)| folders);
    subfolders.iter().all(|name| {
        let name = name.as_ref();
        name.contains('=') || !name.starts_with(['.', '_'])
    })
}

/// The addresses that together read each of `files` once, each being a folder of which
/// DataFusion reads the files at the top. `folder` itself is one only if it has some.
pub(crate) fn folders(
    folder: &ListingTableUrl,
    files: &[ObjectMeta],
) -> Result<Vec<ListingTableUrl>> {
    let top = folder.prefix().as_ref();
    let paths: BTreeSet<&str> = files
        .iter()
        .map(|file| read_from(file.location.as_ref(), top))
        .collect();
    paths
        .into_iter()
        .map(|path| match path == top {
            true => Ok(folder.clone()),
            false => ListingTableUrl::parse(format!("{}/", url_of(folder, path))),
        })
        .collect()
}

/// The folder whose listing has `file`: its own, or the one above its partitions.
fn read_from<'a>(file: &'a str, top: &str) -> &'a str {
    let split = |path: &'a str| path.rsplit_once('/').unwrap_or(("", path));
    let (mut folder, _) = split(file);
    while folder.len() > top.len() {
        let (above, name) = split(folder);
        if !name.contains('=') {
            break;
        }
        folder = above;
    }
    folder
}

/// The address of `path`, an object in the store of `folder`.
pub(crate) fn url_of(folder: &ListingTableUrl, path: &str) -> String {
    let store = folder.object_store();
    format!(
        "{}/{}",
        store.as_str().trim_end_matches('/'),
        encode_path(path)
    )
}
```

Then move `encode_path`, with its comment, from `src/storage/file_schemas.rs` to the end of this file. It stays private.

After it, the unit test:

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_read_from_the_folder_above_its_partitions() {
        for (file, top, from) in [
            ("in/a.csv", "in", "in"),
            ("in/d=1/a.csv", "in", "in"),
            ("in/x/d=1/e=2/a.csv", "in", "in/x"),
            ("in/d=1/x/a.csv", "in", "in/d=1/x"),
            ("in/d=1/a.csv", "in/d=1", "in/d=1"),
            ("a.csv", "", ""),
            ("d=1/a.csv", "", ""),
            ("x/a.csv", "", "x"),
        ] {
            assert_eq!(read_from(file, top), from, "{file} in '{top}'");
        }
    }

    #[test]
    fn only_names_below_the_folder_leave_a_file_out() {
        for (file, folder, expected) in [
            ("_in/a.csv", "_in", true),
            ("in/_a.csv", "in", true),
            ("in/x/a.csv", "in", true),
            ("in/_x/a.csv", "in", false),
            ("in/x/.y/z/a.csv", "in", false),
            ("in/_d=1/a.csv", "in", true),
            (".x/a.csv", "", false),
        ] {
            let read = is_read(&ObjectPath::from(file), &ObjectPath::from(folder));
            assert_eq!(read, expected, "{file} in '{folder}'");
        }
    }
}
```

- [x] **Step 4: Use it in `file_schemas`**

In `src/storage/file_schemas.rs`, the start of `file_schemas` becomes:

```rust
    let table_url = ListingTableUrl::parse(url)?;
    let store = ctx.runtime_env().object_store(&table_url)?;
    let metas = read_files(ctx, &table_url, suffix).await?;
    let store_url = table_url.object_store();
    let root = store_url.as_str().trim_end_matches('/');
    let files = metas.into_iter().map(|meta| {
        let path = format!("{root}/{}", meta.location);
        let url = url_of(&table_url, meta.location.as_ref());
        let schema = read(Arc::clone(&store), meta);
        async move {
            let schema = schema.await?;
            Ok(FileSchema { path, url, schema })
        }
    });
    in_order(files.collect()).try_collect().await
```

The comment above the function says "The files of the folder `url` that a source reads and that end in `suffix`, in path order, each with the schema `read` finds in it alone." The imports: `folder_files::{read_files, url_of}` in place of `location::list_meta`, and `datafusion::error::Result` without `DataFusionError`.

`outputs/output_types.rs` uses `file_schemas` for pqflow's own outputs. Their subfolders are all `column=value`, so nothing changes there.

- [x] **Step 5: Use it in `sources.rs`**

In `resolve_compression`, the listing becomes the following. `kinds` and what is after it stay.

```rust
    let table_url = ListingTableUrl::parse(url)?;
    let metas = list(ctx, &table_url).await?;
```

A new function after `resolve_compression`:

```rust
/// Registers `url` as the table `name`: one file, or a folder with its subfolders. Without a
/// `schema`, DataFusion finds one that fits all the files.
async fn register_table<'a>(
    ctx: &SessionContext,
    name: &str,
    url: &str,
    single_file: bool,
    options: impl ReadOptions<'a>,
    schema: Option<&Schema>,
) -> datafusion::error::Result<()> {
    let listing = options.to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
    let schema = schema.cloned().map(Arc::new);
    let table_url = ListingTableUrl::parse(url)?;
    let files = match single_file {
        true => Vec::new(),
        false => read_files(ctx, &table_url, &listing.file_extension).await?,
    };
    // Of a folder without files, DataFusion says what is wrong with it.
    if files.is_empty() {
        return ctx
            .register_listing_table(name, url, listing, schema, None)
            .await;
    }
    let schema = match schema {
        Some(schema) => schema,
        None => {
            let store = ctx.runtime_env().object_store(&table_url)?;
            let format = &listing.format;
            format.infer_schema(&ctx.state(), &store, &files).await?
        }
    };
    let config = ListingTableConfig::new_with_multi_paths(folders(&table_url, &files)?)
        .with_listing_options(listing)
        .with_schema(schema);
    let statistics = ctx.runtime_env().cache_manager.get_file_statistic_cache();
    let table = ListingTable::try_new(config)?.with_cache(statistics);
    ctx.register_table(name, Arc::new(table))?;
    Ok(())
}
```

In `register_file`, each `match` arm calls it. The options no longer carry the schema:

```rust
        SourceFormat::Parquet => {
            let options = ParquetReadOptions::default().file_extension(if single_file {
                ""
            } else {
                ".parquet"
            });
            // Files that agree keep DataFusion's own schema. It refuses a column
            // whose type differs between files; those are widened or named.
            let registered = register_table(ctx, name, url, single_file, options.clone(), None);
            let Err(error) = registered.await else {
                return Ok(());
            };
            if single_file {
                return Err(error);
            }
            match source_columns::folder_schema(ctx, name, source, url, compression).await? {
                Some(schema) => {
                    register_table(ctx, name, url, single_file, options, Some(&schema)).await
                }
                None => Err(error),
            }
        }
```

- CSV: the last line is `register_table(ctx, name, url, single_file, options, None).await`.
- JSON: `let options` is no longer `mut`, the block `if let Some(schema) = &schema { ... }` goes, and the last line is `register_table(ctx, name, url, single_file, options, schema.as_ref()).await`.
- Arrow: `schema: schema.as_ref(),` goes from `ArrowReadOptions`, and the last line is `register_table(ctx, name, url, single_file, options, schema.as_ref()).await`.

The imports:

```rust
use crate::storage::folder_files::{folders, list, read_files};
use crate::storage::location::{register_object_stores, Location, Scheme};
use datafusion::arrow::datatypes::Schema;
use datafusion::datasource::file_format::options::{ArrowReadOptions, ReadOptions};
use datafusion::datasource::listing::{ListingTable, ListingTableConfig, ListingTableUrl};
```

CSV and Parquet folders are listed as often as before, since DataFusion's own listing for the schema is gone. JSON and Arrow folders are listed once more.

- [x] **Step 6: Use it in `excel.rs`**

In `register`, the listing of a folder becomes the following. `external` and the `sort_by` go, as `list` does both, and so do the imports `list_meta` and `DataFusionError` if nothing else uses them.

```rust
    let mut metas = if single_file {
        vec![store.head(table_url.prefix()).await?]
    } else {
        folder_files::list(ctx, &table_url).await?
    };
```

- [x] **Step 7: See the tests pass**

Run: `dev/run test --test it source_folders::`, then `dev/run test --lib folder_files`

Expected: all pass, 9 and 2.

Then what reads folders already: `dev/run test --test it source_columns::`, and the same for `formats::`, `compressed_sources::`, `excel::`, `remote_folders::`, `remote_arrow::`, `remote_requests::` and `skip::`. If `remote_requests::` counts one listing more, look for one that can go. Don't change the number.

- [x] **Step 8: See that the tests notice a mistake**

One at a time, run `source_folders::` and undo it:

| Change | What has to fail |
|---|---|
| `is_read` returns `true` | `folders_that_start_with_a_dot_or_an_underscore_are_left_out`, `compressed_files_...` |
| in `read_from`, `!name.contains('=')` becomes `true` | nothing here, as DataFusion drops the second copy of a file; the unit test fails |
| `folders` returns only `folder.clone()` | `files_below_...`, `files_only_below_are_read` and others |
| `encode_path(path)` becomes `path` in `url_of` | `a_folder_can_have_any_name` |

- [x] **Step 9: Commit**

```bash
git add src/storage.rs src/storage/folder_files.rs src/storage/file_schemas.rs src/inputs tests/it/main.rs tests/it/source_folders.rs
git commit -m "fix: read the files in subfolders of a source"
```

---

### Task 2: Object storage and a cluster

**Files:**
- Modify: `tests/it/remote_folders.rs`, `tests/it/cluster.rs`

- [x] **Step 1: A bucket**

At the end of `tests/it/remote_folders.rs`. `read` makes the name of the bucket from the first file, so each first file has a name of its own; a `/` can't be in it.

```rust
#[tokio::test]
async fn files_in_subfolders() {
    let csv = [
        ("top.csv", "id\n1\n".into()),
        ("x y/2.csv", "id\n2\n".into()),
        ("_old/3.csv", "id\n3\n".into()),
    ];
    assert_eq!(read("csv", &csv).await, [1, 2]);
    let json = [
        ("top.json", "{\"id\": 1}\n".into()),
        ("x/2.json", "{\"id\": 2, \"n\": 1}\n".into()),
        ("_old/3.json", "{\"id\": 3}\n".into()),
    ];
    assert_eq!(read("json", &json).await, [1, 2]);
    let arrow = [
        ("top.arrow", arrow_file(8, 1..2)),
        ("x/2.arrow", arrow_file(8, 2..3)),
        ("_old/3.arrow", arrow_file(8, 3..4)),
    ];
    assert_eq!(read("arrow", &arrow).await, [1, 2]);
}
```

Run: `dev/run test --test it remote_folders::`
Expected: 3 pass.

- [x] **Step 2: A cluster**

In `every_file_format_gives_the_same_rows` of `tests/it/cluster.rs`, after `models.push(("m_mixed"...` :

```rust
    // Files with the same columns, so that the workers get one table over two folders.
    std::fs::create_dir_all(local.path().join("deep/x")).unwrap();
    for (key, body) in [
        ("deep/a.csv", "id,label\n1,x\n"),
        ("deep/x/a.csv", "id,label\n2,y\n"),
    ] {
        local.write(key, body);
        upload(&folder, key, body.into()).await;
    }
    lists[0].push_str("deep = { path = \"deep\", format = \"csv\" }\n");
    lists[1].push_str(&format!(
        "deep = {{ path = \"s3://{}/{folder}/deep\", format = \"csv\" }}\n",
        env(BUCKET)
    ));
    models.push(("m_deep".into(), "SELECT * FROM deep".into()));
```

Run: `dev/run cluster`
Expected: all pass. The local project has both rows because of Task 1, so a cluster that lost one would differ.

- [x] **Step 3: Commit**

```bash
git add tests/it/remote_folders.rs tests/it/cluster.rs
git commit -m "test: read subfolders of a source from a bucket and on a cluster"
```

---

### Task 3: Documentation

**Files:**
- Modify: `docs/sources.md`, `docs/troubleshooting.md`, `docs/architecture.md`, `CHANGELOG.md`

- [x] **Step 1: `docs/sources.md`**

Before "### Files whose columns differ":

```markdown
### Subfolders
A source that is a folder reads the files of its subfolders too, at any depth, in every format:

| In the folder of the source | |
|---|---|
| `monday.csv`, `_monday.csv` | read |
| `hamburg/monday.csv`, `hamburg/2026/monday.csv` | read |
| `day=2026-07-01/a.csv` | read. The name of the folder gives no column |
| `.ipynb_checkpoints/monday.csv`, `_old/monday.csv` | left out, with everything below |

A subfolder whose name starts with `.` or `_` is left out, unless it has a `=` in its name. Other tools keep there what
isn't data, such as the `_delta_log` of a Delta table. In object storage, each subfolder with files costs one more request
to list it.
```

- [x] **Step 2: `docs/troubleshooting.md`**

After the entry "**A directory source returns no rows.**":

```markdown
**A directory source misses some files.** Files in a subfolder whose name starts with `.` or `_` are left out
([Subfolders](sources.md#subfolders)). Up to version 0.4.1, so were most files in other subfolders: run
`pqflow run --full` once, and an incremental model with `--full-refresh`.
```

- [x] **Step 3: `docs/architecture.md`**

In the list of `storage/`, after "`file_schemas.rs` — the files of a folder, each with its schema":

```markdown
; `folder_files.rs` — which files of a folder a source reads
```

- [x] **Step 4: `CHANGELOG.md`**

Under "Next", at the top of "### Fixed":

```markdown
- A source that is a folder left out the files in its subfolders without a word, except where the columns of CSV files
  differed. Now it reads them, in every format. **This can add rows.** A model that is up to date gets them when its source
  changes; to have them at once, run `pqflow run --full`, and `--full-refresh` for an incremental model. Subfolders whose name
  starts with `.` or `_` are left out, now also for Excel ([Subfolders](docs/sources.md#subfolders))
```

- [x] **Step 5: Check everything**

Run: `dev/run changed`

Expected: it ends without a failure. `src/storage/*` and `src/inputs/source*.rs` are in it, so it runs all tests, the storage suites and the cluster.

- [x] **Step 6: Commit**

```bash
git add docs/sources.md docs/troubleshooting.md docs/architecture.md CHANGELOG.md
git commit -m "docs: say which subfolders of a source are read"
```

---

## After the merge, in pqflow-testbed

When there is an image with this fix: put it into `pqflow-version`, run `./testbed gaps`, and A20 goes from `wrong` to `native`. That is work of its own.
