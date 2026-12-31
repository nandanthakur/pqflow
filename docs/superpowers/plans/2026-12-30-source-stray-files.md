# Files that a Source Doesn't Read Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A file that a source doesn't read, such as `.DS_Store` or `notes.txt`, no longer makes the source fresh or builds its models again ([332](https://github.com/nandanthakur/pqflow/issues/332)).

**Architecture:** One new method, `FileSource::reads`, says from a file's name whether the source reads it. The run state, `freshness`, watch mode and the reader of Excel ask it. The other readers keep handing DataFusion an extension, and a test for each format holds the two together.

**Tech Stack:** Rust, DataFusion 56.0.0, object_store 0.14.2. No new dependency.

---

**Done** on 2026-12-30. The diffs below were written before anything was compiled; what differs is in the commits. One difference matters: `folder_files::list` leaves out the object that S3's console makes for the folder itself, or Excel would open it as a workbook.

## What happens today

Tried with the image of `main` at 5979a22. The folder has one CSV file, nine days old, and `freshness = "24h"`. Then one more file is added:

| Added | Read | Model built again | `freshness` passes |
|---|---|---|---|
| `.DS_Store`, `notes.txt`, `b.json`, `_old/a.csv` | no | **yes** | **yes** |
| `empty.csv`, with no bytes | yes, no rows | yes | yes |

- A folder with only a `.DS_Store` is "fresh", and then the run fails with `No files found`.
- An open workbook builds the models of an Excel folder again, by its lock `~$a.xlsx`.
- **`run --watch` has the same fault**, which the issue doesn't name: `.DS_Store` starts a run. Here it's worse, as Finder writes that file while one looks at the folder.

## The rule

A file counts if the source reads it:

- its name ends in the format's extension, and the compression's
- it isn't in a subfolder that is left out (the rule of [330](https://github.com/nandanthakur/pqflow/issues/330))
- it isn't the lock of an open workbook
- a source that is itself one file counts, whatever it is called

Two cases to decide:

- **An empty file with the right extension counts, as now.** A delivery without rows is a delivery, and the state of folders that have one stays valid.
- **Without `compression`, all kinds count.** `b.csv.gz` beside `a.csv` is an error, which a run has to find, so the model must not be "up to date".

## What changes for users

- **A model is built once after the upgrade** if its source folder has files that aren't read. All others stay up to date: the paths and stamps in the hash are the same. The first sentence of "Next" in the changelog has to say so. An incremental model does a normal run then, not a full refresh.
- **`freshness` gets stricter.** It fails where only a stray file was new, also for a marker such as `_SUCCESS` that a program touches on purpose. A folder with nothing to read gives `no files at ...`.
- `test --unit` with such a folder takes the types from the TOML, as for a source that isn't there. Today the case fails.
- `pqflow.toml`, the form of the state file, the Rust interface and the number of requests stay the same.

## Not in this plan

- **The object that S3's console makes for a folder** (`in/`) stays in the state, as leaving it out would build the models of all such folders once. It never changes, so it does no harm there. In `freshness` it still counts as a file: a folder made today and still empty is fresh. The ones for subfolders (`in/x/`) no longer count, so such a folder is one of those built once. This is from reading `object_store`; it wasn't tried on S3.
- `resolve_compression` and `source_files` keep their own `.csv` and `.json`. They need one suffix for DataFusion, not a yes or no for a name.

## Files

| Task | Changed |
|---|---|
| 1 | `src/project/config/sources.rs`, `src/storage/folder_files.rs`, `src/storage/location.rs`, `src/inputs/excel.rs` |
| 2 | `src/outputs/state/inputs.rs`, `src/engine/checks.rs`, `src/engine/unit_tests.rs`, `src/engine/watch.rs`, `src/storage/location.rs`; tests: `source_folders.rs`, `remote_folders.rs`, `unit_tests.rs`, `tests/common/remote.rs` |
| 3 | `docs/sources.md`, `docs/testing.md`, `docs/running.md`, `docs/architecture.md`, `wiki/How-a-Run-Works.md`, `CHANGELOG.md` |

`below` is in `location.rs`, because `folder_files.rs` imports that file and modules of a layer must not import each other in a loop.

## Before you start

```bash
git fetch origin
git switch -c source-stray-files origin/main
```

To apply a diff below, save it to a file and run `git apply <file>`. Everything is compiled through `dev/run`. The commits are made only if the person you work for asked for them.

---

### Task 1: One answer to "does this source read this file"

**Files:**
- Modify: `src/project/config/sources.rs`, `src/storage/folder_files.rs`, `src/storage/location.rs`, `src/inputs/excel.rs`

- [x] **Step 1: Write the failing tests**

At the end of `src/project/config/sources.rs`, after an empty line:

```rust
#[cfg(test)]
mod tests {
    use super::*;

    fn reads(format: SourceFormat, compression: Option<Compression>, below: &str) -> bool {
        let source = FileSource {
            path: "in".to_string(),
            freshness: None,
            format,
            has_header: true,
            sheet: None,
            delimiter: b',',
            compression,
        };
        source.reads(below)
    }

    #[test]
    fn a_folder_reads_the_files_of_its_format() {
        use SourceFormat::*;
        for (format, extension) in [
            (Parquet, "parquet"),
            (Csv, "csv"),
            (Json, "json"),
            (Arrow, "arrow"),
            (Excel, "xlsx"),
            (Excel, "ods"),
        ] {
            for (file, expected) in [
                (format!("a.{extension}"), true),
                (format!("_a.{extension}"), true),
                (format!("x/_d=1/a.{extension}"), true),
                (format!("x/_tmp/a.{extension}"), false),
                (format!("a.{extension}.tmp"), false),
                (format!("a.{}", extension.to_uppercase()), false),
                (format!("~$a.{extension}"), format != Excel),
                (".DS_Store".to_string(), false),
                ("a.txt".to_string(), false),
                (String::new(), true),
            ] {
                assert_eq!(reads(format, None, &file), expected, "{format:?} '{file}'");
            }
        }
    }

    #[test]
    fn a_folder_reads_the_compression_that_is_set_or_any() {
        use SourceFormat::*;
        let gzip = Some(Compression::Gzip);
        for (format, compression, file, expected) in [
            (Csv, None, "a.csv.gz", true),
            (Json, None, "a.json.zst", true),
            (Csv, gzip, "a.csv.gz", true),
            (Csv, gzip, "a.csv", false),
            (Csv, gzip, "a.csv.zst", false),
            (Csv, Some(Compression::None), "a.csv", true),
            (Csv, Some(Compression::None), "a.csv.gz", false),
            (Csv, None, "a.json.gz", false),
            (Parquet, None, "a.parquet.gz", false),
        ] {
            let read = reads(format, compression, file);
            assert_eq!(read, expected, "{format:?} {compression:?} {file}");
        }
    }
}
```

- [x] **Step 2: Run them to see them fail**

Run: `dev/run test --lib config::sources`

Expected: it doesn't compile, with "no method named `reads` found".

- [x] **Step 3: Write the method, and let Excel use it**

```diff
--- a/src/project/config/sources.rs
+++ b/src/project/config/sources.rs
@@ -11,6 +11,7 @@
 pub(super) use parse::sources;
 
 use crate::project::connector;
+use crate::storage::folder_files::subfolders_are_read;
 use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
 use serde::{Deserialize, Serialize};
 use std::collections::BTreeMap;
@@ -97,6 +98,32 @@
             None => Compression::None,
         }
     }
+
+    /// Whether the source reads the file at `below`, its path from the source's folder down,
+    /// such as `x/a.csv`. A source that is itself a file is at "", whatever it is called.
+    ///
+    /// Without `compression`, a folder with files of two kinds is an error. A run has to find
+    /// it, so each kind counts.
+    pub(crate) fn reads(&self, below: &str) -> bool {
+        if below.is_empty() {
+            return true;
+        }
+        let name = below.rsplit('/').next().unwrap_or(below);
+        // `~$budget.xlsx` is the lock Excel keeps next to an open workbook.
+        let is_lock = self.format == SourceFormat::Excel && name.starts_with("~$");
+        let is_kind = |kind: &Compression| match self.format {
+            SourceFormat::Csv | SourceFormat::Json => self.compression.is_none_or(|c| c == *kind),
+            _ => *kind == Compression::None,
+        };
+        let mut names = Compression::ALL
+            .into_iter()
+            .filter(is_kind)
+            .filter_map(|kind| name.strip_suffix(kind.extension()));
+        let extensions = self.format.extensions();
+        !is_lock
+            && subfolders_are_read(below)
+            && names.any(|name| extensions.iter().any(|e| name.ends_with(e)))
+    }
 }
 
 /// How a CSV or JSON source's files are compressed.
@@ -260,6 +287,18 @@
         }
     }
 
+    /// How the names of the files that a folder source reads end, before a compression's
+    /// extension. Unlike `named`, which only guesses, this is exact.
+    pub(crate) fn extensions(self) -> &'static [&'static str] {
+        match self {
+            Self::Parquet => &[".parquet"],
+            Self::Csv => &[".csv"],
+            Self::Json => &[".json"],
+            Self::Arrow => &[".arrow"],
+            Self::Excel => &[".xlsx", ".xls", ".xlsb", ".ods"],
+        }
+    }
+
     /// The format a path's last component names, Parquet when it names none.
     pub fn guess(path: &str) -> Self {
         Self::named(path).unwrap_or(Self::Parquet)
--- a/src/storage/folder_files.rs
+++ b/src/storage/folder_files.rs
@@ -2,12 +2,13 @@
 //! any depth, except in one whose name starts with `.` or `_`. Other tools keep there what
 //! isn't data, such as `.ipynb_checkpoints`, `_delta_log` or `_temporary`, often as a copy
 //! with the same extension. A name with a `=` is a partition, whatever it starts with.
+//! Which of these files are the source's, by their names, is up to `FileSource::reads`.
 //!
 //! DataFusion leaves out subfolders, but lets those with a `=` through. Its setting for that
 //! has no exceptions and also counts for pqflow's own outputs, so it stays as it is, and a
 //! table gets the address of each folder that has files (`folders`).
 
-use crate::storage::location::list_meta;
+use crate::storage::location::{below, list_meta};
 use datafusion::datasource::listing::ListingTableUrl;
 use datafusion::error::{DataFusionError, Result};
 use datafusion::prelude::SessionContext;
@@ -24,7 +25,7 @@ pub(crate) async fn list(
     let mut files = list_meta(&store, folder.prefix())
         .await
         .map_err(|e| DataFusionError::External(e.into()))?;
-    files.retain(|file| is_read(&file.location, folder.prefix()));
+    files.retain(|file| subfolders_are_read(&below(&file.location, folder.prefix())));
     files.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
     Ok(files)
 }
@@ -40,13 +41,12 @@ pub(crate) async fn read_files(
     Ok(files)
 }
 
-fn is_read(file: &ObjectPath, folder: &ObjectPath) -> bool {
-    let below: Vec<_> = file.prefix_match(folder).into_iter().flatten().collect();
-    let subfolders = below.split_last().map_or(&[][..], |(_, folders)| folders);
-    subfolders.iter().all(|name| {
-        let name = name.as_ref();
-        name.contains('=') || !name.starts_with(['.', '_'])
-    })
+/// Whether no subfolder leaves out the file at `below`, its path from the source down.
+pub(crate) fn subfolders_are_read(below: &str) -> bool {
+    let (subfolders, _) = below.rsplit_once('/').unwrap_or(("", below));
+    subfolders
+        .split('/')
+        .all(|name| name.contains('=') || !name.starts_with(['.', '_']))
 }
 
 /// The addresses that together read each of `files` once, each being a folder of which
@@ -143,7 +143,7 @@ mod tests {
             ("in/_d=1/a.csv", "in", true),
             (".x/a.csv", "", false),
         ] {
-            let read = is_read(&ObjectPath::from(file), &ObjectPath::from(folder));
+            let read = subfolders_are_read(&below(&file.into(), &folder.into()));
             assert_eq!(read, expected, "{file} in '{folder}'");
         }
     }
--- a/src/storage/location.rs
+++ b/src/storage/location.rs
@@ -590,6 +590,13 @@ pub(crate) async fn list_meta(
         .with_context(|| format!("listing {prefix}"))
 }
 
+/// The path of `object` from `folder` down, such as `x/a.csv`; empty for `folder` itself.
+pub(crate) fn below(object: &ObjectPath, folder: &ObjectPath) -> String {
+    let parts: Vec<_> = object.prefix_match(folder).into_iter().flatten().collect();
+    let names: Vec<&str> = parts.iter().map(|part| part.as_ref()).collect();
+    names.join("/")
+}
+
 fn modified(path: &Path) -> Result<SystemTime> {
     std::fs::metadata(path)
         .and_then(|m| m.modified())
--- a/src/inputs/excel.rs
+++ b/src/inputs/excel.rs
@@ -20,6 +20,7 @@
 use crate::inputs::source_columns::combine;
 use crate::project::config::FileSource;
 use crate::storage::folder_files;
+use crate::storage::location::below;
 use calamine::{
     open_workbook_auto_from_rs, Data as ExcelData, DataType as CalamineDataType, Range, Reader,
     SheetType,
@@ -38,9 +39,6 @@ use object_store::ObjectStoreExt;
 use std::io::Cursor;
 use std::sync::Arc;
 
-/// What a folder source reads, and what names the format of a single file.
-pub(crate) const EXTENSIONS: [&str; 4] = [".xlsx", ".xls", ".xlsb", ".ods"];
-
 /// Larger workbooks are refused: in memory they take many times their size.
 const MAX_BYTES: u64 = 500 * 1024 * 1024;
 
@@ -61,14 +59,13 @@ pub(crate) async fn register(
         folder_files::list(ctx, &table_url).await?
     };
     if !single_file {
-        metas.retain(|meta| {
-            let file = meta.location.filename().unwrap_or_default();
-            // `~$budget.xlsx` is the lock Excel keeps next to an open workbook.
-            !file.starts_with("~$") && EXTENSIONS.iter().any(|e| file.ends_with(e))
-        });
+        metas.retain(|meta| source.reads(&below(&meta.location, table_url.prefix())));
     }
     if metas.is_empty() {
-        return plan_err!("{url} holds no workbook ({})", EXTENSIONS.join(", "));
+        return plan_err!(
+            "{url} holds no workbook ({})",
+            source.format.extensions().join(", ")
+        );
     }
     let store_url = table_url.object_store();
     let root = store_url.as_str().trim_end_matches('/');
```

- [x] **Step 4: Run the tests**

Run: `dev/run test --lib config::sources`, `dev/run test --lib folder_files`, `dev/run test --test it excel::` and `dev/run test --test it source_folders::`

Expected: all pass. The last two show that Excel still reads the same files.

- [x] **Step 5: Commit**

```bash
git add src
git commit -m "refactor: say in one place which files a source reads"
```

---

### Task 2: Let the state, freshness and watch mode ask it

**Files:**
- Modify: `src/outputs/state/inputs.rs`, `src/engine/checks.rs`, `src/engine/unit_tests.rs`, `src/engine/watch.rs`, `src/storage/location.rs`
- Test: `tests/it/source_folders.rs`, `tests/it/remote_folders.rs`, `tests/it/unit_tests.rs`, `tests/common/remote.rs`

- [x] **Step 1: Write the failing tests**

```diff
--- a/tests/common/remote.rs
+++ b/tests/common/remote.rs
@@ -490,6 +490,9 @@ pub async fn rebuilds_after_a_source_object_is_added_or_removed(remote: &Remote)
     assert_eq!(built(&project).await, ["m"]);
     assert!(built(&project).await.is_empty());
 
+    remote.upload_text("not read", "data/sales/notes.txt").await;
+    assert!(built(&project).await.is_empty());
+
     remote
         .store
         .delete(&remote.key("data/sales/v3.csv"))
--- a/tests/it/remote_folders.rs
+++ b/tests/it/remote_folders.rs
@@ -5,8 +5,10 @@ use crate::common::{arrow_file, ids, TempProject};
 use object_store::path::Path as ObjectPath;
 use object_store::ObjectStoreExt;
 use pqflow::internals::location::{use_store, Scheme};
+use pqflow::internals::{checks, load_project, runner, Loaded, Work};
 use pqflow::{Project, RunOptions};
 use std::sync::Arc;
+use std::time::SystemTime;
 
 /// The ids that a model reads from a bucket with `files` in the folder `data`.
 async fn read(format: &str, files: &[(&str, Vec<u8>)]) -> Vec<i64> {
@@ -79,3 +81,44 @@ async fn files_in_subfolders() {
     ];
     assert_eq!(read("arrow", &arrow).await, [1, 2]);
 }
+
+/// Whether a run builds the model, and whether the source is fresh.
+async fn state_of(loaded: &Loaded) -> (bool, bool) {
+    let outcomes = checks::run_freshness(loaded, SystemTime::now()).await;
+    let options = runner::RunOptions {
+        skip_up_to_date: true,
+        ..Default::default()
+    };
+    let stats = runner::run_with(&Work::on(loaded), &options).await;
+    // Without a file to read, the run fails.
+    let is_built = stats.is_ok_and(|stats| !stats.is_empty());
+    (is_built, outcomes.unwrap()[0].passed())
+}
+
+#[tokio::test]
+async fn objects_that_are_not_read_count_for_nothing() {
+    let store = Arc::new(FakeStore::default());
+    use_store(Scheme::S3, "folder-others", store.clone());
+    let put = |name: &str, text: &'static str| {
+        let (store, path) = (Arc::clone(&store), ObjectPath::from(name));
+        async move { store.put(&path, text.into()).await.unwrap() }
+    };
+    let p = TempProject::new();
+    p.write(
+        "pqflow.toml",
+        "output_dir = \"out\"\n[sources]\n\
+         t = { path = \"s3://folder-others/data\", format = \"csv\", freshness = \"24h\" }\n",
+    );
+    p.write("models/m.sql", "SELECT id FROM t");
+    let loaded = load_project(p.path()).unwrap();
+
+    put("data/notes.txt", "x").await;
+    assert_eq!(state_of(&loaded).await, (false, false));
+    put("data/a.csv", "id\n1\n").await;
+    assert_eq!(state_of(&loaded).await, (true, true));
+    put("data/notes.txt", "longer").await;
+    put("data/_old/a.csv", "id\n2\n").await;
+    assert_eq!(state_of(&loaded).await, (false, true));
+    put("data/x/a.csv", "id\n3\n").await;
+    assert_eq!(state_of(&loaded).await, (true, true));
+}
--- a/tests/it/source_folders.rs
+++ b/tests/it/source_folders.rs
@@ -1,13 +1,17 @@
 //! A source that is a folder reads its subfolders too, by the same rule in every format,
-//! whether the columns of its files differ or not.
+//! whether the columns of its files differ or not. What isn't read counts for nothing else.
 
 use crate::common::workbook::{xlsx, Cell};
 use crate::common::{ids, TempProject};
 use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
 use datafusion::arrow::ipc::writer::FileWriter;
 use datafusion::parquet::arrow::ArrowWriter;
+use pqflow::internals::watch::{self, Changes};
+use pqflow::internals::{checks, load_project, runner, Loaded, Work};
 use pqflow::{Project, RunOptions};
+use std::fs::File;
 use std::sync::Arc;
+use std::time::{Duration, SystemTime};
 
 const FORMATS: [&str; 5] = ["csv", "json", "parquet", "arrow", "xlsx"];
 
@@ -174,3 +178,123 @@ async fn compressed_files_in_a_folder_that_is_left_out_dont_count() {
     save(&p, "_old/a.csv.gz", b"never read");
     assert_eq!(run(&p).await, [1]);
 }
+
+/// A project whose source has files that are nine days old, one at each of `paths`, and
+/// should have one of the last 24 hours.
+fn old_project(format: &str, options: &str, paths: &[&str]) -> TempProject {
+    let p = project(format, &format!(", freshness = \"24h\"{options}"));
+    for path in paths {
+        save(&p, path, &file(format, "1", false));
+        let saved = File::options()
+            .write(true)
+            .open(p.path().join("data").join(path));
+        let nine_days = Duration::from_secs(9 * 24 * 60 * 60);
+        let modified = SystemTime::now() - nine_days;
+        saved.unwrap().set_modified(modified).unwrap();
+    }
+    p
+}
+
+/// Whether a run builds the model `m`, which it doesn't while that is up to date.
+async fn builds(loaded: &Loaded) -> bool {
+    let options = runner::RunOptions {
+        skip_up_to_date: true,
+        ..Default::default()
+    };
+    let stats = runner::run_with(&Work::on(loaded), &options).await.unwrap();
+    !stats.is_empty()
+}
+
+async fn is_fresh(loaded: &Loaded) -> bool {
+    let outcomes = checks::run_freshness(loaded, SystemTime::now()).await;
+    outcomes.unwrap()[0].passed()
+}
+
+/// Whether a run, the freshness check and watch mode notice a new file at `path`.
+async fn noticed(p: &TempProject, path: &str, bytes: &[u8]) -> [bool; 3] {
+    let loaded = load_project(p.path()).unwrap();
+    assert!(builds(&loaded).await);
+    assert!(!builds(&loaded).await);
+    assert!(!is_fresh(&loaded).await);
+    let before = watch::snapshot(p.path(), Some(&loaded));
+
+    save(p, path, bytes);
+    let after = watch::snapshot(p.path(), Some(&loaded));
+    let changes = watch::changes(&loaded, &before, &after);
+    [
+        builds(&loaded).await,
+        is_fresh(&loaded).await,
+        changes != Changes::Nothing,
+    ]
+}
+
+#[tokio::test]
+async fn a_file_that_is_read_is_noticed() {
+    for format in FORMATS {
+        for name in ["b", "_b", "x/b", "x/_day=1/b"] {
+            let p = old_project(format, "", &[&format!("a.{format}")]);
+            let new = noticed(&p, &format!("{name}.{format}"), &file(format, "2", false));
+            assert_eq!(new.await, [true; 3], "{name}.{format}");
+        }
+    }
+}
+
+#[tokio::test]
+async fn a_file_that_is_not_read_is_not_noticed() {
+    for format in FORMATS {
+        let other = if format == "csv" { "b.json" } else { "b.csv" };
+        for path in [
+            ".DS_Store".to_string(),
+            "_SUCCESS".to_string(),
+            "x/notes.txt".to_string(),
+            other.to_string(),
+            format!("b.{format}.tmp"),
+            format!("_old/b.{format}"),
+            format!("x/.copies/y/b.{format}"),
+        ] {
+            let p = old_project(format, "", &[&format!("a.{format}")]);
+            let new = noticed(&p, &path, &file(format, "2", false)).await;
+            assert_eq!(new, [false; 3], "{path} beside a.{format}");
+        }
+    }
+}
+
+#[tokio::test]
+async fn the_lock_of_an_open_workbook_is_not_noticed() {
+    let p = old_project("xlsx", "", &["a.xlsx"]);
+    assert_eq!(noticed(&p, "~$a.xlsx", b"lock").await, [false; 3]);
+}
+
+#[tokio::test]
+async fn only_files_of_the_compression_that_is_set_are_noticed() {
+    let p = old_project("csv", ", compression = \"none\"", &["a.csv"]);
+    assert_eq!(noticed(&p, "b.csv.gz", b"never read").await, [false; 3]);
+    let p = old_project("csv", ", compression = \"none\"", &["a.csv"]);
+    assert_eq!(noticed(&p, "b.csv", b"id\n2\n").await, [true; 3]);
+}
+
+/// An empty file is one that was delivered, with no rows in it.
+#[tokio::test]
+async fn an_empty_file_is_noticed() {
+    let p = old_project("csv", "", &["a.csv"]);
+    assert_eq!(noticed(&p, "b.csv", b"").await, [true; 3]);
+}
+
+#[tokio::test]
+async fn a_source_that_is_one_file_is_noticed_whatever_it_is_called() {
+    let p = old_project("csv", "", &["_x/export.txt"]);
+    let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
+    let config = config.replace("\"data\"", "\"data/_x/export.txt\"");
+    p.write("pqflow.toml", &config);
+    assert_eq!(noticed(&p, "_x/export.txt", b"id\n2\n3\n").await, [true; 3]);
+}
+
+#[tokio::test]
+async fn a_folder_without_a_file_that_is_read_is_not_fresh() {
+    let p = project("csv", ", freshness = \"24h\"");
+    save(&p, ".DS_Store", b"x");
+    let loaded = load_project(p.path()).unwrap();
+    let outcomes = checks::run_freshness(&loaded, SystemTime::now()).await;
+    let detail = outcomes.unwrap()[0].detail();
+    assert!(detail.starts_with("no files at"), "{detail}");
+}
--- a/tests/it/unit_tests.rs
+++ b/tests/it/unit_tests.rs
@@ -74,6 +74,18 @@ async fn passes_and_reports_two_cases_for_one_model() {
     assert!(!p.path().join("out").exists());
 }
 
+/// The types come from the TOML values, as they do for a source that isn't there.
+#[tokio::test]
+async fn a_source_folder_with_nothing_to_read_needs_no_files() {
+    let p = project(&format!(
+        "[unit_tests.a]\nmodel = \"stg\"\n{GIVEN}expect = [{{ id = 1, amount = \"12.50\", day = 2026-01-05 }}, {{ id = 2, amount = 3, day = 2026-01-06 }}]\n"
+    ));
+    std::fs::create_dir_all(p.path().join("data/orders.parquet")).unwrap();
+    p.write("data/orders.parquet/.DS_Store", "x");
+    let outcomes = run(&p).await;
+    assert!(outcomes[0].passed(), "{outcomes:?}");
+}
+
 #[tokio::test]
 async fn failing_case_shows_differing_rows() {
     let p = project(&format!(
```

- [x] **Step 2: Run them to see them fail**

Run: `dev/run test --test it source_folders::`, `dev/run test --test it remote_folders::` and `dev/run test --test it unit_tests::`

Expected: these fail:

- `a_file_that_is_not_read_is_not_noticed`, with `[true, true, true]`
- `the_lock_of_an_open_workbook_is_not_noticed`
- `only_files_of_the_compression_that_is_set_are_noticed`
- `a_folder_without_a_file_that_is_read_is_not_fresh`
- `objects_that_are_not_read_count_for_nothing`
- `a_source_folder_with_nothing_to_read_needs_no_files`

These pass already, and must still pass at the end. They fail if the new rule leaves out too much:

- `a_file_that_is_read_is_noticed`
- `an_empty_file_is_noticed`
- `a_source_that_is_one_file_is_noticed_whatever_it_is_called`

- [x] **Step 3: Ask it in the three checks**

An output has no format of a source, so `output_files` and `output_id` still take every file.

```diff
--- a/src/engine/checks.rs
+++ b/src/engine/checks.rs
@@ -350,7 +350,7 @@ pub fn lines(outcomes: &[Outcome]) -> Vec<String> {
 
 #[derive(Debug, PartialEq, Eq)]
 pub enum FreshnessStatus {
-    /// Age of the newest file, within the limit.
+    /// Age of the newest file that is read, within the limit.
     Fresh(Duration),
     Stale(Duration),
     Missing(String),
@@ -408,7 +408,8 @@ pub async fn run_freshness(loaded: &Loaded, now: SystemTime) -> Result<Vec<Fresh
         let status = if !loc.exists(&ctx).await.with_context(label)? {
             FreshnessStatus::Missing(loc.to_string())
         } else {
-            match loc.newest_modified(&ctx).await.with_context(label)? {
+            let newest = loc.newest_modified(&ctx, |below| file.reads(below)).await;
+            match newest.with_context(label)? {
                 None if loc.is_web() => FreshnessStatus::NoDate(loc.to_string()),
                 None => FreshnessStatus::NoFiles(loc.to_string()),
                 Some(newest) => {
--- a/src/engine/unit_tests.rs
+++ b/src/engine/unit_tests.rs
@@ -154,7 +154,8 @@ async fn schemas(loaded: &Loaded) -> Result<HashMap<String, Known>> {
             if loc.is_web() {
                 return Ok(None);
             }
-            if !loc.exists(&ctx).await? || loc.newest_modified(&ctx).await?.is_none() {
+            let newest = loc.newest_modified(&ctx, |below| file.reads(below));
+            if !loc.exists(&ctx).await? || newest.await?.is_none() {
                 return Ok(None);
             }
             let single_file = loc.is_file(&ctx).await?;
--- a/src/engine/watch.rs
+++ b/src/engine/watch.rs
@@ -8,15 +8,16 @@ use crate::engine::runner::{self, RunOptions};
 use crate::events::event::{Event, Events};
 use crate::events::outcomes::ModelStats;
 use crate::inputs::work::Work;
+use crate::project::config::FileSource;
 use crate::project::dag::Dag;
 use crate::project::loaded::Loaded;
 use crate::project::selector::Selector;
 use crate::storage::location::Location;
 use crate::storage::lock::LockHeld;
 pub use crate::util::files::Snapshot;
-use crate::util::files::{in_hidden_folder, record, sql_files_below};
+use crate::util::files::{in_hidden_folder, record, shown_in, sql_files_below};
 use anyhow::Result;
-use std::collections::{BTreeMap, BTreeSet};
+use std::collections::BTreeSet;
 use std::convert::Infallible;
 use std::path::{Path, PathBuf};
 use std::time::Duration;
@@ -42,15 +43,15 @@ fn models_dir(project: &Path) -> PathBuf {
     project.join("models")
 }
 
-/// The local file or directory each source reads; remote sources are not watched.
-fn source_paths(loaded: &Loaded) -> BTreeMap<String, PathBuf> {
+/// Each source with its local file or directory; remote sources are not watched.
+fn local_sources(loaded: &Loaded) -> Vec<(&String, &FileSource, PathBuf)> {
     loaded
         .config()
         .sources
         .files()
         .filter_map(|(name, file)| {
             let loc = Location::parse(loaded.root(), &file.path).ok()?;
-            Some((name.clone(), loc.local_path()?.to_path_buf()))
+            Some((name, file, loc.local_path()?.to_path_buf()))
         })
         .collect()
 }
@@ -62,8 +63,8 @@ pub fn snapshot(project: &Path, loaded: Option<&Loaded>) -> Snapshot {
     for path in sql_files_below(&models_dir(project)).unwrap_or_default() {
         record(&path, &mut snapshot);
     }
-    for path in loaded.map(source_paths).unwrap_or_default().values() {
-        record(path, &mut snapshot);
+    for (_, _, path) in loaded.map(local_sources).unwrap_or_default() {
+        record(&path, &mut snapshot);
     }
     snapshot
 }
@@ -134,13 +135,14 @@ pub fn changes(loaded: &Loaded, before: &Snapshot, after: &Snapshot) -> Changes
         let name = path.file_stem().unwrap_or_default().to_string_lossy();
         picked.insert(name.into_owned());
     }
-    for (source, root) in source_paths(loaded) {
-        if changed.iter().any(|p| p.starts_with(&root)) {
+    for (source, file, root) in local_sources(loaded) {
+        let mut below = changed.iter().filter(|path| path.starts_with(&root));
+        if below.any(|path| file.reads(&shown_in(&root, path))) {
             let readers = loaded
                 .dag()
                 .models()
                 .iter()
-                .filter(|m| m.sources.contains(&source));
+                .filter(|m| m.sources.contains(source));
             picked.extend(readers.map(|m| m.name.clone()));
         }
     }
--- a/src/outputs/state/inputs.rs
+++ b/src/outputs/state/inputs.rs
@@ -7,8 +7,8 @@ use crate::project::config::{Compression, FileSource, Source, SourceFormat};
 use crate::project::dag::{reads, Model, Reads};
 use crate::project::loaded::Loaded;
 use crate::project::output_paths::model_output;
-use crate::storage::location::Location;
-use crate::util::files::{record, Snapshot};
+use crate::storage::location::{below, Location};
+use crate::util::files::{record, shown_in, Snapshot};
 use crate::util::requests::in_order;
 use anyhow::{Context, Result};
 use datafusion::prelude::SessionContext;
@@ -31,7 +31,7 @@ struct Stamp {
     etag: Option<String>,
 }
 
-/// Every file under a path, by path text.
+/// The files under a path, by path text.
 type Files = BTreeMap<String, Stamp>;
 
 /// A hash of `Files`: another one means that a file was added, changed or removed.
@@ -185,7 +185,7 @@ async fn output_files(
     loaded: &Loaded,
     table: &Model,
 ) -> Result<Option<FilesHash>> {
-    let files = stamps_of(ctx, &model_output(loaded, table)?).await;
+    let files = stamps_of(ctx, &model_output(loaded, table)?, |_| true).await;
     Ok(files.as_ref().map(FilesHash::of))
 }
 
@@ -212,7 +212,7 @@ async fn source_input(
     let Some(compression) = configured_compression(ctx, file, &location).await else {
         return Ok(None);
     };
-    let files = stamps_of(ctx, &location).await;
+    let files = stamps_of(ctx, &location, |below| file.reads(below)).await;
     Ok(files.map(|files| SourceInput {
         path: file.path.clone(),
         format: file.format,
@@ -242,22 +242,32 @@ async fn configured_compression(
 /// Identifies an output's files as they are now: it changes with any rebuild,
 /// rollback or compaction. `None` when they cannot be listed.
 pub(crate) async fn output_id(ctx: &SessionContext, output: &Location) -> Option<String> {
-    Some(FilesHash::of(&stamps_of(ctx, output).await?).0)
+    Some(FilesHash::of(&stamps_of(ctx, output, |_| true).await?).0)
 }
 
-/// The stamp of every file under `location`; `None` when a remote listing
-/// fails, which must never read as "no files".
-async fn stamps_of(ctx: &SessionContext, location: &Location) -> Option<Files> {
+/// The stamp of every file under `location` that `is_read` takes, given its path from there;
+/// `None` when a remote listing fails, which must never read as "no files".
+async fn stamps_of(
+    ctx: &SessionContext,
+    location: &Location,
+    is_read: impl Fn(&str) -> bool,
+) -> Option<Files> {
     match location.local_path() {
-        Some(path) => Some(stamps(path)),
-        None => remote_stamps(ctx, location).await.ok(),
+        Some(path) => Some(stamps(path, is_read)),
+        None => remote_stamps(ctx, location, is_read).await.ok(),
     }
 }
 
-async fn remote_stamps(ctx: &SessionContext, location: &Location) -> Result<Files> {
+async fn remote_stamps(
+    ctx: &SessionContext,
+    location: &Location,
+    is_read: impl Fn(&str) -> bool,
+) -> Result<Files> {
+    let (_, root) = location.store(ctx)?;
     let objects = location.object_metas(ctx).await?;
     Ok(objects
         .into_iter()
+        .filter(|(_, meta)| is_read(&below(&meta.location, &root)))
         .map(|(object, meta)| {
             let since = SystemTime::from(meta.last_modified)
                 .duration_since(UNIX_EPOCH)
@@ -273,11 +283,12 @@ async fn remote_stamps(ctx: &SessionContext, location: &Location) -> Result<File
         .collect())
 }
 
-fn stamps(path: &Path) -> Files {
+fn stamps(root: &Path, is_read: impl Fn(&str) -> bool) -> Files {
     let mut snapshot = Snapshot::new();
-    record(path, &mut snapshot);
+    record(root, &mut snapshot);
     snapshot
         .into_iter()
+        .filter(|(path, _)| is_read(&shown_in(root, path)))
         .map(|(path, (modified, size))| {
             let since = modified.duration_since(UNIX_EPOCH).unwrap_or_default();
             let stamp = Stamp {
--- a/src/storage/location.rs
+++ b/src/storage/location.rs
@@ -8,6 +8,7 @@ use crate::events::event::Events;
 use crate::storage::azure_copy::AzureConnector;
 use crate::storage::object_copy;
 use crate::storage::web;
+use crate::util::files::shown_in;
 use anyhow::{anyhow, bail, Context, Result};
 use datafusion::execution::object_store::ObjectStoreUrl;
 use datafusion::prelude::SessionContext;
@@ -259,15 +260,21 @@ impl Location {
         }
     }
 
-    /// The newest modification time of the file/object here, or of any file
-    /// under a directory/prefix; `None` when there are no files.
-    pub async fn newest_modified(&self, ctx: &SessionContext) -> Result<Option<SystemTime>> {
+    /// The newest modification time of the file/object here, or of the files under a
+    /// directory/prefix that `is_read` takes, given their path from there; `None` when
+    /// there are none.
+    pub async fn newest_modified(
+        &self,
+        ctx: &SessionContext,
+        is_read: impl Fn(&str) -> bool,
+    ) -> Result<Option<SystemTime>> {
         match self {
             Self::Local(path) if path.is_file() => Ok(Some(modified(path)?)),
-            Self::Local(_) => {
+            Self::Local(folder) => {
                 let mut newest = None;
                 for file in self.files(ctx).await? {
-                    if let Self::Local(path) = file {
+                    let Self::Local(path) = file else { continue };
+                    if is_read(&shown_in(folder, &path)) {
                         newest = newest.max(Some(modified(&path)?));
                     }
                 }
@@ -289,6 +296,7 @@ impl Location {
                 Ok(list_meta(&store, &key)
                     .await?
                     .into_iter()
+                    .filter(|m| is_read(&below(&m.location, &key)))
                     .map(|m| SystemTime::from(m.last_modified))
                     .max())
             }
```

- [x] **Step 4: Run the tests**

Run the three commands of step 2, then `dev/run test --test it freshness::`, `skip::`, `watch::` and `remote_requests::`, and `dev/run test --lib state`

Expected: all pass. No pinned hash and no number of requests has changed.

- [x] **Step 5: Make four mistakes, one at a time, and take each back**

| Mistake | What has to fail |
|---|---|
| `\|_\| true` for the source in `inputs.rs` | `a_file_that_is_not_read_is_not_noticed`, first value |
| no `.filter` in the remote part of `newest_modified` | `objects_that_are_not_read_count_for_nothing` |
| `below.is_empty()` returns `false` | `a_source_that_is_one_file_is_noticed_whatever_it_is_called` |
| no `subfolders_are_read` in `reads` | `a_file_that_is_not_read_is_not_noticed`, for `_old/` |

- [x] **Step 6: Try the upgrade by hand**

In one folder, run the released image and then this branch (`dev/run exec cargo run -- -p <folder> run`), with the same absolute path for both, as the state has absolute paths. Use two sources, `clean/` with one CSV file and `stray/` with a `notes.txt` as well, and a model on each.

Expected: the first run of the branch says `up to date` for the model on `clean/` and builds the one on `stray/`. The second says `up to date` for both.

- [x] **Step 7: Commit**

```bash
git add src tests
git commit -m "fix: count only the files that a source reads"
```

---

### Task 3: Documentation

**Files:**
- Modify: `docs/sources.md`, `docs/testing.md`, `docs/running.md`, `docs/architecture.md`, `wiki/How-a-Run-Works.md`, `CHANGELOG.md`

- [x] **Step 1: Change the pages**

````diff
--- a/CHANGELOG.md
+++ b/CHANGELOG.md
@@ -9,7 +9,8 @@ the page that describes it. The headings, in this order, are **Breaking**, **Dep
 
 ## Next
 
-No model is built again after the upgrade. To go back to 0.4.1, first move all models and SQL tests out of their subfolders and
+No model is built again after the upgrade, except once those with a source folder that also has files that aren't read
+(the second entry under "Fixed"). To go back to 0.4.1, first move all models and SQL tests out of their subfolders and
 remove `tags`: 0.4.1 refuses both. The outputs can stay.
 
 ### Added
@@ -31,6 +32,9 @@ remove `tags`: 0.4.1 refuses both. The outputs can stay.
   changes; to have them at once, run `pqflow run --full`. An incremental model needs `--full-refresh`, which drops rows that
   the source no longer has. Subfolders whose name starts with `.` or `_` are left out, now also for Excel
   ([Subfolders](docs/sources.md#subfolders))
+- A file that a source folder doesn't read, such as `.DS_Store` or `notes.txt`, made the source fresh and its models build
+  again, also in watch mode. Now only the files that are read count. **`freshness` can fail where it passed**, also where a
+  program touches a marker such as `_SUCCESS` each time it ran, as that isn't read ([Data tests](docs/testing.md#data-tests))
 - `run --watch` printed a warning about the project, such as one about a password written in `pqflow.toml`, every second. Now
   it does so only when it builds ([Watch mode](docs/running.md#watch-mode))
 - A model whose SELECT ends with `ORDER BY` was often written with its rows out of order when it had a column of text,
--- a/docs/architecture.md
+++ b/docs/architecture.md
@@ -51,7 +51,7 @@ between them, and `engine/load.rs` alone names pqflow's own types. `tests/it/lay
 - `event.rs` — `Event`, and `Events`, where it is sent; `outcomes.rs` — results of models and tests; `report.rs` — the line `pqflow` prints for each event; `json.rs` — the line `--events` writes
 
 `storage/` — paths and what is at them:
-- `location.rs` — local and remote paths; `web.rs` (`https://`); `lock.rs` — one writer per local `output_dir`; `remote_lock.rs` — the same for a remote one, with an object that expires; `parquet_footer.rs` — reading a footer; `file_schemas.rs` — the files of a folder, each with its schema; `folder_files.rs` — which files of a folder a source reads
+- `location.rs` — local and remote paths; `web.rs` (`https://`); `lock.rs` — one writer per local `output_dir`; `remote_lock.rs` — the same for a remote one, with an object that expires; `parquet_footer.rs` — reading a footer; `file_schemas.rs` — the files of a folder, each with its schema; `folder_files.rs` — the files of a folder and its subfolders that may be read; which of them a source reads, by name, is `FileSource::reads` in `project/config/sources.rs`
 - `object_copy.rs` — copying an object, in parts when S3 finds it too large; `azure_copy.rs` — waiting for a copy that Azure finishes later
 
 `project/` — what a project says:
--- a/docs/running.md
+++ b/docs/running.md
@@ -55,9 +55,9 @@ skips a model (printing `- name  up to date`) when all of this still holds:
   `partition_by`, `materialized` with `updated_at`, `lookback`, `refresh`, `target_rows_per_file`,
   `sort_by`, `unique_key`, `delete_when`, `delete_missing`, `keep_history` and the [Parquet write options](outputs.md#parquet-write-options).
   Changing `on_schema_change`, `memory_limit`, `keep_snapshots`, `cluster`, `tags` or `publish` rebuilds nothing;
-- every source it reads has the same path in `pqflow.toml` and the same files, each
-  with the same modification time and size (a remote source's objects are listed, and their
-  ETags are compared too);
+- every source has the same path in `pqflow.toml`, and [the files that it reads](sources.md#subfolders)
+  are the same, each with the same modification time and size (a remote source's objects are
+  listed, and their ETags are compared too);
 - the outputs of the models it reads have the same files, modification times and sizes,
   and none of them was rebuilt in this run (an incremental model that added no rows, or a
   `lookback` or `refresh` model that rewrote no partition, does not count as rebuilt);
@@ -205,7 +205,7 @@ ballista-scheduler@56.0.0 ballista-executor@56.0.0` installs both programs.
 |------------|---------------|
 | a model, or add a new one | that model and everything downstream |
 | only the folder of a model | nothing |
-| a local source file | the models that read it, and everything downstream |
+| a local file that a source reads | the models that read the source, and everything downstream |
 | `pqflow.toml`, or delete a model | everything |
 
 Watch mode never skips a model, but it records what it builds in `.pqflow-state.toml`,
--- a/docs/sources.md
+++ b/docs/sources.md
@@ -100,7 +100,9 @@ still read in parallel.
 A directory source reads only the files that end in the format's extension: `.parquet`,
 `.csv`, `.json` or `.arrow` (any of the four for Excel). A single file is read whatever it is called. Local and remote
 sources work the same way. Freshness, `pqflow catalog` (which shows each source's `format`),
-watch mode and the output guard treat every format like Parquet. Changing a source's `format`,
+watch mode and the output guard treat every format like Parquet. **What a source doesn't read counts for nothing**:
+a `.DS_Store`, a `notes.txt`, a `_SUCCESS` marker or a [subfolder that is left out](#subfolders) makes it no fresher and
+builds no model again. Changing a source's `format`,
 `has_header`, `delimiter` or `sheet` rebuilds the models that read it. Outputs are always Parquet.
 
 **Web sources.** A source can be one file at an `https://` address, in any format:
@@ -608,7 +610,7 @@ all of them must be of one kind. A folder that holds several kinds (`orders.csv`
 `orders.csv.gz`) fails when it is read, naming a file of each kind; set `compression` to read
 one kind and ignore the rest. Folder matching still covers `.json` only, not `.ndjson` or
 `.jsonl`. `has_header`, `delimiter` and the by-name column matching work on compressed CSV.
-Freshness reads the newest file under the path. `pqflow catalog` shows each source's
+Freshness takes the newest of the files that the source reads. `pqflow catalog` shows each source's
 `compression`. Changing a source's `compression` rebuilds the models that read it.
 
 ## Google Sheets
--- a/docs/testing.md
+++ b/docs/testing.md
@@ -28,15 +28,16 @@ Write the table's name as the project does. The printed query has it in lower ca
 as `top`. So a check of `Top` can't run in a project that also has a `top`: rename one.
 
 A source of files can also set a `freshness` limit (see Configuration). `pqflow test` then checks
-that the newest file under the source is no older than the limit, with no `[tests]` entry
-and no `pqflow run` needed. Each checked source gets a line before the column checks:
+that the newest file that the source reads is no older than the limit, with no `[tests]` entry
+and no `pqflow run` needed. Other files in its folder don't count, such as a `_SUCCESS` marker; an empty file with the
+right extension does. Each checked source gets a line before the column checks:
 
 ```
 ✓ freshness  orders  age 3h, limit 24h
 ✗ freshness  customers  age 48h, limit 24h
 ```
 
-A missing source or one with no files fails too. A file dated in the future counts as age
+A missing source or one with no files to read fails too. A file dated in the future counts as age
 zero. Freshness checks count in the `N of M tests failed` total.
 
 `relationships` checks that every non-NULL value of a column exists in a column of
--- a/wiki/How-a-Run-Works.md
+++ b/wiki/How-a-Run-Works.md
@@ -41,7 +41,7 @@ A model starts as soon as every model it reads is built or skipped, so a slow on
 
 A model is up to date when its fingerprint matches the run state, its source files and upstream outputs are the same as last time, nothing it reads was changed by this run, and its output still exists. An incremental model that ran but added no rows, or a `lookback` or `refresh` model that rewrote no partition, changed nothing, so its readers are still skipped.
 
-Files are compared by **modification time and size**, plus the ETag in object storage. Contents aren't read. That makes the check quick, and it is why a file changed without a new time or size goes unnoticed. `--full` is the way around it. The state keeps one hash per source or model read, not the list of files, so a source of thousands of files doesn't make it large.
+Of a source that is a folder, only the files that it reads count, so a `.DS_Store` or a marker file builds nothing again. Files are compared by **modification time and size**, plus the ETag in object storage. Contents aren't read. That makes the check quick, and it is why a file changed without a new time or size goes unnoticed. `--full` is the way around it. The state keeps one hash per source or model read, not the list of files, so a source of thousands of files doesn't make it large.
 
 Some models can't be judged from outside, so they are never skipped: those that read a database, a Google Sheet, a web API or an `https://` file, and `refresh` models, whose partitions come due with time.
 
````

- [x] **Step 2: Check everything**

Run: `dev/run changed`, then `dev/run interface`

Expected: both end without a failure. `src/storage/*` is in it, so the storage suites, the cluster and the upgrade run too. The storage suites try `notes.txt` against real servers (`rebuilds_after_a_source_object_is_added_or_removed`).

- [x] **Step 3: Commit**

```bash
git add docs wiki CHANGELOG.md
git commit -m "docs: say that only the files a source reads count"
```

---

## After the merge, in pqflow-testbed

Put an image with this fix into `pqflow-version` and run `./testbed gaps`: A20 and A22 should become `native`. That is work of its own.
