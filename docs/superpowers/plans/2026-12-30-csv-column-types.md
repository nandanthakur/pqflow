# Column Types of a CSV Source Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A CSV source can say which type a column has, so that the postcode `00123` keeps its zeros ([326](https://github.com/nandanthakur/pqflow/issues/326)).

**Architecture:** `columns = { postcode = "text" }` is read with the parser that MongoDB and web APIs use for theirs; it moves from `connectors/` to `util/`, where the config can reach it. The declared types replace the guessed ones in each file's columns, before the files of a folder are compared. The state file records them, so another type builds the readers again.

**Tech Stack:** Rust, DataFusion 56.0.0. No new dependency.

**Done** on 2026-12-30, as written, with all the types. `dev/run changed` has run since with every suite, and `dev/run features`; both passed. The deliberate mistakes of task 1 were tried on the same code before the plan was written, not again.

---

## What it does

```toml
[sources]
tills = { path = "data/tills.csv", columns = { postcode = "text", quantity = "text" } }
```

- **Columns that aren't named are guessed as before**, and a source without `columns` is opened exactly as before.
- **In a folder**, a declared column has its type in every file. Where a file lacks it, it is `NULL`, as today. A column that **no** file has is an error that lists those there are.
- With `has_header = false` the names are `column_1`, `column_2` and so on.
- On any source but CSV, `columns` is an error, unless its `type` has a `columns` of its own.

## Which types

Those that `columns` has for MongoDB and web APIs, except `binary` and `text[]`, which DataFusion's CSV reader can't read. The issue left this open. I asked the reader what it does with values that almost fit:

| Type | Value | Result |
|---|---|---|
| `text` | `00123`, an empty one | `00123`, `NULL` |
| `bigint` | `1.5`, `1e3`, `N/A` | an error |
| **`decimal(10, 2)`** | **`1.999`** | **2.00, without an error** |
| `decimal(10, 2)` | `123456789.00` | an error |
| `boolean` | `TRUE`; `1`, `yes` | true; an error |
| **`date`** | **`2026-01-02T10:00:00`** | **`2026-01-02`, without an error** |
| `date` | `02.01.2026` | an error |
| `timestamp` | `2026-01-02T10:00:00+02:00` | `2026-01-02T08:00:00` |

The two in bold change a value without a word. `CAST` in SQL does the same, so the plan keeps them and the page says so.

**`timestamp` has no time zone here**, while in MongoDB and web APIs it is in UTC. A guessed one has none either, and a till's `10:00` is rarely UTC.

**To decide: all of these, or only `text` at first?** `text` alone closes the issue, as a model can convert the rest. I would take all: an `amount` that has only whole numbers one day is guessed as another type that day, and `columns = { amount = "decimal(10, 2)" }` settles it at the source. They cost no code of their own.

## What changes for users

- **No model is built again by the upgrade.** The state file has `columns` only for a source that declares some, and its version stays 2.
- pqflow 0.4.1 refuses the new key, so remove it before going back. The changelog says so.
- The Rust interface stays the same.

## Not in this plan

- `columns` for JSON, Excel, Parquet and Arrow, as the issue says. The key is an error there.
- The error of the reader, `Error while parsing value 'N/A' as type 'Int64' for column 1`, which comes from Arrow and doesn't name the column. Troubleshooting explains it.
- A folder without headers whose files disagree in a column that isn't declared. It fails today and still does; now the column can be declared.

## Files

| Task | Changed |
|---|---|
| 1 | new: `tests/it/csv_columns.rs`; moved: `src/connectors/column_types.rs` to `src/util/declared_types.rs`; `src/util.rs`, `src/connectors.rs` and the four files that import it; `src/project/config/sources.rs`, `sources/parse.rs`, `sources/file_format.rs`; `src/inputs/sources.rs`, `src/inputs/source_columns.rs`; `src/outputs/state/inputs.rs`; `tests/it/main.rs`, `tests/it/source_config.rs`, `tests/it/cluster.rs`; `dev/affected.map`, `docs/architecture.md` |
| 2 | `docs/sources.md`, `docs/configuration.md`, `docs/running.md`, `docs/troubleshooting.md`, `CHANGELOG.md` |

## Before you start

```bash
git fetch origin
git switch -c csv-column-types origin/main
```

To apply a diff below, save it to a file and run `git apply <file>`. Everything is compiled through `dev/run`. The commits are made only if the person you work for asked for them.

**The code below was compiled and tested together before this plan was written, and then taken out again.** Before the code, the nine tests of `csv_columns` and the one for the messages failed; with it they pass. So do `dev/run check`, `dev/run test`, `dev/run interface`, `dev/run cluster-1 cluster-2`, `dev/run upgrade` and the documentation checks. **Not run yet:** the storage, database, `mixed`, `odbc`, `adbc` and `terraform` suites, `checkouts` and `features`. Task 2 runs them.

---

### Task 1: Read the declared types

**Files:** those of task 1 in the table above.

- [x] **Step 1: Write the failing tests**

`tests/it/cluster.rs` checks that the types reach the workers, for a folder and for one file in S3.

```diff
diff --git a/tests/it/cluster.rs b/tests/it/cluster.rs
--- a/tests/it/cluster.rs
+++ b/tests/it/cluster.rs
@@ -669,6 +669,24 @@ async fn every_file_format_gives_the_same_rows() {
         env(BUCKET)
     ));
     models.push(("m_deep".into(), "SELECT * FROM deep".into()));
+    // Declared types reach the workers, for a folder and for one file.
+    std::fs::create_dir(local.path().join("typed")).unwrap();
+    for (key, body) in [
+        ("typed/a.csv", "id,code\n1,00123\n"),
+        ("typed/b.csv", "id,code\n2,D-04567\n"),
+    ] {
+        local.write(key, body);
+        upload(&folder, key, body.into()).await;
+    }
+    for (name, path) in [("typed", "typed"), ("typed_file", "typed/a.csv")] {
+        let keys = "format = \"csv\", columns = { code = \"text\" }";
+        let bucket = env(BUCKET);
+        lists[0].push_str(&format!("{name} = {{ path = \"{path}\", {keys} }}\n"));
+        lists[1].push_str(&format!(
+            "{name} = {{ path = \"s3://{bucket}/{folder}/{path}\", {keys} }}\n"
+        ));
+        models.push((format!("m_{name}"), format!("SELECT * FROM {name}")));
+    }
 
     let cluster = Cluster::start();
     let toml = |sources: &str| format!("output_dir = \"out\"\n[sources]\n{sources}");
diff --git a/tests/it/csv_columns.rs b/tests/it/csv_columns.rs
new file mode 100644
--- /dev/null
+++ b/tests/it/csv_columns.rs
@@ -0,0 +1,207 @@
+//! `columns` of a CSV source: the types that aren't left to a guess.
+
+use crate::common::TempProject;
+use datafusion::arrow::util::display::array_value_to_string;
+use datafusion::prelude::*;
+use pqflow::internals::catalog::{catalog, to_json};
+use pqflow::internals::runner::{self, RunOptions};
+use pqflow::internals::state::STATE_FILE;
+use pqflow::internals::{load_project, Work};
+
+/// A project whose source `t` has `path` and `keys`, and whose model `m` is `sql`.
+fn project(path: &str, keys: &str, sql: &str) -> TempProject {
+    let project = TempProject::new();
+    std::fs::create_dir_all(project.path().join("data/t")).unwrap();
+    configure(&project, path, keys);
+    project.write("models/m.sql", sql);
+    project
+}
+
+fn configure(project: &TempProject, path: &str, keys: &str) {
+    let source = format!("t = {{ path = \"{path}\", format = \"csv\"{keys} }}");
+    let config = format!("output_dir = \"out\"\n[sources]\n{source}\n");
+    project.write("pqflow.toml", &config);
+}
+
+/// How many models a run built that skips what is up to date.
+async fn run(project: &TempProject) -> anyhow::Result<usize> {
+    let loaded = load_project(project.path())?;
+    let options = RunOptions {
+        skip_up_to_date: true,
+        ..RunOptions::default()
+    };
+    let built = runner::run_with(&Work::on(&loaded), &options).await?;
+    Ok(built.len())
+}
+
+async fn run_error(project: &TempProject) -> String {
+    format!("{:#}", run(project).await.unwrap_err())
+}
+
+/// The rows of `m`, each with its cells between bars.
+async fn rows(project: &TempProject) -> Vec<String> {
+    run(project).await.unwrap();
+    let ctx = SessionContext::new();
+    let file = project.path().join("out/m.parquet");
+    let options = ParquetReadOptions::default();
+    let frame = ctx.read_parquet(file.to_str().unwrap(), options).await;
+    let mut rows = Vec::new();
+    for batch in frame.unwrap().collect().await.unwrap() {
+        for row in 0..batch.num_rows() {
+            let cells = batch.columns().iter().map(|c| match c.is_null(row) {
+                true => "NULL".to_string(),
+                false => array_value_to_string(c, row).unwrap(),
+            });
+            rows.push(cells.collect::<Vec<_>>().join("|"));
+        }
+    }
+    rows
+}
+
+const TEXT: &str = ", columns = { postcode = \"text\" }";
+
+#[tokio::test]
+async fn a_declared_column_keeps_its_zeros_and_the_others_are_guessed() {
+    let sql = "SELECT postcode, amount, arrow_typeof(amount) AS t FROM t ORDER BY 1";
+    let p = project("data/t.csv", TEXT, sql);
+    p.write(
+        "data/t.csv",
+        "postcode,amount\n00123,1.50\n04567,2.25\n,3\n",
+    );
+    assert_eq!(
+        rows(&p).await,
+        [
+            "00123|1.5|Float64",
+            "04567|2.25|Float64",
+            "NULL|3.0|Float64"
+        ]
+    );
+}
+
+#[tokio::test]
+async fn files_that_differ_all_give_the_declared_type() {
+    let sql = "SELECT postcode, amount FROM t ORDER BY amount";
+    let p = project("data/t", TEXT, sql);
+    p.write("data/t/a.csv", "postcode,amount\n00123,1\n");
+    p.write("data/t/b.csv", "amount,postcode\n2,D-04567\n");
+    p.write("data/t/c.csv", "amount\n3\n");
+    p.write("data/t/d.csv", "postcode,amount\n");
+    assert_eq!(rows(&p).await, ["00123|1", "D-04567|2", "NULL|3"]);
+}
+
+#[tokio::test]
+async fn files_that_only_differ_in_a_declared_column_are_read_together() {
+    let p = project("data/t", TEXT, "SELECT postcode FROM t ORDER BY 1");
+    p.write("data/t/a.csv", "postcode,amount\n00123,1\n");
+    p.write("data/t/b.csv", "postcode,amount\nD-04567,2\n");
+    assert_eq!(rows(&p).await, ["00123", "D-04567"]);
+}
+
+#[tokio::test]
+async fn a_value_that_is_no_number_after_many_rows_is_read_as_text() {
+    let sql = "SELECT count(*) AS n, sum(TRY_CAST(quantity AS BIGINT)) AS pieces FROM t";
+    let p = project("data/t.csv", ", columns = { quantity = \"text\" }", sql);
+    let numbers: String = (1..=1200).map(|n| format!("{n},1\n")).collect();
+    p.write("data/t.csv", &format!("id,quantity\n{numbers}1201,N/A\n"));
+    assert_eq!(rows(&p).await, ["1201|1200"]);
+
+    configure(&p, "data/t.csv", ", columns = { quantity = \"bigint\" }");
+    let error = run_error(&p).await;
+    assert!(error.contains("Error while parsing value 'N/A'"), "{error}");
+}
+
+#[tokio::test]
+async fn every_type_is_read() {
+    let columns =
+        ", columns = { a = \"text\", b = \"BigInt\", c = \"double\", d = \"decimal(10, 2)\", \
+                   e = \"boolean\", f = \"date\", g = \"timestamp\", h = \"decimal\" }";
+    let names = ["a", "b", "c", "d", "e", "f", "g", "h"];
+    let typeof_each = names.map(|n| format!("arrow_typeof({n}) AS t{n}"));
+    let sql = format!("SELECT *, {} FROM t", typeof_each.join(", "));
+    let p = project("data/t.csv", columns, &sql);
+    p.write(
+        "data/t.csv",
+        "a,b,c,d,e,f,g,h\n1,2,3,4,true,2026-01-02,2026-01-02T10:00:00+02:00,5\n",
+    );
+    assert_eq!(
+        rows(&p).await,
+        [
+            "1|2|3.0|4.00|true|2026-01-02|2026-01-02T08:00:00|5.00000000000000000000|Utf8|Int64|\
+          Float64|Decimal128(10, 2)|Boolean|Date32|Timestamp(µs)|Decimal128(38, 20)"
+        ]
+    );
+}
+
+#[tokio::test]
+async fn without_a_header_the_columns_are_named_by_their_place() {
+    let columns = ", has_header = false, columns = { column_1 = \"text\" }";
+    let sql = "SELECT column_1, column_2 FROM t ORDER BY 2";
+    let p = project("data/t", columns, sql);
+    p.write("data/t/a.csv", "00123,1\n");
+    p.write("data/t/b.csv", "D-1,2\n");
+    assert_eq!(rows(&p).await, ["00123|1", "D-1|2"]);
+}
+
+#[tokio::test]
+async fn a_column_that_no_file_has_fails_with_those_there_are() {
+    let columns = ", columns = { Postcode = \"text\" }";
+    let expected = "source 't' has no column 'Postcode' to give a type to; its columns are \
+                    postcode, amount";
+    for (path, files) in [
+        ("data/t.csv", vec![("data/t.csv", "postcode,amount\n1,1\n")]),
+        (
+            "data/t",
+            vec![
+                ("data/t/a.csv", "postcode,amount\n1,1\n"),
+                ("data/t/b.csv", "postcode,amount\n1,1\n"),
+            ],
+        ),
+        (
+            "data/t",
+            vec![
+                ("data/t/a.csv", "postcode\n1\n"),
+                ("data/t/b.csv", "amount\n1\n"),
+            ],
+        ),
+    ] {
+        let p = project(path, columns, "SELECT * FROM t");
+        for (file, text) in files {
+            p.write(file, text);
+        }
+        let error = run_error(&p).await;
+        assert!(error.contains(expected), "{path}: {error}");
+    }
+}
+
+#[tokio::test]
+async fn only_another_type_builds_the_models_again() {
+    let p = project("data/t.csv", "", "SELECT * FROM t");
+    p.write("data/t.csv", "postcode,amount\n00123,1.50\n");
+    assert_eq!(run(&p).await.unwrap(), 1);
+    let state = || std::fs::read_to_string(p.path().join("out").join(STATE_FILE)).unwrap();
+    assert!(!state().contains("columns"), "{}", state());
+
+    for (keys, built) in [
+        (TEXT, 1),
+        (TEXT, 0),
+        (", columns = { postcode = \" TEXT\" }", 0),
+        (", columns = { postcode = \"decimal(5, 0)\" }", 1),
+        (", columns = { postcode = \"decimal(5)\" }", 0),
+        ("", 1),
+    ] {
+        configure(&p, "data/t.csv", keys);
+        assert_eq!(run(&p).await.unwrap(), built, "{keys}");
+    }
+}
+
+#[tokio::test]
+async fn the_catalog_shows_the_declared_type() {
+    let p = project("data/t.csv", TEXT, "SELECT * FROM t");
+    p.write("data/t.csv", "postcode,amount\n00123,1.50\n");
+    let loaded = load_project(p.path()).unwrap();
+    let json = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
+    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
+    let column = &json["sources"][0]["columns"][0];
+    assert_eq!(column["name"], "postcode", "{json}");
+    assert!(column["type"].as_str().unwrap().contains("Utf8"), "{json}");
+}
diff --git a/tests/it/main.rs b/tests/it/main.rs
--- a/tests/it/main.rs
+++ b/tests/it/main.rs
@@ -32,6 +32,7 @@ mod config_env_run;
 mod connections;
 mod connector_example;
 mod connectors;
+mod csv_columns;
 mod cut_connections;
 mod dag;
 mod data_tests;
diff --git a/tests/it/source_config.rs b/tests/it/source_config.rs
--- a/tests/it/source_config.rs
+++ b/tests/it/source_config.rs
@@ -30,7 +30,7 @@ fn every_mistake_in_a_source_has_its_own_message() {
         ),
         (
             r#"{ path = "a.parquet", colour = "red" }"#,
-            r#"source 's': unknown key "colour"; expected path, freshness, format, compression, has_header, delimiter, sheet, type, connection or table"#,
+            r#"source 's': unknown key "colour"; expected path, freshness, format, compression, has_header, delimiter, columns, sheet, type, connection or table"#,
         ),
         (
             r#"{ path = "a.parquet", table = "t" }"#,
@@ -144,6 +144,30 @@ fn every_mistake_in_a_source_has_its_own_message() {
             r#"{ path = "a.csv", delimiter = 1 }"#,
             r#"source 's': delimiter must be a one-character string, got integer"#,
         ),
+        (
+            r#"{ path = "a.parquet", columns = { a = "text" } }"#,
+            r#"source 's': columns only applies to csv sources, but this one is parquet"#,
+        ),
+        (
+            r#"{ path = "a.csv", columns = ["a"] }"#,
+            r#"source 's': columns must be a table such as { id = "bigint" }, got array"#,
+        ),
+        (
+            r#"{ path = "a.csv", columns = {} }"#,
+            r#"source 's': columns is empty"#,
+        ),
+        (
+            r#"{ path = "a.csv", columns = { a = 1 } }"#,
+            r#"source 's': column "a" must have a type in quotes, got integer"#,
+        ),
+        (
+            r#"{ path = "a.csv", columns = { a = "varchar" } }"#,
+            r#"source 's': column "a": "varchar" is not a type of a CSV column; use text, bigint, double, decimal, decimal(p, s), boolean, date or timestamp"#,
+        ),
+        (
+            r#"{ path = "a.csv", columns = { a = "text[]" } }"#,
+            r#"source 's': column "a": "text[]" is not a type of a CSV column; use text, bigint, double, decimal, decimal(p, s), boolean, date or timestamp"#,
+        ),
         (
             r#"{ type = 5 }"#,
             r#"source 's': type must be a string ("postgres", "mysql", "sqlite", "duckdb", "clickhouse", "mssql", "oracle", "flight_sql", "odbc", "adbc", "mongodb", "cassandra", "google_sheet" or "http_api"), got integer"#,
```

- [x] **Step 2: Run them to see them fail**

Run: `dev/run test --test it -- csv_columns:: source_config::`

Expected: all of `csv_columns` fail, and `every_mistake_in_a_source_has_its_own_message`: `unknown key "columns"`.

- [x] **Step 3: Write the code**

`docs/architecture.md` is in this commit, as a test wants every module named there.

```diff
diff --git a/dev/affected.map b/dev/affected.map
--- a/dev/affected.map
+++ b/dev/affected.map
@@ -125,7 +125,7 @@ src/connectors/google_sheet*                 google_sheets sheet_config:: source
 src/connectors/http.rs                       publish_http:: publish_http_deletes:: http_api:: connectors::
 src/connectors/http_api*                     http_api:: http_api_incremental:: http_api_oauth:: http_api_services:: column_freshness:: source_config:: connectors::
 src/connectors/http_destination.rs           publish_http:: publish_http_deletes:: connectors::
-src/connectors/column_types.rs               mongodb http_api:: db_source_load:: source_config:: features
+src/util/declared_types.rs                   mongodb http_api:: db_source_load:: source_config:: csv_columns:: features
 src/connectors/column_builder.rs             mongodb http_api:: features
 src/connectors/file_destination.rs           publish_file:: connectors:: storage
 src/connectors/encoded_file.rs               publish_file:: publish_http:: publish_sheet:: storage
diff --git a/docs/architecture.md b/docs/architecture.md
--- a/docs/architecture.md
+++ b/docs/architecture.md
@@ -45,7 +45,7 @@ between them, and `engine/load.rs` alone names pqflow's own types. `tests/it/lay
 `lib.rs` has the public names, which `main.rs` uses alone, and `internals`, which only `tests/` may use.
 
 `util/` — knows nothing of configs, models or files:
-- `sql.rs` — quoting and placeholders; `filters.rs` — the filters of a query as conditions that a server can run; `connection_text.rs` — passwords written in a connection, and errors without a login; `expand.rs` — `${NAME}` in config values; `column_types.rs` — types as compared, as written and as a project names them; `units.rs` — counts, sizes and times as printed; `errors.rs` — the kind of an error (`ErrorKind`), which every layer can attach, and `ConnectionLost`, after which a model is built again; `time.rs` — times as text; `clock.rs` — whether SQL asks for the time; `file_copy.rs` — writing a DataFrame to files with DataFusion's `COPY`, in the order of its last `ORDER BY`; `files.rs` — times and sizes of local files, and the `.sql` files at any depth in a folder; `json_columns.rs` — the columns of JSON rows in one order; `requests.rs` — asking for several things at once and taking the answers in order
+- `sql.rs` — quoting and placeholders; `filters.rs` — the filters of a query as conditions that a server can run; `connection_text.rs` — passwords written in a connection, and errors without a login; `expand.rs` — `${NAME}` in config values; `column_types.rs` — types as compared, as written and as a project names them; `declared_types.rs` — the types that `columns` can give a source that has none of its own; `units.rs` — counts, sizes and times as printed; `errors.rs` — the kind of an error (`ErrorKind`), which every layer can attach, and `ConnectionLost`, after which a model is built again; `time.rs` — times as text; `clock.rs` — whether SQL asks for the time; `file_copy.rs` — writing a DataFrame to files with DataFusion's `COPY`, in the order of its last `ORDER BY`; `files.rs` — times and sizes of local files, and the `.sql` files at any depth in a folder; `json_columns.rs` — the columns of JSON rows in one order; `requests.rs` — asking for several things at once and taking the answers in order
 
 `events/` — what a command reports while it works:
 - `event.rs` — `Event`, and `Events`, where it is sent; `outcomes.rs` — results of models and tests; `report.rs` — the line `pqflow` prints for each event; `json.rs` — the line `--events` writes
@@ -72,7 +72,7 @@ between them, and `engine/load.rs` alone names pqflow's own types. `tests/it/lay
 - `databases/shared/` — what several databases use: `connection` (the URLs), `file` (the path of a database that is a file), `scan` (what DataFusion sees, which filters are pushed down, and which errors are a lost connection), `join_keys` (sends the keys of a join to Postgres and MySQL), `select` (the SELECT, filters and casts of those pqflow writes a SELECT for), `server` (what those that take SQL share), `replace` (what publishing shares), `swap` (publishing without a transaction)
 - `google_sheet.rs` + `google_sheet/` (`publish`, and with the feature `google-sheets` `client`, the requests, `api`, reading, and `write`); `file_destination.rs` (publishing to a file) and `http_destination.rs` (over HTTP), which share `encoded_file.rs` (the formats)
 - `http_api.rs` + `http_api/` — web APIs as sources: `pages` (the requests), `paging` (what asks for the next page), `answer` (finding values in JSON), `rows` (the table), `incremental` (asking only for the rows since a time), `oauth` (getting a token) and `services` (the settings of well-known APIs, a file each in `services/`)
-- `http.rs` — the login, the client and the tries of what speaks HTTP; `column_types.rs` — the types that `columns` can give a source of documents, and `column_builder.rs` — reading values into them
+- `http.rs` — the login, the client and the tries of what speaks HTTP; `column_builder.rs` — reading values into the types that `columns` gives a source of documents
 
 `outputs/` — the Parquet outputs:
 - `output.rs` — `Output`: whether a model is built, and reading it; `output_write.rs` — staging rows and putting them in place; `parquet_write.rs` — the only writer of outputs; `write_checks.rs` — column checks before a write
diff --git a/src/connectors.rs b/src/connectors.rs
--- a/src/connectors.rs
+++ b/src/connectors.rs
@@ -3,7 +3,6 @@
 
 pub(crate) mod built_in;
 mod column_builder;
-mod column_types;
 pub(crate) mod databases;
 mod encoded_file;
 pub(crate) mod file_destination;
diff --git a/src/connectors/databases/mongodb.rs b/src/connectors/databases/mongodb.rs
--- a/src/connectors/databases/mongodb.rs
+++ b/src/connectors/databases/mongodb.rs
@@ -16,7 +16,7 @@ use super::shared::swap;
 #[cfg(feature = "mongodb")]
 use super::source::Open;
 use super::{ColumnType, Database};
-use crate::connectors::column_types::column_type;
+use crate::util::declared_types::column_type;
 
 pub(crate) struct Mongodb;
 
diff --git a/src/connectors/databases/mongodb/values.rs b/src/connectors/databases/mongodb/values.rs
--- a/src/connectors/databases/mongodb/values.rs
+++ b/src/connectors/databases/mongodb/values.rs
@@ -5,7 +5,7 @@
 //! value: a string as it is, everything else as `text` writes it.
 
 use crate::connectors::column_builder::{AnyError, Value};
-use crate::connectors::column_types::column_type;
+use crate::util::declared_types::column_type;
 use datafusion::arrow::compute::kernels::cast_utils::parse_decimal;
 use datafusion::arrow::datatypes::{DataType, Decimal128Type};
 use datafusion::common::ScalarValue;
diff --git a/src/connectors/databases/source.rs b/src/connectors/databases/source.rs
--- a/src/connectors/databases/source.rs
+++ b/src/connectors/databases/source.rs
@@ -1,10 +1,10 @@
 //! A type of database as a type of source: what `[sources]` sets for a table of one.
 
-use crate::connectors::column_types;
 use crate::connectors::databases::Database;
 use crate::project::connector::{
     BoxFuture, Opening, Place, Settings, Source, SourceType, FRESHNESS_NEEDS_COLUMN,
 };
+use crate::util::declared_types;
 use crate::util::errors::ErrorKind;
 use crate::util::sql::is_table_name;
 use anyhow::{anyhow, bail, Result};
@@ -130,10 +130,10 @@ fn declared_columns<D: Database>(settings: &Settings) -> Result<Vec<(String, Dat
             D::NAME
         )
     })?;
-    let columns = column_types::table_of(columns)?.iter();
+    let columns = declared_types::table_of(columns)?.iter();
     columns
         .map(|(name, declared)| {
-            let data_type = column_types::declared(name, declared, column_type)?;
+            let data_type = declared_types::declared(name, declared, column_type)?;
             Ok((name.clone(), data_type))
         })
         .collect()
diff --git a/src/connectors/http_api/rows.rs b/src/connectors/http_api/rows.rs
--- a/src/connectors/http_api/rows.rs
+++ b/src/connectors/http_api/rows.rs
@@ -6,11 +6,11 @@
 //! that comes from the first ones changes with the data.
 
 use crate::connectors::column_builder::{AnyError, Builder, Value};
-use crate::connectors::column_types::{column_type, table_of};
 use crate::connectors::http::PrivateFolder;
 use crate::connectors::http_api::answer::{
     compact, fields, find, is_number, items, kind, text, Pointer,
 };
+use crate::util::declared_types::{column_type, table_of};
 use crate::util::json_columns;
 use anyhow::{anyhow, bail, Context, Result};
 use datafusion::arrow::array::timezone::Tz;
diff --git a/src/inputs/source_columns.rs b/src/inputs/source_columns.rs
--- a/src/inputs/source_columns.rs
+++ b/src/inputs/source_columns.rs
@@ -55,7 +55,10 @@ pub(crate) async fn register_by_name(
     }
     if source.format == SourceFormat::Csv && !source.has_header {
         check_same_count(name, &files)?;
-        return Ok(Folder::OneTable(None));
+        return match source.columns.is_empty() {
+            true => Ok(Folder::OneTable(None)),
+            false => one_table(&files),
+        };
     }
     // Files that agree in names, order and types are read as one listing table.
     let columns = |f: &FileSchema| -> Vec<(String, DataType)> {
@@ -68,6 +71,7 @@ pub(crate) async fn register_by_name(
         return one_table(&files);
     }
     let union = union_columns(name, &files)?;
+    check_declared(name, source, &union)?;
     let mut parts = Vec::with_capacity(files.len());
     for file in &files {
         let exprs = union
@@ -99,6 +103,42 @@ pub(crate) async fn register_by_name(
     Ok(Folder::Registered)
 }
 
+/// `guessed` with the types that the source declares.
+fn with_declared(source: &FileSource, guessed: &Schema) -> Schema {
+    let fields = guessed.fields().iter().map(|field| {
+        let field = field.as_ref().clone();
+        match source.columns.get(field.name()) {
+            Some(data_type) => field.with_data_type(data_type.clone()),
+            None => field,
+        }
+    });
+    Schema::new(fields.collect::<Vec<_>>())
+}
+
+/// The columns of a CSV source that one table reads: those it declares, and the others as
+/// `guessed` has them.
+pub(crate) fn declared_schema(name: &str, source: &FileSource, guessed: &Schema) -> Result<Schema> {
+    let schema = with_declared(source, guessed);
+    let fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
+    check_declared(name, source, &fields)?;
+    Ok(schema)
+}
+
+/// A declared column that isn't there is misspelled, or its file has changed.
+fn check_declared(name: &str, source: &FileSource, fields: &[Field]) -> Result<()> {
+    let is_there = |column: &str| fields.iter().any(|f| f.name() == column);
+    match source.columns.keys().find(|column| !is_there(column)) {
+        Some(column) => {
+            let columns: Vec<&str> = fields.iter().map(|f| f.name().as_str()).collect();
+            plan_err!(
+                "source '{name}' has no column '{column}' to give a type to; its columns are {}",
+                columns.join(", ")
+            )
+        }
+        None => Ok(()),
+    }
+}
+
 /// Merged the way DataFusion merges the files of one table.
 fn one_table(files: &[FileSchema]) -> Result<Folder> {
     if files.is_empty() {
@@ -212,7 +252,11 @@ async fn source_files(
                 .with_has_header(source.has_header)
                 .with_delimiter(source.delimiter)
                 .with_file_compression_type(compression.to_file_compression());
-            format_schemas(ctx, url, &format!(".csv{suffix}"), &format).await
+            let mut files = format_schemas(ctx, url, &format!(".csv{suffix}"), &format).await?;
+            for file in &mut files {
+                file.schema = Arc::new(with_declared(source, &file.schema));
+            }
+            Ok(files)
         }
         SourceFormat::Json => {
             let suffix = format!(".json{suffix}");
diff --git a/src/inputs/sources.rs b/src/inputs/sources.rs
--- a/src/inputs/sources.rs
+++ b/src/inputs/sources.rs
@@ -312,20 +312,31 @@ pub(crate) async fn register_file(
             }
         }
         SourceFormat::Csv => {
-            if !single_file {
-                let folder =
-                    source_columns::register_by_name(ctx, name, source, url, compression).await?;
-                if matches!(folder, Folder::Registered) {
-                    return Ok(());
-                }
-            }
             let extension = suffix_for(".csv");
             let options = CsvReadOptions::new()
                 .has_header(source.has_header)
                 .delimiter(source.delimiter)
                 .file_compression_type(compression.to_file_compression())
                 .file_extension(&extension);
-            register_table(ctx, name, url, single_file, options, None).await
+            // Without declared columns the types are left to DataFusion.
+            let is_declared = !source.columns.is_empty();
+            let guessed = if !single_file {
+                match source_columns::register_by_name(ctx, name, source, url, compression).await? {
+                    Folder::Registered => return Ok(()),
+                    Folder::OneTable(schema) => schema.filter(|_| is_declared),
+                }
+            } else if is_declared {
+                let listing =
+                    options.to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
+                let (state, location) = (ctx.state(), ListingTableUrl::parse(url)?);
+                let schema = listing.infer_schema(&state, &location).await?;
+                Some(Arc::unwrap_or_clone(schema))
+            } else {
+                None
+            };
+            let declared = |guessed| source_columns::declared_schema(name, source, guessed);
+            let schema = guessed.as_ref().map(declared).transpose()?;
+            register_table(ctx, name, url, single_file, options, schema.as_ref()).await
         }
         SourceFormat::Json => {
             let extension = suffix_for(".json");
diff --git a/src/outputs/state/inputs.rs b/src/outputs/state/inputs.rs
--- a/src/outputs/state/inputs.rs
+++ b/src/outputs/state/inputs.rs
@@ -8,6 +8,7 @@ use crate::project::dag::{reads, Model, Reads};
 use crate::project::loaded::Loaded;
 use crate::project::output_paths::model_output;
 use crate::storage::location::{below, Location};
+use crate::util::column_types::type_name;
 use crate::util::files::{record, shown_in, Snapshot};
 use crate::util::requests::in_order;
 use anyhow::{Context, Result};
@@ -83,6 +84,9 @@ struct SourceInput {
     has_header: Option<bool>,
     #[serde(default, skip_serializing_if = "Option::is_none")]
     delimiter: Option<u8>,
+    /// The declared types, by the names that `type_name` gives them.
+    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
+    columns: BTreeMap<String, String>,
     files: FilesHash,
 }
 
@@ -220,6 +224,9 @@ async fn source_input(
         sheet: file.sheet.clone(),
         has_header: (!file.has_header).then_some(false),
         delimiter: Some(file.delimiter).filter(|d| *d != b','),
+        columns: (file.columns.iter())
+            .map(|(name, data_type)| (name.clone(), type_name(data_type)))
+            .collect(),
         files: FilesHash::of(&files),
     }))
 }
@@ -320,6 +327,7 @@ pub(super) mod tests {
                     sheet: None,
                     has_header: None,
                     delimiter: None,
+                    columns: Map::new(),
                     files: FilesHash::of(&files),
                 },
             )]),
diff --git a/src/project/config/sources.rs b/src/project/config/sources.rs
--- a/src/project/config/sources.rs
+++ b/src/project/config/sources.rs
@@ -12,6 +12,7 @@ pub(super) use parse::sources;
 
 use crate::project::connector;
 use crate::storage::folder_files::subfolders_are_read;
+use datafusion::arrow::datatypes::DataType;
 use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
 use serde::{Deserialize, Serialize};
 use std::collections::BTreeMap;
@@ -86,6 +87,8 @@ pub struct FileSource {
     /// CSV and JSON only: as written in `compression`. Unset, a single file's
     /// compression is guessed from its name (`FileSource::configured`).
     pub compression: Option<Compression>,
+    /// CSV only: the types that aren't guessed, by the name of their column.
+    pub columns: BTreeMap<String, DataType>,
 }
 
 impl FileSource {
@@ -376,6 +379,7 @@ mod tests {
             sheet: None,
             delimiter: b',',
             compression,
+            columns: BTreeMap::new(),
         };
         source.reads(below)
     }
diff --git a/src/project/config/sources/file_format.rs b/src/project/config/sources/file_format.rs
--- a/src/project/config/sources/file_format.rs
+++ b/src/project/config/sources/file_format.rs
@@ -128,6 +128,7 @@ fn check_keys_apply(table: &toml::Table, format: SourceFormat, of: FileOf) -> Re
     for (key, applies, to) in [
         ("has_header", csv || excel, with_header),
         ("delimiter", csv, "csv"),
+        ("columns", csv, "csv"),
         ("sheet", excel, "excel"),
     ] {
         if table.contains_key(key) && !applies {
diff --git a/src/project/config/sources/parse.rs b/src/project/config/sources/parse.rs
--- a/src/project/config/sources/parse.rs
+++ b/src/project/config/sources/parse.rs
@@ -3,6 +3,8 @@
 use super::file_format::{FileFormat, FileOf};
 use super::{ColumnFreshness, Connector, FileSource, Freshness, Source, Sources};
 use crate::project::connector::{quoted_list, Connectors, Settings, SourceType};
+use crate::util::declared_types::{csv_column_type, declared, table_of};
+use datafusion::arrow::datatypes::DataType;
 use std::collections::BTreeMap;
 
 /// One `[sources]` entry. Errors name the source.
@@ -71,18 +73,20 @@ fn parse_file(table: &toml::Table, types: &Connectors) -> Result<FileSource, Str
         sheet,
         delimiter: file.delimiter,
         compression: file.compression,
+        columns: columns(table)?,
     })
 }
 
 /// The `path` of a file source, once the table is known to describe one.
 fn file_path(table: &toml::Table, types: &Connectors) -> Result<String, String> {
-    const KEYS: [&str; 10] = [
+    const KEYS: [&str; 11] = [
         "path",
         "freshness",
         "format",
         "has_header",
         "delimiter",
         "compression",
+        "columns",
         "sheet",
         "type",
         "connection",
@@ -91,7 +95,7 @@ fn file_path(table: &toml::Table, types: &Connectors) -> Result<String, String>
     if let Some(key) = table.keys().find(|k| !KEYS.contains(&k.as_str())) {
         return Err(format!(
             "unknown key \"{key}\"; expected path, freshness, format, compression, has_header, \
-             delimiter, sheet, type, connection or table"
+             delimiter, columns, sheet, type, connection or table"
         ));
     }
     if table.contains_key("connection") || table.contains_key("table") {
@@ -124,6 +128,17 @@ fn file_path(table: &toml::Table, types: &Connectors) -> Result<String, String>
     Ok(path)
 }
 
+fn columns(table: &toml::Table) -> Result<BTreeMap<String, DataType>, String> {
+    let Some(columns) = table.get("columns") else {
+        return Ok(BTreeMap::new());
+    };
+    let typed = |(name, text): (&String, &toml::Value)| {
+        Ok((name.clone(), declared(name, text, csv_column_type)?))
+    };
+    let columns = table_of(columns).and_then(|c| c.iter().map(typed).collect());
+    columns.map_err(|e: anyhow::Error| format!("{e:#}"))
+}
+
 fn file_freshness(table: &toml::Table) -> Result<Option<Freshness>, String> {
     match table.get("freshness") {
         None => Ok(None),
diff --git a/src/util.rs b/src/util.rs
--- a/src/util.rs
+++ b/src/util.rs
@@ -4,6 +4,7 @@
 pub(crate) mod clock;
 pub(crate) mod column_types;
 pub(crate) mod connection_text;
+pub(crate) mod declared_types;
 pub mod errors;
 pub mod expand;
 pub(crate) mod file_copy;
diff --git a/src/connectors/column_types.rs b/src/util/declared_types.rs
similarity index 83%
rename from src/connectors/column_types.rs
rename to src/util/declared_types.rs
--- a/src/connectors/column_types.rs
+++ b/src/util/declared_types.rs
@@ -1,5 +1,5 @@
-//! The types that `columns` can give the columns of a source whose rows are documents, which have
-//! no column types of their own.
+//! The types that `columns` can give the columns of a source that has none of its own: one whose
+//! rows are documents, and a CSV file.
 
 use anyhow::{anyhow, bail, Result};
 use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
@@ -9,6 +9,9 @@ use std::sync::Arc;
 const COLUMN_TYPES: &str =
     "text, bigint, double, decimal, decimal(p, s), boolean, timestamp, date, binary or text[]";
 
+/// Those that a CSV reader knows.
+const CSV_TYPES: &str = "text, bigint, double, decimal, decimal(p, s), boolean, date or timestamp";
+
 /// Digits of a `decimal` without any, which is also how a sampled decimal is read.
 const BARE_DECIMAL: (u8, i8) = (38, 20);
 
@@ -61,6 +64,18 @@ pub(crate) fn column_type(text: &str) -> Result<DataType, String> {
     })
 }
 
+/// `column_type` for a column of a CSV file.
+pub(crate) fn csv_column_type(text: &str) -> Result<DataType, String> {
+    match column_type(text) {
+        // Without a zone, as one that is guessed: a file rarely says whose time it has.
+        Ok(DataType::Timestamp(unit, _)) => Ok(DataType::Timestamp(unit, None)),
+        Ok(DataType::Binary | DataType::List(_)) | Err(_) => Err(format!(
+            "\"{text}\" is not a type of a CSV column; use {CSV_TYPES}"
+        )),
+        Ok(data_type) => Ok(data_type),
+    }
+}
+
 #[cfg(test)]
 mod tests {
     use super::*;
```

- [x] **Step 4: Run the tests to see them pass**

Run: `dev/run test --test it -- csv_columns:: source_config:: source_columns::` and `dev/run check`

Expected: all pass, and no warning from clippy.

- [x] **Step 5: Check that the tests notice mistakes**

Make each change, run `dev/run test --test it csv_columns::`, and undo it. All were tried:

| Mistake | Fails |
|---|---|
| `inputs.rs`: `.take(0)` after the `.map` of `columns` | `only_another_type_builds_the_models_again` and one more |
| `declared_types.rs`: keep the zone of a `Timestamp` | `every_type_is_read` |
| `source_columns.rs`: don't call `with_declared` in `source_files` | `files_that_only_differ_in_a_declared_column_are_read_together` and two more |
| `source_columns.rs`: `Folder::OneTable(None)` for every folder without headers | `without_a_header_the_columns_are_named_by_their_place` |
| `source_columns.rs`: no `check_declared` in `register_by_name` | `a_column_that_no_file_has_fails_with_those_there_are` |
| `source_columns.rs`: no `check_declared` in `declared_schema` | `a_column_that_no_file_has_fails_with_those_there_are` |
| `sources.rs`: `is_declared && url.is_empty()` for a single file | `a_declared_column_keeps_its_zeros_and_the_others_are_guessed` and four more |

- [x] **Step 6: Commit**

```bash
git add src tests dev docs/architecture.md
git commit -m "feat: declare the column types of a CSV source"
```

---

### Task 2: Documentation

**Files:** those of task 2 in the table above.

- [x] **Step 1: Change the pages and the changelog**

````diff
diff --git a/CHANGELOG.md b/CHANGELOG.md
--- a/CHANGELOG.md
+++ b/CHANGELOG.md
@@ -9,10 +9,10 @@ the page that describes it. The headings, in this order, are **Breaking**, **Dep
 
 ## Next
 
-No model is built again after the upgrade, except once those with a source folder that also has files that aren't read, and
-those that use the time (the third and the first entry under "Fixed"). To go back to 0.4.1, first move all models and SQL
-tests out of their subfolders and remove `tags`: 0.4.1 refuses both. It ignores `exact_decimals` without a warning, so cast
-the numbers first. The outputs can stay.
+No model is built again after the upgrade, except once those with a source folder that also has files that aren't read,
+and those that use the time (the third and the first entry under "Fixed"). To go back to 0.4.1, first move all models
+and SQL tests out of their subfolders and remove `tags` and the `columns` of CSV sources: 0.4.1 refuses all of them. It
+ignores `exact_decimals` without a warning, so cast the numbers first. The outputs can stay.
 
 ### Deprecated
 - A key or a table at the top level of `pqflow.toml` that pqflow doesn't know, such as `[test.orders]` instead of
@@ -20,6 +20,9 @@ the numbers first. The outputs can stay.
   **A later version will refuse it**: correct it, or remove it if it is yours ([Configuration](docs/configuration.md))
 
 ### Added
+- A CSV source can declare the types of its columns: `columns = { postcode = "text" }` keeps the zeros of `00123`, which was
+  always read as `123`. Columns that aren't named are guessed as before
+  ([The types of CSV columns](docs/sources.md#the-types-of-csv-columns))
 - Models and SQL tests can be in subfolders of `models/` and `data_tests/`. The folder isn't part of the name, so moving a
   file builds nothing again. The catalog has the file of each in the new `path` ([Folders](docs/models.md#folders))
 - `run` and `test` can pick a group of models: `--select tag:hourly` those with the new setting `tags`, and
diff --git a/docs/configuration.md b/docs/configuration.md
--- a/docs/configuration.md
+++ b/docs/configuration.md
@@ -71,7 +71,7 @@ model = "stg_orders"
 ```
 
 A source is a path string or a table with `path` and the optional keys `freshness`, `format`,
-`compression` (CSV and JSON), `has_header` (CSV and Excel), `delimiter` (CSV) and `sheet` (Excel);
+`compression` (CSV and JSON), `has_header` (CSV and Excel), `delimiter` and [`columns`](sources.md#the-types-of-csv-columns) (CSV) and `sheet` (Excel);
 no other key is allowed ([formats](sources.md#sources-and-formats)). A table with `type = "google_sheet"` is
 a [Google Sheet](sources.md#google-sheets) and takes only `type`, `url`, `sheet` and `freshness`; one with `type = "http_api"` is a [web API](sources.md#web-apis); one with `type =
 "postgres"`, `"mysql"`, `"sqlite"`, `"duckdb"`, `"clickhouse"`, `"mssql"`, `"oracle"`, `"flight_sql"`, `"odbc"`, `"adbc"`, `"mongodb"` or `"cassandra"` is a [database table](sources.md#databases) and takes only `type`,
diff --git a/docs/running.md b/docs/running.md
--- a/docs/running.md
+++ b/docs/running.md
@@ -57,7 +57,7 @@ skips a model (printing `- name  up to date`) when all of this still holds:
   `sort_by`, `unique_key`, `delete_when`, `delete_missing`, `keep_history` and the [Parquet write options](outputs.md#parquet-write-options).
   [`exact_decimals`](models.md#for-the-whole-project-exact_decimals) is one for all models.
   Changing `on_schema_change`, `memory_limit`, `keep_snapshots`, `cluster`, `tags` or `publish` rebuilds nothing;
-- every source has the same path in `pqflow.toml`, and [the files that it reads](sources.md#subfolders)
+- every source has the same path and [settings](sources.md#sources-and-formats) in `pqflow.toml`, and [the files that it reads](sources.md#subfolders)
   are the same, each with the same modification time and size (a remote source's objects are
   listed, and their ETags are compared too);
 - the outputs of the models it reads have the same files, modification times and sizes,
diff --git a/docs/sources.md b/docs/sources.md
--- a/docs/sources.md
+++ b/docs/sources.md
@@ -4,6 +4,7 @@ What a model can read, and where files can live.
 
 - [Which sources a command opens](#which-sources-a-command-opens)
 - [Sources and formats](#sources-and-formats)
+  - [The types of CSV columns](#the-types-of-csv-columns)
   - [Files whose columns differ](#files-whose-columns-differ)
   - [Excel workbooks](#excel-workbooks)
   - [Databases](#databases)
@@ -52,12 +53,38 @@ events = { path = "data/events.dat", format = "csv", delimiter = ";", has_header
 
 CSV takes two options: `has_header` (default `true`) and `delimiter` (default `,`, one ASCII
 character). `has_header` also applies to Excel; setting either on any other source fails when the
-project loads. Column names and types are inferred from the data.
+project loads. Column names and types are inferred from the data, unless a CSV source
+[declares them](#the-types-of-csv-columns).
 
 The columns of a JSON source are in the order of their names, as are the fields of a nested object:
 `{"zebra": 1, "apple": 2}` has the columns `apple`, `zebra`. A column that the first row lacks comes
 after those of the rows before it.
 
+### The types of CSV columns
+The type of a CSV column is guessed from the first 1,000 rows of its file. That goes wrong without an error for a postcode:
+`00123` looks like a number and is read as `123`, and no SQL brings the zeros back. A column with an `N/A` after row 1,000 fails
+the model. So declare the types that matter:
+
+```toml
+[sources]
+tills = { path = "data/tills.csv", columns = { postcode = "text", quantity = "text" } }
+```
+
+The other columns are guessed as before. In a folder, a declared column has its type in every file, and is `NULL` where a file
+lacks it. Write each name as in the header; with `has_header = false` the names are `column_1`, `column_2` and so on. A column
+that no file has fails the model.
+
+| Type | Reads |
+|---|---|
+| `text` | every value as it is written. An empty one is `NULL` |
+| `bigint`, `double`, `boolean` | whole numbers; numbers; `true` and `false` |
+| `decimal(p, s)`, or `decimal` for `decimal(38, 20)` | numbers. **More than `s` decimals are rounded**: `1.999` in a `decimal(10, 2)` is 2.00 |
+| `date` | `2026-01-31`. A time after it is dropped |
+| `timestamp` | `2026-01-31T10:00:00` or `2026-01-31 10:00:00`, without a time zone. One with an offset, such as `+02:00`, is converted to UTC |
+
+A value that doesn't fit its type fails the model. To keep the good rows, declare `text` and convert it in the model:
+`TRY_CAST(quantity AS BIGINT)` is `NULL` for `N/A`.
+
 ### Subfolders
 A source that is a folder reads the files of its subfolders too, at any depth, in every format:
 
@@ -83,7 +110,8 @@ The files of one source folder may add, drop, reorder and widen columns, in ever
   `DECIMAL` that holds both exactly.
 - **A column with no values** in a CSV or JSON file takes the other files' type.
 - **Any other type difference fails**, for example text in one file and a number in another. The
-  error names the source, the column, and a file (as a full path or URL) for each type.
+  error names the source, the column, and a file (as a full path or URL) for each type. For a CSV source,
+  [declare the column](#the-types-of-csv-columns) as `text`.
 
 A CSV header that repeats a column name fails, naming the file, and a zero-byte file is ignored.
 CSV with `has_header = false` is **positional**: files must have the same number of columns, and
@@ -103,7 +131,7 @@ sources work the same way. Freshness, `pqflow catalog` (which shows each source'
 watch mode and the output guard treat every format like Parquet. **What a source doesn't read counts for nothing**:
 a `.DS_Store`, a `notes.txt`, a `_SUCCESS` marker or a [subfolder that is left out](#subfolders) makes it no fresher and
 builds no model again. Changing a source's `format`,
-`has_header`, `delimiter` or `sheet` rebuilds the models that read it. Outputs are always Parquet.
+`has_header`, `delimiter`, `sheet` or the types in `columns` rebuilds the models that read it. Outputs are always Parquet.
 
 **Web sources.** A source can be one file at an `https://` address, in any format:
 
diff --git a/docs/troubleshooting.md b/docs/troubleshooting.md
--- a/docs/troubleshooting.md
+++ b/docs/troubleshooting.md
@@ -58,9 +58,16 @@ one file.
 **`source 'x' column 'c' is Int64 in <folder>/a.csv but Utf8 in <folder>/b.csv`.** Files in one
 source folder give a column types that can't be combined
 ([files whose columns differ](sources.md#files-whose-columns-differ)). Fix the value that made the second
-file's column text, or cast the column where that file is made. A repeated CSV header name, or a
+file's column text, or, for CSV, [declare the column](sources.md#the-types-of-csv-columns) as `text`. A repeated CSV header name, or a
 `has_header = false` file with a different column count, also fails naming the file.
 
+**`Error while parsing value 'N/A' as type 'Int64' for column 1 at line 1201`.** A value of a CSV file doesn't fit the type of
+its column, which is guessed from the first 1,000 rows if you don't declare it. Columns count from 0. Declare the column as `text`
+and use `TRY_CAST` in the model ([the types of CSV columns](sources.md#the-types-of-csv-columns)).
+
+**`source 'x' has no column 'c' to give a type to; its columns are ...`.** `columns` names a column that no file has. Write it as
+the header does, with its capital letters.
+
 **A CSV source's columns are `column_1`, `column_2`.** The first line was read as data. Either
 the file has no header line (set `has_header = false` to say so), or the header is missing.
 
````

- [x] **Step 2: Check everything the change can affect**

Run: `dev/run changed`

Expected: all pass. Task 1 changes `src/util.rs`, so `dev/affected.map` asks for every suite. It also prints that `dev/affected.map` goes with `docs/development.md`; the pull request says `Docs: not needed, because only a path in the map changed`.

- [x] **Step 3: Commit**

```bash
git add docs CHANGELOG.md
git commit -m "docs: say how to declare the types of CSV columns"
```

The pull request says `Closes #326`.

## After the merge

pqflow-testbed: A07 and A08 can become `native` once `pqflow-version` pins an image of `main` with this. That is work of its own, together with A20, A22, E16 and D09.
