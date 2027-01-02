# Sources and storage

What a model can read, and where files can live.

- [Which sources a command opens](#which-sources-a-command-opens)
- [Sources and formats](#sources-and-formats)
  - [The types of CSV columns](#the-types-of-csv-columns)
  - [Lines that are no rows](#lines-that-are-no-rows)
  - [Fixed columns](#fixed-columns)
  - [XML](#xml)
  - [The types of JSON columns](#the-types-of-json-columns)
  - [Files that aren't UTF-8](#files-that-arent-utf-8)
  - [Subfolders](#subfolders)
  - [Files with other names](#files-with-other-names)
  - [Delta and Iceberg tables](#delta-and-iceberg-tables)
  - [The file of each row](#the-file-of-each-row)
  - [Files whose columns differ](#files-whose-columns-differ)
  - [Excel workbooks](#excel-workbooks)
  - [Databases](#databases)
  - [Compressed CSV and JSON](#compressed-csv-and-json)
- [Google Sheets](#google-sheets)
- [Web APIs](#web-apis)
  - [Logging in with OAuth](#logging-in-with-oauth)
  - [Only the new rows of a web API](#only-the-new-rows-of-a-web-api)
  - [A request for each row of another source](#a-request-for-each-row-of-another-source)
  - [Known services](#known-services)
- [Object storage](#object-storage)

## Which sources a command opens
A command opens only the sources it reads, so one that is missing or unreachable stops only the
commands that need it. A model that has been built is read from its output, so reading it opens
no source; a view opens the sources behind it. `query`, `metric` and `test` read only the outputs
they need in the same way.

| Command | Opens the sources read by |
|---------|---------------------------|
| `run` | the selected models that aren't [up to date](running.md#skipping-up-to-date-models), and the selected views |
| `run --test` | the same, then each of their tests when it runs, and the [tests of the sources](testing.md#test-the-sources-first) that the selected models read |
| `run --dry-run` | nothing: it goes by the run state and the files |
| `diff`, `inspect`, `compact`, `rollback`, `rename`, `clean` | nothing: they work on outputs |
| `query`, `metric` | the SQL, or the metric's table |
| `test` | the column checks (`relationships` targets too), then the tests written in SQL; each source once |
| `test --select` | the same, for the tests of the selected models |
| `test --unit` | nothing: the `given` rows replace them |
| `compile` | every model |
| `catalog` | it describes every source; one it can't open gets a `reason` instead of columns |

`query "SHOW TABLES"` lists the sources and the built models, so it opens all of them but the
Google Sheets and web APIs. A [`freshness`](testing.md#data-tests) check looks at the files of its source without
opening it, but opens a source [with a `type`](testing.md#freshness-of-databases-web-apis-and-sheets).
[`run --sample`](running.md#try-a-project-with-a-few-days-of-data) reads only the last days of every source.

## Sources and formats
A source can be Parquet, CSV, JSON (one object per line, or one array of objects), Arrow (the IPC file format), an
[Excel workbook](#excel-workbooks), [XML](#xml) or a text with [fixed columns](#fixed-columns). When
`format` is absent it comes from the last part of the path, ignoring case and a trailing `/`:
`.csv` is CSV; `.json`, `.ndjson` and `.jsonl` are JSON; `.arrow` and `.ipc` are Arrow;
`.xlsx`, `.xls`, `.xlsb` and `.ods` are Excel; `.xml` is XML;
anything else, including no extension, is Parquet. An explicit `format` always wins:

```toml
[sources]
orders = "data/orders.csv"
events = { path = "data/events.dat", format = "csv", delimiter = ";", has_header = false }
```

CSV takes two options: `has_header` (default `true`) and `delimiter` (default `,`, one ASCII
character). `has_header` also applies to Excel; setting either on any other source fails when the
project loads. Column names and types are inferred from the data, unless a
[CSV](#the-types-of-csv-columns) or [JSON](#the-types-of-json-columns) source declares them.

A JSON file that starts with `[` is read as one array of objects, over as many lines as it likes. It fails if the array has no
end or if anything comes after it, such as the array of the next export. The files of a folder must all be arrays or all have
a line for each object.

The columns of a JSON source are in the order of their names, as are the fields of a nested object:
`{"zebra": 1, "apple": 2}` has the columns `apple`, `zebra`. A column that the first row lacks comes
after those of the rows before it.

The columns and their types come from **all rows** of a JSON file, so a field that only the last row has is a column, and one
decimal makes a column of whole numbers `DOUBLE`. For this pqflow reads the file once more, whenever a command opens the source.

### The types of CSV columns
The type of a CSV column is guessed from the first 1,000 rows of its file. That goes wrong without an error for a postcode:
`00123` looks like a number and is read as `123`, and no SQL brings the zeros back. A column with an `N/A` after row 1,000 fails
the model. So declare the types that matter:

```toml
[sources]
tills = { path = "data/tills.csv", columns = { postcode = "text", quantity = "text" } }
```

The other columns are guessed as before. In a folder, a declared column has its type in every file, and is `NULL` where a file
lacks it. Write each name as in the header; with `has_header = false` the names are `column_1`, `column_2` and so on. A column
that no file has fails the model.

| Type | Reads |
|---|---|
| `text` | every value as it is written. An empty one is `NULL` |
| `bigint`, `double`, `boolean` | whole numbers; numbers; `true` and `false` |
| `decimal(p, s)`, or `decimal` for `decimal(38, 20)` | numbers. **More than `s` decimals are rounded**: `1.999` in a `decimal(10, 2)` is 2.00 |
| `date` | `2026-01-31`. A time after it is dropped |
| `timestamp` | `2026-01-31T10:00:00` or `2026-01-31 10:00:00`, without a time zone. One with an offset, such as `+02:00`, is converted to UTC |

A value that doesn't fit its type fails the model. To keep the good rows, declare `text` and convert it in the model:
`TRY_CAST(quantity AS BIGINT)` is `NULL` for `N/A`.

#### Dates and numbers written in another way
Where a date isn't `2026-12-31` or a number isn't `1234.56`, a column has a `format` beside its type:

```toml
[sources.tills]
path = "data/tills.csv"
delimiter = ";"

[sources.tills.columns]
day = { type = "date", format = "%d.%m.%Y" }
amount = { type = "decimal(10, 2)", format = "1.234,56" }
```

| Column | `format` |
|---|---|
| `date`, `timestamp` | the signs of `strftime`: `%d.%m.%Y` reads `31.12.2026`, `%y` a year of two digits, and `%d.%m.%Y %H:%M` a time too |
| `bigint`, `double`, `decimal` | how 1234.56 is written: `"1.234,56"`, `"1 234,56"`, `"1,234.56"`, or `"1234,56"` without a sign for the thousands. That sign may be missing in a value |

**A value that is written in another way fails the model**: `12.50` is an error with `"1.234,56"`, and not 1250. To keep the good
rows, declare the column as `text` and convert it in the model. An empty value is `NULL`.

It works for CSV, [fixed columns](#fixed-columns) and JSON, where the value has to be a text. A cluster doesn't read such a source.

### Lines that are no rows
The files of tills, banks and older programs often have lines around the table:

```
Till 3, exported 2026-12-29
id,amount,note
1,2.50,cash
2,4.00
Total,6.50
```

```toml
[sources]
tills = { path = "data/tills.csv", skip_lines = 1, leave_out_lines = "^Total", uneven_lines = true }
```

| Key | What it does |
|---|---|
| `skip_lines` | leaves out as many lines at the start of each file. The next one is the header, or the first row with `has_header = false` |
| `leave_out_lines` | leaves out each line in which this regular expression finds something, also before the header. `^` is the start of a line |
| `uneven_lines` | `true`: a line may have fewer values than the header, and the rest is `NULL`. Empty values after the last column are dropped. A line with more values than that still fails, and the error names it |

A value in quotes that goes over several lines is part of one line. Empty lines never count as rows, but `skip_lines` counts
them. The files are read in memory as those with an [`encoding`](#files-that-arent-utf-8) are, with the same limit of 500 MB for
a source, and a cluster doesn't read them.

### Fixed columns
In some files a column is always at the same place of a line, with spaces or zeros to fill it up. The format is `fixed`, and each
column says where it starts and how wide it is, in characters. The first one of a line is 1:

```
H20261229
D0001ACME      0000012345
D0002GLOBEX    0000067890
T0002
```

```toml
[sources.freight]
path = "data/freight.txt"
format = "fixed"
leave_out_lines = "^[HT]"

[sources.freight.columns]
carrier = { start = 6, width = 10 }
cents = { start = 16, width = 10, type = "bigint" }
```

- A column is `text` unless it has a [`type`](#the-types-of-csv-columns), to which a [`format`](#dates-and-numbers-written-in-another-way) can be added. Nothing is guessed, so `00123` keeps its zeros.
- Spaces around a value are left out, and a value of only spaces is `NULL`, as is one after the end of its line.
- What no column covers is not read.
- **Several kinds of lines** in a file, such as the head and the lines of a bill, are a source each: the same `path`, with other
  columns and another `leave_out_lines`.
- From a folder it reads the files that end in `.txt`, or [those that `files` names](#files-with-other-names).
- `skip_lines`, `encoding` and `compression` work as for CSV, and so does the limit of 500 MB.

### XML
An XML file has elements in elements, and a table has rows. `rows` says which elements are the rows, as the path from the root of
the file, and each column says where its value is, seen `from` the row:

```xml
<Bill number="B-7">
  <Shipment tracking="1Z9">
    <Charge kind="base">12.50</Charge>
    <Charge kind="fuel">1.20</Charge>
    <Address><City>Bonn</City></Address>
  </Shipment>
</Bill>
```

```toml
[sources.charges]
path = "data/bills"     # a folder, or one file
format = "xml"
rows = "/Bill/Shipment/Charge"

[sources.charges.columns]
kind = "text"
amount = { type = "decimal(10, 2)", from = "." }
tracking = { from = "../@tracking" }
city = { from = "../Address/City" }
bill = { from = "../../@number" }
```

| kind | amount | tracking | city | bill |
|---|---|---|---|---|
| base | 12.50 | 1Z9 | Bonn | B-7 |
| fuel | 1.20 | 1Z9 | Bonn | B-7 |

| `from` | The value |
|---|---|
| not set | the attribute of the row with the name of the column, or else the element in the row with that name |
| `"Address/City"` | the text of an element in the row |
| `"@kind"`, `"Price/@currency"` | an attribute |
| `"."` | the text of the row itself |
| `"../…"` | the same, from the element around the row. `../../` is one further up |

- **All columns are declared.** One without a [`type`](#the-types-of-csv-columns) is `text`, and a [`format`](#dates-and-numbers-written-in-another-way) can be added.
- **What isn't there is `NULL`**, as is an empty text. So a mistake in a name is a column of `NULL`: add a
  [`not_null` check](testing.md#data-tests) to a column that always has a value.
- **A value that is there several times is an error**, as a row has only one. Make a second source, whose `rows` are those elements.
- Prefixes of names don't count: `cbc:ID` is `ID`, in the file and in the settings. Capital letters do.
- A file with another root element is an error. One without rows is fine.
- The [encoding](#files-that-arent-utf-8) is the one that the file names, unless `encoding` is set. Only the entities of XML itself are read (`&amp;`, `&#252;`),
  and none that a file defines.
- The files are read in memory, with a limit of 500 MB for a source, and it takes several times the size of a file to read it. A cluster doesn't read them, and pqflow can't write XML.

### The types of JSON columns
A number with a point in a JSON file is a `DOUBLE`, so **amounts are `DOUBLE` unless you declare them**, and their sum can be a cent
off. A whole number of more than 64 bits, such as `12345678901234567891`, makes its column `DOUBLE` too, which keeps only 15 to 17
digits. The run warns of those. A declared type is read from the digits in the file, and not through a `DOUBLE`:

```toml
[sources]
payouts = { path = "data/payouts", format = "json", columns = { id = "decimal(38, 0)", amount = "decimal(10, 2)" } }
```

The types are [those of CSV](#the-types-of-csv-columns), and so are the rules for folders and for a column that no file has. What
differs:

- A number may be in quotes: `"4.50"` is read like `4.50`.
- `text` reads only values in quotes, and `date` and `timestamp` only text. For seconds since 1970, declare `bigint` and use
  `to_timestamp_seconds(at)` in the model.
- A type that would change a value fails the model, such as `bigint` for `1.5`. `2.0` is fine.
- Only whole columns can be declared, not a field inside an object.

### Files that aren't UTF-8
CSV and JSON files have to be UTF-8, or the model fails with `invalid utf-8` or `non UTF-8 data`. Tills, older databases and
Windows programs often write something else. Say so with `encoding`:

```toml
[sources]
tills = { path = "data/tills", format = "csv", encoding = "latin-1" }
```

| Encoding | Reads |
|---|---|
| `utf-8` | the default |
| `latin-1`, `windows-1252` | western European text in one byte per letter. Both are Windows-1252, which has a `€` and curly quotes where Latin-1 has nothing |
| `utf-16` | what Windows and Excel call "Unicode". The order of the bytes is taken from the mark at the start of the file, else it is little-endian |

Every file can be read as `latin-1`, so a wrong one gives wrong letters (`MÃ¼ller`) and no error. The files are decoded in memory
when a command opens the source, so all the text of a source may have 500 MB at most, and a cluster doesn't read it.

A byte order mark at the start of a UTF-8 file, which Windows programs write, needs no setting. The limit of 500 MB
counts for JSON with such a mark too, and a cluster can't read it: save large files without it.

### Subfolders
A source that is a folder reads the files of its subfolders too, at any depth, in every format:

| In the folder of the source | |
|---|---|
| `monday.csv`, `_monday.csv` | read |
| `hamburg/monday.csv`, `hamburg/2026/monday.csv` | read |
| `day=2026-07-01/a.csv` | read. The name of the folder gives no column |
| `.ipynb_checkpoints/monday.csv`, `_old/monday.csv` | left out, with everything below |

A subfolder whose name starts with `.` or `_` is left out, unless it has a `=` in its name. Other tools keep there what
isn't data, such as `_temporary`. In object storage, each subfolder with files costs one more request
to list it.

### Files with other names
From a folder, a source reads the files that end in the extension of its format, such as `.csv`. If they are called something
else, or only some of them are for this source, say which with `files`:

```toml
[sources]
bills = { path = "data/incoming", format = "csv", files = "bill-*.txt" }
```

`*` is any text, and `?` one character. Capital and small letters differ. The pattern is for the name of the file, in every
[subfolder](#subfolders) that is read. One with a `/` is for the path from the source's folder down, and its `*` stays in one
folder: `*/sales.txt` finds `berlin/sales.txt`.

How the files are compressed still comes [from their names](#compressed-csv-and-json). In object storage, a run asks for each file
by itself, which costs a request for each.

### Delta and Iceberg tables
pqflow doesn't read Delta or Iceberg tables. **A source folder that is one, or has one in a subfolder, is refused** when the source
would read its files. Such a table changes and deletes rows by writing new files, and keeps the old ones for a while. Read as a
folder, it would have both, and your numbers would be too high. pqflow knows a Delta table by its folder `_delta_log`, and an
Iceberg table by a `*.metadata.json` in its folder `metadata`.

Export the table to a folder of its own, with the program that writes it, and read that folder. Reading Iceberg is
[planned](https://github.com/nandanthakur/pqflow/issues/243).

If rows were only ever added to the table, and its files never rewritten (Delta's `OPTIMIZE` does that), each file counts. Then read them all with `all_files`:

```toml
[sources]
events = { path = "data/events", all_files = true }
```

A source that names a folder inside the table, such as the `data` of an Iceberg table, isn't recognised, as its log is elsewhere.

### The file of each row
Sometimes only the name of a file says what is in it, such as the shop or the day. `file_name` adds a last column of that name,
in every format:

```toml
[sources]
tills = { path = "data/tills", format = "csv", file_name = "file" }
```

```sql
SELECT replace(file, '.csv', '') AS shop, amount FROM tills
```

Each row has the path of its file from the source's folder down: `berlin.csv`, or `hamburg/2026/monday.csv` in a subfolder. For
a source that is one file it is the file's name. A file that already has a column of that name fails the model. Another
`file_name`, or a file that gets another name, rebuilds the models that read the source.

**A filter on the name saves reading the other files.** pqflow opens only the files whose name can match, also when the filter is on
something calculated from the name alone. In remote storage the others aren't downloaded. So a model can read
[only the new files](models.md#only-the-new-files-of-a-folder) of a folder, or those of the last days.

- The folder is still listed, and new files are read once [to find their columns](#files-whose-columns-differ).
- A filter that needs another column too, such as `file = 'a.csv' OR id = 1`, reads every file.
- Excel and XML files and those with an `encoding` are all read before the filter.
- If the filter fails for a name, such as a cast to a date for `notes/a.csv`, the model fails: use `TRY_CAST` there.

### Files whose columns differ
The files of one source folder may add, drop, reorder and widen columns, in every format:

- **Columns are matched by name.** The source has every column of every file: the first file's
  columns, then each new one as it first appears. Files are taken in path order, whatever order
  the file system lists them in. A file that lacks a column reads `NULL` there.
- **Whole numbers widen.** Two integer types become the narrowest integer that holds both, an
  integer and a floating-point number become `DOUBLE`, and an integer and a `DECIMAL` become a
  `DECIMAL` that holds both exactly.
- **A column with no values** in a CSV or JSON file takes the other files' type.
- **Any other type difference fails**, for example text in one file and a number in another. The
  error names the source, the column, and a file (as a full path or URL) for each type. For a CSV source,
  [declare the column](#the-types-of-csv-columns) as `text`. In a JSON source, `1.5` in one file and `"1.5"` in another are
  read together when the column is [declared as a number](#the-types-of-json-columns).

A CSV header that repeats a column name fails, naming the file, and a zero-byte file is ignored.
CSV with `has_header = false` is **positional**: files must have the same number of columns, and
one with a different count fails, naming it.

CSV and Arrow folders whose files differ are read file by file, without projection or filter
pushdown; Parquet and JSON keep theirs. The types of a CSV file come from its first 1,000 rows, those of a JSON file from all.

**The columns of remote files are remembered.** To find them, pqflow downloads each file of a CSV, JSON or Arrow folder in
S3, Google Cloud or Azure once. A run keeps what it found in `<output_dir>/.columns/`, a small file for each folder, so
the next one downloads only files that are new or changed, and none when nothing is new. A model that is built still
reads all the rows it needs, which a [filter on the file's name](#the-file-of-each-row) can limit. You can delete `.columns` at any time: the next run finds the columns again. When it can't be
written, the run warns and goes on. Not remembered
are those of a single file, of files with an `encoding`, of CSV without a header, and of Excel; of Parquet only the ends of
the files are read.

A project with an Arrow source on `az://` doesn't split large files between threads, in any
format: Azure refuses the request that reading part of an Arrow file needs. The same goes for one with JSON arrays of 10 MB or more
in a source. Separate files are still read in parallel.

A directory source reads only the files that end in the format's extension: `.parquet`,
`.csv`, `.json` or `.arrow` (any of the four for Excel), or [those that `files` names](#files-with-other-names). A single file is read whatever it is called. Local and remote
sources work the same way. Freshness, `pqflow catalog` (which shows each source's `format`),
watch mode and the output guard treat every format like Parquet. **What a source doesn't read counts for nothing**:
a `.DS_Store`, a `notes.txt`, a `_SUCCESS` marker or a [subfolder that is left out](#subfolders) makes it no fresher and
builds no model again. Changing a source's `format`,
`has_header`, `delimiter`, `sheet`, `file_name`, `encoding`, `columns` or the settings for its lines rebuilds the models that read it. Outputs are always Parquet.

**Web sources.** A source can be one file at an `https://` address, in any format:

```toml
[sources]
orders = "https://data.example.com/exports/orders.parquet"
rates = { path = "https://data.example.com/rates", format = "csv", freshness = "24h" }
```

Each web source is **one file**: no folders, no query string or fragment, and no user name or
password in the URL (all refused when the project loads, naming the source; a URL with
credentials is never printed). `http://` is accepted only for `localhost` and `127.0.0.1`.
Web sources are read-only (`output_dir` can't be a web address), and pqflow sends no
credentials or headers. The server must answer `HEAD` and ranged `GET` requests (`Range`
with a `206` response). A model that reads a web source is **never skipped**, because there
is no listing to compare. `freshness` uses the server's `Last-Modified` header; a server
that sends none fails the check with `server gave no date`. `pqflow test --unit` never
contacts a web source: its column types come from the TOML values, as for a source with no
files. `pqflow catalog` and `pqflow query` read it over the network.

### Excel workbooks
A source can be one sheet of an Excel (`.xlsx`, `.xls`, `.xlsb`) or OpenDocument (`.ods`)
workbook, local, in object storage or at an `https://` address:

```toml
[sources]
budget = { path = "data/budget.xlsx", sheet = "2026" }
targets = { path = "data/targets", format = "excel", sheet = "Plan" }  # a folder
```

- `sheet` defaults to the first sheet; an unknown one fails and lists the sheets there are.
- **The header** is the first row with a value, wherever it is on the sheet. Names are kept as
  written (quote `"Unit Price"` in SQL). A repeated name, or values under an empty header cell,
  fail. With `has_header = false` the columns are `column_1`, `column_2` and so on. Rows without
  any value are skipped.
- **Types come from the cells:** only whole numbers are `BIGINT`, whole and decimal numbers
  `DOUBLE`, `TRUE` / `FALSE` `BOOLEAN`, days `DATE`, and days with a time `TIMESTAMP` in
  milliseconds. Any other mix is text, as are a time without a day (`08:30:00`), a duration and a
  column without values. An empty cell is `NULL`.
- A formula gives the value the workbook was saved with. An error such as `#REF!` anywhere on the
  sheet fails, naming the sheet and cell.
- **A folder** reads that sheet from every workbook in it and
  [matches columns by name](#files-whose-columns-differ).
- A workbook is loaded into memory whole each time a command reads the source, so this suits files
  up to about 100 MB. One over 500 MB is refused: export the sheet as CSV.

### Databases
A source can be one table or view of a database:

```toml
[sources]
orders = { type = "postgres", connection = "${ORDERS_DB_URL}", table = "public.orders" }
stock = { type = "mysql", connection = "${STOCK_DB_URL}", table = "stock" }
stores = { type = "sqlite", connection = "data/stores.db", table = "stores" }
events = { type = "duckdb", connection = "data/events.duckdb", table = "main.events" }
clicks = { type = "clickhouse", connection = "${CLICKHOUSE_URL}", table = "analytics.clicks" }
sales = { type = "mssql", connection = "${SALES_DB_URL}", table = "dbo.sales" }
accounts = { type = "oracle", connection = "${ORACLE_URL}", table = "finance.accounts" }
trips = { type = "flight_sql", connection = "${FLIGHT_SQL_URL}", table = "public.trips" }
ledger = { type = "odbc", connection = "${LEDGER_ODBC}", table = "finance.ledger" }
leads = { type = "adbc", driver = "snowflake", connection = "${SNOWFLAKE_URI}", table = "sales.leads" }
carts = { type = "mongodb", connection = "${MONGODB_URL}", table = "carts" }
events = { type = "cassandra", connection = "${CASSANDRA_URL}", table = "shop.events" }
```

With several tables of one database, or several databases of one type, give each database a name in
[`[connections]`](configuration.md#connections):

```toml
[connections]
shop = { type = "postgres", connection = "${SHOP_DB_URL}" }
billing = { type = "postgres", connection = "${BILLING_DB_URL}" }

[sources]
shop_orders = { connection = "shop", table = "public.orders" }
shop_customers = { connection = "shop", table = "public.customers" }
billing_orders = { connection = "billing", table = "public.orders" }
```

| `type` | Reads | In the release image |
|---|---|---|
| [`postgres`](#postgres-and-mysql) | a server | yes |
| [`mysql`](#postgres-and-mysql) | a server | yes |
| [`sqlite`](#sqlite) | a local file | yes |
| [`duckdb`](#duckdb) | a local file | no |
| [`clickhouse`](#clickhouse) | a server | yes |
| [`mssql`](#sql-server) | SQL Server or Azure SQL | yes |
| [`oracle`](#oracle) | Oracle Database, with Oracle's client installed | no |
| [`flight_sql`](#flight-sql) | any server that speaks Arrow Flight SQL | no |
| [`odbc`](#odbc) | anything with an ODBC driver | no |
| [`adbc`](#adbc) | anything with an ADBC driver: Snowflake, BigQuery, Redshift, Databricks and more | no |
| [`mongodb`](#mongodb) | a collection or view of a MongoDB server | yes |
| [`cassandra`](#cassandra) | a table of Cassandra or ScyllaDB | no |

Each type is a Cargo feature of the same name, off by default:
`cargo build --features postgres,mysql`. Without it, `run`, `query`, `compile` and `metric`
fail on a project with such a source, naming the source and the feature; `dag`, `test --unit`
with `given` rows and `catalog` still work.

What they all share:

- **pqflow only reads.** It never writes to, creates or alters anything in a source database.
- `table` is a name made of letters, digits and `_`, optionally `schema.table`. For anything
  else, or to pick columns or rows, read a view. Only a MongoDB collection may have any name. `type` can't be combined with `path`, `format`,
  `compression`, `has_header` or `delimiter`. [`freshness`](testing.md#freshness-of-databases-web-apis-and-sheets) names a column.
- A database has no modification time, so a model that reads one, directly or through a view, is
  rebuilt on every `run` and never skipped. `--watch` doesn't watch it.
- A command connects only to the database sources
  [it reads](#which-sources-a-command-opens). Two sources of one database are read separately,
  not in one transaction.
- When the server hangs up while a model reads its rows, `run` builds the model again: up to three more times, after 1, 4
  and 10 seconds. Nothing is written twice, and the previous output stays until a build succeeds. This holds for
  Postgres, MySQL, ClickHouse, SQL Server, Oracle and MongoDB. A server that can't be reached when the command starts, a
  query it refuses and a value it can't read fail at once, and so does a lost connection in `query`, `test` and publishing.
- **How long pqflow waits.** Postgres, MySQL, ClickHouse, SQL Server and Oracle have 30 seconds to take the connection and
  name the table's columns. After that the command fails with `timed out`, as it does when it connects to publish. Rows have no
  limit, because a query may work for long before its first one. `timeout` sets another limit, and then it holds for rows too:

  ```toml
  [connections]
  shop = { type = "postgres", connection = "${SHOP_DB_URL}", timeout = "5m" }
  ```

  It is a whole number of seconds, minutes or hours, such as `"10s"`, `"5m"` or `"1h"`, and at most 24 hours. It counts the time
  until the first rows, and then each time until the next ones, and not the whole query: set it higher than your slowest query
  needs for its first row. A model whose rows stop coming is built again, as when the server hangs up. Writing to a published
  table has no limit. It can also stand next to `type` and `connection` in a source
  or `publish`. The other types don't take it.
- The connection never appears in output, errors, plans, the catalog or the state file. The
  catalog shows the `type` and `table`.

#### Postgres and MySQL
`connection` is `postgres://user:password@host:5432/database` or
`mysql://user:password@host:3306/database`; the port is optional. Keep it in an environment
variable: a password written in `pqflow.toml` gives a warning. Percent-encode special characters
in the user and password (`@` is `%40`, `/` is `%2F`, `%` is `%25`). Use a login that may only
`SELECT`.

**TLS is on, and the server's certificate is checked**, unless the URL says otherwise with
`?sslmode=`:

| | Postgres | MySQL |
|---|---|---|
| check the certificate and host name (default) | `verify-full` | `required` |
| check the certificate only | `verify-ca` | |
| encrypt without checking | `require` | `preferred` |
| encrypt if the server can | `prefer` | |
| no TLS | `disable` | `disabled` |

For a private certificate authority add `&sslrootcert=/path/to/ca.pem`.

- `table` without a schema is in `public` for Postgres and in the URL's database for MySQL.
  Postgres names are matched exactly, so `Orders` is not `orders`.
- **Types.** Whole numbers, floats, booleans, dates, binary and `numeric(p, s)` / `decimal(p, s)`
  keep their type. Timestamps have microseconds; a Postgres `timestamptz` and a MySQL `timestamp`
  are read in UTC. A Postgres `numeric` without a precision is `DECIMAL(38, 20)`: more decimals
  are rounded, and a value with more than 18 digits before the point fails. MySQL's `boolean` is a
  `tinyint`, so it is read as 0 and 1. Everything else (`uuid`, `json`, enums, arrays, `time`,
  `interval`) is read as the text the database prints. A MySQL `geometry` column fails the source,
  naming the column.
- A Postgres `infinity` date or a `NaN` numeric fails the model. MySQL's zero date is NULL.
- **Filters.** Only the columns a model uses are selected. Comparisons, `BETWEEN` and `IN` between
  a column and a constant run in the database for whole numbers, dates, booleans and timestamps
  without a time zone, and `=` and `IN` for text. DataFusion checks every row again, so a
  case-insensitive MySQL collation doesn't change a result. Other filters run in pqflow, which
  then reads the whole table; a view in the database avoids that. So does a filter that would make
  the query longer than 250,000 bytes: an `IN` list has room for about 30,000 whole numbers.
- **Joins to a small table.** A table joined to a small one is read after it, and only the rows
  that can match are asked for: those with one of its keys when it has up to 1,000 rows, else those
  between its smallest and its largest key. So 5,000 keys close together save a lot, and 5,000
  spread over the whole table save nothing. A join on several columns sends a range for each. An
  index on the key helps most in MySQL. Keys are sent for the types a filter runs in the database
  for (text only as a list), when both keys have the same type or are whole numbers. A join that
  keeps every row of the large table reads it all, and so does a subquery with a `LIMIT`. pqflow
  finds the small side itself when that is a file or a model under 4 MB; put any other first
  (`FROM small JOIN large`), such as a second database table. `run --analyze` shows the keys that
  were sent and the rows that were read.

#### SQLite
- `connection` is a local path (`${NAME}` and `${NAME:-default}` expand; a relative path is
  relative to the project; a URL is an error).
- The file is only read: it must exist (pqflow never creates it), and pqflow doesn't switch it to
  WAL mode. A database that is already in WAL mode may still get `-wal` and `-shm` files while read.
- Types come from the declared column types (SQLite's affinity rules), not from the data: a
  type containing `INT` is `Int64`; `CHAR`, `CLOB` or `TEXT` is text; `BLOB` is binary; `REAL`,
  `FLOA` or `DOUB` is `Float64`; `DATE` or `TIME` is text; `BOOL` is `Int64`; anything else
  (`DECIMAL`, `NUMERIC`) is `Float64`. Cast in the model to get other types
  (`CAST(amount AS DECIMAL(10, 2))`, `CAST(placed AS TIMESTAMP)`). A column with no declared
  type fails the run, naming the source and the column. An empty table works, and a NULL in the
  first row is read as NULL. A value that doesn't fit its declared type (text in an `INTEGER`
  column) fails the model and keeps its previous output; so does a `DATE` or `TIMESTAMP` column
  that holds integers (Unix times), with a message like `Invalid column type Integer at index: 1,
  name: placed`. Errors found while reading rows come from the SQLite library, so they name the
  column and the model but not the source.
- Filters run in pqflow, not in SQLite: only the columns a model uses are selected, and every
  `WHERE` is evaluated by DataFusion, because SQLite's casts, date handling and case-insensitive
  `LIKE` would return other rows. A filter therefore reads the whole table.
- A SQLite file inside `output_dir`, or inside a model's output, fails the run before anything is written.
- **Only read files from people you trust.** pqflow is built with SQLite 3.50, and in versions before
  3.54 a crafted database file with its `-wal` file can make a query return leftover memory of the
  process ([RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459)). The library
  pqflow reads SQLite with doesn't take a newer one yet.

#### DuckDB
- `connection` is a local path, as for SQLite; a URL is an error. The file must exist, and one
  inside `output_dir` or a model's output fails the run before anything is written.
- The file is opened read-only and stays as it is. DuckDB doesn't let pqflow open a file that
  another process has open for writing: the run fails and says so. Several readers at once are fine.
- `table` without a schema is in `main`. As in DuckDB, names match whatever their case.
- **Types.** Whole numbers, floats, booleans, text, binary, `DECIMAL(p, s)`, dates and
  timestamps keep their type; `TIMESTAMPTZ` is read in UTC. `HUGEINT` and `UHUGEINT` are
  `DECIMAL(38, 0)`, and a value with 39 digits fails the model, as does an `infinity` date.
  Everything else (`UUID`, `TIME`, `INTERVAL`, enums, lists, structs, maps) is read as the text
  DuckDB prints, `[1, 2]` or `{'a': 1}`. To get at the values inside, read a view that takes them
  apart (`list[1]`, `struct.a`, `unnest(list)`).
- **Filters** run in DuckDB as they do in [Postgres and MySQL](#postgres-and-mysql); DataFusion
  checks every row again.
- pqflow has DuckDB's core only and never downloads an extension. A view that needs one (`json`,
  `parquet`, `icu` for time zones) fails; store its rows in a table instead.
- Building the feature compiles DuckDB from C++, which adds minutes to the first build.

#### ClickHouse
- `connection` is `clickhouse://user:password@host:8443/database`, the address of ClickHouse's
  HTTP interface, not of its native protocol (9000 or 9440). The port is optional. The advice on
  [passwords and logins](#postgres-and-mysql) holds here too; a `readonly = 1` login is enough.
- **TLS is on, and the server's certificate is checked** against the system's certificate
  authorities. For a private one, install it there or set `SSL_CERT_FILE` to a file with every
  authority to trust. `?sslmode=disable` turns TLS off and needs the port of plain HTTP:
  `clickhouse://user:password@host:8123/database?sslmode=disable`. No other option is read.
- `table` without a schema is in the URL's database. `MATERIALIZED` and `ALIAS` columns are read
  like any other. Parameterised views aren't supported.
- **Types.** `Nullable`, `LowCardinality` and `SimpleAggregateFunction` read as the type inside.

  | ClickHouse | Read as |
  |---|---|
  | `Int8` to `Int64`, `UInt8` to `UInt64`, `Bool`, `Float32`, `Float64` | the same type |
  | `Int128`, `UInt128` | `DECIMAL(39, 0)` |
  | `Decimal(p, s)`, up to `Decimal256` | `DECIMAL(p, s)` |
  | `Date`, `Date32` | `DATE` |
  | `DateTime`, `DateTime64(0)` to `(6)` | `TIMESTAMP` in microseconds, in UTC |
  | `DateTime64(7)` to `(9)` | `TIMESTAMP` in nanoseconds, in UTC; a year after 2262 fails the model |
  | `String`, `FixedString` | text; bytes that aren't UTF-8 fail the model, so read `hex(column)` from a view |
  | `Enum`, `UUID`, `IPv4`, `IPv6`, `Int256`, `UInt256`, `Time`, `Array`, `Map`, `Tuple`, `JSON` | the text ClickHouse prints, such as `['a','b']` or `{'k':1}` |

  Any other type, such as `AggregateFunction` or `Variant`, fails the source, naming the column.
- **Filters** run in ClickHouse as they do in [Postgres and MySQL](#postgres-and-mysql), for
  dates and times from 1970 to 2199. Those on nanosecond timestamps run in pqflow.

#### SQL Server
- `connection` is `mssql://user:password@host:1433/database`, for SQL Server and Azure SQL; the
  port is optional. The login is a SQL Server one: Windows and Microsoft Entra logins aren't
  supported. The advice on [passwords and logins](#postgres-and-mysql) holds here too; the role
  `db_datareader` is enough.
- **TLS is on, and the server's certificate is checked** against the system's certificate
  authorities, or also `?sslrootcert=/path/to/ca.pem`. A server without a certificate of its own
  makes one that no authority signed: `?sslmode=require` encrypts without checking it, so anyone
  between pqflow and the server could read the password. `?sslmode=disable` turns TLS off.
- `table` without a schema is in the login's default schema, usually `dbo`.
- **Types.**

  | SQL Server | Read as |
  |---|---|
  | `bit`, `tinyint` to `bigint`, `real`, `float`, `date` | the same type; `tinyint` has no sign |
  | `decimal(p, s)`, `numeric(p, s)` | `DECIMAL(p, s)` |
  | `money`, `smallmoney` | `DECIMAL(19, 4)`, `DECIMAL(10, 4)` |
  | `datetime2`, `datetimeoffset` | `TIMESTAMP` in microseconds: the seventh digit is cut off. An offset is turned into UTC |
  | `datetime`, `smalldatetime` | `TIMESTAMP`; a `datetime` ends in .000, .003 or .007 seconds, as SQL Server prints it |
  | `varchar`, `nvarchar`, `text`, `ntext`, `xml` | text |
  | `char`, `nchar` | text without the spaces that pad it |
  | `uniqueidentifier`, `time` | text |
  | `binary`, `varbinary`, `image`, `rowversion` | binary |

  Any other type (`sql_variant`, `geography`, `geometry`, `hierarchyid`) fails the source, naming
  the column. An alias type reads as the type it stands for.
- **Filters** run in SQL Server as they do in [Postgres and MySQL](#postgres-and-mysql); the
  collation, often one that ignores case, doesn't change a result.

#### Oracle
- `connection` is `oracle://user:password@host:1521/service_name`; the port is optional. It takes a
  service name, not a SID. The advice on [passwords and logins](#postgres-and-mysql) holds here too:
  `CREATE SESSION` and `SELECT` on the tables are enough.
- **Oracle Instant Client is yours to install.** Building pqflow doesn't need it, but the first
  connection loads it (the Basic or Basic Light package, version 19 or later for TLS), and fails
  with a message that says so when it isn't where the system looks for libraries.
  [Deploying](deploying.md#an-image-with-oracle-instant-client) has an image with it.
- **TLS is on, and the server's certificate and host name are checked**, with the client's trust
  settings: Instant Client 23 trusts the system's certificate authorities, so install a private one
  there; an older client needs a wallet named in its `sqlnet.ora`. Many Oracle servers have no port
  with TLS: `?sslmode=disable` connects without it. Oracle then doesn't send the password as it is,
  but everything read travels in the clear unless the server encrypts it in Oracle's own way
  (`SQLNET.ENCRYPTION_SERVER`). No other option is read.
- **Names.** `table` finds a table whatever the case of its letters, as Oracle does: `finance.accounts`
  is `FINANCE.ACCOUNTS`. Without a schema it is in the user's own; a synonym works too. One that was
  created with small letters in quotes needs a view or a synonym. A column with no small letters gets
  small ones, so `ACCOUNT_ID` is `account_id` in a model; one that has some keeps its name.
- **An empty text is NULL**, because Oracle doesn't tell them apart.
- **Types.**

  | Oracle | Read as |
  |---|---|
  | `NUMBER(p)` up to 18 digits | `Int64` |
  | `NUMBER(p, s)`, `INTEGER` | `DECIMAL(p, s)`, `DECIMAL(38, 0)` |
  | `NUMBER`, and what an expression in a view gives | `DECIMAL(38, 20)`: more decimals are rounded, and a value with more than 18 digits before the point fails the model |
  | `FLOAT`, `REAL`, `BINARY_DOUBLE` | `Float64`, which holds 15 digits of a `FLOAT` for sure |
  | `BINARY_FLOAT`, `BOOLEAN` | the same type |
  | `DATE`, `TIMESTAMP` up to 6 decimals | `TIMESTAMP` in microseconds: a `DATE` has a time in Oracle |
  | `TIMESTAMP(7)` to `(9)` | `TIMESTAMP` in nanoseconds; a year after 2262 fails the model |
  | `TIMESTAMP WITH TIME ZONE`, `WITH LOCAL TIME ZONE` | the same, in UTC |
  | `VARCHAR2`, `NVARCHAR2`, `CLOB`, `NCLOB`, `LONG`, `XMLTYPE`, `JSON`, `ROWID` | text |
  | `CHAR`, `NCHAR` | text without the spaces that pad it |
  | `INTERVAL` | text, as `+02-06` or `+10 08:30:00.000000` |
  | `RAW`, `BLOB`, `LONG RAW` | binary |

  Any other type (`BFILE`, `VECTOR`, an object or a collection) fails the source, naming the column.
- **Filters** run in Oracle as they do in [Postgres and MySQL](#postgres-and-mysql), for `NUMBER(p)`
  up to 18 digits, `DATE`, `TIMESTAMP` up to 6 decimals, `BOOLEAN` and ASCII text.

#### Flight SQL
- `connection` is `https://user:password@host:443`, without a database; the port is optional, and
  so is the login (`https://host`). The advice on [passwords and logins](#postgres-and-mysql)
  holds here too. Logins with a token or an API key aren't supported yet.
- **TLS is on, and the server's certificate is checked** against the system's certificate
  authorities, or also `?sslrootcert=/path/to/ca.pem`. Plain `http://` works only for `localhost`
  and `127.0.0.1`.
- The server must take names in double quotes, `"public"."trips"`, which most engines do. They
  are matched as the server matches quoted names, often exactly.
- **Types** are the Arrow types the server sends, so nothing is converted. A type that Parquet
  can't store fails the model; cast it in the model or in a view.
- **Filters** run in pqflow, because the engines behind this protocol don't share a way to write
  or compare values: only the columns a model uses are selected, but every row of the table is
  read. A view on the server that filters avoids that.
- A result in several parts is read one part after the other, always from the address in
  `connection`. A server that keeps the parts on other machines fails.

#### ODBC
For a database that has a driver but no type of its own here. If it has one, use that: it reads
less and knows the database's types.

- `connection` is an ODBC connection string, `Driver={name};Server=host;UID=user;PWD=password`, or
  `DSN=name;…`. Its keys are the driver's; pqflow only checks that it names a driver or a DSN. A
  value with `;` or `}` in it goes in braces, with `}` written twice. Keep the string, or at least
  its password, in an environment variable. TLS is up to the driver too, and often off by default.
- **The driver is yours to install.** Building and running pqflow with this feature needs unixODBC
  (`unixodbc-dev` to build on Debian, `unixodbc` to run); the drivers it knows are in
  `odbcinst.ini` (`odbcinst -q -d` lists them). A missing one fails, naming the source and the
  driver. [Deploying](deploying.md#an-image-with-an-odbc-driver) has an image with one.
- `table` and the column names are quoted the way the driver says, so they are matched as the
  database matches quoted names: `ORDERS` in Oracle, `orders` in Postgres.
- **Types** are those the driver reports. A `DECIMAL` with more than 38 digits, and a type ODBC has
  no name for, are text. Timestamps are microseconds; when the driver reports more than six digits
  they are nanoseconds, and a year after 2262 fails the model.
- **A value is read whole or fails the model.** One longer than 1 MiB (or than the length the
  driver reports for its column) fails, as does a number that doesn't fit the reported type. Read a
  view that casts the column.
- **Filters** and `LIMIT` run in pqflow, because databases differ in both: only the columns a
  model uses are selected, but every row of the table is read.
- pqflow only sends `SELECT`s, but a driver may do more: SQLite's creates a missing database file
  unless the string has `NoCreat=1`.

#### ADBC
[ADBC](https://arrow.apache.org/adbc/) is Arrow's own interface to databases. Its drivers cover more than 25 of
them, such as Snowflake, BigQuery, Redshift, Databricks and Trino, and give a column the type that it has. For a
database with a type of its own here, use that: it reads less.

```toml
[sources]
leads = { type = "adbc", driver = "snowflake", connection = "${SNOWFLAKE_URI}", table = "sales.leads" }

[sources.visits]
type = "adbc"
driver = "bigquery"
table = "web.visits"

[sources.visits.options]
"adbc.bigquery.sql.project_id" = "shop-prod"
"adbc.bigquery.sql.auth_type" = "adbc.bigquery.sql.auth_type.json_credential_file"
"adbc.bigquery.sql.auth_credentials" = "${BIGQUERY_KEY_FILE}"
```

| Key | |
|---|---|
| `driver` | the name of an installed driver, or the absolute path of its library |
| `connection` | what the driver calls its `uri` |
| `options` | any other options of the driver, each a string. Put a key with dots in quotes. A source needs `connection`, `options` or both |
| `table` | `table` or `schema.table`; the catalog or database is set in `connection` or `options` |

- A model can be [published](outputs.md#publishing-through-adbc) through some drivers.
- **The driver is yours to install**, for example with `dbc install snowflake` ([dbc](https://docs.columnar.tech/dbc/)),
  and its page says which options it takes. pqflow looks for the name in `ADBC_DRIVER_PATH`, and in the folders
  that ADBC has for them, such as `~/.config/adbc/drivers` and `/etc/adbc/drivers` on Linux. [Deploying](deploying.md#an-image-with-an-adbc-driver) has an image with one.
- **A driver is native code that runs inside pqflow**, with its rights. pqflow loads only the one that `pqflow.toml`
  names.
- `driver`, `connection` and the texts in `options` may hold `${NAME}`. An error of the driver that contains any part
  of `connection` or `options`, such as the host, isn't shown; its kind is, such as `IO`.
- Connection profiles (`profile://` and the option `profile`) are refused, because they take settings from a file that
  the project doesn't name.
- `table` and the column names are sent in quotes, so they are matched as the database matches quoted names: `ORDERS`
  in Snowflake, `orders` in Postgres. The quote is `"`, and a backtick for a driver with `bigquery`, `databricks`,
  `spark`, `mysql` or `mariadb` in its name.
- **Types** are those the driver gives. PostgreSQL's gives a `NUMERIC` as text, for example: cast it in the model.
  Cast an `INTERVAL` to `VARCHAR`, because pqflow can't write one to Parquet.
- **Filters** and `LIMIT` run in pqflow, because databases differ in both: only the columns a model uses are selected,
  but every row of the table is read.
- A relative path in `options` starts from the folder that pqflow runs in, not from the project: pqflow can't tell
  which options are paths.
- SQLite's driver is refused: it guesses a column's type from the first rows, which can change values. Use the type
  [`sqlite`](#sqlite).
- pqflow only sends `SELECT`s. It is tested with the drivers for PostgreSQL and DuckDB; the others follow the same
  interface but weren't tried.

#### MongoDB
```toml
[sources]
carts = { type = "mongodb", connection = "${MONGODB_URL}", table = "carts" }

[sources.payments]
type = "mongodb"
connection = "${MONGODB_URL}"
table = "payments-2026"
columns = { _id = "text", paid = "timestamp", total = "decimal(12, 2)" }
```

- `connection` is MongoDB's own URL, `mongodb://user:password@host:27017/database` or
  `mongodb+srv://…`, with several hosts and any options MongoDB's Rust client reads. It must name
  the database, where the user is looked up too: one made in `admin` needs `?authSource=admin`. The
  advice on [passwords and logins](#postgres-and-mysql) holds here too; the `read` role is enough.
- **TLS is on, and the server's certificate is checked**, unless the URL says `tls=false`; other
  clients leave it off for `mongodb://`. The certificate must come from one of the public
  authorities Mozilla lists, or from the one in `?tlsCAFile=/path/to/ca.pem`.
- `table` is a collection, a time series or a view, whatever characters its name has.
- **Columns come from a sample.** Documents have no fixed fields, so pqflow reads the 500 documents
  with the lowest `_id` and the 500 with the highest (the first 1000 of a view or a time series), and
  every field in them is a column. A field that none of them has is missing from the table without a
  warning, and an empty collection fails.
- **Declare `columns`** to read the same table on every run. Those are then all its columns, in
  alphabetical order, and nothing is sampled; a document without the field has NULL. The types are
  `text`, `bigint`, `double`, `decimal(p, s)`, `decimal` for `decimal(38, 20)`, `boolean`,
  `timestamp`, `date` (dates at midnight UTC only), `binary` and `text[]`.
- **A value that doesn't fit its column fails the model**, naming the field; it is never read as NULL.
  A declared `text` column holds any value.
- **Types** of a sampled field:

  | In the documents | Read as |
  |---|---|
  | `int`, `long` | `Int64` |
  | `double`, also mixed with whole numbers | `Float64`; a `long` it can't hold exactly fails the model |
  | `decimal`, also mixed with other numbers | `DECIMAL(38, 20)`: more decimals are rounded, and a value with more than 18 digits before the point fails the model |
  | `date` | `TIMESTAMP` in UTC, also when every time is midnight |
  | `string`, `objectId`, UUIDs | text |
  | `bool`, `binData` | boolean, binary |
  | an array | a list of texts |
  | a document, anything else, a field with several other types | text; what isn't a plain value is JSON |
  | only `null` | text |

  To work with the fields of a nested document, read a view that lifts them to the top (`$set`).
- **Filters** run in MongoDB as they do in [Postgres and MySQL](#postgres-and-mysql), for whole
  numbers, booleans, dates and text. The server then leaves out documents whose value is of
  another type, instead of failing. Filters on numbers with decimals and on fields with a `.` in
  their name run in pqflow.

#### Cassandra
- `connection` is `cassandra://user:password@host1,host2:9042/keyspace`. List a few nodes, each
  with its own port if it isn't 9042: one that answers is enough, and it names the others. pqflow
  then connects to every node at the address the cluster reports (`broadcast_rpc_address`), so a
  tunnel to one node doesn't work. `?datacenter=eu-west` prefers the nodes of that datacenter.
  Leave out `user:password@` if the cluster has no logins. The advice on
  [passwords and logins](#postgres-and-mysql) holds here too; `SELECT` on the table is enough.
  ScyllaDB speaks the same protocol, but isn't tested.
- **TLS is on, and each node's certificate is checked** against the system's certificate
  authorities, or only `?sslrootcert=/path/to/ca.pem`. It must name the node's IP address or one of
  the hosts in the connection; `?sslmode=verify-ca` accepts any name. Cassandra has TLS off unless it
  is configured: `?sslmode=disable` connects without it, and the password travels in the clear.
- `table` without a keyspace is in the URL's. Names are matched exactly, so `Orders` is not `orders`.
- **Types.**

  | Cassandra | Read as |
  |---|---|
  | `tinyint` to `bigint`, `counter`, `float`, `double`, `boolean`, `date`, `blob` | the same type |
  | `timestamp` | `TIMESTAMP` in milliseconds, in UTC |
  | `time` | `TIME` in nanoseconds |
  | `text`, `ascii`, `uuid`, `timeuuid`, `inet` | text |
  | `decimal`, `varint` | text, because they have no fixed number of digits; small decimals look like `1E-8` |
  | `list`, `set`, `map`, `vector` | a list, or a map |
  | `tuple`, user-defined types | a struct; a tuple's fields are `"0"`, `"1"` and so on |

  Make a decimal a number in the model: `CAST(amount AS DECIMAL(18, 2))`. It rounds more decimals,
  and a value too large for it fails the model. A column that is or holds a `duration` fails the
  source, naming the column. Cassandra keeps an empty list, set or map as NULL.
- **Only filters on the primary key run in Cassandra**, because CQL can't run others without reading
  the whole table:
  - `=` or `IN` with constants on **every** column of the partition key;
  - with those, `=` on the clustering columns in their order, and `<`, `<=`, `>` or `>=` on the next one.

  Any other filter runs in pqflow, **which then reads the whole table** through one node, page by
  page. That is slow for a large table and loads the cluster, so filter on the partition key.

### Compressed CSV and JSON
CSV and JSON sources can be gzip, bzip2, xz or zstd files, local or remote. A single file's
compression comes from the last part of its name, ignoring case (`.gz`, `.bz2`, `.xz`,
`.zst`), and its format from the part before it: `orders.csv.gz` is gzip CSV and
`events.ndjson.zst` is zstd JSON. The `compression` key (`none`, `gzip`, `bzip2`, `xz` or
`zstd`) overrides the name:

```toml
[sources]
orders = "data/orders.csv.gz"
legacy = { path = "data/orders.dat", format = "csv", compression = "gzip" }
```

A compressed name whose remaining part names no format, such as a bare `orders.gz` or
`orders.dat` with `compression = "gzip"`, fails at load until you set `format`.
`compression` on a Parquet or Arrow source (including `x.parquet.gz`) fails at load. This
`compression` is how a source is read; it is not the Parquet write option of the same name.

A folder's compression is never guessed from its name. It reads the files ending in `.csv` or
`.json` plus the compression's extension (`.csv.gz`, `.json.zst`, ...), case-sensitively, and
all of them must be of one kind. A folder that holds several kinds (`orders.csv` and
`orders.csv.gz`) fails when it is read, naming a file of each kind; set `compression` to read
one kind and ignore the rest. Folder matching still covers `.json` only, not `.ndjson` or
`.jsonl`. `has_header`, `delimiter` and the by-name column matching work on compressed CSV.
Freshness takes the newest of the files that the source reads. `pqflow catalog` shows each source's
`compression`. Changing a source's `compression` rebuilds the models that read it.

## Google Sheets
A source can be one tab of a Google Sheet, read through the Sheets API with a service account.
It is read-only, and needs a build with the `google-sheets` Cargo feature (the release image has
it; with `cargo`, build with `--features google-sheets`):

```toml
[sources]
budget = { type = "google_sheet", url = "https://docs.google.com/spreadsheets/d/<id>/edit#gid=0", sheet = "2026" }
```

`type` and `url` are required. `url` must be `https://docs.google.com/spreadsheets/d/<id>/...`;
`${NAME}` works in it like in a path. pqflow reads only the spreadsheet id and the `gid` from
it (`#gid=N` or `?gid=N`) and never requests the URL itself. The tab is `sheet` (a tab title),
else the URL's `gid`, else the first tab; an unknown title or `gid` fails and lists the tabs
there are. `path`, `format`, `has_header` and `delimiter` are load errors.

**Set up a service account:**

1. In the [Google Cloud console](https://console.cloud.google.com/), create a project (or pick
   one) and enable the **Google Sheets API** for it.
2. Create a **service account** in that project (IAM & Admin, Service Accounts).
3. Open the account's **Keys** tab and add a key of type **JSON**. Keep the file; it is a
   secret.
4. **Share the sheet** with the service account's email address (`...@...iam.gserviceaccount.com`),
   with view access. Nothing else in your Google account is reachable.
5. Set `GOOGLE_APPLICATION_CREDENTIALS` to the path of the key file:
   `export GOOGLE_APPLICATION_CREDENTIALS=/run/secrets/sheets-key.json`.

To read, pqflow asks only for the `spreadsheets.readonly` scope; for a model that is published to a sheet
it asks for `spreadsheets`. It reads the key file's path from
`GOOGLE_APPLICATION_CREDENTIALS` and nowhere else, and sends a token only to Google's Sheets
API (`sheets.googleapis.com`). A missing variable, an unreadable key file and an HTTP 403 (the
sheet is not shared with the account) each fail with a message that names the source and says
what to do. No error, log, catalog entry or state file holds the token or the key.

**Typing.** The first row is the header, with names kept exactly as written
(`Unit Price` stays `Unit Price`; quote it in SQL). An empty or repeated header cell fails,
naming the source and the column's position, and so does a row with more values than the
header has. Column types come from the values the API returns:

| Values in the column | Type |
|----------------------|------|
| only whole numbers | `BIGINT` |
| whole and decimal numbers | `DOUBLE` |
| only `TRUE` / `FALSE` | `BOOLEAN` |
| anything else, or only text | text |

An empty cell (and the cells a short row leaves out) is `NULL` and never changes a column's
type. A column with no values at all is text; so is every column of a sheet that has a header
and no rows. Numbers and booleans in a text column become their plain text (`1`, `1.5`, `true`).
Dates arrive as text, as the sheet shows them; convert them in SQL:

```sql
SELECT CAST("Lease Expiration" AS DATE) AS expires FROM budget
```

**What it does and doesn't do.**
- A sheet is fetched only when the command
  [reads it](#which-sources-a-command-opens), so one that nothing reads needs no credentials for
  that command. `pqflow catalog` lists every source, so it fetches every sheet.
- Each sheet is fetched at most once per command, however many models, checks or catalog
  entries read it; a failed fetch is not tried again. A 429 or 5xx answer is retried three
  times.
- A model that reads a sheet, directly or through other models, is **never skipped** as up to
  date: pqflow cannot tell that a sheet changed without fetching it. The run state holds no
  sheet URL or data.
- `run --watch` does not watch sheets, and [`freshness`](testing.md#freshness-of-databases-web-apis-and-sheets) names a column.
- `test --unit` needs no credentials: the `given` rows of a unit test replace the sheet.
- Without the `google-sheets` feature a project with a sheet source still loads, but a command
  that has to read it fails naming the source and the feature, and `pqflow catalog` gives that
  as the source's `reason`.
- Limits: one tab per source, no A1 ranges or named ranges, no formulas (the API gives each
  cell's value), no merged cell handling. To write to a sheet, [publish](outputs.md#publishing-to-a-google-sheet) a model to it. In a column that mixes decimals with whole numbers
  (`DOUBLE`), whole numbers above 2^53 lose precision.

## Web APIs
A source can be the rows that a web API answers with, as JSON. This works in every build:

```toml
[sources.customers]
type = "http_api"
url = "https://api.example.com/v1/customers?status=active"
token = "${EXAMPLE_TOKEN}"
rows = "/data"
paging = { type = "cursor", from = "/meta/next", parameter = "after" }

[sources.customers.columns]
id = "bigint"
email = "text"
created = "timestamp"
country = { type = "text", from = "/address/country" }
```

| Key | What it is |
|-----|------------|
| `url` | the address, with its query. `https://` only, except for this machine |
| `service`, `path` | a [known service](#known-services), in place of most of the others |
| `token` | sent as `Authorization: Bearer …` |
| `user`, `password` | the login of services that use HTTP Basic |
| `headers` | a table of other headers, for any other login: `{ X-Api-Key = "${KEY}" }` |
| `oauth` | how to [get a token](#logging-in-with-oauth), for services that give out short-lived ones |
| `method`, `body` | `"post"` sends `body`, a table, as JSON, for services that search with a `POST` |
| `rows` | where the list of rows is in the answer. Without it the answer itself is the list |
| `paging` | how to ask for the next page. Without it there is one request |
| `max_pages` | how many pages to read before giving up (1000) |
| `columns` | the columns and their types |
| `incremental` | how to ask for [new rows only](#only-the-new-rows-of-a-web-api) |
| `each` | the other source that has [a value for the address](#a-request-for-each-row-of-another-source) or the body, and whether to [ask only once](#ask-for-each-value-only-once) |

`${NAME}` works in `url`, `path`, `token`, `user`, `password`, `headers`, `oauth` and `body`. `rows`, and `from` and `more` below, are
[JSON pointers](https://www.rfc-editor.org/rfc/rfc6901): `/meta/next` is the field `next` of the field `meta`, and
`/tags/0` the first of a list.

**The next page.** Look up in the documentation of the service how it pages:

| `type` | The next request has | It ends when |
|--------|----------------------|--------------|
| `link` | the address of the `Link` header with `rel="next"` | there is none |
| `next_url` | the address at `from` in the answer | it is missing, null or empty |
| `cursor` | the value at `from` in the answer, as `parameter` | it is missing, null or empty |
| `last_row` | the value at `from` in the last row, as `parameter` | `more` is `false`, or a page is empty |
| `offset` | the number of rows so far, as `parameter` | `more` is `false`, or a page is empty |
| `page` | the number of the page, as `parameter`, from `start` (1) | `more` is `false`, or a page is empty |

```toml
paging = { type = "last_row", from = "/id", parameter = "starting_after", more = "/has_more" }
```

`parameter` goes into the query of a `GET` and into the body of a `POST`; `in = "query"` puts it into the query of a
`POST` too. In the body, a `parameter` that starts with `/` is a JSON pointer to where the value goes, as GraphQL
needs it. Tables on the way that `body` hasn't are made:

```toml
[sources.products]
type = "http_api"
url = "https://api.example.com/graphql"
method = "post"
rows = "/data/products/nodes"
paging = { type = "cursor", from = "/data/products/pageInfo/endCursor", parameter = "/variables/after" }
columns = { id = "text", name = "text" }

[sources.products.body]
query = """
query ($after: String) {
  products(first: 100, after: $after) { nodes { id name } pageInfo { endCursor } }
}"""
```

GraphQL can answer with status 200 and `errors`. Where `rows` is missing or null then, the source fails; rows that came
with an error are read.

`more` is where the answer says whether there are more rows. Without it pqflow asks until a page is empty,
as a page with fewer rows than usual may not be the last. Set the size of a page in `url` or `body`, as large as the
service allows.

**The columns.** The types are `text`, `bigint`, `double`, `decimal(p, s)`, `decimal` for `decimal(38, 20)`,
`boolean`, `timestamp`, `date` and `text[]`. `from` reads a value inside another. The columns are in the order of
their names.

- A field that a row doesn't have is NULL. A value that doesn't fit its column fails the model and names the column.
- A `text` column holds any value: a number with all its digits, and an object or a list as JSON.
- Numbers are also read from text (`"19.90"`). Money belongs in a `decimal`.
- A `timestamp` or a `date` is a text such as `"2026-01-05T10:00:00Z"`, in UTC if it doesn't say. For the seconds since
  1970 declare a `bigint`, and use `to_timestamp_seconds(created)` in the model.
- Without `columns` the types come from all the rows, as those of a [JSON file](#sources-and-formats) do.
  They can then change with the data, and an answer without rows fails. Declare the columns of a source that runs every
  day.

**Never fewer rows without an error.** The source fails when the answer has no list at `rows`, a cursor is neither a
text nor a number, the server sends the same page again, or there are more than `max_pages` pages.

**What it does and doesn't do.**
- It is fetched at most once per command, and only by a command that [reads it](#which-sources-a-command-opens). Every
  run reads all of it, unless `incremental` says how to ask for [less](#only-the-new-rows-of-a-web-api), or `keep` [asks only once](#ask-for-each-value-only-once). A model that reads it is **never skipped** as up to date.
- The pages go to a private temporary folder as they arrive, which is removed at the end, so all the rows needn't fit
  in memory.
- An answer of 429 or 5xx is tried three more times, after the time that `Retry-After` asks for, up to 60 seconds. Any
  other error fails at once.
- The login is sent to the server in `url` only, and that of `oauth` to its `token_url`. Redirects aren't followed, and the address of a next page must be on
  the same server. Messages and the catalog have the server's name, never the rest of the address or a login.
- `run --watch` doesn't watch it, [`freshness`](testing.md#freshness-of-databases-web-apis-and-sheets) names a column, and `test --unit` sends nothing.
- It can't send GraphQL queries that page inside `variables`, or read an answer in XML. To
  send rows to an API, [publish](outputs.md#publishing-over-http) a model.

### Logging in with OAuth
Some services take only a token that lasts an hour or so. `oauth` says where pqflow gets one:

```toml
[sources.accounts]
type = "http_api"
url = "https://api.example.com/v1/accounts"
rows = "/data"

[sources.accounts.oauth]
token_url = "https://login.example.com/oauth/token"
client_id = "${EXAMPLE_CLIENT_ID}"
client_secret = "${EXAMPLE_CLIENT_SECRET}"
scope = "accounts:read"
```

| Key | What it is |
|-----|------------|
| `token_url` | the address that gives out tokens. `https://` only, except for this machine |
| `client_id`, `client_secret` | the login of the app that you registered at the service |
| `refresh_token` | for a service that a person has to give access: what you got when they did. Without it pqflow logs in as the app itself (`client_credentials`). An app without a secret needs only this |
| `scope` | what the token is for, separated by spaces |
| `in` | where `client_id` and `client_secret` go: `"body"`, or `"header"` for a service that wants HTTP Basic |
| `params` | a table of anything else that the service asks for, such as `{ audience = "https://api.example.com" }` |

- pqflow asks for a token when a command first reads the source, and for a new one when the API answers 401, as a long
  read can outlast it. It is kept in memory only, and each source gets its own.
- **The refresh token must stay valid.** Some services replace it each time it is used. pqflow uses the new one until
  the command ends, but can't keep it, so the next run fails with `the refresh_token is not valid any more`. Choose
  `client_credentials` or a refresh token that doesn't change, if the service has one.
- pqflow can't open a browser for someone to give access, or sign a request with a key (JWT).
- [Publishing over HTTP](outputs.md#publishing-over-http) takes the same `oauth`. A source and a destination each get
  a token of their own.

### Only the new rows of a web API
Many services can leave out what is older than a time. `incremental` names the parameter for that, and the column that
it is about:

```toml
[sources.issues]
type = "http_api"
service = "github"
path = "/repos/apache/datafusion/issues?state=all"
token = "${GITHUB_TOKEN}"
columns = { id = "bigint", title = "text", state = "text", updated_at = "timestamp" }
incremental = { column = "updated_at", parameter = "since" }
```

An [incremental model](models.md#incremental-models) needs only the rows after its newest one, so that is what pqflow
then asks for:

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=updated_at
-- pqflow: unique_key=id
SELECT id, title, state, updated_at FROM issues
```

The first run and `--full-refresh` read everything. Where to start comes from the output of the model, so there is
nothing else to keep or to reset.

| Key | What it is |
|-----|------------|
| `column` | one of `columns`, a `timestamp`, a `date` or a `bigint` |
| `parameter` | the name of the parameter, or its place in the body, such as `/variables/since`, as for `paging` |
| `format` | how a time is written: `"rfc3339"` (`2026-01-05T10:00:00Z`, for a `timestamp`), `"date"` (`2026-01-05`, for a `date`), `"unix"`, the seconds since 1970, or `"unix_ms"`. A `bigint` has none and is sent as a number |
| `in` | `"query"` or `"body"` of a `POST`, as for `paging` |

- **The parameter must be about the same column**, and leave out only rows before the time. With `created_after` for a
  model that goes by `updated_at`, the changes of older rows never arrive, and pqflow can't notice. Stripe's
  `created[gte]` finds new charges, for example, not changed ones.
- pqflow asks from a little earlier than needed, a second, a day for dates, or 1 for a `bigint`, and leaves out the
  extra rows itself. So it doesn't matter whether the service includes the time itself, and one that ignores the
  parameter costs time, not wrong rows.
- Any condition of a model that sets a start works too, such as `WHERE updated_at >= TIMESTAMP '2026-01-01T00:00:00Z'`,
  also to keep the first run small. It must compare the column as it is: after a cast or a function everything is
  read.
- What one model has read is used for the others of the same command. A model that needs earlier rows than those asks
  once more.
- A row that was deleted in the service stays in the model until `--full-refresh`.
- The value goes into a parameter of its own. A service that takes the time inside a text or a nested filter, such as the
  JQL of Jira or a search of HubSpot, can't be asked this way.

### A request for each row of another source
Some services give out the rows of one thing at a time, such as the messages of a ticket. `each` names the source that
has the things, and the column whose values go into the address, in `{}`:

```toml
[sources.tickets]
type = "http_api"
url = "https://desk.example.com/api/tickets"
token = "${DESK_TOKEN}"
columns = { id = "bigint", subject = "text" }

[sources.messages]
type = "http_api"
url = "https://desk.example.com/api/tickets/{id}/messages"
token = "${DESK_TOKEN}"
each = { source = "tickets", column = "id" }
columns = { message_id = { type = "bigint", from = "/id" }, body = "text" }
```

`messages` has the column `id` of `tickets` first, then its own, so a model can join the two:

```sql
SELECT t.subject, m.body FROM messages m JOIN tickets t ON m.id = t.id
```

- **Every value is a request, or as many as it has pages**, one after another, in every run that reads the source. With
  10,000 tickets and a tenth of a second for each that is 17 minutes. When the service has an address for all the rows
  at once, use that.
- The other source can be a file, a database or another web API, also one with `each`. It can't be a model. All its
  rows count, also when a model reads only some of them.
- The column is a text or a whole number. Each value is asked for once, and NULL not at all. A value can't leave its
  place in the address: a `/` in it is sent as `%2F`, and one that is empty, `.` or `..` is an error.
- `{}` can be in the path or the query of `url` or `path`, or in a text of `body`, where the value is escaped as JSON.
- `columns` is needed, and can't have the name of the column of `each`: read that field under another name, as
  `message_id` above.
- `max_pages` is for each value. When one request fails, such as with a 404 for a ticket that was just deleted, the
  source fails: `value 17 of 340` is the 17th in the order of the column.
- It can't be used together with `incremental`.

#### Ask for each value only once
Every run asks for all values, as the answers can change. Where they don't, or where each request costs money as with a language
model, set `keep = true`. Then a model asks only for the values that its output doesn't have yet:

```toml
[sources.topics]
type = "http_api"
url = "https://ai.example.com/topic"
method = "post"
body = { question = "What is ticket {id} about?" }
each = { source = "tickets", column = "id", keep = true }
columns = { topic = "text" }
```

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=asked_at
SELECT id, topic, now() AS asked_at FROM topics
```

- It is for an `incremental` model, with or without a `unique_key`. Any other model that reads the source is an error, as
  is one with `lookback`, `refresh` or `delete_missing`: it would lose the rows that aren't asked for again.
- The output needs the column of `each`, here `id`, as it is in the source or cast to another type. Made in another way, such
  as with `upper(id)`, or taken from a joined table, the rows are still right, but all values are asked for.
- The first run asks for all values, and so does one that builds the model whole: with `--full-refresh`, or after a change that
  rebuilds it. `full_refresh = false` in the model [forbids that](models.md#keeping-rows-that-the-source-forgets-full_refresh).
- A value without a row in the output is asked for in every run: one whose answer had no rows, whose rows the SELECT
  leaves out, or whose rows are in quarantine. When a request fails, the answers of that run are not kept.
- Each model that reads the source asks for itself. So do a query, and a [test of the source](testing.md#test-the-sources-first),
  which ask for all values: test the model instead.
- Another source can't have this one in its `each`.

#### Ask again for what has changed
The messages of a ticket do change: new ones come. If the other source has a column that changes with them, such as the
`updated_at` of the ticket, name it in `changed`:

```toml
each = { source = "tickets", column = "id", keep = true, changed = "updated_at" }
```

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=asked_at
-- pqflow: unique_key=message_id
SELECT message_id, id, updated_at, body, now() AS asked_at FROM messages
```

`messages` then has the columns `id` and `updated_at` of `tickets` first, and the model needs both. A ticket is asked for
when the model doesn't have it with the `updated_at` that it has now, so a new message costs the requests of one ticket.

- Set `unique_key`. Without it, the rows of a ticket that is asked for again are added to those from before.
- Let the model's `updated_at` be the time of the request, as here. With that of the ticket, a run leaves out a ticket that
  changed before the newest one that the model has.
- A message that was deleted stays in the model until `--full-refresh`.
- Where the other source has a value in several rows, the newest `changed` counts.

### Known services
`service` fills in what is the same for every address of a service: where it is, the headers it needs, where the rows
are and how it pages. `path` says what to read, with its query:

```toml
[sources.charges]
type = "http_api"
service = "stripe"
path = "/v1/charges?created[gte]=1767225600"
token = "${STRIPE_KEY}"
columns = { id = "text", amount = "bigint", currency = "text", created = "bigint" }
```

| `service` | `path`, for example | Login | More |
|-----------|---------------------|-------|------|
| `github` | `/repos/apache/datafusion/issues?state=all` | `token` | Where the answer is an object with the list in it, as for the runs of a workflow, set `rows`: `"/workflow_runs"` |
| `hubspot` | `/crm/v3/objects/contacts?properties=email` | `token`, of a private app | For a `/search` use `method = "post"` and a `body` |
| `jira` | `/rest/api/3/search/jql?jql=project=OPS&fields=summary,status` | `user`, your email, and `password`, an API token | `url` is your site: `"https://acme.atlassian.net"`. It is for the search of issues; other lists need `rows` and `paging` of their own |
| `notion` | `/v1/data_sources/<id>/query` | `token`, of an integration | Needs `method = "post"`; lists such as `/v1/users` don't |
| `stripe` | `/v1/charges` | `token`, a key; a restricted one that can only read is enough | It is for the lists of `/v1` |

A page has 100 rows, unless `path` says otherwise. Any setting of your own wins over that of the service, a header one
by one, and `rows = ""` says that the answer itself is the list. `url` can also be a proxy in front of the service.
They are tested with the answers that each service documents, not against the services themselves.

## Object storage
Sources and `output_dir` can be object storage URLs instead of local paths:

| Cloud | URL | Credentials and endpoint from |
|-------|-----|-------------------------------|
| Amazon S3 | `s3://bucket/key` | `AWS_*`: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`; `AWS_ENDPOINT` and `AWS_ALLOW_HTTP=true` for S3-compatible servers such as MinIO |
| Google Cloud Storage | `gs://bucket/key` | `GOOGLE_*`: `GOOGLE_SERVICE_ACCOUNT` or `GOOGLE_SERVICE_ACCOUNT_PATH`, `GOOGLE_APPLICATION_CREDENTIALS`; `GOOGLE_BASE_URL`, `GOOGLE_SKIP_SIGNATURE=true` and a `GOOGLE_SERVICE_ACCOUNT_KEY` with `"disable_oauth": true` for emulators |
| Azure Blob Storage | `az://container/key` | `AZURE_*`: `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ACCESS_KEY`; `AZURE_STORAGE_USE_EMULATOR=true` or `AZURE_STORAGE_ENDPOINT` for emulators |

```toml
output_dir = "gs://my-lake/pqflow"

[sources]
orders = "gs://my-lake/raw/orders.parquet"
```

Everything works the same on all three, and a project can mix them. Each bucket or
container gets one store, built only from its own cloud's environment variables;
`pqflow.toml` has no place for secrets. `abfss://` and other Azure forms are not
supported. A remote `output_dir` keeps its run state in `.pqflow-state.toml` at its root
(see [skipping up-to-date models](running.md#skipping-up-to-date-models)). A crash never
leaves pqflow a mix of old and new rows, but another tool reading the folder during a run can
see one (see [output safety](outputs.md#output-safety)).
