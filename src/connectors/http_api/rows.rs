//! `columns`, and the rows of an API on their way to a table.
//!
//! The rows go to a private folder on disk page by page, so that an answer of any number of
//! pages needs the memory of one. With `columns` they are read into their types at once, and
//! without it they wait as JSON until all are there: the types come from every row, as a type
//! that comes from the first ones changes with the data.

use crate::connectors::column_builder::{AnyError, Builder, Value};
use crate::connectors::http::PrivateFolder;
use crate::connectors::http_api::answer::{
    compact, fields, find, is_number, items, kind, text, Pointer,
};
use crate::util::declared_types::{column_type, table_of};
use crate::util::json_columns;
use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::kernels::cast_utils::{parse_decimal, string_to_datetime};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::json::ReaderBuilder;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::SendableRecordBatchStream;
use serde_json::value::RawValue;
use std::fs::File;
use std::io::{BufReader, BufWriter, Write};
use std::path::PathBuf;
use std::sync::Arc;

const NOT_ALIKE: &str = "the rows have values that don't fit one type of column; set columns to \
                         say what each one is (text holds any value)";

/// What `columns` declares.
pub(super) struct Columns(Vec<Column>);

struct Column {
    name: String,
    from: Pointer,
    data_type: DataType,
}

impl Columns {
    pub(super) fn parse(value: &toml::Value) -> Result<Self> {
        let columns = table_of(value)?.iter();
        let columns = columns.map(|(name, declared)| {
            Column::parse(name, declared).with_context(|| format!("column \"{name}\""))
        });
        columns.collect::<Result<_>>().map(Self)
    }

    pub(super) fn schema(&self) -> SchemaRef {
        let fields = self.0.iter();
        let fields = fields.map(|c| Field::new(&c.name, c.data_type.clone(), true));
        Arc::new(Schema::new(fields.collect::<Vec<_>>()))
    }

    /// `schema` after the columns of `each`.
    pub(super) fn schema_after(&self, first: Vec<Field>) -> SchemaRef {
        let schema = self.schema();
        let fields = schema.fields().iter().cloned();
        let first = first.into_iter().map(Arc::new);
        Arc::new(Schema::new(first.chain(fields).collect::<Vec<_>>()))
    }

    fn read(&self, rows: &[&RawValue]) -> Result<RecordBatch> {
        let builders = self.0.iter().map(|column| Builder::new(&column.data_type));
        let builders: Result<Vec<_>, AnyError> = builders.collect();
        let mut builders = builders.map_err(|e| anyhow!(e))?;
        for row in rows {
            // Once for all the columns, as a row is read from its beginning for each one else.
            let fields = fields(row);
            if fields.is_none() && items(row).is_none() {
                bail!("a row is {}, not an object", kind(row));
            }
            for (column, builder) in self.0.iter().zip(&mut builders) {
                let value = match &fields {
                    Some(fields) => {
                        let (first, rest) = column.from.split();
                        fields.get(first).and_then(|value| find(value, rest))
                    }
                    None => column.from.find(row),
                };
                let appended = builder.append(value);
                appended.map_err(|e| anyhow!("column \"{}\" {e}", column.name))?;
            }
        }
        let arrays = builders.into_iter().map(Builder::finish).collect();
        Ok(RecordBatch::try_new(self.schema(), arrays)?)
    }
}

impl Column {
    /// `"bigint"`, or `{ type = "bigint", from = "/user/id" }`.
    fn parse(name: &str, declared: &toml::Value) -> Result<Self> {
        let (data_type, from) = match declared {
            toml::Value::String(data_type) => (data_type, None),
            toml::Value::Table(table) => {
                if let Some(key) = table
                    .keys()
                    .find(|key| !["type", "from"].contains(&&***key))
                {
                    bail!("\"{key}\" is not a setting of a column; use type and from");
                }
                let Some(toml::Value::String(data_type)) = table.get("type") else {
                    bail!("needs a type in quotes");
                };
                (data_type, table.get("from"))
            }
            other => bail!("must have a type in quotes, got {}", other.type_str()),
        };
        let data_type = column_type(data_type).map_err(|e| anyhow!(e))?;
        if data_type == DataType::Binary {
            bail!("JSON has no binary values; use text");
        }
        Ok(Self {
            name: name.to_string(),
            from: match from {
                None => Pointer::field(name),
                Some(from) => Pointer::parse("from", from.as_str().unwrap_or_default())?,
            },
            data_type,
        })
    }
}

/// The rows so far.
pub(super) struct Rows<'a> {
    folder: PrivateFolder,
    kept: Kept<'a>,
}

enum Kept<'a> {
    Typed(Box<Typed<'a>>),
    /// One row per line, and whether there are any.
    Json(BufWriter<File>, bool),
}

struct Typed<'a> {
    columns: &'a Columns,
    schema: SchemaRef,
    writer: StreamWriter<BufWriter<File>>,
    /// The values of the first columns, for a source that is read for each value of another.
    first: Vec<ScalarValue>,
}

impl Typed<'_> {
    fn write(&mut self, rows: &[&RawValue]) -> Result<()> {
        let mut batch = self.columns.read(rows)?;
        if !self.first.is_empty() {
            let first = self.first.iter();
            let first = first.map(|value| value.to_array_of_size(rows.len()));
            let mut arrays = first.collect::<Result<Vec<_>, _>>()?;
            arrays.extend(batch.columns().iter().cloned());
            batch = RecordBatch::try_new(Arc::clone(&self.schema), arrays)?;
        }
        self.writer.write(&batch).context(ON_DISK)
    }
}

impl<'a> Rows<'a> {
    /// With `first` columns, `start` says what is in them.
    pub(super) fn new(columns: Option<&'a Columns>, first: Vec<Field>) -> Result<Self> {
        let folder = PrivateFolder::new()?;
        let kept = match columns {
            Some(columns) => {
                let file = create(table_file(&folder))?;
                let schema = columns.schema_after(first);
                Kept::Typed(Box::new(Typed {
                    columns,
                    writer: StreamWriter::try_new(file, &schema)?,
                    schema,
                    first: vec![],
                }))
            }
            None => Kept::Json(create(json_file(&folder))?, false),
        };
        Ok(Self { folder, kept })
    }

    /// The rows that are added from now on have these in the first columns.
    pub(super) fn start(&mut self, values: Vec<ScalarValue>) {
        if let Kept::Typed(typed) = &mut self.kept {
            typed.first = values;
        }
    }

    pub(super) fn add(&mut self, rows: &[&RawValue]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        match &mut self.kept {
            Kept::Typed(typed) => typed.write(rows),
            Kept::Json(file, has_rows) => {
                *has_rows = true;
                for row in rows {
                    if !row.get().starts_with('{') {
                        bail!("a row is {}, not an object; set columns", kind(row));
                    }
                    writeln!(file, "{}", compact(row)).context(ON_DISK)?;
                }
                Ok(())
            }
        }
    }

    pub(super) async fn table(self) -> Result<Arc<dyn TableProvider>> {
        let folder = self.folder;
        let schema = match self.kept {
            Kept::Typed(mut typed) => {
                typed.writer.finish().context(ON_DISK)?;
                typed.writer.get_mut().flush().context(ON_DISK)?;
                typed.schema
            }
            Kept::Json(_, false) => bail!(
                "the server sent no rows, so the columns can't be told; set columns to read it \
                 also when it is empty"
            ),
            Kept::Json(mut file, true) => {
                file.flush().context(ON_DISK)?;
                let (json, table) = (json_file(&folder), table_file(&folder));
                let typed = tokio::task::spawn_blocking(move || with_types(json, table));
                typed.await.context("reading the rows")??
            }
        };
        let rows = Arc::new(OnDisk { schema, folder });
        let schema = Arc::clone(&rows.schema);
        Ok(Arc::new(StreamingTable::try_new(schema, vec![rows])?))
    }
}

const ON_DISK: &str = "writing the rows to the temporary folder";

fn json_file(folder: &PrivateFolder) -> PathBuf {
    folder.path().join("rows.json")
}

fn table_file(folder: &PrivateFolder) -> PathBuf {
    folder.path().join("rows.arrow")
}

fn create(path: PathBuf) -> Result<BufWriter<File>> {
    Ok(BufWriter::new(File::create(path).context(ON_DISK)?))
}

/// Writes the rows of the file `json` to `table`, with the types that hold all of them. The
/// errors of Arrow are left out, as they show the value.
fn with_types(json: PathBuf, table: PathBuf) -> Result<SchemaRef> {
    let open = || File::open(&json).map(BufReader::new);
    let schema = json_columns::infer(open()?);
    let schema = schema.map_err(|_| anyhow!(NOT_ALIKE))?;
    let schema = Arc::new(Schema::new(
        schema.fields().iter().map(known).collect::<Vec<_>>(),
    ));
    // A column with both texts and numbers is text.
    let rows = ReaderBuilder::new(Arc::clone(&schema)).with_coerce_primitive(true);
    let mut writer = StreamWriter::try_new(create(table)?, &schema)?;
    for batch in rows.build(open()?)? {
        writer
            .write(&batch.map_err(|_| anyhow!(NOT_ALIKE))?)
            .context(ON_DISK)?;
    }
    writer.finish().context(ON_DISK)?;
    writer.get_mut().flush().context(ON_DISK)?;
    std::fs::remove_file(json).context(ON_DISK)?;
    Ok(schema)
}

/// The field with a type also where every value is null, which Parquet can't write otherwise.
fn known(field: &FieldRef) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Null => DataType::Utf8,
        DataType::List(item) => DataType::List(known(item)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(known).collect()),
        other => other.clone(),
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

/// The table's rows, which are removed with it.
struct OnDisk {
    schema: SchemaRef,
    folder: PrivateFolder,
}

impl std::fmt::Debug for OnDisk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the rows of a web API")
    }
}

impl PartitionStream for OnDisk {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        // An open file can be read after the folder is gone.
        let batches = File::open(table_file(&self.folder))
            .map_err(DataFusionError::from)
            .and_then(|file| Ok(StreamReader::try_new(BufReader::new(file), None)?));
        let batches: Box<dyn Iterator<Item = _> + Send> = match batches {
            Ok(batches) => Box::new(batches.map(|batch| batch.map_err(DataFusionError::from))),
            Err(e) => Box::new(std::iter::once(Err(e))),
        };
        let batches = futures::stream::iter(batches);
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        ))
    }
}

/// Whole numbers whose neighbours a double can't tell apart start here.
const EXACT: f64 = 9_007_199_254_740_992.0;

/// The digits of a number, also of one in quotes, which is how careful services send them.
fn digits(value: &RawValue) -> Option<String> {
    if is_number(value) {
        return Some(value.get().to_string());
    }
    let text = text(value)?;
    let is_number = text.starts_with(|c: char| c == '-' || c.is_ascii_digit());
    is_number.then_some(text)
}

impl Value for &RawValue {
    const OWNER: &'static str = "a row";

    fn is_null(self) -> bool {
        self.get() == "null"
    }

    fn kind(self) -> &'static str {
        kind(self)
    }

    fn text(self) -> Result<Option<String>, AnyError> {
        Ok(match self.is_null() {
            true => None,
            false => Some(text(self).unwrap_or_else(|| compact(self))),
        })
    }

    fn integer(self) -> Option<i64> {
        let digits = digits(self)?;
        let is_whole = |number: &f64| number.fract() == 0.0 && number.abs() <= EXACT;
        digits.parse().ok().or_else(|| {
            let number = digits.parse().ok().filter(is_whole);
            number.map(|number| number as i64)
        })
    }

    fn double(self) -> Option<f64> {
        let digits = digits(self)?;
        let number: f64 = digits
            .parse()
            .ok()
            .filter(|number: &f64| number.is_finite())?;
        match digits.parse::<i128>() {
            Ok(whole) => (number as i128 == whole).then_some(number),
            Err(_) => Some(number),
        }
    }

    fn decimal(self, precision: u8, scale: i8) -> Option<i128> {
        parse_decimal::<Decimal128Type>(&digits(self)?, precision, scale).ok()
    }

    fn boolean(self) -> Option<bool> {
        self.get().parse().ok()
    }

    /// A text as in ISO 8601, in UTC if it doesn't say. Never a number, which could be seconds
    /// or milliseconds.
    fn micros(self) -> Option<i64> {
        let utc: Tz = "UTC".parse().ok()?;
        let at = string_to_datetime(&utc, &text(self)?).ok()?;
        Some(at.timestamp_micros())
    }

    fn binary(self) -> Option<Vec<u8>> {
        None
    }

    fn texts(self) -> Result<Option<Vec<Option<String>>>, AnyError> {
        let Some(items) = items(self) else {
            return Ok(None);
        };
        items
            .into_iter()
            .map(Value::text)
            .collect::<Result<_, _>>()
            .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;

    fn read(column: &str, value: &str) -> Option<String> {
        let mut builder = Builder::new(&column_type(column).unwrap()).unwrap();
        let value = RawValue::from_string(value.to_string()).unwrap();
        builder.append(Some(&*value)).ok()?;
        Some(array_value_to_string(&builder.finish(), 0).unwrap())
    }

    #[test]
    fn a_value_is_read_exactly_or_not_at_all() {
        for (column, value, expected) in [
            ("bigint", "9223372036854775807", Some("9223372036854775807")),
            ("bigint", "\"42\"", Some("42")),
            ("bigint", "3.0", Some("3")),
            ("bigint", "3.5", None),
            ("bigint", "9223372036854775808", None),
            ("bigint", "\"\"", None),
            ("bigint", "true", None),
            ("double", "0.1", Some("0.1")),
            ("double", "9007199254740993", None),
            ("double", "1e999", None),
            ("double", "\"NaN\"", None),
            (
                "decimal(20, 2)",
                "123456789012345678.91",
                Some("123456789012345678.91"),
            ),
            ("decimal(20, 2)", "\"-0.5\"", Some("-0.50")),
            ("decimal(5, 2)", "1000", None),
            ("boolean", "false", Some("false")),
            ("boolean", "\"false\"", None),
            ("boolean", "0", None),
            (
                "timestamp",
                "\"2026-01-05T10:00:00+02:00\"",
                Some("2026-01-05T08:00:00Z"),
            ),
            ("timestamp", "\"9999-12-31\"", Some("9999-12-31T00:00:00Z")),
            ("timestamp", "1767607200", None),
            ("timestamp", "\"1767607200\"", None),
            ("date", "\"2026-01-05\"", Some("2026-01-05")),
            ("date", "\"2026-01-05T10:00:00Z\"", None),
            (
                "text",
                "{\"b\": 1.10, \"a\": \"x y\"}",
                Some("{\"b\":1.10,\"a\":\"x y\"}"),
            ),
            ("text", "\"a\\nb\"", Some("a\nb")),
            ("text", "12345678901234567890", Some("12345678901234567890")),
            (
                "text[]",
                "[\"a\", 1, {\"b\": 2}]",
                Some("[a, 1, {\"b\":2}]"),
            ),
            ("text[]", "\"a\"", None),
        ] {
            assert_eq!(
                read(column, value).as_deref(),
                expected,
                "{value} as {column}"
            );
        }
    }
}
