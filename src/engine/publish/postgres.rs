//! Writes a model's rows into a Postgres table pqflow created. Everything,
//! the check that the table is pqflow's included, happens in one transaction:
//! readers see the old rows until it commits, and a failure leaves them.
//!
//! Postgres casts every value from text: a column travels as one `text[]` parameter.

use super::Written;
use crate::database::postgres;
use crate::database::table::LibraryError;
use crate::project::config::{Publish, MAX_NAME};
use crate::project::dag::Model;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::prelude::DataFrame;
use std::future::poll_fn;

struct Column {
    name: String,
    /// As `format_type` prints it, to compare with an existing table.
    declared: String,
    /// What the values are cast to before they are printed.
    arrow: DataType,
}

impl Column {
    /// The value of the text column `from`.
    fn value(&self, from: &str) -> String {
        match self.arrow {
            // Arrow prints bytes as bare hex.
            DataType::Binary => format!("decode({from}, 'hex')"),
            _ => format!("{from}::{}", self.declared),
        }
    }
}

pub(super) async fn write_rows(
    model: &Model,
    publish: &Publish,
    all: DataFrame,
    changed: Option<DataFrame>,
) -> anyhow::Result<Written> {
    write(model, publish, all, changed)
        .await
        .map_err(|e| anyhow::anyhow!(publish.connection.explain(&message(e.as_ref()))))
}

/// The error with its causes: the library's own text is often only `db error`.
fn message(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        let inner = error.to_string();
        if !text.contains(&inner) {
            text = format!("{text}: {inner}");
        }
        cause = error.source();
    }
    text
}

async fn write(
    model: &Model,
    publish: &Publish,
    all: DataFrame,
    changed: Option<DataFrame>,
) -> Result<Written, LibraryError> {
    let keys = &model.unique_key;
    let columns = columns(all.schema().inner())?;
    let (schema, table) = publish.schema_and_table();
    let target = format!("{}.{}", quote(schema), quote(table));
    let mark = mark(&model.name);

    let pool = postgres::connect(&publish.connection).await?;
    let mut connection = pool.connect_direct().await?;
    // Dropping it unfinished rolls back.
    let tx = connection.client_mut()?.transaction().await?;

    let comment = format!(
        "SELECT obj_description(c.oid, 'pg_class') FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = '{schema}' AND c.relname = '{table}'"
    );
    let exists = match tx.query(&comment, &[]).await?.first() {
        None => false,
        Some(row) => {
            check_mark(row.try_get(0)?, &mark)?;
            true
        }
    };
    if exists {
        // Keeps other writers out, not readers. The mark is read again, since
        // the table may have been replaced before the lock was granted.
        tx.batch_execute(&format!("LOCK TABLE {target} IN SHARE ROW EXCLUSIVE MODE"))
            .await?;
        let rows = tx.query(&comment, &[]).await?;
        let row = rows.first().ok_or("the table was dropped meanwhile")?;
        check_mark(row.try_get(0)?, &mark)?;

        let mut existing = Vec::new();
        for row in tx.query(&postgres::columns_sql(schema, table), &[]).await? {
            existing.push((row.try_get(0)?, row.try_get(1)?));
        }
        let mut key: Vec<String> = Vec::new();
        let key_sql = format!(
            "SELECT a.attname::text FROM pg_catalog.pg_index i \
             JOIN pg_catalog.pg_attribute a \
             ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
             WHERE i.indisprimary AND i.indrelid = '{target}'::regclass"
        );
        for row in tx.query(&key_sql, &[]).await? {
            key.push(row.try_get(0)?);
        }
        check_key(key, keys)?;
        for column in added(&columns, &existing)? {
            tx.batch_execute(&format!(
                "ALTER TABLE {target} ADD COLUMN {} {}",
                quote(&column.name),
                column.declared
            ))
            .await?;
        }
    } else {
        tx.batch_execute(&create(&target, &columns, keys, &mark))
            .await?;
    }

    let (rows, replaced) = match changed {
        Some(changed) if exists => (changed, false),
        _ => (all, true),
    };
    if exists && replaced {
        tx.batch_execute(&format!("DELETE FROM {target}")).await?;
    }
    let insert = tx.prepare(&insert(&target, &columns, keys)).await?;
    let mut written = 0;
    let mut batches = rows.execute_stream().await?;
    while let Some(batch) = poll_fn(|cx| batches.as_mut().poll_next(cx)).await {
        let batch = batch?;
        if batch.num_rows() > 0 {
            written += tx.execute_raw(&insert, texts(&columns, &batch)?).await?;
        }
    }
    tx.commit().await?;
    Ok(Written {
        rows: written,
        replaced,
    })
}

/// The comment that says a table is pqflow's, and whose.
fn mark(model: &str) -> String {
    format!("Created by pqflow for model {model}; its rows are replaced by every publish")
}

fn check_mark(found: Option<String>, mark: &str) -> Result<(), String> {
    match found {
        Some(comment) if comment == mark => Ok(()),
        Some(comment) if comment.starts_with("Created by pqflow for model ") => Err(format!(
            "the table belongs to another model (its comment is \"{comment}\"); nothing was \
             changed. Publish to another table, or drop this one yourself"
        )),
        _ => Err(
            "the table exists but was not created by pqflow, which only writes to its own \
             tables; nothing was changed. Publish to another table, or drop this one yourself"
                .into(),
        ),
    }
}

fn check_key(mut found: Vec<String>, unique_key: &[String]) -> Result<(), String> {
    let mut wanted = unique_key.to_vec();
    found.sort();
    wanted.sort();
    if found == wanted {
        return Ok(());
    }
    let list = |keys: Vec<String>| match keys.is_empty() {
        true => "none".to_string(),
        false => keys.join(", "),
    };
    Err(format!(
        "the table's primary key ({}) is not the model's unique_key ({}); drop the table \
         yourself and the next run creates it again",
        list(found),
        list(wanted)
    ))
}

/// The model's columns the table does not have. A removed or retyped column fails.
fn added<'a>(
    columns: &'a [Column],
    existing: &[(String, String)],
) -> Result<Vec<&'a Column>, String> {
    let recreate = "drop the table yourself and the next run creates it again";
    for (name, declared) in existing {
        match columns.iter().find(|c| c.name == *name) {
            None => {
                return Err(format!(
                    "the table has a column '{name}' that the model no longer has; {recreate}"
                ))
            }
            Some(column) if column.declared != *declared => {
                return Err(format!(
                    "column '{name}' is {declared} in the table but {} in the model; {recreate}",
                    column.declared
                ))
            }
            Some(_) => {}
        }
    }
    Ok(columns
        .iter()
        .filter(|c| existing.iter().all(|(name, _)| *name != c.name))
        .collect())
}

fn create(target: &str, columns: &[Column], keys: &[String], mark: &str) -> String {
    let mut parts: Vec<String> = columns
        .iter()
        .map(|c| format!("{} {}", quote(&c.name), c.declared))
        .collect();
    if !keys.is_empty() {
        parts.push(format!("PRIMARY KEY ({})", quoted(keys.iter())));
    }
    format!(
        "SET LOCAL standard_conforming_strings = on; CREATE TABLE {target} ({}); \
         COMMENT ON TABLE {target} IS '{}'",
        parts.join(", "),
        mark.replace('\'', "''")
    )
}

/// Takes one text array per column, so values are only ever parameters.
fn insert(target: &str, columns: &[Column], keys: &[String]) -> String {
    let from = |i: usize| format!("c{i}");
    let numbered = || columns.iter().enumerate();
    let list = |items: Vec<String>| items.join(", ");
    let mut sql = format!(
        "INSERT INTO {target} ({}) SELECT {} FROM unnest({}) AS r({})",
        quoted(columns.iter().map(|c| &c.name)),
        list(numbered().map(|(i, c)| c.value(&from(i))).collect()),
        list(
            numbered()
                .map(|(i, _)| format!("${}::text[]", i + 1))
                .collect()
        ),
        list(numbered().map(|(i, _)| from(i)).collect()),
    );
    if !keys.is_empty() {
        let set: Vec<String> = columns
            .iter()
            .filter(|c| !keys.contains(&c.name))
            .map(|c| format!("{0} = EXCLUDED.{0}", quote(&c.name)))
            .collect();
        let action = match set.is_empty() {
            true => "NOTHING".to_string(),
            false => format!("UPDATE SET {}", set.join(", ")),
        };
        sql.push_str(&format!(
            " ON CONFLICT ({}) DO {action}",
            quoted(keys.iter())
        ));
    }
    sql
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn quoted<'a>(names: impl Iterator<Item = &'a String>) -> String {
    names.map(|n| quote(n)).collect::<Vec<_>>().join(", ")
}

fn columns(schema: &SchemaRef) -> Result<Vec<Column>, String> {
    schema
        .fields()
        .iter()
        .map(|field| {
            let name = field.name().clone();
            if name.len() > MAX_NAME {
                return Err(format!(
                    "column '{name}' has a name longer than the {MAX_NAME} characters Postgres \
                     allows"
                ));
            }
            let (declared, arrow) = postgres_type(field.data_type()).ok_or_else(|| {
                format!(
                    "column '{name}' has the type {}, which has no Postgres counterpart; cast it \
                     in the model's SQL",
                    field.data_type()
                )
            })?;
            Ok(Column {
                name,
                declared,
                arrow,
            })
        })
        .collect()
}

/// The Postgres type of a column, and the Arrow type whose text it reads.
fn postgres_type(data_type: &DataType) -> Option<(String, DataType)> {
    // Postgres keeps microseconds.
    let micros =
        |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into));
    let (declared, arrow) = match data_type {
        DataType::Boolean => ("boolean", DataType::Boolean),
        DataType::Int8 | DataType::UInt8 | DataType::Int16 => ("smallint", DataType::Int16),
        DataType::UInt16 | DataType::Int32 => ("integer", DataType::Int32),
        DataType::UInt32 | DataType::Int64 => ("bigint", DataType::Int64),
        DataType::UInt64 => ("numeric(20,0)", DataType::UInt64),
        DataType::Float16 | DataType::Float32 => ("real", DataType::Float32),
        DataType::Float64 => ("double precision", DataType::Float64),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
            ("text", DataType::Utf8)
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => ("bytea", DataType::Binary),
        DataType::Date32 | DataType::Date64 => ("date", DataType::Date32),
        DataType::Timestamp(_, None) => ("timestamp without time zone", micros(None)),
        DataType::Timestamp(_, Some(_)) => ("timestamp with time zone", micros(Some("UTC"))),
        DataType::Time32(_) | DataType::Time64(_) => (
            "time without time zone",
            DataType::Time64(TimeUnit::Microsecond),
        ),
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s)
            if *s >= 0 =>
        {
            return Some((format!("numeric({p},{s})"), data_type.clone()))
        }
        DataType::Dictionary(_, value) => return postgres_type(value),
        _ => return None,
    };
    Some((declared.to_string(), arrow))
}

/// The batch as one array of texts per column, NULL as `None`.
fn texts(
    columns: &[Column],
    batch: &RecordBatch,
) -> Result<Vec<Vec<Option<String>>>, LibraryError> {
    let options = FormatOptions::default();
    columns
        .iter()
        .zip(batch.columns())
        .map(|(column, array)| {
            let array: ArrayRef = cast(array, &column.arrow)?;
            let format = ArrayFormatter::try_new(&array, &options)?;
            (0..array.len())
                .map(|row| {
                    (!array.is_null(row))
                        .then(|| format.value(row).try_to_string())
                        .transpose()
                        .map_err(Into::into)
                })
                .collect()
        })
        .collect()
}
