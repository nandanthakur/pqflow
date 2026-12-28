//! Publishing to MongoDB: a document per row, with the columns as its fields.
//!
//! `renameCollection` puts the second collection in place. A collection has no comment, so the
//! mark is the description of a schema that takes any document; Compass shows it.

use crate::connectors::databases::destination::DatabaseTable;
use crate::connectors::databases::mongodb::{connect, explained, Login};
use crate::connectors::databases::shared::replace::{
    key_columns, next_batch, strict_cast, Column, LibraryError, Result,
};
use crate::connectors::databases::shared::swap::{Changes, Swapper};
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Decimal256Type, Float64Type, Int32Type, Int64Type, TimeUnit,
    TimestampMillisecondType,
};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::prelude::ident;
use mongodb::bson::spec::BinarySubtype;
use mongodb::bson::{doc, Binary, Bson, DateTime, Decimal128, Document};
use mongodb::error::{Error, ErrorKind, WriteFailure};
use mongodb::{Client, Database};

/// The unique index on a model's `unique_key`.
const KEY_INDEX: &str = "pqflow_key";
/// Fewer than the server takes in one command.
const DELETES: usize = 1000;
/// The server's code for a user who may not do this.
const UNAUTHORIZED: i32 = 13;

pub(crate) struct Mongo {
    client: Client,
    database: Database,
    collection: String,
    /// Those of the collection that this publish replaces.
    indexes: Vec<Document>,
}

impl Mongo {
    async fn run(&self, command: Document) -> Result<Document> {
        self.database.run_command(command).await.map_err(failed)
    }

    /// The second collection is on one shard, and MongoDB would put it in the place of one that
    /// is spread over several.
    async fn check_not_sharded(&self) -> Result<()> {
        let found = self.run(doc! { "collStats": &self.collection }).await?;
        if found.get_bool("sharded").unwrap_or_default() {
            return Err(
                "the collection is sharded, and a publish would undo that; nothing was \
                 changed. Publish to one that is not sharded"
                    .into(),
            );
        }
        Ok(())
    }

    /// Fail if the documents have other fields than the rows: those that are copied would lack a
    /// new column, or keep one that is gone. All have the same, so one shows it.
    async fn check_same_fields(&self, columns: &[Column]) -> Result<()> {
        let collection = self.database.collection::<Document>(&self.collection);
        let Some(found) = collection.find_one(doc! {}).await.map_err(failed)? else {
            return Ok(());
        };
        let mut found: Vec<&str> = found.keys().map(String::as_str).collect();
        let mut wanted: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
        if !wanted.contains(&"_id") {
            wanted.push("_id");
        }
        found.sort_unstable();
        wanted.sort_unstable();
        match found == wanted {
            true => Ok(()),
            false => Err("the documents have other fields than the model".into()),
        }
    }

    /// Delete the documents of `collection` with the `keys` of `rows`, and return how many keys.
    async fn delete_keys(
        &self,
        collection: &str,
        keys: &[Column],
        mut rows: SendableRecordBatchStream,
    ) -> Result<u64> {
        let mut count = 0;
        while let Some(batch) = next_batch(&mut rows).await? {
            count += batch.num_rows() as u64;
            for found in documents(keys, batch.columns())?.chunks(DELETES) {
                let deletes: Vec<Document> = found
                    .iter()
                    .map(|key| doc! { "q": key.clone(), "limit": 0 })
                    .collect();
                let answer = self
                    .run(doc! { "delete": collection, "deletes": deletes })
                    .await?;
                // A command that fails for some of its deletes is not an error.
                if answer.contains_key("writeErrors") || answer.contains_key("writeConcernError") {
                    return Err("some of the documents could not be deleted".into());
                }
            }
        }
        Ok(count)
    }

    /// The indexes of the collection, but for those that pqflow makes again.
    async fn users_indexes(&self) -> Result<Vec<Document>> {
        let found = self.run(doc! { "listIndexes": &self.collection }).await?;
        // All of them: a collection has at most 64.
        let found = found.get_document("cursor")?.get_array("firstBatch")?;
        Ok(found
            .iter()
            .filter_map(Bson::as_document)
            .filter(|index| {
                let name = index.get_str("name").unwrap_or_default();
                !["_id_", KEY_INDEX].contains(&name)
            })
            .cloned()
            .collect())
    }
}

impl Swapper for Mongo {
    type Of = super::Mongodb;

    async fn connect(to: &DatabaseTable<Self::Of>) -> Result<Self> {
        let url = &to.at.0;
        let mut login = Login::written(url);
        let (client, database) = connect(url, &mut login)
            .await
            .map_err(|e| login.clean(&e.to_string()))?;
        Ok(Self {
            database: client.database(&database),
            client,
            collection: to.table.clone(),
            indexes: Vec::new(),
        })
    }

    fn clean(to: &DatabaseTable<Self::Of>, error: &str) -> String {
        Login::written(&to.at.0).clean(error)
    }

    fn table(&self) -> &str {
        &self.collection
    }

    fn column_type(data_type: &DataType, _: bool) -> Option<(String, DataType)> {
        Some((String::new(), value_type(data_type)?))
    }

    async fn marks(&mut self, prefix: &str) -> Result<Vec<(String, Option<String>)>> {
        let pattern = format!("^{}", prefix.replace('.', "\\."));
        let mut found = self
            .database
            .list_collections()
            .filter(doc! { "name": { "$regex": pattern } })
            .await
            .map_err(failed)?;
        let mut marks = Vec::new();
        while found.advance().await.map_err(failed)? {
            let found = found.deserialize_current().map_err(failed)?;
            let mark = found.options.validator.as_ref().and_then(|validator| {
                let schema = validator.get_document("$jsonSchema").ok()?;
                schema.get_str("description").ok().map(str::to_string)
            });
            marks.push((found.name, mark));
        }
        Ok(marks)
    }

    async fn create(
        &mut self,
        second: &str,
        columns: &[Column],
        _: &[String],
        mark: &str,
        replaces: bool,
    ) -> Result<()> {
        let unfit = |c: &&Column| c.name.starts_with('$') || c.name.contains(['.', '\0']);
        if let Some(column) = columns.iter().find(unfit) {
            return Err(format!(
                "column '{}' can't be a field, whose name has no '.' and doesn't start with \
                 '$'; rename it in the model's SQL",
                column.name
            )
            .into());
        }
        if replaces {
            self.check_not_sharded().await?;
            self.indexes = self.users_indexes().await?;
        }
        let schema = doc! { "$jsonSchema": { "description": mark } };
        self.run(doc! { "create": second, "validator": schema })
            .await?;
        Ok(())
    }

    async fn insert(
        &mut self,
        second: &str,
        columns: &[Column],
        keys: &[String],
        mut rows: SendableRecordBatchStream,
    ) -> Result<u64> {
        let collection = self.database.collection::<Document>(second);
        let mut written = 0;
        while let Some(batch) = next_batch(&mut rows).await? {
            let documents = documents(columns, batch.columns())?;
            written += documents.len() as u64;
            collection.insert_many(documents).await.map_err(failed)?;
        }
        // After the rows, which makes them faster to build.
        let mut indexes = std::mem::take(&mut self.indexes);
        if !keys.is_empty() {
            indexes.push(key_index(keys));
        }
        if !indexes.is_empty() {
            self.run(doc! { "createIndexes": second, "indexes": indexes })
                .await?;
        }
        Ok(written)
    }

    async fn update(
        &mut self,
        second: &str,
        columns: &[Column],
        keys: &[String],
        _: &str,
        changes: Changes,
    ) -> Result<u64> {
        let Changes { newer, deleted } = changes;
        self.check_same_fields(columns).await?;
        let merge = doc! { "$merge": { "into": second, "whenMatched": "fail" } };
        self.run(doc! { "aggregate": &self.collection, "pipeline": [merge], "cursor": {} })
            .await?;
        let mut written = 0;
        if !keys.is_empty() {
            // First, as each delete looks for a key. `insert` finds it there.
            self.run(doc! { "createIndexes": second, "indexes": [key_index(keys)] })
                .await?;
            let key_columns = key_columns(columns, keys);
            let gone = newer.clone().select(keys.iter().map(ident))?;
            let gone = gone.execute_stream().await?;
            self.delete_keys(second, &key_columns, gone).await?;
            if let Some(deleted) = deleted {
                let deleted = deleted.execute_stream().await?;
                written += self.delete_keys(second, &key_columns, deleted).await?;
            }
        }
        let stream = newer.execute_stream().await?;
        written += self.insert(second, columns, keys, stream).await?;
        Ok(written)
    }

    async fn swap(&mut self, second: &str, replaces: bool) -> Result<()> {
        let name = |collection: &str| format!("{}.{collection}", self.database.name());
        let rename = doc! {
            "renameCollection": name(second),
            "to": name(&self.collection),
            "dropTarget": replaces,
        };
        let admin = self.client.database("admin");
        admin.run_command(rename).await.map_err(failed)?;
        Ok(())
    }

    async fn drop(&mut self, collection: &str) -> Result<()> {
        let collection = self.database.collection::<Document>(collection);
        collection.drop().await.map_err(failed)
    }
}

fn key_index(keys: &[String]) -> Document {
    let key: Document = keys.iter().map(|k| (k.clone(), Bson::Int32(1))).collect();
    doc! { "name": KEY_INDEX, "key": key, "unique": true }
}

/// A document for each row.
fn documents(columns: &[Column], arrays: &[ArrayRef]) -> Result<Vec<Document>> {
    let rows = arrays.first().map_or(0, |array| array.len());
    let mut documents = vec![Document::new(); rows];
    for (column, array) in columns.iter().zip(arrays) {
        let values = strict_cast(array, &column.arrow).and_then(|a| values(&a));
        let values = values.map_err(|e| format!("column '{}': {e}", column.name))?;
        for (document, value) in documents.iter_mut().zip(values) {
            document.insert(column.name.as_str(), value);
        }
    }
    Ok(documents)
}

fn failed(error: Error) -> LibraryError {
    match error.kind.as_ref() {
        ErrorKind::Command(e) if e.code == UNAUTHORIZED => {
            "this user may not write to the database; it needs the role readWrite".into()
        }
        ErrorKind::InsertMany(e) => match e.write_errors.iter().flatten().next() {
            Some(e) => e.message.clone().into(),
            None => explained(error),
        },
        ErrorKind::Write(WriteFailure::WriteError(e)) => e.message.clone().into(),
        _ => explained(error),
    }
}

/// The type whose values `values` turns into fields.
fn value_type(data_type: &DataType) -> Option<DataType> {
    let millis =
        |zone: Option<&str>| DataType::Timestamp(TimeUnit::Millisecond, zone.map(Into::into));
    Some(match data_type {
        DataType::Boolean => DataType::Boolean,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 => {
            DataType::Int32
        }
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => DataType::Int64,
        t if t.is_floating() => DataType::Float64,
        // MongoDB has no type for a time of day.
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Null
        | DataType::Time32(_)
        | DataType::Time64(_) => DataType::Utf8,
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => DataType::Binary,
        // MongoDB's only date is an instant.
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None) => millis(None),
        DataType::Timestamp(_, Some(_)) => millis(Some("UTC")),
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
            DataType::Decimal128(*p, *s)
        }
        DataType::Decimal256(p, s) => DataType::Decimal256(*p, *s),
        DataType::Dictionary(_, value) => return value_type(value),
        _ => return None,
    })
}

/// A column's values, of a type that `value_type` gives.
fn values(array: &ArrayRef) -> Result<Vec<Bson>> {
    let value: Box<dyn Fn(usize) -> Result<Bson> + '_> = match array.data_type() {
        DataType::Boolean => Box::new(|i| Ok(array.as_boolean().value(i).into())),
        DataType::Int32 => Box::new(|i| Ok(array.as_primitive::<Int32Type>().value(i).into())),
        DataType::Int64 => Box::new(|i| Ok(array.as_primitive::<Int64Type>().value(i).into())),
        DataType::Float64 => Box::new(|i| Ok(array.as_primitive::<Float64Type>().value(i).into())),
        DataType::Utf8 => Box::new(|i| Ok(array.as_string::<i32>().value(i).into())),
        DataType::Binary => Box::new(|i| {
            Ok(Bson::Binary(Binary {
                subtype: BinarySubtype::Generic,
                bytes: array.as_binary::<i32>().value(i).to_vec(),
            }))
        }),
        DataType::Timestamp(..) => Box::new(|i| {
            let millis = array.as_primitive::<TimestampMillisecondType>().value(i);
            Ok(DateTime::from_millis(millis).into())
        }),
        DataType::Decimal128(..) => {
            Box::new(|i| decimal(&array.as_primitive::<Decimal128Type>().value_as_string(i)))
        }
        DataType::Decimal256(..) => {
            Box::new(|i| decimal(&array.as_primitive::<Decimal256Type>().value_as_string(i)))
        }
        other => return Err(format!("no field can be {other}").into()),
    };
    (0..array.len())
        .map(|i| match array.is_null(i) {
            true => Ok(Bson::Null),
            false => value(i),
        })
        .collect()
}

fn decimal(text: &str) -> Result<Bson> {
    let number: Decimal128 = text.parse().map_err(|_| {
        format!("{text} has more than the 34 digits that a decimal of MongoDB holds")
    })?;
    Ok(number.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_decimal_is_exact_or_an_error() {
        for (text, printed) in [
            ("0.00", "0.00"),
            ("-1234.50", "-1234.50"),
            (
                "1234567890123456789012345678901234",
                "1234567890123456789012345678901234",
            ),
            ("0.00000000000000000000000000000000000001", "1E-38"),
            // Only the zeros are more than 34 digits.
            (
                "12345678901234567890123456789012340.00",
                "1.234567890123456789012345678901234E+34",
            ),
        ] {
            assert_eq!(decimal(text).unwrap().to_string(), printed);
        }
        let e = decimal("12345678901234567890123456789012345.6").unwrap_err();
        assert!(e.to_string().contains("34 digits"), "{e}");
    }
}
