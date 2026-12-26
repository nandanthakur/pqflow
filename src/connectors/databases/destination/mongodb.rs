//! Publishing to MongoDB: a document per row, with the columns as its fields.

use super::WritableType;
use crate::connectors::databases::{mongodb, DatabaseAt};

pub(super) const TYPE: WritableType = WritableType {
    kind: &mongodb::TYPE,
    // With the database's name and the second collection's, below the 255 bytes MongoDB allows.
    max_name: 128,
    target,
    alone: false,
    #[cfg(feature = "mongodb")]
    write: Some(|to, rows| {
        Box::pin(crate::connectors::databases::shared::swap::write_rows::<
            write::Mongo,
        >(to, rows))
    }),
    #[cfg(not(feature = "mongodb"))]
    write: None,
};

/// The hosts and the database of the URL, without its login and options.
fn target(at: &DatabaseAt, collection: &str) -> String {
    let url = connection(at);
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let rest = rest.split_once('?').map_or(rest, |(rest, _)| rest);
    let (servers, database) = rest.split_once('/').unwrap_or((rest, ""));
    let hosts = servers.split_once('@').map_or(servers, |(_, hosts)| hosts);
    let hosts = hosts.to_ascii_lowercase();
    format!("mongodb {hosts:?} {database:?} {collection:?}")
}

fn connection(at: &DatabaseAt) -> &str {
    match at {
        DatabaseAt::Raw(connection) => &connection.0,
        _ => unreachable!("MongoDB reads its own URL"),
    }
}

/// `renameCollection` puts the second collection in place. A collection has no comment, so the
/// mark is the description of a schema that takes any document; Compass shows it.
#[cfg(feature = "mongodb")]
mod write {
    use super::connection;
    use crate::connectors::databases::destination::DatabaseTable;
    use crate::connectors::databases::mongodb::{connect, explained, Login};
    use crate::connectors::databases::shared::replace::{
        next_batch, strict_cast, Column, LibraryError, Result,
    };
    use crate::connectors::databases::shared::swap::Swapper;
    use datafusion::arrow::array::{Array, ArrayRef, AsArray};
    use datafusion::arrow::datatypes::{
        DataType, Decimal128Type, Decimal256Type, Float64Type, Int32Type, Int64Type, TimeUnit,
        TimestampMillisecondType,
    };
    use datafusion::execution::SendableRecordBatchStream;
    use mongodb::bson::spec::BinarySubtype;
    use mongodb::bson::{doc, Binary, Bson, DateTime, Decimal128, Document};
    use mongodb::error::{Error, ErrorKind, WriteFailure};
    use mongodb::{Client, Database};

    /// The unique index on a model's `unique_key`.
    const KEY_INDEX: &str = "pqflow_key";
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
        async fn connect(to: &DatabaseTable) -> Result<Self> {
            let url = connection(&to.at);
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

        fn clean(to: &DatabaseTable, error: &str) -> String {
            Login::written(connection(&to.at)).clean(error)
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
                let mut documents = vec![Document::new(); batch.num_rows()];
                for (column, array) in columns.iter().zip(batch.columns()) {
                    let values = strict_cast(array, &column.arrow).and_then(|a| values(&a));
                    let values = values.map_err(|e| format!("column '{}': {e}", column.name))?;
                    for (document, value) in documents.iter_mut().zip(values) {
                        document.insert(column.name.as_str(), value);
                    }
                }
                written += documents.len() as u64;
                collection.insert_many(documents).await.map_err(failed)?;
            }
            // After the rows, which makes them faster to build.
            let mut indexes = std::mem::take(&mut self.indexes);
            if !keys.is_empty() {
                let key: Document = keys.iter().map(|k| (k.clone(), Bson::Int32(1))).collect();
                indexes.push(doc! { "name": KEY_INDEX, "key": key, "unique": true });
            }
            if !indexes.is_empty() {
                self.run(doc! { "createIndexes": second, "indexes": indexes })
                    .await?;
            }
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
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::UInt8
            | DataType::UInt16 => DataType::Int32,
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
            DataType::Float64 => {
                Box::new(|i| Ok(array.as_primitive::<Float64Type>().value(i).into()))
            }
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
}
