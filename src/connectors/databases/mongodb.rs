//! MongoDB: the connection, finding a collection's columns, and the queries. The client is
//! MongoDB's own, because the reader in `datafusion-table-providers` turns a value that
//! doesn't fit its column into NULL and gives a date without a time another type.
//!
//! Documents have no declared columns. Unless the source declares them, they are the fields of
//! a sample: the documents at both ends of the `_id` index, since a new field is in the newest
//! ones. `values` has the types and how each value is read.

use super::{DatabaseType, Form};
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use std::sync::Arc;

#[cfg(feature = "mongodb")]
mod values;

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "mongodb",
    title: "MongoDB",
    form: Form::Documents {
        schemes: &["mongodb", "mongodb+srv"],
        check,
        column_type,
        #[cfg(feature = "mongodb")]
        open: Some(|source, table, connection, columns| {
            Box::pin(read::open(source, TYPE.name, table, connection, columns))
        }),
        #[cfg(not(feature = "mongodb"))]
        open: None,
    },
};

/// The types a source may declare for a column, as messages list them.
pub(super) const COLUMN_TYPES: &str =
    "text, bigint, double, decimal, decimal(p, s), boolean, timestamp, date, binary or text[]";

/// Digits of a `decimal` without any, which is also how a sampled decimal is read.
const BARE_DECIMAL: (u8, i8) = (38, 20);

/// Reads the shape of the URL; the client reads the options. The error never quotes it.
fn check(connection: &str) -> Result<(), String> {
    let shape = "connection must look like mongodb://user:password@host:27017/database; \
                 percent-encode special characters in the user and password";
    let (scheme, rest) = connection.split_once("://").ok_or(shape)?;
    if !["mongodb", "mongodb+srv"].contains(&scheme) {
        return Err(shape.into());
    }
    let rest = rest.split_once('?').map_or(rest, |(rest, _)| rest);
    let (servers, database) = rest.split_once('/').ok_or(shape)?;
    let hosts = match servers.split_once('@') {
        Some((login, hosts)) if !login.is_empty() => hosts,
        Some(_) => return Err(shape.into()),
        None => servers,
    };
    // A raw `/`, `?`, `#` or `@` in the password would end the wrong part.
    let misplaced = |text: &str| text.is_empty() || text.contains(['/', '@', '#', '\0']);
    if misplaced(hosts) || misplaced(database) {
        return Err(shape.into());
    }
    Ok(())
}

fn column_type(text: &str) -> Result<DataType, String> {
    let name: String = text.to_ascii_lowercase().split_whitespace().collect();
    let digits = || {
        let digits = name.strip_prefix("decimal(")?.strip_suffix(')')?;
        let (precision, scale) = digits.split_once(',').unwrap_or((digits, "0"));
        let (precision, scale) = (precision.parse().ok()?, scale.parse().ok()?);
        let fits = (1..=38).contains(&precision) && (0..=precision as i8).contains(&scale);
        fits.then_some(DataType::Decimal128(precision, scale))
    };
    Ok(match name.as_str() {
        "text" => DataType::Utf8,
        "bigint" => DataType::Int64,
        "double" => DataType::Float64,
        "decimal" => DataType::Decimal128(BARE_DECIMAL.0, BARE_DECIMAL.1),
        "boolean" => DataType::Boolean,
        // A date is an instant, like a `timestamptz` of Postgres.
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        "date" => DataType::Date32,
        "binary" => DataType::Binary,
        "text[]" => DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
        _ => digits().ok_or(format!("\"{text}\" is not a type; use {COLUMN_TYPES}"))?,
    })
}

#[cfg(feature = "mongodb")]
pub(crate) use read::{connect, explained, Login};

#[cfg(feature = "mongodb")]
mod read {
    use super::values::{self, Builder};
    use crate::connectors::databases::shared::connection::without_login;
    use crate::connectors::databases::shared::scan::{self, failure, Filters, LibraryError};
    use crate::connectors::databases::RawConnection;
    use datafusion::arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::catalog::TableProvider;
    use datafusion::common::ScalarValue;
    use datafusion::error::Result;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_plan::stream::RecordBatchReceiverStream;
    use datafusion::physical_plan::streaming::PartitionStream;
    use datafusion::prelude::Expr;
    use mongodb::action::Action;
    use mongodb::bson::{doc, Bson, Document, RawDocumentBuf};
    use mongodb::error::{Error, ErrorKind};
    use mongodb::options::{ClientOptions, Tls, TlsOptions};
    use mongodb::{Client, Collection, Cursor};
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    /// How many documents of each end of a collection are sampled.
    const SAMPLE: i64 = 500;
    /// Instead of the client's 30 seconds, which a wrong host name would take to fail.
    const FIND_SERVER_TIMEOUT: Duration = Duration::from_secs(10);
    const BATCH_ROWS: usize = 8192;
    /// Documents can be 16 MiB each, so a batch also ends at this size.
    const BATCH_BYTES: usize = 32 * 1024 * 1024;

    /// The server's codes for a user who may not do this, and for a failed login.
    const UNAUTHORIZED: i32 = 13;
    const AUTHENTICATION_FAILED: i32 = 18;

    type Answer<T> = std::result::Result<T, LibraryError>;

    pub(super) async fn open(
        source: &str,
        kind: &str,
        name: &str,
        connection: &RawConnection,
        declared: &[(String, DataType)],
    ) -> Result<Arc<dyn TableProvider>> {
        let label = scan::label(source, kind, name);
        let mut login = Login::written(&connection.0);
        let opened = async {
            let (client, database) = connect(&connection.0, &mut login).await?;
            let database = client.database(&database);
            // The server gives no error for a collection that doesn't exist.
            let found = database
                .run_command(doc! {
                    "listCollections": 1,
                    "filter": { "name": name },
                    "nameOnly": true,
                    "authorizedCollections": true,
                })
                .await
                .map_err(explained)?;
            let found = found.get_document("cursor")?.get_array("firstBatch")?;
            let Some(Bson::Document(found)) = found.first() else {
                return Err("table not found, or this user may not see it".into());
            };
            let collection = database.collection(name);
            let columns = match declared {
                [] => {
                    let has_id_index = found.get_str("type").is_ok_and(|t| t == "collection");
                    sampled(&collection, has_id_index).await?
                }
                declared => declared.to_vec(),
            };
            Ok((collection, columns))
        }
        .await;
        let (collection, columns) =
            opened.map_err(|e: LibraryError| failure(&label, &login.clean(&e.to_string())))?;
        let fields = columns
            .into_iter()
            .map(|(name, data_type)| Field::new(name, data_type, true));
        Ok(scan::provider(Documents {
            collection,
            schema: Arc::new(Schema::new(fields.collect::<Vec<_>>())),
            login,
            label,
        }))
    }

    /// What no error may show.
    #[derive(Clone, Default)]
    pub(crate) struct Login {
        user: String,
        /// As written in the URL and as it is.
        passwords: Vec<String>,
    }

    impl Login {
        pub(crate) fn written(connection: &str) -> Self {
            let login = connection
                .split_once("://")
                .and_then(|(_, rest)| rest.split_once('@'))
                .map_or("", |(login, _)| login);
            let (user, password) = login.split_once(':').unwrap_or((login, ""));
            Self {
                user: user.to_string(),
                passwords: vec![password.to_string()],
            }
        }

        pub(crate) fn clean(&self, text: &str) -> String {
            let passwords = self.passwords.iter().map(String::as_str);
            without_login(text, &self.user, passwords)
        }
    }

    pub(crate) async fn connect(url: &str, login: &mut Login) -> Answer<(Client, String)> {
        let mut options = ClientOptions::parse(url).await.map_err(explained)?;
        if let Some(credential) = &options.credential {
            login.user = credential.username.clone().unwrap_or_default();
            login.passwords.extend(credential.password.clone());
        }
        // The client's default is no TLS, except for `mongodb+srv`.
        options
            .tls
            .get_or_insert_with(|| Tls::Enabled(TlsOptions::default()));
        options
            .server_selection_timeout
            .get_or_insert(FIND_SERVER_TIMEOUT);
        options.app_name.get_or_insert_with(|| "pqflow".into());
        let database = options
            .default_database
            .clone()
            .ok_or("the connection names no database")?;
        let encrypted = matches!(options.tls, Some(Tls::Enabled(_)));
        let client = Client::with_options(options).map_err(explained)?;
        let hint = match encrypted {
            true => {
                "\nThe connection uses TLS and checks the server's certificate, unless it says \
                 otherwise: add ?tlsCAFile=/path/to/ca.pem for a private authority, or see the \
                 MongoDB section of docs/sources.md"
            }
            false => "",
        };
        client
            .database(&database)
            .run_command(doc! { "ping": 1 })
            .await
            .map_err(|e| match *e.kind {
                ErrorKind::ServerSelection { .. } => format!("{}{hint}", explained(e)).into(),
                _ => explained(e),
            })?;
        Ok((client, database))
    }

    pub(crate) fn explained(error: Error) -> LibraryError {
        let bad_login = "could not log in: the user or the password is wrong, or the user is in \
                         another database than the URL's, which ?authSource=admin would name";
        match error.kind.as_ref() {
            ErrorKind::Authentication { .. } => bad_login.into(),
            ErrorKind::Command(e) if e.code == AUTHENTICATION_FAILED => bad_login.into(),
            // The server's text has the whole command in it.
            ErrorKind::Command(e) if e.code == UNAUTHORIZED => "this user may not read it".into(),
            ErrorKind::Command(e) => format!("{} ({})", e.message, e.code_name).into(),
            ErrorKind::ServerSelection { message, .. } => {
                format!("could not connect to the server: {message}").into()
            }
            kind => kind.to_string().into(),
        }
    }

    /// The fields of the sampled documents, in the order they are first seen. A field that is
    /// NULL in all of them is text, which holds any value.
    async fn sampled(
        collection: &Collection<RawDocumentBuf>,
        has_id_index: bool,
    ) -> Answer<Vec<(String, DataType)>> {
        // A view would sort all its documents.
        let queries = match has_id_index {
            true => vec![
                collection
                    .find(doc! {})
                    .sort(doc! { "_id": 1 })
                    .limit(SAMPLE),
                collection
                    .find(doc! {})
                    .sort(doc! { "_id": -1 })
                    .limit(SAMPLE),
            ],
            false => vec![collection.find(doc! {}).limit(2 * SAMPLE)],
        };
        let mut columns: Vec<(String, Option<DataType>)> = Vec::new();
        let mut index: HashMap<String, usize> = HashMap::new();
        for query in queries {
            let mut documents = query.await.map_err(explained)?;
            while documents.advance().await.map_err(explained)? {
                for field in documents.current() {
                    let (name, value) = field?;
                    let at = *index.entry(name.to_string()).or_insert_with(|| {
                        columns.push((name.to_string(), None));
                        columns.len() - 1
                    });
                    let known = &mut columns[at].1;
                    *known = match (known.take(), values::type_of(value)) {
                        (Some(a), Some(b)) => Some(values::common(a, b)),
                        (a, b) => a.or(b),
                    };
                }
            }
        }
        if columns.is_empty() {
            return Err(
                "the collection is empty, so its columns are not known; declare them with \
                 columns = { name = \"text\", … } in pqflow.toml"
                    .into(),
            );
        }
        Ok(columns
            .into_iter()
            .map(|(name, data_type)| (name, data_type.unwrap_or(DataType::Utf8)))
            .collect())
    }

    /// One collection, registered as a source.
    struct Documents {
        collection: Collection<RawDocumentBuf>,
        schema: SchemaRef,
        login: Login,
        label: String,
    }

    impl std::fmt::Debug for Documents {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.label)
        }
    }

    /// Whether a query can name the field: a `.` would reach into a document.
    fn plain(field: &str) -> bool {
        !field.is_empty() && !field.starts_with('$') && !field.contains('.')
    }

    impl Filters for Documents {
        type Condition = Document;

        fn comparison(&self, column: &str, op: Operator, value: &ScalarValue) -> Option<Document> {
            if !plain(column) {
                return None;
            }
            let data_type = self.schema.field_with_name(column).ok()?.data_type();
            let (op, values) = values::comparison(data_type, op, value)?;
            let any = values
                .into_iter()
                .map(|value| doc! { column: { op: value } });
            Some(self.joined(Operator::Or, any.collect()))
        }

        fn one_of(&self, column: &str, values: &[&ScalarValue]) -> Option<Document> {
            if !plain(column) {
                return None;
            }
            let data_type = self.schema.field_with_name(column).ok()?.data_type();
            let any = values
                .iter()
                .map(|value| Some(values::comparison(data_type, Operator::Eq, value)?.1))
                .collect::<Option<Vec<_>>>()?;
            Some(doc! { column: { "$in": any.concat() } })
        }

        fn length(condition: &Document) -> usize {
            // One that can't be written wouldn't reach the server either.
            RawDocumentBuf::try_from(condition).map_or(usize::MAX, |raw| raw.as_bytes().len())
        }

        fn joined(&self, op: Operator, mut conditions: Vec<Document>) -> Document {
            if conditions.len() == 1 {
                return conditions.remove(0);
            }
            match op {
                Operator::And => doc! { "$and": conditions },
                _ => doc! { "$or": conditions },
            }
        }
    }

    impl scan::Source for Documents {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn filters(&self, filter: &Expr) -> bool {
            self.condition(filter).is_some()
        }

        fn scan(
            self: Arc<Self>,
            schema: SchemaRef,
            _projection: &[usize],
            filters: &[Expr],
            limit: Option<usize>,
        ) -> Arc<dyn PartitionStream> {
            let conditions = self.conditions(filters, scan::MAX_STATEMENT);
            let limit = limit.filter(|_| filters.is_empty());
            Arc::new(Scan {
                filter: match conditions.is_empty() {
                    true => doc! {},
                    false => self.joined(Operator::And, conditions),
                },
                limit: limit.and_then(|limit| i64::try_from(limit).ok()),
                schema,
                documents: self,
            })
        }
    }

    /// The fields to send; `None` for all of them, when one can't be named.
    fn fields(schema: &Schema) -> Option<Document> {
        let names = || schema.fields().iter().map(|field| field.name());
        if !names().all(|name| plain(name)) {
            return None;
        }
        let mut fields: Document = names().map(|name| (name.clone(), Bson::Int32(1))).collect();
        if fields.is_empty() {
            // `count(*)` needs the rows but no field, and an empty projection is all of them.
            fields.insert("_id", 1);
        } else if !fields.contains_key("_id") {
            fields.insert("_id", 0);
        }
        Some(fields)
    }

    #[derive(Debug)]
    struct Scan {
        documents: Arc<Documents>,
        filter: Document,
        /// Never zero, which MongoDB takes for no limit.
        limit: Option<i64>,
        schema: SchemaRef,
    }

    impl PartitionStream for Scan {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&self.schema), 2);
            let tx = builder.tx();
            let documents = Arc::clone(&self.documents);
            let schema = Arc::clone(&self.schema);
            let (filter, limit) = (self.filter.clone(), self.limit);
            builder.spawn(async move {
                let fail = |e: LibraryError| {
                    failure(&documents.label, &documents.login.clean(&e.to_string()))
                };
                let found = documents
                    .collection
                    .find(filter)
                    .optional(fields(&schema), |find, fields| find.projection(fields))
                    .optional(limit, |find, limit| find.limit(limit));
                let mut rows = found.await.map_err(|e| fail(explained(e)))?;
                while let Some(batch) = next_batch(&mut rows, &schema).await.map_err(fail)? {
                    if tx.send(Ok(batch)).await.is_err() {
                        // The query was dropped, or has all the rows it needs.
                        break;
                    }
                }
                Ok(())
            });
            builder.build()
        }
    }

    async fn next_batch(
        documents: &mut Cursor<RawDocumentBuf>,
        schema: &SchemaRef,
    ) -> Answer<Option<RecordBatch>> {
        let fields = schema.fields();
        let index: HashMap<&str, usize> = fields
            .iter()
            .enumerate()
            .map(|(i, field)| (field.name().as_str(), i))
            .collect();
        let mut columns: Vec<Builder> = fields
            .iter()
            .map(|field| Builder::new(field.data_type()))
            .collect::<Answer<_>>()?;
        let (mut rows, mut bytes) = (0, 0);
        while rows < BATCH_ROWS && bytes < BATCH_BYTES {
            if !documents.advance().await.map_err(explained)? {
                break;
            }
            let document = documents.current();
            let mut values = vec![None; columns.len()];
            for field in document {
                let (name, value) = field?;
                if let Some(&at) = index.get(name.as_str()) {
                    values[at] = Some(value);
                }
            }
            for ((column, value), field) in columns.iter_mut().zip(values).zip(fields) {
                column
                    .append(value)
                    .map_err(|e| format!("field '{}' {e}", field.name()))?;
            }
            rows += 1;
            bytes += document.as_bytes().len();
        }
        if rows == 0 {
            return Ok(None);
        }
        let arrays: Vec<ArrayRef> = columns.into_iter().map(Builder::finish).collect();
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = RecordBatch::try_new_with_options(Arc::clone(schema), arrays, &options)?;
        Ok(Some(batch))
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use datafusion::prelude::{col, lit};

        #[tokio::test]
        async fn a_list_is_one_in() {
            // It connects when it is first used.
            let client = Client::with_uri_str("mongodb://localhost").await.unwrap();
            let documents = Documents {
                collection: client.database("d").collection("c"),
                schema: Arc::new(Schema::new(vec![
                    Field::new("k", DataType::Int64, true),
                    Field::new("name", DataType::Utf8, true),
                ])),
                login: Login::default(),
                label: "t".into(),
            };
            let list = |column, items| documents.condition(&col(column).in_list(items, false));
            assert_eq!(
                list("k", vec![lit(1i64), lit(2i64)]),
                Some(doc! { "k": { "$in": [1i64, 2i64] } })
            );
            // An id may be stored as text and as an ObjectId.
            let id = "65a0c0ffee65a0c0ffee65a0";
            let object = mongodb::bson::oid::ObjectId::parse_str(id).unwrap();
            assert_eq!(
                list("name", vec![lit("a"), lit(id)]),
                Some(doc! { "name": { "$in": ["a", id, object] } })
            );
            assert_eq!(list("name", vec![lit("a"), lit("12")]), None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connection_is_a_url_with_a_database() {
        for url in [
            "mongodb://h/shop",
            "mongodb://bob:p%40w@h:27017/shop?tls=false",
            "mongodb://bob@a:1,b:2,[::1]:3/shop?replicaSet=rs0",
            "mongodb+srv://bob:pw@cluster.example/shop?retryWrites=true",
        ] {
            assert_eq!(check(url), Ok(()), "{url}");
        }
        for url in [
            "hunter2",
            "mongodb://bob:hunter2@h",
            "mongodb://bob:hunter2@h/",
            "mongodb://bob:hunter2@h?tls=false",
            "mongodb://bob:hunter2/x@h/shop",
            "mongodb://bob:hunter2@x@h/shop",
            "mongodb://bob:hunter2?x@h/shop",
            "mongodb://bob:hunter2#x@h/a#b",
            "mongodb://@h/shop",
            "mongo://bob:hunter2@h/shop",
        ] {
            let e = check(url).expect_err(url);
            assert!(!e.contains("hunter2"), "{url}: {e}");
        }
    }

    #[test]
    fn declared_types_are_read_whatever_their_case_and_spaces() {
        for (text, data_type) in [
            ("Text", DataType::Utf8),
            ("decimal", DataType::Decimal128(38, 20)),
            ("DECIMAL(10, 2)", DataType::Decimal128(10, 2)),
            ("decimal(5)", DataType::Decimal128(5, 0)),
        ] {
            assert_eq!(column_type(text), Ok(data_type), "{text}");
        }
        for text in [
            "",
            "int",
            "decimal(39, 2)",
            "decimal(5, 6)",
            "decimal(5, -1)",
            "text []x",
        ] {
            assert!(column_type(text).is_err(), "{text}");
        }
    }
}
