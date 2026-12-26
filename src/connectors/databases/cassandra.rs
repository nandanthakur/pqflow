//! Cassandra, and ScyllaDB, which speaks its protocol: the connection and its TLS. The reader
//! is `datafusion-table-providers`', which knows the filters CQL can run and fails on a value
//! that doesn't fit its column. The session is opened here, because the library's has no TLS.

use super::{DatabaseType, Form, ServerUrl};

pub(super) const TYPE: DatabaseType = DatabaseType {
    name: "cassandra",
    title: "Cassandra",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "cassandra")]
        open: Some(|source, table, connection| {
            Box::pin(read::open(source, TYPE.name, table, connection))
        }),
        #[cfg(not(feature = "cassandra"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["cassandra"],
    default_port: 9042,
    ssl_modes: &["disable", "verify-ca", "verify-full"],
    root_cert: true,
    web: false,
    cluster: true,
};

#[cfg(feature = "cassandra")]
mod tls;

#[cfg(feature = "cassandra")]
mod read {
    use super::tls;
    use crate::connectors::databases::shared::scan::{failure, label, LibraryError};
    use crate::connectors::databases::Connection;
    use datafusion::arrow::datatypes::{DataType, SchemaRef};
    use datafusion::catalog::{Session as State, TableProvider};
    use datafusion::common::TableReference;
    use datafusion::datasource::TableType;
    use datafusion::error::{DataFusionError, Result};
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::logical_expr::TableProviderFilterPushDown;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use datafusion::physical_plan::{execute_stream, ExecutionPlan};
    use datafusion::prelude::Expr;
    use datafusion_table_providers::cassandra::{CassandraConnectionPool, CassandraTable};
    use datafusion_table_providers::sql::db_connection_pool::dbconnection::AsyncDbConnection;
    use futures::TryStreamExt;
    use scylla::client::session::{Session, TlsContext};
    use scylla::client::session_builder::SessionBuilder;
    use scylla::errors::{
        ConnectionError, ConnectionPoolError, ConnectionSetupRequestErrorKind, DbError,
        MetadataError, NewSessionError,
    };
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;

    pub(super) async fn open(
        source: &str,
        kind: &str,
        table: &str,
        connection: &Connection,
    ) -> Result<Arc<dyn TableProvider>> {
        let label = label(source, kind, table);
        let opened = async {
            let session = connect(connection).await?;
            let pool = Arc::new(CassandraConnectionPool::from_session(Arc::new(session)));
            let table = match table.split_once('.') {
                Some((keyspace, table)) => TableReference::partial(keyspace, table),
                None => TableReference::bare(table),
            };
            let direct = pool.connect_direct();
            let schema = direct.get_schema(&table).await?;
            for field in schema.fields() {
                if holds_duration(field.data_type()) {
                    let name = field.name();
                    return Err(
                        format!("column '{name}' holds a duration, which can't be read").into(),
                    );
                }
            }
            let key = direct.primary_key(&table).await?;
            Ok(CassandraTable::new(table, pool, schema).with_primary_key(key))
        }
        .await;
        let table = opened
            .map_err(|e: LibraryError| failure(&label, &clean(connection, &e.to_string())))?;
        Ok(Arc::new(Table {
            table,
            connection: connection.clone(),
            label,
        }))
    }

    async fn connect(connection: &Connection) -> std::result::Result<Session, LibraryError> {
        let encrypted = connection.sslmode.as_deref() != Some("disable");
        let mut builder = SessionBuilder::new()
            .known_nodes(connection.addresses())
            .use_keyspace(&connection.database, true)
            .tls_context(match encrypted {
                true => Some(TlsContext::from(tls::config(connection)?)),
                false => None,
            });
        if !connection.user.is_empty() {
            let password = connection.password.as_deref().unwrap_or_default();
            builder = builder.user(&connection.user, password);
        }
        if let Some(datacenter) = &connection.datacenter {
            builder = builder.prefer_datacenter(datacenter.clone());
        }
        builder.build().await.map_err(|e| explained(e, encrypted))
    }

    fn explained(error: NewSessionError, encrypted: bool) -> LibraryError {
        let NewSessionError::MetadataError(MetadataError::ConnectionPoolError(
            ConnectionPoolError::Broken {
                last_connection_error,
                ..
            },
        )) = error
        else {
            return error.into();
        };
        if let ConnectionError::ConnectionSetupRequestError(e) = &last_connection_error {
            match e.get_error() {
                ConnectionSetupRequestErrorKind::DbError(DbError::AuthenticationError, _) => {
                    return "could not log in: the user or the password is wrong".into();
                }
                ConnectionSetupRequestErrorKind::MissingAuthentication => {
                    return "the server asks for a login, and the connection has none".into();
                }
                _ => {}
            }
        }
        let hint = match encrypted {
            true => {
                "\nThe connection uses TLS and checks the server's certificate: add \
                 ?sslrootcert=/path/to/ca.pem for a private authority, or see sslmode in the \
                 Cassandra section of docs/sources.md"
            }
            false => "",
        };
        format!("could not connect to the server: {last_connection_error}{hint}").into()
    }

    /// Cassandra names the user without quotes when a right is missing.
    fn clean(connection: &Connection, text: &str) -> String {
        let user = format!("User {} has no ", connection.user);
        let mut text = connection.clean(&text.replace(&user, "this user has no "));
        if text.contains("Failed to find a node") {
            text.push_str(
                "\nEvery node must be reachable at the address the cluster reports for it \
                 (broadcast_rpc_address), not only at the connection's",
            );
        }
        text
    }

    /// No Parquet type holds months, days and nanoseconds apart.
    fn holds_duration(data_type: &DataType) -> bool {
        match data_type {
            DataType::Interval(_) => true,
            DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _) => {
                holds_duration(field.data_type())
            }
            DataType::Struct(fields) => fields.iter().any(|f| holds_duration(f.data_type())),
            _ => false,
        }
    }

    /// The library's table, with errors that name the source and show no login.
    #[derive(Debug)]
    struct Table {
        table: CassandraTable,
        connection: Connection,
        label: String,
    }

    impl TableProvider for Table {
        fn schema(&self) -> SchemaRef {
            self.table.schema()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>> {
            self.table.supports_filters_pushdown(filters)
        }

        // Written out as `#[async_trait]` expands it: that crate is not a dependency.
        fn scan<'a, 'b, 'c, 'd, 'async_trait>(
            &'a self,
            state: &'b dyn State,
            projection: Option<&'c [usize]>,
            filters: &'d [Expr],
            limit: Option<usize>,
        ) -> Pin<Box<dyn Future<Output = Result<Arc<dyn ExecutionPlan>>> + Send + 'async_trait>>
        where
            'a: 'async_trait,
            'b: 'async_trait,
            'c: 'async_trait,
            'd: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let plan = self.table.scan(state, projection, filters, limit).await?;
                let schema = plan.schema();
                let scan = Arc::new(Scan {
                    plan,
                    schema: Arc::clone(&schema),
                    connection: self.connection.clone(),
                    label: self.label.clone(),
                });
                Ok(Arc::new(StreamingTableExec::try_new(
                    schema,
                    vec![scan],
                    None,
                    [],
                    false,
                    None,
                )?) as Arc<dyn ExecutionPlan>)
            })
        }
    }

    #[derive(Debug)]
    struct Scan {
        plan: Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
        connection: Connection,
        label: String,
    }

    impl PartitionStream for Scan {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            let (connection, label) = (self.connection.clone(), self.label.clone());
            let plan = Arc::clone(&self.plan);
            let rows = async move { execute_stream(plan, ctx) };
            let rows = futures::stream::once(rows).try_flatten().map_err(move |e| {
                let text = match e {
                    DataFusionError::External(e) => e.to_string(),
                    e => e.to_string(),
                };
                failure(&label, &clean(&connection, &text))
            });
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                rows,
            ))
        }
    }
}
