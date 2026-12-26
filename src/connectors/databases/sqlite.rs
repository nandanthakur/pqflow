//! SQLite tables, read through `datafusion-table-providers` (feature `sqlite`).

use super::{DatabaseType, Form};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "sqlite",
    title: "SQLite",
    form: Form::File {
        #[cfg(feature = "sqlite")]
        open: Some(|source, table, url, written| Box::pin(read::open(source, table, url, written))),
        #[cfg(not(feature = "sqlite"))]
        open: None,
    },
};

#[cfg(feature = "sqlite")]
mod read {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::error::DataFusionError;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::physical_plan::stream::RecordBatchReceiverStream;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::Expr;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    /// The Arrow type of a declared SQLite column type, by SQLite's affinity rules
    /// (https://sqlite.org/datatype3.html, 3.1). `None` for a column with no declared
    /// type, which has no affinity. DECIMAL and NUMERIC are read as `Float64` and
    /// date and time columns as text, the types the library decodes them as.
    fn sqlite_type(declared: &str) -> Option<DataType> {
        let declared = declared.to_ascii_uppercase();
        let has = |words: &[&str]| words.iter().any(|w| declared.contains(w));
        Some(if has(&["INT"]) {
            DataType::Int64
        } else if has(&["CHAR", "CLOB", "TEXT"]) {
            DataType::Utf8
        } else if has(&["BLOB"]) {
            DataType::Binary
        } else if declared.trim().is_empty() {
            return None;
        } else if has(&["REAL", "FLOA", "DOUB"]) {
            DataType::Float64
        } else if has(&["DATE", "TIME"]) {
            DataType::Utf8
        } else if has(&["BOOL"]) {
            DataType::Int64
        } else {
            DataType::Float64
        })
    }

    /// Opens one table of a SQLite file for the source `name`. The file is only read:
    /// it must exist (it is never created) and the library's `setup()`, which
    /// switches the file to WAL mode, is not called. `url` is the resolved path and
    /// `written` the path as in pqflow.toml; neither may appear in an error.
    pub(super) async fn open(
        name: &str,
        table: &str,
        url: &str,
        written: &str,
    ) -> datafusion::error::Result<Arc<dyn datafusion::catalog::TableProvider>> {
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::arrow::util::display::array_value_to_string;
        use datafusion::common::TableReference;
        use datafusion_table_providers::sql::db_connection_pool::dbconnection::TableSchemas;
        use datafusion_table_providers::sql::db_connection_pool::{
            DbConnectionPool, JoinPushDown, Mode,
        };
        use datafusion_table_providers::sqlite::pool::SqliteConnectionPool;
        use datafusion_table_providers::sqlite::SqliteTableFactory;

        let fail = |error: String| {
            let error = error.replace(url, name).replace(written, name);
            DataFusionError::Plan(format!("source '{name}' (sqlite table '{table}'): {error}"))
        };
        if !Path::new(url).is_file() {
            return Err(DataFusionError::Plan(format!(
                "source '{name}': database file not found"
            )));
        }
        let reference = TableReference::from(table);
        let open = |schemas: Arc<TableSchemas>| {
            SqliteConnectionPool::new_with_schemas(
                url,
                Mode::File,
                JoinPushDown::AllowedFor(url.to_string()),
                vec![],
                Duration::ZERO,
                schemas,
            )
        };
        // The library would type each column from the table's first row (a NULL there
        // loses the column, an empty table has no columns, a whole number in a DECIMAL
        // column makes it an integer), so the schema is pinned from the declared types.
        let probe = open(Arc::default())
            .await
            .map_err(|e| fail(e.to_string()))?;
        let connection = probe.connect().await.map_err(|e| fail(e.to_string()))?;
        let (table_part, schema_part) = match table.split_once('.') {
            Some((schema, table)) => (table, Some(schema)),
            None => (table, None),
        };
        let sql = match schema_part {
            Some(schema) => {
                format!("SELECT name, type FROM pragma_table_info('{table_part}', '{schema}')")
            }
            None => format!("SELECT name, type FROM pragma_table_info('{table_part}')"),
        };
        let stream = connection
            .as_async()
            .ok_or_else(|| fail("the connection can't run queries".into()))?
            .query_arrow(&sql, &[], None)
            .await
            .map_err(|e| fail(e.to_string()))?;
        let batches = datafusion::physical_plan::common::collect(stream).await?;
        let mut fields = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                let text = |column: usize| array_value_to_string(batch.column(column), row);
                let (name, declared) = (text(0)?, text(1)?);
                let data_type = sqlite_type(&declared).ok_or_else(|| {
                    fail(format!(
                        "column '{name}' has no declared type, so it can't be read"
                    ))
                })?;
                fields.push(Field::new(name, data_type, true));
            }
        }
        if fields.is_empty() {
            return Err(fail("table not found".into()));
        }
        let schemas = TableSchemas::from([(reference.clone(), Arc::new(Schema::new(fields)))]);
        let pool = open(Arc::new(schemas))
            .await
            .map_err(|e| fail(e.to_string()))?;
        let provider = SqliteTableFactory::new(Arc::new(pool))
            .table_provider(reference)
            .await
            .map_err(|e| fail(e.to_string()))?;
        Ok(Arc::new(Unfiltered(provider)))
    }

    /// A SQLite table that never receives filters. The library would push them into
    /// the SQL it sends to SQLite, whose casts, date handling and case-insensitive
    /// `LIKE` differ from DataFusion's and silently return other rows, so DataFusion
    /// evaluates every filter itself. Column selection still reaches SQLite.
    #[derive(Debug)]
    struct Unfiltered(Arc<dyn datafusion::catalog::TableProvider>);

    impl datafusion::catalog::TableProvider for Unfiltered {
        fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
            self.0.schema()
        }

        fn table_type(&self) -> datafusion::datasource::TableType {
            self.0.table_type()
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> datafusion::error::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>>
        {
            Ok(vec![
                datafusion::logical_expr::TableProviderFilterPushDown::Unsupported;
                filters.len()
            ])
        }

        // Written out as `#[async_trait]` expands it: that crate is not a dependency.
        fn scan<'a, 'b, 'c, 'd, 'async_trait>(
            &'a self,
            state: &'b dyn datafusion::catalog::Session,
            projection: Option<&'c [usize]>,
            filters: &'d [Expr],
            limit: Option<usize>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = datafusion::error::Result<Arc<dyn ExecutionPlan>>>
                    + Send
                    + 'async_trait,
            >,
        >
        where
            'a: 'async_trait,
            'b: 'async_trait,
            'c: 'async_trait,
            'd: 'async_trait,
            Self: 'async_trait,
        {
            // A limit below a filter would cut rows the filter has not seen yet.
            let limit = if filters.is_empty() { limit } else { None };
            Box::pin(async move {
                let plan = self.0.scan(state, projection, &[], limit).await?;
                // DataFusion's physical filter pushdown would still hand a filter to the
                // library's scan node, so the rows go through a node that takes none.
                let partitions = (0..plan.properties().output_partitioning().partition_count())
                    .map(|index| {
                        Arc::new(SqliteScan {
                            schema: plan.schema(),
                            plan: Arc::clone(&plan),
                            index,
                        }) as Arc<dyn PartitionStream>
                    })
                    .collect();
                let schema = plan.schema();
                Ok(Arc::new(StreamingTableExec::try_new(
                    schema,
                    partitions,
                    None,
                    [],
                    false,
                    None,
                )?) as Arc<dyn ExecutionPlan>)
            })
        }
    }

    #[derive(Debug)]
    struct SqliteScan {
        schema: datafusion::arrow::datatypes::SchemaRef,
        plan: Arc<dyn ExecutionPlan>,
        index: usize,
    }

    impl PartitionStream for SqliteScan {
        fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef {
            &self.schema
        }

        fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            match self.plan.execute(self.index, ctx) {
                Ok(stream) => stream,
                Err(error) => {
                    let mut builder =
                        RecordBatchReceiverStream::builder(Arc::clone(&self.schema), 1);
                    let tx = builder.tx();
                    builder.spawn(async move {
                        // The receiver is only gone when the query was dropped.
                        let _ = tx.send(Err(error)).await;
                        Ok(())
                    });
                    builder.build()
                }
            }
        }
    }
}
