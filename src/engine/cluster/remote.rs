//! Running a model's SELECT on the cluster, through the Ballista client.

use super::QueryFailed;
use crate::inputs::file_names::Named;
use crate::outputs::output::{register_view, Output};
use crate::outputs::remote_output::objects;
use crate::outputs::state::State;
use crate::project::dag::{reads, Model};
use crate::project::exact_decimals;
use crate::project::far_times;
use crate::project::loaded::Loaded;
use crate::project::pivot;
use crate::project::vars;
use crate::storage::folder_files::url_of;
use crate::util::column_types::portable_type;
use crate::util::errors::{ErrorKind, ResultExt};
use anyhow::{Context, Result};
use ballista::prelude::{SessionConfigExt, SessionContextExt};
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Column, ScalarValue};
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::TableType;
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder, TaskContext};
use datafusion::logical_expr::{cast, lit, LogicalPlanBuilder, TableProviderFilterPushDown};
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{DataFrame, Expr, SessionConfig, SessionContext};
use std::collections::{BTreeMap, BTreeSet};
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

/// How long to wait for the scheduler to accept a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The directory Hive layouts use for a NULL partition value.
const NULL_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// A model whose SELECT the cluster runs, with the tables and views it reads.
#[derive(Clone)]
pub(crate) struct Job {
    scheduler: String,
    model: Model,
    tables: Vec<(String, Arc<dyn TableProvider>)>,
    views: Vec<Model>,
    /// Off for files that can't be read in parts (`read_files_whole`).
    splits_files: bool,
}

impl Job {
    /// `ctx` has every table `model` reads registered.
    pub(crate) async fn new(
        ctx: &SessionContext,
        loaded: &Loaded,
        state: &State,
        model: &Model,
    ) -> Result<Self> {
        let cluster = loaded.config().cluster.as_ref().context("no [cluster]")?;
        let read = reads(loaded.dag(), model);
        let mut tables = Vec::new();
        for name in read.sources {
            tables.push((
                name.to_string(),
                plain_source(ctx, ctx.table_provider(name).await?).await?,
            ));
        }
        for (name, table) in read.tables {
            let provider = plain_text(ctx.table_provider(name).await?)?;
            let output = Output::saved(loaded, state, table)?;
            let provider = match output.listed() {
                Some(list) => {
                    let out = &output.location;
                    let there = objects(ctx, out).await?;
                    let there = there.iter().filter(|(_, meta)| meta.size > 0);
                    let there: Vec<&str> = there.map(|(path, _)| path.as_str()).collect();
                    listed_only(ctx, provider, &out.url(), &there, list)
                        .with_context(|| format!("reading the output of model '{name}'"))?
                }
                None => provider,
            };
            tables.push((name.to_string(), provider));
        }
        let mut behind = BTreeSet::new();
        let mut todo = vec![model];
        while let Some(next) = todo.pop() {
            for view in next.deps.iter().filter_map(|d| loaded.dag().get(d)) {
                if !view.has_output() && behind.insert(view.name.as_str()) {
                    todo.push(view);
                }
            }
        }
        let views = loaded.dag().models().iter();
        let views = views.filter(|m| behind.contains(m.name.as_str()));
        Ok(Self {
            scheduler: cluster.scheduler.clone(),
            model: model.clone(),
            tables,
            views: views.cloned().collect(),
            splits_files: ctx
                .copied_config()
                .options()
                .optimizer
                .repartition_file_scans,
        })
    }

    /// The model's rows as a table. Each scan of it is one query on the cluster,
    /// with the filters and columns the scan asks for.
    pub(crate) async fn rows(&self) -> Result<Arc<dyn TableProvider>> {
        let name = &self.model.name;
        // A session of its own: every option of a Ballista session is sent to
        // the scheduler, and this one has nothing of pqflow's environment.
        let config = SessionConfig::new_with_ballista()
            // The adaptive planner recovers from fewer lost workers.
            .set_bool("ballista.planner.adaptive.enabled", false)
            .set_bool(
                "datafusion.optimizer.repartition_file_scans",
                self.splits_files,
            )
            .set_str("ballista.job.name", name);
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(config)
            .build();
        let mut cluster = SessionContext::remote_with_state(&self.scheduler, state)
            .await
            .with_context(|| format!("using the cluster at {}", self.scheduler))?;
        if self.model.exact_decimals {
            exact_decimals::turn_on(&mut cluster)?;
        }
        pivot::turn_on(&cluster)?;
        for (table, provider) in &self.tables {
            cluster.register_table(table.as_str(), Arc::clone(provider))?;
        }
        for view in &self.views {
            register_view(&cluster, view).await?;
        }
        let planned = far_times::plan(&cluster, &self.model.sql).await;
        let df = vars::bind(
            planned
                .with_context(|| format!("planning model '{name}'"))
                .of_kind(ErrorKind::Sql)?,
            &self.model,
        )?;
        let (state, plan) = df.into_parts();
        let plan = LogicalPlanBuilder::from(plan)
            .alias(name.as_str())
            .with_context(|| format!("planning model '{name}'"))?
            .build()?;
        Ok(Arc::new(Rows {
            schema: Arc::new(written_schema(plan.schema().as_arrow())),
            select: DataFrame::new(state, plan),
            scheduler: self.scheduler.clone(),
        }))
    }
}

/// `plain_text` of a source. The scheduler doesn't know the table with the names of the files.
async fn plain_source(
    ctx: &SessionContext,
    provider: Arc<dyn TableProvider>,
) -> Result<Arc<dyn TableProvider>> {
    match provider.downcast_ref::<Named>() {
        Some(named) => file_by_file(ctx, named).await,
        None => plain_text(provider),
    }
}

/// `named` as a view that reads each file on its own and has its name in the SQL.
async fn file_by_file(ctx: &SessionContext, named: &Named) -> Result<Arc<dyn TableProvider>> {
    let (table, state) = (&named.table, ctx.state());
    let listed = table.list_files_for_scan(&state, &[], None).await?;
    // A large file may be there in parts.
    let files: BTreeSet<_> = (listed.file_groups.iter())
        .flat_map(|group| group.iter().map(|file| &file.object_meta.location))
        .collect();
    let schema = file_schema(table);
    let mut whole: Option<DataFrame> = None;
    for file in files {
        let url = ListingTableUrl::parse(url_of(&table.table_paths()[0], file.as_ref()))?;
        let part = listing(vec![url], table.options().clone(), schema.clone())?;
        let mut exprs = columns_of(&schema);
        exprs.push(lit(named.files.name(file)).alias(named.column().name()));
        let part = ctx.read_table(part)?.select(exprs)?;
        whole = Some(match whole {
            Some(whole) => whole.union(part)?,
            None => part,
        });
    }
    let whole = whole.context("the source has no files any more")?;
    Ok(whole.into_view())
}

fn columns_of(schema: &Schema) -> Vec<Expr> {
    let fields = schema.fields().iter();
    fields
        .map(|f| Expr::Column(Column::new_unqualified(f.name())))
        .collect()
}

/// `provider` with its text read as plain strings: Arrow IPC, which workers
/// exchange rows in, copies whole buffers for the view types.
fn plain_text(provider: Arc<dyn TableProvider>) -> Result<Arc<dyn TableProvider>> {
    let Some(table) = provider.downcast_ref::<ListingTable>() else {
        return Ok(provider);
    };
    let schema = file_schema(table);
    listing(table.table_paths().clone(), table.options().clone(), schema)
}

/// `schema` in the types an output is written with. `typed` converts each batch as it arrives; a
/// cast in the plan that writes the rows would lose the order of a SELECT with `ORDER BY`.
fn written_schema(schema: &Schema) -> Schema {
    let fields = schema.fields().iter().map(|f| {
        let portable = portable_type(f.data_type());
        f.as_ref().clone().with_data_type(portable)
    });
    Schema::new_with_metadata(fields.collect::<Vec<_>>(), schema.metadata().clone())
}

/// The columns stored in the files, without those read from the path.
fn file_schema(table: &ListingTable) -> Schema {
    let partitions = &table.options().table_partition_cols;
    let schema = table.schema();
    let stored = schema.fields().iter();
    let stored = stored.filter(|f| !partitions.iter().any(|(name, _)| name == f.name()));
    Schema::new(
        stored
            .map(|f| {
                let plain = portable_type(f.data_type());
                Field::new(f.name(), plain, f.is_nullable())
            })
            .collect::<Vec<_>>(),
    )
}

fn listing(
    urls: Vec<ListingTableUrl>,
    options: ListingOptions,
    schema: Schema,
) -> Result<Arc<dyn TableProvider>> {
    let config = ListingTableConfig::new_with_multi_paths(urls)
        .with_listing_options(options)
        .with_schema(Arc::new(schema));
    Ok(Arc::new(ListingTable::try_new(config)?))
}

/// A directory output as workers must read it. `provider` picks the objects on
/// `list` with globs, and a plan sent to the cluster loses its globs: it would
/// also read what an interrupted run left behind. So when anything off the
/// list is there, every file is named instead. A partition column comes from a
/// path below the table's own, which a named file has none of, so each
/// partition becomes a table of its own with its values filled in.
fn listed_only(
    ctx: &SessionContext,
    provider: Arc<dyn TableProvider>,
    url: &str,
    there: &[&str],
    list: &[String],
) -> Result<Arc<dyn TableProvider>> {
    let Some(table) = provider.downcast_ref::<ListingTable>() else {
        return Ok(provider);
    };
    let schema = file_schema(table);
    if there.iter().all(|path| list.iter().any(|l| l == path)) {
        let whole = ListingTableUrl::parse(format!("{url}/"))?;
        return listing(vec![whole], table.options().clone(), schema);
    }
    let mut partitions: BTreeMap<&str, Vec<ListingTableUrl>> = BTreeMap::new();
    for path in there.iter().filter(|path| list.iter().any(|l| l == *path)) {
        let directory = path.rsplit_once('/').map_or("", |(directory, _)| directory);
        // An object's name may hold a literal `%`, which a URL would decode.
        let file = ListingTableUrl::parse(format!("{url}/{}", path.replace('%', "%25")))?;
        partitions.entry(directory).or_default().push(file);
    }
    let columns = &table.options().table_partition_cols;
    let mut whole: Option<DataFrame> = None;
    for (directory, files) in partitions {
        let options = table.options().clone().with_table_partition_cols(vec![]);
        let part = ctx.read_table(listing(files, options, schema.clone())?)?;
        let mut exprs = columns_of(&schema);
        for ((name, data_type), segment) in columns.iter().zip(directory.split('/')) {
            let value = segment.split_once('=').map_or("", |(_, value)| value);
            let value = match value {
                NULL_PARTITION => ScalarValue::Utf8(None),
                value => ScalarValue::Utf8(Some(decode(value))),
            };
            exprs.push(cast(lit(value), portable_type(data_type)).alias(name));
        }
        let part = part.select(exprs)?;
        whole = Some(match whole {
            Some(whole) => whole.union(part)?,
            None => part,
        });
    }
    Ok(whole.context("it has no files")?.into_view())
}

/// A partition directory's value with its `%XX` escapes decoded, as DataFusion
/// reads it.
fn decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let escape = value
            .get(at + 1..at + 3)
            .filter(|hex| bytes[at] == b'%' && hex.bytes().all(|b| b.is_ascii_hexdigit()))
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        decoded.push(escape.unwrap_or(bytes[at]));
        at += if escape.is_some() { 3 } else { 1 };
    }
    String::from_utf8(decoded).unwrap_or_else(|_| value.to_string())
}

/// A model's SELECT as a table whose every scan is a query on the cluster.
#[derive(Debug)]
struct Rows {
    select: DataFrame,
    schema: SchemaRef,
    scheduler: String,
}

impl Rows {
    fn query(
        &self,
        projection: &[usize],
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<DataFrame> {
        let mut df = self.select.clone();
        for filter in filters {
            df = df.filter(filter.clone())?;
        }
        let columns = projection.iter().map(|i| {
            let (qualifier, field) = self.select.schema().qualified_field(*i);
            Expr::Column(Column::from((qualifier, field)))
        });
        let df = df.select(columns.collect::<Vec<_>>())?;
        match limit {
            Some(limit) => df.limit(0, Some(limit)),
            None => Ok(df),
        }
    }
}

impl TableProvider for Rows {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        // The cluster runs the same engine, so it filters exactly as this one would.
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    // Written out as `#[async_trait]` expands it: that crate is not a dependency.
    fn scan<'a, 'b, 'c, 'd, 'async_trait>(
        &'a self,
        _state: &'b dyn Session,
        projection: Option<&'c [usize]>,
        filters: &'d [Expr],
        limit: Option<usize>,
    ) -> Pin<
        Box<
            dyn Future<Output = datafusion::error::Result<Arc<dyn ExecutionPlan>>>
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
        Box::pin(async move {
            let wanted: Vec<usize> = match projection {
                Some(projection) => projection.to_vec(),
                None => (0..self.schema.fields().len()).collect(),
            };
            // A count needs no columns, but a query has to return one.
            let fetched = match wanted.is_empty() {
                true => vec![0],
                false => wanted.clone(),
            };
            let schema = Arc::new(self.schema.project(&wanted)?);
            let scan = Arc::new(Scan {
                query: self.query(&fetched, filters, limit)?,
                schema: Arc::clone(&schema),
                scheduler: self.scheduler.clone(),
            });
            Ok(Arc::new(StreamingTableExec::try_new(
                schema,
                vec![scan as Arc<dyn PartitionStream>],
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
    query: DataFrame,
    schema: SchemaRef,
    scheduler: String,
}

impl PartitionStream for Scan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&self.schema), 2);
        let tx = builder.tx();
        let (query, scheduler) = (self.query.clone(), self.scheduler.clone());
        let schema = Arc::clone(&self.schema);
        builder.spawn(async move {
            check_reachable(&scheduler).await?;
            let failed = |e: DataFusionError| {
                DataFusionError::External(Box::new(QueryFailed(e.to_string())))
            };
            let mut rows = query.execute_stream().await.map_err(failed)?;
            while let Some(batch) = poll_fn(|cx| rows.as_mut().poll_next(cx)).await {
                let batch = typed(&batch.map_err(failed)?, &schema)?;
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

/// Fails naming the address when nothing answers at it, which Ballista's own
/// error leaves out.
async fn check_reachable(scheduler: &str) -> datafusion::error::Result<()> {
    let address = scheduler.strip_prefix("df://").unwrap_or(scheduler);
    let connect = tokio::net::TcpStream::connect(address);
    let why = match tokio::time::timeout(CONNECT_TIMEOUT, connect).await {
        Ok(Ok(_)) => return Ok(()),
        Ok(Err(e)) => e.to_string(),
        Err(_) => format!("no answer in {} seconds", CONNECT_TIMEOUT.as_secs()),
    };
    Err(DataFusionError::Execution(format!(
        "cannot reach the Ballista scheduler at {scheduler}: {why}"
    )))
}

/// `batch` with the columns and types of `schema`; a value that does not fit
/// is an error.
fn typed(batch: &RecordBatch, schema: &SchemaRef) -> datafusion::error::Result<RecordBatch> {
    let strict = CastOptions {
        safe: false,
        ..Default::default()
    };
    let columns = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| Ok(cast_with_options(column, field.data_type(), &strict)?))
        .collect::<datafusion::error::Result<Vec<_>>>()?;
    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &rows,
    )?)
}
