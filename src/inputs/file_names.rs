//! `file_name` of a source: a column with the file that each row comes from, as its path from
//! the source's folder down, or the name of a source that is one file.
//!
//! DataFusion reads a folder with a value for each file when the value is that of a partition,
//! which it finds in the path itself. `Named` lists the files as DataFusion's own table does and
//! gives each its name as such a value. A view over `input_file_name()` would be less code, but
//! DataFusion 56 often leaves the function above the scan, where it only gives an error.
//!
//! **A file whose name can't match is not opened.** CSV and JSON files have no statistics, so this
//! is what lets a model with `updated_at` or `lookback` on the name read only the new files.
//! `Named` tries each filter that needs nothing but the name on every name. One that fails for a
//! name, such as a cast to a date, leaves its file in: the query then says what is wrong, or
//! never gets to that row. The plan still filters the rows. Where a folder's files differ, its
//! view has each name as a constant (`source_columns`), and DataFusion does the same by itself.
//!
//! The scheduler of a cluster knows only DataFusion's own tables, so it gets
//! a view instead (`engine/cluster/remote.rs`).
//!
//! Tests: `tests/it/file_names.rs`, and `tests/it/known_columns.rs` for what is read.

use crate::storage::location::below;
use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::ColumnStatistics;
use datafusion::common::{plan_err, project_schema, DFSchema, ScalarValue};
use datafusion::datasource::listing::helpers::{expr_applicable_for_cols, filter_partitioned_file};
use datafusion::datasource::listing::{ListingTable, ListingTableUrl, PartitionedFile};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::datasource::TableType;
use datafusion::error::Result;
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::*;
use object_store::path::Path;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// The files of one source.
#[derive(Debug, Clone)]
pub(crate) struct Files {
    root: Path,
    /// What the only file is called.
    one: Option<String>,
    /// What those were called that have another name since they were decoded (`decoded`).
    before: Arc<HashMap<Path, String>>,
}

impl Files {
    pub(crate) fn new(root: &ListingTableUrl, is_one: bool) -> Self {
        let root = root.prefix().clone();
        let one = is_one.then(|| root.filename().unwrap_or_default().to_string());
        let before = Arc::default();
        Self { root, one, before }
    }

    /// Of a folder whose files were called something else `before`.
    pub(crate) fn renamed(root: Path, before: HashMap<Path, String>) -> Self {
        let (one, before) = (None, Arc::new(before));
        Self { root, one, before }
    }

    /// What `file` is called in the column.
    pub(crate) fn name(&self, file: &Path) -> String {
        match &self.one {
            Some(name) => name.clone(),
            None => match self.before.get(file) {
                Some(name) => name.clone(),
                None => below(file, &self.root),
            },
        }
    }
}

/// A file with a column of that name would lose it.
pub(crate) fn check_is_new<'a>(
    source: &str,
    column: &str,
    mut names: impl Iterator<Item = &'a String>,
) -> Result<()> {
    match names.any(|name| name == column) {
        true => plan_err!(
            "source '{source}' already has a column '{column}'; give file_name another name"
        ),
        false => Ok(()),
    }
}

/// The rows of `table` with the column after its own.
#[derive(Debug)]
pub(crate) struct Named {
    /// Reads the files without the column.
    pub(crate) table: ListingTable,
    pub(crate) files: Files,
    /// The column is the last one.
    schema: SchemaRef,
}

impl Named {
    pub(crate) fn new(
        source: &str,
        column: &str,
        table: ListingTable,
        files: Files,
    ) -> Result<Self> {
        let own = table.schema();
        check_is_new(source, column, own.fields().iter().map(|f| f.name()))?;
        let schema = with_column(&own, column);
        Ok(Self {
            table,
            files,
            schema,
        })
    }

    async fn plan(
        &self,
        state: &dyn Session,
        projection: Option<Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let listed = self.table.list_files_for_scan(state, &[], limit).await?;
        let mut statistics = listed.statistics;
        statistics
            .column_statistics
            .push(ColumnStatistics::new_unknown());
        let groups = listed.file_groups.into_iter().map(|group| {
            let files = group.into_inner().into_iter().map(|file| self.named(file));
            FileGroup::new(files.collect())
        });
        let mut groups: Vec<FileGroup> = groups.collect();
        let count = |groups: &[FileGroup]| groups.iter().map(FileGroup::len).sum::<usize>();
        let matching = self.matching(&groups, filters)?;
        if matching.len() < count(&groups) {
            // Those left may all be of one group, which one thread would read.
            groups = FileGroup::new(matching).split_files(groups.len());
            statistics = statistics.to_inexact();
        }
        if groups.is_empty() {
            let schema = project_schema(&self.schema, projection.as_ref())?;
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let format = &self.table.options().format;
        let schema = TableSchema::builder(self.table.schema())
            .with_table_partition_cols(vec![Arc::clone(self.column())])
            .build();
        let store = self.table.table_paths()[0].object_store();
        let config = FileScanConfigBuilder::new(store, format.file_source(schema))
            .with_file_groups(groups)
            .with_statistics(statistics)
            .with_projection_indices(projection)?
            .with_limit(limit)
            .build();
        format.create_physical_plan(state, config).await
    }

    /// The files whose name may match all of `filters`.
    fn matching(&self, groups: &[FileGroup], filters: &[Expr]) -> Result<Vec<PartitionedFile>> {
        let column = self.column();
        let on_name: Vec<&Expr> = (filters.iter())
            .filter(|filter| expr_applicable_for_cols(&[column.name()], filter))
            .collect();
        let schema = DFSchema::try_from(Schema::new(vec![Arc::clone(column)]))?;
        let may_match = |file: &&PartitionedFile| {
            on_name.iter().all(|filter| {
                let filter = std::slice::from_ref(*filter);
                let kept = filter_partitioned_file((*file).clone(), filter, &schema);
                !matches!(kept, Ok(None))
            })
        };
        let files = groups.iter().flat_map(FileGroup::iter);
        Ok(files.filter(may_match).cloned().collect())
    }

    pub(crate) fn column(&self) -> &FieldRef {
        let last = self.schema.fields().last();
        last.expect("`with_column` added it")
    }

    fn named(&self, mut file: PartitionedFile) -> PartitionedFile {
        file.partition_values = vec![ScalarValue::from(
            self.files.name(&file.object_meta.location),
        )];
        match file.statistics.take() {
            // Adds those of the name.
            Some(statistics) => file.with_statistics(statistics),
            None => file,
        }
    }
}

impl TableProvider for Named {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // `matching` only leaves files out, and the others reach the files later, through the plan,
        // as those of DataFusion's table do.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    // Written out as `#[async_trait]` expands it: that crate is not a dependency.
    fn scan<'a, 'b, 'c, 'd, 'async_trait>(
        &'a self,
        state: &'b dyn Session,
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
        // The first rows may be those that a filter leaves out.
        let limit = limit.filter(|_| filters.is_empty());
        Box::pin(self.plan(state, projection.map(<[usize]>::to_vec), filters, limit))
    }
}

fn with_column(schema: &Schema, column: &str) -> SchemaRef {
    let mut fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(column, DataType::Utf8, false)));
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// The rows of files that are read already, a batch for each of `files`, with the column.
pub(crate) fn add_to_batches(
    source: &str,
    column: &str,
    files: &[String],
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    check_is_new(source, column, schema.fields().iter().map(|f| f.name()))?;
    let schema = with_column(schema, column);
    let batches = files.iter().zip(batches).map(|(file, batch)| {
        let names: ArrayRef = Arc::new(StringArray::from(vec![file.as_str(); batch.num_rows()]));
        let columns = batch.columns().iter().cloned().chain([names]);
        Ok(RecordBatch::try_new(schema.clone(), columns.collect())?)
    });
    let batches = batches.collect::<Result<Vec<_>>>()?;
    Ok((schema, batches))
}
