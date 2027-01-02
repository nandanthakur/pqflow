//! `pqflow catalog`: a JSON description of every source, model and metric, read-only.
//! Columns come from built outputs, or from planning the model's SQL when it
//! isn't built. A source or model that fails is listed with a `reason`.
//!
//! `settings` holds the values in effect, with the top-level Parquet defaults
//! applied, and a metric's `sql` is the query without `--by`. A source folder whose
//! files are compressed in different ways has no `compression`, only a `reason`.

use crate::describe::column_tags::{self, Inherited, Tags};
use crate::describe::model_lineage::{file_location, plan_lineage, reason, ModelLineage};
use crate::engine::checks::cases;
use crate::engine::data_tests;
use crate::engine::metrics;
use crate::inputs::sources::{register_connector, register_file, resolve_compression};
use crate::inputs::work::Work;
use crate::outputs::output::{register_view, Output};
use crate::outputs::state::{read_saved, State};
use crate::project::config::{
    Bound, Check, ClusterRule, ColumnNotes, Config, Connector, FileSource, Metric, Publish,
    Severity, Source,
};
use crate::project::connector::Place;
use crate::project::dag::Model;
use crate::project::lineage::ColumnRef;
use crate::project::loaded::Loaded;
use crate::project::output_paths::output_root;
use crate::project::quarantine::Quota;
use crate::project::session::project_session;
use crate::project::settings::{Every, Late, Materialization};
use crate::project::vars;
use crate::storage::location::{register_object_stores, Location};
use crate::util::requests::in_order;
use anyhow::{Context, Result};
use datafusion::prelude::*;
use futures::StreamExt;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Serialize)]
pub struct Catalog {
    vars: Vec<VarEntry>,
    sources: Vec<SourceEntry>,
    models: Vec<ModelEntry>,
    metrics: Vec<MetricEntry>,
    data_tests: Vec<DataTestEntry>,
}

/// A `.sql` file of `data_tests/`; `reason` says why it can't run.
#[derive(Serialize)]
struct DataTestEntry {
    name: String,
    path: Option<String>,
    sql: String,
    severity: &'static str,
    reads: Vec<String>,
    variables: Vec<String>,
    reason: Option<String>,
}

fn data_test_entry(test: data_tests::SqlTest) -> DataTestEntry {
    DataTestEntry {
        severity: match test.severity {
            Severity::Error => "error",
            Severity::Warn => "warn",
            Severity::Quarantine => "quarantine",
        },
        name: test.name,
        path: test.file,
        sql: test.written,
        reads: test.reads.into_iter().collect(),
        variables: test.variables,
        reason: test.invalid,
    }
}

/// A `[vars]` key with its default, typed as written.
#[derive(Serialize)]
struct VarEntry {
    name: String,
    default: Option<serde_json::Value>,
}

#[derive(Serialize)]
struct SourceEntry {
    name: String,
    #[serde(flatten)]
    origin: Origin,
    columns: Option<Vec<ColumnEntry>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    unknown_columns: Vec<String>,
    tests: Vec<TestEntry>,
    reason: Option<String>,
}

impl SourceEntry {
    fn set_location(&mut self, url: String) {
        if let Origin::File { location, .. } = &mut self.origin {
            *location = Some(url);
        }
    }

    fn set_compression(&mut self, name: Option<&'static str>) {
        if let Origin::File { compression, .. } = &mut self.origin {
            *compression = name;
        }
    }

    fn set_exists(&mut self, found: bool) {
        if let Origin::File { exists, .. } = &mut self.origin {
            *exists = Some(found);
        }
    }

    fn exists(&self) -> Option<bool> {
        match &self.origin {
            Origin::File { exists, .. } => *exists,
            Origin::Table { .. } => None,
        }
    }
}

/// Where a source reads from. A table of a connector has no `location` or `exists`: those
/// would show its connection.
#[derive(Serialize)]
#[serde(untagged)]
enum Origin {
    File {
        format: String,
        compression: Option<&'static str>,
        /// Excel only, as configured.
        #[serde(skip_serializing_if = "Option::is_none")]
        sheet: Option<String>,
        location: Option<String>,
        exists: Option<bool>,
    },
    Table {
        format: Option<&'static str>,
        #[serde(rename = "type")]
        kind: String,
        table: String,
    },
}

#[derive(Serialize)]
struct ModelEntry {
    name: String,
    /// Relative to the project; `None` when the SQL was given as text.
    path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    owner: Option<String>,
    sql: String,
    variables: Vec<String>,
    reads: Reads,
    settings: Settings,
    output: Option<String>,
    built: bool,
    columns: Option<Vec<ModelColumn>>,
    /// Those of `[columns]` that the model doesn't have.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    unknown_columns: Vec<String>,
    tests: Vec<TestEntry>,
    reason: Option<String>,
}

/// A model column; `lineage` is null (with a `lineage_reason`) when it can't be followed.
#[derive(Serialize)]
struct ModelColumn {
    #[serde(flatten)]
    column: ColumnEntry,
    lineage: Option<Vec<ColumnRef>>,
    lineage_reason: Option<String>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    inherited_tags: BTreeSet<String>,
    /// Why there may be more of them.
    #[serde(skip_serializing_if = "Option::is_none")]
    inherited_tags_reason: Option<String>,
}

#[derive(Serialize)]
struct MetricEntry {
    name: String,
    /// Not there for the ratio of two metrics, which has the two fields after them.
    #[serde(skip_serializing_if = "Option::is_none")]
    table: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expression: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    numerator: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    denominator: Option<String>,
    dimensions: Vec<String>,
    sql: String,
}

#[derive(Serialize)]
struct Reads {
    models: Vec<String>,
    sources: Vec<String>,
}

#[derive(Serialize)]
struct Settings {
    materialized: &'static str,
    partition_by: Option<Vec<String>>,
    updated_at: Option<String>,
    lookback: Option<u32>,
    refresh: Option<Vec<TierEntry>>,
    target_rows_per_file: Option<usize>,
    compression: Option<String>,
    max_row_group_size: Option<usize>,
    bloom_filter_columns: Option<Vec<String>>,
    statistics: Option<String>,
    max_page_rows: Option<usize>,
    writer_version: Option<String>,
    encodings: Option<BTreeMap<String, &'static str>>,
    sort_by: Option<Vec<SortEntry>>,
    unique_key: Option<Vec<String>>,
    delete_missing: Option<bool>,
    max_deleted: Option<String>,
    full_refresh: Option<bool>,
    delete_when: Option<String>,
    erase_when: Option<String>,
    keep_history: Option<bool>,
    history_columns: Option<Vec<String>>,
    late: Option<u32>,
    late_number: Option<u64>,
    max_quarantined: Option<String>,
    cluster: Option<&'static str>,
    tags: Option<BTreeSet<String>>,
    /// The first of `destinations`.
    publish: Option<PublishEntry>,
    destinations: Option<Vec<PublishEntry>>,
}

/// Never the connection, which holds a login.
#[derive(Serialize)]
struct PublishEntry {
    #[serde(rename = "type")]
    kind: String,
    table: String,
}

/// One `sort_by` key.
#[derive(Serialize)]
struct SortEntry {
    column: String,
    direction: &'static str,
}

/// One `refresh` tier; `every_days` is `null` for every run.
#[derive(Serialize)]
struct TierEntry {
    within_days: u32,
    every_days: Option<u32>,
}

#[derive(Serialize)]
struct ColumnEntry {
    name: String,
    #[serde(rename = "type")]
    data_type: String,
    nullable: bool,
    #[serde(flatten)]
    notes: ColumnNotes,
}

#[derive(Serialize)]
struct TestEntry {
    /// `None` for a check of the table.
    column: Option<String>,
    checks: Vec<CheckEntry>,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CheckEntry {
    NotNull {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
    },
    Unique {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
    },
    AcceptedValues {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
        values: Vec<String>,
    },
    Relationships {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
        table: String,
        column: String,
    },
    Range {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<Bound>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<Bound>,
    },
    Pattern {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
        pattern: String,
    },
    Columns {
        types: BTreeMap<String, String>,
    },
}

async fn columns(ctx: &SessionContext, name: &str) -> Result<Vec<ColumnEntry>> {
    let schema = ctx.table_provider(name).await?.schema();
    Ok(schema
        .fields()
        .iter()
        .map(|f| ColumnEntry {
            name: f.name().clone(),
            data_type: format!("{:?}", f.data_type()),
            nullable: f.is_nullable(),
            notes: ColumnNotes::default(),
        })
        .collect())
}

/// `columns` with what `[columns]` says of them, and the names in it that `table` doesn't have.
fn with_notes(
    cfg: &Config,
    table: &str,
    columns: Vec<ColumnEntry>,
) -> (Vec<ColumnEntry>, Vec<String>) {
    let mut notes = cfg.columns.get(table).cloned().unwrap_or_default();
    let columns = columns.into_iter().map(|column| ColumnEntry {
        notes: notes.remove(&column.name).unwrap_or_default(),
        ..column
    });
    let columns = columns.collect();
    (columns, notes.into_keys().collect())
}

fn tests_for(cfg: &Config, table: &str) -> Vec<TestEntry> {
    let mut entries: Vec<TestEntry> = Vec::new();
    for case in cases(cfg).into_iter().filter(|c| c.table == table) {
        let severity = match case.severity {
            Severity::Error => None,
            Severity::Warn => Some("warn"),
            Severity::Quarantine => Some("quarantine"),
        };
        let column = (!matches!(case.check, Check::Columns(_))).then_some(case.column);
        let check = match case.check {
            Check::NotNull => CheckEntry::NotNull { severity },
            Check::Unique => CheckEntry::Unique { severity },
            Check::AcceptedValues(values) => CheckEntry::AcceptedValues { severity, values },
            Check::Relationships { table, column } => CheckEntry::Relationships {
                severity,
                table,
                column,
            },
            Check::Range { min, max } => CheckEntry::Range { severity, min, max },
            Check::Pattern(pattern) => CheckEntry::Pattern { severity, pattern },
            Check::Columns(types) => CheckEntry::Columns { types },
        };
        match entries.last_mut().filter(|e| e.column == column) {
            Some(entry) => entry.checks.push(check),
            None => entries.push(TestEntry {
                column,
                checks: vec![check],
            }),
        }
    }
    entries
}

impl SourceEntry {
    fn new(cfg: &Config, name: &str, origin: Origin) -> Self {
        Self {
            name: name.to_string(),
            origin,
            columns: None,
            unknown_columns: Vec::new(),
            tests: tests_for(cfg, name),
            reason: None,
        }
    }

    fn with_columns(mut self, registered: Result<Vec<ColumnEntry>>) -> Self {
        match registered {
            Ok(cols) => self.columns = Some(cols),
            Err(e) => self.reason = Some(reason(&e)),
        }
        self
    }
}

async fn source_entry(
    ctx: &SessionContext,
    work: &Work<'_>,
    name: &str,
    source: &Source,
) -> SourceEntry {
    let entry = match source {
        Source::File(file) => file_entry(ctx, work, name, file).await,
        Source::Connector(connector) => connector_entry(ctx, work, name, connector).await,
    };
    let Some(columns) = entry.columns else {
        return entry;
    };
    let (columns, unknown_columns) = with_notes(work.config(), name, columns);
    SourceEntry {
        columns: Some(columns),
        unknown_columns,
        ..entry
    }
}

async fn file_entry(
    ctx: &SessionContext,
    loaded: &Loaded,
    name: &str,
    file: &FileSource,
) -> SourceEntry {
    let origin = Origin::File {
        format: file.format.name().to_string(),
        compression: Some(file.configured(true).name()),
        sheet: file.sheet.clone(),
        location: None,
        exists: None,
    };
    let mut entry = SourceEntry::new(loaded.config(), name, origin);
    let loc = match file_location(loaded.root(), name, file) {
        Ok(loc) => loc,
        Err(e) => return entry.with_columns(Err(e)),
    };
    entry.set_location(loc.url());
    match loc.exists(ctx).await {
        Ok(exists) => entry.set_exists(exists),
        Err(e) => return entry.with_columns(Err(e)),
    }
    if entry.exists() == Some(false) {
        return entry;
    }
    let registered = async {
        let single_file = loc.is_file(ctx).await?;
        entry.set_compression(None);
        let compression = resolve_compression(ctx, name, file, &loc.url(), single_file)
            .await
            .with_context(|| format!("registering source '{name}'"))?;
        entry.set_compression(Some(compression.name()));
        register_file(ctx, name, file, &loc.url(), single_file)
            .await
            .with_context(|| format!("registering source '{name}'"))?;
        columns(ctx, name).await
    }
    .await;
    entry.with_columns(registered)
}

/// A source with a `type`: what it says it reads, and its columns once it is opened.
async fn connector_entry(
    ctx: &SessionContext,
    work: &Work<'_>,
    name: &str,
    connector: &Connector,
) -> SourceEntry {
    let kind = connector.kind.clone();
    let origin = match connector.source.place() {
        Place::Table(table) => Origin::Table {
            format: None,
            kind,
            table,
        },
        Place::Url(url) => Origin::File {
            format: kind,
            compression: None,
            sheet: None,
            location: Some(url),
            exists: None,
        },
    };
    let registered = async {
        register_connector(ctx, work, name, connector).await?;
        columns(ctx, name).await
    }
    .await;
    SourceEntry::new(work.config(), name, origin).with_columns(registered)
}

/// Register the model (its output if built, else its planned SQL) and return
/// its columns, and whether it is built.
async fn register(
    ctx: &SessionContext,
    model: &Model,
    out: Option<&Output<'_>>,
    state: &State,
) -> (bool, Result<Vec<ColumnEntry>>) {
    let mut built = false;
    let result = async {
        if let Some(out) = out {
            built = out.is_built(ctx).await?;
            if built {
                out.register(ctx, state.built_as_defined(model)).await?;
                return columns(ctx, &model.name).await;
            }
        }
        register_view(ctx, model).await?;
        columns(ctx, &model.name).await
    }
    .await;
    (built, result)
}

fn model_columns(
    cols: Vec<ColumnEntry>,
    lineage: &ModelLineage,
    tags: Option<&BTreeMap<String, Inherited>>,
) -> Vec<ModelColumn> {
    cols.into_iter()
        .map(|column| {
            let found = match lineage {
                Ok(by_name) => by_name
                    .get(&column.name)
                    .cloned()
                    .unwrap_or_else(|| Err("not produced by the model's SQL".to_string())),
                Err(e) => Err(format!("model SQL does not plan: {e}")),
            };
            let (lineage, lineage_reason) = match found {
                Ok(set) => (Some(set.into_iter().collect()), None),
                Err(r) => (None, Some(r)),
            };
            let inherited = match tags {
                Some(tags) => tags.get(&column.name).cloned().unwrap_or(Inherited {
                    unclear: lineage_reason.clone(),
                    ..Inherited::default()
                }),
                None => Inherited::default(),
            };
            ModelColumn {
                column,
                lineage,
                lineage_reason,
                inherited_tags: inherited.tags,
                inherited_tags_reason: inherited.unclear,
            }
        })
        .collect()
}

fn settings_entry(model: &Model) -> Settings {
    let (materialized, updated_at) = match &model.materialization {
        Materialization::Table => ("table", None),
        Materialization::Incremental { updated_at } => ("incremental", Some(updated_at.clone())),
        Materialization::View => ("view", None),
    };
    Settings {
        materialized,
        partition_by: (!model.partition_by.is_empty()).then(|| model.partition_by.clone()),
        updated_at,
        lookback: model.lookback_days,
        refresh: model.refresh.as_ref().map(|tiers| {
            tiers
                .iter()
                .map(|t| TierEntry {
                    within_days: t.within_days,
                    every_days: match t.every {
                        Every::Run => None,
                        Every::Days(days) => Some(days),
                    },
                })
                .collect()
        }),
        target_rows_per_file: model.target_rows_per_file,
        compression: model.parquet.compression.map(|c| c.to_string()),
        max_row_group_size: model.parquet.max_row_group_size,
        bloom_filter_columns: model.parquet.bloom_filter_columns.clone(),
        statistics: model.parquet.statistics.map(|s| s.to_string()),
        max_page_rows: model.parquet.max_page_rows,
        writer_version: model.parquet.writer_version.map(|v| v.to_string()),
        encodings: model.parquet.encodings.as_ref().map(|columns| {
            columns
                .iter()
                .map(|(column, encoding)| (column.clone(), encoding.name()))
                .collect()
        }),
        sort_by: (!model.sort_by.is_empty()).then(|| {
            model
                .sort_by
                .iter()
                .map(|k| SortEntry {
                    column: k.column.clone(),
                    direction: k.direction(),
                })
                .collect()
        }),
        unique_key: (!model.unique_key.is_empty()).then(|| model.unique_key.clone()),
        delete_missing: model.deletes.missing.then_some(true),
        max_deleted: model.max_deleted.map(Quota::text),
        full_refresh: (!model.full_refresh).then_some(false),
        delete_when: model.deletes.when.clone(),
        erase_when: model.erase_when.clone(),
        keep_history: model.keep_history.then_some(true),
        history_columns: (!model.history_of.is_empty()).then(|| model.history_of.clone()),
        late: match model.late {
            Some(Late::Days(days)) => Some(days),
            _ => None,
        },
        late_number: match model.late {
            Some(Late::Number(number)) => Some(number),
            _ => None,
        },
        max_quarantined: model.quarantine.max.map(Quota::text),
        cluster: model.cluster.map(ClusterRule::name),
        tags: (!model.tags.is_empty()).then(|| model.tags.clone()),
        publish: model.publish.first().map(publish_entry),
        destinations: (!model.publish.is_empty())
            .then(|| model.publish.iter().map(publish_entry).collect()),
    }
}

fn publish_entry(publish: &Publish) -> PublishEntry {
    PublishEntry {
        kind: publish.kind.clone(),
        table: publish.destination.table().to_string(),
    }
}

async fn model_entry(
    ctx: &SessionContext,
    loaded: &Loaded,
    model: &Model,
    (lineage, tags): (&ModelLineage, &Tags),
    state: &State,
) -> Result<ModelEntry> {
    let out = if model.has_output() {
        Some(Output::saved(loaded, state, model)?)
    } else {
        None
    };
    let (built, result) = register(ctx, model, out.as_ref(), state).await;
    let (columns, unknown_columns, reason) = match result {
        Ok(columns) => {
            let (columns, unknown) = with_notes(loaded.config(), &model.name, columns);
            let columns = model_columns(columns, lineage, tags.get(&model.name));
            (Some(columns), unknown, None)
        }
        Err(e) => (None, Vec::new(), Some(reason(&e))),
    };
    Ok(ModelEntry {
        name: model.name.clone(),
        path: model.path.clone(),
        description: model.about.description.clone(),
        owner: model.about.owner.clone(),
        sql: model.written().to_string(),
        variables: model.variables.clone(),
        reads: Reads {
            models: model.deps.clone(),
            sources: model.sources.clone(),
        },
        settings: settings_entry(model),
        output: out.as_ref().map(|o| o.location.url()),
        built,
        columns,
        unknown_columns,
        tests: tests_for(loaded.config(), &model.name),
        reason,
    })
}

fn metric_entry(cfg: &Config, name: &str, metric: &Metric) -> Result<MetricEntry> {
    Ok(MetricEntry {
        name: name.to_string(),
        table: metric.table.clone(),
        expression: metric.expression.clone(),
        numerator: metric.numerator.clone(),
        denominator: metric.denominator.clone(),
        dimensions: metrics::dimensions(cfg, name)?,
        sql: metrics::sql(cfg, name, &[])?,
    })
}

fn var_entry(name: &str, value: &vars::Value) -> VarEntry {
    VarEntry {
        name: name.to_string(),
        default: Some(value.json()),
    }
}

pub async fn catalog(work: &Work<'_>) -> Result<Catalog> {
    let root = output_root(work)?;
    // Everything that is read. A file source that has no valid place is reported
    // in its own entry.
    let locations: Vec<Location> = work
        .config()
        .sources
        .files()
        .filter_map(|(name, file)| file_location(work.root(), name, file).ok())
        .chain([root.clone()])
        .collect();
    let ctx = project_session(work.config(), None)?;
    register_object_stores(&ctx, locations.iter())?;
    let state = read_saved(&ctx, &root).await?;

    let sources = work.config().sources.iter();
    let sources = sources.map(|(name, source)| source_entry(&ctx, work, name, source));
    let sources: Vec<SourceEntry> = in_order(sources.collect()).collect().await;

    let lineage = plan_lineage(work, &locations).await?;
    let tags = column_tags::inherited(work.config(), work.dag(), &lineage);
    let mut models = Vec::new();
    for model in work.dag().models() {
        let lineage = &lineage[&model.name];
        models.push(model_entry(&ctx, work, model, (lineage, &tags), &state).await?);
    }
    models.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(Catalog {
        vars: work
            .vars()
            .iter()
            .map(|(name, value)| var_entry(name, value))
            .collect(),
        sources,
        models,
        metrics: work
            .config()
            .metrics
            .iter()
            .map(|(name, metric)| metric_entry(work.config(), name, metric))
            .collect::<Result<_>>()?,
        data_tests: data_tests::load(work)?
            .into_iter()
            .map(data_test_entry)
            .collect(),
    })
}

pub fn to_json(catalog: &Catalog) -> Result<String> {
    Ok(serde_json::to_string_pretty(catalog)?)
}
