//! `pqflow catalog`: a JSON description of every source, model and metric, read-only.
//! Columns come from built outputs, or from planning the model's SQL when it
//! isn't built. A source or model that fails is listed with a `reason`.

use crate::checks::cases;
use crate::config::{Check, ClusterRule, Config, DatabaseKind, Severity};
use crate::dag::{Dag, Model};
use crate::data_tests;
use crate::lineage::{self, Boundaries, ColumnRef, Lineage};
use crate::location::{register_object_stores, Location};
use crate::output_paths::{model_output, output_root};
use crate::outputs::{has_data, register_model, register_view};
use crate::session::session;
use crate::settings::{Every, Materialization};
use crate::sheet_source;
use crate::sources::{register_source, resolve_compression};
use crate::state::{read_saved, State};
use crate::vars;
use anyhow::{Context, Result};
use datafusion::prelude::*;
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Serialize)]
pub struct Catalog {
    vars: Vec<VarEntry>,
    sources: Vec<SourceEntry>,
    models: Vec<ModelEntry>,
    metrics: Vec<MetricEntry>,
    data_tests: Vec<DataTestEntry>,
}

/// A `data_tests/<name>.sql` file; `reason` says why it can't run.
#[derive(Serialize)]
struct DataTestEntry {
    name: String,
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
        },
        name: test.name,
        sql: test.sql,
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
            Origin::Database { .. } => None,
        }
    }
}

/// Where a source reads from. A database source has no `location` or `exists`:
/// those would show its connection.
#[derive(Serialize)]
#[serde(untagged)]
enum Origin {
    File {
        format: &'static str,
        compression: Option<&'static str>,
        /// Excel only, as configured.
        #[serde(skip_serializing_if = "Option::is_none")]
        sheet: Option<String>,
        location: Option<String>,
        exists: Option<bool>,
    },
    Database {
        format: Option<&'static str>,
        #[serde(rename = "type")]
        kind: &'static str,
        table: String,
    },
}

#[derive(Serialize)]
struct ModelEntry {
    name: String,
    sql: String,
    variables: Vec<String>,
    reads: Reads,
    settings: Settings,
    output: Option<String>,
    built: bool,
    columns: Option<Vec<ModelColumn>>,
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
}

#[derive(Serialize)]
struct MetricEntry {
    name: String,
    table: String,
    expression: String,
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
    cluster: Option<&'static str>,
    publish: Option<PublishEntry>,
}

/// Never the connection, which holds a login.
#[derive(Serialize)]
struct PublishEntry {
    #[serde(rename = "type")]
    kind: &'static str,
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
}

#[derive(Serialize)]
struct TestEntry {
    column: String,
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
}

/// The error chain on one line.
fn reason(e: &anyhow::Error) -> String {
    format!("{e:#}").replace('\n', " ")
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
        })
        .collect())
}

fn tests_for(cfg: &Config, table: &str) -> Vec<TestEntry> {
    let mut entries: Vec<TestEntry> = Vec::new();
    for case in cases(cfg).into_iter().filter(|c| c.table == table) {
        let severity = (case.severity == Severity::Warn).then_some("warn");
        let check = match case.check {
            Check::NotNull => CheckEntry::NotNull { severity },
            Check::Unique => CheckEntry::Unique { severity },
            Check::AcceptedValues(values) => CheckEntry::AcceptedValues { severity, values },
            Check::Relationships { table, column } => CheckEntry::Relationships {
                severity,
                table,
                column,
            },
        };
        match entries.last_mut().filter(|e| e.column == case.column) {
            Some(entry) => entry.checks.push(check),
            None => entries.push(TestEntry {
                column: case.column,
                checks: vec![check],
            }),
        }
    }
    entries
}

async fn source_entry(
    ctx: &SessionContext,
    cfg: &Config,
    name: &str,
    loc: &Result<Location>,
) -> SourceEntry {
    let source = &cfg.sources[name];
    let mut entry = SourceEntry {
        name: name.to_string(),
        origin: match &source.database {
            Some(database) => Origin::Database {
                format: None,
                kind: database.kind.name(),
                table: database.table.clone(),
            },
            None => Origin::File {
                format: source.format.name(),
                compression: Some(source.configured(true).name()),
                sheet: source.sheet.clone(),
                location: None,
                exists: None,
            },
        },
        columns: None,
        tests: tests_for(cfg, name),
        reason: None,
    };
    let loc = match loc {
        Ok(loc) => loc,
        Err(e) => {
            entry.reason = Some(reason(e));
            return entry;
        }
    };
    if source.database.is_some() {
        let registered = async {
            register_source(ctx, name, source, &loc.url(), true)
                .await
                .with_context(|| format!("registering source '{name}'"))?;
            columns(ctx, name).await
        }
        .await;
        match registered {
            Ok(cols) => entry.columns = Some(cols),
            Err(e) => entry.reason = Some(reason(&e)),
        }
        return entry;
    }
    entry.set_location(loc.url());
    match loc.exists(ctx).await {
        Ok(exists) => entry.set_exists(exists),
        Err(e) => {
            entry.reason = Some(reason(&e));
            return entry;
        }
    }
    if entry.exists() == Some(false) {
        return entry;
    }
    let registered = async {
        let single_file = loc.is_file(ctx).await?;
        entry.set_compression(None);
        let compression = resolve_compression(ctx, name, source, &loc.url(), single_file)
            .await
            .with_context(|| format!("registering source '{name}'"))?;
        entry.set_compression(Some(compression.name()));
        register_source(ctx, name, source, &loc.url(), single_file)
            .await
            .with_context(|| format!("registering source '{name}'"))?;
        columns(ctx, name).await
    }
    .await;
    match registered {
        Ok(cols) => entry.columns = Some(cols),
        Err(e) => entry.reason = Some(reason(&e)),
    }
    entry
}

/// A Google Sheet source: its url as written, and its columns once fetched.
async fn sheet_entry(ctx: &SessionContext, cfg: &Config, name: &str) -> SourceEntry {
    let mut entry = SourceEntry {
        name: name.to_string(),
        origin: Origin::File {
            format: "google_sheet",
            compression: None,
            sheet: None,
            location: Some(cfg.sources.sheets[name].url.clone()),
            exists: None,
        },
        columns: None,
        tests: tests_for(cfg, name),
        reason: None,
    };
    let registered = async {
        sheet_source::register(ctx, cfg, name).await?;
        columns(ctx, name).await
    }
    .await;
    match registered {
        Ok(cols) => entry.columns = Some(cols),
        Err(e) => entry.reason = Some(reason(&e)),
    }
    entry
}

/// Register the model (its output if built, else its planned SQL) and return
/// its columns, and whether it is built.
async fn register(
    ctx: &SessionContext,
    model: &Model,
    out: Option<&Location>,
    state: &State,
) -> (bool, Result<Vec<ColumnEntry>>) {
    let mut built = false;
    let result = async {
        if let Some(out) = out {
            built = out.exists(ctx).await?;
            let listed = state.output_list(&model.name);
            if built && model.writes_directory() {
                built = has_data(ctx, out, listed).await?;
            }
            if built {
                register_model(ctx, model, out, state.built_as_defined(model), listed).await?;
                return columns(ctx, &model.name).await;
            }
        }
        register_view(ctx, model).await?;
        columns(ctx, &model.name).await
    }
    .await;
    (built, result)
}

/// Each model's lineage by column name, or why its SQL doesn't plan. Planned in
/// its own context that never registers an output, so built and unbuilt models agree.
type ModelLineage = Result<BTreeMap<String, Lineage>, String>;

async fn plan_lineage(
    cfg: &Config,
    dag: &Dag,
    locations: &BTreeMap<&String, Result<Location>>,
    root: &Location,
) -> Result<BTreeMap<String, ModelLineage>> {
    let ctx = session()?;
    register_object_stores(
        &ctx,
        locations
            .values()
            .filter_map(|l| l.as_ref().ok())
            .chain([root]),
    )?;
    let mut known = Boundaries::new();
    for (name, loc) in locations {
        let Ok(loc) = loc else { continue };
        let registered = async {
            if cfg.sources[*name].on_server() {
                register_source(&ctx, name, &cfg.sources[*name], "", true).await?;
                return Ok(());
            }
            if !loc.exists(&ctx).await? {
                return Ok(());
            }
            let single_file = loc.is_file(&ctx).await?;
            register_source(&ctx, name, &cfg.sources[*name], &loc.url(), single_file).await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if registered.is_ok() {
            if let Ok(cols) = table_columns(&ctx, name).await {
                known.insert((*name).clone(), cols);
            }
        }
    }
    for name in cfg.sources.sheets.keys() {
        if sheet_source::register(&ctx, cfg, name).await.is_ok() {
            if let Ok(cols) = table_columns(&ctx, name).await {
                known.insert(name.clone(), cols);
            }
        }
    }
    let mut out = BTreeMap::new();
    for model in dag.models() {
        let planned = async {
            let df = vars::bind(ctx.sql(&model.sql).await?, model)?;
            let plan = df.logical_plan().clone();
            ctx.register_table(model.name.as_str(), df.into_view())?;
            Ok::<_, anyhow::Error>(plan)
        }
        .await;
        out.insert(
            model.name.clone(),
            match planned {
                Ok(plan) => match table_columns(&ctx, &model.name).await {
                    Ok(cols) => {
                        known.insert(model.name.clone(), cols);
                        Ok(lineage::trace(&plan, &known).into_iter().collect())
                    }
                    Err(e) => Err(reason(&e)),
                },
                Err(e) => Err(reason(&e)),
            },
        );
    }
    Ok(out)
}

async fn table_columns(
    ctx: &SessionContext,
    name: &str,
) -> Result<Vec<(String, datafusion::arrow::datatypes::DataType)>> {
    let schema = ctx.table_provider(name).await?.schema();
    Ok(schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone()))
        .collect())
}

fn model_columns(cols: Vec<ColumnEntry>, lineage: &ModelLineage) -> Vec<ModelColumn> {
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
            ModelColumn {
                column,
                lineage,
                lineage_reason,
            }
        })
        .collect()
}

pub async fn catalog(project: &Path, cfg: &Config, dag: &Dag) -> Result<Catalog> {
    let root = output_root(project, cfg)?;
    let locations: BTreeMap<&String, Result<Location>> = cfg
        .sources
        .iter()
        .map(|(name, source)| {
            // A table on a server has an empty path, so nothing of its connection is here.
            let loc =
                Location::parse(project, &source.path).with_context(|| format!("source '{name}'"));
            (name, loc)
        })
        .collect();
    let ctx = session()?;
    register_object_stores(
        &ctx,
        locations
            .values()
            .filter_map(|l| l.as_ref().ok())
            .chain([&root]),
    )?;
    let state = read_saved(&ctx, &root).await?;

    let mut sources = Vec::new();
    for (name, loc) in &locations {
        sources.push(source_entry(&ctx, cfg, name, loc).await);
    }
    for name in cfg.sources.sheets.keys() {
        sources.push(sheet_entry(&ctx, cfg, name).await);
    }
    sources.sort_by(|a, b| a.name.cmp(&b.name));

    let lineage = plan_lineage(cfg, dag, &locations, &root).await?;
    let mut models = Vec::new();
    for model in dag.models() {
        let out = if model.has_output() {
            Some(model_output(project, cfg, model)?)
        } else {
            None
        };
        let (built, result) = register(&ctx, model, out.as_ref(), &state).await;
        let (columns, failure) = match result {
            Ok(cols) => (Some(model_columns(cols, &lineage[&model.name])), None),
            Err(e) => (None, Some(reason(&e))),
        };
        let (materialized, updated_at) = match &model.materialization {
            Materialization::Table => ("table", None),
            Materialization::Incremental { updated_at } => {
                ("incremental", Some(updated_at.clone()))
            }
            Materialization::View => ("view", None),
        };
        models.push(ModelEntry {
            name: model.name.clone(),
            sql: model.sql.clone(),
            variables: model.variables.clone(),
            reads: Reads {
                models: model.deps.clone(),
                sources: model.sources.clone(),
            },
            settings: Settings {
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
                cluster: model.cluster.map(ClusterRule::name),
                publish: model.publish.as_ref().map(|p| PublishEntry {
                    kind: DatabaseKind::Postgres.name(),
                    table: p.table.clone(),
                }),
            },
            output: out.as_ref().map(|o| o.url()),
            built,
            columns,
            tests: tests_for(cfg, &model.name),
            reason: failure,
        });
    }
    models.sort_by(|a, b| a.name.cmp(&b.name));
    let metrics = cfg
        .metrics
        .iter()
        .map(|(name, metric)| {
            Ok(MetricEntry {
                name: name.clone(),
                table: metric.table.clone().unwrap_or_default(),
                expression: metric.expression.clone().unwrap_or_default(),
                dimensions: metric.dimensions.clone(),
                sql: crate::metrics::sql(name, metric, &[])?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let vars = cfg
        .resolved_vars
        .iter()
        .map(|(name, value)| VarEntry {
            name: name.clone(),
            default: Some(value.json()),
        })
        .collect();
    Ok(Catalog {
        vars,
        sources,
        models,
        metrics,
        data_tests: data_tests::load(project)?
            .into_iter()
            .map(data_test_entry)
            .collect(),
    })
}

pub fn to_json(catalog: &Catalog) -> Result<String> {
    Ok(serde_json::to_string_pretty(catalog)?)
}
