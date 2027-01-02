//! Model dependency graph: every `.sql` file in `models/` is a model, its dependencies
//! are the other models its SQL reads, and models run in topological order.

pub use crate::project::settings::SortKey;

use crate::project::config::vars::Values;
use crate::project::config::{
    ClusterRule, Config, Expanded, Keys, MemoryLimit, ModelSettings, OnSchemaChange, OnVarsChange,
    Publish, Replace, Shared,
};
use crate::project::connector::Connectors;
use crate::project::files::ProjectFiles;
use crate::project::keyed_hash::KeysUsed;
use crate::project::quarantine::{self, Quarantine, Quota};
use crate::project::run_order::run_order;
use crate::project::settings::{
    by_value, cluster, deletes, erase_when, full_refresh, keep_history, keep_snapshots, late,
    lookback_days, materialization, memory_limit, merge, on_vars_change, parse_header,
    partition_by, refresh_tiers, replace, sort_by, tags, unique_key, About, Deletes, Late,
    Materialization, ParquetWrite, Tier, VALID_FROM, VALID_TO,
};
use crate::util::clock::{clocks, Clock, Clocks};
use crate::util::mistakes::Mistakes;
use crate::util::sql::placeholders;
use anyhow::{anyhow, bail, Context, Result};
use datafusion::common::TableReference;
use datafusion::logical_expr::SortExpr;
use datafusion::sql::parser::Statement;
use datafusion::sql::resolve::resolve_table_references;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone)]
pub struct Model {
    pub name: String,
    /// The file relative to the project; `None` when the SQL was given as text.
    pub path: Option<String>,
    /// With the project's masks and functions in it.
    pub sql: String,
    /// The SQL as written, when that is another one.
    pub(crate) shared: Option<Shared>,
    /// Models this one reads, sorted.
    pub deps: Vec<String>,
    /// Sources this one reads, sorted.
    pub sources: Vec<String>,
    /// Hive partition columns; empty means a single Parquet file.
    pub partition_by: Vec<String>,
    pub materialization: Materialization,
    /// Days of date partitions an incremental model rebuilds on every run.
    pub lookback_days: Option<u32>,
    /// Age tiers an incremental model's date partitions are rebuilt by.
    pub refresh: Option<Vec<Tier>>,
    /// Most rows in one file of a directory output; `None` leaves it to DataFusion.
    pub target_rows_per_file: Option<usize>,
    /// Whether an incremental append may add columns to the output.
    pub on_schema_change: OnSchemaChange,
    pub on_vars_change: OnVarsChange,
    /// Whether the output may be rebuilt from what the source still has.
    pub(crate) full_refresh: bool,
    /// The model's own memory pool; `None` uses the run-wide one.
    pub memory_limit: Option<MemoryLimit>,
    /// Whether the model must or must not use the cluster; `None` lets its size decide.
    pub cluster: Option<ClusterRule>,
    /// The model's own `keep_snapshots`; `None` takes the project default.
    pub keep_snapshots: Option<u32>,
    /// Parquet write settings, with the top-level defaults applied by
    /// `with_parquet_defaults`; unset fields use the session's values.
    pub parquet: ParquetWrite,
    /// Columns every write sorts by, in order; empty means no `sort_by`.
    pub sort_by: Vec<SortKey>,
    /// Columns that identify a row of an incremental model; a run merges
    /// changed rows by them. Empty means it appends.
    pub unique_key: Vec<String>,
    /// Only with a `unique_key`.
    pub deletes: Deletes,
    /// More rows than this that the SELECT doesn't have any more fail the run.
    pub(crate) max_deleted: Option<Quota>,
    /// What the output has in these columns is not read again; set by `with_kept_values`.
    pub(crate) keeps: Vec<String>,
    /// The condition of a row whose key is erased, from the snapshots too. Only with a `unique_key`.
    pub erase_when: Option<String>,
    /// The output has every version of a row; see `project/history`. Only with a `unique_key`.
    pub keep_history: bool,
    /// With `keep_history`, the columns whose changes make a new version; empty for all.
    pub(crate) history_of: Vec<String>,
    /// Whether the rows are compared with the output's, as the model sets no `updated_at`.
    pub(crate) by_value: bool,
    /// How far before its watermark a merge reads again. Only with a `unique_key`.
    pub late: Option<Late>,
    /// Whether `run --test` tests the new output before it replaces the old one.
    pub replace: Replace,
    /// The rows it leaves out of its output; the checks are set by `with_quarantine`.
    pub quarantine: Quarantine,
    /// Names for groups of models, for `--select tag:<tag>`.
    pub tags: BTreeSet<String>,
    pub about: About,
    /// Where every run copies the output; set by `with_destinations`.
    pub publish: Vec<Publish>,
    /// The `$key` variables this model's own SQL uses, sorted.
    pub variables: Vec<String>,
    /// Values of the `variables` that have one.
    pub vars: Values,
    /// `vars` of this model and of every view it reads, transitively: what
    /// decides its output besides its SQL.
    pub needed_vars: Values,
    /// A mark of each key that its own SQL uses, in `needed_vars` too; set by `with_keys`.
    pub(crate) key_marks: Values,
    /// Why a key that its own SQL uses has no value, if one doesn't.
    pub(crate) missing_key: Option<String>,
    /// Whether numbers with a point are read as `exact_decimals` says.
    pub exact_decimals: bool,
    /// What its own SQL asks of the clock; `clock` adds that of the views it reads.
    pub(crate) clocks: Clocks,
    /// Settings from the model's `-- pqflow:` header, kept so config
    /// settings can be merged in later.
    pub(crate) header: ModelSettings,
}

impl Model {
    /// The SQL as it is in its file.
    pub(crate) fn written(&self) -> &str {
        self.shared.as_ref().map_or(&self.sql, |s| &s.written)
    }

    /// Which functions are in its SQL, to put behind its name in an error.
    pub(crate) fn with_functions(&self) -> String {
        self.shared.as_ref().map_or_else(String::new, Shared::shown)
    }

    /// The sources and the models that its SQL names.
    pub(crate) fn reads(&self) -> Vec<String> {
        self.sources.iter().chain(&self.deps).cloned().collect()
    }

    /// Partitioned and incremental models write a directory, not one file.
    pub fn writes_directory(&self) -> bool {
        !self.partition_by.is_empty() || self.materialization != Materialization::Table
    }

    /// A view writes nothing, so it has no output on disk.
    pub fn has_output(&self) -> bool {
        self.materialization != Materialization::View
    }

    /// Whether a run only adds rows to the output that there is, and changes none.
    pub(crate) fn only_appends(&self) -> bool {
        matches!(self.materialization, Materialization::Incremental { .. })
            && self.unique_key.is_empty()
            && self.lookback_days.is_none()
            && self.refresh.is_none()
    }

    /// The `sort_by` keys as sort expressions: ASC puts NULLs last and DESC first,
    /// as `ORDER BY` does.
    pub(crate) fn sort_exprs(&self) -> Vec<SortExpr> {
        self.sort_by.iter().map(SortKey::sort_expr).collect()
    }

    /// Whether a new value of a variable adds to the output, which keeps the rows of the old one.
    /// A model with `refresh` or `keep_history` loses none when it reads everything again.
    pub(crate) fn keeps_old_values(&self) -> bool {
        let loses_none = self.refresh.is_some() || self.keep_history;
        self.on_vars_change == OnVarsChange::Append || !(self.full_refresh || loses_none)
    }

    /// What to do before a `--full-refresh` that a message advises, to put in front of "run".
    pub(crate) fn before_full_refresh(&self) -> &'static str {
        match self.full_refresh {
            true => "",
            false => "take full_refresh = false out of the model and ",
        }
    }

    fn resolve(self, config: &ModelSettings) -> Result<Self> {
        let settings = merge(&self.name, &self.header, config)?;
        let materialization = materialization(&self.name, &settings)?;
        let partition_by = partition_by(&self.name, &settings)?;
        let lookback_days = lookback_days(&self.name, &settings)?;
        let refresh = refresh_tiers(&self.name, &settings)?;
        let on_vars_change = on_vars_change(&self.name, &settings)?;
        let full_refresh = full_refresh(&self.name, &settings)?;
        let memory_limit = memory_limit(&self.name, &settings)?;
        let cluster = cluster(&self.name, &settings)?;
        let keep_snapshots = keep_snapshots(&self.name, &settings)?;
        let parquet = ParquetWrite::of_model(&self.name, &settings)?;
        let sort_by = sort_by(&self.name, &settings)?;
        let unique_key = unique_key(&self.name, &settings)?;
        let deletes = deletes(&self.name, &settings)?;
        let max_deleted = quarantine::max_deleted(&self.name, &settings)?;
        let erase_when = erase_when(&self.name, &settings)?;
        let history = keep_history(&self.name, &settings)?;
        let late = late(&self.name, &settings)?;
        let replace = replace(&self.name, &settings)?;
        let max = quarantine::max_quarantined(&self.name, &settings)?;
        let tags = tags(&self.name, &settings)?;
        Ok(Self {
            partition_by,
            materialization,
            lookback_days,
            refresh,
            target_rows_per_file: settings.target_rows_per_file,
            on_schema_change: settings.on_schema_change.unwrap_or_default(),
            on_vars_change,
            full_refresh,
            memory_limit,
            cluster,
            keep_snapshots,
            parquet,
            sort_by,
            unique_key,
            deletes,
            max_deleted,
            erase_when,
            keep_history: history.is_on(),
            history_of: history.columns(),
            by_value: by_value(&settings),
            late,
            replace,
            quarantine: Quarantine {
                max,
                ..Quarantine::default()
            },
            tags,
            about: About::of(&settings),
            ..self
        })
    }
}

#[derive(Debug, Clone)]
pub struct Dag {
    /// In run order: every model comes after the models it reads.
    models: Vec<Model>,
}

impl Dag {
    /// Read the models of the project and order them.
    pub fn load(files: &ProjectFiles, sources: &BTreeSet<String>) -> Result<Self> {
        let finish = |dag, mistakes: Mistakes| mistakes.and(Ok(dag));
        Self::of_files(files, sources, |_, _| Ok(None), finish)
    }

    /// `load` with the `settings` of the models. Where a model is published is read with the types
    /// of destination in `connectors`. That setting is only in `[models.<name>]`, never in a header.
    pub(crate) fn load_with(
        files: &ProjectFiles,
        config: &Config,
        connectors: &Connectors,
    ) -> Result<Self> {
        let settings = &config.models.settings;
        let with_destination = |model: Model| {
            let publish = settings.get(&model.name).and_then(|s| s.publish.as_ref());
            let publish = publish
                .map(|publish| publish.read(connectors))
                .transpose()
                .map_err(|e| anyhow!("model '{}': publish: {e}", model.name))?
                .unwrap_or_default();
            Ok(Model { publish, ..model })
        };
        Self::of_files(
            files,
            &config.source_names(),
            |name, sql| config.expand(name, sql),
            |dag, mistakes| dag.settled(settings, mistakes, with_destination),
        )
    }

    fn of_files(
        files: &ProjectFiles,
        sources: &BTreeSet<String>,
        expand: impl Fn(&str, &str) -> Result<Option<Expanded>>,
        finish: impl FnOnce(Self, Mistakes) -> Result<Self>,
    ) -> Result<Self> {
        let files = files.models()?;
        let sql = files.iter().map(|(name, f)| (name.clone(), f.sql.clone()));
        let (dag, mistakes) = Self::read(sql.collect(), sources, expand)?;
        finish(dag, mistakes)?.map_models(|model| {
            let path = files.get(&model.name).and_then(|f| f.path.clone());
            Ok(Model { path, ..model })
        })
    }

    /// Build the graph from model name -> SQL text.
    pub fn from_sql(sql: BTreeMap<String, String>, sources: &BTreeSet<String>) -> Result<Self> {
        let (dag, mistakes) = Self::read(sql, sources, |_, _| Ok(None))?;
        mistakes.and(Ok(dag))
    }

    /// The graph of the models that can be read, and what is wrong with the others.
    fn read(
        sql: BTreeMap<String, String>,
        sources: &BTreeSet<String>,
        expand: impl Fn(&str, &str) -> Result<Option<Expanded>>,
    ) -> Result<(Self, Mistakes)> {
        let mut mistakes = Mistakes::default();
        let mut nodes = BTreeMap::new();
        for (name, text) in sql {
            let expanded = expand(&name, &text);
            let expanded = expanded.with_context(|| format!("model '{name}'"));
            let Some(expanded) = mistakes.sound(&name, expanded) else {
                continue;
            };
            let (text, shared) = match expanded {
                None => (text, None),
                Some(Expanded { sql, shared }) => (sql, Some(shared)),
            };
            let parsed = parsed(&name, &text, sources);
            if let Some((refs, header, variables)) = mistakes.sound(&name, parsed) {
                nodes.insert(name, (text, shared, refs, header, variables));
            }
        }

        let known = nodes.keys().chain(sources).map(String::as_str).collect();
        let mut models = BTreeMap::new();
        for (name, (text, shared, refs, header, variables)) in nodes.iter() {
            let refs = names_read(refs, &known).with_context(|| format!("model '{name}'"));
            let Some(refs) = mistakes.sound(name, refs) else {
                continue;
            };
            let deps = refs
                .iter()
                .filter(|r| nodes.contains_key(*r))
                .cloned()
                .collect();
            let srcs = refs
                .iter()
                .filter(|r| sources.contains(*r))
                .cloned()
                .collect();
            let model = Model {
                name: name.clone(),
                path: None,
                sql: text.clone(),
                shared: shared.clone(),
                deps,
                sources: srcs,
                partition_by: Vec::new(),
                materialization: Materialization::Table,
                lookback_days: None,
                refresh: None,
                target_rows_per_file: None,
                on_schema_change: OnSchemaChange::Fail,
                on_vars_change: OnVarsChange::Rebuild,
                full_refresh: true,
                memory_limit: None,
                cluster: None,
                keep_snapshots: None,
                parquet: ParquetWrite::default(),
                sort_by: Vec::new(),
                unique_key: Vec::new(),
                deletes: Deletes::default(),
                max_deleted: None,
                keeps: vec![],
                erase_when: None,
                keep_history: false,
                history_of: Vec::new(),
                by_value: false,
                late: None,
                replace: Replace::BeforeTests,
                quarantine: Quarantine::default(),
                tags: BTreeSet::new(),
                about: About::default(),
                publish: Vec::new(),
                variables: variables.clone(),
                vars: Values::new(),
                needed_vars: Values::new(),
                key_marks: Values::new(),
                missing_key: None,
                exact_decimals: false,
                clocks: clocks(text)?,
                header: header.clone(),
            }
            .resolve(&ModelSettings::default());
            if let Some(model) = mistakes.sound(name, model) {
                models.insert(name.clone(), model);
            }
        }
        let deps = models
            .iter()
            .map(|(name, m)| (name.as_str(), m.deps.as_slice()));
        match run_order(deps.collect()) {
            Ok(order) => {
                let models = order
                    .iter()
                    .filter_map(|name| models.remove(name))
                    .collect();
                Ok((Self { models }, mistakes))
            }
            Err(cycle) => mistakes.and(Err(cycle)),
        }
    }

    /// Apply `[models.<name>]` settings from pqflow.toml. A setting given both
    /// there and in the model's header is an error, so neither silently wins.
    pub fn with_settings(self, settings: &BTreeMap<String, ModelSettings>) -> Result<Self> {
        self.settled(settings, Mistakes::default(), Ok)
    }

    /// `with_settings`, with `change` made to each model after it. Fails with `mistakes` and
    /// those of every other model.
    fn settled(
        self,
        settings: &BTreeMap<String, ModelSettings>,
        mut mistakes: Mistakes,
        change: impl Fn(Model) -> Result<Model>,
    ) -> Result<Self> {
        let is_missing = |name: &&String| self.get(name).is_none() && !mistakes.has(name);
        let unknown = match settings.keys().find(is_missing) {
            Some(name) => Err(anyhow!(
                "[models.{name}] in pqflow.toml names no model (no {name}.sql in models/)"
            )),
            None => Ok(()),
        };
        let mut models = Vec::with_capacity(self.models.len());
        for model in self.models {
            let name = model.name.clone();
            let model = match settings.get(&name) {
                Some(config) => model.resolve(config),
                None => Ok(model),
            };
            let model = model.and_then(check_merged).and_then(&change);
            models.extend(mistakes.sound(&name, model));
        }
        mistakes.and(unknown.map(|()| Self { models }))
    }

    /// Fill the Parquet settings a model leaves unset from the top-level ones.
    /// A view writes nothing, so it keeps none.
    pub fn with_parquet_defaults(self, defaults: &ParquetWrite) -> Self {
        let models = self
            .models
            .into_iter()
            .map(|m| {
                if m.has_output() {
                    Self::inherit(m, defaults)
                } else {
                    m
                }
            })
            .collect();
        Self { models }
    }

    fn inherit(model: Model, defaults: &ParquetWrite) -> Model {
        Model {
            parquet: model.parquet.or(defaults),
            ..model
        }
    }

    /// Whether `pqflow.toml` sets `exact_decimals`: it is for the whole project.
    pub fn with_exact_decimals(mut self, on: bool) -> Self {
        for model in &mut self.models {
            model.exact_decimals = on;
        }
        self
    }

    /// Give each model the marks of its keys, before `with_vars`. Fails for one that names a key
    /// that isn't there.
    pub(crate) fn with_keys(self, keys: &Keys) -> Result<Self> {
        self.map_models(|model| {
            let uses = KeysUsed::of(&model.sql, keys);
            let KeysUsed { marks, missing } =
                uses.with_context(|| format!("model '{}'", model.name))?;
            Ok(Model {
                key_marks: marks,
                missing_key: missing,
                ..model
            })
        })
    }

    /// Give each model the values of its variables, and the values it
    /// needs through the views it reads (models are in run order).
    pub fn with_vars(self, values: &Values) -> Self {
        let mut needed: BTreeMap<String, Values> = BTreeMap::new();
        let mut models = Vec::new();
        for mut model in self.models {
            model.vars = model
                .variables
                .iter()
                .filter_map(|k| values.get(k).map(|v| (k.clone(), v.clone())))
                .collect();
            let mut all = model.vars.clone();
            all.extend(model.key_marks.clone());
            for dep in model.deps.iter().filter_map(|d| needed.get(d)) {
                all.extend(dep.clone());
            }
            model.needed_vars = all;
            // A table's output is a snapshot: only views pass their values on.
            if !model.has_output() {
                needed.insert(model.name.clone(), model.needed_vars.clone());
            }
            models.push(model);
        }
        Self { models }
    }

    /// Give each model its checks that put rows into quarantine. Fails for one that can't.
    pub(crate) fn with_quarantine(self, cfg: &Config) -> Result<Self> {
        let mut rules = quarantine::rules(cfg, |table, column| {
            self.can_leave_rows_out(cfg, table, column)
        })?;
        self.map_models(|model| {
            let rules = rules.remove(&model.name).unwrap_or_default();
            if rules.is_empty() && model.quarantine.max.is_some() {
                bail!(
                    "model '{}' sets max_quarantined, but none of its checks in [tests.{}] has \
                     severity = \"quarantine\"",
                    model.name,
                    model.name
                );
            }
            let quarantine = Quarantine {
                rules,
                ..model.quarantine
            };
            Ok(Model {
                quarantine,
                ..model
            })
        })
    }

    /// Fails unless `table` is a model with an output of its own, and its SELECT has `column`.
    fn can_leave_rows_out(&self, cfg: &Config, table: &str, column: &str) -> Result<(), String> {
        let elsewhere = "put the check on a model that reads it";
        let Some(model) = self.get(table) else {
            return Err(match cfg.sources.contains_key(table) {
                true => format!("'{table}' is a source, which pqflow only reads; {elsewhere}"),
                false => format!("'{table}' is neither a model nor a source"),
            });
        };
        if !model.has_output() {
            return Err(format!(
                "'{table}' is a view, which has no output to leave rows out of; make it a table, or \
                 {elsewhere}"
            ));
        }
        match &model.materialization {
            Materialization::Incremental { updated_at }
                if model.keep_history && [VALID_FROM, VALID_TO].contains(&column) =>
            {
                Err(format!(
                    "it is a column which keep_history fills in after the checks; check \
                     '{updated_at}' instead"
                ))
            }
            _ => Ok(()),
        }
    }

    /// Each model as `change` returns it.
    pub(crate) fn map_models(self, change: impl FnMut(Model) -> Result<Model>) -> Result<Self> {
        let models = self.models.into_iter().map(change).collect::<Result<_>>()?;
        Ok(Self { models })
    }

    pub fn models(&self) -> &[Model] {
        &self.models
    }

    pub fn get(&self, name: &str) -> Option<&Model> {
        self.models.iter().find(|m| m.name == name)
    }

    /// The models grouped into stages that can run at the same time: a model
    /// is in the stage after the latest stage of any model it reads. Each
    /// stage keeps run order.
    pub fn stages(&self) -> Vec<Vec<&Model>> {
        let mut depth: BTreeMap<&str, usize> = BTreeMap::new();
        let mut stages: Vec<Vec<&Model>> = Vec::new();
        for model in &self.models {
            let d = model
                .deps
                .iter()
                .filter_map(|dep| depth.get(dep.as_str()))
                .map(|d| d + 1)
                .max()
                .unwrap_or(0);
            depth.insert(&model.name, d);
            if stages.len() <= d {
                stages.resize_with(d + 1, Vec::new);
            }
            stages[d].push(model);
        }
        stages
    }
}

/// The tables that the SQL of the model `name` reads, its header and its variables.
fn parsed(
    name: &str,
    text: &str,
    sources: &BTreeSet<String>,
) -> Result<(BTreeSet<String>, ModelSettings, Vec<String>)> {
    if sources.contains(name) {
        bail!("model '{name}' has the same name as a source");
    }
    let refs = table_refs(text).with_context(|| format!("parsing model '{name}'"))?;
    let variables = placeholders(text).with_context(|| format!("model '{name}'"))?;
    let header =
        parse_header(text).with_context(|| format!("reading the header of model '{name}'"))?;
    Ok((refs, header, variables))
}

/// What can only be checked once the settings of the header and the config are merged.
fn check_merged(model: Model) -> Result<Model> {
    let name = &model.name;
    if model.target_rows_per_file.is_some() && !(model.writes_directory() && model.has_output()) {
        bail!(
            "model '{name}' sets target_rows_per_file but writes a single file (or, for a \
             view, nothing); it needs partition_by or materialized = incremental"
        );
    }
    let deletes_missing =
        model.deletes.missing || model.lookback_days.is_some() || model.refresh.is_some();
    if model.max_deleted.is_some() && !deletes_missing {
        bail!(
            "model '{name}' sets max_deleted, but none of delete_missing, lookback and refresh, \
             so no run deletes what its SELECT doesn't have any more"
        );
    }
    Ok(model)
}

/// The table names a SQL text reads, as DataFusion resolves them (unquoted
/// identifiers are lowercased, and only the last name part is kept). The name of
/// a CTE counts where that CTE is not in scope, as in
/// `WITH orders AS (SELECT * FROM orders)`.
pub fn table_refs(sql: &str) -> Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for statement in Parser::parse_sql(&GenericDialect {}, sql)? {
        names.extend(statement_refs(&Statement::Statement(Box::new(statement)))?);
    }
    Ok(names)
}

/// `table_refs` of one parsed statement.
pub(crate) fn statement_refs(statement: &Statement) -> Result<BTreeSet<String>> {
    let (tables, _ctes) = resolve_table_references(statement, true)?;
    Ok(tables.iter().map(|t| t.table().to_string()).collect())
}

/// `refs`, the names in a SQL text, as the project writes them. DataFusion registers the model
/// `Top` as `top`, and that is what `FROM Top` asks for. A name that is in `known` as it is comes
/// first, and one that nothing in `known` has is kept.
pub(crate) fn names_read(
    refs: &BTreeSet<String>,
    known: &BTreeSet<&str>,
) -> Result<BTreeSet<String>> {
    let name_of = |r: &String| {
        if known.contains(r.as_str()) {
            return Ok(r.clone());
        }
        let is_registered = |name: &&&str| TableReference::from(**name).table() == r;
        let mut same = known.iter().filter(is_registered);
        match (same.next(), same.next()) {
            (Some(a), Some(b)) => {
                bail!("'{a}' and '{b}' are the same table name in SQL; rename one")
            }
            (Some(name), None) => Ok(name.to_string()),
            (None, _) => Ok(r.clone()),
        }
    };
    refs.iter().map(name_of).collect()
}

/// What a model reads, looking through views.
pub(crate) struct Reads<'a> {
    pub sources: BTreeSet<&'a str>,
    /// The models with an output that it reads, by name.
    pub tables: BTreeMap<&'a str, &'a Model>,
}

pub(crate) fn reads<'a>(dag: &'a Dag, model: &'a Model) -> Reads<'a> {
    let mut sources = BTreeSet::new();
    let mut tables = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let mut todo = vec![model];
    while let Some(next) = todo.pop() {
        sources.extend(next.sources.iter().map(String::as_str));
        for dep in next.deps.iter().filter_map(|d| dag.get(d)) {
            if dep.has_output() {
                tables.insert(dep.name.as_str(), dep);
            } else if seen.insert(dep.name.as_str()) {
                todo.push(dep);
            }
        }
    }
    Reads { sources, tables }
}

/// How soon the output of `model` is another one although nothing it reads has changed.
pub(crate) fn clock(dag: &Dag, model: &Model) -> Option<Clock> {
    let read = model.deps.iter().cloned().collect();
    let views = models_read(dag, &read).into_iter();
    let views = views.filter(|m| !m.has_output());
    let asked = views.map(|view| view.clocks.anywhere);
    asked.fold(model.clocks.in_a_table, Option::max)
}

/// The models that reading `tables` reads, in run order: those named and, for a view,
/// what is behind it.
pub(crate) fn models_read<'a>(dag: &'a Dag, tables: &BTreeSet<String>) -> Vec<&'a Model> {
    let mut seen = BTreeSet::new();
    let mut todo: Vec<&str> = tables.iter().map(String::as_str).collect();
    while let Some(table) = todo.pop() {
        if let Some(model) = dag.get(table).filter(|_| seen.insert(table.to_string())) {
            if !model.has_output() {
                todo.extend(model.deps.iter().map(String::as_str));
            }
        }
    }
    let models = dag.models().iter();
    models.filter(|m| seen.contains(&m.name)).collect()
}

/// One line per model in run order: `name  <- dep, dep (source)`.
pub fn render_dag(dag: &Dag) -> String {
    let width = name_width(dag);
    dag.models().iter().map(|m| reads_line(m, width)).collect()
}

/// Width the model names are padded to so the `<-` columns line up.
pub(crate) fn name_width(dag: &Dag) -> usize {
    dag.models().iter().map(|m| m.name.len()).max().unwrap_or(0)
}

/// `name  <- dep, dep (source)` and a newline, the name padded to `width`.
pub(crate) fn reads_line(model: &Model, width: usize) -> String {
    let inputs: Vec<String> = model
        .sources
        .iter()
        .map(|s| format!("{s} (source)"))
        .chain(model.deps.iter().cloned())
        .collect();
    let inputs = if inputs.is_empty() {
        "(nothing)".to_string()
    } else {
        inputs.join(", ")
    };
    format!("{:<width$}  <- {inputs}\n", model.name)
}
