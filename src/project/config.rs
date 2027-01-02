//! `pqflow.toml`: the file, and how it is loaded. Each table of it has a module.
//!
//! Nothing under `config` imports `dag`, `settings`, `vars` or `publish`: they all read
//! it, so an import the other way is a loop. `connector` is the other way round: it says what
//! a type of source needs, and `config` is given the types.

mod cluster;
mod columns;
mod connections;
mod expansion;
mod functions;
mod header;
mod keys;
mod models;
mod publish;
mod sources;
mod tests;
mod unknown;
mod values;
pub(crate) mod vars;

pub use cluster::{Cluster, ClusterRule};
pub use columns::{ColumnNotes, Columns};
pub use functions::Functions;
pub(crate) use functions::{Expanded, Shared};
pub use header::{header_keys, parse_header};
pub(crate) use header::{header_lines, without_notes};
pub use keys::Keys;
pub use models::{
    KeepHistory, Materialized, ModelSettings, Models, OnSchemaChange, OnVarsChange, RefreshTier,
    Replace,
};
pub(crate) use publish::SHAPE as PUBLISH_SHAPE;
pub use publish::{Publish, RawPublish};
pub(crate) use sources::{found, FileOf};
pub use sources::{
    ColumnFreshness, Compression, Connector, Encoding, FileFormat, FileSource, Freshness, Layout,
    Place, SampleBy, Source, SourceFormat, Sources, Written, XmlPath, XmlRows, XmlValue,
};
pub use tests::{Bound, Check, Metric, Severity, TestCheck, Tests, UnitTest};
pub use values::{bad_memory_limit, MemoryLimit, RawLimit, RawQuota, RawRows, RawText};

use crate::events::event::Events;
use crate::project::connector::Connectors;
use crate::project::files::ProjectFiles;
use crate::util::connection_text::{has_written_password, is_secret};
use anyhow::{Context, Result};
use expansion::expand_table;
use models::{default_keep_snapshots, keep_runs};
use serde::Deserialize;
use sources::sources;
use std::collections::{BTreeMap, BTreeSet};
use std::env::VarError;
use tests::tests;
use values::memory_limit;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default = "default_output_dir")]
    pub output_dir: String,
    /// table name -> path (relative to project dir), as a string or
    /// `{ path, freshness, format, has_header, delimiter }`, or a connector as
    /// `{ type, ... }`. Read by `load_with`, which is given the types.
    #[serde(skip)]
    pub sources: Sources,
    /// Per-model settings as `[models.<name>]`, plus the pre-M2 `order` list.
    #[serde(default)]
    pub models: Models,
    /// table -> column -> checks, e.g. `[tests.stg_orders] order_id = ["not_null"]`
    #[serde(default, deserialize_with = "tests")]
    pub tests: Tests,
    /// `[columns.<table>]`: what its columns mean, their tags and their masks.
    #[serde(default)]
    pub columns: Columns,
    /// Named aggregates as `[metrics.<name>]`, run by `pqflow metric`.
    #[serde(default)]
    pub metrics: BTreeMap<String, Metric>,
    /// Model unit tests as `[unit_tests.<name>]`, run by `pqflow test`.
    #[serde(default)]
    pub unit_tests: BTreeMap<String, UnitTest>,
    /// Memory `pqflow run` may use for DataFusion's operators, such as `"2GB"`.
    #[serde(default, deserialize_with = "memory_limit")]
    pub memory_limit: Option<MemoryLimit>,
    /// The Ballista cluster large models run their SELECT on.
    #[serde(default)]
    pub cluster: Option<Cluster>,
    /// How many replaced outputs each model keeps; a model's own setting wins.
    #[serde(default, deserialize_with = "default_keep_snapshots")]
    pub keep_snapshots: u32,
    /// How many runs `<output_dir>/.runs/` has the result of.
    #[serde(default, deserialize_with = "keep_runs")]
    pub keep_runs: u32,
    /// Lock a remote `output_dir` while a command writes to it. A local one always is.
    #[serde(default)]
    pub remote_lock: bool,
    /// Whether a number with a point is a `DECIMAL` where it is calculated with one.
    #[serde(default)]
    pub exact_decimals: bool,
    /// Whether `run --test` tests a source before the models that read it.
    #[serde(default = "default_test_sources")]
    pub test_sources: bool,
    /// Parquet write defaults for every model that doesn't set its own.
    #[serde(default)]
    pub compression: Option<String>,
    #[serde(default)]
    pub max_row_group_size: Option<RawRows>,
    #[serde(default)]
    pub bloom_filter_columns: Option<Vec<String>>,
    #[serde(default)]
    pub statistics: Option<String>,
    #[serde(default)]
    pub max_page_rows: Option<RawRows>,
    #[serde(default)]
    pub writer_version: Option<RawText>,
    /// Only a model sets `encodings`; kept here so `pqflow.toml` can refuse it by name.
    #[serde(default)]
    pub encodings: Option<BTreeMap<String, RawText>>,
    /// `[vars]` defaults for `$key` in model SQL, as written.
    #[serde(default)]
    pub vars: BTreeMap<String, toml::Value>,
    /// `[functions]`: expressions that SQL uses by name.
    #[serde(default)]
    pub functions: Functions,
    /// `[keys]` for `hmac` in SQL. Read by `parse`, which never puts a value into a message.
    #[serde(skip)]
    pub(crate) keys: Keys,
}

fn default_output_dir() -> String {
    "target/pqflow".into()
}

fn default_test_sources() -> bool {
    true
}

impl Config {
    pub fn load(files: &ProjectFiles, connectors: &Connectors, events: &Events) -> Result<Self> {
        let lookup = |name: &str| match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(VarError::NotPresent) => Ok(None),
            Err(e) => Err(e),
        };
        Self::load_with(files, connectors, lookup, events)
    }

    /// `load` with the variable lookup injected. `${NAME}` and `${NAME:-default}`
    /// are expanded in `output_dir`, the source paths, the keys a connector names,
    /// `[cluster].scheduler` and the `memory_limit`s, after parsing, so a value can't change the TOML around it.
    pub fn load_with(
        files: &ProjectFiles,
        connectors: &Connectors,
        lookup: impl Fn(&str) -> Result<Option<String>, VarError>,
        events: &Events,
    ) -> Result<Self> {
        connectors.check()?;
        let (text, shown) = files.config()?;
        let parsed = Self::parse(&text, connectors, lookup, events);
        let cfg = parsed.with_context(|| format!("parsing {shown}"))?;
        if cfg.has_legacy_order() {
            events.warn(format!(
                "{shown}: [models].order is ignored; run order is now inferred from each \
                 model's SQL. Remove it to silence this warning."
            ));
        }
        Ok(cfg)
    }

    fn parse(
        text: &str,
        connectors: &Connectors,
        lookup: impl Fn(&str) -> Result<Option<String>, VarError>,
        events: &Events,
    ) -> Result<Self> {
        let mut table: toml::Table = parse_toml(text)?;
        unknown::refuse(&table)?;
        warn_written_passwords(&table, events);
        let keys = Keys::take(&mut table, &lookup)?;
        let named = connections::fill_in(&mut table, connectors)?;
        expand_table(&mut table, connectors, &named, &lookup)?;
        // Through text, not `Value::try_into`, which would turn a TOML date in
        // `[vars]` into a string and hide the error `vars` reports for it.
        // The text is regenerated, so its line numbers mean nothing: keep the message only.
        let expanded = toml::to_string(&table)?;
        let mut cfg: Self =
            toml::from_str(&expanded).map_err(|e| anyhow::anyhow!("{}", e.message()))?;
        cfg.sources = read_sources(&table, connectors)?;
        cfg.keys = keys;
        crate::storage::web::refuse_output_dir(&cfg.output_dir).map_err(anyhow::Error::msg)?;
        Ok(cfg)
    }

    /// The SQL of the model `name` with its masks and functions in it, when it has any.
    pub(crate) fn expand(&self, name: &str, sql: &str) -> Result<Option<Expanded>> {
        columns::expand((&self.columns, &self.functions), name, sql)
    }

    pub fn has_legacy_order(&self) -> bool {
        self.models.order.is_some()
    }

    pub fn source_names(&self) -> BTreeSet<String> {
        self.sources.keys().cloned().collect()
    }
}

fn read_sources(table: &toml::Table, connectors: &Connectors) -> Result<Sources> {
    let Some(entries) = table.get("sources") else {
        return Ok(Sources::default());
    };
    let entries = entries
        .clone()
        .try_into()
        .map_err(|e| anyhow::anyhow!("{}", e.message()))?;
    sources(entries, connectors).map_err(anyhow::Error::msg)
}

/// Parses pqflow.toml. The error leaves out the line it is about when that line
/// may hold a database password, a token or a key.
fn parse_toml(text: &str) -> Result<toml::Table> {
    toml::from_str(text).map_err(|e: toml::de::Error| {
        let at = e.span().map_or(0, |span| span.start.min(text.len()));
        let start = text[..at].rfind('\n').map_or(0, |i| i + 1);
        let line = text[start..].lines().next().unwrap_or_default();
        let line = line.to_ascii_lowercase();
        let mut above = text[..start].lines().rev().map(str::trim_start);
        let table = above.find(|line| line.starts_with('[')).unwrap_or_default();
        let secrets = [
            "://", "token", "headers", "options", "secret", "password", "keys",
        ];
        if table.contains("keys") || secrets.iter().any(|secret| line.contains(secret)) {
            let number = text[..start].lines().count() + 1;
            return anyhow::anyhow!("line {number} is not valid TOML");
        }
        e.into()
    })
}

fn warn_written_oauth(owner: &str, oauth: Option<&toml::Value>, events: &Events) {
    for key in ["client_secret", "refresh_token"] {
        let value = oauth.and_then(|oauth| oauth.get(key)?.as_str());
        if value.is_some_and(|text| !text.contains("${")) {
            events.warn(format!(
                "{owner}: the {key} of oauth is written in pqflow.toml; put it in an \
                 environment variable and write ${{NAME}} instead"
            ));
        }
    }
}

fn warn_written_passwords(table: &toml::Table, events: &Events) {
    let entries = |key: &str| table.get(key).and_then(toml::Value::as_table);
    let sources = entries("sources").into_iter().flatten();
    let connections = entries("connections").into_iter().flatten();
    let sources = sources.map(|(name, source)| (format!("source '{name}'"), source));
    let connections = connections.map(|(name, keys)| (format!("connection '{name}'"), keys));
    for (owner, source) in sources.chain(connections) {
        let connection = source.get("connection").and_then(toml::Value::as_str);
        if connection.is_some_and(has_written_password) {
            events.warn(format!(
                "{owner}: the connection has a password written in pqflow.toml; \
                 put it in an environment variable and write ${{NAME}} instead"
            ));
        }
        warn_written_oauth(&owner, source.get("oauth"), events);
        let options = source.get("options").and_then(toml::Value::as_table);
        for (key, value) in options.into_iter().flatten() {
            if is_secret(key) && value.as_str().is_some_and(|text| !text.contains("${")) {
                events.warn(format!(
                    "{owner}: the option \"{key}\" looks like a secret and is written in \
                     pqflow.toml; put it in an environment variable and write ${{NAME}} instead"
                ));
            }
        }
    }
    let Some(toml::Value::Table(models)) = table.get("models") else {
        return;
    };
    for (name, model) in models {
        let publish = model.get("publish").map(publish::entries);
        for (_, publish) in publish.unwrap_or_default() {
            warn_written_login(name, publish, events);
        }
    }
}

fn warn_written_login(name: &str, publish: &toml::Table, events: &Events) {
    warn_written_oauth(&format!("model '{name}'"), publish.get("oauth"), events);
    let publish = |key| publish.get(key)?.as_str();
    if publish("token").is_some_and(|token| !token.contains("${")) {
        events.warn(format!(
            "model '{name}': the publish token is written in pqflow.toml; put it in an \
             environment variable and write ${{NAME}} instead"
        ));
    }
    let connection = publish("connection");
    if connection.is_some_and(has_written_password) {
        events.warn(format!(
            "model '{name}': the publish connection has a password written in \
             pqflow.toml; put it in an environment variable and write ${{NAME}} instead"
        ));
    }
}
