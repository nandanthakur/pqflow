//! `[models.<name>] publish`: after a run builds a model, its output is copied
//! into a Postgres table. The Parquet output stays the real one, so a failed
//! publish loses nothing and is retried from it.

use crate::config::{is_table_name, Config, Database, DatabaseKind};
use crate::dag::{Dag, Model};
use crate::database::{self, Connection};
use crate::report::{duration, thousands};
use crate::settings::Materialization;
use crate::sql::newer_than;
use crate::vars;
use anyhow::{bail, Context, Result};
use datafusion::common::ScalarValue;
use datafusion::prelude::{cast, ident, DataFrame, Expr, SessionContext};
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::time::Instant;

/// The longest name Postgres keeps; it silently cuts a longer one.
pub(crate) const MAX_NAME: usize = 63;

const DEFAULT_SCHEMA: &str = "public";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    /// As written, with or without a schema.
    pub table: String,
    pub(crate) connection: Connection,
}

/// What a publish wrote.
pub(crate) struct Written {
    pub rows: u64,
    /// The whole table was replaced, not only the changed rows updated.
    pub replaced: bool,
}

impl Publish {
    /// The error starts where "publish " ends, and never quotes the connection.
    pub(crate) fn parse(value: &toml::Value) -> Result<Self, String> {
        const SHAPE: &str = "must look like { type = \"postgres\", connection = \"${NAME}\", \
                             table = \"schema.table\" }";
        let table = value.as_table().ok_or(SHAPE)?;
        let known = ["type", "connection", "table"];
        if let Some(key) = table.keys().find(|k| !known.contains(&k.as_str())) {
            return Err(format!("has an unknown key '{key}'; it {SHAPE}"));
        }
        let text = |key: &str| match table.get(key) {
            Some(toml::Value::String(text)) => Ok(text.as_str()),
            Some(_) => Err(format!("{key} must be a string")),
            None => Err(format!("needs a {key}; it {SHAPE}")),
        };
        if text("type")? != DatabaseKind::Postgres.name() {
            return Err("type must be \"postgres\"".into());
        }
        let name = text("table")?;
        if !is_table_name(name) || name.split('.').any(|part| part.len() > MAX_NAME) {
            return Err(format!(
                "table \"{name}\" must be an identifier (letters, digits and _, not starting \
                 with a digit, at most {MAX_NAME} characters), optionally prefixed with one \
                 schema name and a dot"
            ));
        }
        Ok(Self {
            table: name.to_string(),
            connection: Connection::parse(DatabaseKind::Postgres, text("connection")?)?,
        })
    }

    #[cfg_attr(not(feature = "postgres"), allow(dead_code))]
    pub(crate) fn schema_and_table(&self) -> (&str, &str) {
        schema_and_table(&self.table)
    }

    fn target(&self) -> Target<'_> {
        Target::of(&self.connection, &self.table)
    }

    /// Differs when the table, the server or the key differs, and holds no
    /// part of the login.
    fn target_id(&self, unique_key: &[String]) -> String {
        let mut hasher = DefaultHasher::new();
        format!("{:?} {unique_key:?}", self.target()).hash(&mut hasher);
        format!("{:016x}", hasher.finish())
    }

    /// The record of publishing the output `output`.
    pub(crate) fn record(&self, model: &Model, output: String) -> Published {
        Published {
            table: self.table.clone(),
            target: self.target_id(&model.unique_key),
            output,
        }
    }
}

/// One successful publish: which output went to which table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Published {
    /// For whoever reads the file; `target` also covers the server.
    pub table: String,
    pub target: String,
    /// `output_id` of the output that was published.
    pub output: String,
}

fn schema_and_table(name: &str) -> (&str, &str) {
    name.split_once('.').unwrap_or((DEFAULT_SCHEMA, name))
}

/// One table of one server, whoever logs in.
#[derive(Debug, PartialEq, Eq)]
struct Target<'a> {
    host: String,
    port: u16,
    database: &'a str,
    table: (&'a str, &'a str),
}

impl<'a> Target<'a> {
    fn of(connection: &'a Connection, table: &'a str) -> Self {
        Self {
            host: connection.host.to_ascii_lowercase(),
            port: connection.port,
            database: &connection.database,
            table: schema_and_table(table),
        }
    }
}

/// Two models must not replace each other's rows, and no model may write to
/// a table the project reads.
pub(crate) fn validate(cfg: &Config, dag: &Dag) -> Result<()> {
    let mut models: Vec<(&Model, &Publish)> = dag
        .models()
        .iter()
        .filter_map(|m| Some((m, m.publish.as_ref()?)))
        .collect();
    models.sort_by_key(|(m, _)| &m.name);
    for (i, (model, publish)) in models.iter().enumerate() {
        let target = publish.target();
        if let Some((other, _)) = models[..i].iter().find(|(_, p)| p.target() == target) {
            bail!(
                "models '{}' and '{}' both publish to the table {}",
                other.name,
                model.name,
                publish.table
            );
        }
        for (name, source) in cfg.sources.iter() {
            let Some(Database {
                kind: DatabaseKind::Postgres,
                table,
                server: Some(connection),
            }) = &source.database
            else {
                continue;
            };
            if Target::of(connection, table) == target {
                bail!(
                    "model '{}' publishes to the table {}, which is source '{name}'",
                    model.name,
                    publish.table
                );
            }
        }
    }
    Ok(())
}

/// Fails before anything is built when this build can't publish.
pub(crate) fn check_supported<'a>(mut models: impl Iterator<Item = &'a Model>) -> Result<()> {
    if cfg!(feature = "postgres") {
        return Ok(());
    }
    match models.find(|m| m.publish.is_some()) {
        Some(model) => bail!(
            "model '{}' publishes to Postgres, but this build has no Postgres support; rebuild \
             with `cargo build --features postgres`",
            model.name
        ),
        None => Ok(()),
    }
}

/// Copies the model's output, as registered in `ctx`, into its table and
/// returns the line to print. With `since`, the watermark of the output the
/// table holds, only the rows a merge added or replaced are written.
pub(crate) async fn publish(
    ctx: &SessionContext,
    model: &Model,
    publish: &Publish,
    since: Option<&ScalarValue>,
    name_width: usize,
) -> Result<String> {
    let started = Instant::now();
    let table = &publish.table;
    let failed = || format!("publishing model '{}' to the table {table}", model.name);
    let all = output_rows(ctx, model).await.with_context(failed)?;
    let changed = match (&model.materialization, since) {
        (Materialization::Incremental { updated_at }, Some(since)) => Some(
            all.clone()
                .filter(newer_than(updated_at, since.clone(), true))
                .with_context(failed)?,
        ),
        _ => None,
    };
    let written = database::publish(model, publish, all, changed)
        .await
        .with_context(failed)?;
    let rows = thousands(written.rows);
    let what = match written.replaced {
        true => format!("published {rows} rows to {table}"),
        false => format!("updated {rows} rows in {table}"),
    };
    Ok(format!(
        "→ {:<name_width$}  {what}  {}",
        model.name,
        duration(started.elapsed())
    ))
}

/// The output's rows in the types the model's SELECT gives them: partition
/// columns read back as text when an older version wrote them.
async fn output_rows(ctx: &SessionContext, model: &Model) -> Result<DataFrame> {
    let name = model.name.as_str();
    let built = ctx.table_exist(name)?;
    if built && model.partition_by.is_empty() {
        return Ok(ctx.table(name).await?);
    }
    let planned = vars::bind(ctx.sql(&model.sql).await?, model)?;
    // An output with no files left is not registered; it publishes no rows.
    if !built {
        return Ok(planned.limit(0, Some(0))?);
    }
    let types: BTreeMap<&str, _> = planned
        .schema()
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type()))
        .collect();
    let rows = ctx.table(name).await?;
    let columns: Vec<Expr> = rows
        .schema()
        .fields()
        .iter()
        .map(|f| {
            let column = f.name();
            match types.get(column.as_str()) {
                Some(data_type) if model.partition_by.contains(column) => {
                    cast(ident(column), (*data_type).clone()).alias(column)
                }
                _ => ident(column),
            }
        })
        .collect();
    Ok(rows.select(columns)?)
}
