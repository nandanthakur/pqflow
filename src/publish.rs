//! `[models.<name>] publish`: after a run builds a model, its output is copied
//! into a Postgres table. The Parquet output stays the real one, so a failed
//! publish loses nothing and is retried from it.
//!
//! `postgres` does the writing. The run state records which output went to
//! which table, so a rollback, a crash or a new target shows as not published. The
//! update by key is used only when the table holds the output a merge started from.

#[cfg(feature = "postgres")]
mod postgres;

use crate::config::{schema_and_table, Config, Publish};
use crate::dag::{Dag, Model};
use crate::database::postgres::TYPE as POSTGRES;
use crate::database::{Connection, DatabaseAt};
use crate::report::{duration, thousands};
use crate::settings::Materialization;
use crate::sql::newer_than;
use crate::vars;
use anyhow::{bail, Context, Result};
use datafusion::common::ScalarValue;
use datafusion::prelude::{cast, ident, DataFrame, Expr, SessionContext};
#[cfg(feature = "postgres")]
use postgres::write_rows;
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::time::Instant;

impl Publish {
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
        for (name, database) in cfg.sources.databases() {
            let DatabaseAt::Server(connection) = &database.at else {
                continue;
            };
            if *database.kind == POSTGRES && Target::of(connection, &database.table) == target {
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

/// What a publish wrote.
struct Written {
    rows: u64,
    /// The whole table was replaced, not only the changed rows updated.
    replaced: bool,
}

/// `check_supported` stops the run before this.
#[cfg(not(feature = "postgres"))]
async fn write_rows(
    _model: &Model,
    _publish: &Publish,
    _all: DataFrame,
    _changed: Option<DataFrame>,
) -> Result<Written> {
    bail!("this build has no Postgres support")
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
    let written = write_rows(model, publish, all, changed)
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
