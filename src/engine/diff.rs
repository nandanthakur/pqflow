//! `pqflow diff`: how the output of a model differs from the one in another `output_dir`, such as
//! that of production before a change goes live. It only reads.
//!
//! With a `unique_key` the rows are paired by it, which finds those that have other values. Without
//! one, or when a key is repeated, a row is the same if all its values are, and it counts how
//! often each is there. `EXCEPT ALL` doesn't: DataFusion runs it as an anti join, for which a
//! row that is there twice is the same as one that is there once.

use crate::engine::defer::place;
use crate::inputs::sources::output_context;
use crate::outputs::output::Output;
use crate::outputs::state::read_saved;
use crate::project::dag::Model;
use crate::project::history::output_key;
use crate::project::loaded::Loaded;
use crate::project::output_paths::{output_in, output_root};
use crate::storage::location::register_object_stores;
use crate::util::sql::quote_ident;
use crate::util::units::thousands;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, UInt64Type};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::{DataFrame, SessionContext};
use std::collections::BTreeMap;
use std::fmt;

/// How many rows of each kind are shown.
const SHOWN: usize = 5;

/// How the output of a model differs from the one in another `output_dir`. Its text is what
/// `pqflow diff` prints.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Diff {
    pub model: String,
    /// The other `output_dir`, as it was given.
    pub there: String,
    pub rows_here: u64,
    pub rows_there: u64,
    pub only_here: u64,
    pub only_there: u64,
    /// The rows with a key that both have and another value in some column. 0 for a model without
    /// `unique_key`, where such a row is one only here and one only there.
    pub changed: u64,
    /// How many of `changed` have another value in each column, for those that have any.
    pub changed_columns: BTreeMap<String, u64>,
    pub columns_only_here: Vec<String>,
    pub columns_only_there: Vec<String>,
    /// The columns with another type, and their types here and there. Their values are compared in
    /// a type that has both.
    pub types: BTreeMap<String, (DataType, DataType)>,
    /// A few rows of each kind.
    pub examples: Examples,
}

/// A few rows of each kind of difference.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Examples {
    pub only_here: Vec<RecordBatch>,
    pub only_there: Vec<RecordBatch>,
    /// The key, and each column of `changed_columns` twice.
    pub changed: Vec<RecordBatch>,
}

impl Diff {
    /// Whether both have the same columns, types and rows. The order of the rows doesn't count.
    pub fn is_same(&self) -> bool {
        self.has_same_rows() && self.has_same_columns()
    }

    fn has_same_rows(&self) -> bool {
        self.only_here + self.only_there + self.changed == 0
    }

    fn has_same_columns(&self) -> bool {
        self.columns_only_here.is_empty()
            && self.columns_only_there.is_empty()
            && self.types.is_empty()
    }
}

/// The names of the two tables that the queries here read.
const HERE: &str = "here";
const THERE: &str = "there";

pub(crate) async fn diff(loaded: &Loaded, name: &str, from: &str) -> Result<Diff> {
    let model = loaded.dag().get(name);
    let model = model.with_context(|| format!("unknown model '{name}'"))?;
    if !model.has_output() {
        bail!("'{name}' is a view and has no output; compare a model that reads it");
    }
    let (root, there) = (output_root(loaded)?, place(loaded, from, from)?);
    let ctx = output_context(loaded, loaded.config().memory_limit.as_ref())?;
    register_object_stores(&ctx, [&there])?;
    let own = Output::saved(loaded, &read_saved(&ctx, &root).await?, model)?;
    if !own.is_built(&ctx).await? {
        bail!("model '{name}' has not been built; run `pqflow run` first");
    }
    let state = read_saved(&ctx, &there).await?;
    let listed = state.output_list(name).map(<[_]>::to_vec);
    let other = Output::new(model, output_in(&there, model), listed);
    if !other.is_built(&ctx).await? {
        let (own, as_other) = match model.writes_directory() {
            true => ("folder", ("file", format!("{name}.parquet"))),
            false => ("file", ("folder", name.to_string())),
        };
        if there.join(&as_other.1).exists(&ctx).await? {
            bail!(
                "model '{name}' is a {} in {from} and a {own} here, as its settings have changed; \
                 the two can't be compared",
                as_other.0
            );
        }
        bail!("model '{name}' has not been built in {from}");
    }
    for (table, output) in [(HERE, &own), (THERE, &other)] {
        let rows = output.read(&ctx).await;
        let rows = rows.with_context(|| format!("reading {}", output.location))?;
        ctx.register_table(table, rows.into_view())?;
    }
    let compared = Compared::new(ctx, model, from).await?;
    let result = compared.diff().await;
    result.with_context(|| format!("comparing '{name}' with the one in {from}"))
}

/// The two outputs, registered as `here` and `there`.
struct Compared {
    ctx: SessionContext,
    /// What is known from the columns.
    found: Diff,
    /// The columns that both have.
    columns: Vec<String>,
    /// Those that identify a row on both sides. Empty if none do.
    key: Vec<String>,
}

impl Compared {
    async fn new(ctx: SessionContext, model: &Model, from: &str) -> Result<Self> {
        let (here, there) = (ctx.table(HERE).await?, ctx.table(THERE).await?);
        let columns = |rows: &DataFrame| -> Vec<(String, DataType)> {
            let fields = rows.schema().fields().iter();
            fields
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect()
        };
        let (here, there) = (columns(&here), columns(&there));
        let only = |of: &[(String, DataType)], other: &[(String, DataType)]| -> Vec<String> {
            let names = of.iter().map(|(name, _)| name);
            let only = names.filter(|name| !other.iter().any(|(n, _)| n == *name));
            only.cloned().collect()
        };
        let mut found = Diff {
            model: model.name.clone(),
            there: from.to_string(),
            columns_only_here: only(&here, &there),
            columns_only_there: only(&there, &here),
            ..Diff::default()
        };
        let mut columns = Vec::new();
        for (name, own) in here {
            let Some((_, other)) = there.iter().find(|(n, _)| *n == name) else {
                continue;
            };
            if own != *other {
                found.types.insert(name.clone(), (own, other.clone()));
            }
            columns.push(name);
        }
        ensure!(
            !columns.is_empty(),
            "model '{}' has no column in common with the one in {from}",
            model.name
        );
        let mut compared = Self {
            ctx,
            found,
            columns,
            key: Vec::new(),
        };
        let key = output_key(model);
        if !key.is_empty() && key.iter().all(|c| compared.columns.contains(c)) {
            let is_unique = compared.is_unique(HERE, &key).await?;
            if is_unique && compared.is_unique(THERE, &key).await? {
                compared.key = key.into_owned();
            }
        }
        Ok(compared)
    }

    async fn is_unique(&self, table: &str, key: &[String]) -> Result<bool> {
        let key = list(key.iter().map(|c| quote_ident(c)));
        let repeated = format!("SELECT 1 FROM {table} GROUP BY {key} HAVING count(*) > 1 LIMIT 1");
        Ok(self.ctx.sql(&repeated).await?.count().await? == 0)
    }

    async fn diff(mut self) -> Result<Diff> {
        self.found.rows_here = self.count(HERE).await?;
        self.found.rows_there = self.count(THERE).await?;
        match self.key.is_empty() {
            true => self.by_whole_rows().await?,
            false => self.by_key().await?,
        }
        Ok(self.found)
    }

    async fn count(&self, table: &str) -> Result<u64> {
        Ok(self.ctx.table(table).await?.count().await? as u64)
    }

    async fn rows(&self, sql: &str) -> Result<Vec<RecordBatch>> {
        let batches = self.ctx.sql(sql).await?.collect().await?;
        Ok(batches.into_iter().filter(|b| b.num_rows() > 0).collect())
    }

    /// The numbers in the one row that `sql` returns.
    async fn numbers(&self, sql: &str) -> Result<Vec<u64>> {
        let rows = self.rows(sql).await?;
        let row = rows.first().context("a count returned no row")?;
        let columns = row.columns().iter();
        Ok(columns
            .map(|c| c.as_primitive::<UInt64Type>().value(0))
            .collect())
    }

    async fn by_whole_rows(&mut self) -> Result<()> {
        // By place, as a column can have any name.
        let named = |table: &str, here: u8| {
            let columns = self.columns.iter().enumerate();
            let columns = columns.map(|(i, c)| format!("{} AS c{i}", quote_ident(c)));
            let there = 1 - here;
            format!(
                "SELECT {}, {here} AS here, {there} AS there FROM {table}",
                list(columns)
            )
        };
        let places = list((0..self.columns.len()).map(|i| format!("c{i}")));
        let differing = format!(
            "SELECT {places}, sum(here) - sum(there) AS more \
             FROM ({} UNION ALL {}) GROUP BY {places} HAVING sum(here) <> sum(there)",
            named(HERE, 1),
            named(THERE, 0)
        );
        let sum = |of: &str| {
            format!("arrow_cast(coalesce(sum(CASE WHEN {of} > 0 THEN {of} END), 0), 'UInt64')")
        };
        let counts = format!(
            "SELECT {}, {} FROM ({differing})",
            sum("more"),
            sum("-more")
        );
        let counts = self.numbers(&counts).await?;
        (self.found.only_here, self.found.only_there) = (counts[0], counts[1]);
        let back = self.columns.iter().enumerate();
        let back = list(back.map(|(i, c)| format!("c{i} AS {}", quote_ident(c))));
        for (sign, count) in [(">", self.found.only_here), ("<", self.found.only_there)] {
            if count == 0 {
                continue;
            }
            let rows = format!(
                "SELECT {back} FROM ({differing}) WHERE more {sign} 0 ORDER BY {places} LIMIT {SHOWN}"
            );
            let rows = self.rows(&rows).await?;
            match sign {
                ">" => self.found.examples.only_here = rows,
                _ => self.found.examples.only_there = rows,
            }
        }
        Ok(())
    }

    async fn by_key(&mut self) -> Result<()> {
        let key = self.key.iter().map(|c| quote_ident(c));
        let on = key
            .clone()
            .map(|c| format!("h.{c} IS NOT DISTINCT FROM t.{c}"));
        let on = on.collect::<Vec<_>>().join(" AND ");
        let values = self.columns.iter().filter(|c| !self.key.contains(c));
        let values: Vec<&String> = values.collect();
        let differs = |c: &String| {
            let c = quote_ident(c);
            format!("h.{c} IS DISTINCT FROM t.{c}")
        };
        for (table, other) in [(HERE, THERE), (THERE, HERE)] {
            let only = format!("FROM {table} AS h LEFT ANTI JOIN {other} AS t ON {on}");
            let counts = format!("SELECT arrow_cast(count(*), 'UInt64') {only}");
            let count = self.numbers(&counts).await?[0];
            let columns = list(self.columns.iter().map(|c| format!("h.{}", quote_ident(c))));
            let order = list(key.clone().map(|c| format!("h.{c}")));
            let rows = match count {
                0 => Vec::new(),
                _ => {
                    let rows = format!("SELECT {columns} {only} ORDER BY {order} LIMIT {SHOWN}");
                    self.rows(&rows).await?
                }
            };
            match table {
                HERE => (self.found.only_here, self.found.examples.only_here) = (count, rows),
                _ => (self.found.only_there, self.found.examples.only_there) = (count, rows),
            }
        }
        if values.is_empty() {
            return Ok(());
        }
        let any = values.iter().map(|c| differs(c));
        let any = any.collect::<Vec<_>>().join(" OR ");
        let pairs = format!("FROM {HERE} AS h JOIN {THERE} AS t ON {on} WHERE {any}");
        let each = values.iter().map(|c| {
            let differs = differs(c);
            format!("arrow_cast(count(CASE WHEN {differs} THEN 1 END), 'UInt64')")
        });
        let counts = ["arrow_cast(count(*), 'UInt64')".to_string()].into_iter();
        // A name for each, as two columns of one name are an error.
        let counts = counts.chain(each).enumerate();
        let counts = list(counts.map(|(i, count)| format!("{count} AS n{i}")));
        let counts = self.numbers(&format!("SELECT {counts} {pairs}")).await?;
        self.found.changed = counts[0];
        let counts = values.iter().zip(&counts[1..]).filter(|(_, n)| **n > 0);
        self.found.changed_columns = counts.map(|(c, n)| (c.to_string(), *n)).collect();
        if self.found.changed == 0 {
            return Ok(());
        }
        let in_there = in_folder(&self.found.there);
        let changed = values
            .iter()
            .filter(|c| self.found.changed_columns.contains_key(**c));
        let changed = changed.flat_map(|c| {
            let name = quote_ident(c);
            [
                format!("h.{name} AS {}", quote_ident(&format!("{c} here"))),
                format!("t.{name} AS {}", quote_ident(&format!("{c} {in_there}"))),
            ]
        });
        let columns = list(key.clone().map(|c| format!("h.{c}")).chain(changed));
        let order = list(key.map(|c| format!("h.{c}")));
        let rows = format!("SELECT {columns} {pairs} ORDER BY {order} LIMIT {SHOWN}");
        self.found.examples.changed = self.rows(&rows).await?;
        Ok(())
    }
}

fn list(parts: impl Iterator<Item = String>) -> String {
    parts.collect::<Vec<_>>().join(", ")
}

fn in_folder(there: &str) -> String {
    format!("in {there}")
}

fn rows(count: u64) -> String {
    match count {
        1 => "1 row".to_string(),
        n => format!("{} rows", thousands(n)),
    }
}

impl fmt::Display for Diff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (here, there) = (rows(self.rows_here), rows(self.rows_there));
        let in_there = in_folder(&self.there);
        if self.is_same() {
            let model = &self.model;
            return writeln!(
                f,
                "{model}: {here} here and {in_there}, without a difference"
            );
        }
        writeln!(f, "{}: {here} here, {there} {in_there}", self.model)?;
        for column in &self.columns_only_here {
            writeln!(f, "column {column} is only here")?;
        }
        for column in &self.columns_only_there {
            writeln!(f, "column {column} is only {in_there}")?;
        }
        for (column, (own, other)) in &self.types {
            writeln!(f, "column {column} is {own} here, and {other} {in_there}")?;
        }
        if self.has_same_rows() {
            return writeln!(f, "the rows are the same in the columns that both have");
        }
        let is = |count| if count == 1 { "is" } else { "are" };
        let columns = self.changed_columns.iter();
        let columns = list(columns.map(|(c, n)| format!("{c} in {}", thousands(*n))));
        let has = if self.changed == 1 { "has" } else { "have" };
        let examples = &self.examples;
        for (count, what, examples) in [
            (
                self.only_here,
                format!("{} only here", is(self.only_here)),
                &examples.only_here,
            ),
            (
                self.only_there,
                format!("{} only {in_there}", is(self.only_there)),
                &examples.only_there,
            ),
            (
                self.changed,
                format!("{has} other values ({columns})"),
                &examples.changed,
            ),
        ] {
            if count == 0 {
                continue;
            }
            let shown: usize = examples.iter().map(RecordBatch::num_rows).sum();
            let such_as = if count > shown as u64 {
                ", such as"
            } else {
                ""
            };
            writeln!(f, "{} {what}{such_as}:", rows(count))?;
            let table = pretty_format_batches(examples).map_err(|_| fmt::Error)?;
            writeln!(f, "{table}")?;
        }
        Ok(())
    }
}
