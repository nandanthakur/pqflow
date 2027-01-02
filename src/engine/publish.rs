//! `[models.<name>] publish`: after a run builds a model, its output is copied
//! into a table or a file elsewhere, or sent to a web server. The Parquet output stays the real one, so a failed
//! publish loses nothing and is retried from it.
//!
//! The model's `Destination` does the writing. The run state records which output went to
//! which table, so a rollback, a crash or a new target shows as not published. The
//! update by key is used only when the table holds the output a merge started from.

use crate::events::event::Event;
use crate::inputs::sources::source_locations;
use crate::outputs::published_keys::PublishedKeys;
use crate::outputs::state::{Published, State};
use crate::project::config::Publish;
use crate::project::connector::{Destination, Rows};
use crate::project::dag::{Dag, Model};
use crate::project::far_times;
use crate::project::files::DATA_TESTS;
use crate::project::history::{output_key, with_versions};
use crate::project::loaded::Loaded;
use crate::project::output_paths::output_root;
use crate::project::settings::{Materialization, VALID_FROM, VALID_TO};
use crate::project::vars;
use crate::storage::location::Location;
use crate::storage::web;
use crate::util::sql::newer_than;
use anyhow::{bail, Context, Result};
use datafusion::common::ScalarValue;
use datafusion::prelude::{cast, ident, lit, DataFrame, Expr, SessionContext};
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::time::Instant;

impl Publish {
    /// Differs when the table, the server or the key differs, and holds no
    /// part of the login.
    fn target_id(&self, unique_key: &[String]) -> String {
        let mut hasher = DefaultHasher::new();
        format!("{} {unique_key:?}", self.destination.target()).hash(&mut hasher);
        // Such a destination has to get all rows once, so that its keys are known. Where the
        // deletes go doesn't matter.
        if self.destination.deletes_apart().is_some() {
            "deletes".hash(&mut hasher);
        }
        format!("{:016x}", hasher.finish())
    }

    /// The record of publishing the output `output`.
    pub(crate) fn record(&self, model: &Model, output: String) -> Published {
        Published {
            table: self.destination.table().to_string(),
            target: self.target_id(&output_key(model)),
            output,
            place: Some(self.place()),
            owner: None,
        }
    }

    /// A hash of the table and its server, whatever the key.
    pub(crate) fn place(&self) -> String {
        place_id(&self.destination.target())
    }
}

/// What the run state has of a `Destination::target`.
pub(crate) fn place_id(target: &str) -> String {
    let mut hasher = DefaultHasher::new();
    target.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// Leave in `state` what is of the models in `dag` and of the places that they are published to, and
/// put the rest apart for `pqflow clean`.
pub(crate) fn retain(state: &mut State, dag: &Dag) {
    state.retain_models(dag);
    for model in dag.models() {
        let places = model.publish.iter();
        let places = places.map(|p| (p.destination.table(), p.place()));
        state.retain_places(&model.name, &places.collect::<Vec<_>>());
    }
}

/// Two models must not replace each other's rows, and no model may write to
/// a table the project reads, or to a file it needs.
pub(crate) fn validate(loaded: &Loaded) -> Result<()> {
    let mut models: Vec<(&Model, &Publish)> = loaded
        .dag()
        .models()
        .iter()
        .flat_map(|m| m.publish.iter().map(move |p| (m, p)))
        .collect();
    models.sort_by_key(|(m, _)| &m.name);
    for (i, (model, publish)) in models.iter().enumerate() {
        let target = publish.destination.target();
        let own = targets(publish);
        let is_shared = |p: &Publish| targets(p).iter().any(|target| own.contains(target));
        if let Some((other, _)) = models[..i].iter().find(|(_, p)| is_shared(p)) {
            if other.name == model.name {
                let to = named(&*publish.destination);
                bail!("{}: the list has {to} twice", at(model));
            }
            bail!(
                "models '{}' and '{}' both publish to {}",
                other.name,
                model.name,
                named(&*publish.destination)
            );
        }
        for (name, source) in loaded.config().sources.connectors() {
            if source.target().as_ref() == Some(&target) {
                bail!(
                    "model '{}' publishes to the table {}, which is source '{name}'",
                    model.name,
                    publish.destination.table()
                );
            }
        }
    }
    check_appends_or_keys(&models)?;
    check_together(&models)?;
    check_alone(loaded, &models)?;
    check_files(loaded, &models)
}

/// One transaction is of one database and one login, so that is what models with the same
/// `together` have to share.
fn check_together(models: &[(&Model, &Publish)]) -> Result<()> {
    let mut groups: BTreeMap<&str, Vec<&(&Model, &Publish)>> = BTreeMap::new();
    for entry in models {
        if let Some(name) = &entry.1.together {
            groups.entry(name).or_default().push(entry);
        }
    }
    for (name, group) in groups {
        let is_twice = |pair: &&[&(&Model, &Publish)]| pair[0].0.name == pair[1].0.name;
        if let Some(pair) = group.windows(2).find(is_twice) {
            bail!(
                "{}: two entries of the list have together = \"{name}\", which can be in only one \
                 of them",
                at(pair[0].0)
            );
        }
        let mut first: Option<(&Model, String)> = None;
        for (model, publish) in &group {
            let destination = &publish.destination;
            let transaction = destination.transaction();
            let is_apart = destination.deletes_apart().is_some();
            let Some(transaction) = transaction.filter(|_| !is_apart) else {
                bail!(
                    "{}: a {} destination can't be written in one step with others, so it can't \
                     have together = \"{name}\"",
                    at(model),
                    publish.kind
                );
            };
            match &first {
                None => first = Some((model, transaction)),
                Some((_, wanted)) if *wanted == transaction => {}
                Some((other, _)) => bail!(
                    "models '{}' and '{}' both have together = \"{name}\" in publish, but not the \
                     same type and connection, which one transaction needs",
                    other.name,
                    model.name
                ),
            }
        }
        if let [(model, _)] = group.as_slice() {
            bail!(
                "{}: no other model has together = \"{name}\"; correct the name, or remove it",
                at(model)
            );
        }
    }
    Ok(())
}

/// The table, or the file or web address, for messages.
fn named(destination: &dyn Destination) -> String {
    let table = destination.table();
    match destination.file().is_some() || web::is_web(table) {
        true => table.to_string(),
        false => format!("the table {table}"),
    }
}

/// Where a model writes, its deletes included.
fn targets(publish: &Publish) -> Vec<String> {
    let apart = publish.destination.deletes_apart();
    [publish.destination.target()]
        .into_iter()
        .chain(apart)
        .collect()
}

/// Only an append tells the new rows apart from those that a table has, and only a key says what
/// row went away.
fn check_appends_or_keys(models: &[(&Model, &Publish)]) -> Result<()> {
    let has_no_key = |(m, p): &&(&Model, &Publish)| {
        p.destination.deletes_apart().is_some() && m.unique_key.is_empty()
    };
    if let Some((model, _)) = models.iter().find(has_no_key) {
        bail!(
            "{}: delete_url needs a unique_key, which says what row is meant",
            at(model)
        );
    }
    let keeps_erased =
        |(m, p): &&(&Model, &Publish)| m.erase_when.is_some() && p.destination.keeps_old_rows();
    if let Some((model, _)) = models.iter().find(keeps_erased) {
        bail!(
            "{}: a model with erase_when needs a delete_url, or the server keeps what is erased",
            at(model)
        );
    }
    let has_none = |(m, p): &&(&Model, &Publish)| p.destination.only_new() && !m.only_appends();
    if let Some((model, _)) = models.iter().find(has_none) {
        bail!(
            "{}: only_new needs an incremental model without unique_key, lookback or refresh",
            at(model)
        );
    }
    Ok(())
}

/// A database that must have its file to itself can't publish to one that a source keeps open.
fn check_alone(loaded: &Loaded, models: &[(&Model, &Publish)]) -> Result<()> {
    for (model, publish) in models {
        let Some(file) = publish.destination.alone_in() else {
            continue;
        };
        let place = Location::parse(loaded.root(), file).with_context(|| at(model))?;
        let sources = source_locations(loaded)?;
        if let Some((name, _)) = sources.iter().find(|(_, source)| source.overlaps(&place)) {
            bail!(
                "model '{}' publishes to a table in the file of source '{name}', which can't be \
                 open twice; publish to another file",
                model.name
            );
        }
    }
    Ok(())
}

/// The files that models publish to must be apart from each other, and from what a project reads
/// or writes otherwise. Compares paths only.
fn check_files(loaded: &Loaded, models: &[(&Model, &Publish)]) -> Result<()> {
    // The table is what messages show: an address may have a secret in it.
    let mut files: Vec<(&str, &str, Location)> = Vec::new();
    for (model, publish) in models {
        if let Some(file) = publish.destination.file() {
            let file = Location::parse(loaded.root(), file).with_context(|| at(model))?;
            files.push((&model.name, publish.destination.table(), file));
        }
    }
    if files.is_empty() {
        return Ok(());
    }
    let mut needed: Vec<(String, Location)> = source_locations(loaded)?
        .into_iter()
        .map(|(name, location)| (format!("source '{name}'"), location))
        .collect();
    needed.push(("output_dir".to_string(), output_root(loaded)?));
    for name in ["models", DATA_TESTS, "pqflow.toml"] {
        needed.push((name.to_string(), Location::Local(loaded.root().join(name))));
    }
    for (i, (model, table, file)) in files.iter().enumerate() {
        if let Some((what, place)) = needed.iter().find(|(_, place)| file.overlaps(place)) {
            bail!("model '{model}' publishes to {table}, which overlaps {what} ({place})");
        }
        let earlier = files[..i].iter().find(|(.., place)| file.overlaps(place));
        if let Some((other, other_table, _)) = earlier {
            let (twice, overlap) = match other_table == table {
                true => (" twice", String::new()),
                false => ("", format!(" and {other_table}, which overlap")),
            };
            if other == model {
                bail!("model '{model}': publish: the list has {table}{overlap}{twice}");
            }
            bail!("models '{other}' and '{model}' both publish to {table}{overlap}");
        }
    }
    Ok(())
}

fn at(model: &Model) -> String {
    format!("model '{}': publish", model.name)
}

/// Fails before anything is built when a model can't be published.
pub(crate) fn check<'a>(models: impl Iterator<Item = &'a Model>) -> Result<()> {
    for (model, publish) in models.flat_map(|m| m.publish.iter().map(move |p| (m, p))) {
        let destination = &publish.destination;
        destination.check().with_context(|| {
            let table = destination.table();
            format!("model '{}' can't be published to {table}", model.name)
        })?;
    }
    Ok(())
}

/// What a run did to the output that the table holds.
#[derive(Clone)]
pub(crate) struct Since {
    /// The watermark of that output, or with `late` some days before it: the new and changed rows
    /// start here.
    pub(crate) watermark: ScalarValue,
    /// The time of the run in seconds since 1970, at which `delete_missing` ends the rows of a
    /// history.
    pub(crate) now: i64,
    /// The keys of the rows that the run removed; `None` when it can't have removed any.
    pub(crate) deleted: Option<DataFrame>,
    /// The rows that an append added at the watermark, where it has others that the table holds.
    pub(crate) added: Option<DataFrame>,
}

impl Since {
    pub(crate) fn with(self, deleted: Option<DataFrame>, added: Option<DataFrame>) -> Self {
        Self {
            deleted,
            added,
            ..self
        }
    }
}

/// Copies the model's output, as registered in `ctx`, into its table and
/// returns the line to print. With `since`, only the rows that changed are written.
/// `record` is of the output, with the owner that the table has, and `None` for a view. `root` is the `output_dir`.
pub(crate) async fn publish(
    (project, root): (&Path, &Location),
    ctx: &SessionContext,
    model: &Model,
    publish: &Publish,
    record: Option<&Published>,
    since: Option<Since>,
) -> Result<Event> {
    let started = Instant::now();
    let failed = || {
        let to = named(&*publish.destination);
        format!("publishing model '{}' to {to}", model.name)
    };
    let (all, newer, deleted) = read(ctx, model, since).await.with_context(failed)?;
    let key = output_key(model);
    let published = match publish.destination.deletes_apart() {
        Some(_) => {
            let name = (model.name.as_str(), &*publish.target_id(&key));
            Some(PublishedKeys::new(ctx, root, name, &all, &key).with_context(failed)?)
        }
        None => None,
    };
    let gone = match &published {
        Some(published) => Some(published.add().await.with_context(failed)?),
        None => None,
    };
    let newer = newer.filter(|_| !gone.as_ref().is_some_and(|gone| gone.has_new_type));
    let deleted = gone.as_ref().map(|gone| gone.keys.clone()).or(deleted);
    let mut rows = Rows::new(project, owner_of(model, record), all);
    rows.unique_key = &key;
    rows.version = record.map(|record| record.output.as_str());
    rows.deleted = deleted;
    rows.can_erase = model.erase_when.is_some();
    set_newer(&mut rows, model, newer);
    let written = publish.destination.write(rows).await.with_context(failed)?;
    if let (Some(published), Some(gone)) = (&published, &gone) {
        published.settle(gone).await.with_context(failed)?;
    }
    Ok(Event::Published {
        model: model.name.clone(),
        table: publish.destination.table().to_string(),
        rows: written.rows,
        replaced: written.replaced,
        elapsed: started.elapsed(),
    })
}

/// All rows of the model's output, those that are new since `since`, and the keys of those that
/// went away.
async fn read(
    ctx: &SessionContext,
    model: &Model,
    since: Option<Since>,
) -> Result<(DataFrame, Option<DataFrame>, Option<DataFrame>)> {
    let all = output_rows(ctx, model).await?;
    let (Materialization::Incremental { updated_at }, Some(since)) =
        (&model.materialization, since)
    else {
        return Ok((all, None, None));
    };
    let is_newer = match model.keep_history {
        true => changed_versions(model, &all, &since)?,
        // Those at the watermark are read again by a merge, but not by an append.
        false => newer_than(updated_at, since.watermark, reads_again(model)),
    };
    let mut newer = all.clone().filter(is_newer)?;
    if let Some(added) = since.added {
        let fields = all.schema().fields().iter();
        let columns = fields.map(|f| cast(ident(f.name()), f.data_type().clone()).alias(f.name()));
        newer = newer.union(added.select(columns.collect::<Vec<_>>())?)?;
    }
    Ok((all, Some(newer), since.deleted))
}

/// The name that the table of `model` is marked with.
fn owner_of<'a>(model: &'a Model, record: Option<&'a Published>) -> &'a str {
    let owner = record.and_then(|record| record.owner.as_deref());
    owner.unwrap_or(&model.name)
}

/// Whether the rows at the watermark may have changed too. A run that compares by value gives its
/// changes a later time than any before it.
fn reads_again(model: &Model) -> bool {
    is_merged(model) && !model.by_value
}

fn is_merged(model: &Model) -> bool {
    !model.unique_key.is_empty()
}

fn set_newer(rows: &mut Rows<'_>, model: &Model, newer: Option<DataFrame>) {
    match is_merged(model) {
        true => rows.changed = newer,
        false => rows.appended = newer,
    }
}

/// One of the models that `publish_together` writes.
pub(crate) struct Member<'a> {
    pub(crate) model: &'a Model,
    pub(crate) publish: &'a Publish,
    /// As in `publish`.
    pub(crate) record: Option<Published>,
    pub(crate) since: Option<Since>,
}

/// `publish` for several models at once: either all of their tables change, or none.
pub(crate) async fn publish_together(
    project: &Path,
    ctx: &SessionContext,
    mut members: Vec<Member<'_>>,
) -> Result<Vec<Event>> {
    let started = Instant::now();
    let names: Vec<String> = members
        .iter()
        .map(|m| format!("'{}'", m.model.name))
        .collect();
    let failed = || format!("publishing the models {} together", names.join(", "));
    let keys: Vec<_> = members.iter().map(|m| output_key(m.model)).collect();
    let (mut models, mut tables) = (Vec::new(), Vec::new());
    for (member, key) in members.iter_mut().zip(&keys) {
        let (model, destination) = (member.model, &member.publish.destination);
        let read = read(ctx, model, member.since.take()).await;
        let (all, newer, deleted) = read
            .with_context(|| format!("reading model '{}'", model.name))
            .with_context(failed)?;
        let record = member.record.as_ref();
        let mut rows = Rows::new(project, owner_of(model, record), all);
        rows.unique_key = key;
        rows.version = record.map(|record| record.output.as_str());
        rows.deleted = deleted;
        rows.can_erase = model.erase_when.is_some();
        set_newer(&mut rows, model, newer);
        models.push((model, destination));
        tables.push((destination.table(), rows));
    }
    let Some((_, first)) = models.first() else {
        return Ok(Vec::new());
    };
    let written = first.write_together(tables).await.with_context(failed)?;
    if written.len() != models.len() {
        bail!("{}: not every table was written", failed());
    }
    let events = models
        .iter()
        .zip(written)
        .map(|((model, destination), written)| Event::Published {
            model: model.name.clone(),
            table: destination.table().to_string(),
            rows: written.rows,
            replaced: written.replaced,
            elapsed: started.elapsed(),
        });
    Ok(events.collect())
}

/// The versions of a history that a run added or ended. A version ends when the next one starts or
/// its delete says, both read from the watermark on, or, with `delete_missing`, at the time of the
/// run, which is before the watermark if the source's clock is ahead.
fn changed_versions(model: &Model, all: &DataFrame, since: &Since) -> Result<Expr> {
    let (watermark, again) = (|| since.watermark.clone(), reads_again(model));
    let changed =
        newer_than(VALID_FROM, watermark(), again).or(newer_than(VALID_TO, watermark(), again));
    if !model.deletes.missing {
        return Ok(changed);
    }
    let field = all.schema().field_with_unqualified_name(VALID_TO)?;
    let now = ScalarValue::TimestampSecond(Some(since.now), Some("+00:00".into()));
    let now = cast(lit(now), field.data_type().clone());
    Ok(changed.or(ident(VALID_TO).gt_eq(now)))
}

/// The output's rows in the types the model's SELECT gives them: partition
/// columns read back as text when an older version wrote them.
async fn output_rows(ctx: &SessionContext, model: &Model) -> Result<DataFrame> {
    let name = model.name.as_str();
    let built = ctx.table_exist(name)?;
    if built && model.partition_by.is_empty() {
        return Ok(ctx.table(name).await?);
    }
    let planned = with_versions(
        model,
        vars::bind(far_times::plan(ctx, &model.sql).await?, model)?,
    )?;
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
