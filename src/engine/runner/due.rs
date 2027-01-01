//! Which models a run is going to build, and why, decided once before the first one starts.
//!
//! A model is only skipped for good if all it reads is, so nothing that the run does changes
//! that. The inputs of the others are measured again right before their build, as a file can
//! change until then. Whether the reader of an incremental model is built is only known once
//! that model has looked for new rows.

use crate::engine::runner::up_to_date::{is_incremental, is_of_now, register_stores};
use crate::engine::runner::RunOptions;
use crate::events::event::{Event, Events};
use crate::events::outcomes::{Action, Decision, ModelResult};
use crate::inputs::work::Work;
use crate::outputs::output::Output;
use crate::outputs::state::{is_never_measured, Measured, State, Uses};
use crate::project::dag::{clock, reads, Model};
use crate::project::settings::Materialization;
use crate::util::clock::Clock;
use datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, BTreeSet};

/// What is decided about one model.
pub(super) struct Due<'a> {
    pub(super) model: &'a Model,
    pub(super) action: Action,
    why: Vec<Why>,
    /// It is only built for its SQL or settings, or for a model of which that is true.
    is_redefined: bool,
}

enum Why {
    /// It would be built at any time, or was asked for.
    Always(String),
    /// Something is different from its last build.
    Changed(String),
    /// Its SQL or its settings are.
    Redefined(String),
    /// A model that it reads is built.
    Reads {
        text: String,
        is_certain: bool,
        is_redefined: bool,
    },
}

impl Why {
    fn text(&self) -> &str {
        match self {
            Why::Always(text)
            | Why::Changed(text)
            | Why::Redefined(text)
            | Why::Reads { text, .. } => text,
        }
    }
}

impl<'a> Due<'a> {
    fn new(model: &'a Model, why: Vec<Why>) -> Self {
        let is_certain = |why: &Why| !matches!(why, Why::Reads { is_certain, .. } if !is_certain);
        let action = match why.is_empty() {
            _ if !model.has_output() => Action::View,
            true => Action::Skip,
            false if why.iter().any(is_certain) => Action::Build,
            false => Action::Maybe,
        };
        let is_redefined = |why: &Why| {
            matches!(
                why,
                Why::Redefined(_)
                    | Why::Reads {
                        is_redefined: true,
                        ..
                    }
            )
        };
        Self {
            model,
            action,
            is_redefined: !why.is_empty() && why.iter().all(is_redefined),
            why,
        }
    }

    pub(super) fn decision(&self) -> Decision {
        Decision {
            model: self.model.name.clone(),
            action: self.action,
            why: self.why.iter().map(|why| why.text().to_string()).collect(),
        }
    }

    /// What is different from the last build of the model itself.
    pub(super) fn changes(&self) -> Vec<&str> {
        let changes = self
            .why
            .iter()
            .filter(|w| matches!(w, Why::Changed(_) | Why::Redefined(_)));
        changes.map(Why::text).collect()
    }
}

/// Tell what is decided, and return the models that are skipped.
pub(super) fn report<'a>(
    due: &[Due<'a>],
    records: &mut [ModelResult],
    events: &Events,
) -> BTreeSet<&'a str> {
    for due in due {
        let decision = due.decision();
        if let Some(r) = records.iter_mut().find(|r| r.name == decision.model) {
            r.why = decision.why.clone();
        }
        events.send(Event::Decided(decision));
    }
    let skipped = due.iter().filter(|due| due.action == Action::Skip);
    skipped.map(|due| due.model.name.as_str()).collect()
}

/// Decide about each selected model, in run order.
pub(super) async fn decide<'a>(
    ctx: &SessionContext,
    work: &'a Work<'a>,
    options: &RunOptions<'_>,
    state: &State,
    now: i64,
) -> Vec<Due<'a>> {
    let models = work.dag().models().iter();
    let selected: Vec<&Model> = models.filter(|m| options.selects(&m.name)).collect();
    // What needs no look at a file comes first: a listing can be many requests.
    let mut known: BTreeMap<&str, Vec<Why>> = selected
        .iter()
        .map(|m| {
            (
                m.name.as_str(),
                without_a_look(work, options, state, now, m),
            )
        })
        .collect();
    let may_skip = |m: &&Model| m.has_output() && known[m.name.as_str()].is_empty();
    let to_look_at: Vec<&Model> = selected.iter().copied().filter(may_skip).collect();
    let mut measured = Measured::default();
    // Opening the sources meets an error again, and with `--keep-going` only its readers fail.
    let registered = register_stores(ctx, work, &to_look_at);
    if registered.is_ok() {
        measured.add(ctx, work, to_look_at.iter().copied()).await;
    }
    let mut decided: Vec<Due<'a>> = Vec::new();
    for model in selected {
        let mut why = known.remove(model.name.as_str()).unwrap_or_default();
        if model.has_output() && why.is_empty() {
            why = match &registered {
                Ok(()) => look(ctx, work, options, state, &mut measured, &decided, model).await,
                Err(e) => vec![Why::Always(format!("what it reads can't be found: {e:#}"))],
            };
        }
        decided.push(Due::new(model, why));
    }
    decided
}

/// Why `model` is built, as far as the project and the state tell.
fn without_a_look(
    work: &Work<'_>,
    options: &RunOptions<'_>,
    state: &State,
    now: i64,
    model: &Model,
) -> Vec<Why> {
    let always = |text: &str| vec![Why::Always(text.to_string())];
    if !model.has_output() {
        return Vec::new();
    }
    if !options.skip_up_to_date {
        return always("--full");
    }
    if options.refreshes(model) && is_incremental(model) {
        return always("--full-refresh");
    }
    if !state.was_built(&model.name) {
        return vec![Why::Changed("no build of it is recorded".to_string())];
    }
    let changes = state.definition_changes(model).into_iter();
    let why = match state.vars_changed(model) {
        true => Why::Changed,
        false => Why::Redefined,
    };
    let mut why: Vec<Why> = changes.map(why).collect();
    let sources = reads(work.dag(), model).sources.into_iter();
    let unknown = sources.filter(|name| is_never_measured(work, name));
    why.extend(unknown.map(|name| {
        let text = format!("source '{name}' can't be checked for changes");
        Why::Always(text)
    }));
    if model.refresh.is_some() {
        why.push(Why::Always(
            "'refresh' looks at it in every run".to_string(),
        ));
    }
    if !is_of_now(work.dag(), state, now, model) {
        let what = match clock(work.dag(), model) {
            Some(Clock::Day) => "it asks for the day, and was built on another one",
            _ => "it asks for the time",
        };
        why.push(Why::Always(what.to_string()));
    }
    if why.is_empty() && !state.has_entry(&model.name) {
        let text = "its last build didn't finish or was rolled back";
        why.push(Why::Changed(text.to_string()));
    }
    why
}

/// Why `model` is built, going by what it reads and by its output.
async fn look(
    ctx: &SessionContext,
    work: &Work<'_>,
    options: &RunOptions<'_>,
    state: &State,
    measured: &mut Measured,
    earlier: &[Due<'_>],
    model: &Model,
) -> Vec<Why> {
    let tables = reads(work.dag(), model).tables;
    let built = earlier.iter().filter(|due| {
        matches!(due.action, Action::Build | Action::Maybe)
            && tables.contains_key(due.model.name.as_str())
    });
    let built: Vec<&Due<'_>> = built.collect();
    let mut why: Vec<Why> = built
        .iter()
        .map(|due| {
            let (name, is_certain) = (&due.model.name, due.action == Action::Build);
            let what = if is_certain { "is" } else { "may be" };
            Why::Reads {
                text: format!("reads '{name}', which {what} built"),
                is_certain: is_certain
                    && !may_stay_the_same(options, state, due.model)
                    && !may_be_the_same_to(state, model, due),
                is_redefined: due.is_redefined,
            }
        })
        .collect();
    let names = built.iter().map(|due| due.model.name.as_str()).collect();
    match measured.inputs(ctx, work, model).await {
        Ok(inputs) => {
            let changes = state.input_changes(model, &inputs, &names);
            why.extend(changes.into_iter().map(Why::Changed));
        }
        // `prepare` meets it again and can say whose it is.
        Err(e) => why.push(Why::Always(format!("what it reads can't be found: {e:#}"))),
    }
    if why.is_empty() {
        why.extend(lacks_output(ctx, work, state, model).await);
    }
    why
}

/// Whether a build of `model` can leave its output as it is, and then its readers too.
fn may_stay_the_same(options: &RunOptions<'_>, state: &State, model: &Model) -> bool {
    is_incremental(model)
        && model.unique_key.is_empty()
        && !options.refreshes(model)
        && state.was_built(&model.name)
}

/// Whether a new output of a model that only has another definition can be the same to `reader`.
fn may_be_the_same_to(state: &State, reader: &Model, due: &Due<'_>) -> bool {
    let is_known = |uses: &Uses| uses.columns.contains_key(&due.model.name);
    due.is_redefined
        && due.model.materialization == Materialization::Table
        && state.uses(&reader.name).is_some_and(is_known)
}

async fn lacks_output(
    ctx: &SessionContext,
    work: &Work<'_>,
    state: &State,
    model: &Model,
) -> Option<Why> {
    let is_built = match Output::saved(work, state, model) {
        Ok(output) => output.is_built(ctx).await,
        Err(e) => Err(e),
    };
    match is_built {
        Ok(true) => None,
        Ok(false) => Some(Why::Changed("its output is gone".to_string())),
        Err(e) => Some(Why::Always(format!("its output can't be found: {e:#}"))),
    }
}
