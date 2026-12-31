//! The models that `together` in `publish` puts in one transaction: when they can be published,
//! and what keeps all of them from it.

use crate::engine::runner::publishing::ToPublish;
use crate::engine::runner::run_loop::Run;
use crate::project::dag::Model;
use std::collections::BTreeSet;

impl<'a> Run<'a> {
    /// The selected models that are published in one transaction with `model`, without itself.
    fn published_with(&self, model: &Model) -> impl Iterator<Item = &'a Model> + use<'_, 'a> {
        let together = |m: &Model| m.publish.as_ref().and_then(|p| p.together.clone());
        let (group, name) = (together(model), model.name.clone());
        let models = self.work.dag().models().iter();
        models.filter(move |m| {
            group.is_some()
                && m.name != name
                && together(m) == group
                && self.options.selects(&m.name)
        })
    }

    /// Whether no build and no test can hold `model` back any more, nor what is published
    /// together with it.
    pub(super) fn may_publish(&self, model: &Model) -> bool {
        let gate = self.gate.as_ref();
        let is_settled = |m: &Model| gate.is_none_or(|g| g.is_settled(&m.name));
        is_settled(model)
            && self
                .published_with(model)
                .all(|m| is_settled(m) && self.schedule.is_finished(m))
    }

    /// Why `model` can't be published because of one that is published together with it.
    pub(super) fn held_with(&self, model: &Model) -> Option<String> {
        let gate = self.gate.as_ref();
        self.published_with(model).find_map(|other| {
            let held = gate.and_then(|g| g.held(&other.name));
            let why = match held {
                Some(why) => why,
                None if self.unbuilt.contains(other.name.as_str()) => "it was not built",
                None if !self.schedule.is_finished(other) => "the run ended before it was built",
                None => return None,
            };
            let name = &other.name;
            Some(format!("it is published together with '{name}': {why}"))
        })
    }

    /// `publish` and those that wait to be published together with it, in run order.
    pub(super) fn with_its_group(&mut self, publish: ToPublish<'a>) -> Vec<ToPublish<'a>> {
        let group = self.published_with(publish.model);
        let names: BTreeSet<&str> = group.map(|m| m.name.as_str()).collect();
        let is_in_group = |p: &mut ToPublish| names.contains(p.model.name.as_str());
        let mut models = vec![publish];
        models.extend(self.waiting.extract_if(.., is_in_group));
        models.sort_by_key(|p| self.schedule.place(p.model));
        models
    }
}
