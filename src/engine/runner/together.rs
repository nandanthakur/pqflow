//! The models that `together` in `publish` puts in one transaction: when they can be published,
//! and what keeps all of them from it.

use crate::engine::runner::publishing::ToPublish;
use crate::engine::runner::run_loop::Run;
use crate::project::dag::Model;

impl<'a> Run<'a> {
    /// The selected models that are published in one transaction with `publish`, without its own.
    fn published_with(
        &self,
        publish: &ToPublish<'a>,
    ) -> impl Iterator<Item = &'a Model> + use<'_, 'a> {
        let (group, name) = (&publish.publish.together, &publish.model.name);
        let models = self.work.dag().models().iter();
        models.filter(move |m| {
            group.is_some()
                && m.name != *name
                && m.publish.iter().any(|p| p.together == *group)
                && self.options.selects(&m.name)
        })
    }

    /// Whether no build and no test can hold `publish` back any more, nor what is published
    /// together with it.
    pub(super) fn may_publish(&self, publish: &ToPublish<'a>) -> bool {
        let gate = self.gate.as_ref();
        let is_settled = |m: &Model| gate.is_none_or(|g| g.is_settled(&m.name));
        is_settled(publish.model)
            && self
                .published_with(publish)
                .all(|m| is_settled(m) && self.schedule.is_finished(m))
    }

    /// Why `publish` can't be done because of a model that is published together with it.
    pub(super) fn held_with(&self, publish: &ToPublish<'a>) -> Option<String> {
        let gate = self.gate.as_ref();
        self.published_with(publish).find_map(|other| {
            let held = gate.and_then(|g| g.held(&other.name));
            let why = match held {
                Some(why) => why,
                None if self.unbuilt.contains(other.name.as_str()) => "it was not built",
                None if !self.schedule.is_finished(other) => "the run ended before it was built",
                None => return None,
            };
            let name = &other.name;
            Some(publish.held(&format!("it is published together with '{name}': {why}")))
        })
    }

    /// `publish` and those that wait to be published together with it, in run order.
    pub(super) fn with_its_group(&mut self, publish: ToPublish<'a>) -> Vec<ToPublish<'a>> {
        let group = publish.publish.together.as_ref();
        let is_in_group =
            |p: &mut ToPublish| group.is_some() && p.publish.together.as_ref() == group;
        let mut models = vec![publish];
        models.extend(self.waiting.extract_if(.., is_in_group));
        models.sort_by_key(|p| self.schedule.place(p.model));
        models
    }
}
