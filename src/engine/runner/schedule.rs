//! Which model may start next, and how many may run beside one. This module knows the
//! models and what they read, and nothing of builds.

use crate::project::dag::{Dag, Model};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

/// The stage of each model: one more than the latest stage it reads from.
pub(super) fn stages(dag: &Dag) -> BTreeMap<&str, usize> {
    let numbered = dag.stages().into_iter().enumerate();
    numbered
        .flat_map(|(n, models)| models.into_iter().map(move |m| (m.name.as_str(), n)))
        .collect()
}

/// The models of a run that are still to come, those that run, and those that are done.
pub(super) struct Schedule<'a> {
    dag: &'a Dag,
    stage_of: BTreeMap<&'a str, usize>,
    /// Not started, by stage and then in run order.
    waiting: Vec<&'a Model>,
    done: BTreeSet<&'a str>,
    /// The models of each stage that aren't done.
    left: Vec<usize>,
    /// What each model is made from, through others too. Only `most_beside` needs it.
    made_from: OnceLock<BTreeMap<&'a str, BTreeSet<&'a str>>>,
}

impl<'a> Schedule<'a> {
    pub(super) fn new(dag: &'a Dag) -> Self {
        let stages = dag.stages();
        Self {
            dag,
            stage_of: self::stages(dag),
            left: stages.iter().map(Vec::len).collect(),
            waiting: stages.into_iter().flatten().collect(),
            done: BTreeSet::new(),
            made_from: OnceLock::new(),
        }
    }

    /// Take every model that can start: all it reads is done, and `may_start` agrees,
    /// which gets its stage too.
    pub(super) fn take_ready(
        &mut self,
        may_start: impl Fn(&Model, usize) -> bool,
    ) -> Vec<&'a Model> {
        let (done, stage_of) = (&self.done, &self.stage_of);
        let is_ready = |model: &&Model| {
            let mut deps = model.deps.iter();
            // A dependency that isn't a model is a source.
            deps.all(|d| done.contains(d.as_str()) || !stage_of.contains_key(d.as_str()))
                && may_start(model, stage_of[model.name.as_str()])
        };
        let (ready, waiting) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(is_ready);
        self.waiting = waiting;
        ready
    }

    /// Note that `model` was built or skipped, or won't be built any more. Says whether
    /// it was the last of its stage.
    pub(super) fn finish(&mut self, model: &'a Model) -> bool {
        if !self.done.insert(&model.name) {
            return false;
        }
        let left = &mut self.left[self.stage_of[model.name.as_str()]];
        *left -= 1;
        *left == 0
    }

    pub(super) fn is_finished(&self, model: &Model) -> bool {
        self.done.contains(model.name.as_str())
    }

    pub(super) fn stage(&self, model: &Model) -> usize {
        self.stage_of[model.name.as_str()]
    }

    /// Where `model` comes among the models: its stage, and its place in it.
    pub(super) fn place(&self, model: &Model) -> (usize, usize) {
        let models = self.dag.models().iter();
        let before = models.take_while(|m| m.name != model.name).count();
        (self.stage(model), before)
    }

    /// The most models that `counts` accepts which can still run at the same time
    /// as `model`, or at the same time as something that reads nothing if it is `None`.
    ///
    /// Two models never overlap when one is made from the other, so this is the largest set
    /// without such a pair. By Dilworth's theorem it is as large as the fewest chains that
    /// cover the models, and each pair of a largest matching between models and what is made
    /// from them joins two chains.
    pub(super) fn most_beside(
        &self,
        model: Option<&Model>,
        counts: impl Fn(&Model) -> bool,
    ) -> usize {
        let made_from = self.made_from.get_or_init(|| made_from(self.dag));
        let is_apart = |other: &Model| {
            model.is_none_or(|m| {
                let (a, b) = (m.name.as_str(), other.name.as_str());
                a != b && !made_from[a].contains(b) && !made_from[b].contains(a)
            })
        };
        let open: Vec<&str> = self
            .dag
            .models()
            .iter()
            .filter(|m| !self.done.contains(m.name.as_str()) && counts(m) && is_apart(m))
            .map(|m| m.name.as_str())
            .collect();
        let made_of: Vec<Vec<usize>> = open
            .iter()
            .map(|name| {
                let later = open.iter().enumerate();
                later
                    .filter(|(_, other)| made_from[**other].contains(name))
                    .map(|(n, _)| n)
                    .collect()
            })
            .collect();
        let mut before = vec![None; open.len()];
        let joined = (0..open.len())
            .filter(|&n| join(n, &made_of, &mut before, &mut vec![false; open.len()]))
            .count();
        open.len() - joined
    }
}

/// What each model is made from, through other models too.
fn made_from(dag: &Dag) -> BTreeMap<&str, BTreeSet<&str>> {
    let mut made_from: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    // In run order, so what a model reads comes before it.
    for model in dag.models() {
        let mut all = BTreeSet::new();
        for dep in &model.deps {
            if let Some(behind) = made_from.get(dep.as_str()) {
                all.extend(behind.iter().copied());
                all.insert(dep.as_str());
            }
        }
        made_from.insert(&model.name, all);
    }
    made_from
}

/// Find a model for `n` to come right before, moving others if needed. `before` has the
/// one that each model comes after.
fn join(n: usize, made_of: &[Vec<usize>], before: &mut [Option<usize>], seen: &mut [bool]) -> bool {
    for &later in &made_of[n] {
        if std::mem::replace(&mut seen[later], true) {
            continue;
        }
        if before[later].is_none_or(|other| join(other, made_of, before, seen)) {
            before[later] = Some(n);
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dag(models: &[(&str, &str)]) -> Dag {
        let sql = models.iter().map(|(name, reads)| {
            let from = reads.split_whitespace().collect::<Vec<_>>().join(", ");
            let from = if from.is_empty() { "raw" } else { &from };
            (name.to_string(), format!("SELECT * FROM {from}"))
        });
        Dag::from_sql(sql.collect(), &BTreeSet::from(["raw".to_string()])).unwrap()
    }

    fn names(models: Vec<&Model>) -> Vec<&str> {
        models.into_iter().map(|m| m.name.as_str()).collect()
    }

    #[test]
    fn a_model_starts_when_what_it_reads_is_done() {
        let dag = dag(&[
            ("slow", ""),
            ("fast", ""),
            ("late", "fast"),
            ("last", "slow late"),
        ]);
        let mut schedule = Schedule::new(&dag);
        assert_eq!(names(schedule.take_ready(|_, _| true)), ["fast", "slow"]);
        assert!(schedule.take_ready(|_, _| true).is_empty());
        assert!(!schedule.finish(dag.get("fast").unwrap()));
        assert_eq!(names(schedule.take_ready(|_, _| true)), ["late"]);
        assert!(schedule.finish(dag.get("late").unwrap()));
        assert!(schedule.take_ready(|_, _| true).is_empty());
        assert!(schedule.finish(dag.get("slow").unwrap()));
        // Done twice is done once.
        assert!(!schedule.finish(dag.get("slow").unwrap()));
        assert!(schedule.take_ready(|_, stage| stage < 2).is_empty());
        assert_eq!(names(schedule.take_ready(|_, stage| stage == 2)), ["last"]);
    }

    #[test]
    fn done_together_the_models_come_stage_by_stage() {
        let dag = dag(&[("z", ""), ("a", "z"), ("c", ""), ("b", "a"), ("d", "c")]);
        let mut schedule = Schedule::new(&dag);
        for stage in dag.stages() {
            let ready = schedule.take_ready(|_, _| true);
            assert_eq!(names(ready.clone()), names(stage));
            for model in ready {
                schedule.finish(model);
            }
        }
    }

    #[test]
    fn counts_the_models_that_can_overlap() {
        // Two chains, and one model that reads both ends.
        let dag = dag(&[
            ("a1", ""),
            ("a2", "a1"),
            ("a3", "a2"),
            ("b1", ""),
            ("b2", "b1"),
            ("end", "a3 b2"),
        ]);
        let mut schedule = Schedule::new(&dag);
        let beside =
            |schedule: &Schedule, name: &str| schedule.most_beside(dag.get(name), |_| true);
        assert_eq!(schedule.most_beside(None, |_| true), 2);
        assert_eq!(beside(&schedule, "a1"), 1);
        assert_eq!(beside(&schedule, "end"), 0);
        // Only what counts.
        assert_eq!(schedule.most_beside(None, |m| m.name.starts_with('a')), 1);
        for name in ["b1", "b2"] {
            schedule.finish(dag.get(name).unwrap());
        }
        assert_eq!(beside(&schedule, "a1"), 0);
    }

    #[test]
    fn a_chain_may_have_to_be_split_to_find_the_fewest() {
        // Joining x to y first leaves z on its own; x to z and w to y covers all with two.
        let dag = dag(&[("w", ""), ("x", ""), ("y", "w x"), ("z", "x")]);
        assert_eq!(Schedule::new(&dag).most_beside(None, |_| true), 2);
        // Across the stages: a, c and d can run at once, though no stage has three.
        let dag = self::dag(&[("a", ""), ("b", ""), ("c", "b"), ("d", "b")]);
        assert_eq!(Schedule::new(&dag).most_beside(None, |_| true), 3);
    }
}
