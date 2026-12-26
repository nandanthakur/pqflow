//! The executed plans `--analyze` prints, collected while a model is written.

use datafusion::physical_plan::ExecutionPlan;
use std::sync::{Arc, Mutex};

/// The executed plans of one model's write, in execution order, each with
/// its label; kept only when `--analyze` asks for them.
pub(crate) type Blocks = Vec<(String, Arc<dyn ExecutionPlan>)>;

/// Where a model's write path keeps the plans it executed. Off, it keeps nothing.
#[derive(Debug, Clone, Default)]
pub(crate) struct Plans(Option<Arc<Mutex<Blocks>>>);

impl Plans {
    pub(crate) fn new(on: bool) -> Self {
        Plans(on.then(Default::default))
    }

    pub(crate) fn push(&self, label: &str, plan: &Arc<dyn ExecutionPlan>) {
        if let Some(blocks) = &self.0 {
            blocks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((label.to_string(), plan.clone()));
        }
    }

    pub(crate) fn take(&self) -> Blocks {
        self.0.as_ref().map_or_else(Vec::new, |blocks| {
            std::mem::take(
                &mut *blocks
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()),
            )
        })
    }
}
