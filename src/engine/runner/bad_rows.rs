//! Which bad rows are in quarantine after a run, by the kind of model. `outputs/quarantine` takes
//! them out of the SELECT, and writes them.
//!
//! A window (`lookback`, `refresh`) computes its partitions anew, and with them their bad rows.

use crate::outputs::quarantine::{Aside, Keep};
use anyhow::Result;
use datafusion::prelude::*;

/// Put the bad rows of a window in place, before its partitions are. The run has read every row
/// that `is_read`; `replaces` says whether the output has partitions among them.
pub(super) async fn of_window(aside: &mut Aside<'_>, is_read: Expr, replaces: bool) -> Result<()> {
    let Some(found) = aside.found().await? else {
        return Ok(());
    };
    let saved = aside.saved_rows().await?;
    let saved = saved.map(|saved| saved.filter(is_read.is_not_true()));
    let keep = Keep {
        new: None,
        saved: saved.transpose()?,
        known_by: vec![],
        replaces,
    };
    aside.keep(found, keep).await?;
    aside.put().await
}
