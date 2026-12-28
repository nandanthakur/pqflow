//! Holding the lock of `output_dir` while a command writes to it: the one of the operating
//! system for a local folder, and an object for a remote one, if the project sets `remote_lock`.

use crate::events::event::Events;
use crate::inputs::sources::output_context;
use crate::project::loaded::Loaded;
use crate::storage::location::Location;
use crate::storage::{lock, remote_lock};
use anyhow::Result;
use std::future::Future;

/// Do `work` with the lock of `root`, the project's `output_dir`. Without the lock, `work`
/// doesn't start.
pub(crate) async fn with_lock<T>(
    loaded: &Loaded,
    root: &Location,
    events: &Events,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    if root.local_path().is_some() || !loaded.config().remote_lock {
        let _lock = lock::acquire(root, events).await?;
        return work.await;
    }
    let ctx = output_context(loaded, None)?;
    let lock = remote_lock::acquire(&ctx, root, events).await?;
    let result = work.await;
    lock.release().await;
    result
}
