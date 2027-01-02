//! Holding the lock of `output_dir` while a command writes to it: the one of the operating
//! system for a local folder, and an object for a remote one, if the project sets `remote_lock`.

use crate::events::event::{Event, Events};
use crate::inputs::sources::output_context;
use crate::project::loaded::Loaded;
use crate::storage::location::Location;
use crate::storage::lock::{self, LockHeld};
use crate::storage::remote_lock;
use crate::util::units::duration;
use anyhow::{Context, Result};
use std::future::Future;
use std::time::{Duration, Instant};

/// Between two tries for a lock that somebody holds. Each one on a remote lock is a request.
const LOCAL_PAUSE: Duration = Duration::from_secs(1);
const REMOTE_PAUSE: Duration = Duration::from_secs(5);

/// Do `work` with the lock of `root`, the project's `output_dir`. Without the lock, `work`
/// doesn't start. With `wait` it tries for so long while another command holds the lock.
pub(crate) async fn with_lock<T>(
    loaded: &Loaded,
    root: &Location,
    events: &Events,
    wait: Option<Duration>,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    if root.local_path().is_some() || !loaded.config().remote_lock {
        let take = || lock::acquire(root, events);
        let _lock = taken(take, LOCAL_PAUSE, wait, (root, events)).await?;
        return work.await;
    }
    let ctx = output_context(loaded, None)?;
    let take = || remote_lock::acquire(&ctx, root, events);
    let lock = taken(take, REMOTE_PAUSE, wait, (root, events)).await?;
    let result = work.await;
    lock.release().await;
    result
}

/// What `take` gives, tried again for as long as `wait` while the lock is held. Who waits isn't
/// in a queue: of several commands any can be next.
async fn taken<L, F: Future<Output = Result<L>>>(
    take: impl Fn() -> F,
    pause: Duration,
    wait: Option<Duration>,
    (root, events): (&Location, &Events),
) -> Result<L> {
    let Some(wait) = wait else {
        return take().await;
    };
    let started = Instant::now();
    let mut is_told = false;
    loop {
        let error = match take().await {
            Err(error) if error.is::<LockHeld>() => error,
            other => return other,
        };
        let left = wait.saturating_sub(started.elapsed());
        if left.is_zero() {
            return Err(error).with_context(|| format!("waited {}", duration(wait)));
        }
        if !is_told {
            events.send(Event::Waiting(format!(
                "another pqflow command is using {root}; waiting up to {} for it",
                duration(wait)
            )));
            is_told = true;
        }
        tokio::time::sleep(pause.min(left)).await;
    }
}
