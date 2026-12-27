//! Asking for several things at the same time, and taking the answers in the order asked.

use futures::{stream, Stream, StreamExt};
use std::future::Future;

/// Enough that waiting for a server stops being most of the time, and few enough for a small
/// database to answer.
const AT_ONCE: usize = 8;

/// The answers to `requests`, in their order, while at most eight are on their way. Dropping the
/// stream, as the first error does in `try_collect`, drops those that have not answered. They
/// come as futures because a closure that makes them from references can't be held in a task
/// that moves between threads.
pub(crate) fn in_order<F: Future>(requests: Vec<F>) -> impl Stream<Item = F::Output> {
    stream::iter(requests).buffered(AT_ONCE)
}
