//! Copying objects within a store. A store does each by itself in one request, except S3
//! for an object over 5 GB. That one is read and uploaded again in parts, through this
//! machine: `object_store` can't ask S3 to copy the parts
//! (apache/arrow-rs-object-store#563). The new object appears when its last part is in,
//! so a copy that fails leaves what was at `to`. Azure may finish a copy later
//! (`azure_copy`); `copy` waits for it, but what was at `to` is gone once it is accepted.
//!
//! The requests for many objects overlap (`at_once`), but not the copies in parts.

use crate::events::event::Events;
use crate::storage::azure_copy;
use anyhow::{Context, Result};
use futures::future::try_join_all;
use futures::{stream, StreamExt, TryStreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt};
use std::future::Future;
use std::ops::Range;

/// The largest object S3 copies in one request.
const S3_LARGEST_COPY: u64 = 5 * 1024 * 1024 * 1024;
/// S3 takes at most this many parts, and none but the last under 5 MiB.
const MOST_PARTS: u64 = 10_000;
const SMALLEST_PART: u64 = 8 * 1024 * 1024;
/// How many parts are read, then uploaded, at the same time. All of them are in memory.
const PARTS_AT_ONCE: usize = 8;
/// How many objects a model has copied, or deleted, at the same time.
const OBJECTS_AT_ONCE: usize = 16;

/// Make `requests`, a few at the same time, and return the answers in any order. All of them
/// are in when this returns `Ok`. The first failure ends it; what was asked for by then may
/// or may not be done. They come as futures because a closure that makes them from references
/// can't be held in a task that moves between threads.
pub(crate) async fn at_once<T>(requests: Vec<impl Future<Output = Result<T>>>) -> Result<Vec<T>> {
    stream::iter(requests)
        .buffer_unordered(OBJECTS_AT_ONCE)
        .try_collect()
        .await
}

/// `copy` for every (from, to) of `objects`. The ones to send in parts wait for the others,
/// then go one after the other: each fills memory with its parts, and a failure elsewhere
/// would end it without the abort of its upload.
pub(crate) async fn copy_all(
    store: &dyn ObjectStore,
    objects: &[(ObjectPath, ObjectPath)],
    events: &Events,
) -> Result<()> {
    let copies = objects
        .iter()
        .map(|(from, to)| copy_by_store(store, from, to, events))
        .collect();
    let copied = at_once(copies).await?;
    for too_large in copied.into_iter().flatten() {
        too_large.send(store).await?;
    }
    Ok(())
}

/// Copy `from` to `to`, replacing what is there. It is done when this returns, so `from`
/// may be deleted.
pub(crate) async fn copy(
    store: &dyn ObjectStore,
    from: &ObjectPath,
    to: &ObjectPath,
    events: &Events,
) -> Result<()> {
    match copy_by_store(store, from, to, events).await? {
        Some(too_large) => too_large.send(store).await,
        None => Ok(()),
    }
}

/// An object that the store did not copy because of its size.
struct TooLarge<'a> {
    from: &'a ObjectPath,
    to: &'a ObjectPath,
    size: u64,
    refusal: object_store::Error,
}

impl TooLarge<'_> {
    async fn send(self, store: &dyn ObjectStore) -> Result<()> {
        copy_in_parts(store, self.from, self.to, self.size)
            .await
            .with_context(|| format!("sending it in parts, as the store said: {}", self.refusal))
    }
}

/// Have the store copy `from` to `to`, unless that is too large for it.
async fn copy_by_store<'a>(
    store: &dyn ObjectStore,
    from: &'a ObjectPath,
    to: &'a ObjectPath,
    events: &Events,
) -> Result<Option<TooLarge<'a>>> {
    let refusal = match azure_copy::noted(store.copy(from, to)).await {
        (Ok(()), None) => return Ok(None),
        (Ok(()), Some(accepted)) => {
            azure_copy::finish(store, from, to, accepted, events).await?;
            return Ok(None);
        }
        (Err(refusal), _) => refusal,
    };
    // Asked for only now, so that other copies stay one request.
    match store.head(from).await {
        Ok(object) if is_too_large(object.size, &refusal.to_string()) => Ok(Some(TooLarge {
            from,
            to,
            size: object.size,
            refusal,
        })),
        _ => Err(refusal.into()),
    }
}

/// Whether the size of an object is why the store did not copy it. The text is S3's; a
/// store that speaks its protocol may have a lower limit or other words.
fn is_too_large(size: u64, refusal: &str) -> bool {
    size > S3_LARGEST_COPY || refusal.contains("larger than the maximum allowable size")
}

async fn copy_in_parts(
    store: &dyn ObjectStore,
    from: &ObjectPath,
    to: &ObjectPath,
    size: u64,
) -> Result<()> {
    let mut upload = store.put_multipart(to).await?;
    let sent = match send_parts(store, from, size, upload.as_mut()).await {
        Ok(()) => upload.complete().await.map(|_| ()),
        Err(e) => Err(e),
    };
    let Err(error) = sent else { return Ok(()) };
    // The parts that arrived are stored, and paid for, until the upload is aborted.
    match upload.abort().await {
        Ok(()) => Err(error.into()),
        Err(abort) => Err(error)
            .with_context(|| format!("an unfinished upload of {to} is left in the store: {abort}")),
    }
}

async fn send_parts(
    store: &dyn ObjectStore,
    from: &ObjectPath,
    size: u64,
    upload: &mut dyn MultipartUpload,
) -> object_store::Result<()> {
    // A group is read, then uploaded: a download left waiting while others upload would
    // run into the client's timeout.
    for group in parts(size).chunks(PARTS_AT_ONCE) {
        let reads = group.iter().map(|part| store.get_range(from, part.clone()));
        let parts = try_join_all(reads).await?;
        try_join_all(parts.into_iter().map(|part| upload.put_part(part.into()))).await?;
    }
    Ok(())
}

/// The byte ranges of the parts of an object, all of one size but the last.
fn parts(size: u64) -> Vec<Range<u64>> {
    let part = SMALLEST_PART.max(size.div_ceil(MOST_PARTS));
    (0..size.div_ceil(part))
        .map(|n| n * part..size.min((n + 1) * part))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_refusal_for_the_size_is_too_large() {
        let s3 = "InvalidRequest: The specified copy source is larger than the maximum \
                  allowable size for a copy source: 5368709120";
        assert!(is_too_large(10, s3));
        assert!(is_too_large(S3_LARGEST_COPY + 1, "other words"));
        assert!(!is_too_large(S3_LARGEST_COPY, "AccessDenied"));
    }

    #[test]
    fn parts_cover_the_object_and_are_at_most_ten_thousand() {
        let sizes = [
            1,
            SMALLEST_PART,
            SMALLEST_PART + 1,
            S3_LARGEST_COPY + 1,
            100_000_000_001,
            5_000_000_000_000,
        ];
        for size in sizes {
            let parts = parts(size);
            assert!(parts.len() as u64 <= MOST_PARTS, "{size}");
            assert_eq!((parts[0].start, parts[parts.len() - 1].end), (0, size));
            assert!(parts.windows(2).all(|w| w[0].end == w[1].start));
            let largest = parts[0].end;
            let (_, all_but_last) = parts.split_last().unwrap();
            assert!(all_but_last.iter().all(|p| p.end - p.start == largest));
        }
    }
}
