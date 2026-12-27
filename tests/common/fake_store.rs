//! A store in front of another (in memory unless given one) that counts the requests
//! it gets and how many of them it gets at once, and can take its time to answer, refuse
//! a large copy as S3 does and fail in the middle of an upload.

use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    UploadPart,
};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

type Answer<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// What S3 answers to a copy of more than 5 GB.
const TOO_LARGE: &str = "InvalidRequest: The specified copy source is larger than the \
                         maximum allowable size for a copy source: 5368709120";

#[derive(Debug)]
pub struct FakeStore {
    inner: Arc<dyn ObjectStore>,
    lists: AtomicU32,
    gets: AtomicU32,
    /// The bytes those gets asked for.
    bytes: AtomicU64,
    /// Requests of every kind, the ones of uploads in parts too.
    requests: Arc<Requests>,
    /// The bytes of the largest object it copies.
    largest_copy: AtomicU64,
    copies: AtomicU32,
    copying: Overlap,
    deleting: Arc<Overlap>,
    uploads: Arc<Uploads>,
}

/// How many of one kind of request are being answered, and the most there were.
#[derive(Debug, Default)]
struct Overlap {
    now: AtomicU32,
    most: AtomicU32,
}

impl Overlap {
    fn start(&self) {
        let now = self.now.fetch_add(1, Ordering::Relaxed) + 1;
        self.most.fetch_max(now, Ordering::Relaxed);
    }

    fn end(&self) {
        self.now.fetch_sub(1, Ordering::Relaxed);
    }

    async fn during<T>(&self, answer: impl Future<Output = T>) -> T {
        self.start();
        let answer = answer.await;
        self.end();
        answer
    }

    fn take_most(&self) -> u32 {
        self.most.swap(0, Ordering::Relaxed)
    }
}

#[derive(Debug)]
struct Requests {
    count: AtomicU32,
    answering: Overlap,
    delay: Duration,
}

impl Requests {
    async fn answer(&self) {
        self.count.fetch_add(1, Ordering::Relaxed);
        if !self.delay.is_zero() {
            self.answering.during(tokio::time::sleep(self.delay)).await;
        }
    }
}

/// The uploads in parts.
#[derive(Debug)]
struct Uploads {
    unfinished: Overlap,
    largest_part: AtomicUsize,
    parts: AtomicU32,
    /// How many parts arrive; the ones after them fail.
    limit: AtomicU32,
}

impl Default for FakeStore {
    fn default() -> Self {
        Self::over(Arc::new(InMemory::new()))
    }
}

impl FakeStore {
    pub fn over(inner: Arc<dyn ObjectStore>) -> Self {
        Self::new(inner, Duration::ZERO)
    }

    /// In memory, and every request takes `delay`.
    pub fn slow(delay: Duration) -> Self {
        Self::new(Arc::new(InMemory::new()), delay)
    }

    fn new(inner: Arc<dyn ObjectStore>, delay: Duration) -> Self {
        Self {
            requests: Arc::new(Requests {
                count: AtomicU32::new(0),
                answering: Overlap::default(),
                delay,
            }),
            inner,
            lists: AtomicU32::new(0),
            gets: AtomicU32::new(0),
            bytes: AtomicU64::new(0),
            largest_copy: AtomicU64::new(u64::MAX),
            copies: AtomicU32::new(0),
            copying: Overlap::default(),
            deleting: Arc::default(),
            uploads: Arc::new(Uploads {
                unfinished: Overlap::default(),
                largest_part: AtomicUsize::new(0),
                parts: AtomicU32::new(0),
                limit: AtomicU32::new(u32::MAX),
            }),
        }
    }

    /// The (lists, gets) since the last call.
    pub fn take(&self) -> (u32, u32) {
        let take = |count: &AtomicU32| count.swap(0, Ordering::Relaxed);
        (take(&self.lists), take(&self.gets))
    }

    /// How many bytes were read since the last call.
    pub fn take_bytes(&self) -> u64 {
        self.bytes.swap(0, Ordering::Relaxed)
    }

    /// All the requests since the last call.
    pub fn take_requests(&self) -> u32 {
        self.requests.count.swap(0, Ordering::Relaxed)
    }

    /// The most requests of a `slow` store that were waiting at the same time since the last call.
    pub fn take_requests_at_once(&self) -> u32 {
        self.requests.answering.take_most()
    }

    /// From now on, refuse to copy an object of more than `bytes`.
    pub fn refuse_copies_over(&self, bytes: u64) {
        self.largest_copy.store(bytes, Ordering::Relaxed);
    }

    /// From now on, `parts` parts of uploads arrive and the ones after them fail.
    pub fn fail_after_parts(&self, parts: u32) {
        self.uploads.parts.store(0, Ordering::Relaxed);
        self.uploads.limit.store(parts, Ordering::Relaxed);
    }

    /// How many copies it made since the last call.
    pub fn take_copies(&self) -> u32 {
        self.copies.swap(0, Ordering::Relaxed)
    }

    /// The most copies it was asked for at the same time since the last call.
    pub fn take_copies_at_once(&self) -> u32 {
        self.copying.take_most()
    }

    /// The most deletes it was asked for at the same time since the last call.
    pub fn take_deletes_at_once(&self) -> u32 {
        self.deleting.take_most()
    }

    /// The most uploads that were unfinished at the same time since the last call.
    pub fn take_uploads_at_once(&self) -> u32 {
        self.uploads.unfinished.take_most()
    }

    /// Uploads that were started, and neither completed nor aborted.
    pub fn unfinished_uploads(&self) -> u32 {
        self.uploads.unfinished.now.load(Ordering::Relaxed)
    }

    pub fn largest_part(&self) -> usize {
        self.uploads.largest_part.load(Ordering::Relaxed)
    }
}

impl fmt::Display for FakeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "fake")
    }
}

fn refusal(message: &str) -> Error {
    Error::Generic {
        store: "S3",
        source: message.into(),
    }
}

// Written out as `#[async_trait]` expands it: that crate is not a dependency.
impl ObjectStore for FakeStore {
    fn put_opts<'a, 'b, 'r>(
        &'a self,
        to: &'b ObjectPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> Answer<'r, PutResult>
    where
        'a: 'r,
        'b: 'r,
        Self: 'r,
    {
        Box::pin(async move {
            self.requests.answer().await;
            self.inner.put_opts(to, payload, options).await
        })
    }

    fn put_multipart_opts<'a, 'b, 'r>(
        &'a self,
        to: &'b ObjectPath,
        options: PutMultipartOptions,
    ) -> Answer<'r, Box<dyn MultipartUpload>>
    where
        'a: 'r,
        'b: 'r,
        Self: 'r,
    {
        Box::pin(async move {
            self.requests.answer().await;
            let inner = self.inner.put_multipart_opts(to, options).await?;
            self.uploads.unfinished.start();
            let all = self.uploads.clone();
            let requests = self.requests.clone();
            Ok(Box::new(FakeUpload {
                inner,
                all,
                requests,
            }) as Box<dyn MultipartUpload>)
        })
    }

    fn get_opts<'a, 'b, 'r>(
        &'a self,
        from: &'b ObjectPath,
        options: GetOptions,
    ) -> Answer<'r, GetResult>
    where
        'a: 'r,
        'b: 'r,
        Self: 'r,
    {
        let head = options.head;
        if !head {
            self.gets.fetch_add(1, Ordering::Relaxed);
        }
        Box::pin(async move {
            self.requests.answer().await;
            let answer = self.inner.get_opts(from, options).await?;
            if !head {
                let bytes = answer.range.end - answer.range.start;
                self.bytes.fetch_add(bytes, Ordering::Relaxed);
            }
            Ok(answer)
        })
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<ObjectPath>>,
    ) -> BoxStream<'static, Result<ObjectPath>> {
        // One request for each object, as pqflow asks for each delete by itself.
        let (requests, deleting) = (self.requests.clone(), self.deleting.clone());
        let paths = paths.then(move |path| {
            let (requests, deleting) = (requests.clone(), deleting.clone());
            async move {
                deleting.during(requests.answer()).await;
                path
            }
        });
        self.inner.delete_stream(paths.boxed())
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.lists.fetch_add(1, Ordering::Relaxed);
        let requests = self.requests.clone();
        let objects = self.inner.list(prefix);
        let answer = async move {
            requests.answer().await;
            objects
        };
        futures::stream::once(answer).flatten().boxed()
    }

    fn list_with_delimiter<'a, 'b, 'r>(
        &'a self,
        prefix: Option<&'b ObjectPath>,
    ) -> Answer<'r, ListResult>
    where
        'a: 'r,
        'b: 'r,
        Self: 'r,
    {
        self.lists.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            self.requests.answer().await;
            self.inner.list_with_delimiter(prefix).await
        })
    }

    fn copy_opts<'a, 'b, 'c, 'r>(
        &'a self,
        from: &'b ObjectPath,
        to: &'c ObjectPath,
        options: CopyOptions,
    ) -> Answer<'r, ()>
    where
        'a: 'r,
        'b: 'r,
        'c: 'r,
        Self: 'r,
    {
        Box::pin(async move {
            self.copying.during(self.requests.answer()).await;
            let size = self.inner.head(from).await?.size;
            if size > self.largest_copy.load(Ordering::Relaxed) {
                return Err(refusal(TOO_LARGE));
            }
            self.copies.fetch_add(1, Ordering::Relaxed);
            self.inner.copy_opts(from, to, options).await
        })
    }
}

#[derive(Debug)]
struct FakeUpload {
    inner: Box<dyn MultipartUpload>,
    all: Arc<Uploads>,
    requests: Arc<Requests>,
}

impl MultipartUpload for FakeUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let size = data.content_length();
        self.all.largest_part.fetch_max(size, Ordering::Relaxed);
        let sent = self.all.parts.fetch_add(1, Ordering::Relaxed);
        if sent >= self.all.limit.load(Ordering::Relaxed) {
            return Box::pin(async { Err(refusal("the connection was lost")) });
        }
        let (requests, part) = (self.requests.clone(), self.inner.put_part(data));
        Box::pin(async move {
            requests.answer().await;
            part.await
        })
    }

    fn complete<'a, 'r>(&'a mut self) -> Answer<'r, PutResult>
    where
        'a: 'r,
        Self: 'r,
    {
        self.all.unfinished.end();
        Box::pin(async move {
            self.requests.answer().await;
            self.inner.complete().await
        })
    }

    fn abort<'a, 'r>(&'a mut self) -> Answer<'r, ()>
    where
        'a: 'r,
        Self: 'r,
    {
        self.all.unfinished.end();
        Box::pin(async move {
            self.requests.answer().await;
            self.inner.abort().await
        })
    }
}
