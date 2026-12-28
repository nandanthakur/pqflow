//! The lock of a remote `output_dir`, for projects that set `remote_lock`: an object that
//! says who holds it, which its holder writes again every 20 seconds.
//!
//! No operating system frees this lock when its holder is killed, so it expires. Every write
//! is conditional on the version before it: of two commands that want the lock one gets it,
//! and a holder that lost it can't take it back.
//!
//! Clocks differ between machines, so the age of the object alone never takes the lock from
//! anybody. A command that finds an old one watches it first, and a holder that lives writes
//! it in that time.
//!
//! A holder that was suspended for longer than the lock lasts goes on after somebody else took
//! it. It is told, and `StateFile` refuses its save, as for runs without a lock.

use crate::events::event::Events;
use crate::storage::location::{Location, Scheme};
use crate::storage::lock::{LockHeld, LOCK_FILE};
use crate::util::errors::{ErrorKind, ResultExt};
use anyhow::{bail, Context, Result};
use datafusion::prelude::SessionContext;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

#[derive(Debug, Clone, Copy)]
struct Timing {
    /// Between two writes of the holder, and the longest that one may take.
    renew: Duration,
    /// The age from which a lock may belong to nobody.
    expires: Duration,
    /// How long such a lock is watched. Longer than two `renew`, the most that a holder
    /// needs for its next write.
    watch: Duration,
}

const TIMING: Timing = Timing {
    renew: Duration::from_secs(20),
    expires: Duration::from_secs(120),
    watch: Duration::from_secs(45),
};

/// How often a refused write is tried again on the version that is there. One is enough: only
/// an earlier write of the same command, whose answer was lost, can come in between.
const TRIES: usize = 3;

const HELD: &str = "held";
const FREE: &str = "free";

/// Holds the lock. Dropping it frees the lock too, if the program goes on for long enough.
pub(crate) struct RemoteLock {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl RemoteLock {
    /// Free the lock, and wait until that is written.
    pub(crate) async fn release(self) {
        drop(self.stop);
        // It has no result: what goes wrong is a warning.
        let _ = self.task.await;
    }
}

/// Take the lock of the remote `root`, whose store is registered on `ctx`. A lock that
/// another command holds is an error, `LockHeld`.
pub(crate) async fn acquire(
    ctx: &SessionContext,
    root: &Location,
    events: &Events,
) -> Result<RemoteLock> {
    acquire_with(ctx, root, events, TIMING).await
}

async fn acquire_with(
    ctx: &SessionContext,
    root: &Location,
    events: &Events,
    timing: Timing,
) -> Result<RemoteLock> {
    let held = || LockHeld {
        output_dir: root.to_string(),
    };
    let mut lease = Lease::of(ctx, root)?;
    let mut found = lease.read().await?;
    let mut is_taken_over = false;
    if let Some(old) = found.take_if(|found| found.is_held()) {
        if old.age() < timing.expires {
            return Err(held().into());
        }
        sleep(timing.watch).await;
        found = lease.read().await?;
        is_taken_over = found.as_ref().is_some_and(Found::is_held);
        if is_taken_over && found.as_ref().is_some_and(|new| new.text != old.text) {
            return Err(held().into());
        }
    }
    let is_new = found.is_none();
    lease.version = found.map(|found| found.version);
    // The second write of a new object shows whether the store can also update one.
    if !lease.write(HELD).await? || (is_new && !lease.write(HELD).await?) {
        return Err(held().into());
    }
    if is_taken_over {
        events.warn(format!(
            "took over the lock {}: the command that held it ended without freeing it",
            lease.location
        ));
    }
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(keep(lease, stopped, events.clone(), timing.renew));
    Ok(RemoteLock { stop, task })
}

/// Renew the lock until `stopped`, then free it.
async fn keep(
    mut lease: Lease,
    mut stopped: oneshot::Receiver<()>,
    events: Events,
    renew: Duration,
) {
    let lost = |lease: &Lease| {
        events.warn(format!(
            "another command took the lock {} from this one, which didn't renew it in time; \
             two runs may overlap",
            lease.location
        ));
    };
    loop {
        tokio::select! {
            _ = &mut stopped => break,
            () = sleep(renew) => {}
        }
        // A write that fails or takes too long is no loss yet: the next one comes before the
        // lock expires, and finds out if it is too late.
        if let Ok(Ok(false)) = timeout(renew, lease.write(HELD)).await {
            return lost(&lease);
        }
    }
    match timeout(renew, lease.write(FREE)).await {
        Ok(Ok(true)) => {}
        Ok(Ok(false)) => lost(&lease),
        Ok(Err(_)) | Err(_) => events.warn(format!(
            "the lock {} could not be freed; it expires two minutes after its last renewal",
            lease.location
        )),
    }
}

/// The lock object as one command sees it.
struct Lease {
    location: Location,
    store: Arc<dyn ObjectStore>,
    key: ObjectPath,
    /// A random name for this command.
    holder: String,
    /// Counts the writes, so that no two have the same text: on S3 those have one ETag.
    writes: u64,
    /// The version that the next write replaces; `None` while there is no object.
    version: Option<UpdateVersion>,
}

struct Found {
    text: String,
    version: UpdateVersion,
    modified: SystemTime,
}

impl Found {
    /// A text that this version doesn't know belongs to somebody.
    fn is_held(&self) -> bool {
        !self.text.starts_with(FREE)
    }

    fn is_of(&self, holder: &str) -> bool {
        self.text.split_whitespace().nth(1) == Some(holder)
    }

    /// How far its time is from this machine's, also when it is in the future.
    fn age(&self) -> Duration {
        let age = SystemTime::now().duration_since(self.modified);
        age.unwrap_or_else(|e| e.duration())
    }
}

impl Lease {
    fn of(ctx: &SessionContext, root: &Location) -> Result<Self> {
        let location = root.join(LOCK_FILE);
        let (store, key) = location.store(ctx)?;
        Ok(Self {
            location,
            store,
            key,
            holder: format!("{:016x}", RandomState::new().build_hasher().finish()),
            writes: 0,
            version: None,
        })
    }

    async fn read(&self) -> Result<Option<Found>> {
        let read_error = || format!("reading the lock {}", self.location);
        let got = match self.store.get(&self.key).await {
            Ok(got) => got,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e).with_context(read_error).of_kind(ErrorKind::Storage),
        };
        let version = UpdateVersion {
            e_tag: got.meta.e_tag.clone(),
            version: got.meta.version.clone(),
        };
        if !self.can_update(&version) {
            return self.unsupported();
        }
        let modified = got.meta.last_modified.into();
        let bytes = got.bytes().await.with_context(read_error);
        let bytes = bytes.of_kind(ErrorKind::Storage)?;
        Ok(Some(Found {
            text: String::from_utf8_lossy(&bytes).into_owned(),
            version,
            modified,
        }))
    }

    /// Write that this command holds the lock, or that nobody does. False when another
    /// command has it, or somebody removed it.
    async fn write(&mut self, state: &str) -> Result<bool> {
        self.writes += 1;
        let text = format!("{state} {} {}\n", self.holder, self.writes);
        for _ in 0..TRIES {
            let options = PutOptions {
                mode: match &self.version {
                    Some(version) => PutMode::Update(version.clone()),
                    None => PutMode::Create,
                },
                ..PutOptions::default()
            };
            let put = self.store.put_opts(&self.key, text.clone().into(), options);
            match put.await {
                Ok(put) => {
                    let version = UpdateVersion {
                        e_tag: put.e_tag,
                        version: put.version,
                    };
                    if self.can_update(&version) {
                        self.version = Some(version);
                        return Ok(true);
                    }
                }
                Err(
                    object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. }
                    | object_store::Error::NotFound { .. },
                ) => {}
                Err(object_store::Error::NotImplemented { .. }) => return self.unsupported(),
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("writing the lock {}", self.location))
                        .of_kind(ErrorKind::Storage)
                }
            }
            // Refused, or a server that doesn't name the version it wrote. The client sends a
            // write again when its answer is lost, so what is there can be this command's.
            let found = self.read().await?;
            let Some(found) = found.filter(|found| found.is_of(&self.holder)) else {
                return Ok(false);
            };
            self.version = Some(found.version);
            if found.text == text {
                return Ok(true);
            }
        }
        bail!("the lock {} changes while it is written", self.location)
    }

    /// Whether the store can make a write conditional on `version`. Google Cloud Storage
    /// goes by the generation alone.
    fn can_update(&self, version: &UpdateVersion) -> bool {
        match self.location.scheme() {
            Some(Scheme::Gcs) => version.version.is_some(),
            _ => version.e_tag.is_some() || version.version.is_some(),
        }
    }

    fn unsupported<T>(&self) -> Result<T> {
        let error = anyhow::anyhow!(
            "remote_lock needs a store with conditional writes, and that of {} has none \
             (for S3, AWS_CONDITIONAL_PUT=disabled turns them off)",
            self.location
        );
        Err(error).of_kind(ErrorKind::Storage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::event::Event;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use object_store::memory::InMemory;
    use std::path::Path;
    use std::sync::Mutex;

    /// Every lock looks expired, so only watching it tells whether its holder lives.
    const OLD: Timing = Timing {
        renew: Duration::from_millis(20),
        expires: Duration::ZERO,
        watch: Duration::from_secs(1),
    };

    struct Bucket {
        ctx: SessionContext,
        root: Location,
        store: Arc<InMemory>,
        warnings: Arc<Mutex<Vec<String>>>,
        events: Events,
    }

    impl Bucket {
        fn new(scheme: &str) -> Self {
            let store = Arc::new(InMemory::new());
            let ctx = SessionContext::new();
            let url = ObjectStoreUrl::parse(format!("{scheme}://bucket")).unwrap();
            ctx.register_object_store(url.as_ref(), store.clone());
            let warnings: Arc<Mutex<Vec<String>>> = Arc::default();
            let seen = warnings.clone();
            let events = Events::to(move |event| {
                if let Event::Warning(text) = event {
                    seen.lock().unwrap().push(text);
                }
            });
            Self {
                ctx,
                root: Location::parse(Path::new("."), &format!("{scheme}://bucket/out")).unwrap(),
                store,
                warnings,
                events,
            }
        }

        async fn acquire(&self, timing: Timing) -> Result<RemoteLock> {
            acquire_with(&self.ctx, &self.root, &self.events, timing).await
        }

        fn key(&self) -> ObjectPath {
            ObjectPath::from(format!("out/{LOCK_FILE}"))
        }

        async fn text(&self) -> String {
            let got = self.store.get(&self.key()).await.unwrap();
            String::from_utf8(got.bytes().await.unwrap().to_vec()).unwrap()
        }

        async fn put(&self, text: &str) {
            let text = text.to_string();
            self.store.put(&self.key(), text.into()).await.unwrap();
        }

        fn warnings(&self) -> Vec<String> {
            self.warnings.lock().unwrap().clone()
        }
    }

    fn is_held(result: Result<RemoteLock>) -> bool {
        result.is_err_and(|e| e.downcast_ref::<LockHeld>().is_some())
    }

    #[tokio::test]
    async fn one_command_at_a_time_has_the_lock() {
        let bucket = Bucket::new("s3");
        for _ in 0..2 {
            let lock = bucket.acquire(TIMING).await.unwrap();
            assert!(bucket.text().await.starts_with(HELD));
            assert!(is_held(bucket.acquire(TIMING).await));
            lock.release().await;
            assert!(bucket.text().await.starts_with(FREE));
        }
        assert!(bucket.warnings().is_empty());
    }

    #[tokio::test]
    async fn of_two_that_find_no_lock_one_gets_it() {
        let bucket = Bucket::new("s3");
        let mut first = Lease::of(&bucket.ctx, &bucket.root).unwrap();
        let mut second = Lease::of(&bucket.ctx, &bucket.root).unwrap();
        assert!(first.read().await.unwrap().is_none());
        assert!(second.read().await.unwrap().is_none());
        assert!(first.write(HELD).await.unwrap());
        assert!(!second.write(HELD).await.unwrap());
        assert!(first.write(HELD).await.unwrap());
    }

    #[tokio::test]
    async fn a_holder_that_lives_keeps_a_lock_that_looks_expired() {
        let bucket = Bucket::new("s3");
        let lock = bucket.acquire(OLD).await.unwrap();
        assert!(is_held(bucket.acquire(OLD).await));
        lock.release().await;
        assert!(bucket.warnings().is_empty());
    }

    #[tokio::test]
    async fn the_lock_of_a_killed_command_is_taken_over_once_it_expired() {
        let bucket = Bucket::new("s3");
        bucket.put("held 00000000deadbeef 7\n").await;
        assert!(is_held(bucket.acquire(TIMING).await));
        let lock = bucket.acquire(OLD).await.unwrap();
        lock.release().await;
        assert!(bucket.text().await.starts_with(FREE));
        let warnings = bucket.warnings();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("took over the lock s3://bucket/out/"));
    }

    #[tokio::test]
    async fn a_holder_that_lost_the_lock_leaves_it_to_the_other_one() {
        let bucket = Bucket::new("s3");
        let lock = bucket.acquire(TIMING).await.unwrap();
        bucket.put("held 00000000deadbeef 1\n").await;
        lock.release().await;
        assert_eq!(bucket.text().await, "held 00000000deadbeef 1\n");
        let warnings = bucket.warnings();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("another command took the lock"));
    }

    #[tokio::test]
    async fn a_write_whose_answer_was_lost_is_the_commands_own() {
        let bucket = Bucket::new("s3");
        let mut lease = Lease::of(&bucket.ctx, &bucket.root).unwrap();
        assert!(lease.write(HELD).await.unwrap());
        let before = lease.version.clone();
        assert!(lease.write(HELD).await.unwrap());
        lease.version = before;
        assert!(lease.write(FREE).await.unwrap());
        assert_eq!(bucket.text().await, format!("free {} 3\n", lease.holder));
    }

    #[tokio::test]
    async fn a_dropped_lock_is_freed() {
        let bucket = Bucket::new("s3");
        let RemoteLock { stop, task } = bucket.acquire(TIMING).await.unwrap();
        drop(stop);
        task.await.unwrap();
        assert!(bucket.text().await.starts_with(FREE));
    }

    #[tokio::test]
    async fn an_unknown_text_belongs_to_somebody() {
        let bucket = Bucket::new("s3");
        bucket.put("version = 2\n").await;
        assert!(is_held(bucket.acquire(TIMING).await));
    }

    /// `InMemory` names no generation, as some servers for Google Cloud Storage.
    #[tokio::test]
    async fn a_store_without_conditional_updates_is_an_error() {
        let bucket = Bucket::new("gs");
        let error = bucket.acquire(TIMING).await.err().unwrap();
        assert!(format!("{error:#}").contains("remote_lock needs a store"));
    }
}
