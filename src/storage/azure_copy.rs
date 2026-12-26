//! Waiting for a copy that Azure finishes later.
//!
//! Azure may accept a copy and answer `x-ms-copy-status: pending`; Microsoft promises no
//! copy at once, not even within a container. Until it is done the new object is empty,
//! and deleting the old one makes it fail. `object_store` ignores that header, so
//! `AzureConnector`, a layer under its Azure client, notes it for `object_copy`. A copy
//! that is done at once stays one request.

use crate::events::event::{Event, Events};
use anyhow::{bail, Result};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use object_store::path::Path as ObjectPath;
use object_store::{ClientOptions, ObjectStore, ObjectStoreExt};
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

const POLL_INTERVAL: Duration = Duration::from_secs(1);
/// After this many polls a run says what it is waiting for.
const POLLS_BEFORE_NOTICE: u32 = 60;

tokio::task_local! {
    /// What the last answer inside `noted` said about a copy. The client makes its
    /// requests in the task that calls it.
    static LAST_COPY: RefCell<Option<CopyState>>;
}

/// The `x-ms-copy-*` headers of an answer.
pub(crate) struct CopyState {
    id: Option<String>,
    status: String,
    reason: Option<String>,
}

impl CopyState {
    fn of(response: &HttpResponse) -> Option<Self> {
        let header = |name: &str| {
            let value = response.headers().get(name)?.to_str().ok()?;
            Some(value.to_string())
        };
        Some(Self {
            id: header("x-ms-copy-id"),
            status: header("x-ms-copy-status")?,
            reason: header("x-ms-copy-status-description"),
        })
    }
}

/// The answer to `request`, and what it said about a copy: nothing, unless it is Azure's.
pub(crate) async fn noted<T>(request: impl Future<Output = T>) -> (T, Option<CopyState>) {
    let request = async {
        let answer = request.await;
        (answer, LAST_COPY.with(|last| last.take()))
    };
    LAST_COPY.scope(RefCell::default(), request).await
}

/// Wait until the accepted copy of `from` to `to` is done, and fail if Azure gives up on
/// it. Azure ends a pending copy itself, after two weeks at most, so there is no limit here.
pub(crate) async fn finish(
    store: &dyn ObjectStore,
    from: &ObjectPath,
    to: &ObjectPath,
    mut copy: CopyState,
    events: &Events,
) -> Result<()> {
    let mut polls = 0;
    while copy.status == "pending" {
        if polls == POLLS_BEFORE_NOTICE {
            let what = format!("waiting for Azure to finish copying {from} to {to}");
            events.send(Event::Waiting(what));
        }
        polls += 1;
        tokio::time::sleep(POLL_INTERVAL).await;
        let (object, now) = noted(store.head(to)).await;
        object?;
        copy = match now {
            Some(now) if now.id == copy.id => now,
            _ => bail!("{to} was replaced while Azure copied {from} to it"),
        };
    }
    if copy.status != "success" {
        let reason = copy.reason.unwrap_or_else(|| "no reason given".to_string());
        bail!("Azure ended the copy as '{}': {reason}", copy.status);
    }
    Ok(())
}

/// The default HTTP client, which also notes what Azure says about a copy.
#[derive(Debug)]
pub(crate) struct AzureConnector;

impl HttpConnector for AzureConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let client = ReqwestConnector::default().connect(options)?;
        Ok(HttpClient::new(NoteCopies(client)))
    }
}

#[derive(Debug)]
struct NoteCopies(HttpClient);

impl HttpService for NoteCopies {
    // Written out as `#[async_trait]` expands it: that crate is not a dependency.
    fn call<'a, 'async_trait>(
        &'a self,
        request: HttpRequest,
    ) -> Pin<Box<dyn Future<Output = Result<HttpResponse, HttpError>> + Send + 'async_trait>>
    where
        'a: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let response = self.0.execute(request).await?;
            // An error only means that the request is not made inside `noted`.
            let _ = LAST_COPY.try_with(|last| last.replace(CopyState::of(&response)));
            Ok(response)
        })
    }
}
