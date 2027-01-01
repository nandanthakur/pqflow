//! Where the OpenLineage events of a run go (`RunOptions::openlineage`): a local file, or a web
//! address. Neither can stop the run. After the first event that can't be written or sent, which is
//! a warning, no more are.
//!
//! The run's own handler gets every event first. Events are sent by a task of their own, one
//! after the other, so that a slow server doesn't slow the builds; the run waits for the rest at
//! its end, but not forever. No message has more of the address than its origin, as the rest can
//! hold a secret.

use crate::engine::results::check_path;
use crate::events::event::{Event, Events};
use crate::events::openlineage::{Converter, Dataset, Jobs};
use crate::project::config::Source;
use crate::project::loaded::Loaded;
use crate::project::output_paths::model_output;
use crate::storage::location::Location;
use crate::storage::web::{is_local, is_web};
use crate::util::errors::{ErrorKind, ResultExt};
use anyhow::{anyhow, bail, Context, Result};
use reqwest::header::{HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{redirect, Client, Url};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::task::JoinHandle;

const NAMESPACE: &str = "OPENLINEAGE_NAMESPACE";
const API_KEY: &str = "OPENLINEAGE_API_KEY";
const DEFAULT_NAMESPACE: &str = "pqflow";
/// How long the server may take for one event.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a run that is over waits for the events that aren't sent yet.
const LAST_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) struct LineageLog {
    shared: Arc<Mutex<Shared>>,
    /// What prints or keeps the events of the run.
    inner: Events,
    sending: Option<JoinHandle<()>>,
}

struct Shared {
    converter: Converter,
    /// `None` after a failure, and when the run is over.
    sink: Option<Sink>,
}

enum Sink {
    File(File),
    Web(UnboundedSender<Value>),
}

impl LineageLog {
    /// A file that can't be made or an address that can't be one is an error, before anything is
    /// built.
    pub(super) fn open(to: &str, loaded: &Loaded, inner: &Events) -> Result<Self> {
        let converter = Converter::new(jobs(loaded)?);
        let (sink, sending) = match is_web(to) {
            true => {
                let server = Server::new(to).context("openlineage")?;
                let (sender, events) = unbounded_channel();
                let sending = tokio::spawn(server.send_all(events, inner.clone()));
                (Sink::Web(sender), Some(sending))
            }
            false => {
                let checked = check_path(to).map_err(|e| anyhow!("openlineage: {e}"));
                checked?;
                let file = File::create(to).with_context(|| format!("creating {to}"));
                (Sink::File(file.of_kind(ErrorKind::Storage)?), None)
            }
        };
        let sink = Some(sink);
        Ok(Self {
            shared: Arc::new(Mutex::new(Shared { converter, sink })),
            inner: inner.clone(),
            sending,
        })
    }

    /// Where the run sends its events instead.
    pub(super) fn events(&self) -> Events {
        let (shared, inner) = (self.shared.clone(), self.inner.clone());
        Events::to(move |event: Event| {
            let now = SystemTime::now();
            let failed = {
                let mut shared = shared.lock().unwrap_or_else(PoisonError::into_inner);
                let converted = shared.converter.convert(&event, now);
                shared.write(converted)
            };
            inner.send(event);
            warn_of(&inner, failed);
        })
    }

    /// The run is over, however it ended.
    pub(super) async fn finish(self) {
        let failed = {
            let mut shared = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            let last = shared.converter.finish(SystemTime::now());
            let failed = shared.write(last);
            // The task ends when it has sent what is left.
            shared.sink = None;
            failed
        };
        warn_of(&self.inner, failed);
        let Some(mut sending) = self.sending else {
            return;
        };
        if tokio::time::timeout(LAST_TIMEOUT, &mut sending)
            .await
            .is_err()
        {
            sending.abort();
            self.inner.warn(format!(
                "the server for OpenLineage events is slow: some were not sent in the {} seconds \
                 after the run",
                LAST_TIMEOUT.as_secs()
            ));
        }
    }
}

impl Shared {
    /// Returns the error after which nothing more is written.
    fn write(&mut self, events: Vec<Value>) -> Option<std::io::Error> {
        for event in events {
            match &mut self.sink {
                Some(Sink::File(file)) => {
                    // One write for the line, so that a reader sees no half of it.
                    if let Err(e) = file.write_all(format!("{event}\n").as_bytes()) {
                        self.sink = None;
                        return Some(e);
                    }
                }
                // The task has stopped after a failure that it warned of.
                Some(Sink::Web(sender)) if sender.send(event).is_err() => self.sink = None,
                Some(Sink::Web(_)) | None => {}
            }
        }
        None
    }
}

fn warn_of(events: &Events, failed: Option<std::io::Error>) {
    if let Some(e) = failed {
        events.warn(format!("no more OpenLineage events are written: {e}"));
    }
}

struct Server {
    client: Client,
    url: Url,
    key: Option<HeaderValue>,
}

impl Server {
    fn new(address: &str) -> Result<Self> {
        let url = Url::parse(address).map_err(|_| anyhow!("the address is not a web address"))?;
        let host = url.host_str().context("the address has no host")?;
        if !url.username().is_empty() || url.password().is_some() {
            bail!("the address has credentials in it; set {API_KEY} instead");
        }
        let key = variable(API_KEY);
        if key.is_some() && url.scheme() == "http" && !is_local(host) {
            bail!("{API_KEY} is set, and is sent only to an https:// address or to localhost");
        }
        let key = key.map(|key| {
            let value = HeaderValue::from_str(&format!("Bearer {key}"));
            let mut value =
                value.map_err(|_| anyhow!("{API_KEY} has a character that a header can't have"))?;
            value.set_sensitive(true);
            anyhow::Ok(value)
        });
        let client = Client::builder()
            .redirect(redirect::Policy::none())
            .timeout(ANSWER_TIMEOUT)
            .build()
            .map_err(|_| anyhow!("could not set up an HTTP client"))?;
        Ok(Self {
            client,
            url,
            key: key.transpose()?,
        })
    }

    async fn send_all(self, mut lines: UnboundedReceiver<Value>, events: Events) {
        while let Some(event) = lines.recv().await {
            if let Err(why) = self.send(&event).await {
                events.warn(format!(
                    "no OpenLineage events are sent any more: {} {why}",
                    self.url.origin().ascii_serialization()
                ));
                return;
            }
        }
    }

    async fn send(&self, event: &Value) -> Result<(), String> {
        let request = self.client.post(self.url.clone());
        let request = request.header(CONTENT_TYPE, "application/json");
        let request = match &self.key {
            Some(key) => request.header(AUTHORIZATION, key),
            None => request,
        };
        // The error itself has the whole address.
        let answer = request.body(event.to_string()).send().await;
        let answer = answer.map_err(|e| match e.is_timeout() {
            true => "took too long to answer".to_string(),
            false => "can't be reached".to_string(),
        })?;
        match answer.status() {
            status if status.is_success() => Ok(()),
            status => Err(format!("answered HTTP {status}")),
        }
    }
}

/// A variable that is set to nothing isn't set.
fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn jobs(loaded: &Loaded) -> Result<Jobs> {
    let namespace = variable(NAMESPACE).unwrap_or_else(|| DEFAULT_NAMESPACE.to_string());
    let own = |name: &str| Dataset {
        namespace: namespace.clone(),
        name: name.to_string(),
    };
    let mut datasets = BTreeMap::new();
    for (name, source) in loaded.config().sources.iter() {
        let dataset = match source {
            Source::File(file) => stored(&Location::parse(loaded.root(), &file.path)?),
            // Its server is known to its connector only.
            Source::Connector(_) => own(name),
        };
        datasets.insert(name.to_string(), dataset);
    }
    let mut reads = BTreeMap::new();
    for model in loaded.dag().models() {
        let dataset = match model.has_output() {
            true => stored(&model_output(loaded, model)?),
            false => own(&model.name),
        };
        datasets.insert(model.name.clone(), dataset);
        reads.insert(model.name.clone(), model.reads());
    }
    Ok(Jobs {
        namespace,
        datasets,
        reads,
    })
}

/// As the naming conventions of OpenLineage have it.
fn stored(location: &Location) -> Dataset {
    match location.resolved() {
        Location::Local(path) => Dataset {
            namespace: "file".to_string(),
            name: path.display().to_string(),
        },
        Location::Remote {
            scheme,
            bucket,
            key,
        } => Dataset {
            namespace: scheme.store_url(&bucket),
            name: key,
        },
    }
}
