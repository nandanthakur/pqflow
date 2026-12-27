//! One command at work on a loaded project: what it has opened so far, gone when it ends.

use crate::project::config::Connector;
use crate::project::connector::Opening;
use crate::project::loaded::Loaded;
use anyhow::{anyhow, Result};
use datafusion::catalog::TableProvider;
use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct Work<'a> {
    loaded: &'a Loaded,
    /// The tables of the sources that read all their rows when they are opened, by source name:
    /// a command opens each of them once. A failure is kept as its message, so a second ask gets
    /// the same answer without another request.
    opened: Mutex<BTreeMap<String, OpenedTable>>,
}

type OpenedTable = Result<Arc<dyn TableProvider>, String>;

impl<'a> Work<'a> {
    pub fn on(loaded: &'a Loaded) -> Self {
        Self {
            loaded,
            opened: Mutex::default(),
        }
    }

    /// The table of a source with a `type`. One that reads all its rows is opened on the first
    /// ask, and the others get what that one got.
    pub async fn table_of(
        &self,
        name: &str,
        connector: &Connector,
    ) -> Result<Arc<dyn TableProvider>> {
        let source = &connector.source;
        let opening = Opening::new(name, self.root());
        if !source.reads_on_open() {
            return source.open(opening).await;
        }
        let mut opened = self.opened.lock().await;
        if !opened.contains_key(name) {
            let result = source.open(opening).await.map_err(|e| format!("{e:#}"));
            opened.insert(name.to_string(), result);
        }
        opened[name].clone().map_err(|message| anyhow!(message))
    }
}

/// So that a function that opens no source can take the project alone.
impl Deref for Work<'_> {
    type Target = Loaded;

    fn deref(&self) -> &Loaded {
        self.loaded
    }
}
