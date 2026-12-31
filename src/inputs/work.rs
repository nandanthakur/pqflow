//! One command at work on a loaded project: what it has opened so far, gone when it ends.

use crate::project::config::Connector;
use crate::project::connector::Opening;
use crate::project::loaded::Loaded;
use anyhow::{anyhow, Result};
use datafusion::catalog::TableProvider;
use datafusion::prelude::DataFrame;
use std::collections::BTreeMap;
use std::future::Future;
use std::ops::Deref;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::OnceCell;

pub struct Work<'a> {
    loaded: &'a Loaded,
    /// The tables of the sources that read all their rows when they are opened, by source name:
    /// a command opens each of them once. Each has a cell of its own, so one that is slow to
    /// answer holds up only those who ask for the same. A failure is kept as its message, so a
    /// second ask gets the same answer without another request.
    opened: Mutex<BTreeMap<String, Arc<OnceCell<OpenedTable>>>>,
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
    /// ask, and the others get what that one got. `other` opens the source whose rows it needs,
    /// and is only awaited when this one is opened.
    pub async fn table_of(
        &self,
        name: &str,
        connector: &Connector,
        other: impl Future<Output = Result<Option<DataFrame>>>,
    ) -> Result<Arc<dyn TableProvider>> {
        let source = &connector.source;
        let open = async {
            let other = other.await?;
            let opening = Opening::new(name, self.root());
            match &other {
                Some(rows) => source.open_with(opening, rows).await,
                None => source.open(opening).await,
            }
        };
        if !source.reads_on_open() {
            return open.await;
        }
        let cell = {
            let mut opened = self.opened.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(opened.entry(name.to_string()).or_default())
        };
        let open = || async { open.await.map_err(|e| format!("{e:#}")) };
        let table = cell.get_or_init(open).await;
        table.clone().map_err(|message| anyhow!(message))
    }
}

/// So that a function that opens no source can take the project alone.
impl Deref for Work<'_> {
    type Target = Loaded;

    fn deref(&self) -> &Loaded {
        self.loaded
    }
}
