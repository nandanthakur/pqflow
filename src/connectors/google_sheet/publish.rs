//! Publishing to a tab of a Google Sheet. The settings are read in every build; `write`, which
//! sends the rows, needs the `google-sheets` feature, as reading a sheet does.

use super::{GoogleSheet, SheetSource};
use crate::project::connector::{BoxFuture, Destination, DestinationType, Rows, Settings, Written};
#[cfg(not(feature = "google-sheets"))]
use crate::util::errors::ErrorKind;
#[cfg(not(feature = "google-sheets"))]
use anyhow::anyhow;
use anyhow::{bail, Context, Error, Result};
use std::sync::Arc;

/// The longest title of a tab that Google takes.
const LONGEST_TITLE: usize = 100;

/// One tab, which pqflow makes.
pub(super) struct SheetTab {
    pub(super) id: String,
    pub(super) title: String,
}

impl DestinationType for GoogleSheet {
    fn name(&self) -> &str {
        "google_sheet"
    }

    fn variables(&self) -> &[&str] {
        &["url"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>> {
        settings.only(&["url", "sheet"])?;
        let title = super::tab_title(settings)?;
        let title = title.context("needs a sheet: the title of the tab to publish to")?;
        if title.chars().count() > LONGEST_TITLE {
            bail!("sheet is longer than the {LONGEST_TITLE} characters that Google allows");
        }
        // The tab is always named by its title, as pqflow makes it: the url's gid says nothing.
        let sheet = SheetSource::parse(settings.text("url")?, None).map_err(Error::msg)?;
        Ok(Arc::new(SheetTab {
            id: sheet.id,
            title,
        }))
    }
}

#[cfg(not(feature = "google-sheets"))]
fn unsupported() -> Error {
    ErrorKind::MissingFeature.error(anyhow!(
        "this build has no Google Sheets support; rebuild with `cargo build --features \
         google-sheets`"
    ))
}

/// The `target` of the tab with this title. Google takes titles that differ only in case for one.
pub(super) fn target(id: &str, title: &str) -> String {
    format!("google_sheet {id:?} {:?}", title.to_lowercase())
}

impl Destination for SheetTab {
    fn table(&self) -> &str {
        &self.title
    }

    fn target(&self) -> String {
        target(&self.id, &self.title)
    }

    #[cfg(not(feature = "google-sheets"))]
    fn check(&self) -> Result<()> {
        Err(unsupported())
    }

    #[cfg(not(feature = "google-sheets"))]
    fn write<'a>(&'a self, _: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        Box::pin(async { Err(unsupported()) })
    }

    #[cfg(feature = "google-sheets")]
    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        Box::pin(super::write::write(self, rows))
    }
}
