//! Google Sheets: one tab of a spreadsheet, as a source, read by `api`, and as a destination,
//! `publish`, written by `write`. Both use the Sheets API through `client`, and those three are
//! compiled only with the `google-sheets` feature.
//!
//! The API has no queries, so a sheet is read whole when it is opened, once in a command.

#[cfg(feature = "google-sheets")]
mod api;
#[cfg(feature = "google-sheets")]
pub mod client;
mod publish;
#[cfg(feature = "google-sheets")]
mod write;

use crate::project::connector::{BoxFuture, Opening, Place, Settings, Source, SourceType};
#[cfg(not(feature = "google-sheets"))]
use crate::util::errors::ErrorKind;
use anyhow::{bail, Error, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use std::sync::Arc;

pub(crate) struct GoogleSheet;

impl SourceType for GoogleSheet {
    fn name(&self) -> &str {
        "google_sheet"
    }

    fn variables(&self) -> &[&str] {
        &["url"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        if settings.value("freshness").is_some() {
            bail!(
                "freshness does not apply to a google_sheet source: a sheet has no file age to check"
            );
        }
        settings.only(&["url", "sheet"])?;
        let url = settings.text("url")?;
        let sheet = tab_title(settings)?;
        Ok(Arc::new(
            SheetSource::parse(url, sheet).map_err(Error::msg)?,
        ))
    }
}

/// The title in `sheet`.
fn tab_title(settings: &Settings) -> Result<Option<String>> {
    match settings.value("sheet") {
        None => Ok(None),
        Some(toml::Value::String(title)) if !title.is_empty() => Ok(Some(title.clone())),
        Some(toml::Value::String(_)) => bail!("sheet is empty"),
        Some(other) => bail!("sheet must be a tab title string, got {}", other.type_str()),
    }
}

impl Source for SheetSource {
    fn open<'a>(&'a self, opening: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        Box::pin(async move {
            let rows = read(opening.name, self).await?;
            let table = MemTable::try_new(rows.schema(), vec![vec![rows]])?;
            Ok(Arc::new(table) as Arc<dyn TableProvider>)
        })
    }

    fn place(&self) -> Place {
        Place::Url(self.url.clone())
    }

    fn reads_on_open(&self) -> bool {
        true
    }

    /// Only a title says which tab it is without asking Google.
    fn target(&self) -> Option<String> {
        let title = self.sheet.as_ref()?;
        Some(publish::target(&self.id, title))
    }
}

#[cfg(feature = "google-sheets")]
async fn read(name: &str, sheet: &SheetSource) -> Result<RecordBatch> {
    api::fetch(name, sheet).await
}

#[cfg(not(feature = "google-sheets"))]
async fn read(name: &str, _sheet: &SheetSource) -> Result<RecordBatch> {
    Err(ErrorKind::MissingFeature.error(anyhow::anyhow!(
        "source '{name}' is a Google Sheet, but this pqflow was built without Google Sheets \
         support; build it with `--features google-sheets`"
    )))
}

/// A Google Sheet source: one tab of a spreadsheet. `url` is only read for its
/// spreadsheet id and `gid`; it is never requested.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SheetSource {
    /// As written, after `${NAME}` expansion.
    pub url: String,
    pub id: String,
    /// The tab's `#gid=N` in the url.
    pub gid: Option<u64>,
    /// A tab title; wins over the `gid`.
    pub sheet: Option<String>,
}

const SHEET_URL_PREFIX: &str = "https://docs.google.com/spreadsheets/d/";

impl SheetSource {
    /// `url` must be `https://docs.google.com/spreadsheets/d/<id>/...`, with an
    /// optional `gid=N` in the fragment or the query.
    pub fn parse(url: &str, sheet: Option<String>) -> Result<Self, String> {
        let rest = url.strip_prefix(SHEET_URL_PREFIX).ok_or_else(|| {
            format!("url must start with {SHEET_URL_PREFIX} followed by the spreadsheet id")
        })?;
        let (before_fragment, fragment) = match rest.split_once('#') {
            Some((before, fragment)) => (before, Some(fragment)),
            None => (rest, None),
        };
        let (path, query) = match before_fragment.split_once('?') {
            Some((path, query)) => (path, Some(query)),
            None => (before_fragment, None),
        };
        let id = path.split('/').next().unwrap_or("");
        if id.is_empty() {
            return Err(format!(
                "url has no spreadsheet id after {SHEET_URL_PREFIX}"
            ));
        }
        // The id goes into a request path, so it may hold only what Google ids hold.
        if !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err("url has a spreadsheet id with characters Google ids never have".into());
        }
        let gid_in = |part: Option<&str>| {
            part?
                .split('&')
                .find_map(|pair| pair.strip_prefix("gid="))
                .map(str::to_string)
        };
        let gid = match gid_in(fragment).or_else(|| gid_in(query)) {
            None => None,
            Some(text) => Some(
                text.parse::<u64>()
                    .map_err(|_| format!("url has gid=\"{text}\", which is not a whole number"))?,
            ),
        };
        Ok(Self {
            url: url.to_string(),
            id: id.to_string(),
            gid,
            sheet,
        })
    }
}
