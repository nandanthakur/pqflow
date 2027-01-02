//! Writing rows to a tab, so that its readers see the old ones until all the new ones are there.
//!
//! The rows go to a hidden second tab, in as many requests as they need. One `batchUpdate`, of
//! which Google applies all or nothing, then copies that tab over the real one and deletes it.
//! The real tab is never deleted, so what points to it, such as a chart, keeps working.
//!
//! Developer metadata, which no reader sees, says that a tab is pqflow's and which model's. A
//! hidden tab has another mark, so that the next publish finds one that a killed publish left.

use super::client::{Access, Client};
use super::publish::SheetTab;
use crate::connectors::encoded_file::in_order;
use crate::project::connector::{Rows, Written};
use crate::util::column_types::as_text_advice;
use anyhow::{anyhow, bail, Context, Error, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::prelude::DataFrame;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::time::{SystemTime, UNIX_EPOCH};

/// The keys of the marks; the value is the model's name.
const MARK: &str = "pqflow_model";
const STAGING_MARK: &str = "pqflow_staging";
/// Google's limits.
const MOST_CELLS: u64 = 10_000_000;
const LONGEST_TEXT: usize = 50_000;
/// Google recommends at most 2 MB for one request.
const MOST_BYTES: usize = 2_000_000;
/// The whole numbers up to here, and the numbers of so many digits, are exact in the
/// floating-point number that a cell holds.
const LARGEST_EXACT: i128 = 1 << 53;
const EXACT_DIGITS: usize = 15;

#[derive(Deserialize)]
struct Spreadsheet {
    #[serde(default)]
    sheets: Vec<Tab>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Tab {
    properties: Properties,
    #[serde(default)]
    developer_metadata: Vec<Metadata>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Properties {
    #[serde(default)]
    sheet_id: u64,
    title: String,
    /// The API leaves out a zero, and all of it for a tab that is no grid.
    #[serde(default)]
    grid_properties: Grid,
}

#[derive(Deserialize, Default, Clone, Copy)]
#[serde(rename_all = "camelCase", default)]
struct Grid {
    row_count: u64,
    column_count: u64,
    frozen_row_count: u64,
    frozen_column_count: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    #[serde(default)]
    metadata_key: String,
    #[serde(default)]
    metadata_value: String,
}

impl Tab {
    fn mark(&self, key: &str) -> Option<&str> {
        let mut metadata = self.developer_metadata.iter();
        let mark = metadata.find(|m| m.metadata_key == key)?;
        Some(&mark.metadata_value)
    }

    fn cells(&self) -> u64 {
        let grid = &self.properties.grid_properties;
        grid.row_count * grid.column_count
    }
}

pub(super) async fn write(to: &SheetTab, rows: Rows<'_>) -> Result<Written> {
    let names: Vec<String> = rows
        .all
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    for field in rows.all.schema().fields() {
        if field.data_type().is_nested() {
            bail!(
                "column '{}' has the type {}, which a sheet can't hold; {}",
                field.name(),
                field.data_type(),
                as_text_advice(field.name(), field.data_type())
            );
        }
    }
    let (df, _) = in_order(rows.all)?;
    // The hidden tab needs its size before its rows.
    let count = df.clone().count().await? as u64;
    let size = Size {
        rows: count + 1,
        columns: names.len() as u64,
    };

    let api = Client::open(&to.id, Access::Write).await?;
    let fields = "sheets%28properties%28sheetId%2Ctitle%2CgridProperties%29%2C\
                  developerMetadata%28metadataKey%2CmetadataValue%29%29";
    let spreadsheet: Spreadsheet = api.get(&format!("?fields={fields}")).await?;
    let tabs = spreadsheet.sheets;
    let real = find(&tabs, &to.title);
    if let Some(tab) = real {
        check_mark(tab, rows.model)?;
    }
    let (left, others): (Vec<&Tab>, Vec<&Tab>) = tabs
        .iter()
        .partition(|tab| tab.mark(STAGING_MARK) == Some(rows.model));
    check_cells(&others, real, size)?;

    let staging = Staging {
        id: unused_id(&tabs, 0),
        size,
    };
    let mut requests: Vec<Value> = left.iter().map(|t| delete(t.properties.sheet_id)).collect();
    requests.extend(staging.create(rows.model));
    let written = async {
        batch_update(&api, requests).await?;
        fill(&api, &staging, &names, df).await?;
        let requests = match real {
            Some(tab) => staging.replace(tab),
            None => staging.publish_as(unused_id(&tabs, staging.id), &to.title, rows.model),
        };
        batch_update(&api, requests).await
    };
    match written.await {
        Ok(()) => Ok(Written {
            rows: count,
            replaced: true,
        }),
        Err(e) => Err(discard(&api, &staging, e).await),
    }
}

/// The error `e`, once the hidden tab is gone. When it can't be deleted, the error says so.
async fn discard(api: &Client, staging: &Staging, e: Error) -> Error {
    // After an answer that got lost, the tab may never have been there, or be gone already.
    let there = match api
        .get::<Spreadsheet>("?fields=sheets.properties.sheetId%2Csheets.properties.title")
        .await
    {
        Ok(now) => now
            .sheets
            .iter()
            .any(|t| t.properties.sheet_id == staging.id),
        Err(_) => true,
    };
    if !there {
        return e;
    }
    match batch_update(api, vec![delete(staging.id)]).await {
        Ok(()) => e,
        Err(_) => e.context(format!(
            "the hidden tab {} is left behind; the next publish deletes it",
            staging.title()
        )),
    }
}

/// The tab with this title, whose case doesn't matter to Google.
fn find<'a>(tabs: &'a [Tab], title: &str) -> Option<&'a Tab> {
    let folded = title.to_lowercase();
    let exact = tabs.iter().find(|t| t.properties.title == title);
    exact.or_else(|| {
        tabs.iter()
            .find(|t| t.properties.title.to_lowercase() == folded)
    })
}

fn check_mark(tab: &Tab, model: &str) -> Result<()> {
    match tab.mark(MARK) {
        Some(owner) if owner == model => Ok(()),
        Some(owner) => bail!(
            "the tab belongs to another model, '{owner}'; nothing was changed. Publish to another \
             tab, or delete this one yourself"
        ),
        None => bail!(
            "the tab exists but was not created by pqflow, which only writes to its own tabs; \
             nothing was changed. Publish to another tab, or delete this one yourself"
        ),
    }
}

/// For a moment the spreadsheet has the new rows twice, next to the tabs that stay.
fn check_cells(others: &[&Tab], real: Option<&Tab>, size: Size) -> Result<()> {
    let all: u64 = others.iter().map(|tab| tab.cells()).sum();
    let old = real.map_or(0, Tab::cells);
    let (new, stay) = (size.cells(), all.saturating_sub(old));
    let most = stay + old.max(new) + new;
    if most > MOST_CELLS {
        bail!(
            "the spreadsheet would need {most} cells while the rows are replaced, more than the \
             {MOST_CELLS} that Google allows: the model has {new}, which are there twice, and the \
             other tabs have {stay}; nothing was changed"
        );
    }
    Ok(())
}

/// An id that no tab has, nor the one given. A tab's id is a whole number of 31 bits.
fn unused_id(tabs: &[Tab], not: u64) -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok();
    (0..)
        .map(|attempt: u64| {
            let mut hasher = DefaultHasher::new();
            (now, std::process::id(), not, attempt).hash(&mut hasher);
            hasher.finish() & 0x7fff_ffff
        })
        .find(|id| *id != 0 && *id != not && tabs.iter().all(|t| t.properties.sheet_id != *id))
        .expect("a spreadsheet has fewer tabs than there are ids")
}

#[derive(Clone, Copy)]
struct Size {
    /// With the header.
    rows: u64,
    columns: u64,
}

impl Size {
    fn cells(self) -> u64 {
        self.rows * self.columns
    }

    fn range(self, id: u64) -> Value {
        json!({
            "sheetId": id,
            "startRowIndex": 0,
            "endRowIndex": self.rows,
            "startColumnIndex": 0,
            "endColumnIndex": self.columns,
        })
    }
}

fn delete(id: u64) -> Value {
    json!({ "deleteSheet": { "sheetId": id } })
}

fn add_mark(id: u64, key: &str, model: &str) -> Value {
    json!({ "createDeveloperMetadata": { "developerMetadata": {
        "metadataKey": key,
        "metadataValue": model,
        "location": { "sheetId": id },
        "visibility": "DOCUMENT",
    } } })
}

/// The hidden tab that gets the rows.
struct Staging {
    id: u64,
    size: Size,
}

impl Staging {
    /// Needs no quotes in a range.
    fn title(&self) -> String {
        format!("pqflow_staging_{}", self.id)
    }

    fn create(&self, model: &str) -> [Value; 2] {
        let add = json!({ "addSheet": { "properties": {
            "sheetId": self.id,
            "title": self.title(),
            "hidden": true,
            "gridProperties": { "rowCount": self.size.rows, "columnCount": self.size.columns },
        } } });
        [add, add_mark(self.id, STAGING_MARK, model)]
    }

    /// Copies the values over those of `tab`, whose formats stay.
    fn replace(&self, tab: &Tab) -> Vec<Value> {
        let id = tab.properties.sheet_id;
        // Google refuses a tab that has only frozen rows or columns.
        let grid = tab.properties.grid_properties;
        let rows = self.size.rows.max(grid.frozen_row_count + 1);
        let columns = self.size.columns.max(grid.frozen_column_count + 1);
        let resize = json!({ "updateSheetProperties": {
            "properties": {
                "sheetId": id,
                "gridProperties": { "rowCount": rows, "columnCount": columns },
            },
            "fields": "gridProperties.rowCount,gridProperties.columnCount",
        } });
        let clear = json!({ "updateCells": {
            "range": { "sheetId": id },
            "fields": "userEnteredValue",
        } });
        vec![resize, clear, self.copy_to(id), delete(self.id)]
    }

    /// Makes the real tab.
    fn publish_as(&self, id: u64, title: &str, model: &str) -> Vec<Value> {
        let add = json!({ "addSheet": { "properties": {
            "sheetId": id,
            "title": title,
            "gridProperties": { "rowCount": self.size.rows, "columnCount": self.size.columns },
        } } });
        vec![
            add,
            add_mark(id, MARK, model),
            self.copy_to(id),
            delete(self.id),
        ]
    }

    fn copy_to(&self, id: u64) -> Value {
        json!({ "copyPaste": {
            "source": self.size.range(self.id),
            "destination": self.size.range(id),
            "pasteType": "PASTE_VALUES",
            "pasteOrientation": "NORMAL",
        } })
    }
}

async fn batch_update(api: &Client, requests: Vec<Value>) -> Result<()> {
    let body = json!({ "requests": requests }).to_string();
    api.send(reqwest::Method::POST, ":batchUpdate", body).await
}

/// Writes the header and the rows to the hidden tab.
async fn fill(api: &Client, staging: &Staging, names: &[String], df: DataFrame) -> Result<()> {
    let mut chunk = Chunk::default();
    let header = names.iter().map(|name| text(name, name));
    chunk.push(&header.collect::<Result<Vec<_>>>()?)?;
    let changed = || anyhow!("the model gave other rows when it was read again; run it again");
    let mut stream = df.execute_stream().await?;
    while let Some(batch) = stream.try_next().await? {
        let columns = names.iter().zip(batch.columns());
        let columns: Vec<Vec<Value>> = columns
            .map(|(name, array)| cells(name, array))
            .collect::<Result<_>>()?;
        for row in 0..batch.num_rows() {
            let cells: Vec<&Value> = columns.iter().map(|column| &column[row]).collect();
            chunk.push(&cells)?;
            if chunk.next > staging.size.rows {
                return Err(changed());
            }
            if chunk.bytes.len() >= MOST_BYTES {
                chunk.send(api, staging).await?;
            }
        }
    }
    if chunk.next != staging.size.rows {
        return Err(changed());
    }
    chunk.send(api, staging).await
}

/// The rows of the next request.
#[derive(Default)]
struct Chunk {
    /// How many rows came before, in earlier requests.
    sent: u64,
    /// How many rows there are with those in `bytes`.
    next: u64,
    /// The rows as JSON arrays, with a comma between them.
    bytes: String,
}

impl Chunk {
    fn push(&mut self, row: &impl Serialize) -> Result<()> {
        if !self.bytes.is_empty() {
            self.bytes.push(',');
        }
        self.bytes.push_str(&serde_json::to_string(row)?);
        self.next += 1;
        Ok(())
    }

    async fn send(&mut self, api: &Client, staging: &Staging) -> Result<()> {
        if self.next == self.sent {
            return Ok(());
        }
        let last = column_letters(staging.size.columns);
        let range = format!("{}!A{}:{last}{}", staging.title(), self.sent + 1, self.next);
        let body = format!("{{\"values\":[{}]}}", self.bytes);
        // RAW: a text that starts with `=` stays a text.
        let path = format!("/values/{range}?valueInputOption=RAW");
        api.send(reqwest::Method::PUT, &path, body).await?;
        self.sent = self.next;
        self.bytes.clear();
        Ok(())
    }
}

/// `A` for 1, `Z` for 26, `AA` for 27.
fn column_letters(mut column: u64) -> String {
    let mut letters = Vec::new();
    while column > 0 {
        let letter = b'A' + u8::try_from((column - 1) % 26).unwrap_or_default();
        letters.push(char::from(letter));
        column = (column - 1) / 26;
    }
    letters.iter().rev().collect()
}

/// The values of a column as JSON, of which a sheet keeps every digit.
fn cells(column: &str, array: &ArrayRef) -> Result<Vec<Value>> {
    if let Some(bools) = array.as_boolean_opt() {
        return Ok(bools.iter().map(|b| json!(b)).collect());
    }
    let data_type = match array.data_type() {
        DataType::Dictionary(_, values) => values.as_ref(),
        other => other,
    };
    let (is_number, is_float) = (data_type.is_numeric(), data_type.is_floating());
    let options = FormatOptions::default();
    let format = ArrayFormatter::try_new(array, &options)?;
    let nulls = array.logical_nulls();
    (0..array.len())
        .map(|row| {
            if nulls.as_ref().is_some_and(|nulls| nulls.is_null(row)) {
                return Ok(Value::Null);
            }
            let value = format.value(row).try_to_string();
            let value = value.with_context(|| format!("column '{column}'"))?;
            match is_number.then(|| number(&value, is_float)).flatten() {
                Some(number) => Ok(number),
                None => text(column, &value),
            }
        })
        .collect()
}

/// `None` for a number that the cell would round, and for `NaN` and the infinities.
fn number(text: &str, is_float: bool) -> Option<Value> {
    if !is_float {
        let whole = text.parse::<i128>().ok();
        if let Some(whole) = whole.filter(|n| n.abs() <= LARGEST_EXACT) {
            return i64::try_from(whole).ok().map(Value::from);
        }
        let digits: String = text.chars().filter(char::is_ascii_digit).collect();
        let digits = digits.trim_start_matches('0').trim_end_matches('0');
        if whole.is_some() || digits.len() > EXACT_DIGITS {
            return None;
        }
    }
    let number = serde_json::Number::from_f64(text.parse().ok()?)?;
    Some(Value::Number(number))
}

fn text(column: &str, text: &str) -> Result<Value> {
    // More bytes than characters, so most texts need no count.
    if text.len() > LONGEST_TEXT && text.chars().count() > LONGEST_TEXT {
        bail!("column '{column}' has a text of more than {LONGEST_TEXT} characters, the most that a cell holds");
    }
    Ok(Value::from(text))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Decimal128Array, Float32Array, Float64Array, UInt64Array};
    use std::sync::Arc;

    #[test]
    fn columns_are_named_as_in_a_sheet() {
        for (column, letters) in [
            (1, "A"),
            (26, "Z"),
            (27, "AA"),
            (52, "AZ"),
            (702, "ZZ"),
            (703, "AAA"),
        ] {
            assert_eq!(column_letters(column), letters);
        }
    }

    #[test]
    fn a_number_that_a_cell_would_round_is_a_text() {
        let decimals = Decimal128Array::from(vec![
            Some(1_050),
            Some(-1),
            Some(123_456_789_012_345_678),
            None,
        ]);
        let decimals = decimals.with_precision_and_scale(20, 2).unwrap();
        let columns: Vec<(ArrayRef, Value)> = vec![
            (
                Arc::new(UInt64Array::from(vec![0, 1 << 53, (1 << 53) + 1, u64::MAX])),
                json!([
                    0,
                    9007199254740992u64,
                    "9007199254740993",
                    "18446744073709551615"
                ]),
            ),
            (
                Arc::new(decimals),
                json!([10.5, -0.01, "1234567890123456.78", null]),
            ),
            (
                Arc::new(Float64Array::from(vec![
                    0.1,
                    1e300,
                    f64::NAN,
                    f64::INFINITY,
                ])),
                json!([0.1, 1e300, "NaN", "inf"]),
            ),
            (Arc::new(Float32Array::from(vec![0.1])), json!([0.1])),
        ];
        for (array, wanted) in columns {
            assert_eq!(json!(cells("c", &array).unwrap()), wanted);
        }
    }

    #[test]
    fn a_text_that_no_cell_holds_names_its_column() {
        assert!(text("c", &"é".repeat(LONGEST_TEXT)).is_ok());
        let error = text("c", &"x".repeat(LONGEST_TEXT + 1)).unwrap_err();
        assert!(error.to_string().contains("column 'c'"), "{error}");
    }

    #[test]
    fn an_unused_id_is_no_tabs() {
        let (one, other) = (unused_id(&[], 0), unused_id(&[], 7));
        assert!(one > 0 && one <= 0x7fff_ffff && other != 7);
    }
}
