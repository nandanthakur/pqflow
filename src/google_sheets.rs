// Copyright (2021) QP Hou
//
// Adapted from ROAPI, `columnq/src/table/google_spreadsheets.rs` at commit
// 181e9a4f6b4c9932808318431b82a8ded0f47273:
// https://github.com/roapi/roapi/blob/181e9a4f6b4c9932808318431b82a8ded0f47273/columnq/src/table/google_spreadsheets.rs
//
// Licensed under the Apache License, Version 2.0. This file was modified: it
// reads typed JSON values instead of text, keeps header names as written, picks
// the tab by title, `gid` or position, retries, and fails with errors that
// never carry a token or key.

//! Reads one tab of a Google Sheet through the Sheets API, with a service account.
//!
//! The spreadsheet's `url` in `pqflow.toml` is only read for its id and `gid`;
//! the requests go to [`API_BASE`], and only there does the token go. Errors
//! from `yup-oauth2` and `reqwest` are never passed on: their text can carry
//! request details, so each becomes a fixed message.

use crate::config::SheetSource;
use anyhow::{anyhow, bail, Result};
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The Sheets API. Fixed: no config key, flag or variable changes it.
const API_BASE: &str = "https://sheets.googleapis.com";
const SCOPE: &str = "https://www.googleapis.com/auth/spreadsheets.readonly";
const KEY_VARIABLE: &str = "GOOGLE_APPLICATION_CREDENTIALS";
/// Tries after the first one when the API answers 429 or 5xx.
const RETRIES: u32 = 3;
const FIRST_RETRY_DELAY: Duration = Duration::from_millis(200);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Where the API is and how to log in, for tests only: see [`use_api`].
pub struct Api {
    pub base: String,
    pub token: String,
    pub retry_delay: Duration,
}

/// Spreadsheet id -> the test API standing in for Google's. Set only from code.
static TEST_APIS: Mutex<BTreeMap<String, Api>> = Mutex::new(BTreeMap::new());

/// A testing hook, not reachable from config or the CLI: reads of the
/// spreadsheet `spreadsheet_id` go to `api.base` with the static `api.token`
/// instead of Google, with no key file. Tests use a unique id each.
pub fn use_api(spreadsheet_id: &str, api: Api) {
    TEST_APIS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(spreadsheet_id.to_string(), api);
}

fn test_api(spreadsheet_id: &str) -> Option<Api> {
    TEST_APIS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(spreadsheet_id)
        .map(|api| Api {
            base: api.base.clone(),
            token: api.token.clone(),
            retry_delay: api.retry_delay,
        })
}

#[derive(Deserialize)]
struct Spreadsheet {
    #[serde(default)]
    sheets: Vec<Tab>,
}

#[derive(Deserialize)]
struct Tab {
    properties: TabProperties,
}

#[derive(Deserialize)]
struct TabProperties {
    #[serde(rename = "sheetId", default)]
    sheet_id: u64,
    title: String,
    #[serde(default)]
    index: u64,
}

#[derive(Deserialize)]
struct SpreadsheetValues {
    #[serde(default)]
    values: Vec<Vec<Value>>,
}

/// Fetch the tab `sheet` names (see [`pick_tab`]) as a table.
pub async fn fetch(name: &str, sheet: &SheetSource) -> Result<RecordBatch> {
    let (base, token, delay) = match test_api(&sheet.id) {
        Some(api) => (api.base, api.token, api.retry_delay),
        None => (
            API_BASE.to_string(),
            fetch_token(name).await?,
            FIRST_RETRY_DELAY,
        ),
    };
    // No redirects: the token must go to the API's address and nowhere else.
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(|_| anyhow!("source '{name}': could not set up an HTTPS client"))?;
    let api = Requests {
        client: &client,
        name,
        token: &token,
        delay,
    };
    let id = &sheet.id;
    let spreadsheet: Spreadsheet = api
        .get(&format!(
            "{base}/v4/spreadsheets/{id}?fields=sheets.properties%28sheetId%2Ctitle%2Cindex%29"
        ))
        .await?;
    let title = pick_tab(name, sheet, &spreadsheet.sheets)?;
    let range = encode_sheet_title_for_values_url(&title);
    let values: SpreadsheetValues = api
        .get(&format!(
            "{base}/v4/spreadsheets/{id}/values/{range}\
             ?valueRenderOption=UNFORMATTED_VALUE&dateTimeRenderOption=FORMATTED_STRING"
        ))
        .await?;
    rows_to_batch(name, &values.values)
}

/// A service account token for [`SCOPE`], from the key file `GOOGLE_APPLICATION_CREDENTIALS` names.
async fn fetch_token(name: &str) -> Result<String> {
    let path = match std::env::var(KEY_VARIABLE) {
        Ok(path) if !path.trim().is_empty() => path,
        _ => bail!(
            "source '{name}': {KEY_VARIABLE} is not set; set it to the path of a Google \
             service account key file (JSON)"
        ),
    };
    // The messages never show the path: a mistaken value could be the key itself.
    let key = yup_oauth2::read_service_account_key(&path)
        .await
        .map_err(|_| {
            anyhow!(
                "source '{name}': cannot read the service account key file that {KEY_VARIABLE} \
             names; check the path and that the file is a service account key (JSON)"
            )
        })?;
    let auth = yup_oauth2::ServiceAccountAuthenticator::builder(key)
        .build()
        .await
        .map_err(|_| {
            anyhow!(
                "source '{name}': cannot set up the login from the service account key file \
                 that {KEY_VARIABLE} names; check that it is a complete service account key"
            )
        })?;
    let token = auth.token(&[SCOPE]).await.map_err(|_| {
        anyhow!(
            "source '{name}': Google gave no access token for the service account; check \
             the key file that {KEY_VARIABLE} names and that the Google Sheets API is \
             enabled for its project"
        )
    })?;
    token
        .token()
        .map(str::to_string)
        .ok_or_else(|| anyhow!("source '{name}': Google gave an empty access token"))
}

/// GET requests to the API, with the token and the retries.
struct Requests<'a> {
    client: &'a reqwest::Client,
    name: &'a str,
    token: &'a str,
    delay: Duration,
}

impl Requests<'_> {
    /// 429 and 5xx are tried again after a growing delay, up to `RETRIES`
    /// times; any other failure status ends it at once.
    async fn get<T: DeserializeOwned>(&self, url: &str) -> Result<T> {
        let name = self.name;
        let mut delay = self.delay;
        for attempt in 0..=RETRIES {
            let response = self
                .client
                .get(url)
                .bearer_auth(self.token)
                .send()
                .await
                .map_err(|e| {
                    let why = if e.is_timeout() {
                        "timed out"
                    } else if e.is_connect() {
                        "could not connect"
                    } else {
                        "the request failed"
                    };
                    anyhow!("source '{name}': Google Sheets API: {why}")
                })?;
            let status = response.status();
            if status.is_success() {
                return response.json().await.map_err(|_| {
                    anyhow!(
                        "source '{name}': the Google Sheets API sent a reply pqflow cannot read"
                    )
                });
            }
            let retry = status.as_u16() == 429 || status.is_server_error();
            if !retry || attempt == RETRIES {
                return Err(status_error(name, status.as_u16(), attempt));
            }
            tokio::time::sleep(delay).await;
            delay *= 2;
        }
        unreachable!("the last attempt returns")
    }
}

fn status_error(name: &str, status: u16, retried: u32) -> anyhow::Error {
    match status {
        403 => anyhow!(
            "source '{name}': Google refused access (HTTP 403); share the sheet with the \
             service account's email address (view access is enough), and check that the \
             Google Sheets API is enabled for its project"
        ),
        429 | 500..=599 => anyhow!(
            "source '{name}': the Google Sheets API answered HTTP {status} after {retried} retries"
        ),
        _ => anyhow!("source '{name}': the Google Sheets API answered HTTP {status}"),
    }
}

/// The title of the tab to read: `sheet`, else the url's `gid`, else the first tab.
fn pick_tab(name: &str, sheet: &SheetSource, tabs: &[Tab]) -> Result<String> {
    let titles = || {
        tabs.iter()
            .map(|t| format!("\"{}\"", t.properties.title))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let tab = if let Some(title) = &sheet.sheet {
        tabs.iter()
            .find(|t| &t.properties.title == title)
            .ok_or_else(|| {
                anyhow!(
                    "source '{name}': the sheet has no tab titled \"{title}\"; its tabs are {}",
                    titles()
                )
            })?
    } else if let Some(gid) = sheet.gid {
        tabs.iter()
            .find(|t| t.properties.sheet_id == gid)
            .ok_or_else(|| {
                anyhow!(
                    "source '{name}': the sheet has no tab with gid {gid}; its tabs are {}",
                    titles()
                )
            })?
    } else {
        tabs.iter()
            .min_by_key(|t| t.properties.index)
            .ok_or_else(|| anyhow!("source '{name}': the spreadsheet has no tabs"))?
    };
    Ok(tab.properties.title.clone())
}

/// The values URL's path segment for a sheet title. A1 notation needs single
/// quotes around a title with anything but letters, digits and `_` in it, with
/// embedded quotes doubled; the range is then percent-encoded.
fn encode_sheet_title_for_values_url(sheet_title: &str) -> String {
    let needs_quotes = sheet_title
        .chars()
        .any(|c| !(c.is_ascii_alphanumeric() || c == '_'));
    if !needs_quotes {
        return sheet_title.to_string();
    }
    let range = format!("'{}'", sheet_title.replace('\'', "''"));
    let mut encoded = String::with_capacity(range.len());
    for byte in range.bytes() {
        if byte.is_ascii_alphanumeric() {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

/// One cell, typed by its JSON value.
#[derive(Debug, Clone, PartialEq)]
enum Cell {
    /// An empty cell, or an empty string.
    Null,
    Int(i64),
    Decimal(f64),
    Bool(bool),
    Text(String),
}

fn cell(value: &Value) -> Cell {
    match value {
        Value::Null => Cell::Null,
        Value::String(text) if text.is_empty() => Cell::Null,
        Value::String(text) => Cell::Text(text.clone()),
        Value::Bool(b) => Cell::Bool(*b),
        Value::Number(n) => match n.as_i64() {
            Some(i) => Cell::Int(i),
            None => {
                let f = n.as_f64().unwrap_or(f64::NAN);
                // -2^63 is `i64::MIN`; 2^63 is the first whole number i64 cannot hold.
                let low = i64::MIN as f64;
                if f.fract() == 0.0 && (low..-low).contains(&f) {
                    Cell::Int(f as i64)
                } else {
                    Cell::Decimal(f)
                }
            }
        },
        other => Cell::Text(other.to_string()),
    }
}

impl Cell {
    fn text(&self) -> Option<String> {
        match self {
            Cell::Null => None,
            Cell::Int(i) => Some(i.to_string()),
            Cell::Decimal(f) => Some(f.to_string()),
            Cell::Bool(b) => Some(b.to_string()),
            Cell::Text(text) => Some(text.clone()),
        }
    }
}

/// A header cell's name: strings as written, numbers and booleans as text.
fn header_name(name: &str, position: usize, value: &Value) -> Result<String> {
    match cell(value).text() {
        Some(text) => Ok(text),
        None => bail!("source '{name}': the header has an empty cell in column {position}"),
    }
}

fn column_type(cells: &[Cell]) -> DataType {
    let has = |f: fn(&Cell) -> bool| cells.iter().any(f);
    let (ints, decimals, bools, texts) = (
        has(|c| matches!(c, Cell::Int(_))),
        has(|c| matches!(c, Cell::Decimal(_))),
        has(|c| matches!(c, Cell::Bool(_))),
        has(|c| matches!(c, Cell::Text(_))),
    );
    if texts || (bools && (ints || decimals)) {
        DataType::Utf8
    } else if bools {
        DataType::Boolean
    } else if decimals {
        DataType::Float64
    } else if ints {
        DataType::Int64
    } else {
        DataType::Utf8
    }
}

fn column_array(data_type: &DataType, cells: &[Cell]) -> ArrayRef {
    match data_type {
        DataType::Int64 => Arc::new(Int64Array::from_iter(cells.iter().map(|c| match c {
            Cell::Int(i) => Some(*i),
            _ => None,
        }))),
        DataType::Float64 => Arc::new(Float64Array::from_iter(cells.iter().map(|c| match c {
            Cell::Int(i) => Some(*i as f64),
            Cell::Decimal(f) => Some(*f),
            _ => None,
        }))),
        DataType::Boolean => Arc::new(BooleanArray::from_iter(cells.iter().map(|c| match c {
            Cell::Bool(b) => Some(*b),
            _ => None,
        }))),
        _ => Arc::new(StringArray::from_iter(cells.iter().map(Cell::text))),
    }
}

/// The first row is the header; the others are rows, padded with NULL.
fn rows_to_batch(name: &str, rows: &[Vec<Value>]) -> Result<RecordBatch> {
    let Some(header) = rows.first() else {
        bail!("source '{name}': the sheet is empty");
    };
    if header.is_empty() {
        bail!("source '{name}': the first row of the sheet (the header) is empty");
    }
    let mut names: Vec<String> = Vec::with_capacity(header.len());
    for (i, value) in header.iter().enumerate() {
        let column = header_name(name, i + 1, value)?;
        if let Some(first) = names.iter().position(|n| *n == column) {
            bail!(
                "source '{name}': the header repeats \"{column}\" in column {} (first in column {})",
                i + 1,
                first + 1
            );
        }
        names.push(column);
    }
    let mut columns: Vec<Vec<Cell>> = vec![Vec::with_capacity(rows.len() - 1); names.len()];
    for (i, row) in rows[1..].iter().enumerate() {
        if row.len() > names.len() {
            bail!(
                "source '{name}': row {} has {} values but the header has {} columns",
                i + 2,
                row.len(),
                names.len()
            );
        }
        for (c, column) in columns.iter_mut().enumerate() {
            column.push(row.get(c).map_or(Cell::Null, cell));
        }
    }
    let types: Vec<DataType> = columns.iter().map(|cells| column_type(cells)).collect();
    let schema = Arc::new(Schema::new(
        names
            .iter()
            .zip(&types)
            .map(|(n, t)| Field::new(n, t.clone(), true))
            .collect::<Vec<_>>(),
    ));
    let arrays = types
        .iter()
        .zip(&columns)
        .map(|(t, cells)| column_array(t, cells))
        .collect();
    RecordBatch::try_new(schema, arrays)
        .map_err(|_| anyhow!("source '{name}': the sheet's rows could not be turned into a table"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, AsArray};
    use serde_json::json;

    fn rows(value: Value) -> Vec<Vec<Value>> {
        serde_json::from_value(value).unwrap()
    }

    fn property_sheet() -> Vec<Vec<Value>> {
        rows(json!([
            [
                "Address",
                "Image",
                "Landlord",
                "Bed",
                "Bath",
                "Occupied",
                "Monthly Rent",
                "Lease Expiration Date",
                "Days Until Expiration"
            ],
            [
                "Bothell, WA",
                "https://a.com/1.jpeg",
                "Roger",
                3,
                2,
                false,
                "$2,000",
                "10/23/2020",
                "Expired"
            ],
            [
                "Mill Creek, WA",
                "https://a.com/2.jpeg",
                "Sam",
                3,
                3,
                true,
                "$3,500",
                "8/4/2021",
                193
            ],
            [
                "Fremont, WA",
                "",
                "Daniel",
                5,
                3,
                false,
                "$4,500",
                "7/13/2019",
                "Expired"
            ],
            [
                "Shoreline, WA",
                "https://a.com/3.jpeg",
                "Roger",
                1,
                1,
                true,
                "$1,200",
                "12/9/2021",
                320
            ],
        ]))
    }

    #[test]
    fn schema_inference() {
        let batch = rows_to_batch("s", &property_sheet()).unwrap();
        assert_eq!(
            **batch.schema_ref(),
            Schema::new(vec![
                Field::new("Address", DataType::Utf8, true),
                Field::new("Image", DataType::Utf8, true),
                Field::new("Landlord", DataType::Utf8, true),
                Field::new("Bed", DataType::Int64, true),
                Field::new("Bath", DataType::Int64, true),
                Field::new("Occupied", DataType::Boolean, true),
                Field::new("Monthly Rent", DataType::Utf8, true),
                Field::new("Lease Expiration Date", DataType::Utf8, true),
                Field::new("Days Until Expiration", DataType::Utf8, true),
            ])
        );
    }

    #[test]
    fn values_become_columns() {
        let batch = rows_to_batch("s", &property_sheet()).unwrap();
        assert_eq!(batch.num_rows(), 4);
        assert_eq!(
            batch.column(3).as_ref(),
            &Int64Array::from(vec![3, 3, 5, 1]) as &dyn datafusion::arrow::array::Array
        );
        assert_eq!(
            batch.column(5).as_ref(),
            &BooleanArray::from(vec![false, true, false, true])
                as &dyn datafusion::arrow::array::Array
        );
        // A number in a text column becomes its text; an empty string is NULL.
        let days = batch.column(8).as_string::<i32>();
        assert_eq!(days.value(1), "193");
        let image = batch.column(1).as_string::<i32>();
        assert!(image.is_null(2));
    }

    #[test]
    fn short_rows_are_padded_with_null() {
        let batch =
            rows_to_batch("s", &rows(json!([["a", "b", "c"], [1, "x", true], [2]]))).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert!(batch.column(1).is_null(1));
        assert!(batch.column(2).is_null(1));
        assert_eq!(
            batch
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(1),
            2
        );
    }

    #[test]
    fn numbers_mix_into_bigint_double_or_text() {
        let batch = rows_to_batch(
            "s",
            &rows(json!([
                [
                    "whole",
                    "mixed",
                    "bools",
                    "text",
                    "boolnum",
                    "empty",
                    "huge",
                    "float_whole"
                ],
                [1, 1, true, "a", true, "", 9223372036854775808u64, 2.0],
                ["", 1.5, false, 2, 1, "", 1, 3],
                [3, "", "", true, 2, "", 2, 4],
            ])),
        )
        .unwrap();
        let types: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        assert_eq!(
            types,
            vec![
                DataType::Int64,
                DataType::Float64,
                DataType::Boolean,
                DataType::Utf8,
                DataType::Utf8,
                DataType::Utf8,
                DataType::Float64,
                DataType::Int64,
            ]
        );
        assert!(batch.column(0).is_null(1));
        assert!(batch.column(1).is_null(2));
        let text = batch.column(3).as_string::<i32>();
        assert_eq!(
            (text.value(0), text.value(1), text.value(2)),
            ("a", "2", "true")
        );
        let boolnum = batch.column(4).as_string::<i32>();
        assert_eq!((boolnum.value(0), boolnum.value(1)), ("true", "1"));
        assert_eq!(batch.column(5).null_count(), 3);
    }

    #[test]
    fn decimals_become_text_as_written() {
        let batch = rows_to_batch("s", &rows(json!([["a"], [1.5], ["x"]]))).unwrap();
        assert_eq!(batch.column(0).as_string::<i32>().value(0), "1.5");
    }

    #[test]
    fn header_only_gives_text_columns_without_rows() {
        let batch = rows_to_batch("s", &rows(json!([["a", "Unit Price"]]))).unwrap();
        assert_eq!(batch.num_rows(), 0);
        assert!(batch
            .schema()
            .fields()
            .iter()
            .all(|f| f.data_type() == &DataType::Utf8));
        assert_eq!(batch.schema().field(1).name(), "Unit Price");
    }

    #[test]
    fn an_empty_sheet_fails() {
        let err = rows_to_batch("pets", &[]).unwrap_err().to_string();
        assert!(
            err.contains("source 'pets'") && err.contains("empty"),
            "{err}"
        );
    }

    #[test]
    fn an_empty_header_cell_names_its_position() {
        let err = rows_to_batch("pets", &rows(json!([["a", "", "c"], [1, 2, 3]])))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("source 'pets'") && err.contains("column 2"),
            "{err}"
        );
    }

    #[test]
    fn a_repeated_header_names_its_position() {
        let err = rows_to_batch("pets", &rows(json!([["a", "b", "a"]])))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("source 'pets'") && err.contains("column 3"),
            "{err}"
        );
    }

    #[test]
    fn numeric_header_cells_become_text() {
        let batch = rows_to_batch("s", &rows(json!([[2026, true, 1.5], [1, 2, 3]]))).unwrap();
        let names: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["2026", "true", "1.5"]);
    }

    #[test]
    fn a_row_longer_than_the_header_names_its_row() {
        let err = rows_to_batch("pets", &rows(json!([["a"], [1], [2, 3]])))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("source 'pets'") && err.contains("row 3"),
            "{err}"
        );
    }

    #[test]
    fn encode_sheet_title_with_trailing_space() {
        let encoded = encode_sheet_title_for_values_url("Sheet1 ");
        assert_eq!(encoded, "%27Sheet1%20%27");
    }

    #[test]
    fn encode_sheet_title_with_leading_and_internal_spaces() {
        assert_eq!(
            encode_sheet_title_for_values_url(" My Custom Sheet "),
            "%27%20My%20Custom%20Sheet%20%27"
        );
    }

    #[test]
    fn encode_sheet_title_with_special_chars() {
        assert_eq!(
            encode_sheet_title_for_values_url("Jon's Data"),
            "%27Jon%27%27s%20Data%27"
        );
        assert_eq!(
            encode_sheet_title_for_values_url("Q1 'draft'"),
            "%27Q1%20%27%27draft%27%27%27"
        );
    }

    #[test]
    fn encode_simple_sheet_title_unchanged() {
        assert_eq!(encode_sheet_title_for_values_url("Sheet1"), "Sheet1");
        assert_eq!(encode_sheet_title_for_values_url("My_Sheet"), "My_Sheet");
    }

    fn tabs() -> Vec<Tab> {
        [("Second", 7, 1), ("First", 0, 0)]
            .into_iter()
            .map(|(title, sheet_id, index)| Tab {
                properties: TabProperties {
                    sheet_id,
                    title: title.into(),
                    index,
                },
            })
            .collect()
    }

    fn sheet(title: Option<&str>, gid: Option<u64>) -> SheetSource {
        SheetSource {
            url: String::new(),
            id: "id".into(),
            gid,
            sheet: title.map(String::from),
        }
    }

    #[test]
    fn the_tab_is_the_title_then_the_gid_then_the_first() {
        let pick = |s: SheetSource| pick_tab("s", &s, &tabs());
        assert_eq!(pick(sheet(Some("Second"), Some(0))).unwrap(), "Second");
        assert_eq!(pick(sheet(None, Some(7))).unwrap(), "Second");
        assert_eq!(pick(sheet(None, None)).unwrap(), "First");
    }

    #[test]
    fn an_unknown_tab_lists_the_tabs() {
        let err = pick_tab("s", &sheet(Some("Nope"), None), &tabs())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Nope") && err.contains("\"Second\"") && err.contains("\"First\""),
            "{err}"
        );
        let err = pick_tab("s", &sheet(None, Some(99)), &tabs())
            .unwrap_err()
            .to_string();
        assert!(err.contains("gid 99") && err.contains("\"First\""), "{err}");
    }
}
