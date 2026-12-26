// Copyright (2021) QP Hou
//
// Adapted from ROAPI, `columnq/src/table/excel.rs` at commit
// 181e9a4f6b4c9932808318431b82a8ded0f47273:
// https://github.com/roapi/roapi/blob/181e9a4f6b4c9932808318431b82a8ded0f47273/columnq/src/table/excel.rs
//
// Licensed under the Apache License, Version 2.0. This file was modified: it
// reads bytes instead of a path, fails naming the sheet and cell instead of
// panicking, reads whole numbers as integers and whole days as dates, keeps
// milliseconds and column names, and combines a folder of workbooks.

//! Reads one sheet of an Excel or OpenDocument workbook. A workbook can't be
//! read in part, so it is loaded whole when its source is registered.
//!
//! The files are read through the object store, so a workbook may be remote, and
//! parsed on a blocking thread. `source_columns::combine` gives the workbooks of a
//! folder one schema for the in-memory table. Errors name the sheet and cell. The
//! tests make their workbooks with `tests/common/workbook.rs`.

use crate::connectors::source_columns::combine;
use crate::project::config::FileSource;
use crate::storage::location::list_meta;
use calamine::{
    open_workbook_auto_from_rs, Data as ExcelData, DataType as CalamineDataType, Range, Reader,
    SheetType,
};
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, NullArray, RecordBatch,
    StringArray, TimestampMillisecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::common::plan_err;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::datasource::MemTable;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use object_store::ObjectStoreExt;
use std::io::Cursor;
use std::sync::Arc;

/// What a folder source reads, and what names the format of a single file.
pub(crate) const EXTENSIONS: [&str; 4] = [".xlsx", ".xls", ".xlsb", ".ods"];

/// Larger workbooks are refused: in memory they take many times their size.
const MAX_BYTES: u64 = 500 * 1024 * 1024;

const MILLIS_PER_DAY: i64 = 24 * 60 * 60 * 1000;

pub(crate) async fn register(
    ctx: &SessionContext,
    name: &str,
    source: &FileSource,
    url: &str,
    single_file: bool,
) -> Result<()> {
    let external = |e: anyhow::Error| DataFusionError::External(e.into());
    let table_url = ListingTableUrl::parse(url)?;
    let store = ctx.runtime_env().object_store(&table_url)?;
    let mut metas = if single_file {
        vec![store.head(table_url.prefix()).await?]
    } else {
        list_meta(&store, table_url.prefix())
            .await
            .map_err(external)?
    };
    if !single_file {
        metas.retain(|meta| {
            let file = meta.location.filename().unwrap_or_default();
            // `~$budget.xlsx` is the lock Excel keeps next to an open workbook.
            !file.starts_with("~$") && EXTENSIONS.iter().any(|e| file.ends_with(e))
        });
        metas.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
    }
    if metas.is_empty() {
        return plan_err!("{url} holds no workbook ({})", EXTENSIONS.join(", "));
    }
    let store_url = table_url.object_store();
    let root = store_url.as_str().trim_end_matches('/');
    let mut files = Vec::with_capacity(metas.len());
    for meta in metas {
        let path = format!("{root}/{}", meta.location);
        check_size(meta.size).or_else(|e| plan_err!("{path} {e}"))?;
        let bytes = store.get(&meta.location).await?.bytes().await?;
        let (sheet, has_header) = (source.sheet.clone(), source.has_header);
        let read = move || read_workbook(bytes, sheet.as_deref(), has_header);
        // A panic in the reader over a damaged file ends up here too.
        let batch = tokio::task::spawn_blocking(read)
            .await
            .unwrap_or_else(|_| Err("can't be read: the file is damaged".into()))
            .or_else(|e| plan_err!("{path} {e}"))?;
        files.push((path, batch));
    }
    let (schema, batches) = combine(name, files, source.has_header)?;
    ctx.register_table(name, Arc::new(MemTable::try_new(schema, vec![batches])?))?;
    Ok(())
}

/// Errors here and below continue a sentence that starts with the file.
fn check_size(bytes: u64) -> Result<(), String> {
    if bytes > MAX_BYTES {
        return Err(format!(
            "is {} MB; a workbook is read into memory, so {} MB is the most pqflow opens. Export \
             the sheet as CSV instead",
            bytes / (1024 * 1024),
            MAX_BYTES / (1024 * 1024)
        ));
    }
    Ok(())
}

fn read_workbook(
    bytes: impl AsRef<[u8]> + Clone,
    sheet: Option<&str>,
    has_header: bool,
) -> Result<RecordBatch, String> {
    let mut workbook = open_workbook_auto_from_rs(Cursor::new(bytes))
        .map_err(|e| format!("can't be opened as a workbook: {e}"))?;
    let sheets: Vec<String> = workbook
        .sheets_metadata()
        .iter()
        .filter(|s| s.typ == SheetType::WorkSheet)
        .map(|s| s.name.clone())
        .collect();
    let sheet = match sheet {
        None => sheets.first().ok_or("has no sheets")?,
        Some(sheet) => sheets.iter().find(|s| *s == sheet).ok_or_else(|| {
            let known: Vec<String> = sheets.iter().map(|s| format!("'{s}'")).collect();
            format!("has no sheet '{sheet}'; it has {}", known.join(", "))
        })?,
    };
    let range = workbook
        .worksheet_range(sheet)
        .map_err(|e| format!("sheet '{sheet}' can't be read: {e}"))?;
    Sheet {
        name: sheet,
        range: &range,
    }
    .batch(has_header)
}

struct Sheet<'a> {
    name: &'a str,
    /// Starts at the first used cell, not at A1.
    range: &'a Range<ExcelData>,
}

impl Sheet<'_> {
    fn batch(&self, has_header: bool) -> Result<RecordBatch, String> {
        // Spacer rows hold nothing.
        let mut rows: Vec<(usize, &[ExcelData])> = self
            .range
            .rows()
            .enumerate()
            .filter(|(_, row)| row.iter().any(|v| !is_null(v)))
            .collect();
        if rows.is_empty() {
            return Err(format!("sheet '{}' is empty", self.name));
        }
        let header = has_header.then(|| rows.remove(0));
        let types = self.infer_types(&rows)?;
        let columns = match header {
            Some((row, header)) => self.header_names(row, header, &types)?,
            // As DataFusion names them in a CSV without a header.
            None => (0..types.len())
                .map(|i| (i, format!("column_{}", i + 1)))
                .collect(),
        };
        let (mut fields, mut arrays) = (Vec::new(), Vec::new());
        for (i, name) in columns {
            fields.push(Field::new(name, types[i].clone(), true));
            arrays.push(column_array(&types[i], rows.iter().map(|(_, row)| &row[i])));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|e| format!("sheet '{}' can't be read: {e}", self.name))
    }

    /// The narrowest type for each column's values, `Null` for a column without any.
    fn infer_types(&self, rows: &[(usize, &[ExcelData])]) -> Result<Vec<DataType>, String> {
        let mut types = vec![DataType::Null; self.range.width()];
        for (row, values) in rows {
            for (column, value) in values.iter().enumerate() {
                let own = self.infer_value_type(*row, column, value)?;
                types[column] = common_type(&types[column], own);
            }
        }
        Ok(types)
    }

    fn infer_value_type(
        &self,
        row: usize,
        column: usize,
        value: &ExcelData,
    ) -> Result<DataType, String> {
        Ok(match value {
            ExcelData::Error(e) => {
                return Err(format!(
                    "sheet '{}' has the error {e} in cell {}",
                    self.name,
                    self.cell(row, column)
                ))
            }
            _ if is_null(value) => DataType::Null,
            ExcelData::Bool(_) => DataType::Boolean,
            _ if whole(value).is_some() => DataType::Int64,
            ExcelData::Int(_) | ExcelData::Float(_) => DataType::Float64,
            _ => match millis(value) {
                Some(ms) if ms % MILLIS_PER_DAY == 0 => DataType::Date32,
                Some(_) => DataType::Timestamp(TimeUnit::Millisecond, None),
                None => DataType::Utf8,
            },
        })
    }

    /// The position and name of every column. One with neither a name nor
    /// values is only formatting and is left out.
    fn header_names(
        &self,
        row: usize,
        header: &[ExcelData],
        types: &[DataType],
    ) -> Result<Vec<(usize, String)>, String> {
        let mut names: Vec<(usize, String)> = Vec::with_capacity(header.len());
        for (i, value) in header.iter().enumerate() {
            // For its check for an error cell.
            self.infer_value_type(row, i, value)?;
            let Some(name) = text(value) else {
                if types[i] == DataType::Null {
                    continue;
                }
                return Err(format!(
                    "sheet '{}' has values under the empty header cell {}",
                    self.name,
                    self.cell(row, i)
                ));
            };
            if let Some((first, _)) = names.iter().find(|(_, n)| *n == name) {
                return Err(format!(
                    "sheet '{}' repeats the column name \"{name}\" in cell {} (first in {})",
                    self.name,
                    self.cell(row, i),
                    self.cell(row, *first)
                ));
            }
            names.push((i, name));
        }
        Ok(names)
    }

    /// `B7`, as the spreadsheet shows it.
    fn cell(&self, row: usize, column: usize) -> String {
        let (first_row, first_column) = self.range.start().unwrap_or_default();
        let mut letters = String::new();
        let mut rest = first_column as usize + column + 1;
        while rest > 0 {
            rest -= 1;
            letters.insert(0, char::from(b'A' + (rest % 26) as u8));
            rest /= 26;
        }
        format!("{letters}{}", first_row as usize + row + 1)
    }
}

/// Empty text, such as the result of `=IF(A1="", "", A1)`, looks like an empty cell.
fn is_null(value: &ExcelData) -> bool {
    match value {
        ExcelData::Empty => true,
        ExcelData::String(text) => text.is_empty(),
        _ => false,
    }
}

fn common_type(a: &DataType, b: DataType) -> DataType {
    use DataType::*;
    match (a, b) {
        (a, b) if *a == b => b,
        (Null, other) => other,
        (other, Null) => other.clone(),
        (Int64, Float64) | (Float64, Int64) => Float64,
        (Date32, Timestamp(unit, zone)) => Timestamp(unit, zone),
        (Timestamp(..), Date32) => a.clone(),
        _ => Utf8,
    }
}

/// Excel stores every number as a float, so a whole one is an integer.
fn whole(value: &ExcelData) -> Option<i64> {
    match value {
        ExcelData::Int(i) => Some(*i),
        ExcelData::Float(f) => {
            // -2^63 is `i64::MIN`; 2^63 is the first whole number i64 cannot hold.
            let low = i64::MIN as f64;
            (f.fract() == 0.0 && (low..-low).contains(f)).then_some(*f as i64)
        }
        _ => None,
    }
}

fn number(value: &ExcelData) -> Option<f64> {
    match value {
        ExcelData::Int(i) => Some(*i as f64),
        ExcelData::Float(f) => Some(*f),
        _ => None,
    }
}

/// A date or timestamp in milliseconds since 1970; `None` for anything else,
/// times and durations included.
fn millis(value: &ExcelData) -> Option<i64> {
    let moment = match value {
        // Below 1 there is only a time, which would become a day in 1899.
        ExcelData::DateTime(d) if d.is_duration() || d.as_f64() < 1.0 => return None,
        ExcelData::DateTime(d) => d.as_datetime(),
        // OpenDocument writes a day without a time.
        ExcelData::DateTimeIso(_) => value
            .as_datetime()
            .or_else(|| value.as_date()?.and_hms_opt(0, 0, 0)),
        _ => None,
    };
    moment.map(|m| m.and_utc().timestamp_millis())
}

/// The value in a column of text; `None` for an empty cell.
fn text(value: &ExcelData) -> Option<String> {
    if is_null(value) {
        return None;
    }
    if let Some(i) = whole(value) {
        return Some(i.to_string());
    }
    if let Some(ms) = millis(value) {
        let moment = value.as_datetime().map(|m| m.to_string());
        let day = value.as_date().map(|d| d.to_string());
        return if ms % MILLIS_PER_DAY == 0 {
            day
        } else {
            moment
        };
    }
    Some(match value {
        ExcelData::Float(f) => f.to_string(),
        ExcelData::Bool(b) => b.to_string(),
        ExcelData::DateTimeIso(text) => text.clone(),
        ExcelData::DurationIso(raw) => match value.as_duration() {
            Some(d) => clock(d.num_milliseconds()),
            None => raw.clone(),
        },
        ExcelData::DateTime(d) => clock(d.as_duration()?.num_milliseconds()),
        other => other.to_string(),
    })
}

/// `08:30:00`, with milliseconds only when there are some; hours may pass 24.
fn clock(ms: i64) -> String {
    let sign = if ms < 0 { "-" } else { "" };
    let ms = ms.abs();
    let (seconds, fraction) = (ms / 1000, ms % 1000);
    let mut text = format!(
        "{sign}{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if fraction > 0 {
        text.push_str(&format!(".{fraction:03}"));
    }
    text
}

fn column_array<'a>(
    data_type: &DataType,
    values: impl ExactSizeIterator<Item = &'a ExcelData>,
) -> ArrayRef {
    match data_type {
        DataType::Null => Arc::new(NullArray::new(values.len())),
        DataType::Boolean => Arc::new(values.map(|v| v.get_bool()).collect::<BooleanArray>()),
        DataType::Int64 => Arc::new(values.map(whole).collect::<Int64Array>()),
        DataType::Float64 => Arc::new(values.map(number).collect::<Float64Array>()),
        DataType::Date32 => Arc::new(
            values
                .map(|v| i32::try_from(millis(v)?.div_euclid(MILLIS_PER_DAY)).ok())
                .collect::<Date32Array>(),
        ),
        DataType::Timestamp(..) => {
            Arc::new(values.map(millis).collect::<TimestampMillisecondArray>())
        }
        _ => Arc::new(values.map(text).collect::<StringArray>()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use calamine::{CellErrorType, ExcelDateTime, ExcelDateTimeType};
    use datafusion::arrow::util::display::array_value_to_string;

    fn s(text: &str) -> ExcelData {
        ExcelData::String(text.into())
    }

    fn at(serial: f64) -> ExcelData {
        ExcelData::DateTime(ExcelDateTime::new(
            serial,
            ExcelDateTimeType::DateTime,
            false,
        ))
    }

    fn lasting(days: f64) -> ExcelData {
        ExcelData::DateTime(ExcelDateTime::new(
            days,
            ExcelDateTimeType::TimeDelta,
            false,
        ))
    }

    /// Rows of cells whose first one is C5.
    fn read(rows: &[&[ExcelData]], has_header: bool) -> Result<RecordBatch, String> {
        let width = rows[0].len() as u32;
        let mut range = Range::new((4, 2), (4 + rows.len() as u32 - 1, 2 + width - 1));
        for (r, row) in rows.iter().enumerate() {
            for (c, value) in row.iter().enumerate() {
                range.set_value((4 + r as u32, 2 + c as u32), value.clone());
            }
        }
        Sheet {
            name: "S",
            range: &range,
        }
        .batch(has_header)
    }

    /// One column's type and its values as text.
    fn column(values: &[ExcelData]) -> (DataType, Vec<String>) {
        // A second column keeps a row whose tested cell is empty.
        let rows: Vec<Vec<ExcelData>> = std::iter::once(vec![s("c"), s("k")])
            .chain(values.iter().map(|v| vec![v.clone(), s("k")]))
            .collect();
        let rows: Vec<&[ExcelData]> = rows.iter().map(Vec::as_slice).collect();
        let batch = read(&rows, true).unwrap();
        let array = batch.column(0);
        let texts = (0..array.len()).map(|r| array_value_to_string(array, r).unwrap());
        (array.data_type().clone(), texts.collect())
    }

    #[test]
    fn types_come_from_the_cells() {
        use ExcelData::{Bool, Empty, Float, Int};
        let ms = DataType::Timestamp(TimeUnit::Millisecond, None);
        for (cells, data_type, texts) in [
            (
                vec![Float(1.0), Empty, Int(2)],
                DataType::Int64,
                vec!["1", "", "2"],
            ),
            (
                vec![Float(1.0), Float(2.5)],
                DataType::Float64,
                vec!["1.0", "2.5"],
            ),
            (
                vec![Bool(true), Bool(false)],
                DataType::Boolean,
                vec!["true", "false"],
            ),
            (
                vec![at(46027.0), at(1.0)],
                DataType::Date32,
                vec!["2026-01-05", "1900-01-01"],
            ),
            (
                vec![at(46027.0), at(46027.5)],
                ms.clone(),
                vec!["2026-01-05T00:00:00", "2026-01-05T12:00:00"],
            ),
            // One millisecond is not lost.
            (
                vec![at(46027.0 + 1.0 / 86_400_000.0)],
                ms,
                vec!["2026-01-05T00:00:00.001"],
            ),
            (vec![s("a"), s("")], DataType::Utf8, vec!["a", ""]),
            (vec![Empty], DataType::Null, vec![""]),
        ] {
            assert_eq!(
                column(&cells),
                (data_type, texts.iter().map(|t| t.to_string()).collect())
            );
        }
    }

    #[test]
    fn a_mixed_column_is_text_as_written() {
        use ExcelData::{Bool, DateTimeIso, Empty, Float};
        let cells = [
            s("x"),
            Float(3.0),
            Float(0.1),
            Bool(true),
            at(46027.0),
            at(46027.5),
            DateTimeIso("2026-01-05".into()),
            Empty,
        ];
        let expected = [
            "x",
            "3",
            "0.1",
            "true",
            "2026-01-05",
            "2026-01-05 12:00:00",
            "2026-01-05",
            "",
        ];
        assert_eq!(
            column(&cells),
            (DataType::Utf8, expected.map(String::from).to_vec())
        );
    }

    /// Without a day they would read as dates in 1899.
    #[test]
    fn times_and_durations_are_text() {
        let cells = [
            at(8.5 / 24.0),
            lasting(1.5),
            lasting(-0.5),
            ExcelData::DurationIso("PT08H30M00S".into()),
            ExcelData::DurationIso("PT30H00M00S".into()),
        ];
        let expected = [
            "08:30:00",
            "36:00:00",
            "-12:00:00",
            "08:30:00",
            "PT30H00M00S",
        ];
        assert_eq!(
            column(&cells),
            (DataType::Utf8, expected.map(String::from).to_vec())
        );
    }

    #[test]
    fn errors_name_the_sheet_and_cell() {
        use ExcelData::{Empty, Error, Int};
        for (rows, wants) in [
            (
                [
                    vec![s("a"), s("b")],
                    vec![Int(1), Error(CellErrorType::Ref)],
                ],
                "sheet 'S' has the error #REF! in cell D6",
            ),
            (
                [vec![s("a"), Error(CellErrorType::NA)], vec![Int(1), Int(1)]],
                "#N/A in cell D5",
            ),
            (
                [vec![s("a"), s("a")], vec![Int(1), Int(1)]],
                "\"a\" in cell D5 (first in C5)",
            ),
            (
                [vec![s("a"), Empty], vec![Int(1), Int(1)]],
                "empty header cell D5",
            ),
            ([vec![Empty, Empty], vec![Empty, s("")]], "is empty"),
        ] {
            let rows: Vec<&[ExcelData]> = rows.iter().map(Vec::as_slice).collect();
            let e = read(&rows, true).unwrap_err();
            assert!(e.contains(wants), "{e}");
        }
    }

    #[test]
    fn blank_rows_and_unnamed_empty_columns_are_left_out() {
        use ExcelData::{Empty, Float, Int};
        let rows: [&[ExcelData]; 4] = [
            &[Empty, Empty, Empty],
            &[s("Unit Price"), Empty, Float(2026.0)],
            &[Empty, Empty, Empty],
            &[Float(1.5), Empty, Int(7)],
        ];
        let batch = read(&rows, true).unwrap();
        let schema = batch.schema();
        let names: Vec<&String> = schema.fields().iter().map(|f| f.name()).collect();
        assert_eq!(names, ["Unit Price", "2026"]);
        assert_eq!(batch.num_rows(), 1);
    }

    #[test]
    fn columns_without_a_header_are_numbered() {
        use ExcelData::{Empty, Int};
        let batch = read(&[&[Int(1), Empty, s("x")]], false).unwrap();
        let schema = batch.schema();
        let names: Vec<&String> = schema.fields().iter().map(|f| f.name()).collect();
        assert_eq!(names, ["column_1", "column_2", "column_3"]);
    }

    #[test]
    fn cells_past_z_have_two_letters() {
        let range = Range::new((0, 0), (0, 0));
        let sheet = Sheet {
            name: "S",
            range: &range,
        };
        for (column, wants) in [(25, "Z1"), (26, "AA1"), (701, "ZZ1"), (702, "AAA1")] {
            assert_eq!(sheet.cell(0, column), wants);
        }
    }

    #[test]
    fn a_workbook_over_the_limit_is_refused() {
        assert!(check_size(MAX_BYTES).is_ok());
        let e = check_size(MAX_BYTES + 1).unwrap_err();
        assert!(e.contains("500 MB is the most"), "{e}");
    }
}
