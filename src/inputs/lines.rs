//! The lines of a CSV or `fixed` file as a clean CSV file: without those that are no rows, with as
//! many values in each, and with the columns of a `fixed` file taken apart.
//!
//! DataFusion's CSV reader can do none of this. It happens where files are decoded (`decoded`),
//! so what reads the result knows nothing of it.
//!
//! Tests: `tests/it/file_lines.rs`.

use crate::project::config::{found, FileSource, Layout, Place, SourceFormat};
use std::fmt::Write;

/// The byte order mark, which would be part of the first line.
const MARK: char = '\u{feff}';

/// A line, or several where a value in quotes has more than one.
struct Line<'a> {
    /// That of its start in the file. The first is 1.
    number: usize,
    text: &'a str,
}

/// `text` as `source` says to read it, or what is wrong with it, to follow the name of the file.
pub(super) fn clean(text: &str, source: &FileSource) -> Result<String, String> {
    let layout = &source.layout;
    let text = text.strip_prefix(MARK).unwrap_or(text);
    let delimiter = match source.format {
        SourceFormat::Csv => Some(source.delimiter),
        _ => None,
    };
    let lines = kept(lines(text, layout.skip_lines, delimiter), layout)?;
    match delimiter {
        Some(delimiter) if layout.uneven_lines => even(&lines, delimiter, source.has_header),
        Some(_) => Ok(joined(lines.iter().map(|line| line.text))),
        None => Ok(apart(&lines, &layout.places)),
    }
}

/// The lines after the first `skipped`, without empty ones. With a `delimiter`, a line goes on
/// after a line break in quotes.
fn lines(text: &str, skipped: usize, delimiter: Option<u8>) -> Vec<Line<'_>> {
    let mut rest = text;
    for _ in 0..skipped {
        rest = rest.split_once('\n').map_or("", |(_, rest)| rest);
    }
    let mut number = skipped + 1;
    let mut lines = Vec::new();
    while !rest.is_empty() {
        let end = match delimiter {
            Some(delimiter) => Values::of(rest, delimiter).last().map_or(0, |v| v.end),
            None => rest.find('\n').unwrap_or(rest.len()),
        };
        let (line, after) = rest.split_at(end);
        let text = line.strip_suffix('\r').unwrap_or(line);
        if !text.trim().is_empty() {
            lines.push(Line { number, text });
        }
        number += line.matches('\n').count() + 1;
        rest = after.strip_prefix('\n').unwrap_or(after);
    }
    lines
}

fn kept<'a>(mut lines: Vec<Line<'a>>, layout: &Layout) -> Result<Vec<Line<'a>>, String> {
    if let Some(pattern) = &layout.leave_out_lines {
        let found = found(pattern, lines.iter().map(|line| line.text))?;
        let mut is_out = found.values().iter();
        lines.retain(|_| !is_out.next().unwrap_or(false));
    }
    Ok(lines)
}

/// Each line with as many values as the first, or without a header as the longest.
fn even(lines: &[Line<'_>], delimiter: u8, has_header: bool) -> Result<String, String> {
    // The value after the last that isn't empty would start here.
    let filled = |line: &Line| {
        let values = Values::of(line.text, delimiter).enumerate();
        let filled = values.filter(|(_, value)| !line.text[value.start..value.end].is_empty());
        filled.last().map_or(0, |(i, _)| i + 1)
    };
    let width = match lines.first() {
        Some(header) if has_header => Values::of(header.text, delimiter).count(),
        _ => lines.iter().map(filled).max().unwrap_or(0),
    };
    let mut rows = Vec::with_capacity(lines.len());
    for line in lines {
        let values: Vec<Value> = Values::of(line.text, delimiter).collect();
        let has = filled(line);
        if has > width {
            return Err(format!(
                "has {has} values in line {}, and its header has {width}",
                line.number
            ));
        }
        let end = values[values.len().min(width) - 1].end;
        let missing = width.saturating_sub(values.len());
        let missing = char::from(delimiter).to_string().repeat(missing);
        rows.push(format!("{}{missing}", &line.text[..end]));
    }
    Ok(joined(rows.iter().map(String::as_str)))
}

/// Each line cut at the places of the columns, with a header. A line that ends before a column
/// has nothing in it.
fn apart(lines: &[Line<'_>], places: &[Place]) -> String {
    let header = places.iter().map(|place| quoted(&place.column));
    let mut rows = vec![row(header)];
    for line in lines {
        let chars: Vec<char> = line.text.chars().collect();
        let values = places.iter().map(|place| {
            let start = (place.start - 1).min(chars.len());
            let end = start.saturating_add(place.width).min(chars.len());
            let value: String = chars[start..end].iter().collect();
            quoted(value.trim())
        });
        rows.push(row(values));
    }
    joined(rows.iter().map(String::as_str))
}

/// The line of a CSV file with `values`, which are `quoted`. An empty line would be no row.
pub(super) fn row(values: impl Iterator<Item = String>) -> String {
    let row = values.collect::<Vec<_>>().join(",");
    match row.is_empty() {
        true => "\"\"".to_string(),
        false => row,
    }
}

/// `value` for a CSV file. An empty one is no value.
pub(super) fn quoted(value: &str) -> String {
    match value.is_empty() {
        true => String::new(),
        false => format!("\"{}\"", value.replace('"', "\"\"")),
    }
}

pub(super) fn joined<'a>(lines: impl Iterator<Item = &'a str>) -> String {
    lines.fold(String::new(), |mut text, line| {
        let _ = writeln!(text, "{line}");
        text
    })
}

/// Where a value of a line is, with its quotes.
#[derive(Clone, Copy)]
struct Value {
    start: usize,
    end: usize,
}

/// The values of the first line of a text.
struct Values<'a> {
    bytes: &'a [u8],
    delimiter: u8,
    next: Option<usize>,
}

impl<'a> Values<'a> {
    fn of(text: &'a str, delimiter: u8) -> Self {
        Self {
            bytes: text.as_bytes(),
            delimiter,
            next: Some(0),
        }
    }
}

impl Iterator for Values<'_> {
    type Item = Value;

    fn next(&mut self) -> Option<Value> {
        let start = self.next?;
        let mut end = start;
        // A quote inside a value without quotes is a part of it. Two in quotes are one, and
        // leave them and come back.
        let mut in_quotes = false;
        let is_quoted = self.bytes.get(start) == Some(&b'"');
        while let Some(byte) = self.bytes.get(end) {
            match byte {
                b'"' if is_quoted => in_quotes = !in_quotes,
                b'\n' if !in_quotes => break,
                byte if *byte == self.delimiter && !in_quotes => break,
                _ => {}
            }
            end += 1;
        }
        let goes_on = self.bytes.get(end) == Some(&self.delimiter);
        self.next = goes_on.then_some(end + 1);
        Some(Value { start, end })
    }
}
