//! What is between the text of a CSV, `fixed` or XML file and its table: lines that are no rows,
//! lines that end early, and columns that are told apart by where they are.
//!
//! The run state keeps it as it is here, so what is at its default is left out.

use super::XmlRows;
use datafusion::arrow::array::{BooleanArray, StringArray};
use datafusion::arrow::compute::regexp_is_match_scalar;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Layout {
    /// How many lines are before the header, or before the first row without one.
    #[serde(skip_serializing_if = "is_default")]
    pub skip_lines: usize,
    /// A regular expression: a line that it finds something in is no row.
    #[serde(skip_serializing_if = "is_default")]
    pub leave_out_lines: Option<String>,
    /// Whether a line may have fewer values than the header, or empty ones after its last.
    #[serde(skip_serializing_if = "is_default")]
    pub uneven_lines: bool,
    /// The columns of a `fixed` file, in the order that they have there.
    #[serde(skip_serializing_if = "is_default")]
    pub places: Vec<Place>,
    /// Of an XML file, and only there.
    #[serde(skip_serializing_if = "is_default")]
    pub xml: Option<XmlRows>,
}

/// Where a column of a `fixed` file is, counted in characters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Place {
    pub column: String,
    /// The first character of a line is 1.
    pub start: usize,
    pub width: usize,
}

fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

impl Layout {
    /// Whether the file is a table as it is.
    pub(crate) fn is_plain(&self) -> bool {
        is_default(self)
    }

    pub(super) fn read(
        table: &toml::Table,
        places: Vec<Place>,
        xml: Option<XmlRows>,
    ) -> Result<Self, String> {
        let skip_lines = match table.get("skip_lines") {
            None => 0,
            Some(value) => value
                .as_integer()
                .and_then(|lines| usize::try_from(lines).ok())
                .ok_or("skip_lines must be a whole number of lines")?,
        };
        let leave_out_lines = match table.get("leave_out_lines") {
            None => None,
            Some(toml::Value::String(pattern)) if !pattern.is_empty() => {
                let found = found(pattern, [""].into_iter());
                found.map_err(|e| {
                    format!("leave_out_lines \"{pattern}\" is no regular expression: {e}")
                })?;
                Some(pattern.clone())
            }
            Some(_) => {
                return Err(
                    "leave_out_lines must be a regular expression, such as \"^Total\"".into(),
                )
            }
        };
        Ok(Self {
            skip_lines,
            leave_out_lines,
            uneven_lines: super::file_format::flag(table, "uneven_lines", false)?,
            places,
            xml,
        })
    }
}

/// In which of `lines` the regular expression finds something.
pub(crate) fn found<'a>(
    pattern: &str,
    lines: impl Iterator<Item = &'a str>,
) -> Result<BooleanArray, String> {
    let lines = StringArray::from_iter_values(lines);
    regexp_is_match_scalar(&lines, pattern, None).map_err(|e| e.to_string())
}
