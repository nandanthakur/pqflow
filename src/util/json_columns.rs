//! The columns of JSON rows, in an order that every build agrees on.
//!
//! DataFusion takes a row's columns in the order `serde_json` keeps an object's
//! keys: by name, unless something in the build turns on its `preserve_order`,
//! as the `substrait` feature does. Then they come in the order of the file, so
//! the same project would write its columns differently from one build to the
//! next. The schema is therefore inferred here, as DataFusion does it, but from
//! rows whose keys are sorted first.
//!
//! And from all rows, not from the first 1,000: DataFusion's reader leaves out a field that isn't
//! in the schema, and cuts a decimal off to fit a column of whole numbers, both without an error.
//! Making a `Value` of each row takes most of the time, so `Seen` first tells whether a row can
//! add anything to the rows before it. Few can.

use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::reader::infer_json_schema_from_iterator;
use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt;
use std::io::BufRead;

/// The columns of `lines`, which have a row each.
pub(crate) fn infer(mut lines: impl BufRead) -> Result<Schema, ArrowError> {
    let mut seen = Seen::default();
    let mut line = String::new();
    infer_json_schema_from_iterator(std::iter::from_fn(|| loop {
        line.clear();
        match lines.read_line(&mut line) {
            Ok(0) => return None,
            Ok(_) => {}
            Err(e) => return Some(Err(error("Failed to read JSON record", e))),
        }
        let row = line.trim();
        if row.is_empty() || seen.has_all_of(row) {
            continue;
        }
        let row = serde_json::from_str(row).map(|mut row: Value| {
            seen.add(&row);
            row.sort_all_objects();
            row
        });
        return Some(row.map_err(|e| error("Not valid JSON", e)));
    }))
}

fn error(what: &str, e: impl fmt::Display) -> ArrowError {
    ArrowError::JsonError(format!("{what}: {e}"))
}

// The kinds of values that Arrow tells apart when it infers a type.
const NULL: u8 = 1;
const BOOLEAN: u8 = 1 << 1;
const WHOLE: u8 = 1 << 2;
const DECIMAL: u8 = 1 << 3;
const TEXT: u8 = 1 << 4;
const LIST: u8 = 1 << 5;
const OBJECT: u8 = 1 << 6;

/// What the rows so far had in one place: a row, a field, or the items of a list.
#[derive(Default)]
struct Seen {
    kinds: u8,
    fields: HashMap<String, Seen>,
    items: Option<Box<Seen>>,
}

impl Seen {
    /// Whether `row` has only fields that are known, with kinds of values that are known there.
    /// Not so for a row that isn't valid.
    fn has_all_of(&self, row: &str) -> bool {
        let mut row = serde_json::Deserializer::from_str(row);
        self.deserialize(&mut row).and_then(|()| row.end()).is_ok()
    }

    /// From the parsed row, as that is what the schema comes from: of a key that is there twice it
    /// has one value.
    fn add(&mut self, value: &Value) {
        self.kinds |= match value {
            Value::Null => NULL,
            Value::Bool(_) => BOOLEAN,
            Value::Number(number) if number.is_i64() => WHOLE,
            Value::Number(_) => DECIMAL,
            Value::String(_) => TEXT,
            Value::Array(items) => {
                for item in items {
                    self.items.get_or_insert_default().add(item);
                }
                LIST
            }
            Value::Object(fields) => {
                for (name, value) in fields {
                    self.fields.entry(name.clone()).or_default().add(value);
                }
                OBJECT
            }
        };
    }

    fn known<E: Error>(&self, kind: u8) -> Result<(), E> {
        match self.kinds & kind {
            0 => Err(new()),
            _ => Ok(()),
        }
    }
}

/// Ends the look at a row at the first thing that is new.
fn new<E: Error>() -> E {
    E::custom("new")
}

impl<'de> DeserializeSeed<'de> for &Seen {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, value: D) -> Result<(), D::Error> {
        value.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for &Seen {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E: Error>(self) -> Result<(), E> {
        self.known(NULL)
    }

    fn visit_bool<E: Error>(self, _: bool) -> Result<(), E> {
        self.known(BOOLEAN)
    }

    fn visit_i64<E: Error>(self, _: i64) -> Result<(), E> {
        self.known(WHOLE)
    }

    fn visit_u64<E: Error>(self, number: u64) -> Result<(), E> {
        self.known(match i64::try_from(number) {
            Ok(_) => WHOLE,
            Err(_) => DECIMAL,
        })
    }

    fn visit_f64<E: Error>(self, _: f64) -> Result<(), E> {
        self.known(DECIMAL)
    }

    fn visit_str<E: Error>(self, _: &str) -> Result<(), E> {
        self.known(TEXT)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut list: A) -> Result<(), A::Error> {
        self.known(LIST)?;
        let none = Seen::default();
        let items = self.items.as_deref().unwrap_or(&none);
        while list.next_element_seed(items)?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut object: A) -> Result<(), A::Error> {
        self.known(OBJECT)?;
        while let Some(field) = object.next_key_seed(Name(&self.fields))? {
            object.next_value_seed(field)?;
        }
        Ok(())
    }
}

/// Finds a field by its name without a copy of it.
struct Name<'a>(&'a HashMap<String, Seen>);

impl<'de, 'a> DeserializeSeed<'de> for Name<'a> {
    type Value = &'a Seen;

    fn deserialize<D: Deserializer<'de>>(self, name: D) -> Result<&'a Seen, D::Error> {
        name.deserialize_str(self)
    }
}

impl<'a> Visitor<'_> for Name<'a> {
    type Value = &'a Seen;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("the name of a field")
    }

    fn visit_str<E: Error>(self, name: &str) -> Result<&'a Seen, E> {
        self.0.get(name).ok_or_else(new)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::json::reader::infer_json_schema;

    /// Each of them adds something to those before it.
    const ROWS: [&str; 16] = [
        r#"{"a": 1}"#,
        r#"{"a": null}"#,
        r#"{"a": 2.5}"#,
        r#"{"a": 1, "b": {"c": 1}}"#,
        r#"{"b": {"c": 1e3}}"#,
        r#"{"b": {"c": 1, "d\u00e9": true}}"#,
        r#"{"e": []}"#,
        r#"{"e": [1, 2]}"#,
        r#"{"e": [1, 0.5]}"#,
        r#"{"f": [{"g": 1}]}"#,
        r#"{"f": [{"g": 1}, {"g": 1, "h": "x"}]}"#,
        r#"{"i": 9223372036854775807}"#,
        r#"{"i": 9223372036854775808}"#,
        r#"{"i": "text"}"#,
        r#"{"j": [[1], [2]]}"#,
        r#"{"j": [[1], ["x"]]}"#,
    ];

    #[test]
    fn only_rows_that_add_something_are_parsed() {
        let mut seen = Seen::default();
        for row in ROWS {
            assert!(!seen.has_all_of(row), "{row}");
            seen.add(&serde_json::from_str(row).unwrap());
            assert!(seen.has_all_of(row), "{row}");
        }
        for row in [r#"{"a": 7, "e": [3], "dé": 1}"#, r#"{"a": 1"#, r#"{} {}"#] {
            assert!(!seen.has_all_of(row), "{row}");
        }
        assert!(seen.has_all_of(r#"{"i": 5, "f": [{"h": "y"}], "a": 0.1, "b": {"dé": false}}"#));
    }

    #[test]
    fn the_columns_are_those_of_all_rows() {
        let rows = ROWS.map(|row| format!("{row}\n\n{row}\n")).concat();
        // The keys of each row are in order already.
        let (expected, _) = infer_json_schema(rows.as_bytes(), None).unwrap();
        assert_eq!(infer(rows.as_bytes()).unwrap(), expected);
    }

    /// The first value of a key that is there twice isn't in the schema, so it isn't known.
    #[test]
    fn a_value_that_the_same_row_replaces_does_not_count() {
        let rows = "{\"a\": 1.5, \"a\": 2}\n{\"a\": 2.75}\n";
        let schema = infer(rows.as_bytes()).unwrap();
        assert!(schema.field(0).data_type().is_floating(), "{schema}");
    }
}
