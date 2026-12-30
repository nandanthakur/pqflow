//! Keys at the top level of `pqflow.toml` that pqflow doesn't know, such as `[test.orders]`.
//! They were always ignored, so for now they only give a warning (docs/compatibility.md).
//! The tables below the top level refuse theirs with `deny_unknown_fields`.
//!
//! The known keys are the fields of `Config`, asked of serde, so there is no list to keep.

use super::header::one_of;
use super::Config;
use crate::events::event::Events;
use datafusion::common::utils::datafusion_strsim::levenshtein;
use serde::de::value::Error;
use serde::de::{Deserializer, Error as _, Visitor};
use serde::{forward_to_deserialize_any, Deserialize};

/// Read before serde sees the rest, so they aren't fields that it fills.
const READ_APART: [&str; 2] = ["sources", "connections"];

/// Known only to be refused with a better message.
const REFUSED: &str = "encodings";

/// Only names a key: its value may be a secret.
pub(super) fn warn(table: &toml::Table, events: &Events) {
    let known = [fields_of_config(), &READ_APART].concat();
    for key in table.keys().filter(|key| !known.contains(&key.as_str())) {
        let known: Vec<&str> = known.iter().copied().filter(|k| *k != REFUSED).collect();
        let hint = match nearest(key, &known) {
            Some(name) => format!("did you mean '{name}'?"),
            None => format!("the known ones are {}.", one_of(&known)),
        };
        events.warn(format!(
            "pqflow.toml: the unknown key '{key}' is ignored; {hint} A later version will \
             refuse it"
        ));
    }
}

/// The name that `key` is a misspelling of: at most one letter in three differs.
fn nearest<'a>(key: &str, known: &[&'a str]) -> Option<&'a str> {
    let most = (key.chars().count() / 3).max(1);
    let distances = known.iter().map(|name| (levenshtein(key, name), *name));
    let (distance, name) = distances.min_by_key(|(distance, _)| *distance)?;
    (distance <= most).then_some(name)
}

fn fields_of_config() -> &'static [&'static str] {
    let mut fields: &[&str] = &[];
    // Always an error: it has the names by then, and there is nothing to read.
    let _ = Config::deserialize(FieldNames(&mut fields));
    fields
}

/// Keeps the names of the fields that a struct asks for.
struct FieldNames<'a>(&'a mut &'static [&'static str]);

impl<'de> Deserializer<'de> for FieldNames<'_> {
    type Error = Error;

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        *self.0 = fields;
        self.deserialize_any(visitor)
    }

    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Error> {
        Err(Error::custom("only the names of the fields are read"))
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf
        option unit unit_struct newtype_struct seq tuple tuple_struct map enum identifier
        ignored_any
    }
}
