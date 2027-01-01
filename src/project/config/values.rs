//! Limits, and values kept as written so that an error can name their owner.

use serde::de::Error as _;
use serde::{Deserialize, Deserializer};

/// A `memory_limit`, with the text as written for error messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryLimit {
    pub bytes: u64,
    pub text: String,
}

impl MemoryLimit {
    /// `512MB`, `2GB` or `2 GB`: a whole number above zero, then MB or GB
    /// (1024-based), as a size that fits `u64`.
    pub fn parse(text: &str) -> Option<Self> {
        let (n, unit) = match text.split_once(' ') {
            Some(parts) => parts,
            None => text.split_at(text.find(|c: char| !c.is_ascii_digit())?),
        };
        if n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let n: u64 = n.parse().ok().filter(|n| *n > 0)?;
        let unit_bytes: u64 = match unit {
            "MB" => 1024 * 1024,
            "GB" => 1024 * 1024 * 1024,
            _ => return None,
        };
        Some(Self {
            bytes: n.checked_mul(unit_bytes)?,
            text: text.to_string(),
        })
    }
}

/// A `memory_limit` value as written in `[models.<name>]`, kept raw so the
/// error for a bad one can name the model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawLimit {
    Text(String),
    /// Not a string: the value as written, for the error.
    Other(String),
}

impl<'de> Deserialize<'de> for RawLimit {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match toml::Value::deserialize(d)? {
            toml::Value::String(text) => Self::Text(text),
            other => Self::Other(other.to_string()),
        })
    }
}

/// A setting that must be a string, as written, kept raw so the error for a
/// bad one can name its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawText {
    Text(String),
    /// Not a string: the value as written, for the error.
    Other(String),
}

impl<'de> Deserialize<'de> for RawText {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match toml::Value::deserialize(d)? {
            toml::Value::String(text) => Self::Text(text),
            other => Self::Other(other.to_string()),
        })
    }
}

/// A `max_row_group_size` as written, kept raw so the error for a bad one can
/// name the model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawRows {
    Whole(i64),
    /// Not a whole number: the value as written, for the error.
    Other(String),
}

impl<'de> Deserialize<'de> for RawRows {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match toml::Value::deserialize(d)? {
            toml::Value::Integer(n) => Self::Whole(n),
            other => Self::Other(other.to_string()),
        })
    }
}

/// A `max_quarantined` or `max_deleted` as written, kept raw so the error for a bad one can name the model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawQuota {
    Whole(i64),
    Text(String),
    /// Neither: the value as written, for the error.
    Other(String),
}

impl<'de> Deserialize<'de> for RawQuota {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match toml::Value::deserialize(d)? {
            toml::Value::Integer(n) => Self::Whole(n),
            toml::Value::String(text) => Self::Text(text),
            other => Self::Other(other.to_string()),
        })
    }
}

impl std::fmt::Display for RawQuota {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Whole(n) => write!(f, "{n}"),
            Self::Text(text) => write!(f, "'{text}'"),
            Self::Other(got) => f.write_str(got),
        }
    }
}

/// The error text for a bad limit, shared by the config and model settings.
pub fn bad_memory_limit(got: &str) -> String {
    format!("memory_limit must be a string such as \"2GB\" or \"512MB\", got '{got}'")
}

pub(super) fn memory_limit<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<MemoryLimit>, D::Error> {
    Option::<RawLimit>::deserialize(d)?
        .map(|raw| match raw {
            RawLimit::Text(text) => {
                MemoryLimit::parse(&text).ok_or_else(|| D::Error::custom(bad_memory_limit(&text)))
            }
            RawLimit::Other(got) => Err(D::Error::custom(bad_memory_limit(&got))),
        })
        .transpose()
}
