//! `[cluster]`, and a model's own `cluster` rule.

use super::values::{MemoryLimit, RawText};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};

/// `[cluster]`: the Ballista cluster that runs the SELECT of large models.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cluster {
    /// `df://host:port`.
    #[serde(deserialize_with = "scheduler")]
    pub scheduler: String,
    /// Bytes a model must read before it uses the cluster.
    #[serde(default = "default_min_input", deserialize_with = "min_input")]
    pub min_input: MemoryLimit,
}

/// A model's own `cluster` setting, which overrides the size rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClusterRule {
    Always,
    Never,
}

impl ClusterRule {
    pub fn name(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::Never => "never",
        }
    }
}

const DEFAULT_SCHEDULER_PORT: u16 = 50050;

fn scheduler<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let text = String::deserialize(d)?;
    // Not quoted: an address with a login in it would be printed.
    let invalid = || {
        D::Error::custom("[cluster] scheduler must be an address such as df://host:50050, without a login or path")
    };
    let address = text.strip_prefix("df://").ok_or_else(invalid)?;
    let (host, port) = match address.rsplit_once(':') {
        Some((host, port)) => (host, port.parse::<u16>().map_err(|_| invalid())?),
        None => (address, DEFAULT_SCHEDULER_PORT),
    };
    if host.is_empty() || host.contains(['/', '@', '?', '#', ' ']) {
        return Err(invalid());
    }
    Ok(format!("df://{host}:{port}"))
}

fn default_min_input() -> MemoryLimit {
    MemoryLimit {
        bytes: 10 * 1024 * 1024 * 1024,
        text: "10GB".to_string(),
    }
}

fn min_input<'de, D: Deserializer<'de>>(d: D) -> Result<MemoryLimit, D::Error> {
    let raw = RawText::deserialize(d)?;
    let (RawText::Text(got) | RawText::Other(got)) = &raw;
    match &raw {
        RawText::Text(text) => MemoryLimit::parse(text),
        RawText::Other(_) => None,
    }
    .ok_or_else(|| {
        D::Error::custom(format!(
            "[cluster] min_input must be a string such as \"10GB\" or \"512MB\", got '{got}'"
        ))
    })
}
