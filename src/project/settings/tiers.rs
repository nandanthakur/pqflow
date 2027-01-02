//! `refresh`: how often the partitions of each age are rebuilt.

use super::whole_days;
use crate::project::config::{Materialized, ModelSettings};
use anyhow::{bail, Context, Result};

/// How often a refresh tier's partitions are rebuilt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Every {
    /// On every run.
    Run,
    /// When their last refresh is at least this many days old.
    Days(u32),
}

/// Partitions up to `within_days` older than the newest partition are
/// rebuilt `every`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tier {
    pub within_days: u32,
    pub every: Every,
}

/// The tiers of a `refresh` setting, in the order written.
pub fn refresh_tiers(name: &str, settings: &ModelSettings) -> Result<Option<Vec<Tier>>> {
    let Some(tiers) = &settings.refresh else {
        return Ok(None);
    };
    if settings.lookback.is_some() {
        bail!("model '{name}' sets both lookback and refresh; they cannot be combined");
    }
    if settings.materialized != Some(Materialized::Incremental) {
        bail!("model '{name}' sets refresh but is not materialized = incremental");
    }
    let columns = settings.partition_by.as_ref().map_or(0, Vec::len);
    if columns != 1 {
        bail!(
            "model '{name}' sets refresh, which needs exactly one partition_by column, got {columns}"
        );
    }
    if tiers.is_empty() {
        bail!("model '{name}' sets refresh with no tiers");
    }
    let mut resolved: Vec<Tier> = Vec::new();
    for tier in tiers {
        let within_days = whole_days(&tier.within).with_context(|| {
            format!(
                "model '{name}' has refresh within '{}'; expected a whole number of days like \
                 \"3 days\"",
                tier.within
            )
        })?;
        let every = match tier.every.as_str() {
            "run" => Every::Run,
            text => Every::Days(whole_days(text).with_context(|| {
                format!(
                    "model '{name}' has refresh every '{text}'; expected \"run\" or a whole \
                     number of days like \"7 days\""
                )
            })?),
        };
        if resolved
            .last()
            .is_some_and(|t| t.within_days >= within_days)
        {
            bail!(
                "model '{name}' has refresh within '{}' after a tier of {} days; within values \
                 must be strictly ascending",
                tier.within,
                resolved.last().map_or(0, |t| t.within_days)
            );
        }
        resolved.push(Tier { within_days, every });
    }
    Ok(Some(resolved))
}
