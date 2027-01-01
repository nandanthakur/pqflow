//! How long pqflow waits for a database that says nothing, as behind a broken proxy: to connect,
//! which has a limit by default, and then for the next rows, which has one only when `timeout` is
//! set, because a query may work for long before its first row.
//!
//! The time between two answers counts and not that of the whole query. What runs out while rows
//! are read is a lost connection (`scan::reading_failure`), so the run builds the model again.
//!
//! A type has the limits when `timeout` is one of its `KEYS`. Dropping the future has to end the
//! wait. The process waits for a thread of `spawn_blocking` before it ends, so a client that
//! blocks needs threads of its own, as Oracle's has (`unwaited`).

use crate::project::connector::Settings;
use anyhow::{anyhow, bail, Result};
use std::error::Error;
use std::future::Future;
use std::time::Duration;

/// The setting.
pub(crate) const KEY: &str = "timeout";

/// How the error of a wait that ran out starts.
pub(crate) const TIMED_OUT: &str = "timed out: ";

const CONNECT: Duration = Duration::from_secs(30);
const LONGEST: Duration = Duration::from_secs(24 * 3600);

type Answer<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

/// `None` waits for as long as it takes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cfg_attr(not(feature = "database-table"), allow(dead_code))]
pub(crate) struct Waits {
    /// For a connection, and what is asked of it before any row.
    pub(crate) connect: Option<Duration>,
    /// For the first rows, and then each time for the next ones.
    pub(crate) rows: Option<Duration>,
}

#[cfg_attr(
    not(any(
        feature = "postgres",
        feature = "mysql",
        feature = "clickhouse",
        feature = "mssql",
        feature = "oracle"
    )),
    allow(dead_code)
)]
impl Waits {
    /// What `settings` of a type with these keys say.
    pub(crate) fn read(settings: &Settings, keys: &[&str]) -> Result<Self> {
        let Some(written) = settings.value(KEY) else {
            let connect = keys.contains(&KEY).then_some(CONNECT);
            return Ok(Self {
                connect,
                rows: None,
            });
        };
        if !keys.contains(&KEY) {
            bail!("{KEY} does not apply to this type of database");
        }
        let limit = written.as_str().and_then(duration).ok_or_else(|| {
            anyhow!("{KEY} must be a whole number of seconds, minutes or hours up to 24h, such as \"10s\", \"5m\" or \"1h\"")
        })?;
        Ok(Self {
            connect: Some(limit),
            rows: Some(limit),
        })
    }

    pub(crate) async fn connecting<T>(self, work: impl Future<Output = Answer<T>>) -> Answer<T> {
        within(self.connect, work).await?
    }

    pub(crate) async fn for_rows<T>(self, work: impl Future<Output = T>) -> Answer<T> {
        within(self.rows, work).await
    }
}

fn duration(text: &str) -> Option<Duration> {
    let (number, seconds) = [("s", 1), ("m", 60), ("h", 3600)]
        .iter()
        .find_map(|(unit, seconds)| Some((text.strip_suffix(unit)?, *seconds)))?;
    if !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let seconds = number.parse::<u64>().ok()?.checked_mul(seconds)?;
    let limit = Duration::from_secs(seconds);
    (!limit.is_zero() && limit <= LONGEST).then_some(limit)
}

async fn within<T>(limit: Option<Duration>, work: impl Future<Output = T>) -> Answer<T> {
    let Some(limit) = limit else {
        return Ok(work.await);
    };
    tokio::time::timeout(limit, work).await.map_err(|_| {
        let seconds = limit.as_secs();
        format!("{TIMED_OUT}the database gave no answer within {seconds}s").into()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(settings: &str, keys: &[&str]) -> Waits {
        Waits::read(&Settings::from_toml("a source", settings).unwrap(), keys).unwrap()
    }

    #[test]
    fn only_connecting_has_a_limit_by_default() {
        let seconds = |n| Some(Duration::from_secs(n));
        let keys = ["connection", KEY];
        let (connect, rows) = (seconds(30), None);
        assert_eq!(read("", &keys), Waits { connect, rows });
        let (connect, rows) = (seconds(300), seconds(300));
        assert_eq!(read("timeout = \"5m\"", &keys), Waits { connect, rows });
        assert_eq!(read("", &["connection"]), Waits::default());
    }
}
