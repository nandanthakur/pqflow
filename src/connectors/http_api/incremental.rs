//! `incremental`: asks an API only for the rows since a time, where a model needs no others.
//!
//! An incremental model reads its SELECT with a filter for the rows after its newest one, and
//! DataFusion hands that filter to the table here. Its lower bound goes to the server as a
//! parameter, so the model's own output is the only state: there is none to lose or to reset.
//! Any other filter on the column does the same, and a query without one reads everything.
//!
//! DataFusion checks the rows again, so too many of them do no harm, and too few would be lost
//! for good. So the server is asked from one step before the bound, a second or a day: then it
//! doesn't matter whether it leaves out the rows at the time itself, or how it rounds.
//!
//! The rows are read by the first scan and not when the source is opened, as only a scan has
//! the filter. What was read serves every later scan in the command that needs no earlier rows.

use crate::connectors::http_api::paging::Parameter;
use crate::connectors::http_api::{pages, Api};
use crate::util::errors::{ErrorKind, ResultExt};
use crate::util::filters::Filters;
use crate::util::time::utc_parts;
use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::{Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
use serde_json::value::{to_raw_value, RawValue};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::Mutex;

const SECOND: i64 = 1_000_000;
const DAY: i64 = 24 * 60 * 60 * SECOND;

/// What `incremental` declares.
#[derive(Debug)]
pub(super) struct Incremental {
    column: String,
    data_type: DataType,
    pub(super) sent: Parameter,
    format: Format,
}

/// How the parameter is written.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Format {
    Rfc3339,
    Date,
    /// Seconds since 1970.
    Unix,
    UnixMillis,
    /// The value of a `bigint`, whatever it counts.
    Number,
}

/// Where to start: the parameter in the unit of its format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Since(i64);

impl Incremental {
    /// `schema` is that of `columns`.
    pub(super) fn parse(
        value: &toml::Value,
        schema: Option<&Schema>,
        is_post: bool,
    ) -> Result<Self> {
        let toml::Value::Table(table) = value else {
            bail!(
                "incremental must be a table such as {{ column = \"updated_at\", parameter = \
                 \"since\" }}, got {}",
                value.type_str()
            );
        };
        let known = ["column", "parameter", "in", "format"];
        if let Some(key) = table.keys().find(|key| !known.contains(&key.as_str())) {
            bail!(
                "\"{key}\" is not a setting of incremental; use column, parameter, in and format"
            );
        }
        let of = |key: &str| match table.get(key) {
            None => Ok(None),
            Some(toml::Value::String(text)) => Ok(Some(text.as_str())),
            Some(other) => bail!(
                "{key} of incremental must be a string, got {}",
                other.type_str()
            ),
        };
        let needed = |key: &str| of(key)?.with_context(|| format!("incremental needs a {key}"));
        let column = needed("column")?;
        let sent = Parameter::new("incremental", needed("parameter")?, of("in")?, is_post)?;
        let schema = schema.context("incremental needs columns, with the type of its column")?;
        let field = schema.field_with_name(column);
        let field = field.map_err(|_| anyhow!("incremental: columns has no \"{column}\""))?;
        let data_type = field.data_type().clone();
        let format = match (&data_type, of("format")?) {
            (DataType::Int64, None) => Format::Number,
            (DataType::Int64, Some(_)) => {
                bail!("format of incremental only applies to a timestamp or a date; a bigint is sent as it is")
            }
            (DataType::Date32, None) => Format::Date,
            (DataType::Timestamp(..), None) => Format::Rfc3339,
            (DataType::Date32 | DataType::Timestamp(..), Some(format)) => match format {
                "rfc3339" => Format::Rfc3339,
                "date" => Format::Date,
                "unix" => Format::Unix,
                "unix_ms" => Format::UnixMillis,
                _ => bail!(
                    "format of incremental must be \"rfc3339\", \"date\", \"unix\" or \"unix_ms\""
                ),
            },
            _ => bail!("incremental: column \"{column}\" must be a timestamp, a date or a bigint"),
        };
        Ok(Self {
            column: column.to_string(),
            data_type,
            sent,
            format,
        })
    }

    /// Where to start for the rows from `value` on.
    fn since(&self, value: &ScalarValue) -> Option<Since> {
        // Another type would be compared in another way than here.
        if value.data_type() != self.data_type {
            return None;
        }
        let (micros, column_step) = match value {
            ScalarValue::Int64(Some(number)) => return number.checked_sub(1).map(Since),
            // Texts with a zone can be on the day before in UTC, which the server may go by.
            ScalarValue::Date32(Some(day)) => (i64::from(*day).checked_mul(DAY)?, DAY),
            ScalarValue::TimestampMicrosecond(Some(micros), _) => (*micros, 0),
            _ => return None,
        };
        let step = self.format.step()?;
        let start = micros.checked_sub(step.max(column_step))?;
        let since = Since(start.div_euclid(step));
        self.format.write(since)?;
        Some(since)
    }

    /// The lower bound that `filters` have together, if they have one.
    fn since_of(&self, filters: &[Expr]) -> Option<Since> {
        self.conditions(filters, usize::MAX).into_iter().max()
    }

    pub(super) fn value(&self, since: Since) -> Result<Box<RawValue>> {
        let value = self.format.write(since);
        let value = value.context("the time to start from can't be written")?;
        Ok(to_raw_value(&value)?)
    }
}

impl Format {
    /// Its unit in microseconds.
    fn step(self) -> Option<i64> {
        match self {
            Self::Rfc3339 | Self::Unix => Some(SECOND),
            Self::Date => Some(DAY),
            Self::UnixMillis => Some(1_000),
            Self::Number => None,
        }
    }

    /// `None` for a year that has no four digits.
    fn write(self, Since(since): Since) -> Option<serde_json::Value> {
        let seconds = match self {
            Self::Unix | Self::UnixMillis | Self::Number => return Some(since.into()),
            Self::Rfc3339 => since,
            Self::Date => since.checked_mul(DAY / SECOND)?,
        };
        let (year, month, day, hour, minute, second) = utc_parts(seconds);
        if !(0..=9999).contains(&year) {
            return None;
        }
        let date = format!("{year:04}-{month:02}-{day:02}");
        Some(match self {
            Self::Date => date.into(),
            _ => format!("{date}T{hour:02}:{minute:02}:{second:02}Z").into(),
        })
    }
}

/// The condition of a filter is the lower bound that it has.
impl Filters for Incremental {
    type Condition = Since;

    fn comparison(&self, column: &str, op: Operator, value: &ScalarValue) -> Option<Since> {
        let bounds = matches!(op, Operator::Gt | Operator::GtEq | Operator::Eq);
        (bounds && column == self.column)
            .then(|| self.since(value))
            .flatten()
    }

    fn one_of(&self, column: &str, values: &[&ScalarValue]) -> Option<Since> {
        let values = values.iter();
        let each = values.map(|value| self.comparison(column, Operator::Eq, value));
        each.collect::<Option<Vec<_>>>()?.into_iter().min()
    }

    fn length(_: &Since) -> usize {
        0
    }

    fn joined(&self, op: Operator, conditions: Vec<Since>) -> Since {
        let conditions = conditions.into_iter();
        let bound = match op {
            Operator::And => conditions.max(),
            _ => conditions.min(),
        };
        bound.unwrap_or(Since(i64::MIN))
    }
}

/// The table of an API with `incremental`.
pub(super) struct SinceTable {
    source: String,
    api: Arc<Api>,
    incremental: Arc<Incremental>,
    schema: SchemaRef,
    /// Held while the server is asked, so that a scan that needs the same rows waits for them.
    read: Mutex<Vec<Read>>,
}

/// The rows from `since` on, or all of them. A failure is kept as its message, so that the next
/// model gets it without asking again.
struct Read {
    since: Option<Since>,
    table: Result<Arc<dyn TableProvider>, String>,
}

impl SinceTable {
    pub(super) fn new(
        source: &str,
        api: Arc<Api>,
        incremental: Arc<Incremental>,
        schema: SchemaRef,
    ) -> Self {
        Self {
            source: source.to_string(),
            api,
            incremental,
            schema,
            read: Mutex::default(),
        }
    }

    async fn rows(&self, since: Option<Since>) -> Result<Arc<dyn TableProvider>> {
        let mut read = self.read.lock().await;
        // `None`, which is everything, comes before any time.
        if let Some(found) = read.iter().find(|read| read.since <= since) {
            return found.table.clone().map_err(|message| anyhow!(message));
        }
        let table = pages::read(&self.api, since).await;
        let table = table.map_err(|e| format!("{e:#}"));
        read.push(Read {
            since,
            table: table.clone(),
        });
        table.map_err(|message| anyhow!(message))
    }
}

impl std::fmt::Debug for SinceTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Nothing of the API, as each setting can be a secret.
        f.debug_struct("SinceTable")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl TableProvider for SinceTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        let supported = |filter: &&Expr| match self.incremental.condition(filter) {
            // DataFusion checks the rows again.
            Some(_) => TableProviderFilterPushDown::Inexact,
            None => TableProviderFilterPushDown::Unsupported,
        };
        Ok(filters.iter().map(supported).collect())
    }

    // Written out as `#[async_trait]` expands it: that crate is not a dependency.
    fn scan<'a, 'b, 'c, 'd, 'async_trait>(
        &'a self,
        state: &'b dyn Session,
        projection: Option<&'c [usize]>,
        filters: &'d [Expr],
        limit: Option<usize>,
    ) -> Pin<Box<dyn Future<Output = DataFusionResult<Arc<dyn ExecutionPlan>>> + Send + 'async_trait>>
    where
        'a: 'async_trait,
        'b: 'async_trait,
        'c: 'async_trait,
        'd: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let rows = self.rows(self.incremental.since_of(filters)).await;
            // In this order, as a box hides the type, and so the kind, of its outermost error.
            let rows = rows
                .of_kind(ErrorKind::SourceUnavailable)
                .with_context(|| format!("reading source '{}'", self.source))
                .map_err(|e| DataFusionError::External(e.into()))?;
            rows.scan(state, projection, &[], limit).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, TimeUnit};
    use datafusion::prelude::{col, lit};

    fn incremental(data_type: DataType, format: Option<&str>) -> Incremental {
        let schema = Schema::new(vec![Field::new("at", data_type, true)]);
        let mut table = toml::Table::new();
        for (key, value) in [
            ("column", Some("at")),
            ("parameter", Some("since")),
            ("format", format),
        ] {
            if let Some(value) = value {
                table.insert(key.to_string(), value.into());
            }
        }
        Incremental::parse(&table.into(), Some(&schema), false).unwrap()
    }

    fn time() -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    }

    fn micros(micros: i64) -> ScalarValue {
        ScalarValue::TimestampMicrosecond(Some(micros), Some("UTC".into()))
    }

    fn sent(incremental: &Incremental, value: ScalarValue) -> Option<String> {
        let since = incremental.since(&value)?;
        Some(incremental.value(since).unwrap().get().to_string())
    }

    #[test]
    fn the_server_is_asked_from_one_step_before() {
        // 2024-02-29T12:34:56.078Z
        let at = 1_709_210_096_078_000;
        for (format, expected) in [
            (None, "\"2024-02-29T12:34:55Z\""),
            (Some("date"), "\"2024-02-28\""),
            (Some("unix"), "1709210095"),
            (Some("unix_ms"), "1709210096077"),
        ] {
            let read = sent(&incremental(time(), format), micros(at));
            assert_eq!(read.as_deref(), Some(expected), "{format:?}");
        }
        for (format, expected) in [
            (None, "\"1969-12-31\""),
            (Some("rfc3339"), "\"1969-12-31T00:00:00Z\""),
            (Some("unix"), "-86400"),
        ] {
            let date = incremental(DataType::Date32, format);
            let read = sent(&date, ScalarValue::Date32(Some(0)));
            assert_eq!(read.as_deref(), Some(expected), "{format:?}");
        }
        let number = incremental(DataType::Int64, None);
        assert_eq!(
            sent(&number, ScalarValue::from(7_i64)).as_deref(),
            Some("6")
        );
    }

    /// Then everything is read, which is slow and right.
    #[test]
    fn a_value_that_cannot_be_sent_is_no_bound() {
        let (at, number) = (
            incremental(time(), None),
            incremental(DataType::Int64, None),
        );
        for value in [
            micros(i64::MIN),
            micros(i64::MAX),
            ScalarValue::TimestampMicrosecond(None, Some("UTC".into())),
            ScalarValue::TimestampMicrosecond(Some(0), None),
            ScalarValue::from("2026-01-05"),
        ] {
            assert_eq!(sent(&at, value.clone()), None, "{value:?}");
        }
        assert_eq!(sent(&number, ScalarValue::from(i64::MIN)), None);
    }

    #[test]
    fn only_a_certain_lower_bound_counts() {
        let number = incremental(DataType::Int64, None);
        let (at, n) = (|| col("at"), |n: i64| lit(n));
        for (filters, expected) in [
            (vec![at().gt(n(5))], Some(4)),
            (vec![n(5).lt_eq(at())], Some(4)),
            (vec![at().gt(n(5)), at().gt(n(8)), at().lt(n(9))], Some(7)),
            (vec![at().gt(n(5)).or(at().eq(n(3)))], Some(2)),
            (vec![at().in_list(vec![n(5), n(3)], false)], Some(2)),
            (vec![at().gt(n(5)).or(col("other").eq(n(3)))], None),
            (vec![at().lt(n(5))], None),
            (vec![at().not_eq(n(5))], None),
            (vec![at().is_not_null()], None),
            (vec![col("other").gt(n(5))], None),
            (vec![], None),
        ] {
            let since = number.since_of(&filters);
            assert_eq!(since, expected.map(Since), "{filters:?}");
        }
    }
}
