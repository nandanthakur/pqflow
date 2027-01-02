//! `late`: a merge that reads its SELECT again from some days before the output's watermark, or
//! from a number before it, for rows that arrive after newer ones.
//!
//! What it reads again it has mostly merged already, which changes nothing. A row that is new must
//! not win against a newer one: without a history, `not_older` leaves it out; in a history,
//! `history::with_kept_ends` ends it where the version it splits ended.

use crate::project::dag::Model;
use crate::project::settings::Late;
use crate::util::column_types::type_name;
use anyhow::{bail, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::prelude::*;

const SECONDS_PER_DAY: i64 = 86_400;
const MILLIS_PER_DAY: i64 = SECONDS_PER_DAY * 1_000;

/// What the names of the columns that this module adds, and never writes, start with.
const OWN: &str = "__pqflow_late_";

/// Where a merge into an output with that watermark starts to read.
pub(super) fn start(model: &Model, watermark: ScalarValue) -> Result<ScalarValue> {
    use ScalarValue::*;
    let days = match model.late {
        None => return Ok(watermark),
        Some(Late::Number(number)) => return before(model, watermark, number),
        Some(Late::Days(days)) => i64::from(days),
    };
    let back = |time: Option<i64>, day: i64| time.map(|t| t.saturating_sub(days * day));
    Ok(match watermark {
        // Checked to fit where the setting is read.
        Date32(day) => Date32(day.map(|d| d.saturating_sub(days as i32))),
        Date64(time) => Date64(back(time, MILLIS_PER_DAY)),
        TimestampSecond(time, zone) => TimestampSecond(back(time, SECONDS_PER_DAY), zone),
        TimestampMillisecond(time, zone) => TimestampMillisecond(back(time, MILLIS_PER_DAY), zone),
        TimestampMicrosecond(time, zone) => {
            TimestampMicrosecond(back(time, MILLIS_PER_DAY * 1_000), zone)
        }
        TimestampNanosecond(time, zone) => {
            TimestampNanosecond(back(time, MILLIS_PER_DAY * 1_000_000), zone)
        }
        other => return Err(does_not_fit(model, &other.data_type())),
    })
}

/// The smallest value of its type if there is none so far down.
fn before(model: &Model, watermark: ScalarValue, number: u64) -> Result<ScalarValue> {
    use ScalarValue::*;
    // Wide enough for every type, less any number.
    let back = |n: i128, smallest: i128| (n - i128::from(number)).max(smallest);
    macro_rules! back {
        ($n:expr, $type:ty) => {
            $n.map(|n| back(n.into(), <$type>::MIN.into()) as $type)
        };
    }
    Ok(match watermark {
        Int8(n) => Int8(back!(n, i8)),
        Int16(n) => Int16(back!(n, i16)),
        Int32(n) => Int32(back!(n, i32)),
        Int64(n) => Int64(back!(n, i64)),
        UInt8(n) => UInt8(back!(n, u8)),
        UInt16(n) => UInt16(back!(n, u16)),
        UInt32(n) => UInt32(back!(n, u32)),
        UInt64(n) => UInt64(back!(n, u64)),
        other => return Err(does_not_fit(model, &other.data_type())),
    })
}

/// Fails on the first build already if `late` can't be taken from `updated_at`.
pub(super) fn check(model: &Model, select: &DataFrame, updated_at: &str) -> Result<()> {
    let field = select.schema().field_with_unqualified_name(updated_at)?;
    let data_type = field.data_type();
    match model.late {
        None => Ok(()),
        Some(Late::Days(_)) if is_time(data_type) => Ok(()),
        Some(Late::Number(_)) if data_type.is_integer() => Ok(()),
        Some(_) => Err(does_not_fit(model, data_type)),
    }
}

fn is_time(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Timestamp(..) | DataType::Date32 | DataType::Date64
    )
}

fn does_not_fit(model: &Model, data_type: &DataType) -> anyhow::Error {
    let needed = match data_type {
        time if is_time(time) => "which needs days, such as \"7 days\"",
        number if number.is_integer() => "which needs a number without a unit, such as 1000",
        _ => "not a timestamp, a date or a whole number",
    };
    anyhow::anyhow!(
        "model '{}' sets late, but its updated_at is {}, {needed}",
        model.name,
        type_name(data_type)
    )
}

/// The rows of `latest`, one for each key, without those that `old` has a newer one of.
pub(super) fn not_older(
    model: &Model,
    latest: DataFrame,
    old: &DataFrame,
    updated_at: &str,
) -> Result<DataFrame> {
    if model.late.is_none() {
        return Ok(latest);
    }
    if let Some(field) = (latest.schema().fields().iter()).find(|f| f.name().starts_with(OWN)) {
        bail!(
            "model '{}' has a column named '{}', and late uses names like it",
            model.name,
            field.name()
        );
    }
    not_beaten(model, latest, old, updated_at)
}

/// The rows of `latest`, the newest of each key, without those whose key `than` has a newer row
/// of. A NULL time is older than any other, and a NULL key has no other row.
pub(super) fn not_beaten(
    model: &Model,
    latest: DataFrame,
    than: &DataFrame,
    updated_at: &str,
) -> Result<DataFrame> {
    let own = |i: usize| format!("{OWN}{i}");
    let keys: Vec<&str> = model.unique_key.iter().map(String::as_str).collect();
    let own_keys: Vec<String> = (0..keys.len()).map(own).collect();
    let own_keys: Vec<&str> = own_keys.iter().map(String::as_str).collect();
    let own_time = own(keys.len());
    let columns = keys.iter().zip(&own_keys);
    let mut columns: Vec<Expr> = columns.map(|(k, own)| ident(*k).alias(*own)).collect();
    columns.push(ident(updated_at).alias(&own_time));
    let has_time = ident(updated_at).is_not_null();
    let newer =
        (ident(updated_at).gt(ident(&own_time))).or(ident(&own_time).is_null().and(has_time));
    // Their keys go into the join's hash table: they are fewer than the output's.
    let beaten = latest.clone().select(columns)?.join(
        than.clone(),
        JoinType::RightSemi,
        &own_keys,
        &keys,
        Some(newer),
    )?;
    let beaten = beaten.select_columns(&keys)?;
    Ok(beaten.join(latest, JoinType::RightAnti, &keys, &keys, None)?)
}
