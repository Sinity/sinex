//! Reading typed fields out of a JSON record, with errors that name the field.
use serde_json::{Map, Value};
use sinex_model::Timestamp;
use sinex_model::json::JsonExt;
use sinex_source_core::RecordError;
use sinex_source_core::RecordResult;

/// Text, or `None` for a missing field, null or an empty string.
pub(crate) fn optional_text(row: &Map<String, Value>, name: &str) -> Option<String> {
    row.str(name).filter(|s| !s.is_empty()).map(str::to_owned)
}

/// The fields not in `known`, kept by name.
pub(crate) fn extra(row: &Map<String, Value>, known: &[&str]) -> Map<String, Value> {
    extra_columns(row, known, &[])
}

/// Preserve unrecognised columns, excluding the table's required columns
/// and extra fields supplied by a join, the driver or optional extensions.
pub(crate) fn extra_columns(
    row: &Map<String, Value>,
    required: &[&str],
    other: &[&str],
) -> Map<String, Value> {
    row.iter()
        .filter(|(k, _)| !required.contains(&k.as_str()) && !other.contains(&k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

pub(crate) fn rfc3339(raw: &str) -> Result<Timestamp, RecordError> {
    query_language::time::rfc3339(&Value::String(raw.into()))
        .and_then(|v| Timestamp::from_unix_ns(v.at.as_nanosecond()).ok())
        .record_with(|| format!("invalid time {raw:?}"))
}

/// The instant a civil time written in `zone` names, or `None` when the
/// zone repeats that time (the hour a clock is set back): the text does not
/// say which of the two it was, so it stays unknown. A time skipped when the
/// clock goes forward is read with the offset before the change, as the
/// writer's clock still had it.
pub(crate) fn local_instant(
    zone: &jiff::tz::TimeZone,
    civil: jiff::civil::DateTime,
) -> Result<Option<Timestamp>, RecordError> {
    let ambiguous = zone.to_ambiguous_timestamp(civil);
    if matches!(ambiguous.offset(), jiff::tz::AmbiguousOffset::Fold { .. }) {
        return Ok(None);
    }
    let at = ambiguous
        .compatible()
        .record_with(|| format!("time {civil} in {zone:?}"))?;
    Timestamp::from_unix_ns(at.as_nanosecond())
        .map(Some)
        .record_with(|| format!("time {civil} is out of range"))
}

/// The first instant of a civil day in `zone` (`YYYY/MM/DD` or
/// `YYYY-MM-DD`), or `None` if the cell is empty. A day names a local
/// period, not midnight UTC.
pub(crate) fn day(
    raw: &str,
    zone: &jiff::tz::TimeZone,
) -> Result<Option<sinex_model::TsOrig>, RecordError> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    let mut parts = raw.split(['/', '-']).map(str::parse::<i16>);
    let (Some(Ok(y)), Some(Ok(m)), Some(Ok(d)), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(RecordError::new(format!("invalid date {raw:?}")));
    };
    let date = jiff::civil::Date::new(
        y,
        i8::try_from(m).record_with(|| format!("invalid date {raw:?}"))?,
        i8::try_from(d).record_with(|| format!("invalid date {raw:?}"))?,
    )
    .record_with(|| format!("invalid date {raw:?}"))?;
    let start = zone
        .to_zoned(date.to_datetime(jiff::civil::Time::midnight()))
        .and_then(|z| z.start_of_day())
        .record_with(|| format!("date {raw:?} in {zone:?}"))?;
    Timestamp::from_unix_ns(start.timestamp().as_nanosecond())
        .map(|at| {
            Some(
                sinex_model::TsOrig::known(at, sinex_model::TimeQuality::Intrinsic)
                    .with_precision(query_language::time::Precision::Day),
            )
        })
        .record_with(|| format!("date {raw:?} is out of range"))
}

#[cfg(feature = "full")]
mod full;
#[cfg(feature = "full")]
pub(crate) use full::*;
