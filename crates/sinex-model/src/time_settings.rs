//! Local hours and logical days in the operator's zone. `ts_orig` stays a UTC instant everywhere;
//! civil time is only for bucketing and rendering: hours, and logical days that
//! start at a configured local time (04:00 by default, one setting). Days
//! across a DST change are 23 or 25 hours long.
//!
//! A civil hour stops at an offset transition or a logical-day boundary.
//! Use instants for both ends so even part-hour folds have distinct keys.
use crate::Timestamp;
use jiff::civil::{Date, Time};
use jiff::tz::TimeZone;
use query_language::time::{DaySetting, TimeRange};

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum TimeSettingsError {
    #[error("unknown time zone {0}")]
    UnknownZone(String),
    #[error("day start {0:02}:{1:02} is not a time of day")]
    BadDayStart(u8, u8),
    #[error("{0:?} is not the start of a local hour")]
    NotHourStart(Timestamp),
    #[error("{0} is outside the supported time range")]
    OutOfRange(String),
}

/// The operator's zone and logical-day start.
#[derive(Clone, Debug)]
pub struct TimeSettings(pub DaySetting);

/// The half-open portion of a local hour containing `at`. Intersect the
/// hour at its actual offset with the offset's lifetime and the logical
/// day. Resolving a floored wall time could jump into the other occurrence.
pub fn hour(day: &DaySetting, at: jiff::Timestamp) -> Result<TimeRange, TimeSettingsError> {
    const HOUR: i128 = 3_600_000_000_000;
    let zone = day.zone();
    let bounds = day
        .logical_day(at)
        .and_then(|date| day.day(date))
        .map_err(|e| TimeSettingsError::OutOfRange(e.to_string()))?;
    let offset = i128::from(zone.to_offset(at).seconds()) * 1_000_000_000;
    let ns = at.as_nanosecond();
    let floor = ns - (ns + offset).rem_euclid(HOUR);
    let mut start = floor.max(bounds.start.as_nanosecond());
    let mut end = (floor + HOUR).min(bounds.end.as_nanosecond());
    // preceding() is exclusive. Include a transition at the exact input.
    if let Ok(after) = at.checked_add(jiff::SignedDuration::from_nanos(1))
        && let Some(previous) = zone.preceding(after).next()
    {
        start = start.max(previous.timestamp().as_nanosecond());
    }
    if let Some(next) = zone.following(at).next() {
        end = end.min(next.timestamp().as_nanosecond());
    }
    let instant = |ns| {
        jiff::Timestamp::from_nanosecond(ns)
            .map_err(|e| TimeSettingsError::OutOfRange(e.to_string()))
    };
    Ok(TimeRange {
        start: instant(start)?,
        end: instant(end)?,
    })
}

impl TimeSettings {
    pub fn new(
        zone: &str,
        day_start_hour: u8,
        day_start_minute: u8,
    ) -> Result<Self, TimeSettingsError> {
        // Report the configured zone and clock fields, independent of the
        // timezone database and the numeric conversion that rejected them.
        let Ok(tz) = TimeZone::get(zone) else {
            return Err(TimeSettingsError::UnknownZone(zone.to_owned()));
        };
        let bad_start = || TimeSettingsError::BadDayStart(day_start_hour, day_start_minute);
        let (Ok(hour), Ok(minute)) = (i8::try_from(day_start_hour), i8::try_from(day_start_minute))
        else {
            return Err(bad_start());
        };
        let Ok(day_starts_at) = Time::new(hour, minute, 0, 0) else {
            return Err(bad_start());
        };
        Self::from_parts(tz, day_starts_at)
    }

    pub fn from_parts(zone: TimeZone, start: Time) -> Result<Self, TimeSettingsError> {
        DaySetting::new(zone, start)
            .map(Self)
            .map_err(|e| TimeSettingsError::UnknownZone(e.to_string()))
    }

    pub fn zone_name(&self) -> &str {
        self.0.zone_name()
    }

    /// The local day start and zone, including any configured seconds.
    pub fn label(&self) -> String {
        format!("{} {}", self.0.start(), self.zone_name())
    }

    fn instant(t: Timestamp) -> Result<jiff::Timestamp, TimeSettingsError> {
        jiff::Timestamp::from_nanosecond(t.unix_ns())
            .map_err(|e| TimeSettingsError::OutOfRange(format!("{t:?}: {e}")))
    }

    fn back(t: jiff::Timestamp) -> Result<Timestamp, TimeSettingsError> {
        Timestamp::from_unix_ns(t.as_nanosecond())
            .map_err(|e| TimeSettingsError::OutOfRange(format!("{t}: {e}")))
    }

    pub fn hour_start(&self, t: Timestamp) -> Result<Timestamp, TimeSettingsError> {
        Self::back(hour(&self.0, Self::instant(t)?)?.start)
    }

    /// Only a canonical hour key has an end. A key from an earlier setting
    /// that now falls inside a bucket must retire its outputs.
    pub fn hour_end(&self, start: Timestamp) -> Result<Timestamp, TimeSettingsError> {
        let at = Self::instant(start)?;
        let period = hour(&self.0, at)?;
        if period.start != at {
            return Err(TimeSettingsError::NotHourStart(start));
        }
        Self::back(period.end)
    }

    pub fn day(&self, t: Timestamp) -> Result<Date, TimeSettingsError> {
        self.0
            .logical_day(Self::instant(t)?)
            .map_err(|error| TimeSettingsError::OutOfRange(error.to_string()))
    }
    pub fn day_span(
        &self,
        first: Date,
        last: Date,
    ) -> Result<crate::span::Span, TimeSettingsError> {
        let micros =
            |t: Timestamp| i64::try_from(t.unix_ns() / 1000).expect("timestamps fit microseconds");
        Ok(crate::span::Span::new(
            micros(self.day_start(first)?),
            micros(self.day_end(last)?),
        ))
    }

    pub fn day_start(&self, day: Date) -> Result<Timestamp, TimeSettingsError> {
        Self::back(
            self.0
                .start_of(day)
                .map_err(|error| TimeSettingsError::OutOfRange(error.to_string()))?,
        )
    }
    pub fn day_end(&self, day: Date) -> Result<Timestamp, TimeSettingsError> {
        Self::back(
            self.0
                .day(day)
                .map_err(|error| TimeSettingsError::OutOfRange(error.to_string()))?
                .end,
        )
    }
}

#[cfg(test)]
mod tests;
