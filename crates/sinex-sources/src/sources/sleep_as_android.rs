//! Sleep as Android export (`sleep-as-android.csv`), on `ExportArchive`. Each
//! session is a header row starting `Id,` and a data row; the first 15 columns
//! are fixed and the rest are the session's own (`Event` markers such as
//! `DEEP_START-<ms>` and `HR-<ms>-<bpm>`, or actigraphy samples headed by a
//! time of day).
//!
//! `Id` is the session start in epoch milliseconds; `From` and `To` are naive
//! local times. The `Tz` column is unreliable (IANA names beside POSIX-inverted
//! `GMT-02:00`), so the start's offset is derived from `From` and `Id`, rounded
//! to a quarter hour, and recorded. `To` is read in the `Tz` zone when that is
//! an IANA zone agreeing with the start's offset, so a night across a clock
//! change ends at its own offset; otherwise nothing tells
//! a later offset apart, and `To` is read at the start's offset. `-1` in
//! `Snore`, `Noise`, `Cycles` and `DeepSleep` means absent.
//!
//! A session row can be followed by a row whose first 13 cells are empty: the
//! session's sound-level (noise) samples, not aligned to the header's times.
//! It becomes a `sleep-noise` record of the session before it.
use crate::sources::fields;
use serde_json::{Map, Value, json};
use sinex_model::Class;
use sinex_model::Timestamp;
use sinex_model::event_types::health::HealthRecord;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::{ExportArchive, Framing, PART_BYTES};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Framer, Parser, RecordError, RecordResult};
use std::path::PathBuf;

pub const SPEC: SourceSpec = SourceSpec {
    name: "health.sleep-as-android",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "sleep sessions and their phases",
    parser: "sleep-as-android",
    parser_version: 5,
    event_types: &["health.record"],
    framer: Framer::export(frame, Framing::Csv),
    ..SourceSpec::of_class(Class::Guarded)
};

pub struct SleepParser;

/// The header row of the current session, and the last session read under it
/// (its ID and span), which a following noise row belongs to.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Carry {
    header: Vec<String>,
    session: Option<(i64, Timestamp, Option<Timestamp>, i32)>,
}

impl Parser for SleepParser {
    type Record<'a> = &'a [u8];
    type Carry = Carry;
    type Payload = HealthRecord;

    fn parse(
        &self,
        record: &&[u8],
        carry: &Carry,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<(Vec<HealthRecord>, Carry), RecordError> {
        let cells = fields::csv_cells(record)?;
        if cells.first().map(String::as_str) == Some("Id") {
            return Ok((
                vec![],
                Carry {
                    header: cells,
                    session: None,
                },
            ));
        }
        if cells.len() > 13 && cells[..13].iter().all(|c| c.trim().is_empty()) {
            return noise(&cells, carry);
        }
        let header = &carry.header;
        if header.len() < 15 {
            return Err(RecordError::new("a session row before its header row"));
        }
        let cell = |i: usize| cells.get(i).map(|c| c.trim()).unwrap_or("");
        let id_ms: i64 = cell(0)
            .parse()
            .record_with(|| format!("Id {:?} is not epoch milliseconds", cell(0)))?;
        let start = fields::from_unix_ms(id_ms)?;
        let from = naive(cell(2))?;
        // The local start written in From, read as if UTC, minus the true
        // start: the offset, rounded to a quarter hour.
        let quarter = 15 * 60;
        let diff = from.unix_ns() / 1_000_000_000 - i128::from(id_ms / 1000);
        let offset_secs = ((diff as f64) / f64::from(quarter)).round() as i64 * i64::from(quarter);
        let end = if cell(3).is_empty() {
            None
        } else {
            Some(end_at(naive(cell(3))?, cell(1), start, offset_secs)?)
        };
        let mut values = Map::new();
        values.insert("tz_column".into(), json!(cell(1)));

        values.insert("scheduled".into(), json!(cell(4)));
        let num = |s: &str| s.parse::<f64>().ok();
        let present = |s: &str| num(s).filter(|v| *v >= 0.0);
        values.insert("hours".into(), json!(num(cell(5))));
        values.insert("rating".into(), json!(num(cell(6))));
        values.insert("comment".into(), json!(cell(7).trim()));
        values.insert("framerate".into(), json!(num(cell(8))));
        values.insert("snore".into(), json!(present(cell(9))));
        values.insert("noise".into(), json!(present(cell(10))));
        values.insert("cycles".into(), json!(present(cell(11))));
        values.insert("deep_sleep".into(), json!(present(cell(12))));
        values.insert("len_adjust".into(), json!(num(cell(13))));
        values.insert(
            "geo".into(),
            json!(Some(cell(14)).filter(|g| !g.is_empty())),
        );
        let mut events = Vec::new();
        let mut actigraphy = Vec::new();
        for (i, raw) in cells.iter().enumerate().skip(15) {
            let raw = raw.trim();
            if raw.is_empty() {
                continue;
            }
            match header.get(i).map(String::as_str) {
                Some("Event") => events.push(event(raw)?),
                label => actigraphy.push(json!([label, num(raw)])),
            }
        }
        if !actigraphy.is_empty() {
            values.insert("actigraphy".into(), Value::Array(actigraphy));
        }
        Ok((
            vec![
                HealthRecord::new(
                    "sleep-as-android".into(),
                    "sleep".into(),
                    id_ms.to_string(),
                    Some(start),
                    end,
                    Some((offset_secs / 60) as i32),
                    values,
                    events,
                )
                .record("invalid health record")?,
            ],
            Carry {
                header: header.clone(),
                session: Some((id_ms, start, end, (offset_secs / 60) as i32)),
            },
        ))
    }
}

/// The noise samples row after a session.
fn noise(cells: &[String], carry: &Carry) -> Result<(Vec<HealthRecord>, Carry), RecordError> {
    let (id_ms, start, end, offset) = carry
        .session
        .record("a noise row without a session before it")?;
    let samples: Vec<Value> = cells[13..]
        .iter()
        .map(|c| c.trim())
        .filter(|c| !c.is_empty())
        .map(|c| {
            c.parse::<f64>()
                .map(|v| json!(v))
                .record_with(|| format!("noise sample {c:?} is not a number"))
        })
        .collect::<Result<_, _>>()?;
    let mut values = Map::new();
    values.insert("noise".into(), Value::Array(samples));
    Ok((
        vec![
            HealthRecord::new(
                "sleep-as-android".into(),
                "sleep-noise".into(),
                format!("{id_ms}:noise"),
                Some(start),
                end,
                Some(offset),
                values,
                vec![],
            )
            .record("invalid health record")?,
        ],
        Carry {
            header: carry.header.clone(),
            session: None,
        },
    ))
}

/// The instant `To` names. `to` is the local time
/// read as if UTC. The `Tz` zone reads it when it is an IANA zone with the
/// start's offset at the start; a time the zone repeats is its first
/// occurrence not before the start, and one it skips moves forward.
fn end_at(
    to: Timestamp,
    tz: &str,
    start: Timestamp,
    start_offset: i64,
) -> Result<Timestamp, RecordError> {
    let fixed = || {
        Timestamp::from_unix_ns(to.unix_ns() - i128::from(start_offset) * 1_000_000_000)
            .record("To out of range")
    };
    let Ok(zone) = jiff::tz::TimeZone::get(tz.trim()) else {
        return fixed();
    };
    let instant = |t: Timestamp| jiff::Timestamp::from_nanosecond(t.unix_ns()).ok();
    let (Some(start_at), Some(civil)) = (instant(start), instant(to)) else {
        return fixed();
    };
    if i64::from(zone.to_offset(start_at).seconds()) != start_offset {
        return fixed();
    }
    let civil = civil.to_zoned(jiff::tz::TimeZone::UTC).datetime();
    let ambiguous = zone.to_ambiguous_timestamp(civil);
    let chosen = match ambiguous.offset() {
        jiff::tz::AmbiguousOffset::Fold { before, after } => [before, after]
            .into_iter()
            .filter_map(|o| o.to_timestamp(civil).ok())
            .find(|t| *t >= start_at)
            .map_or_else(|| ambiguous.compatible(), Ok),
        _ => ambiguous.compatible(),
    }
    .record_with(|| format!("To {civil} in {tz}"))?;
    Timestamp::from_unix_ns(chosen.as_nanosecond()).record("To out of range")
}

/// `D. M. YYYY HH:MM[:SS]` read as if it were UTC.
fn naive(raw: &str) -> Result<Timestamp, RecordError> {
    let bad = || format!("invalid local time {raw:?}");
    let (date, clock) = raw.rsplit_once(' ').record_with(bad)?;
    let mut d = date.split('.').map(|p| p.trim().parse::<i32>());
    let (Some(Ok(day)), Some(Ok(month)), Some(Ok(year))) = (d.next(), d.next(), d.next()) else {
        return Err(RecordError::new(bad()));
    };
    let mut c = clock.split(':').map(str::parse::<u8>);
    let (Some(Ok(h)), Some(Ok(m))) = (c.next(), c.next()) else {
        return Err(RecordError::new(bad()));
    };
    let s = match (c.next(), c.next()) {
        (None, _) => 0,
        (Some(Ok(s)), None) => s,
        _ => return Err(RecordError::new(bad())),
    };
    let month = u8::try_from(month)
        .ok()
        .and_then(|m| time::Month::try_from(m).ok())
        .record_with(bad)?;
    let day = u8::try_from(day).record_with(bad)?;
    let date = time::Date::from_calendar_date(year, month, day).record_with(bad)?;
    let time = time::Time::from_hms(h, m, s).record_with(bad)?;
    Ok(Timestamp(
        time::PrimitiveDateTime::new(date, time).assume_utc(),
    ))
}

/// `LIGHT_START-1759646940000` or `HR-1759647300000-88.0`.
fn event(raw: &str) -> Result<Value, RecordError> {
    let mut parts = raw.splitn(3, '-');
    let kind = parts.next().unwrap_or_default();
    let ms: i64 = parts
        .next()
        .and_then(|m| m.parse().ok())
        .record_with(|| format!("event {raw:?} has no time"))?;
    let at = fields::from_unix_ms(ms)?;
    let value = parts.next().and_then(|v| v.parse::<f64>().ok());
    Ok(json!({"kind": kind, "at": at, "value": value}))
}

pub fn frame(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::Csv.frame(bytes, true)
}

pub fn driver(path: PathBuf, host: String) -> ExportArchive {
    ExportArchive {
        path,
        host,
        select: |m| m.ends_with(".csv"),
        framing: Framing::Csv,
        part_bytes: PART_BYTES,
    }
}

super::input_format! {
    /// `stage --parser sleep-as-android PATH`: each Sleep as Android export in PATH.
    pub FORMAT = "sleep-as-android" {
    specs: [SPEC],
    parser: |_b| SleepParser,
    discovery: DiscoverySpec::system(&[Location::new("input", "sleep-as-android")]),
    plan: per_file,
    reader: shared(driver),
} }

#[cfg(test)]
mod tests;
