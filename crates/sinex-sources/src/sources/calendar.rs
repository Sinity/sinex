//! Calendars (RFC 5545 `.ics`), on `ExportArchive`: a Google Takeout
//! `Calendar/*.ics` member or any `.ics` export. One record per `VEVENT`, so
//! each event has its own record location. The calendar is named by its file.
//!
//! Times keep their meaning: a `TZID` is read in that zone, a trailing `Z` is
//! UTC, a time with neither is floating and read in the configured zone (the
//! event records which), and a date is a whole day. `DTSTAMP` is when the
//! export was written, so it is left out of the event and of the record hash,
//! or every export would revise every event.
//!
//! A repeating event keeps its rule (`RRULE`) and its `EXDATE` and `RDATE`
//! values as written, and also the starts they name, each read in its own
//! zone, as is the start a changed instance's `RECURRENCE-ID` names; the
//! `calendar.instances` derivation expands the series from those.
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::Timestamp;
use sinex_model::event_types::account::CalendarEvent;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::{ExportArchive, Framing, PART_BYTES};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{
    Framer, RecordContext, RecordError, RecordResult, RecordShape, Stateless, StatelessParser,
    binding,
};
use std::path::PathBuf;

pub const SPEC: SourceSpec = SourceSpec {
    name: "calendar.export",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "planned events beside what happened",
    parser: "icalendar",
    parser_version: 4,
    event_types: &["calendar.event"],
    framer: Framer::export(frame, Framing::Delimited(EVENT)),
    ..SourceSpec::of_class(Class::Guarded)
};

const EVENT: &[u8] = b"BEGIN:VEVENT";

/// One `VEVENT`: its properties in order, lines unfolded.
#[derive(Clone, Debug, PartialEq)]
pub struct VEvent {
    pub props: Vec<Prop>,
    revision: blake3::Hash,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Prop {
    pub name: String,
    pub params: Vec<(String, String)>,
    pub value: String,
}

impl Prop {
    fn param(&self, name: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

impl<'a> RecordShape<'a> for VEvent {
    fn decode(raw: &'a [u8]) -> Result<Self, RecordError> {
        let text = std::str::from_utf8(raw).record("calendar is not UTF-8")?;
        let mut props = Vec::new();
        let mut inside = false;
        let mut depth = 0usize;
        let lines = unfold(text);
        // The complete frame contributes, even lines outside VEVENT and
        // nested components that do not become properties of this event.
        let mut revision = blake3::Hasher::new();
        for line in &lines {
            if !line.starts_with("DTSTAMP") {
                revision.update(line.as_bytes());
                revision.update(b"\n");
            }
        }
        for line in lines {
            let Some(prop) = prop(&line) else { continue };
            match (prop.name.as_str(), prop.value.as_str()) {
                ("BEGIN", "VEVENT") if !inside => inside = true,
                ("END", "VEVENT") if inside && depth == 0 => break,
                // A nested component (a `VALARM`) is not the event's own.
                ("BEGIN", _) if inside => depth += 1,
                ("END", _) if inside && depth > 0 => depth -= 1,
                _ if inside && depth == 0 => props.push(prop),
                _ => {}
            }
        }
        if !inside {
            return Err(RecordError::new("no VEVENT in the record"));
        }
        Ok(VEvent {
            props,
            revision: revision.finalize(),
        })
    }

    fn revision(self, _bytes: blake3::Hash, _volatile: &[&str]) -> blake3::Hash {
        self.revision
    }
}

/// Logical lines: a line starting with a space or tab continues the one
/// before it.
fn unfold(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for raw in text.split('\n') {
        let raw = raw.strip_suffix('\r').unwrap_or(raw);
        match raw.strip_prefix([' ', '\t']) {
            Some(cont) if !out.is_empty() => out.last_mut().expect("checked").push_str(cont),
            _ => out.push(raw.to_owned()),
        }
    }
    out
}

/// `NAME;PARAM=value;PARAM="quoted":value`.
fn prop(line: &str) -> Option<Prop> {
    let mut in_quotes = false;
    let colon = line.char_indices().find_map(|(i, c)| match c {
        '"' => {
            in_quotes = !in_quotes;
            None
        }
        ':' if !in_quotes => Some(i),
        _ => None,
    })?;
    let (head, value) = (&line[..colon], &line[colon + 1..]);
    let mut parts = head.split(';');
    let name = parts.next()?.trim().to_ascii_uppercase();
    if name.is_empty() {
        return None;
    }
    let params = parts
        .filter_map(|p| {
            let (k, v) = p.split_once('=')?;
            Some((k.to_ascii_uppercase(), v.trim_matches('"').to_owned()))
        })
        .collect();
    Some(Prop {
        name,
        params,
        value: value.to_owned(),
    })
}

/// Text values escape `\n`, `\,`, `\;` and `\\`.
fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('n' | 'N') => out.push('\n'),
                Some(other) => out.push(other),
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

pub struct CalendarParser {
    /// The zone floating times and whole days are read in.
    pub zone: jiff::tz::TimeZone,
}

/// A date-time property read as an instant: `(instant, zone label, whole day)`.
type Moment = (Timestamp, String, bool);

impl CalendarParser {
    fn moment(&self, prop: &Prop) -> Result<Moment, RecordError> {
        self.value(prop, prop.value.trim())
    }

    /// One date or date-time value of `prop`, read with its `VALUE` and
    /// `TZID` parameters.
    fn value(&self, prop: &Prop, raw: &str) -> Result<Moment, RecordError> {
        let (civil, zone, label, date_only) = self.local(prop, raw)?;
        let at = instant(civil, &zone).record_with(|| format!("{}: {raw:?}", prop.name))?;
        Ok((at, label, date_only))
    }

    /// The civil time, zone, zone label and whole-day flag of one value.
    fn local(
        &self,
        prop: &Prop,
        raw: &str,
    ) -> Result<(jiff::civil::DateTime, jiff::tz::TimeZone, String, bool), RecordError> {
        let date_only =
            prop.param("VALUE") == Some("DATE") || (raw.len() == 8 && !raw.contains('T'));
        let (civil, zone, label) = if date_only {
            let d: jiff::civil::Date = jiff::civil::Date::strptime("%Y%m%d", raw)
                .record_with(|| format!("{}: invalid date {raw:?}", prop.name))?;
            (
                d.to_datetime(jiff::civil::Time::midnight()),
                self.zone.clone(),
                "date".to_owned(),
            )
        } else {
            let (body, utc) = match raw.strip_suffix('Z') {
                Some(b) => (b, true),
                None => (raw, false),
            };
            let dt = jiff::civil::DateTime::strptime("%Y%m%dT%H%M%S", body)
                .record_with(|| format!("{}: invalid date-time {raw:?}", prop.name))?;
            if utc {
                (dt, jiff::tz::TimeZone::UTC, "UTC".to_owned())
            } else if let Some(tzid) = prop.param("TZID") {
                let tz = jiff::tz::TimeZone::get(tzid)
                    .record_with(|| format!("{}: unknown TZID {tzid:?}", prop.name))?;
                (dt, tz, tzid.to_owned())
            } else {
                (dt, self.zone.clone(), "floating".to_owned())
            }
        };
        Ok((civil, zone, label, date_only))
    }

    /// `DTSTART` plus an RFC 5545 duration (`PT1H30M`, `P1D`, `P2W`). Weeks
    /// and days are calendar days in the start's zone, so a one-day event
    /// ends at the same clock time the next day across a clock change; hours,
    /// minutes and seconds are elapsed time after that (RFC 5545, 3.3.6).
    fn after(&self, start: &Prop, raw: &str) -> Result<Timestamp, RecordError> {
        let bad = || format!("invalid DURATION {raw:?}");
        let (civil, zone, _, _) = self.local(start, start.value.trim())?;
        let (days, seconds) = duration(raw)?;
        let day = civil
            .checked_add(jiff::Span::new().try_days(days).record_with(bad)?)
            .record_with(bad)?;
        let elapsed = i128::from(seconds) * 1_000_000_000;
        Timestamp::from_unix_ns(instant(day, &zone).record_with(bad)?.unix_ns() + elapsed)
            .record_with(bad)
    }

    /// Every start a list property (`EXDATE`, `RDATE`) names: each property
    /// holds comma-separated values; an `RDATE` period (`start/end`) counts
    /// by its start.
    fn starts<'a>(
        &self,
        props: impl Iterator<Item = &'a Prop>,
    ) -> Result<Vec<Timestamp>, RecordError> {
        let mut out = Vec::new();
        for prop in props {
            for raw in prop
                .value
                .split(',')
                .map(str::trim)
                .filter(|v| !v.is_empty())
            {
                let start = raw.split_once('/').map_or(raw, |(start, _)| start);
                out.push(self.value(prop, start)?.0);
            }
        }
        out.sort_unstable();
        out.dedup();
        Ok(out)
    }

    /// A timestamp property, or `None` for Google's year-1 placeholder.
    fn stamp(&self, prop: Option<&Prop>) -> Result<Option<Timestamp>, RecordError> {
        match prop {
            Some(p) if p.value.starts_with("0001") || p.value.starts_with("0000") => Ok(None),
            Some(p) => self.moment(p).map(|(t, _, _)| Some(t)),
            None => Ok(None),
        }
    }
}

/// Properties read into fields; the rest go to `extra`, as written.
const KNOWN: &[&str] = &[
    "UID",
    "RECURRENCE-ID",
    "SUMMARY",
    "DESCRIPTION",
    "LOCATION",
    "DTSTART",
    "DTEND",
    "DURATION",
    "STATUS",
    "RRULE",
    "EXDATE",
    "RDATE",
    "ORGANIZER",
    "ATTENDEE",
    "CREATED",
    "LAST-MODIFIED",
    "SEQUENCE",
    "DTSTAMP",
];

impl StatelessParser for CalendarParser {
    type Record<'a> = VEvent;
    type Payload = CalendarEvent;

    fn parse(
        &self,
        ev: &VEvent,
        context: &RecordContext<'_>,
    ) -> Result<Vec<CalendarEvent>, RecordError> {
        let calendar = context
            .path()
            .map(|p| {
                let name = p.rsplit('/').next().unwrap_or(p);
                name.strip_suffix(".ics").unwrap_or(name).to_owned()
            })
            .unwrap_or_else(|| "calendar".into());
        let get = |name: &str| ev.props.iter().find(|p| p.name == name);
        let all = |name: &'static str| ev.props.iter().filter(move |p| p.name == name);
        let text = |name: &str| {
            get(name)
                .map(|p| unescape(&p.value))
                .filter(|v| !v.is_empty())
        };
        let uid = text("UID").record("VEVENT without a UID")?;
        let start = get("DTSTART").map(|p| self.moment(p)).transpose()?;
        let end = match (get("DTEND"), get("DURATION"), get("DTSTART")) {
            (Some(p), _, _) => Some(self.moment(p)?.0),
            (None, Some(d), Some(s)) => Some(self.after(s, d.value.trim())?),
            _ => None,
        };
        let status = text("STATUS");
        let last_modified = self.stamp(get("LAST-MODIFIED"))?;
        let mut extra = Map::new();
        for p in ev
            .props
            .iter()
            .filter(|p| !KNOWN.contains(&p.name.as_str()))
        {
            let entry = extra
                .entry(p.name.clone())
                .or_insert_with(|| Value::Array(vec![]));
            if let Value::Array(a) = entry {
                a.push(Value::String(p.value.clone()));
            }
        }
        Ok(vec![CalendarEvent {
            calendar,
            uid,
            recurrence_id: get("RECURRENCE-ID").map(|p| p.value.clone()),
            summary: text("SUMMARY"),
            description: text("DESCRIPTION"),
            location: text("LOCATION"),
            start: start.as_ref().map(|(t, _, _)| *t),
            end,
            all_day: start.as_ref().is_some_and(|(_, _, d)| *d),
            zone: start.map_or_else(|| "unknown".into(), |(_, z, _)| z),
            cancelled: status.as_deref() == Some("CANCELLED"),
            // The export gives no time of cancellation; `LAST-MODIFIED` is
            // its own field.
            cancelled_at: None,
            local_zone: self.zone.iana_name().map(str::to_owned),
            status,
            rrule: get("RRULE").map(|p| p.value.clone()),
            exdates: all("EXDATE").map(|p| p.value.clone()).collect(),
            recurrence_start: get("RECURRENCE-ID")
                .map(|p| self.moment(p))
                .transpose()?
                .map(|(t, _, _)| t),
            excluded_starts: self.starts(all("EXDATE"))?,
            added_starts: self.starts(all("RDATE"))?,
            organizer: get("ORGANIZER").map(|p| p.value.clone()),
            attendees: all("ATTENDEE").map(|p| p.value.clone()).collect(),
            created_at: self.stamp(get("CREATED"))?,
            last_modified,
            sequence: get("SEQUENCE").and_then(|p| p.value.trim().parse().ok()),
            extra,
        }])
    }
}

/// The instant a civil time names in `zone`. RFC 5545 resolves a time the
/// zone repeats to its first occurrence and a skipped time with the offset
/// before the gap, which is jiff's compatible choice.
fn instant(civil: jiff::civil::DateTime, zone: &jiff::tz::TimeZone) -> Result<Timestamp, String> {
    let zoned = zone
        .to_ambiguous_zoned(civil)
        .compatible()
        .map_err(|e| e.to_string())?;
    Timestamp::from_unix_ns(zoned.timestamp().as_nanosecond())
        .map_err(|e| format!("out of range: {e}"))
}

/// An RFC 5545 duration as signed whole days (weeks included) and signed
/// seconds of the time part.
fn duration(raw: &str) -> Result<(i64, i64), RecordError> {
    let bad = || format!("invalid DURATION {raw:?}");
    let (sign, body) = match raw.strip_prefix('-') {
        Some(b) => (-1, b),
        None => (1, raw.strip_prefix('+').unwrap_or(raw)),
    };
    let body = body.strip_prefix('P').record_with(bad)?;
    let (mut days, mut seconds): (i64, i64) = (0, 0);
    let mut number = String::new();
    for c in body.chars() {
        match c {
            '0'..='9' => number.push(c),
            'T' => {}
            unit => {
                let n: i64 = number.parse().record_with(bad)?;
                number.clear();
                let (part, scale) = match unit {
                    'W' => (&mut days, 7),
                    'D' => (&mut days, 1),
                    'H' => (&mut seconds, 3_600),
                    'M' => (&mut seconds, 60),
                    'S' => (&mut seconds, 1),
                    _ => return Err(RecordError::new(bad())),
                };
                *part = n
                    .checked_mul(scale)
                    .and_then(|n| part.checked_add(n))
                    .record_with(bad)?;
            }
        }
    }
    if !number.is_empty() {
        return Err(RecordError::new(bad()));
    }
    Ok((sign * days, sign * seconds))
}

pub fn frame(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::Delimited(EVENT).frame(bytes, true)
}

pub fn select(member: &str) -> bool {
    member.ends_with(".ics")
}

pub fn driver(path: PathBuf, host: String) -> ExportArchive {
    ExportArchive {
        path,
        host,
        select,
        framing: Framing::Delimited(EVENT),
        part_bytes: PART_BYTES,
    }
}

super::input_format! {
    /// `stage --parser calendar PATH`: each calendar export in PATH. Floating times are
    /// read in the binding's zone, recorded when it is planned.
    pub FORMAT = "calendar" {
    specs: [SPEC],
    parser: |b| {
        Stateless(CalendarParser {
            zone: b.settings.zone()?,
        })
    },
    discovery: DiscoverySpec::system(&[
        Location::new("input", "calendar"),
        Location::new("input", "takeout"),
    ]),
    plan: |input, settings| {
        Ok(binding::per_file(
            &SPEC,
            input,
            &settings.clone().with_zone()?,
            false,
            binding::any,
        ))
    },
    reader: shared(driver),
} }

#[cfg(test)]
mod tests;
