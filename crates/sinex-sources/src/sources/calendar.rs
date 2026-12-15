//! Calendars (RFC 5545 `.ics`), on `ExportArchive`: a Google Takeout
//! `Calendar/*.ics` member or any `.ics` export. One record per `VEVENT`, so
//! each event has its own record location; the first record also holds the
//! calendar's own lines before it (`X-WR-*`, `VTIMEZONE`), which the parser
//! carries to the file's later events.
//!
//! The calendar names itself: `X-WR-RELCALID` (a stable ID), else
//! `X-WR-CALNAME`. Only a calendar that names itself nowhere is named by its
//! file, so a dated export file (`personal-20260826.ics`) is still the same
//! calendar.
//!
//! Times keep their meaning: a `TZID` is read in that zone, a trailing `Z` is
//! UTC, a time with neither is floating and read in the configured zone (the
//! event records which), and a date is a whole day. A `TZID` that is not an
//! IANA name is read through the file's `VTIMEZONE` of that ID: its
//! `X-LIC-LOCATION` or embedded IANA name, else its one standard and at most
//! one daylight yearly rule. A zone none of these explains fails the record.
//! `DTSTAMP` is when the export was written, so it is left out of the event
//! and of the record hash, or every export would revise every event.
//!
//! A repeating event keeps its rule (`RRULE`) and its `EXDATE` and `RDATE`
//! values as written, and also the starts they name, each read in its own
//! zone, as is the start a changed instance's `RECURRENCE-ID` names; the
//! `calendar.instances` derivation expands the series from those.
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::Timestamp;
use sinex_model::event_types::account::CalendarEvent;
use sinex_model::json::JsonExt;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::{ExportArchive, Framing, PART_BYTES};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{
    Framer, Parser, RecordContext, RecordError, RecordResult, RecordShape, binding,
};
use std::collections::BTreeMap;
use std::path::PathBuf;

pub const SPEC: SourceSpec = SourceSpec {
    name: "calendar.export",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "planned events beside what happened",
    parser: "icalendar",
    parser_version: 5,
    event_types: &["calendar.event"],
    framer: Framer::export(frame, FRAMING),
    ..SourceSpec::of_class(Class::Guarded)
};

const EVENT: &[u8] = b"BEGIN:VEVENT";

/// Records start at each `BEGIN:VEVENT`, except that the first one starts at
/// the file's first byte, so the calendar's own lines are read with it.
const FRAMING: Framing = Framing::Custom {
    name: "icalendar-events",
    frame: frame_events,
};

/// One `VEVENT`: its properties in order, lines unfolded, and the calendar
/// lines around it in its record.
#[derive(Clone, Debug, PartialEq)]
pub struct VEvent {
    pub props: Vec<Prop>,
    /// `X-WR-*` properties of the calendar itself.
    pub calendar: Vec<Prop>,
    /// `VTIMEZONE` components in the record, outside the event.
    pub zones: Vec<VTimezone>,
    revision: blake3::Hash,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct VTimezone {
    pub props: Vec<Prop>,
    /// `STANDARD` and `DAYLIGHT` observances: the name and its properties.
    pub observances: Vec<(String, Vec<Prop>)>,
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
        let mut event = VEvent {
            props: Vec::new(),
            calendar: Vec::new(),
            zones: Vec::new(),
            revision: blake3::Hash::from_bytes([0; 32]),
        };
        // Open components, outermost first; the event's own depth once seen.
        let mut stack: Vec<String> = Vec::new();
        let mut event_depth = None;
        let mut seen_event = false;
        let mut zone: Option<VTimezone> = None;
        let mut observance: Option<(String, Vec<Prop>)> = None;
        for line in lines {
            let Some(prop) = prop(&line) else { continue };
            match prop.name.as_str() {
                "BEGIN" => {
                    let name = prop.value.trim().to_ascii_uppercase();
                    stack.push(name.clone());
                    match name.as_str() {
                        "VEVENT" if !seen_event => {
                            seen_event = true;
                            event_depth = Some(stack.len());
                        }
                        "VTIMEZONE" if event_depth.is_none() => zone = Some(VTimezone::default()),
                        "STANDARD" | "DAYLIGHT" if zone.is_some() => {
                            observance = Some((name, Vec::new()));
                        }
                        _ => {}
                    }
                }
                "END" => {
                    let name = prop.value.trim().to_ascii_uppercase();
                    if event_depth == Some(stack.len()) && name == "VEVENT" {
                        event_depth = None;
                    }
                    match name.as_str() {
                        "VTIMEZONE" => event.zones.extend(zone.take()),
                        "STANDARD" | "DAYLIGHT" => {
                            if let (Some(z), Some(o)) = (zone.as_mut(), observance.take()) {
                                z.observances.push(o);
                            }
                        }
                        _ => {}
                    }
                    stack.pop();
                }
                _ => {
                    if let Some(depth) = event_depth {
                        // A nested component (a `VALARM`) is not the event's own.
                        if stack.len() == depth {
                            event.props.push(prop);
                        }
                    } else if let Some((_, props)) = observance.as_mut() {
                        props.push(prop);
                    } else if let Some(z) = zone.as_mut() {
                        z.props.push(prop);
                    } else if prop.name.starts_with("X-WR-")
                        && stack.last().is_none_or(|c| c == "VCALENDAR")
                    {
                        event.calendar.push(prop);
                    }
                }
            }
        }
        if !seen_event {
            return Err(RecordError::new("no VEVENT in the record"));
        }
        event.revision = revision.finalize();
        Ok(event)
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

/// What a file's earlier records say about its later events: the member it
/// belongs to, the calendar's name for itself and its `VTIMEZONE` zones.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Carry {
    member: Option<(String, Option<u64>)>,
    calendar: Option<String>,
    calendar_name: Option<String>,
    zones: BTreeMap<String, ZoneRule>,
}

/// How a file's own `VTIMEZONE` is read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ZoneRule {
    /// The IANA zone it names.
    Iana(String),
    /// Its rules, as a POSIX TZ string.
    Posix(String),
    /// Why it could not be read.
    Unreadable(String),
}

impl ZoneRule {
    fn of(tzid: &str, zone: &VTimezone) -> Self {
        let iana = |name: &str| jiff::tz::TimeZone::get(name.trim()).is_ok();
        if let Some(location) = zone
            .props
            .iter()
            .find(|p| p.name == "X-LIC-LOCATION" && iana(&p.value))
        {
            return Self::Iana(location.value.trim().to_owned());
        }
        // A globally unique ID (`/mozilla.org/20050126_1/Europe/Warsaw`)
        // embeds the IANA name it was made from.
        if tzid.starts_with('/') {
            let parts: Vec<&str> = tzid.split('/').collect();
            for i in 1..parts.len() {
                let name = parts[i..].join("/");
                if iana(&name) {
                    return Self::Iana(name);
                }
            }
        }
        match posix(zone) {
            Ok(rule) if jiff::tz::TimeZone::posix(&rule).is_ok() => Self::Posix(rule),
            Ok(rule) => Self::Unreadable(format!("its rules make {rule:?}, not a valid zone")),
            Err(why) => Self::Unreadable(why),
        }
    }
}

/// A `VTIMEZONE` with one `STANDARD` observance and at most one `DAYLIGHT`
/// observance, each repeating yearly on a weekday of a month, as a POSIX TZ
/// string. A zone with a history of rules is not reduced to its latest one.
fn posix(zone: &VTimezone) -> Result<String, String> {
    let of = |kind: &str| -> Vec<&Vec<Prop>> {
        zone.observances
            .iter()
            .filter(|(k, _)| k == kind)
            .map(|(_, p)| p)
            .collect()
    };
    let (standard, daylight) = (of("STANDARD"), of("DAYLIGHT"));
    let get = |props: &[Prop], name: &str| {
        props
            .iter()
            .find(|p| p.name == name)
            .map(|p| p.value.trim().to_owned())
    };
    let [standard] = standard.as_slice() else {
        return Err(format!("{} STANDARD observances, not one", standard.len()));
    };
    let offset = |props: &[Prop]| -> Result<String, String> {
        let raw = get(props, "TZOFFSETTO").ok_or("an observance without TZOFFSETTO")?;
        posix_offset(&raw)
    };
    let std_offset = offset(standard)?;
    let daylight = match daylight.as_slice() {
        [] => return Ok(format!("<STD>{std_offset}")),
        [d] => *d,
        many => return Err(format!("{} DAYLIGHT observances, not one", many.len())),
    };
    let dst_offset = offset(daylight)?;
    let rule = |props: &[Prop]| -> Result<String, String> {
        let rrule = get(props, "RRULE").ok_or("a daylight-saving observance without RRULE")?;
        let start = get(props, "DTSTART").ok_or("an observance without DTSTART")?;
        let (mut month, mut day) = (None, None);
        for part in rrule.split(';') {
            match part.split_once('=') {
                Some(("FREQ", "YEARLY")) => {}
                Some(("BYMONTH", m)) => {
                    month = m.parse::<u8>().ok().filter(|m| (1..=12).contains(m))
                }
                Some(("BYDAY", d)) => day = Some(d.to_owned()),
                Some(("UNTIL" | "WKST", _)) => {}
                _ => return Err(format!("rule {rrule:?} is not a yearly weekday of a month")),
            }
        }
        let month = month.ok_or_else(|| format!("rule {rrule:?} names no month"))?;
        let day = day.ok_or_else(|| format!("rule {rrule:?} names no weekday"))?;
        let split = day
            .len()
            .checked_sub(2)
            .ok_or_else(|| format!("BYDAY {day:?}"))?;
        let (week, weekday) = day.split_at(split);
        let week = match week.trim_start_matches('+') {
            "-1" => 5,
            n => n
                .parse::<u8>()
                .ok()
                .filter(|n| (1..=4).contains(n))
                .ok_or_else(|| format!("BYDAY {day:?} is not a week of the month"))?,
        };
        let weekday = ["SU", "MO", "TU", "WE", "TH", "FR", "SA"]
            .iter()
            .position(|d| *d == weekday)
            .ok_or_else(|| format!("BYDAY {day:?} names no weekday"))?;
        let time = start
            .split_once('T')
            .map(|(_, t)| t)
            .filter(|t| t.len() >= 6 && t[..6].bytes().all(|b| b.is_ascii_digit()))
            .ok_or_else(|| format!("DTSTART {start:?} has no time"))?;
        Ok(format!(
            "M{month}.{week}.{weekday}/{}:{}:{}",
            &time[0..2],
            &time[2..4],
            &time[4..6]
        ))
    };
    Ok(format!(
        "<STD>{std_offset}<DST>{dst_offset},{},{}",
        rule(daylight)?,
        rule(standard)?
    ))
}

/// An iCalendar UTC offset (`+0100`, `-0530`, `+013000`) as a POSIX one,
/// which counts west of UTC as positive.
fn posix_offset(raw: &str) -> Result<String, String> {
    let bad = || format!("invalid UTC offset {raw:?}");
    let (sign, digits) = match raw.as_bytes().first() {
        Some(b'+') => ('-', &raw[1..]),
        Some(b'-') => ('+', &raw[1..]),
        _ => return Err(bad()),
    };
    if !(digits.len() == 4 || digits.len() == 6) || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    let seconds = if digits.len() == 6 {
        &digits[4..6]
    } else {
        "00"
    };
    Ok(format!(
        "{sign}{}:{}:{seconds}",
        &digits[0..2],
        &digits[2..4]
    ))
}

/// A date-time property read as an instant: `(instant, zone label, whole day)`.
type Moment = (Timestamp, String, bool);

/// How one record's times are read: the configured zone for floating times
/// and whole days, and the file's own zones.
struct Times<'a> {
    zone: &'a jiff::tz::TimeZone,
    zones: &'a BTreeMap<String, ZoneRule>,
}

impl Times<'_> {
    /// The zone a `TZID` names: an IANA name, else the file's `VTIMEZONE`.
    fn tz(&self, tzid: &str) -> Result<jiff::tz::TimeZone, String> {
        if let Ok(tz) = jiff::tz::TimeZone::get(tzid) {
            return Ok(tz);
        }
        match self.zones.get(tzid) {
            Some(ZoneRule::Iana(name)) => jiff::tz::TimeZone::get(name).map_err(|e| e.to_string()),
            Some(ZoneRule::Posix(rule)) => {
                jiff::tz::TimeZone::posix(rule).map_err(|e| e.to_string())
            }
            Some(ZoneRule::Unreadable(why)) => Err(format!(
                "unknown TZID {tzid:?}: its VTIMEZONE cannot be read: {why}"
            )),
            None => Err(format!(
                "unknown TZID {tzid:?}: not an IANA name and no VTIMEZONE defines it"
            )),
        }
    }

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
                let tz = self
                    .tz(tzid)
                    .map_err(|why| RecordError::new(format!("{}: {why}", prop.name)))?;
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

impl Parser for CalendarParser {
    type Record<'a> = VEvent;
    type Carry = Carry;
    type Payload = CalendarEvent;

    fn parse(
        &self,
        ev: &VEvent,
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<CalendarEvent>, Carry), RecordError> {
        let member = context.path().map(|path| {
            let index = context.member.and_then(|m| m.details.u64("member_index"));
            (path.to_owned(), index)
        });
        let mut next = if carry.member == member {
            carry.clone()
        } else {
            Carry {
                member,
                ..Carry::default()
            }
        };
        let own = |name: &str| {
            ev.calendar
                .iter()
                .find(|p| p.name == name)
                .map(|p| unescape(p.value.trim()))
                .filter(|v| !v.is_empty())
        };
        // The calendar's ID names it; its name does only while it gives none.
        let name = own("X-WR-CALNAME");
        match own("X-WR-RELCALID") {
            Some(id) => next.calendar = Some(id),
            None if next.calendar.is_none() => next.calendar.clone_from(&name),
            None => {}
        }
        if name.is_some() {
            next.calendar_name = name;
        }
        for zone in &ev.zones {
            if let Some(tzid) = zone.props.iter().find(|p| p.name == "TZID") {
                let tzid = tzid.value.trim().to_owned();
                let rule = ZoneRule::of(&tzid, zone);
                next.zones.insert(tzid, rule);
            }
        }
        let times = Times {
            zone: &self.zone,
            zones: &next.zones,
        };
        let calendar = next.calendar.clone().unwrap_or_else(|| {
            context
                .path()
                .map(|p| {
                    let name = p.rsplit('/').next().unwrap_or(p);
                    name.strip_suffix(".ics").unwrap_or(name).to_owned()
                })
                .unwrap_or_else(|| "calendar".into())
        });
        let get = |name: &str| ev.props.iter().find(|p| p.name == name);
        let all = |name: &'static str| ev.props.iter().filter(move |p| p.name == name);
        let text = |name: &str| {
            get(name)
                .map(|p| unescape(&p.value))
                .filter(|v| !v.is_empty())
        };
        let uid = text("UID").record("VEVENT without a UID")?;
        let start = get("DTSTART").map(|p| times.moment(p)).transpose()?;
        let end = match (get("DTEND"), get("DURATION"), get("DTSTART")) {
            (Some(p), _, _) => Some(times.moment(p)?.0),
            (None, Some(d), Some(s)) => Some(times.after(s, d.value.trim())?),
            _ => None,
        };
        let status = text("STATUS");
        let last_modified = times.stamp(get("LAST-MODIFIED"))?;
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
        let event = CalendarEvent {
            calendar,
            calendar_name: next.calendar_name.clone(),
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
                .map(|p| times.moment(p))
                .transpose()?
                .map(|(t, _, _)| t),
            excluded_starts: times.starts(all("EXDATE"))?,
            added_starts: times.starts(all("RDATE"))?,
            organizer: get("ORGANIZER").map(|p| p.value.clone()),
            attendees: all("ATTENDEE").map(|p| p.value.clone()).collect(),
            created_at: times.stamp(get("CREATED"))?,
            last_modified,
            sequence: get("SEQUENCE").and_then(|p| p.value.trim().parse().ok()),
            extra,
        };
        Ok((vec![event], next))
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
    frame_events(bytes, true)
}

/// Each `BEGIN:VEVENT` starts a record; the first record starts at the first
/// byte, so the calendar's lines before it stay with it. Until a second event
/// starts nothing is covered, so those lines are never dropped as a gap.
fn frame_events(bytes: &[u8], eof: bool) -> (Vec<(usize, usize)>, usize) {
    let mut starts = Vec::new();
    let mut i = 0;
    while let Some(p) = bytes[i..].windows(EVENT.len()).position(|w| w == EVENT) {
        starts.push(i + p);
        i += p + EVENT.len();
    }
    let Some(first) = starts.first_mut() else {
        return (vec![], if eof { bytes.len() } else { 0 });
    };
    *first = 0;
    let mut out: Vec<(usize, usize)> = starts.windows(2).map(|w| (w[0], w[1])).collect();
    let last = *starts.last().expect("one start");
    if eof {
        out.push((last, bytes.len()));
        (out, bytes.len())
    } else {
        (out, last)
    }
}

pub fn select(member: &str) -> bool {
    member.ends_with(".ics")
}

pub fn driver(path: PathBuf, host: String) -> ExportArchive {
    ExportArchive {
        path,
        host,
        select,
        framing: FRAMING,
        part_bytes: PART_BYTES,
    }
}

super::input_format! {
    /// `stage --parser calendar PATH`: each calendar export in PATH. Floating times are
    /// read in the binding's zone, recorded when it is planned.
    pub FORMAT = "calendar" {
    specs: [SPEC],
    parser: |b| {
        CalendarParser {
            zone: b.settings.zone()?,
        }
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
