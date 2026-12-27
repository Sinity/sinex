//! The three clocks. `ts_orig` is when the thing happened as the source
//! records it, with a quality; unknown stays unknown ("never falsify a clock").
//! `ts_coided` comes from the event ID; `ts_persisted` is set by the database
//! at commit.
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

/// How a payload records the end of an interval starting at `ts_orig`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IntervalEnd {
    At(&'static str),
    /// A missing end leaves only the recorded instant, with unknown duration.
    EndOrInstant(&'static str),
    AfterNs(&'static str),
    /// A report that lasts until the next report with the same value of its
    /// kind's narrowing field, and at most the length in microseconds it
    /// records under this field. A length that is absent, not a whole
    /// positive number or longer than [`MAX_LENGTH_US`] is unknown; the last
    /// report of unknown length is ongoing, its end unknown.
    UntilNext(&'static str),
}

impl IntervalEnd {
    /// A missing timestamp is an open interval; a missing duration is a
    /// moment. For a report that lasts until the next one, this is the
    /// bound its recorded length sets, none when the length is unknown.
    pub fn at(self, start: Timestamp, payload: &serde_json::Value) -> Option<Timestamp> {
        match self {
            Self::At(field) => payload
                .get(field)
                .and_then(|v| serde_json::from_value(v.clone()).ok()),
            Self::EndOrInstant(field) => Some(Self::At(field).at(start, payload).unwrap_or(start)),
            Self::AfterNs(field) => Timestamp::from_unix_ns(
                start.unix_ns()
                    + i128::from(
                        payload
                            .get(field)
                            .and_then(serde_json::Value::as_i64)
                            .unwrap_or(0)
                            .max(0),
                    ),
            )
            .ok(),
            // The payload alone gives only the length's bound; the next
            // report, which may come earlier, is read by `report_ends`.
            Self::UntilNext(field) => {
                // Any notation of a whole number, as the store reads it.
                let recorded = payload.get(field)?;
                let micros = recorded
                    .as_i64()
                    .or_else(|| {
                        recorded
                            .as_f64()
                            .filter(|us| us.fract() == 0.0 && us.abs() <= MAX_LENGTH_US as f64)
                            .map(|us| us as i64)
                    })
                    .filter(|us| (1..=MAX_LENGTH_US).contains(us))?;
                Timestamp::from_unix_ns(start.unix_ns() + i128::from(micros) * 1000).ok()
            }
        }
    }

    /// The payload field the end is read from.
    pub fn field(self) -> &'static str {
        match self {
            Self::At(field)
            | Self::EndOrInstant(field)
            | Self::AfterNs(field)
            | Self::UntilNext(field) => field,
        }
    }

    /// The rule's name in the store, whose `core.interval_end` computes the
    /// end it keeps for each live interval.
    pub fn rule(self) -> &'static str {
        match self {
            Self::At(_) => "at",
            Self::EndOrInstant(_) => "end_or_instant",
            Self::AfterNs(_) => "after_ns",
            Self::UntilNext(_) => "until_next_us",
        }
    }
}

/// The longest length in microseconds an `UntilNext` report records as
/// known (366 days), the store's bound as well. Players report a stream of
/// unknown length as a length no media reaches.
pub const MAX_LENGTH_US: i64 = 31_622_400_000_000;

/// An event type whose events last from `ts_orig` to an end their payload
/// records. A window names the interval kinds it reads by overlap; the store
/// keeps how far each live interval reaches so that read is indexed.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct IntervalKind {
    pub event_type: &'static str,
    pub end: IntervalEnd,
    /// The payload field whose text value readers narrow this type by. The
    /// store indexes it, so a read of one value never visits the others.
    pub narrowed_by: Option<&'static str>,
    /// The payload field holding the time that bounds an end left unknown:
    /// the state cannot have held after it (a later boot of its host), so
    /// the interval reaches no window that starts later.
    pub bounded_by: Option<&'static str>,
}

/// Every interval kind. The store keeps how far these reach and no others; a
/// kind added here, or given a bound, needs a schema upgrade step that
/// brings the rows of its stored events up to date.
pub static INTERVAL_KINDS: &[IntervalKind] = &[
    IntervalKind::until("activity.session", "ended_at"),
    IntervalKind::until("activity.span", "ended_at"),
    IntervalKind::until("activity.window", "ended_at"),
    IntervalKind::lasting("command.executed", "duration_ns"),
    IntervalKind::lasting("command.fused", "duration_ns"),
    IntervalKind::lasting("command.reported", "duration_ns"),
    IntervalKind {
        narrowed_by: Some("category"),
        ..IntervalKind::until("health.record", "end")
    },
    IntervalKind::until("input.coverage", "ended_at"),
    IntervalKind::until("music.played", "ended_at"),
    IntervalKind {
        end: IntervalEnd::UntilNext("length_us"),
        narrowed_by: Some("player"),
        ..IntervalKind::until("player.changed", "length_us")
    },
    IntervalKind::until("presence.interval", "ended_at"),
    IntervalKind::until("presence.span", "ended_at"),
    IntervalKind::until("shell.session", "ended_at"),
    IntervalKind {
        narrowed_by: Some("state_kind"),
        bounded_by: Some("fenced_at"),
        ..IntervalKind::until("state.interval", "ended_at")
    },
    IntervalKind {
        narrowed_by: Some("subject"),
        ..IntervalKind::until("window.row", "ended_at")
    },
    IntervalKind::until("window.span", "ended_at"),
    IntervalKind {
        end: IntervalEnd::EndOrInstant("ended_at"),
        ..IntervalKind::until("work.act", "ended_at")
    },
];

impl IntervalKind {
    const fn until(event_type: &'static str, field: &'static str) -> Self {
        Self {
            event_type,
            end: IntervalEnd::At(field),
            narrowed_by: None,
            bounded_by: None,
        }
    }

    const fn lasting(event_type: &'static str, field: &'static str) -> Self {
        Self {
            end: IntervalEnd::AfterNs(field),
            ..Self::until(event_type, field)
        }
    }

    /// The declaration of `event_type`, when it is an interval kind.
    pub fn of(event_type: &str) -> Option<&'static Self> {
        INTERVAL_KINDS
            .iter()
            .find(|kind| kind.event_type == event_type)
    }

    /// The last instant an interval starting at `start` can reach: its
    /// recorded end, else the bound of an end left unknown. None while the
    /// interval is open, when it reaches every later window. A report that
    /// lasts until the next one can end earlier ([`report_ends`]).
    pub fn reaches_until(
        &self,
        start: Timestamp,
        payload: &serde_json::Value,
    ) -> Option<Timestamp> {
        self.end
            .at(start, payload)
            .or_else(|| serde_json::from_value(payload.get(self.bounded_by?)?.clone()).ok())
    }
}

/// The ends of the reports among `events` that last until the next report
/// with the same narrowing value: the first later report's time (strictly
/// later, so reports at one instant end together), capped by the recorded
/// length. `None` is an ongoing report: no later report among `events` and
/// no known length. A reader that holds every report reaching its window
/// and the first report after it of each value gets every end exactly. A
/// report with an unknown time or no narrowing value has no entry.
pub fn report_ends<'a>(
    events: impl IntoIterator<Item = &'a crate::Event>,
) -> std::collections::HashMap<crate::EventId, Option<Timestamp>> {
    let mut by_value: std::collections::HashMap<
        (&str, &serde_json::Value),
        Vec<(Timestamp, &crate::Event)>,
    > = std::collections::HashMap::new();
    let mut lengths = Vec::new();
    for event in events {
        let Some(kind) = IntervalKind::of(&event.event_type)
            .filter(|kind| matches!(kind.end, IntervalEnd::UntilNext(_)))
        else {
            continue;
        };
        let (Some(at), Some(value)) = (
            event.ts_orig.at,
            kind.narrowed_by
                .and_then(|field| event.payload.get(field))
                .filter(|value| !value.is_null()),
        ) else {
            continue;
        };
        by_value
            .entry((kind.event_type, value))
            .or_default()
            .push((at, event));
        lengths.push((event.id, kind.end.at(at, &event.payload)));
    }
    let lengths: std::collections::HashMap<_, _> = lengths.into_iter().collect();
    let mut ends = std::collections::HashMap::new();
    for reports in by_value.values_mut() {
        reports.sort_by_key(|(at, _)| *at);
        for (index, (at, event)) in reports.iter().enumerate() {
            let next = reports[index..]
                .iter()
                .map(|(later, _)| *later)
                .find(|later| later > at);
            let end = match (next, lengths[&event.id]) {
                (Some(next), Some(bound)) => Some(next.min(bound)),
                (next, bound) => next.or(bound),
            };
            ends.insert(event.id, end);
        }
    }
    ends
}

/// An instant with nanosecond precision, serialized as RFC 3339 in UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(pub OffsetDateTime);

impl Timestamp {
    pub fn now() -> Self {
        Self(OffsetDateTime::now_utc())
    }

    pub fn from_unix_ns(ns: i128) -> Result<Self, time::error::ComponentRange> {
        OffsetDateTime::from_unix_timestamp_nanos(ns).map(Self)
    }

    pub fn from_unix_secs(secs: i64) -> Result<Self, time::error::ComponentRange> {
        OffsetDateTime::from_unix_timestamp(secs).map(Self)
    }

    pub fn unix_ns(&self) -> i128 {
        self.0.unix_timestamp_nanos()
    }
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let text = self
            .0
            .to_offset(time::UtcOffset::UTC)
            .format(&Rfc3339)
            .map_err(serde::ser::Error::custom)?;
        s.serialize_str(&text)
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        OffsetDateTime::parse(&text, &Rfc3339)
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}

impl schemars::JsonSchema for Timestamp {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Timestamp".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({"type": "string", "format": "date-time"})
    }
}

pub use query_language::time::TimeQuality;

// These descriptions are part of the immutable state.interval and work.act
// registrations. Their names and values still come from the shared enum.
pub(crate) struct RegisteredQuality;
impl schemars::JsonSchema for RegisteredQuality {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "TimeQuality".into()
    }
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let variants = TimeQuality::ALL.map(|quality| {
            let description = match quality {
                TimeQuality::Intrinsic => "The source recorded the time of the thing itself.",
                TimeQuality::Captured => "Sinex saw it happen live and took the time at capture.",
                TimeQuality::FileMtime => "Only the file's modification time is known.",
                TimeQuality::Operator => "The operator stated it.",
                TimeQuality::Unknown => "Nothing says when it happened.",
            };
            serde_json::json!({"type":"string","const":quality,"description":description})
        });
        schemars::json_schema!({"description":"How `ts_orig` was obtained.","oneOf":variants})
    }
}

impl crate::DbCheck for TimeQuality {
    const VALUES: &'static [&'static str] = &{
        let mut names = [""; TimeQuality::ALL.len()];
        let mut i = 0;
        while i < names.len() {
            names[i] = TimeQuality::ALL[i].as_str();
            i += 1;
        }
        names
    };
    fn as_db(&self) -> &'static str {
        self.as_str()
    }
    fn from_db(text: &str) -> Option<Self> {
        text.parse().ok()
    }
}

/// When the thing happened. An unknown time has no instant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TsOrig {
    pub at: Option<Timestamp>,
    #[serde(flatten)]
    pub accuracy: query_language::time::TimeAccuracy<Timestamp>,
}

impl TsOrig {
    pub fn with_precision(mut self, precision: query_language::time::Precision) -> Self {
        if self.at.is_some() {
            self.accuracy.precision = Some(precision);
        }
        self
    }

    pub fn known(at: Timestamp, quality: TimeQuality) -> Self {
        debug_assert!(quality != TimeQuality::Unknown);
        Self {
            at: Some(at),
            accuracy: query_language::time::TimeAccuracy {
                quality,
                precision: None,
                until: None,
            },
        }
    }

    pub fn unknown() -> Self {
        Self {
            at: None,
            accuracy: query_language::time::TimeAccuracy::UNKNOWN,
        }
    }

    /// `known` when there is a time, `unknown` otherwise.
    pub fn maybe(at: Option<Timestamp>, quality: TimeQuality) -> Self {
        match at {
            Some(at) => Self::known(at, quality),
            None => Self::unknown(),
        }
    }
}

#[cfg(test)]
mod tests;
