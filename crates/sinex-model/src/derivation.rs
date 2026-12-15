//! What a keyed derivation reads and what time its outputs cover.
//! Only the store resolves input ranges that depend on live events, in the
//! same snapshot as the read.
use crate::clock::IntervalKind;
use crate::state_transition::Transitions;
use crate::{Event, Timestamp, TokenLifetime};
use serde_json::Value;

/// A pending key wakes on a particular dirty key (by default, any input
/// to its derivation) or at its earliest outstanding deadline.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Wait {
    pub woken_by: Option<Value>,
    pub refresh_at: Option<Timestamp>,
}

impl Wait {
    pub fn on(key: impl serde::Serialize) -> Self {
        Self {
            woken_by: Some(serde_json::to_value(key).expect("derivation keys serialize")),
            refresh_at: None,
        }
    }

    pub fn schedule(&mut self, at: Timestamp) {
        self.refresh_at = Some(self.refresh_at.map_or(at, |previous| previous.min(at)));
    }
}

/// A changed input can alter a live output that overlaps these inclusive
/// bounds. An optional key field limits the lookup to the same independent
/// state, even when several states emit the same output type.
#[derive(Clone, Debug)]
pub struct AffectedRange {
    pub output_type: &'static str,
    pub key_field: Option<(&'static str, &'static str)>,
    pub start: Timestamp,
    pub end: Timestamp,
}

/// Live readings of the requested kinds in the range, plus neighbours.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct InputQuery {
    pub kinds: Vec<Kind>,
    pub range: InputRange,
    /// The latest events before the window: the state a key starts in.
    pub before: Vec<Neighbour>,
    /// The interval kinds read by overlap: their earlier events that still
    /// reach the window.
    pub intervals: Vec<&'static IntervalKind>,
    /// The earliest events after the window: what ends a state the key opened.
    pub after: Vec<Neighbour>,
}

impl InputQuery {
    /// Every event of `event_types` in the window.
    pub fn window(event_types: &[&str], start: Timestamp, end: Timestamp) -> Self {
        Self::of(
            event_types.iter().map(|t| Kind::all(t)).collect(),
            start,
            end,
        )
    }

    pub fn of(kinds: Vec<Kind>, start: Timestamp, end: Timestamp) -> Self {
        Self::new(kinds, InputRange::Window { start, end })
    }

    /// Every known-time event of these kinds, with no time boundary.
    pub fn all(kinds: Vec<Kind>) -> Self {
        Self::new(
            kinds,
            InputRange::All {
                unknown_times: false,
            },
        )
    }

    pub fn new(kinds: Vec<Kind>, range: InputRange) -> Self {
        Self {
            kinds,
            range,
            before: Vec::new(),
            intervals: Vec::new(),
            after: Vec::new(),
        }
    }

    /// Only events whose payload `field` equals `value`, whatever their type.
    #[must_use]
    pub fn only(mut self, field: &str, value: Value) -> Self {
        for k in &mut self.kinds {
            k.equal.push((field.into(), value.clone()));
        }
        self
    }

    /// Read, for each overlap-read kind whose reports last until the next
    /// report, the first report after the window of every value the read
    /// sees, so [`crate::clock::report_ends`] gives each report its end.
    #[must_use]
    pub fn with_next_reports(mut self) -> Self {
        for interval in &self.intervals {
            if let (crate::clock::IntervalEnd::UntilNext(_), Some(per)) =
                (interval.end, interval.narrowed_by)
            {
                self.after.push(Neighbour {
                    kinds: vec![Kind::all(interval.event_type)],
                    per: Some(per),
                    count: 1,
                    lifetime: None,
                });
            }
        }
        self
    }

    pub fn includes_unknown_times(&self) -> bool {
        matches!(
            self.range,
            InputRange::All {
                unknown_times: true
            }
        )
    }

    /// Membership apart from neighbours. A matching known-time event in
    /// a snapshot-dependent range cannot be decided from that event alone.
    pub fn admits(&self, event: &Event) -> Option<bool> {
        if !self
            .kinds
            .iter()
            .any(|kind| kind.admits(&event.event_type, &event.payload))
        {
            return Some(false);
        }
        let Some(at) = event.ts_orig.at else {
            return Some(self.includes_unknown_times());
        };
        match self.range {
            InputRange::All { .. } => Some(true),
            InputRange::Window { start, end } => Some(
                at < end
                    && (at >= start
                        || self.intervals.iter().any(|kind| {
                            kind.event_type == event.event_type
                                && kind
                                    .reaches_until(at, &event.payload)
                                    .is_none_or(|until| until >= start)
                        })),
            ),
            _ => None,
        }
    }

    /// The event types read, without repeats.
    pub fn event_types(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for k in &self.kinds {
            if !out.contains(&k.event_type) {
                out.push(k.event_type.clone());
            }
        }
        out
    }
}

/// A semantic range, resolved against the same snapshot as the inputs.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum InputRange {
    /// No time boundary. Only this range can include events of unknown time.
    All { unknown_times: bool },
    /// Known original times, inclusive start and exclusive end.
    Window { start: Timestamp, end: Timestamp },
    /// The connected run of ordered, non-overlapping windows containing `at`.
    Connected {
        kinds: Vec<Kind>,
        at: Timestamp,
        end_field: &'static str,
        gap_ns: i128,
    },
    /// Cover indexed intervals connected to a closed seed range by gaps up
    /// to `gap_us`. With no subject, extend once to intervals touching the
    /// seed, so a mutation can mark the previous span and its neighbors.
    IntervalEnvelope {
        kind: Kind,
        subject: Option<String>,
        start: Timestamp,
        end: Timestamp,
        gap_us: i64,
    },
    /// All closed intervals connected to the inclusive seed by overlap or
    /// touching. With a clock, also read through the next completed group
    /// (or the clock if none), ignoring later ends when expanding the bounds.
    IntervalGroup {
        kinds: Vec<Kind>,
        start: Timestamp,
        end: Timestamp,
        through_next: Option<Timestamp>,
    },
    /// From the first through the last selected event, including both.
    Extent { kinds: Vec<Kind> },
    /// The first later observation of each state and scope. A changed
    /// predecessor can turn a refresh into an opening or the reverse.
    FollowingTransitions {
        from: Timestamp,
        scope: Option<String>,
    },
    /// Openings owned by the day, their refreshes and exact closers.
    /// Prior observations decide ownership without becoming inputs themselves.
    StateTransitions {
        start: Timestamp,
        end: Timestamp,
        rule: Transitions,
    },
    /// From `start` until the next selected payload time, or `now` while open.
    UntilNext {
        start: Timestamp,
        /// Search for the boundary after this time, while reading from start.
        after: Option<Timestamp>,
        /// The evaluation clock also caps a boundary in the future.
        now: Timestamp,
        kinds: Vec<Kind>,
        field: &'static str,
    },
}

/// Events of one type, only those whose payload fields equal the given
/// values. Several kinds of one type read the events any of them admits.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Kind {
    pub event_type: String,
    /// Conjunction, including repeated fields. A missing field never equals
    /// JSON null. Objects and arrays must match as whole values.
    pub equal: Vec<(String, Value)>,
}

impl Kind {
    pub fn all(event_type: &str) -> Self {
        Self {
            event_type: event_type.into(),
            equal: Vec::new(),
        }
    }

    pub fn only(event_type: &str, equal: &[(&str, &str)]) -> Self {
        Self {
            event_type: event_type.into(),
            equal: equal
                .iter()
                .map(|(f, v)| ((*f).into(), Value::String((*v).to_owned())))
                .collect(),
        }
    }

    pub fn admits(&self, event_type: &str, payload: &Value) -> bool {
        self.event_type == event_type
            && self
                .equal
                .iter()
                .all(|(field, value)| payload.get(field) == Some(value))
    }
}

/// One neighbour request: of `kinds`, the `count` nearest events to the
/// window edge; with `per` set, the `count` nearest for each value of that
/// payload field seen in the window. With `lifetime` set, each value is a
/// token made at the occurrence's start and its read stops at the token's
/// lifetime, as the window records holding it bound it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Neighbour {
    pub kinds: Vec<Kind>,
    pub per: Option<&'static str>,
    pub count: u32,
    pub lifetime: Option<TokenLifetime>,
}

/// The time a stored output of a keyed derivation covers, by the payload
/// fields that record it. The store indexes this range for live outputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutputRange {
    pub output_type: &'static str,
    pub start_field: &'static str,
    pub end_field: &'static str,
    /// A true field means the stored output is still open after its recorded end.
    pub open_field: Option<&'static str>,
    /// A stored output with no end stops overlapping after this field's time.
    pub fence_field: Option<&'static str>,
}
