//! What a keyed derivation reads, and the spans a read actually covered.
//! Only the store resolves input ranges that depend on live events, in the
//! same snapshot as the read; it reports each span it covered as a [`Read`].
use crate::clock::IntervalKind;
use crate::state_transition::Transitions;
use crate::{Event, Timestamp, TokenLifetime};
use serde_json::Value;

/// A key whose result may still change without new input: it stays
/// pending, and recomputes at its earliest outstanding deadline. Inputs that
/// change it dirty it through its recorded [`Read`]s.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Wait {
    pub refresh_at: Option<Timestamp>,
}

impl Wait {
    pub fn schedule(&mut self, at: Timestamp) {
        self.refresh_at = Some(self.refresh_at.map_or(at, |previous| previous.min(at)));
    }
}

/// A span of one kind a key's read covered. An admitted, archived or
/// restored event of the kind marks the key when its time lies in the span,
/// or, for a read by overlap, when the time the event reaches to (declared by
/// its interval kind) meets the span. Bounds are inclusive; a missing bound
/// is unbounded. An unknown-time read matches events with no time.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Read {
    pub kind: Kind,
    pub span: Span,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Span {
    UnknownTime,
    Between {
        from: Option<Timestamp>,
        until: Option<Timestamp>,
        overlap: bool,
    },
}

impl Read {
    pub fn between(kind: Kind, from: Option<Timestamp>, until: Option<Timestamp>) -> Self {
        Self {
            kind,
            span: Span::Between {
                from,
                until,
                overlap: false,
            },
        }
    }

    /// Whether a change to `event` can change what this read returned.
    pub fn touches(&self, event_type: &str, at: Option<Timestamp>, payload: &Value) -> bool {
        if !self.kind.admits(event_type, payload) {
            return false;
        }
        match (self.span, at) {
            (Span::UnknownTime, at) => at.is_none(),
            (Span::Between { .. }, None) => false,
            (
                Span::Between {
                    from,
                    until,
                    overlap,
                },
                Some(at),
            ) => {
                let reach = if overlap {
                    crate::clock::IntervalKind::of(event_type)
                        .map_or(Some(at), |kind| kind.reaches_until(at, payload))
                } else {
                    Some(at)
                };
                until.is_none_or(|until| at <= until)
                    && from.is_none_or(|from| reach.is_none_or(|reach| reach >= from))
            }
        }
    }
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
        subject: String,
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
    /// From the first through the last of the key's stored inputs, both
    /// included: for a key read by its stored inputs, what its neighbours
    /// are counted from.
    Stored,
    /// From the first through the last selected event, including both.
    Extent { kinds: Vec<Kind> },
    /// Openings owned by the day, their refreshes and exact closers.
    /// Prior observations decide ownership without becoming inputs themselves.
    StateTransitions {
        start: Timestamp,
        end: Timestamp,
        rule: Transitions,
    },
    /// From `start` until the next selected event's time, or `now` while open.
    UntilNext {
        start: Timestamp,
        /// Search for the boundary after this time, while reading from start.
        after: Option<Timestamp>,
        /// The evaluation clock also caps a boundary in the future.
        now: Timestamp,
        kinds: Vec<Kind>,
    },
}

/// Events of one type, only those whose payload fields equal the given
/// values. Several kinds of one type read the events any of them admits.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Kind {
    pub event_type: String,
    /// Conjunction, including repeated fields. A missing field never equals
    /// JSON null. Objects and arrays must match as whole values.
    pub equal: Vec<(String, Value)>,
    /// Nested object keys, independent of punctuation in literal field names.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nested: Vec<(Vec<String>, Value)>,
}

impl Kind {
    pub fn all(event_type: &str) -> Self {
        Self {
            event_type: event_type.into(),
            nested: Vec::new(),
            equal: Vec::new(),
        }
    }

    pub fn only(event_type: &str, equal: &[(&str, &str)]) -> Self {
        Self {
            event_type: event_type.into(),
            nested: Vec::new(),
            equal: equal
                .iter()
                .map(|(f, v)| ((*f).into(), Value::String((*v).to_owned())))
                .collect(),
        }
    }

    /// The selector shared by SQL reads and the reverse index of recorded reads.
    /// Keep literal field names in their original object representation.
    pub fn narrowing(&self) -> Value {
        if self.nested.is_empty() {
            return Value::Object(self.equal.iter().cloned().collect());
        }
        Value::Array(
            self.nested
                .iter()
                .map(|pair| serde_json::json!(pair))
                .chain(
                    self.equal
                        .iter()
                        .map(|(key, value)| serde_json::json!([[key], value])),
                )
                .collect(),
        )
    }

    pub fn admits(&self, event_type: &str, payload: &Value) -> bool {
        self.event_type == event_type
            && self.nested.iter().all(|(path, value)| {
                path.iter().try_fold(payload, |v, key| v.get(key)) == Some(value)
            })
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

#[cfg(test)]
mod tests;
