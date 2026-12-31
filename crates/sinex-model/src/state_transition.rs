//! The interpretation shared by a state fold and its bounded input reader.
use crate::derivation::Kind;
use crate::{Event, ReadingOrder, RecordLocation, Timestamp};
use serde_json::Value;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::LazyLock;

pub const SCOPE_FIELDS: &[&str] = &["scope", "bucket"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SubjectField {
    /// A nonempty source string, optionally distinguished by a prefix.
    Text {
        field: &'static str,
        prefix: &'static str,
    },
    /// Strings stay literal; every other non-null JSON value is serialized.
    Scalar {
        field: &'static str,
        prefix: &'static str,
    },
}

impl SubjectField {
    pub fn field(self) -> &'static str {
        match self {
            Self::Text { field, .. } | Self::Scalar { field, .. } => field,
        }
    }
    fn read(self, payload: &Value) -> Option<String> {
        let value = payload.get(self.field())?;
        let (prefix, value) = match self {
            Self::Text { prefix, .. } => {
                (prefix, value.as_str().filter(|s| !s.is_empty())?.to_owned())
            }
            Self::Scalar { prefix, .. } => (
                prefix,
                match value {
                    Value::Null => return None,
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                },
            ),
        };
        Some(format!("{prefix}{value}"))
    }
}

pub fn subject(fields: &[SubjectField], payload: &Value) -> Option<String> {
    fields.iter().find_map(|field| field.read(payload))
}

/// The scope a record names: the first of its scope fields that holds a
/// string. An empty string is still a captured scope; other JSON types do
/// not invent one. A record that names none can be matched to no other.
pub fn scope(payload: &Value) -> Option<String> {
    scope_name(payload).map(str::to_owned)
}

fn scope_name(payload: &Value) -> Option<&str> {
    SCOPE_FIELDS
        .iter()
        .find_map(|field| payload.get(*field).and_then(Value::as_str))
}

/// Only a captured string names a host. Formatting other JSON as text would
/// make a change in suspend routing disappear from the interval's parents.
pub fn host(payload: &Value) -> Option<&str> {
    payload.get("host")?.as_str()
}

/// At one instant the recorded sequence wins, then the record evidence.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Order {
    pub at: Timestamp,
    pub reading: ReadingOrder,
    pub record: RecordOrder,
}

impl Order {
    pub fn of(event: &Event) -> Option<Self> {
        Some(Self {
            at: event.ts_orig.at?,
            reading: event.reading_order,
            record: RecordOrder::of(
                &event.event_type,
                &event.source,
                &event.payload,
                event.location(),
                event.equivalence_key.as_ref().map(|key| key.0.as_str()),
                event.record_hash,
            )?,
        })
    }
}

/// Grouping keys can coincide for distinct live records, for example when a
/// keyless source reuses a native ID. Preserve the existing order of distinct
/// keys and resolve equal keys by the source fingerprint and record location.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RecordOrder {
    key: String,
    evidence: Option<([u8; 32], RecordLocation, u64)>,
    // A field key and a keyless citation can have the same serialized key.
    keyed: bool,
}

impl RecordOrder {
    pub fn of(
        event_type: &str,
        source: &str,
        payload: &Value,
        location: Option<(RecordLocation, u64)>,
        equivalence_key: Option<&str>,
        record_hash: [u8; 32],
    ) -> Option<Self> {
        // Derived inputs must have a field key. Its live reading is unique
        // in the key's namespace, and its hash can include reading IDs.
        if location.is_none() && equivalence_key.is_none() {
            return None;
        }
        Some(Self {
            key: crate::record::stable_from_parts(
                event_type,
                source,
                payload,
                location,
                equivalence_key,
                None,
            )?,
            evidence: location.map(|(location, index)| (record_hash, location, index)),
            keyed: equivalence_key.is_some(),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Interruption {
    Afk,
    Suspend,
}

impl Interruption {
    pub fn kind(self) -> &'static Kind {
        static AFK: LazyLock<Kind> =
            LazyLock::new(|| Kind::only("presence.span", &[("status", "afk")]));
        static SUSPEND: LazyLock<Kind> = LazyLock::new(|| Kind::all("sleep.started"));
        match self {
            Self::Afk => &AFK,
            Self::Suspend => &SUSPEND,
        }
    }

    pub fn of(event_type: &str, payload: &Value) -> Option<Self> {
        [Self::Afk, Self::Suspend]
            .into_iter()
            .find(|stop| stop.kind().admits(event_type, payload))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Transitions {
    pub kinds: Vec<Kind>,
    pub subjects: &'static [SubjectField],
    /// Complete payload fields consumed by label and attribute projection.
    /// Without a declaration a reader must keep every refresh.
    pub display_fields: &'static [&'static str],
    pub interruptions: &'static [Interruption],
}

impl Transitions {
    pub fn inputs(&self) -> Vec<Kind> {
        self.kinds
            .iter()
            .chain(self.interruptions.iter().map(|stop| stop.kind()))
            .cloned()
            .collect()
    }

    pub fn step<T>(
        &self,
        order: Order,
        input: T,
        event_type: &str,
        payload: &Value,
    ) -> Option<Step<T>> {
        let change = if self.kinds.iter().any(|k| k.admits(event_type, payload)) {
            Change::Observe {
                name: scope(payload)?,
                subject: subject(self.subjects, payload),
                host: host(payload).map(str::to_owned),
            }
        } else {
            let stop = Interruption::of(event_type, payload)?;
            if !self.interruptions.contains(&stop) {
                return None;
            }
            match stop {
                Interruption::Afk => Change::Afk(scope(payload)?),
                Interruption::Suspend => Change::Suspend(host(payload)?.to_owned()),
            }
        };
        Some(Step {
            order,
            input,
            change,
        })
    }
}

enum Change {
    Observe {
        name: String,
        subject: Option<String>,
        host: Option<String>,
    },
    Afk(String),
    Suspend(String),
}

/// The same ordered input carries either a shared or borrowed event.
pub struct Step<T> {
    pub order: Order,
    input: T,
    change: Change,
}

impl<T> Step<T> {
    pub fn observed_host(&self) -> Option<&str> {
        match &self.change {
            Change::Observe { host, .. } => host.as_deref(),
            _ => None,
        }
    }

    pub fn observed_scope(&self) -> Option<&str> {
        match &self.change {
            Change::Observe { name, .. } => Some(name),
            _ => None,
        }
    }
}

pub struct Run<T> {
    pub start: T,
    pub at: Timestamp,
    pub subject: Option<String>,
    pub refreshes: Vec<T>,
    pub closer: Option<T>,
}

struct Active<T> {
    run: Run<T>,
    host: Option<String>,
}

/// Only the opening owns a run. Before the day we need enough history to
/// distinguish a refresh from an opening. After the day nothing can open.
pub struct Fold<T> {
    day: Range<Timestamp>,
    open: BTreeMap<String, Active<T>>,
    closed: BTreeMap<String, Vec<Run<T>>>,
}

impl<T: Clone> Fold<T> {
    pub fn new(day: Range<Timestamp>) -> Self {
        Self {
            day,
            open: BTreeMap::new(),
            closed: BTreeMap::new(),
        }
    }

    pub fn pending(&self) -> impl Iterator<Item = &str> {
        self.open
            .iter()
            .filter(|(_, state)| self.day.contains(&state.run.at))
            .map(|(name, _)| name.as_str())
    }

    fn close(&mut self, name: &str, closer: T) {
        if let Some((name, mut state)) = self.open.remove_entry(name)
            && self.day.contains(&state.run.at)
        {
            state.run.closer = Some(closer);
            self.closed.entry(name).or_default().push(state.run);
        }
    }

    /// Pages ascend in time and must not split a timestamp.
    pub fn advance(&mut self, page: &mut Vec<Step<T>>) {
        self.advance_if(page, |_, _| true);
    }

    /// The reader discards inert refreshes while still visiting every
    /// transition in order, including host changes and interruptions.
    pub fn advance_if(&mut self, page: &mut Vec<Step<T>>, changed: impl Fn(&T, &T) -> bool) {
        page.sort_unstable_by(|a, b| a.order.cmp(&b.order));
        for Step {
            order,
            input,
            change,
        } in page.drain(..)
        {
            let at = order.at;
            match change {
                Change::Observe {
                    name,
                    subject,
                    host,
                } => {
                    if let Some(state) = self.open.get_mut(&name)
                        && at != state.run.at
                    {
                        // A missing subject never proves continuity.
                        if subject.is_some() && subject == state.run.subject {
                            let run = &mut state.run;
                            if self.day.contains(&run.at)
                                && (host != state.host
                                    || changed(run.refreshes.last().unwrap_or(&run.start), &input))
                            {
                                run.refreshes.push(input);
                            }
                            state.host = host;
                            continue;
                        }
                        self.close(&name, input.clone());
                    }
                    // A simultaneous observation replaces the opening in place.
                    if at < self.day.end {
                        let run = Run {
                            start: input,
                            at,
                            subject,
                            refreshes: Vec::new(),
                            closer: None,
                        };
                        self.open.insert(name, Active { run, host });
                    }
                }
                Change::Afk(name) => self.close(&name, input),
                Change::Suspend(host) => {
                    let names: Vec<_> = self
                        .open
                        .iter()
                        .filter(|(_, state)| state.host.as_ref() == Some(&host))
                        .map(|(name, _)| name.clone())
                        .collect();
                    for name in names {
                        self.close(&name, input.clone());
                    }
                }
            }
        }
    }

    pub fn finish(self) -> impl Iterator<Item = Run<T>> {
        self.by_scope().into_values().flatten()
    }

    pub fn by_scope(mut self) -> BTreeMap<String, Vec<Run<T>>> {
        for (name, state) in self.open {
            if self.day.contains(&state.run.at) {
                self.closed.entry(name).or_default().push(state.run);
            }
        }
        self.closed
    }
}

#[cfg(test)]
mod tests;
