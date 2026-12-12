//! State intervals: transitions and observed spans become `state.interval`
//! events, one per span during which a state held (a focused window, a
//! workspace). One rule per state kind, as data; a new point, transition or
//! span source adds a rule, never a new derivation.
//!
//! Two rule shapes:
//!
//! - **adjacent transitions** (window focus, workspace): a state holds until
//!   the next transition to a different subject, or until an interruption;
//! - **spans** (ActivityWatch's presence spans, already joined at the
//!   source): each span is one interval, cut short by an interruption inside
//!   it.
//!
//! Going AFK is an interruption: it ends focus and workspace at its own time.
//!
//! A transition is ended by the next one in its scope. One that names no
//! scope opens no interval: nothing could be matched to it, so its end could
//! never be learned, and the transition itself records what was observed.
//!
//! The key is the rule and the logical day. A key emits the intervals that
//! start inside its day; it reads the earliest transitions after the day to end
//! them. An interval still open at the end of the inputs has no end yet and
//! the key is recomputed whenever the derivation runs again. An interval is
//! identified by its starting reading's record location: its end moves as
//! later readings arrive, its start does not.
use crate::derived_event::derived;
use crate::{Computed, Env, InputQuery, InputRange, KeyState, KeyView, Keyed, Kind, Neighbour};
use serde_json::Value;
use sinex_model::derivation::{AffectedRange, OutputRange};
use sinex_model::event_types::{IntervalTimeBoundary, IntervalTimeEvidence, StateInterval};
use sinex_model::state_transition::{self, SubjectField};
use sinex_model::{Event, EventPayload, Origin, Timestamp};
use std::collections::BTreeMap;
use std::sync::LazyLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interruption {
    /// The operator went AFK.
    Afk,
    /// The host suspended.
    Suspend,
}

impl Interruption {
    /// The neighbour query that finds the next interruption of this kind.
    fn neighbour(self) -> &'static Neighbour {
        // Classification runs for every event in a fold, including all
        // ordinary transitions. Build the two predicates once.
        static SUSPEND: LazyLock<Neighbour> = LazyLock::new(|| Neighbour {
            kinds: vec![Kind::all("sleep.started")],
            per: Some("host"),
            count: 1,
            lifetime: None,
        });
        static AFK: LazyLock<Neighbour> = LazyLock::new(|| Neighbour {
            kinds: vec![Kind::only("presence.span", &[("status", "afk")])],
            per: Some("scope"),
            count: 1,
            lifetime: None,
        });
        match self {
            Self::Suspend => &SUSPEND,
            Self::Afk => &AFK,
        }
    }

    fn of(event_type: &str, payload: &Value) -> Option<Self> {
        [Self::Afk, Self::Suspend].into_iter().find(|stop| {
            stop.neighbour()
                .kinds
                .iter()
                .any(|kind| kind.admits(event_type, payload))
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Shape {
    AdjacentTransitions,
    /// The source already observed the span: the payload carries its end.
    Span {
        end: &'static str,
    },
}

/// One state kind's interval rule.
#[derive(Clone, Copy)]
pub struct IntervalRule {
    pub state_kind: &'static str,
    pub event_types: &'static [&'static str],
    pub shape: Shape,
    pub subject: &'static [SubjectField],
    pub label: fn(&Value) -> Option<String>,
    /// Payload fields copied into the interval's attributes.
    pub attributes: &'static [&'static str],
    pub ended_by: &'static [Interruption],
}

fn text<'a>(p: &'a Value, f: &str) -> Option<&'a str> {
    p.get(f).and_then(Value::as_str).filter(|s| !s.is_empty())
}

pub(crate) fn scalar(p: &Value, f: &str) -> Option<String> {
    match p.get(f)? {
        Value::String(s) => Some(s.clone()),
        Value::Null => None,
        other => Some(other.to_string()),
    }
}

/// "app: title", or whichever of the two is present.
fn app_and_title(p: &Value, app: &str, title: &str) -> Option<String> {
    match (text(p, app), text(p, title)) {
        (Some(a), Some(t)) => Some(format!("{a}: {t}")),
        (Some(a), None) => Some(a.to_owned()),
        (None, Some(t)) => Some(t.to_owned()),
        (None, None) => None,
    }
}

pub const RULES: &[IntervalRule] = &[
    IntervalRule {
        state_kind: "desktop.focus",
        event_types: &["window.focused"],
        shape: Shape::AdjacentTransitions,
        subject: &[
            SubjectField::Text {
                field: "window",
                prefix: "",
            },
            SubjectField::Text {
                field: "class",
                prefix: "class:",
            },
        ],
        label: |p| app_and_title(p, "class", "title"),
        attributes: &["window", "class", "title", "scope", "host"],
        ended_by: &[Interruption::Afk, Interruption::Suspend],
    },
    IntervalRule {
        state_kind: "desktop.workspace",
        event_types: &["workspace.switched"],
        shape: Shape::AdjacentTransitions,
        subject: &[
            SubjectField::Scalar {
                field: "workspace_id",
                prefix: "workspace:",
            },
            SubjectField::Scalar {
                field: "workspace_name",
                prefix: "workspace:",
            },
        ],
        label: |p| {
            text(p, "workspace_name")
                .map(str::to_owned)
                .or_else(|| scalar(p, "workspace_id"))
        },
        attributes: &["workspace_id", "workspace_name", "scope", "host"],
        ended_by: &[Interruption::Afk, Interruption::Suspend],
    },
    IntervalRule {
        state_kind: "desktop.activitywatch.afk",
        event_types: &["presence.span"],
        shape: Shape::Span { end: "ended_at" },
        subject: &[SubjectField::Text {
            field: "status",
            prefix: "status:",
        }],
        label: |p| text(p, "status").map(str::to_owned),
        attributes: &["bucket", "status", "scope", "host"],
        ended_by: &[],
    },
];

pub fn rule(state_kind: &str) -> Option<&'static IntervalRule> {
    RULES.iter().find(|r| r.state_kind == state_kind)
}

fn affected_rules<'a>(input: &'a KeyView<'_>) -> impl Iterator<Item = &'static IntervalRule> + 'a {
    let stop = Interruption::of(input.event_type, input.payload);
    RULES.iter().filter(move |r| {
        r.event_types.contains(&input.event_type)
            || stop.is_some_and(|kind| r.ended_by.contains(&kind))
    })
}

/// Every event type any rule reads, as transitions, spans or interruptions.
const INPUT_TYPES: &[&str] = &[
    "window.focused",
    "workspace.switched",
    "presence.span",
    "boot.started",
    "sleep.started",
    "sleep.ended",
];

/// An open state during the fold.
#[derive(Clone, Debug)]
struct Open<'a> {
    start: &'a Event,
    at: Timestamp,
    subject: Option<String>,
    label: Option<String>,
    attributes: BTreeMap<String, String>,
    refreshes: Vec<&'a Event>,
}

impl<'a> Open<'a> {
    fn new(rule: &IntervalRule, event: &'a Event, at: Timestamp) -> Self {
        let p = &event.payload;
        Self {
            start: event,
            at,
            subject: state_transition::subject(rule.subject, p),
            label: (rule.label)(p),
            refreshes: Vec::new(),
            attributes: rule
                .attributes
                .iter()
                .filter_map(|f| scalar(p, f).map(|v| ((*f).to_owned(), v)))
                .collect(),
        }
    }

    fn same_subject(&self, other: &Self) -> bool {
        self.subject.is_some() && self.subject == other.subject
    }

    /// A later observation of the same state: keep the start, take the newer
    /// label and attributes.
    fn refresh(&mut self, other: &Self) {
        if (other.label.is_some() && other.label != self.label)
            || other
                .attributes
                .iter()
                .any(|(key, value)| self.attributes.get(key) != Some(value))
        {
            self.refreshes.push(other.start);
        }
        if other.label.is_some() {
            self.label.clone_from(&other.label);
        }
        self.attributes.extend(other.attributes.clone());
    }
}

/// An interval produced by the fold, before it becomes an event.
struct PendingInterval<'a> {
    open: Open<'a>,
    end: Option<(Timestamp, &'a str)>,
    closers: Vec<&'a Event>,
    end_evidence: Option<IntervalTimeEvidence>,
}

pub(crate) fn time_evidence(event: &Event, boundary: IntervalTimeBoundary) -> IntervalTimeEvidence {
    IntervalTimeEvidence {
        parent: event.id,
        boundary,
        quality: event.ts_orig.quality,
    }
}

fn interval_id(state_kind: &str, open: &Open<'_>) -> String {
    let subject = open.subject.as_deref().unwrap_or("unknown-subject");
    match &open.start.origin {
        Origin::Record {
            location,
            output_index,
        } => format!(
            "{state_kind}:{subject}:{}:{}:{output_index}",
            location.material, location.record_offset
        ),
        Origin::Derived { .. } => format!("{state_kind}:{subject}:ts:{}", open.at.unix_ns()),
    }
}

fn to_event(rule: &IntervalRule, l: PendingInterval<'_>) -> Result<Event, sinex_model::BuildError> {
    let payload = StateInterval {
        interval_id: interval_id(rule.state_kind, &l.open),
        state_kind: rule.state_kind.to_owned(),
        subject_id: l.open.subject.clone(),
        label: l.open.label.clone(),
        started_at: l.open.at,
        ended_at: l.end.map(|(t, _)| t),
        started_at_evidence: Some(time_evidence(
            l.open.start,
            IntervalTimeBoundary::Transition,
        )),
        ended_at_evidence: l.end_evidence,
        fenced_at: None,
        start_event_type: l.open.start.event_type.to_owned(),
        end_event_type: l.end.map(|(_, t)| t.to_owned()),
        attributes: l.open.attributes,
    };
    derived(
        &payload,
        StateIntervals::NAME,
        std::iter::once(l.open.start)
            .chain(l.open.refreshes)
            .chain(l.closers),
    )
}

fn interrupts(rule: &IntervalRule, e: &Event) -> bool {
    Interruption::of(&e.event_type, &e.payload).is_some_and(|f| rule.ended_by.contains(&f))
}

/// Fold one rule over time-sorted events. Returns every interval whose start
/// is among `events`, closed or still open.
fn fold_one<'a>(rule: &IntervalRule, events: &[&'a Event]) -> Vec<PendingInterval<'a>> {
    let mut out: Vec<PendingInterval<'a>> = Vec::new();
    match rule.shape {
        Shape::AdjacentTransitions => {
            let mut open: Option<Open<'a>> = None;
            for &e in events {
                let Some(at) = e.ts_orig.at else { continue };
                if interrupts(rule, e)
                    && let Some(o) = open.take_if(|o| o.at <= at)
                {
                    out.push(PendingInterval {
                        open: o,
                        end: Some((at, e.event_type.as_str())),
                        closers: vec![e],
                        end_evidence: Some(time_evidence(e, IntervalTimeBoundary::Transition)),
                    });
                }
                if !rule.event_types.contains(&e.event_type.as_str()) {
                    continue;
                }
                let current = Open::new(rule, e, at);
                match &mut open {
                    None => open = Some(current),
                    // A tie: the later transition in recorded/stable order takes
                    // the state's place; no zero-length interval.
                    Some(o) if o.at == at => *o = current,
                    Some(o) if o.same_subject(&current) => o.refresh(&current),
                    Some(_) => {
                        let o = open.replace(current).expect("matched Some");
                        out.push(PendingInterval {
                            open: o,
                            end: Some((at, e.event_type.as_str())),
                            closers: vec![e],
                            end_evidence: Some(time_evidence(e, IntervalTimeBoundary::Transition)),
                        });
                    }
                }
            }
            if let Some(o) = open {
                out.push(PendingInterval {
                    open: o,
                    end: None,
                    closers: vec![],
                    end_evidence: None,
                });
            }
        }
        Shape::Span { end } => {
            let interruptions: Vec<(&'a Event, Timestamp)> = events
                .iter()
                .filter(|e| interrupts(rule, e))
                .filter_map(|&e| Some((e, e.ts_orig.at?)))
                .collect();
            for &e in events {
                if !rule.event_types.contains(&e.event_type.as_str()) {
                    continue;
                }
                let Some(at) = e.ts_orig.at else { continue };
                let recorded_end: Option<Timestamp> = e
                    .payload
                    .get(end)
                    .and_then(|v| serde_json::from_value(v.clone()).ok());
                let observed = recorded_end.map(|t| t.max(at));
                // An interruption inside the span ends it there: the first
                // one after its start, if that is before its observed end.
                let after = interruptions.partition_point(|(_, f)| *f <= at);
                let interrupted = interruptions
                    .get(after)
                    .filter(|(_, f)| observed.is_none_or(|o| *f < o));
                let (end, closers) = match interrupted {
                    Some(&(interruption, f)) => (
                        Some((f, interruption.event_type.as_str())),
                        vec![interruption],
                    ),
                    None => (observed.map(|o| (o, e.event_type.as_str())), vec![]),
                };
                out.push(PendingInterval {
                    open: Open::new(rule, e, at),
                    end_evidence: end.and_then(|(until, _)| {
                        if let Some(closer) = closers.first() {
                            Some(time_evidence(closer, IntervalTimeBoundary::Transition))
                        } else if recorded_end == Some(until) {
                            Some(time_evidence(e, IntervalTimeBoundary::ObservedEnd))
                        } else {
                            None
                        }
                    }),
                    end,
                    closers,
                });
            }
        }
    }
    out
}

/// The scope `event` is folded in: the one it names. A span carries its own
/// end, so one that names no scope still stands, alone; a transition that
/// names none has no scope.
fn scope_key(rule: &IntervalRule, event: &Event) -> Option<String> {
    state_transition::scope(&event.payload).or_else(|| {
        matches!(rule.shape, Shape::Span { .. }).then(|| sinex_model::record::stable(event))
    })
}

fn fold<'a>(rule: &IntervalRule, events: &[&'a Event]) -> Vec<PendingInterval<'a>> {
    // Each captured scope contains its transitions and matching interruptions.
    let mut scopes = BTreeMap::<String, Vec<&Event>>::new();
    for &event in events {
        if rule.event_types.contains(&event.event_type.as_str())
            && let Some(scope) = scope_key(rule, event)
        {
            scopes.entry(scope).or_default().push(event);
        }
    }
    for &interruption in events.iter().filter(|event| interrupts(rule, event)) {
        let scope = state_transition::scope(&interruption.payload);
        let per = Interruption::of(&interruption.event_type, &interruption.payload)
            .and_then(|kind| kind.neighbour().per);
        for (name, scoped) in &mut scopes {
            let shared_value = per.is_some_and(|field| {
                interruption
                    .payload
                    .get(field)
                    .and_then(Value::as_str)
                    .is_some_and(|value| {
                        scoped.iter().any(|event| {
                            event.payload.get(field).and_then(Value::as_str) == Some(value)
                        })
                    })
            });
            if (scope.as_ref() == Some(name) || shared_value)
                && !scoped.iter().any(|event| event.id == interruption.id)
            {
                scoped.push(interruption);
            }
        }
    }
    let mut result = Vec::new();
    for mut scoped in scopes.into_values() {
        if !scoped
            .iter()
            .any(|event| rule.event_types.contains(&event.event_type.as_str()))
        {
            continue;
        }
        scoped.sort_by_cached_key(|event| {
            (
                event.ts_orig.at,
                event.reading_order,
                sinex_model::record::stable(event),
            )
        });
        result.extend(fold_one(rule, &scoped));
    }
    result
}

mod machine;

pub struct StateIntervals;

#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum StateKey {
    Rule(crate::keys::RuleDayKey),
    Machine(machine::MachineKey),
}

impl Keyed for StateIntervals {
    type Key = StateKey;
    const NAME: &'static str = "state.intervals";
    const VERSION: u32 = 7;
    const USES_TIME_SETTINGS: bool = true;
    const INPUTS: &'static [&'static str] = INPUT_TYPES;
    const OUTPUTS: &'static [&'static str] = &[StateInterval::EVENT_TYPE];
    const OUTPUT_RANGES: &'static [OutputRange] = &[OutputRange {
        output_type: StateInterval::EVENT_TYPE,
        start_field: "started_at",
        end_field: "ended_at",
        open_field: None,
        fence_field: Some("fenced_at"),
    }];

    fn keys_for(&self, input: &KeyView<'_>, env: &Env) -> Vec<Self::Key> {
        let mut machine: Vec<_> = machine::keys(input, env)
            .into_iter()
            .map(StateKey::Machine)
            .collect();
        let Some(t) = input.ts_orig else {
            return vec![];
        };
        let Ok(day) = env.time_settings.day(t) else {
            return vec![];
        };
        machine.extend(affected_rules(input).map(|rule| {
            StateKey::Rule(crate::keys::RuleDayKey {
                state: rule.state_kind.into(),
                day,
            })
        }));
        machine
    }

    fn inputs(&self, key: &Self::Key, env: &Env) -> Option<InputQuery> {
        let StateKey::Rule(key) = key else {
            let StateKey::Machine(key) = key else {
                unreachable!()
            };
            return machine::inputs(key, env);
        };
        let r = rule(&key.state)?;
        let day = key.day;
        let start = env.time_settings.day_start(day).ok()?;
        let end = env.time_settings.day_end(day).ok()?;
        let kinds: Vec<_> = r.event_types.iter().map(|kind| Kind::all(kind)).collect();
        let interruptions: Vec<_> = r.ended_by.iter().map(|f| f.neighbour().clone()).collect();
        let mut inputs = kinds.clone();
        for kind in interruptions.iter().flat_map(|n| &n.kinds) {
            if !inputs.iter().any(|k| k.event_type == kind.event_type) {
                inputs.push(Kind::all(&kind.event_type));
            }
        }
        Some(match r.shape {
            Shape::AdjacentTransitions => InputQuery::new(
                inputs,
                InputRange::StateTransitions {
                    start,
                    end,
                    kinds,
                    subjects: r.subject,
                    interruptions,
                },
            ),
            Shape::Span { .. } => {
                let mut query = InputQuery::of(inputs, start, end);
                query.after = interruptions;
                query
            }
        })
    }

    fn compute(&self, key: &Self::Key, inputs: &[Event], env: &Env) -> Computed {
        let StateKey::Rule(key) = key else {
            let StateKey::Machine(key) = key else {
                unreachable!()
            };
            return machine::compute(key, inputs, env);
        };
        let Some(r) = rule(&key.state) else {
            return Computed::default();
        };
        let day = key.day;
        let (Ok(start), Ok(end)) = (
            env.time_settings.day_start(day),
            env.time_settings.day_end(day),
        ) else {
            return Computed::default();
        };
        let mut events: Vec<&Event> = inputs.iter().filter(|e| e.ts_orig.at.is_some()).collect();
        events.sort_by_key(|e| e.ts_orig.at);
        let mut waiting = false;
        let outputs: Vec<_> = fold(r, &events)
            .into_iter()
            .filter(|l| l.open.at >= start && l.open.at < end)
            .map(|mut interval| {
                if matches!(r.shape, Shape::Span { .. }) {
                    waiting |= interval.end.is_some_and(|(end, _)| end > env.now);
                    if interval.end.is_some_and(|(end, _)| end > env.now) {
                        interval.end_evidence = None;
                    }
                    interval.end = interval
                        .end
                        .map(|(end, kind)| (end.min(env.now).max(interval.open.at), kind));
                }
                waiting |= interval.end.is_none();
                to_event(r, interval)
            })
            .collect();
        Computed::from_outputs(outputs, waiting)
    }

    fn refresh_at(&self, inputs: &[Event], outputs: &[Event], env: &Env) -> Option<Timestamp> {
        let by_id: std::collections::HashMap<_, _> =
            inputs.iter().map(|input| (input.id, input)).collect();
        let mut next = None;
        for output in outputs {
            let Some(interval) = output.payload_as::<StateInterval>() else {
                continue;
            };
            if interval.ended_at != Some(env.now.max(interval.started_at)) {
                continue;
            }
            let Some(rule) = rule(&interval.state_kind) else {
                continue;
            };
            let Shape::Span { end } = rule.shape else {
                continue;
            };
            let Origin::Derived { parents } = &output.origin else {
                continue;
            };
            for parent in parents {
                let Some(input) = by_id.get(parent) else {
                    continue;
                };
                if !rule.event_types.contains(&input.event_type.as_str()) {
                    continue;
                }
                let observed = input
                    .payload
                    .get(end)
                    .and_then(|value| serde_json::from_value::<Timestamp>(value.clone()).ok());
                if let Some(observed) = observed.filter(|observed| *observed > env.now) {
                    next =
                        Some(next.map_or(observed, |previous: Timestamp| previous.min(observed)));
                }
            }
        }
        next
    }

    fn nearby_inputs(&self, input: &KeyView<'_>, env: &Env) -> Option<InputQuery> {
        // Output coverage finds earlier openings. A later day that only
        // refreshed one has no output to find. Its first transition depends
        // on this day, but subsequent transitions have their own predecessor.
        let stop = Interruption::of(input.event_type, input.payload);
        let types: Vec<_> = affected_rules(input)
            .filter(|rule| matches!(rule.shape, Shape::AdjacentTransitions))
            .flat_map(|rule| rule.event_types.iter().copied())
            .collect();
        if types.is_empty() {
            return None;
        }
        let scope = if stop == Some(Interruption::Suspend) && text(input.payload, "host").is_some()
        {
            // Suspend can interrupt every captured scope of the host.
            None
        } else {
            Some(state_transition::scope(input.payload)?)
        };
        let day = env.time_settings.day(input.ts_orig?).ok()?;
        let from = env.time_settings.day_end(day).ok()?;
        Some(InputQuery::new(
            types.into_iter().map(Kind::all).collect(),
            InputRange::FollowingTransitions { from, scope },
        ))
    }

    fn affected_ranges(&self, input: &KeyView<'_>, _: &Env) -> Vec<AffectedRange> {
        let Some(at) = input.ts_orig else {
            return vec![];
        };
        // A span carries both its ends. Only a transition or interruption
        // can change a state that began earlier, possibly on another day.
        let desktop = affected_rules(input)
            .filter(|rule| matches!(rule.shape, Shape::AdjacentTransitions))
            .map(|rule| rule.state_kind);
        machine::states(input.event_type)
            .iter()
            .copied()
            .chain(desktop)
            .map(|state| AffectedRange {
                output_type: StateInterval::EVENT_TYPE,
                key_field: Some(("state", state)),
                start: at,
                end: at,
            })
            .collect()
    }

    fn key_state(&self, _key: &Self::Key, _env: &Env) -> KeyState {
        // A state can stay open for days; joins read `ended_at`, not the key.
        KeyState::Open
    }
}

#[cfg(test)]
mod tests;
