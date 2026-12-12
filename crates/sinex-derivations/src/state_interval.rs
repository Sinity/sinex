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
//!   source): each span is one interval with its own observed end.
//!
//! Going AFK is an interruption: it ends focus and workspace at its own time.
//!
//! A transition is ended by the next one in its scope. One that names no
//! scope opens no interval: nothing could be matched to it, so its end could
//! never be learned, and the transition itself records what was observed.
//!
//! The key is the rule and the logical day. A key emits the intervals that
//! start inside its day; it reads the earliest transitions after the day to end
//! them. Admission marks an open interval's key through its coverage.
//! Its starting record identifies it even as its end moves.
use crate::derived_event::derived;
use crate::{Computed, Env, InputQuery, InputRange, KeyState, KeyView, Keyed, Kind, Neighbour};
use serde_json::Value;
use sinex_model::derivation::{AffectedRange, OutputRange};
use sinex_model::event_types::{IntervalTimeBoundary, IntervalTimeEvidence, StateInterval};
use sinex_model::state_transition::{
    self, Fold, Interruption, Order, Run, SubjectField, Transitions,
};
use sinex_model::{Event, EventPayload, Timestamp};
use std::collections::BTreeMap;
use std::ops::Range;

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

impl IntervalRule {
    fn transitions(&self) -> Transitions {
        Transitions {
            kinds: self
                .event_types
                .iter()
                .map(|kind| Kind::all(kind))
                .collect(),
            subjects: self.subject,
            interruptions: self.ended_by,
        }
    }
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

pub(crate) fn time_evidence(event: &Event, boundary: IntervalTimeBoundary) -> IntervalTimeEvidence {
    IntervalTimeEvidence {
        parent: event.id,
        boundary,
        quality: event.ts_orig.quality,
    }
}

fn interval_id(state_kind: &str, run: &Run<&Event>) -> String {
    let start = run.start;
    if let Some(key) = &start.equivalence_key {
        let key = sinex_model::record::scoped_key(&start.source, &start.event_type, &key.0);
        return format!("{state_kind}:key:{key}");
    }
    let subject = run.subject.as_deref().unwrap_or("unknown-subject");
    let (location, output_index) = start
        .location()
        .expect("a keyless interval start comes from a record location");
    format!(
        "{state_kind}:{subject}:{}:{}:{output_index}",
        location.material, location.record_offset
    )
}

/// Projection reads the display fields only after the fold has decided
/// membership. A refresh is a parent exactly when it changes those fields.
fn project<'a>(rule: &IntervalRule, run: Run<&'a Event>) -> (StateInterval, Vec<&'a Event>) {
    let attributes_of = |event: &Event| -> BTreeMap<_, _> {
        rule.attributes
            .iter()
            .filter_map(|&field| {
                let value = match field {
                    "host" => state_transition::host(&event.payload).map(str::to_owned),
                    _ => scalar(&event.payload, field),
                }?;
                Some((field.to_owned(), value))
            })
            .collect()
    };
    let mut attributes = attributes_of(run.start);
    let mut label = (rule.label)(&run.start.payload);
    let mut parents = vec![run.start];
    for &event in &run.refreshes {
        let next = attributes_of(event);
        let next_label = (rule.label)(&event.payload);
        // Host is routing evidence. Its absence withdraws the previous host.
        let lost_host = !next.contains_key("host") && attributes.remove("host").is_some();
        if lost_host
            || (next_label.is_some() && next_label != label)
            || next
                .iter()
                .any(|(key, value)| attributes.get(key) != Some(value))
        {
            parents.push(event);
        }
        label = next_label.or(label);
        attributes.extend(next);
    }
    let (ended_at, witness, ended_at_evidence) = match rule.shape {
        Shape::AdjacentTransitions => {
            parents.extend(run.closer);
            (
                run.closer.and_then(|e| e.ts_orig.at),
                run.closer,
                run.closer
                    .map(|e| time_evidence(e, IntervalTimeBoundary::Transition)),
            )
        }
        Shape::Span { end } => {
            let recorded: Option<Timestamp> = run
                .start
                .payload
                .get(end)
                .and_then(|v| serde_json::from_value(v.clone()).ok());
            (
                recorded.map(|t| t.max(run.at)),
                recorded.map(|_| run.start),
                recorded
                    .filter(|t| *t >= run.at)
                    .map(|_| time_evidence(run.start, IntervalTimeBoundary::ObservedEnd)),
            )
        }
    };
    let interval = StateInterval {
        interval_id: interval_id(rule.state_kind, &run),
        state_kind: rule.state_kind.to_owned(),
        subject_id: run.subject,
        label,
        started_at: run.at,
        ended_at,
        started_at_evidence: Some(time_evidence(run.start, IntervalTimeBoundary::Transition)),
        ended_at_evidence,
        fenced_at: None,
        start_event_type: run.start.event_type.clone(),
        end_event_type: witness.map(|e| e.event_type.clone()),
        attributes,
    };
    (interval, parents)
}

fn fold<'a>(
    rule: &IntervalRule,
    events: &'a [Event],
    day: Range<Timestamp>,
) -> Vec<Run<&'a Event>> {
    match rule.shape {
        Shape::AdjacentTransitions => {
            let transitions = rule.transitions();
            let mut steps = events
                .iter()
                .filter_map(|event| {
                    transitions.step(Order::of(event)?, event, &event.event_type, &event.payload)
                })
                .collect();
            let mut fold = Fold::new(day);
            fold.advance(&mut steps);
            fold.finish().collect()
        }
        Shape::Span { .. } => {
            // A span without a scope stands alone. Preserve scope and record order.
            let mut spans: Vec<_> = events
                .iter()
                .filter(|e| rule.event_types.contains(&e.event_type.as_str()))
                .filter_map(|e| {
                    let order = Order::of(e)?;
                    if !day.contains(&order.at) {
                        return None;
                    }
                    let name = state_transition::scope(&e.payload)
                        .unwrap_or_else(|| sinex_model::record::stable(e));
                    Some(((name, order), e))
                })
                .collect();
            spans.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            spans
                .into_iter()
                .map(|((_, order), start)| Run {
                    start,
                    at: order.at,
                    subject: state_transition::subject(rule.subject, &start.payload),
                    refreshes: vec![],
                    closer: None,
                })
                .collect()
        }
    }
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
    const VERSION: u32 = 8;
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
        let rule = r.transitions();
        Some(match r.shape {
            Shape::AdjacentTransitions => InputQuery::new(
                rule.inputs(),
                InputRange::StateTransitions { start, end, rule },
            ),
            Shape::Span { .. } => InputQuery::of(rule.kinds, start, end),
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
        let mut wait = None;
        let outputs: Vec<_> = fold(r, inputs, start..end)
            .into_iter()
            .map(|run| {
                let (mut interval, parents) = project(r, run);
                if matches!(r.shape, Shape::Span { .. })
                    && let Some(end) = interval.ended_at
                    && end > env.now
                {
                    wait.get_or_insert_with(|| crate::Wait::on(key))
                        .schedule(end);
                    interval.ended_at_evidence = None;
                    interval.ended_at = Some(env.now.max(interval.started_at));
                }
                if interval.ended_at.is_none() {
                    wait.get_or_insert_with(|| crate::Wait::on(key));
                }
                derived(&interval, StateIntervals::NAME, parents)
            })
            .collect();
        Computed::from_outputs(outputs, wait)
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
        let scope = match stop {
            // A suspend can interrupt every captured scope of the host.
            Some(Interruption::Suspend) => {
                input.payload.get("host")?.as_str()?;
                None
            }
            _ => Some(state_transition::scope(input.payload)?),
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
