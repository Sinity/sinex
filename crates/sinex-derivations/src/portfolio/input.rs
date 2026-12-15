//! Physical input bouts and coverage-qualified daily workload.
use crate::activity::{SECOND, union_seconds};
use crate::derived_event::derived;
use crate::keys::DayScopeKey;
use crate::{Computed, Env, InputQuery, KeyState, KeyView, Keyed};
use serde_json::{Value, json};
use sinex_model::event_types::portfolio::{InputBout, InputWorkload};
use sinex_model::record::stable;
use sinex_model::{Event, Timestamp};

const KINDS: &[&str] = &[
    "key.pressed",
    "pointer.button",
    "pointer.moved",
    "pointer.scrolled",
    "input.coverage",
];
/// Input points closer than this belong to one bout; a day reads this far
/// past each of its ends to find the bouts that cross them.
const BOUT_MARGIN: i128 = 30 * SECOND;
fn at(payload: &Value, field: &str) -> Option<Timestamp> {
    serde_json::from_value(payload.get(field)?.clone()).ok()
}
fn physical(event: &Event) -> bool {
    event
        .payload
        .pointer("/extra/layer")
        .and_then(Value::as_str)
        == Some("evdev")
        && event
            .payload
            .pointer("/extra/virtual")
            .and_then(Value::as_bool)
            == Some(false)
}
fn scope(payload: &Value, kind: &str) -> String {
    crate::activity::scope(payload, kind)
}

pub struct InputWorkloads;
impl Keyed for InputWorkloads {
    type Key = DayScopeKey;
    const NAME: &'static str = "input.workloads";
    const VERSION: u32 = 1;
    const USES_TIME_SETTINGS: bool = true;
    const INPUTS: &'static [&'static str] = KINDS;
    const OUTPUTS: &'static [&'static str] = &["input.bout", "input.workload"];
    fn keys_for(&self, input: &KeyView<'_>, env: &Env) -> Vec<Self::Key> {
        let Some(start) = input.ts_orig else {
            return vec![];
        };
        let until = at(input.payload, "ended_at").unwrap_or(start);
        // Each day reads its neighbours' input within the bout margin, so a
        // point that close to a boundary changes both days.
        let (Ok(first), Ok(last)) = (
            Timestamp::from_unix_ns(start.unix_ns() - BOUT_MARGIN),
            Timestamp::from_unix_ns(until.unix_ns() + BOUT_MARGIN),
        ) else {
            return vec![];
        };
        let (Ok(mut day), Ok(last)) = (env.time_settings.day(first), env.time_settings.day(last))
        else {
            return vec![];
        };
        let scope = scope(input.payload, input.event_type);
        let mut keys = vec![];
        loop {
            keys.push(DayScopeKey {
                day,
                scope: scope.clone(),
            });
            if day >= last {
                break;
            }
            let Ok(next) = day.tomorrow() else { break };
            day = next;
        }
        keys
    }
    fn inputs(&self, key: &Self::Key, env: &Env) -> Option<InputQuery> {
        let day = key.day;
        let start = env.time_settings.day_start(day).ok()?;
        let end = env.time_settings.day_end(day).ok()?;
        let mut query = InputQuery::window(
            KINDS,
            Timestamp::from_unix_ns(start.unix_ns() - BOUT_MARGIN).ok()?,
            Timestamp::from_unix_ns(end.unix_ns() + BOUT_MARGIN).ok()?,
        );
        query.intervals = crate::overlapping(&["input.coverage"]);
        Some(query)
    }
    fn key_state(&self, key: &Self::Key, env: &Env) -> KeyState {
        let end = env.time_settings.day_end(key.day).ok();
        if end.is_some_and(|end| end <= env.now) {
            KeyState::Closed
        } else {
            KeyState::Open
        }
    }
    fn compute(&self, key: &Self::Key, inputs: &[Event], env: &Env) -> Computed {
        let day = key.day.to_string();
        let captured_scope = key.scope.as_str();
        let date = key.day;
        let (Ok(start), Ok(end)) = (
            env.time_settings.day_start(date),
            env.time_settings.day_end(date),
        ) else {
            return Computed::default();
        };
        let mut points: Vec<_> = inputs
            .iter()
            .filter(|event| {
                event.event_type != "input.coverage"
                    && physical(event)
                    && scope(&event.payload, &event.event_type) == captured_scope
            })
            .filter_map(|event| Some((event.ts_orig.at?, event)))
            .collect();
        points.sort_by_cached_key(|(at, event)| (*at, stable(event)));
        let coverage: Vec<_> = inputs
            .iter()
            .filter(|event| {
                event.event_type == "input.coverage"
                    && scope(&event.payload, &event.event_type) == captured_scope
            })
            .filter_map(|event| {
                Some((
                    event,
                    at(&event.payload, "started_at")?,
                    at(&event.payload, "ended_at")?,
                ))
            })
            .filter(|(_, from, until)| *until > start && *from < end)
            .collect();
        let mut groups: Vec<Vec<(Timestamp, &Event)>> = vec![];
        for point in points {
            if groups.last().is_none_or(|group| {
                point.0.unix_ns() - group.last().unwrap().0.unix_ns() > BOUT_MARGIN
            }) {
                groups.push(vec![])
            }
            groups.last_mut().unwrap().push(point);
        }
        let mut outputs = vec![];
        let mut keys = 0;
        let mut pointers = 0;
        let mut support = vec![];
        let mut typing = vec![];
        let mut parents = vec![];
        let mut bouts = 0;
        for group in groups {
            let from = group[0].0.max(start);
            let until = group.last().unwrap().0.min(end);
            let counted: Vec<_> = group
                .iter()
                .filter(|(at, _)| *at >= start && *at < end)
                .collect();
            if counted.is_empty() && until <= from {
                continue;
            }
            let key_instants: Vec<_> = counted
                .iter()
                .filter(|(_, event)| event.event_type == "key.pressed")
                .map(|(at, _)| *at)
                .collect();
            let count = key_instants.len() as u64;
            let pointer_events = counted.len() as u64 - count;
            keys += count;
            pointers += pointer_events;
            bouts += 1;
            if until > from {
                support.push((from.unix_ns(), until.unix_ns()))
            }
            for pair in key_instants.windows(2) {
                if pair[1].unix_ns() - pair[0].unix_ns() < 2 * SECOND && pair[1] > pair[0] {
                    typing.push((pair[0], pair[1]));
                }
            }
            parents.extend(group.iter().map(|(_, event)| *event));
            outputs.push(derived(
                &InputBout {
                    bout: json!([captured_scope, day, stable(group[0].1)]).to_string(),
                    scope: captured_scope.into(),
                    day: day.clone(),
                    started_at: from,
                    ended_at: until,
                    key_presses: count,
                    pointer_events,
                    key_instants,
                    profile: "physical-input/v1".into(),
                },
                Self::NAME,
                group.iter().map(|(_, event)| *event),
            ));
        }
        if parents.is_empty() && coverage.is_empty() {
            return Computed::default();
        }
        let covered = union_seconds(
            coverage
                .iter()
                .map(|(_, from, until)| (from.max(&start).unix_ns(), until.min(&end).unix_ns()))
                .collect(),
        );
        let total = (end.unix_ns() - start.unix_ns()) as f64 / SECOND as f64;
        let supported_seconds = union_seconds(support);
        let typing_seconds = (keys >= 200).then(|| {
            union_seconds(
                typing
                    .iter()
                    .map(|(a, b)| (a.unix_ns(), b.unix_ns()))
                    .collect(),
            )
        });
        parents.extend(coverage.iter().map(|(event, _, _)| *event));
        outputs.push(derived(
            &InputWorkload {
                scope: captured_scope.into(),
                day: day.clone(),
                period_start: start,
                period_end: end,
                key_presses: keys,
                pointer_events: pointers,
                bouts,
                supported_seconds,
                coverage_seconds: covered,
                missing_seconds: (total - covered).max(0.0),
                typing_intervals: typing,
                typing_seconds,
                estimation: if keys >= 200 {
                    "estimated"
                } else {
                    "fewer_than_200_key_presses"
                }
                .into(),
                coverage: if covered >= total {
                    "observed"
                } else if covered > 0.0 {
                    "partial"
                } else {
                    "unknown"
                }
                .into(),
                profile: "physical-input/v1".into(),
            },
            Self::NAME,
            parents,
        ));
        // An open day changes with the clock until it closes.
        Computed::from_outputs(
            outputs,
            (end > env.now).then_some(crate::Wait {
                refresh_at: Some(end),
            }),
        )
    }
}
