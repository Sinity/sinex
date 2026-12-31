//! Hourly operator windows, cross-day sessions and elementary agency cues.
//! Focus, commands, visits and copies describe context; they do not establish
//! who generated it. Physical input requires recorded non-virtual provenance.
//!
//! Focus, plays, visits, copies and rest are read as each source recorded
//! them ([`crate::observed`]); commands as fused commands plus the command
//! records no fused command joins, so a command two shells saw counts once.
use crate::derived_event::derived;
use crate::keys::HourKey;
use crate::observed::{FOCUS, PLAYS, REST};
use crate::{Computed, Env, InputQuery, KeyState, KeyView, Keyed};
use serde_json::{Value, json};
use sinex_model::clock::IntervalKind;
use sinex_model::event_types::activity::{ActivityCounts, CitedReading};
use sinex_model::record::stable;
use sinex_model::{Event, Timestamp};
use std::collections::BTreeMap;

mod coverage;
pub use coverage::{InputCoverage, InputCoverageKey};
mod cues;
mod sessions;
mod spans;
mod windows;
pub use sessions::{ActivityProfile, ActivitySessionKey, ActivitySessions};
pub use spans::ActivitySpans;
pub use windows::ActivityWindows;

pub const GAP_NS: i128 = 300 * SECOND;
pub(crate) const SECOND: i128 = 1_000_000_000;
const BOUT_NS: i128 = 30 * SECOND;

const INPUTS: &[&str] = &[
    "key.pressed",
    "pointer.button",
    "pointer.moved",
    "pointer.scrolled",
    "presence.span",
    "window.span",
    "command.fused",
    "command.reported",
    "command.executed",
    "command.imported",
    "browser.visit",
    "browser.history_entry",
    "link.followed",
    "clipboard.copied",
    "music.played",
    "player.changed",
    "health.record",
    "state.interval",
    "journal.entry",
    "work.act",
    "input.coverage",
    "operator_log.entry",
];

pub(crate) fn timestamp(ns: i128) -> Timestamp {
    Timestamp::from_unix_ns(ns).expect("an instant within a recorded interval")
}

pub(crate) fn cite(event: &Event) -> CitedReading {
    CitedReading {
        event: event.id,
        record: stable(event),
        event_type: event.event_type.clone(),
        source: event.source.clone(),
    }
}

/// Unknown devices or source scopes are kept separate from known hosts.
pub(crate) fn scope(payload: &Value, kind: &str) -> String {
    if let Some(scope) = payload
        .get("scope")
        .or_else(|| payload.pointer("/extra/scope"))
        .and_then(Value::as_str)
        .filter(|scope| !scope.is_empty())
    {
        return scope.to_owned();
    }
    let host = [
        "/fields/host",
        "/host",
        "/hostname",
        "/machine",
        "/attributes/host",
        "/extra/host",
    ]
    .iter()
    .find_map(|path| payload.pointer(path).and_then(Value::as_str))
    .filter(|host| !host.is_empty());
    let seat = payload
        .pointer("/fields/seat")
        .or_else(|| payload.pointer("/extra/seat"))
        .or_else(|| payload.pointer("/attributes/seat"))
        .or_else(|| payload.get("seat"))
        .and_then(Value::as_str);
    if let Some(host) = host {
        return json!(["host", host, seat]).to_string();
    }
    let subject = ["bucket", "session", "record"]
        .iter()
        .find_map(|field| payload.get(*field).and_then(Value::as_str));
    json!(["unknown", kind, subject]).to_string()
}

fn geometry(kind: &str, payload: &Value, start: Timestamp) -> Option<(i128, i128)> {
    let end = IntervalKind::of(kind)
        .and_then(|kind| kind.end.at(start, payload))
        .unwrap_or(start);
    (end >= start).then_some((start.unix_ns(), end.unix_ns()))
}

/// The state intervals read: absence, and window focus.
const STATES: &[&str] = &[
    "desktop.lock",
    "desktop.display",
    "machine.suspend",
    "desktop.focus",
];

// A window can only originate with an operator act. Absence and focus
// change its geometry; other context is read only after we know its bounds.
const SUPPORT: &[&str] = &[
    "key.pressed",
    "pointer.button",
    "pointer.moved",
    "pointer.scrolled",
    "work.act",
    "operator_log.entry",
    "window.span",
    "state.interval",
    "health.record",
    "journal.entry",
];

const SPAN_INPUTS: &[&str] = &[
    "key.pressed",
    "pointer.button",
    "pointer.moved",
    "pointer.scrolled",
    "work.act",
    "operator_log.entry",
    "window.span",
    "state.interval",
    "health.record",
    "journal.entry",
    "presence.span",
    "music.played",
    "player.changed",
    "input.coverage",
];

fn evidence(types: &[&'static str], delegated: bool) -> Vec<crate::Kind> {
    use crate::Kind;
    types
        .iter()
        .flat_map(|&kind| match kind {
            "key.pressed" | "pointer.button" | "pointer.moved" | "pointer.scrolled" => vec![Kind {
                nested: vec![
                    (vec!["extra".into(), "layer".into()], json!("evdev")),
                    (vec!["extra".into(), "virtual".into()], json!(false)),
                ],
                ..Kind::all(kind)
            }],
            "work.act" => {
                let mut acts = vec![Kind::only(kind, &[("agency", "operator")])];
                if delegated {
                    acts.push(Kind::only(kind, &[("agency", "delegated")]));
                }
                acts
            }
            "state.interval" => vec![
                Kind::only(kind, &[("state_kind", "desktop.focus")]),
                Kind::only(kind, &[("state_kind", "desktop.lock"), ("label", "locked")]),
                Kind::only(kind, &[("state_kind", "desktop.display"), ("label", "off")]),
                Kind::only(
                    kind,
                    &[("state_kind", "machine.suspend"), ("label", "suspended")],
                ),
            ],
            _ => kinds(&[kind]),
        })
        .collect()
}

static SPAN_EVIDENCE: std::sync::LazyLock<Vec<crate::Kind>> =
    std::sync::LazyLock::new(|| evidence(SPAN_INPUTS, true));
static WINDOW_SUPPORT: std::sync::LazyLock<Vec<crate::Kind>> =
    std::sync::LazyLock::new(|| evidence(SUPPORT, false));

fn kinds(types: &[&'static str]) -> Vec<crate::Kind> {
    types
        .iter()
        .flat_map(|kind| match *kind {
            "journal.entry" => vec![crate::Kind::only(kind, &[("identifier", "systemd-sleep")])],
            "state.interval" => STATES
                .iter()
                .map(|state| crate::Kind::only(kind, &[("state_kind", state)]))
                .collect(),
            "health.record" => REST.kinds(),
            _ => vec![crate::Kind::all(kind)],
        })
        .collect()
}

fn hours(input: &KeyView<'_>, env: &Env, selectors: &[crate::Kind]) -> Vec<HourKey> {
    if !selectors
        .iter()
        .any(|kind| kind.admits(input.event_type, input.payload))
    {
        return vec![];
    }
    let Some(start) = input.ts_orig else {
        return vec![];
    };
    let Some((from, until)) = geometry(input.event_type, input.payload, start) else {
        return vec![];
    };
    // The adjacent partitions see connections across their edges, including
    // late input that changes a continuation flag.
    let mut hour = env
        .time_settings
        .hour_start(timestamp(from - GAP_NS))
        .unwrap();
    let last = until + GAP_NS;
    let mut keys = Vec::new();
    while hour.unix_ns() <= last {
        keys.push(HourKey { hour });
        let Ok(next) = env.time_settings.hour_end(hour) else {
            break;
        };
        hour = next;
    }
    keys
}

fn partition(key: &HourKey, env: &Env) -> Option<(i128, i128)> {
    let start = key.hour;
    Some((
        start.unix_ns(),
        env.time_settings.hour_end(start).ok()?.unix_ns(),
    ))
}

fn inputs(key: &HourKey, env: &Env, selectors: &[crate::Kind]) -> Option<InputQuery> {
    let (from, until) = partition(key, env)?;
    let mut query = InputQuery::of(
        selectors.to_vec(),
        timestamp(from - GAP_NS),
        timestamp(until + GAP_NS),
    );
    query.intervals = query
        .event_types()
        .iter()
        .filter_map(|kind| IntervalKind::of(kind))
        .collect();
    Some(query.with_next_reports())
}

fn key_state(key: &HourKey, env: &Env) -> KeyState {
    match partition(key, env) {
        Some((_, until)) if env.now.unix_ns() >= until + GAP_NS => KeyState::Closed,
        Some(_) => KeyState::Open,
        None => KeyState::Closed,
    }
}

fn counts<'a>(
    events: impl IntoIterator<Item = &'a Event>,
    from: i128,
    until: i128,
) -> ActivityCounts {
    let mut counts = ActivityCounts::default();
    let mut seen = std::collections::BTreeSet::new();
    for event in events {
        if !event
            .ts_orig
            .at
            .is_some_and(|at| from <= at.unix_ns() && at.unix_ns() < until)
            || !seen.insert(stable(event))
        {
            continue;
        }
        *counts.records.entry(event.event_type.clone()).or_default() += 1;
        *counts.sources.entry(event.source.clone()).or_default() += 1;
        // A fused record was observed by each of its members' sources.
        if let Some(members) = event.payload.get("members").and_then(Value::as_array) {
            let observers: std::collections::BTreeSet<_> = members
                .iter()
                .filter_map(|m| m.get("source").and_then(Value::as_str))
                .collect();
            for observer in observers {
                *counts.observers.entry(observer.into()).or_default() += 1;
            }
        }
    }
    counts
}

pub(crate) fn union_ranges(mut ranges: Vec<(i128, i128)>) -> Vec<(i128, i128)> {
    ranges.sort_unstable();
    let mut union: Vec<(i128, i128)> = Vec::new();
    for (start, end) in ranges {
        if end < start {
            continue;
        }
        if let Some((_, latest)) = union.last_mut()
            && start <= *latest
        {
            *latest = (*latest).max(end);
        } else {
            union.push((start, end));
        }
    }
    union
}

pub(crate) fn union_seconds(ranges: Vec<(i128, i128)>) -> f64 {
    union_ranges(ranges)
        .into_iter()
        .map(|(start, end)| (end - start) as f64 / SECOND as f64)
        .sum()
}

#[cfg(test)]
mod tests;
