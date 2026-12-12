//! Work is keyed by recorded tasks, pull requests or repository branches. Session lifetimes do not
//! create operator time; every act, episode and resume pack is a stored event.
use crate::activity::{SECOND, cite, union_seconds};
use crate::derived_event::derived;
use crate::observed::{REST, is_sleep, sleep_kinds};
use crate::{Computed, Env, InputQuery, InputRange, KeyState, KeyView, Keyed, Kind};
use serde_json::{Value, json};
use sinex_model::derivation::{AffectedRange, OutputRange};
use sinex_model::event_types::{activity::Agency, work::*};
use sinex_model::record::stable;
use sinex_model::{Event, Timestamp};
use std::collections::{BTreeMap, BTreeSet};

/// Only structured fields supply objectives; prose and command strings never do.

fn objective(metadata: &Value) -> Option<Objective> {
    let repository = metadata["repo"]
        .as_str()
        .filter(|value| !value.is_empty())?;
    for kind in ["task", "pull_request"] {
        let candidates: BTreeSet<_> = metadata["objectives"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|link| link["kind"] == kind)
            .filter(|link| link["repository"].as_str() == Some(repository))
            .filter_map(|link| link["reference"].as_str().filter(|value| !value.is_empty()))
            .collect();
        if !candidates.is_empty() {
            return (candidates.len() == 1).then(|| Objective {
                kind: kind.into(),
                reference: (*candidates.first().unwrap()).into(),
                repository: repository.into(),
            });
        }
    }
    Some(Objective {
        kind: "branch".into(),
        reference: metadata["branch"]
            .as_str()
            .filter(|value| !value.is_empty())?
            .into(),
        repository: repository.into(),
    })
}

mod snapshot;

#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionKey {
    pub session: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpisodeKey {
    pub episode: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WakeKey {
    pub start: Timestamp,
}

pub struct WorkActs;
impl Keyed for WorkActs {
    type Key = SessionKey;
    const NAME: &'static str = "work.acts";
    const VERSION: u32 = 7;
    const INPUTS: &'static [&'static str] = &["polylogue.work_snapshot"];
    const OUTPUTS: &'static [&'static str] = &["work.act", "work.coverage"];
    fn keys_for(&self, input: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        input
            .payload
            .get("session")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(|id| {
                vec![SessionKey {
                    session: id.to_owned(),
                }]
            })
            .unwrap_or_default()
    }
    fn inputs(&self, key: &Self::Key, _: &Env) -> Option<InputQuery> {
        Some(
            InputQuery::new(
                vec![Kind::all("polylogue.work_snapshot")],
                InputRange::All {
                    unknown_times: true,
                },
            )
            .only("session", json!(key.session)),
        )
    }
    fn compute(&self, key: &Self::Key, inputs: &[Event], _: &Env) -> Computed {
        snapshot::compute(&key.session, inputs)
    }
}

fn episode_kind(episode: &Value) -> Kind {
    let mut kind = Kind::all("work.act");
    kind.equal.push(("episode".into(), episode.clone()));
    kind
}

/// The state kinds whose intervals can mean the operator left: a locked
/// session, a display off, a suspended machine. An episode reads these and
/// no other state, so the runs of units and the focus history never reach it.
const ABSENCE_STATES: &[&str] = &["desktop.lock", "desktop.display", "machine.suspend"];

fn absence_states() -> impl Iterator<Item = Kind> {
    ABSENCE_STATES
        .iter()
        .map(|state| Kind::only("state.interval", &[("state_kind", state)]))
}

const DORMANCY_NS: i128 = 14 * 86_400 * SECOND;

pub struct WorkEpisodes;
impl Keyed for WorkEpisodes {
    type Key = EpisodeKey;
    const NAME: &'static str = "work.episodes";
    const VERSION: u32 = 7;
    const INPUTS: &'static [&'static str] = &["work.act", "state.interval", "health.record"];
    const OUTPUTS: &'static [&'static str] =
        &["work.episode", "work.suspension", "work.resumption"];
    const OUTPUT_RANGES: &'static [OutputRange] = &[OutputRange {
        output_type: "work.episode",
        start_field: "started_at",
        end_field: "last_activity",
        open_field: None,
        fence_field: None,
    }];
    fn keys_for(&self, input: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        if input.event_type != "work.act" {
            return vec![];
        }
        input
            .payload
            .get("episode")
            .and_then(Value::as_str)
            .map(|id| {
                vec![EpisodeKey {
                    episode: id.to_owned(),
                }]
            })
            .unwrap_or_default()
    }
    fn affected_ranges(&self, input: &KeyView<'_>, _: &Env) -> Vec<AffectedRange> {
        // Admission asks this for every state interval it stores, and nearly
        // all of them are unit runs.
        if input.event_type == "state.interval"
            && !input.payload["state_kind"]
                .as_str()
                .is_some_and(|state| ABSENCE_STATES.contains(&state))
        {
            return vec![];
        }
        input
            .ts_orig
            .map(|at| {
                vec![AffectedRange {
                    key_field: None,
                    output_type: "work.episode",
                    start: Timestamp::from_unix_ns(at.unix_ns() - DORMANCY_NS)
                        .unwrap_or(Timestamp(time::PrimitiveDateTime::MIN.assume_utc())),
                    end: input
                        .payload
                        .get(if input.event_type == "health.record" {
                            "end"
                        } else {
                            "ended_at"
                        })
                        .and_then(|value| serde_json::from_value::<Timestamp>(value.clone()).ok())
                        .unwrap_or(at),
                }]
            })
            .unwrap_or_default()
    }
    fn inputs(&self, key: &Self::Key, _: &Env) -> Option<InputQuery> {
        let mut kinds = vec![Kind::all("work.act")];
        kinds.extend(absence_states());
        kinds.extend(REST.kinds());
        let mut query = InputQuery::new(
            kinds,
            InputRange::Extent {
                kinds: vec![episode_kind(&json!(key.episode))],
            },
        );
        query.after.push(crate::Neighbour {
            kinds: vec![Kind::only("work.act", &[("agency", "operator")])],
            per: None,
            count: 1,
            lifetime: None,
        });
        query.after.push(crate::Neighbour {
            kinds: REST.kinds(),
            per: None,
            count: 1,
            lifetime: None,
        });
        query.after.push(crate::Neighbour {
            kinds: ABSENCE_STATES
                .iter()
                .flat_map(|state| {
                    ["locked", "off", "suspended"]
                        .into_iter()
                        .map(move |label| {
                            Kind::only("state.interval", &[("state_kind", state), ("label", label)])
                        })
                })
                .collect(),
            per: Some("subject_id"),
            count: 1,
            lifetime: None,
        });
        query.intervals = crate::overlapping(&["state.interval"]);
        query.intervals.extend(REST.intervals());
        Some(query)
    }
    fn key_state(&self, _: &Self::Key, _: &Env) -> KeyState {
        KeyState::Open
    }
    fn compute(&self, key: &Self::Key, inputs: &[Event], env: &Env) -> Computed {
        let mut acts: Vec<_> = inputs
            .iter()
            .filter_map(|event| Some((event, event.payload_as::<WorkAct>()?)))
            .collect();
        acts.sort_by_cached_key(|(event, act)| (act.at, stable(event)));
        let group: Vec<_> = acts
            .iter()
            .filter(|(_, act)| {
                Some(key.episode.as_str()) == act.episode.as_deref() && act.episode.is_some()
            })
            .collect();
        let (Some((_, first)), Some(_)) = (group.first().copied(), group.last().copied()) else {
            return Computed::default();
        };
        let episode = first.episode.clone().expect("objective key");
        let last_activity = group
            .iter()
            .map(|(_, act)| act.ended_at.unwrap_or(act.at))
            .max()
            .unwrap();
        let dormant_at = Timestamp::from_unix_ns(last_activity.unix_ns() + DORMANCY_NS).ok();
        let dormant = dormant_at.is_some_and(|until| env.now >= until);
        let mut parents: Vec<_> = group.iter().map(|(event, _)| *event).collect();
        let mut outputs = Vec::new();
        let mut suspensions = Vec::new();
        let mut resumptions = Vec::new();
        let mut absorbed_excursions = 0;
        let operator: Vec<_> = group
            .iter()
            .filter(|(_, act)| act.agency == Agency::Operator)
            .copied()
            .collect();
        let mut pending = false;
        for (index, (before_event, before)) in operator.iter().enumerate() {
            let after = operator.get(index + 1).copied();
            let until = after.map_or_else(
                || dormant_at.unwrap_or(env.now).min(env.now),
                |(_, act)| act.at,
            );
            let between: Vec<_> = acts
                .iter()
                .filter(|(_, act)| {
                    act.agency == Agency::Operator
                        && act.at > before.at
                        && act.at <= until
                        && act.episode.as_deref().is_some_and(|other| other != episode)
                        && after.is_none_or(|(_, next)| act.at < next.at)
                })
                .collect();
            let absence: Vec<_> = inputs
                .iter()
                .filter(|event| {
                    let Some(start) = event.ts_orig.at else {
                        return false;
                    };
                    start > before.at
                        && start <= until
                        && after.is_none_or(|(_, next)| start < next.at)
                        && (REST.admits(&event.event_type, &event.payload)
                            || (event.event_type == "state.interval"
                                && before.machine.as_ref().is_some_and(|host| {
                                    event
                                        .payload
                                        .pointer("/attributes/host")
                                        .and_then(Value::as_str)
                                        == Some(host.as_str())
                                })
                                && matches!(
                                    event.payload["label"].as_str(),
                                    Some("locked" | "suspended" | "off")
                                )))
                })
                .collect();
            let first_switch = between.first().map(|(event, act)| (act.at, *event, "self"));
            let first_absence = absence
                .iter()
                .filter_map(|event| Some((event.ts_orig.at?, *event, "absence")))
                .min_by_key(|(at, event, _)| (*at, stable(event)));
            let Some((suspended_at, trigger, source)) = first_switch
                .into_iter()
                .chain(first_absence)
                .min_by_key(|(at, event, _)| (*at, stable(event)))
            else {
                continue;
            };
            if absence.is_empty()
                && after.is_some_and(|(_, next)| {
                    next.at.unix_ns() - suspended_at.unix_ns() < 30 * SECOND
                })
            {
                // The episode itself is the only record of this excursion.
                // Its evidence follows the same lifecycle as a suspension's.
                parents.extend(between.iter().map(|(event, _)| *event));
                absorbed_excursions += 1;
                continue;
            }
            let suspension = json!([episode, before.act, stable(trigger)]).to_string();
            let boundary: Vec<_> = [*before_event]
                .into_iter()
                .chain(after.map(|(event, _)| *event))
                .chain(between.iter().map(|(event, _)| *event))
                .chain(absence.iter().copied())
                .collect();
            outputs.push(derived(
                &WorkSuspension {
                    suspension: suspension.clone(),
                    episode: episode.clone(),
                    suspended_at,
                    returned_at: after.map(|(_, act)| act.at),
                    interruption_source: source.into(),
                    away_s: after.map(|(_, act)| {
                        (act.at.unix_ns() - suspended_at.unix_ns()) as f64 / SECOND as f64
                    }),
                    intervening_episodes: between
                        .iter()
                        .filter_map(|(_, act)| act.episode.clone())
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect(),
                    absorbed_excursions: 0,
                },
                Self::NAME,
                boundary.iter().copied(),
            ));
            if let Some((event, act)) = after {
                outputs.push(derived(
                    &WorkResumption {
                        resumption: suspension.clone(),
                        episode: episode.clone(),
                        suspension: suspension.clone(),
                        resumed_at: act.at,
                        lag_s: None,
                        act: cite(event),
                    },
                    Self::NAME,
                    boundary.iter().copied(),
                ));
                resumptions.push(suspension.clone());
            } else {
                pending = true;
            }
            parents.extend(boundary);
            suspensions.push(suspension);
        }
        let durations: Vec<_> = group
            .iter()
            .filter(|(_, act)| act.agency == Agency::Delegated)
            .filter_map(|(_, act)| act.ended_at.map(|end| (act.at.unix_ns(), end.unix_ns())))
            .collect();
        let unknown = group
            .iter()
            .filter(|(_, act)| act.agency == Agency::Delegated && act.ended_at.is_none())
            .count() as u64;
        outputs.push(derived(
            &WorkEpisode {
                episode,
                objective: first.objective.clone().expect("objective key"),
                label: first.label.clone().expect("objective label"),
                label_source: first.label_source.clone(),
                state: if dormant {
                    "dormant"
                } else if pending {
                    "suspended"
                } else {
                    "open"
                }
                .into(),
                started_at: first.at,
                last_activity,
                operator_s: None,
                agent_s: if durations.is_empty() {
                    None
                } else {
                    Some(union_seconds(durations))
                },
                untimed_agent_acts: unknown,
                trail: group.iter().map(|(event, _)| cite(event)).collect(),
                suspensions,
                resumptions,
                absorbed_excursions,
                profile: "work/v1".into(),
            },
            Self::NAME,
            parents,
        ));
        let wait = (!dormant).then(|| crate::Wait {
            refresh_at: dormant_at,
            ..crate::Wait::on(key)
        });
        Computed::from_outputs(outputs, wait)
    }
}

pub struct ContextPacks;
impl Keyed for ContextPacks {
    type Key = EpisodeKey;
    const NAME: &'static str = "context.packs";
    const VERSION: u32 = 3;
    const USES_TIME_SETTINGS: bool = true;
    const INPUTS: &'static [&'static str] = &["work.episode", "work.act"];
    const OUTPUTS: &'static [&'static str] = &["context.pack"];
    fn keys_for(&self, input: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        input
            .payload
            .get("episode")
            .and_then(Value::as_str)
            .map(|episode| {
                vec![EpisodeKey {
                    episode: episode.to_owned(),
                }]
            })
            .unwrap_or_default()
    }
    fn inputs(&self, key: &Self::Key, _: &Env) -> Option<InputQuery> {
        Some(
            InputQuery::all(Self::INPUTS.iter().map(|kind| Kind::all(kind)).collect())
                .only("episode", json!(key.episode)),
        )
    }
    fn compute(&self, _: &Self::Key, inputs: &[Event], env: &Env) -> Computed {
        let Some((episode_event, episode)) = inputs
            .iter()
            .find_map(|event| Some((event, event.payload_as::<WorkEpisode>()?)))
        else {
            return Computed::default();
        };
        let mut acts: Vec<_> = inputs
            .iter()
            .filter_map(|event| Some((event, event.payload_as::<WorkAct>()?)))
            .collect();
        acts.sort_by_cached_key(|(event, act)| (act.at, stable(event)));
        let last_edit = acts
            .iter()
            .rev()
            .find(|(_, act)| matches!(act.action.as_str(), "file_edit" | "file_write"));
        Computed::from_outputs(
            vec![derived(
                &ContextPack {
                    evaluated_at: Some(env.now),
                    day_setting: Some(env.time_settings.label()),
                    producer_versions: None,
                    read_as: None,
                    analysis: None,
                    pack: format!("resume:{}", episode.episode),
                    episode: episode.episode,
                    at: episode.last_activity,
                    stated_goal: acts
                        .iter()
                        .find(|(_, act)| act.agency == Agency::Operator)
                        .map(|(event, _)| cite(event)),
                    trail: acts.iter().map(|(event, _)| cite(event)).collect(),
                    last_edit: last_edit.map(|(event, _)| cite(event)),
                    last_edit_path: last_edit.and_then(|(_, act)| act.path.clone()),
                    open_failures: acts
                        .iter()
                        .filter(|(_, act)| {
                            act.failed == Some(true)
                                && !acts.iter().any(|(_, later)| {
                                    later.at > act.at
                                        && later.check_passed == Some(true)
                                        && act.revision.is_some()
                                        && later.revision == act.revision
                                        && act.check_name.is_some()
                                        && later.check_name == act.check_name
                                        && act.objective.as_ref().is_some_and(|objective| {
                                            later.objective.as_ref().is_some_and(|other| {
                                                other.repository == objective.repository
                                            })
                                        })
                                })
                        })
                        .map(|(event, _)| cite(event))
                        .collect(),
                    coverage: vec![
                        "objectives require recorded task, pull-request or repository-branch links"
                            .into(),
                        "operator acts have no recorded duration".into(),
                        "checks without a recorded revision and check identity remain unresolved"
                            .into(),
                    ],
                    profile: "resume/v1".into(),
                },
                Self::NAME,
                [episode_event]
                    .into_iter()
                    .chain(acts.iter().map(|(event, _)| *event)),
            )],
            None,
        )
    }
}

fn sleep_end(input: &KeyView<'_>) -> Option<Timestamp> {
    if !is_sleep(input.event_type, input.payload) {
        return None;
    }
    serde_json::from_value(input.payload.get("end")?.clone()).ok()
}

/// A changed sleep can split or join a whole group, including ends that
/// currently produce no day. Use the same overlap closure in both directions.
fn sleep_group(start: Timestamp, end: Timestamp, through_next: Option<Timestamp>) -> InputQuery {
    let kinds = sleep_kinds();
    InputQuery::new(
        kinds.clone(),
        InputRange::IntervalGroup {
            kinds,
            start,
            end,
            through_next,
        },
    )
}

pub struct ActivityDays;
impl Keyed for ActivityDays {
    type Key = WakeKey;
    const NAME: &'static str = "activity.days";
    const VERSION: u32 = 3;
    const INPUTS: &'static [&'static str] = &["health.record", "activity.span"];
    const OUTPUTS: &'static [&'static str] = &["activity.day"];
    const OUTPUT_RANGES: &'static [OutputRange] = &[OutputRange {
        output_type: "activity.day",
        start_field: "started_at",
        end_field: "ended_at",
        open_field: Some("provisional"),
        fence_field: None,
    }];
    fn keys_for(&self, input: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        sleep_end(input)
            .map(|start| vec![WakeKey { start }])
            .unwrap_or_default()
    }
    fn affected_ranges(&self, input: &KeyView<'_>, _: &Env) -> Vec<AffectedRange> {
        let end = if input.event_type == "health.record" {
            let Some(end) = sleep_end(input) else {
                return vec![];
            };
            Some(end)
        } else {
            input
                .payload
                .get("ended_at")
                .and_then(|value| serde_json::from_value(value.clone()).ok())
        };
        input
            .ts_orig
            .map(|start| {
                vec![AffectedRange {
                    key_field: None,
                    output_type: "activity.day",
                    start,
                    end: end.unwrap_or(start),
                }]
            })
            .unwrap_or_default()
    }
    fn nearby_inputs(&self, input: &KeyView<'_>, _: &Env) -> Option<InputQuery> {
        let end = sleep_end(input)?;
        Some(sleep_group(input.ts_orig?.min(end), end, None))
    }
    fn inputs(&self, key: &Self::Key, env: &Env) -> Option<InputQuery> {
        let mut query = sleep_group(key.start, key.start, Some(env.now));
        query.kinds.push(Kind::all("activity.span"));
        query.intervals = crate::overlapping(&["activity.span"]);
        Some(query)
    }
    fn key_state(&self, _: &Self::Key, _: &Env) -> KeyState {
        KeyState::Open
    }
    fn compute(&self, key: &Self::Key, inputs: &[Event], env: &Env) -> Computed {
        let start_key = key.start;
        // Providers record one night separately; overlapping sleep records are
        // one sleep, and its wake is their latest end.
        let mut sleeps: Vec<_> = inputs
            .iter()
            .filter(|event| is_sleep(&event.event_type, &event.payload))
            .filter_map(|event| {
                let rest = REST.read(event)?;
                let end = serde_json::from_value::<Timestamp>(rest["ended_at"].clone()).ok()?;
                Some((event.ts_orig.at?.min(end), end, event))
            })
            .filter(|(_, end, _)| *end <= env.now)
            .collect();
        sleeps.sort_by_cached_key(|(start, end, event)| (*start, *end, stable(event)));
        let mut wakes: Vec<(Timestamp, Vec<&Event>)> = Vec::new();
        for (start, end, event) in sleeps {
            match wakes.last_mut() {
                Some((wake, members)) if start <= *wake => {
                    *wake = (*wake).max(end);
                    members.push(event);
                }
                _ => wakes.push((end, vec![event])),
            }
        }
        let mut outputs = Vec::new();
        for (index, (start, wake)) in wakes
            .iter()
            .enumerate()
            .filter(|(_, (start, _))| *start == start_key)
        {
            let end = wakes.get(index + 1).map(|(at, _)| *at).unwrap_or(env.now);
            let spans: Vec<_> = inputs
                .iter()
                .filter(|event| event.event_type == "activity.span")
                .filter_map(|event| {
                    Some((
                        event,
                        event.payload_as::<sinex_model::event_types::ActivitySpan>()?,
                    ))
                })
                .filter(|(_, span)| span.started_at < end && span.ended_at > *start)
                .collect();
            let mut boundaries: Vec<_> =
                [*start, end]
                    .into_iter()
                    .chain(spans.iter().flat_map(|(_, span)| {
                        [span.started_at.max(*start), span.ended_at.min(end)]
                    }))
                    .collect();
            boundaries.sort_unstable();
            boundaries.dedup();
            let mut agency_seconds = BTreeMap::<String, f64>::new();
            for pair in boundaries.windows(2) {
                let active: BTreeSet<String> = spans
                    .iter()
                    .filter(|(_, span)| span.started_at <= pair[0] && span.ended_at >= pair[1])
                    .map(|(_, span)| {
                        serde_json::to_value(&span.agency)
                            .unwrap()
                            .as_str()
                            .unwrap()
                            .to_owned()
                    })
                    .collect();
                // Other devices' passive or unknown signals do not duplicate
                // the operator's channel. Agent time is also reported below.
                let agency = [
                    "mixed",
                    "operator",
                    "supervising",
                    "passive",
                    "automated",
                    "delegated",
                    "unknown",
                ]
                .into_iter()
                .find(|agency| active.contains(*agency))
                .or(Some("unknown"));
                if let Some(agency) = agency {
                    *agency_seconds.entry(agency.into()).or_default() +=
                        (pair[1].unix_ns() - pair[0].unix_ns()) as f64 / SECOND as f64;
                }
            }
            let agent_intervals: Vec<_> = spans
                .iter()
                .filter(|(_, span)| span.delegated)
                .map(|(_, span)| {
                    (
                        span.started_at.max(*start).unix_ns(),
                        span.ended_at.min(end).unix_ns(),
                    )
                })
                .collect();
            let agent_s = (!agent_intervals.is_empty()).then(|| union_seconds(agent_intervals));
            outputs.push(derived(
                &ActivityDay {
                    day_id: start.unix_ns().to_string(),
                    started_at: *start,
                    ended_at: end,
                    boundary_method: "wake".into(),
                    provisional: index + 1 == wakes.len(),
                    agency_seconds,
                    agent_s,
                    profile: "wake-day/v1".into(),
                },
                Self::NAME,
                wake.iter()
                    .copied()
                    .chain(
                        wakes
                            .get(index + 1)
                            .into_iter()
                            .flat_map(|(_, next)| next.iter().copied()),
                    )
                    .chain(spans.iter().map(|(event, _)| *event)),
            ));
        }
        let waiting = !outputs.is_empty() && !wakes.iter().any(|(at, _)| *at > start_key);
        Computed::from_outputs(outputs, waiting.then(|| crate::Wait::on(key)))
    }
}

#[cfg(test)]
mod tests;
