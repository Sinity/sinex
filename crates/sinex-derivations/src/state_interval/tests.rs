//! Interval scenarios on the recompute model: inputs are folded in time order,
//! so arrival order never matters and there is no carried state to decode.
//! ActivityWatch heartbeats are joined into spans by the ActivityWatch source,
//! so its presence scenarios are span scenarios here.
use super::*;
use crate::AnyKeyed as Keyed;
use proptest::strategy::Strategy;
use serde_json::json;
use sinex_model::{
    Class, EquivalenceKey, MaterialId, Origin, ReadingOrder, RecordLocation, ReplaceRule,
    TimeQuality, TsOrig,
};

const T: i64 = 1_718_438_400; // 2024-06-15 10:00 CEST

fn at(secs: i64) -> Timestamp {
    Timestamp::from_unix_secs(T + secs).unwrap()
}

fn input(event_type: &str, secs: i64, mut payload: Value) -> Event {
    static SEQUENCE: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
    payload["scope"] = json!("synthetic-scope");
    let event_type: &'static str = INPUT_TYPES
        .iter()
        .copied()
        .find(|t| *t == event_type)
        .expect("a lift input type");
    let mut event = Event::submitted(
        sinex_model::KindRef {
            name: event_type.into(),
            version: 1,
        },
        payload,
        "test".into(),
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: u64::try_from(secs.max(0)).unwrap(),
            },
            output_index: 0,
        },
        ReadingOrder(SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)),
        [0; 32],
        Class::Open,
    );
    event.ts_orig = TsOrig::known(at(secs), TimeQuality::Captured);
    event.equivalence_key = Some(EquivalenceKey("k".into()));
    event.replace = Some(ReplaceRule::SuppressRepeat);
    event
}

fn focus(secs: i64, window: &str, title: &str) -> Event {
    input(
        "window.focused",
        secs,
        json!({"received_at": at(secs), "window": window, "class": "kitty", "title": title}),
    )
}

fn workspace(secs: i64, id: i64) -> Event {
    input(
        "workspace.switched",
        secs,
        json!({"received_at": at(secs), "workspace_id": id, "workspace_name": format!("ws{id}")}),
    )
}

fn presence(secs: i64, end: i64, status: &str) -> Event {
    input(
        "presence.span",
        secs,
        json!({"database_generation": "g", "bucket": "aw-watcher-afk_box", "row": secs, "started_at": at(secs),
               "ended_at": at(end), "status": status}),
    )
}

/// Fold `events` (in the given arrival order) for one rule, as intervals.
fn lift(state: &str, events: &[Event]) -> Vec<StateInterval> {
    let env = Env::at(
        at(86400),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    );
    let result = StateIntervals.compute(&key(state), events, &env);
    assert!(result.error.is_none());
    let mut out: Vec<StateInterval> = result
        .outputs
        .iter()
        .map(|e| e.payload_as::<StateInterval>().unwrap())
        .collect();
    out.sort_by(|a, b| {
        a.started_at
            .cmp(&b.started_at)
            .then(a.subject_id.cmp(&b.subject_id))
    });
    out
}

#[devkit::test]
fn next_focus_closes_the_previous_one() {
    let out = lift(
        "desktop.focus",
        &[focus(0, "0xa", "vim"), focus(60, "0xb", "web")],
    );
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].subject_id.as_deref(), Some("0xa"));
    assert_eq!(out[0].label.as_deref(), Some("kitty: vim"));
    assert_eq!(out[0].ended_at, Some(at(60)));
    assert_eq!(out[0].end_event_type.as_deref(), Some("window.focused"));
    assert_eq!(out[1].ended_at, None, "the last focus is still open");
}

#[devkit::test]
fn a_focus_without_an_address_is_its_class() {
    let e = input(
        "window.focused",
        0,
        json!({"received_at": at(0), "window": null, "class": "firefox", "title": null}),
    );
    let out = lift("desktop.focus", &[e]);
    assert_eq!(out[0].subject_id.as_deref(), Some("class:firefox"));
    assert_eq!(out[0].label.as_deref(), Some("firefox"));
}

#[devkit::test]
fn identity_is_the_start_record_not_the_end() {
    let a = focus(0, "0xa", "vim");
    let first = lift("desktop.focus", &[a.clone(), focus(60, "0xb", "web")]);
    let later = lift("desktop.focus", &[a, focus(90, "0xc", "mail")]);
    assert_eq!(first[0].interval_id, later[0].interval_id);
    assert_ne!(first[0].ended_at, later[0].ended_at);
}

#[devkit::test]
fn same_focus_again_updates_without_closing() {
    let out = lift(
        "desktop.focus",
        &[
            focus(0, "0xa", "vim a.rs"),
            focus(30, "0xa", "vim b.rs"),
            focus(60, "0xb", "web"),
        ],
    );
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].label.as_deref(), Some("kitty: vim b.rs"));
    assert_eq!(out[0].ended_at, Some(at(60)));
}

#[devkit::test]
fn arrival_order_does_not_matter() {
    let events = vec![
        focus(0, "0xa", "a"),
        focus(10, "0xb", "b"),
        focus(20, "0xc", "c"),
    ];
    let mut reversed = events.clone();
    reversed.reverse();
    assert_eq!(
        lift("desktop.focus", &events),
        lift("desktop.focus", &reversed)
    );
}

#[devkit::test]
fn a_tie_takes_the_open_state_in_place() {
    let out = lift(
        "desktop.focus",
        &[
            focus(0, "0xa", "a"),
            focus(0, "0xb", "b"),
            focus(10, "0xc", "c"),
        ],
    );
    assert_eq!(out.len(), 2, "no zero-length interval for the tie: {out:?}");
    assert_eq!(out[0].subject_id.as_deref(), Some("0xb"));
}

#[devkit::test]
fn next_workspace_closes_the_previous_one_and_same_one_does_not() {
    let out = lift(
        "desktop.workspace",
        &[workspace(0, 1), workspace(20, 1), workspace(50, 2)],
    );
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].subject_id.as_deref(), Some("workspace:1"));
    assert_eq!(out[0].label.as_deref(), Some("ws1"));
    assert_eq!(out[0].ended_at, Some(at(50)));
}

#[devkit::test]
fn presence_spans_lift_and_not_afk_is_its_own_status() {
    let out = lift(
        "desktop.activitywatch.afk",
        &[presence(0, 60, "afk"), presence(60, 90, "not-afk")],
    );
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].subject_id.as_deref(), Some("status:afk"));
    assert_eq!(out[1].subject_id.as_deref(), Some("status:not-afk"));
    assert_eq!(out[1].ended_at, Some(at(90)));
}

#[devkit::test]
fn a_span_ending_before_its_start_is_zero_length() {
    let out = lift("desktop.activitywatch.afk", &[presence(10, 5, "afk")]);
    assert_eq!(out[0].ended_at, Some(at(10)));
}

#[devkit::test]
fn going_afk_interrupts_focus_and_is_an_interval_itself() {
    let events = [focus(0, "0xa", "vim"), presence(50, 650, "afk")];
    let f = lift("desktop.focus", &events);
    assert_eq!(f[0].ended_at, Some(at(50)));
    let a = lift("desktop.activitywatch.afk", &events);
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].ended_at, Some(at(650)));
}

fn key(state: &str) -> Value {
    json!({"state": state, "day": "2024-06-15"})
}

#[devkit::test]
fn a_key_emits_what_starts_in_its_day_and_waits_on_open_states() {
    let env = Env::at(
        at(100_000),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    // Logical day 2024-06-15 runs 04:00 to 04:00 CEST: T-6h .. T+18h.
    let day_end = 18 * 3600;
    let inputs = [
        focus(-7 * 3600, "0xz", "yesterday"),
        focus(0, "0xa", "vim"),
        focus(day_end - 10, "0xb", "late"),
        focus(day_end + 50, "0xc", "tomorrow"),
    ];
    let out = StateIntervals.compute(&key("desktop.focus"), &inputs, &env);
    let lifted: Vec<StateInterval> = out
        .outputs
        .iter()
        .map(|e| e.payload_as::<StateInterval>().unwrap())
        .collect();
    assert_eq!(lifted.len(), 2, "{lifted:?}");
    assert_eq!(
        lifted[1].ended_at,
        Some(at(day_end + 50)),
        "ended by the next day's first transition"
    );
    assert!(out.wait.is_none());

    let open = StateIntervals.compute(&key("desktop.focus"), &inputs[..3], &env);
    assert!(open.wait.is_some(), "the late focus has no end yet");
}

#[devkit::test]
fn inputs_ask_for_the_transitions_after_the_day() {
    let env = Env::at(
        at(0),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let q = StateIntervals.inputs(&key("desktop.focus"), &env).unwrap();
    assert!(q.event_types().contains(&"window.focused".to_string()));
    assert!(
        q.event_types().contains(&"presence.span".to_string()),
        "interruptions are inputs"
    );
    let InputRange::StateTransitions { start, end, rule } = q.range else {
        panic!("structural transition range")
    };
    assert_eq!(start, at(-6 * 3600));
    assert_eq!(end, at(18 * 3600));
    assert!(
        rule.interruptions
            .iter()
            .map(|stop| stop.kind())
            .any(|kind| kind.admits("presence.span", &json!({"status":"afk"}))),
        "scope-normalized interruptions bound the same range"
    );
}

#[devkit::test]
fn keys_cover_the_rules_a_fence_ends() {
    let env = Env::at(
        at(0),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let view = |e: &Event| {
        StateIntervals.keys_for(
            &KeyView {
                event_type: &e.event_type,
                ts_orig: e.ts_orig.at,
                payload: &e.payload,
            },
            &env,
        )
    };
    // Going AFK ends focus and workspace, and is itself a presence span.
    let afk = presence(0, 10, "afk");
    assert_eq!(view(&afk).len(), 3);
    assert_eq!(view(&unnamed(afk)).len(), 1, "only the observed span");
    assert!(view(&unnamed(focus(0, "window", "title"))).is_empty());
    assert!(view(&unnamed(workspace(0, 1))).is_empty());
    let mut stop = input("sleep.started", 0, json!({}));
    stop.payload["host"] = json!(false);
    assert!(view(&stop).is_empty());
}

mod machine;

#[devkit::test]
fn all_changed_refreshes_before_a_late_closer_remain_exact_parents() {
    let mut events = vec![focus(0, "window-a", "first")];
    events.extend(
        (0..130).map(|index| focus(18 * 3600 + index, "window-a", &format!("refresh-{index}"))),
    );
    events.push(focus(3 * 86400, "window-b", "other"));
    let env = Env::at(
        at(4 * 86400),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let output = StateIntervals.compute(&key("desktop.focus"), &events, &env);
    let interval = output
        .outputs
        .iter()
        .find(|event| event.ts_orig.at == Some(at(0)))
        .unwrap();
    assert_eq!(interval.payload["ended_at"], json!(at(3 * 86400)));
    let Origin::Derived { parents } = &interval.origin else {
        panic!("derived interval")
    };
    assert_eq!(parents.len(), 132);
    for event in &events {
        assert!(parents.contains(&event.id));
    }
}
#[devkit::test]
fn desktop_transitions_require_the_same_captured_scope() {
    let first = focus(0, "window-a", "first");
    let mut other = focus(10, "window-b", "other");
    other.payload["scope"] = json!("other-host");
    let output = lift("desktop.focus", &[first, other]);
    assert_eq!(output.len(), 2);
    assert!(output.iter().all(|interval| interval.ended_at.is_none()));
}

/// `event` as a record that names no scope.
fn unnamed(mut event: Event) -> Event {
    let payload = event.payload.as_object_mut().unwrap();
    payload.remove("scope");
    payload.remove("bucket");
    event
}

#[devkit::test]
fn a_transition_that_names_no_scope_opens_no_interval_and_its_day_does_not_wait() {
    let env = Env::at(
        at(100_000),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let day_end = 18 * 3600;
    // A day of focus changes recorded without a scope, then a named scope.
    let mut inputs: Vec<Event> = (0..500)
        .map(|n| unnamed(focus(n, &format!("0x{n}"), "unnamed")))
        .collect();
    let unnamed_only = StateIntervals.compute(&key("desktop.focus"), &inputs, &env);
    assert!(unnamed_only.outputs.is_empty());
    assert!(unnamed_only.wait.is_none(), "nothing could close them");

    inputs.extend([
        focus(600, "0xa", "first"),
        focus(700, "0xb", "second"),
        focus(day_end + 50, "0xc", "tomorrow"),
    ]);
    let out = StateIntervals.compute(&key("desktop.focus"), &inputs, &env);
    let lifted: Vec<StateInterval> = out
        .outputs
        .iter()
        .map(|e| e.payload_as::<StateInterval>().unwrap())
        .collect();
    assert_eq!(lifted.len(), 2, "{lifted:?}");
    assert_eq!(lifted[0].ended_at, Some(at(700)));
    assert_eq!(lifted[1].ended_at, Some(at(day_end + 50)));
    assert!(out.wait.is_none());
}

#[devkit::test]
fn a_span_that_names_no_scope_is_still_its_own_interval() {
    let out = lift(
        "desktop.activitywatch.afk",
        &[
            unnamed(presence(0, 60, "not-afk")),
            unnamed(presence(60, 90, "afk")),
        ],
    );
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].ended_at, Some(at(60)));
    assert_eq!(out[1].ended_at, Some(at(90)));
}

#[devkit::test]
fn suspend_closes_open_focus_interval() {
    let mut focused = focus(0, "window-a", "editor");
    focused.payload["host"] = json!("box");
    focused.payload["scope"] = json!("seat-a");
    let mut suspend = input("sleep.started", 60, json!({"host":"box"}));
    suspend.payload.as_object_mut().unwrap().remove("scope");
    let env = Env::at(
        at(120),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    );
    let output = StateIntervals.compute(
        &key("desktop.focus"),
        &[focused.clone(), suspend.clone()],
        &env,
    );
    assert_eq!(output.outputs.len(), 1);
    let interval = output.outputs[0].payload_as::<StateInterval>().unwrap();
    assert_eq!(interval.started_at, at(0));
    assert_eq!(interval.ended_at, Some(at(60)));
    assert_eq!(
        interval.ended_at_evidence,
        Some(IntervalTimeEvidence {
            parent: suspend.id,
            boundary: IntervalTimeBoundary::Transition,
            quality: suspend.ts_orig.accuracy.quality,
        })
    );
    assert_eq!(interval.end_event_type.as_deref(), Some("sleep.started"));
    assert_eq!(
        output.outputs[0].origin,
        Origin::Derived {
            parents: vec![focused.id, suspend.id]
        }
    );
}

#[devkit::test]
fn only_a_string_host_routes_suspends_and_a_routing_refresh_is_a_parent() {
    let env = Env::at(
        at(120),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    );
    for (before, after, host) in [
        (json!(7), json!("7"), Some("7")),
        (json!("7"), json!(7), None),
    ] {
        let mut first = focus(0, "window-a", "editor");
        first.payload["host"] = before;
        let mut refresh = focus(10, "window-a", "editor");
        refresh.payload["host"] = after;
        let stop = input("sleep.started", 20, json!({"host":"7"}));
        let other = focus(30, "window-b", "browser");
        let closer = if host.is_some() { &stop } else { &other };
        let parents = vec![first.id, refresh.id, closer.id];
        let end = closer.ts_orig.at;
        let result =
            StateIntervals.compute(&key("desktop.focus"), &[first, refresh, stop, other], &env);
        let opening = result
            .outputs
            .iter()
            .find(|e| e.ts_orig.at == Some(at(0)))
            .unwrap();
        let value = opening.payload_as::<StateInterval>().unwrap();
        assert_eq!(value.ended_at, end);
        assert_eq!(opening.origin, Origin::Derived { parents });
        assert_eq!(value.attributes.get("host").map(String::as_str), host);
    }
}

#[devkit::test]
fn losing_a_host_on_refresh_changes_only_that_workspace_scope() {
    let mut first = workspace(0, 1);
    first.payload["host"] = json!("box");
    let mut other = workspace(1, 2);
    other.payload["scope"] = json!("other");
    other.payload["host"] = json!("box");
    let cleared = workspace(2, 1);
    let stop = input("sleep.started", 3, json!({"host":"box"}));
    let next = workspace(4, 3);
    let expected = [
        (0, 4, None, vec![first.id, cleared.id, next.id]),
        (1, 3, Some("box"), vec![other.id, stop.id]),
    ];
    let env = Env::at(
        at(10),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    );
    let result = StateIntervals.compute(
        &key("desktop.workspace"),
        &[first, other, cleared, stop, next],
        &env,
    );
    for (start, end, host, parents) in expected {
        let event = result
            .outputs
            .iter()
            .find(|e| e.ts_orig.at == Some(at(start)))
            .unwrap();
        let value = event.payload_as::<StateInterval>().unwrap();
        assert_eq!(value.ended_at, Some(at(end)));
        assert_eq!(value.attributes.get("host").map(String::as_str), host);
        assert_eq!(
            value.ended_at_evidence.unwrap().parent,
            *parents.last().unwrap()
        );
        assert_eq!(event.origin, Origin::Derived { parents });
    }
}

#[devkit::test]
fn open_afk_span_clamped_at_creation() {
    // Derivations receive no capture time, so their current time bounds the span.
    let env = Env::at(
        at(60),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    );
    let inputs = [presence(0, 300, "afk"), presence(-86_400, 90, "afk")];
    let output = StateIntervals.compute(&key("desktop.activitywatch.afk"), &inputs, &env);
    assert!(output.wait.is_some());
    assert_eq!(
        output.wait.as_ref().and_then(|wait| wait.refresh_at),
        Some(at(300))
    );
    assert_eq!(output.outputs.len(), 1);
    let interval = output.outputs[0].payload_as::<StateInterval>().unwrap();
    assert_eq!(interval.started_at, at(0));
    assert_eq!(interval.ended_at, Some(at(60)));
    assert_eq!(interval.ended_at_evidence, None);
    let later = Env {
        now: at(180),
        ..env.clone()
    };
    let refreshed = StateIntervals.compute(&key("desktop.activitywatch.afk"), &inputs, &later);
    assert!(refreshed.wait.is_some());
    assert_eq!(
        refreshed.outputs[0]
            .payload_as::<StateInterval>()
            .unwrap()
            .ended_at,
        Some(at(180))
    );
    let finished = Env {
        now: at(300),
        ..env
    };
    let completed = StateIntervals.compute(&key("desktop.activitywatch.afk"), &inputs, &finished);
    assert!(completed.wait.is_none());
    assert_eq!(
        completed.outputs[0]
            .payload_as::<StateInterval>()
            .unwrap()
            .ended_at_evidence,
        Some(IntervalTimeEvidence {
            parent: inputs[0].id,
            boundary: IntervalTimeBoundary::ObservedEnd,
            quality: inputs[0].ts_orig.accuracy.quality
        })
    );

    assert_eq!(
        completed.outputs[0]
            .payload_as::<StateInterval>()
            .unwrap()
            .ended_at,
        Some(at(300))
    );
    assert_eq!(
        completed.wait.as_ref().and_then(|wait| wait.refresh_at),
        None
    );
    let before_start = Env {
        now: at(60),
        ..finished
    };
    let future_inputs = [presence(120, 300, "afk")];
    let future = StateIntervals.compute(
        &key("desktop.activitywatch.afk"),
        &future_inputs,
        &before_start,
    );
    assert!(future.wait.is_some());
    let interval = future.outputs[0].payload_as::<StateInterval>().unwrap();
    assert_eq!(interval.started_at, at(120));
    assert_eq!(interval.ended_at, Some(at(120)));
    assert_eq!(
        future.wait.as_ref().and_then(|wait| wait.refresh_at),
        Some(at(300))
    );
}

proptest::proptest! {
    /// Any arrival order of the same readings, ties in time included, lifts
    /// to the same intervals for every rule they feed.
    #[devkit::test]
    fn every_arrival_order_lifts_the_same_intervals(
        (events, shuffled) in proptest::collection::vec((0u8..3, 0i64..12, 0usize..3), 1..16)
            .prop_map(|specs| {
                specs
                    .into_iter()
                    .map(|(kind, step, which)| {
                        // Five-second steps make equal times common.
                        let secs = step * 5;
                        match kind {
                            0 => focus(secs, ["0xa", "0xb", "0xc"][which], ["a", "b", "c"][which]),
                            1 => workspace(secs, which as i64 + 1),
                            _ => presence(secs, secs + 5 * (which as i64 + 1), ["afk", "not-afk", "not-afk"][which]),
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .prop_flat_map(|events| {
                let shuffled = proptest::strategy::Just(events.clone()).prop_shuffle();
                (proptest::strategy::Just(events), shuffled)
            })
    ) {
        for state in ["desktop.focus", "desktop.workspace", "desktop.activitywatch.afk"] {
            // Compared as sets: intervals that share a start and subject
            // have no order of their own.
            let set = |events: &[Event]| {
                let mut out: Vec<String> = lift(state, events)
                    .iter()
                    .map(|interval| serde_json::to_string(interval).unwrap())
                    .collect();
                out.sort();
                out
            };
            proptest::prop_assert_eq!(set(&events), set(&shuffled), "{}", state);
        }
    }
}
