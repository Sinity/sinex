use super::*;
use crate::AnyKeyed as Keyed;
use crate::activity::ActivitySpans;
use serde_json::{Value, json};
use sinex_model::{Class, MaterialId, Origin, ReadingOrder, RecordLocation, Timestamp};

fn at(seconds: i64) -> Timestamp {
    Timestamp::from_unix_secs(1_718_438_400 + seconds).unwrap()
}
fn record(kind: &str, payload: Value, record_offset: u64) -> Event {
    (sinex_model::event_types::find(kind).unwrap().build)(
        &payload,
        "synthetic.presence",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [0; 32],
        Class::Open,
    )
    .unwrap()
}
fn physical(seconds: i64) -> Event {
    record(
        "pointer.moved",
        json!({"session":"input","logged_at":at(seconds),"axis":"REL_X","value":1,"absolute":false,"n":0,
        "extra":{"layer":"evdev","virtual":false,"scope":"seat"}}),
        seconds as u64,
    )
}
fn intervals(inputs: &[Event]) -> Vec<PresenceInterval> {
    let env = Env::at(
        at(86400),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let key = json!({"hour":at(0)});
    let spans = Keyed::compute(&ActivitySpans, &key, inputs, &env).outputs;
    Keyed::compute(&Presence, &key, &spans, &env)
        .outputs
        .iter()
        .map(|event| event.payload_as().unwrap())
        .collect()
}

#[devkit::test]
fn physical_bouts_override_afk_and_keep_the_contradiction() {
    let mut report = record(
        "presence.span",
        json!({"database_generation":"g","bucket":"test","row":1,"started_at":at(0),"ended_at":at(60),"status":"afk"}),
        100,
    );
    report.payload["scope"] = json!("seat");
    let output = intervals(&[physical(0), physical(20), report]);
    let present: Vec<_> = output
        .iter()
        .filter(|interval| interval.state == "present")
        .collect();
    assert!(!present.is_empty());
    assert!(
        present
            .iter()
            .all(|interval| interval.method == "physical" && interval.contradictions == ["afk"])
    );
    assert!(present.iter().all(|interval| !interval.support.is_empty()));
    assert_eq!(output.last().unwrap().state, "absent");
}

#[devkit::test]
fn not_afk_report_without_operator_input_is_unknown() {
    let report = record(
        "presence.span",
        json!({"database_generation":"g","bucket":"test","row":1,"started_at":at(0),"ended_at":at(7200),"status":"not-afk"}),
        100,
    );
    let output = intervals(&[report]);
    assert!(!output.is_empty());
    assert!(
        output
            .iter()
            .all(|interval| interval.state == "unknown" && interval.method == "claim_reconciled")
    );
}

#[devkit::test]
fn missing_input_coverage_is_unknown_and_silence_inside_coverage_is_absent() {
    let mut events = vec![physical(0), physical(20)];
    assert!(
        intervals(&events)
            .iter()
            .all(|interval| interval.state == "present")
    );
    events.push(record(
        "input.coverage",
        json!({"coverage_id":"input","scope":"seat","started_at":at(0),"ended_at":at(600)}),
        600,
    ));
    let output = intervals(&events);
    assert!(output.iter().any(|interval| interval.started_at == at(200)
        && interval.state == "absent"
        && interval.method == "physical"));
    assert!(
        output
            .windows(2)
            .all(|pair| pair[0].ended_at <= pair[1].started_at)
    );
}

fn play(start: i64, end: i64, n: u64) -> Event {
    record(
        "music.played",
        json!({"history":"extended","occurrence":0,"started_at":at(start),"ended_at":at(end),"played_ms":(end - start) * 1000,
        "track_uri":format!("synthetic:track:{n}"),"track_name":format!("Track {n}"),"artist_name":"Neutral",
        "album_name":null,"episode_uri":null,"episode_name":null,"show_name":null,"audiobook_title":null,
        "audiobook_chapter_title":null,"platform":null,"conn_country":null,"reason_start":null,
        "reason_end":null,"shuffle":null,"skipped":null,"skipped_inferred":false,"offline":null,"incognito_mode":null}),
        n,
    )
}

#[devkit::test]
fn playback_without_presence_evidence_writes_no_interval() {
    let plays = [play(0, 180, 1), play(180, 360, 2), play(600, 700, 3)];
    let env = Env::at(
        at(86400),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let spans = Keyed::compute(&ActivitySpans, &json!({"hour":at(0)}), &plays, &env).outputs;
    assert!(
        !spans.is_empty(),
        "activity keeps the passive playback spans"
    );
    assert!(intervals(&plays).is_empty());
}

fn span(start: i64, end: i64, presence: &str, method: &str, claims: &[&str]) -> Event {
    let payload = ActivitySpan {
        span_id: format!("seat:{start}"),
        scope: "seat".into(),
        day: "2024-06-15".into(),
        partition_start: at(0),
        partition_end: at(3600),
        started_at: at(start),
        ended_at: at(end),
        window: Some(format!("window-{start}")),
        agency: sinex_model::event_types::activity::Agency::Unknown,
        delegated: false,
        agency_evidence: vec![],
        presence: presence.into(),
        presence_method: method.into(),
        presence_claims: claims.iter().map(|claim| (*claim).to_owned()).collect(),
        focus: vec![],
        apps: vec![],
        titles: vec![],
        display: "unknown".into(),
        playback: false,
        input_records: 0,
        operator_present_s: 0.0,
        profile: "presence/v1".into(),
        continuation_before: false,
        continuation_after: false,
        provisional: false,
    };
    record(
        "activity.span",
        serde_json::to_value(payload).unwrap(),
        start as u64,
    )
}

#[devkit::test]
fn contiguous_spans_of_one_state_are_one_interval_citing_each() {
    // Focus changes cut activity spans at 60 and 120 while presence holds;
    // a gap at 300 and a change of state at 400 end the stretch.
    let spans = [
        span(0, 60, "present", "physical", &[]),
        span(60, 120, "present", "physical", &["afk"]),
        span(120, 300, "present", "physical", &[]),
        span(310, 400, "present", "physical", &[]),
        span(400, 500, "absent", "physical", &[]),
        span(500, 900, "unknown", "unknown", &[]),
    ];
    let env = Env::at(
        at(86400),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let outputs = Keyed::compute(&Presence, &json!({"hour":at(0)}), &spans, &env).outputs;
    let intervals: Vec<(PresenceInterval, Vec<sinex_model::EventId>)> = outputs
        .iter()
        .map(|event| {
            let Origin::Derived { parents } = &event.origin else {
                panic!("a presence interval cites its spans");
            };
            (event.payload_as().unwrap(), parents.clone())
        })
        .collect();
    let shape: Vec<_> = intervals
        .iter()
        .map(|(interval, parents)| {
            (
                interval.started_at,
                interval.ended_at,
                interval.state.as_str(),
                parents.len(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            (at(0), at(300), "present", 3),
            (at(310), at(400), "present", 1),
            (at(400), at(500), "absent", 1),
        ]
    );
    assert_eq!(
        intervals[0].1,
        spans[..3].iter().map(|span| span.id).collect::<Vec<_>>()
    );
    assert_eq!(intervals[0].0.claims, ["afk"]);
    assert_eq!(intervals[0].0.contradictions, ["afk"]);
}
