use super::*;
use serde_json::json;
use sinex_model::EventId;

#[devkit::test]
fn recall_descriptions_keep_recorded_objectives_checks_and_source_states() {
    let episode = json!({"event_type":"work.episode","payload":{"label":"Recorded branch label","objective":{"reference":"task:example","repository":"/synthetic/repo"},"state":"suspended","trail":[{"text":"recorded detail"}]}});
    assert_eq!(
        description(&episode),
        "Recorded branch label; objective task:example; repository /synthetic/repo; state suspended"
    );
    let act = json!({"event_type":"work.act","payload":{"action":"check","label":"Recorded branch label","check_name":"unit tests","check_passed":false,"revision":"abc123","failed":true}});
    assert_eq!(
        description(&act),
        "check; Recorded branch label; check unit tests: failed; revision abc123"
    );
    let coverage = json!({"event_type":"source.coverage","payload":{"observed_source":"synthetic.source","state":"recorded_unknown_coverage","reason":"input checked successfully; no new events","binding":"synthetic-binding"}});
    assert_eq!(
        description(&coverage),
        "synthetic.source; state recorded_unknown_coverage; input checked successfully; no new events"
    );
}

#[devkit::test]
fn recall_presentation_uses_its_selected_zone_and_keeps_raw_utc_rows() {
    let parent = EventId::new();
    let answer = json!({"resolved":{"zone":"Europe/Warsaw"},"rows":[{"id":parent,"event_type":"command.executed","source":"synthetic.shell","when":"2026-09-14T08:00:00Z","payload":{"command":"synthetic command"}}]});
    let sections = sections(&answer);
    let machine = &sections.all[sections.machine.unwrap()];
    assert_eq!(machine.title, "Machine");
    let finding = &machine.findings[0];
    let Recorded::Observation {
        when: Some(when), ..
    } = finding
    else {
        panic!("recorded time is absent")
    };
    assert!(when.starts_with("2026-09-14T10:00:00+02:00"), "{when}");
    assert_eq!(answer["rows"][0]["when"], "2026-09-14T08:00:00Z");
}

#[devkit::test]
fn recall_budget_cuts_whole_lines_with_handles() {
    use sinex_model::presentation::{Context, compile};
    let answer = json!({"rows":[
        {"id":"4f2a91c0-0000-4000-8000-000000000001","event_type":"command.executed","source":"shell","payload":{"command":"one\ntwo"}},
        {"id":"73aa1122-0000-4000-8000-000000000002","event_type":"command.executed","source":"shell","payload":{"command":"x".repeat(500)}}
    ]});
    let render = |budget| {
        compile(
            Context {
                title: "Moment".into(),
                citation: None,
                producer_versions: None,
                evaluated_at: "2026-09-14T08:00:00Z".into(),
                as_of: 7,
                day_setting: "04:00 UTC".into(),
            },
            sections(&answer).all,
            budget,
        )
    };
    let full = render(usize::MAX);
    let limited = render(320);
    assert!(limited.markdown.len() <= 320);
    let line = full
        .markdown
        .lines()
        .find(|line| line.ends_with("[e:4f2a91c0]"))
        .unwrap();
    assert!(line.contains("one\\ntwo"));
    assert!(limited.markdown.lines().any(|shown| shown == line));
    assert!(limited.markdown.contains("1 more finding"));
    assert!(!limited.markdown.contains("xxxx"));
    assert!(full.markdown.contains("[e:73aa1122]"));
    for size in 0..=full.markdown.len() {
        let page = render(size);
        assert!(page.markdown.len() <= size);
        for shown in page.markdown.lines().filter(|line| line.starts_with("- ")) {
            assert!(full.markdown.lines().any(|line| line == shown));
        }
    }
}

#[devkit::test]
fn topic_recall_groups_read_did_noted() {
    let answer = json!({"table":"events","rows":[
        {"event_type":"command.executed","recall_class":"act","payload":{"command":"did first"}},
        {"event_type":"operator.mark","recall_class":"act","payload":{"text":"noted this"}},
        {"event_type":"browser.visit","recall_class":"act","payload":{"text":"read this"}},
        {"event_type":"outside.observation","recall_class":"ambient","payload":{"text":"observed"}},
        {"event_type":"page.fetched","recall_class":"act","payload":{"text":"crawl"}},
        {"event_type":"outside.action","recall_class":"act","payload":{"text":"did second"}}
    ]});
    let groups = sections(&answer);
    assert!(groups.machine.is_none());
    let descriptions = |title: &str| {
        groups
            .all
            .iter()
            .find(|s| s.title == title)
            .unwrap()
            .findings
            .iter()
            .map(|item| {
                let Recorded::Observation { description, .. } = item else {
                    panic!("expected a ranked event")
                };
                description.clone()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(descriptions("Did"), ["did first", "did second"]);
    assert_eq!(descriptions("Read"), ["read this"]);
    assert_eq!(descriptions("Other matches"), ["observed", "crawl"]);
    assert_eq!(descriptions("Noted"), ["noted this"]);
}
