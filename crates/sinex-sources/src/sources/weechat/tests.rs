use super::*;

fn parse(line: &str) -> ChatMessage {
    let p = WeeChatParser {
        zone: jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
    };
    p.parse(&line.as_bytes(), &sinex_source_core::RecordContext::none())
        .unwrap()
        .remove(0)
}

#[devkit::test]
fn local_times_use_the_configured_zone() {
    let m = parse("2024-07-01 12:00:00\t@op\thello\n");
    assert_eq!(
        m.sent_at,
        Timestamp::from_unix_secs(1_719_828_000).unwrap(),
        "CEST is UTC+2"
    );
    assert_eq!(
        (m.kind, m.nick.as_deref(), m.prefix.as_deref()),
        (ChatLineKind::Message, Some("op"), Some("@"))
    );
    let w = parse("2024-01-15 12:00:00\tann\thi\n");
    assert_eq!(
        w.sent_at,
        Timestamp::from_unix_secs(1_705_316_400).unwrap(),
        "CET is UTC+1"
    );
    // The repeated hour at the October change takes the earlier instant.
    let r = parse("2024-10-27 02:30:00\tann\tx\n");
    assert_eq!(r.sent_at, Timestamp::from_unix_secs(1_729_989_000).unwrap());
}

#[devkit::test]
fn line_kinds() {
    assert_eq!(
        parse("2024-09-18 23:30:12\t-->\tsinity (~s@h) has joined #c\n").kind,
        ChatLineKind::Join
    );
    let q = parse("2024-09-18 23:30:12\t<--\tann (~a@h) has quit (Ping timeout)\n");
    assert_eq!(
        (q.kind, q.nick.as_deref()),
        (ChatLineKind::Quit, Some("ann"))
    );
    assert_eq!(
        parse("2024-09-18 23:30:12\t<--\tann (~a@h) has left #c\n").kind,
        ChatLineKind::Part
    );
    assert_eq!(
        parse("2024-09-18 23:30:12\t--\tTopic for #c is \"x\"\n").kind,
        ChatLineKind::System
    );
    let a = parse("2024-09-18 23:30:12\t *\tann waves\n");
    assert_eq!(
        (a.kind, a.nick.as_deref()),
        (ChatLineKind::Action, Some("ann"))
    );
    assert_eq!(
        parse("2024-09-18 23:30:12\t=!=\terror\n").kind,
        ChatLineKind::System
    );
}

#[devkit::test]
fn empty_lines_are_not_messages() {
    let p = WeeChatParser {
        zone: jiff::tz::TimeZone::UTC,
    };
    assert!(
        p.parse(&&b"\n"[..], &sinex_source_core::RecordContext::none())
            .unwrap()
            .is_empty()
    );
}

#[devkit::test]
fn invalid_timestamp_is_a_record_error() {
    let parser = WeeChatParser {
        zone: jiff::tz::TimeZone::UTC,
    };
    let error = parser
        .parse(
            &&b"not-a-time\tann\thello\n"[..],
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap_err();
    assert!(error.to_string().contains("invalid time"));
}

#[devkit::test]
fn acquisition_time_comes_from_the_passed_clock() {
    use serde_json::Value;
    use sinex_source_core::{DrainInput, Limits, discovery::DiscoveryContext};

    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("weechat/logs");
    std::fs::create_dir_all(&logs).unwrap();
    std::fs::write(
        logs.join("fixture.weechatlog"),
        b"2024-07-01 12:00:00\tnick\thello\n",
    )
    .unwrap();
    let context = DiscoveryContext {
        host: "fixture".into(),
        data_home: Some(dir.path().into()),
        local_zone: Some(jiff::tz::TimeZone::get("Asia/Tokyo").unwrap()),
        ..Default::default()
    };
    let binding = crate::discovery::discover_format(&FORMAT, &context)
        .into_iter()
        .flat_map(|input| input.bindings)
        .next()
        .unwrap();
    assert_eq!(binding.settings.zone.as_deref(), Some("Asia/Tokyo"));
    let mut reader = (FORMAT.reader.unwrap())(sinex_model::Timestamp::now, &binding)
        .unwrap()
        .into_polled()
        .unwrap();
    let clock = || Timestamp::from_unix_secs(1_730_000_123).unwrap();
    let acquired = reader.poll(clock, &Value::Null).unwrap();
    assert_eq!(acquired.observation.observed_at, Some(clock()));
    let material = acquired.material.unwrap();
    let restored = serde_json::from_value(serde_json::to_value(binding).unwrap()).unwrap();
    let source = (FORMAT.source)(&restored).unwrap();
    let chunks = source
        .drain(DrainInput {
            source: source.spec().name,
            class: source.spec().class,
            material: material.id,
            bytes: material.record_bytes(),
            records: &material.records,
            carry: Value::Null,
            reading_order: &|at| sinex_model::ReadingOrder(at as i64),
            limits: Limits::default(),
            manifest: &material.manifest,
        })
        .unwrap();
    let sinex_model::RecordOutcome::Events { events, .. } = &chunks[0].outcomes[0] else {
        panic!("expected message")
    };
    assert_eq!(
        events[0].ts_orig.at,
        Some(Timestamp::from_unix_secs(1_719_802_800).unwrap())
    );
    std::fs::remove_dir_all(&logs).unwrap();
    let later = || Timestamp::from_unix_secs(1_730_000_999).unwrap();
    // An uncommitted material keeps its original observation across a retry.
    let held = reader.poll(later, &Value::Null).unwrap();
    assert_eq!(held.observation.observed_at, Some(clock()));
    assert_eq!(held.material.unwrap().id, material.id);
    let cursor = (material.cursor_at)(material.records.last().unwrap().1).unwrap();
    let missing = reader.poll(later, &cursor).unwrap();
    assert!(missing.observation.unavailable.is_some());
    assert_eq!(missing.observation.observed_at, Some(later()));
}
