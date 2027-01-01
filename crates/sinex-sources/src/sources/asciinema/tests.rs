use super::*;
use serde_json::json;

fn read(parts: &[&[u8]]) -> (Vec<CastEvent>, Vec<Vec<u8>>) {
    let manifest = sinex_model::Manifest::from_json(json!({"path": "/a/sess-1/session.cast"}));
    let context = RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    let mut pending = Vec::new();
    let mut carry = Carry::default();
    let mut out = Vec::new();
    let mut citations = Vec::new();
    for part in parts {
        pending.extend_from_slice(part);
        let (records, consumed) = cast_records(&pending);
        for (s, e) in records {
            let record = &pending[s..e];
            let (events, next) = CastParser.parse(&record, &carry, &context).unwrap();
            if !events.is_empty() {
                assert_eq!(events.len(), 1);
                citations.push(record.to_vec());
                out.extend(events);
            }
            carry = serde_json::from_value(serde_json::to_value(next).unwrap()).unwrap();
        }
        pending.drain(..consumed);
    }
    assert!(pending.is_empty());
    (out, citations)
}

#[devkit::test]
fn cast_records_keep_exact_citations_and_order_across_every_split() {
    for version in [2, 3] {
        let header = format!(
            r#"{{"version":{version},"timestamp":1700000000.123456789,"term":{{"cols":80,"rows":24}},"custom":true}}"#
        );
        let lines = [
            header.as_str(),
            r#"[0.000000001,"i","ls\r"]"#,
            r#"[0.000000002,"o","a\u001b_Gpayload"]"#,
            r#"[0.000000003,"r","90x30"]"#,
            r#"[0.4,"o","more\u001b"]"#,
            r#"[0.5,"o","\\end"]"#,
            r#"[0.6,"m","point"]"#,
            r#"[0.7,"future",{"n":42}]"#,
            r#"[0.8,"x","0"]"#,
        ];
        let input = lines.join("\n");
        let bytes = input.as_bytes();
        let (whole, citations) = read(&[bytes]);
        assert_eq!(citations, lines.map(|l| l.as_bytes().to_vec()));
        let CastEvent::Session(header) = &whole[0] else {
            panic!()
        };
        assert_eq!(header.header["custom"], true);
        assert_eq!((header.cols, header.rows), (Some(80), Some(24)));
        let codes = ["i", "o", "r", "o", "o", "m", "future", "x"];
        for (i, event) in whole[1..].iter().enumerate() {
            let CastEvent::Output(record) = event else {
                panic!()
            };
            assert_eq!(record.sequence, i as u64 + 1);
            assert_eq!(record.recording, header.recording);
            assert_eq!(record.code, codes[i]);
            if i == 1 {
                assert_eq!(record.time, "0.000000002");
                let elapsed = if version == 3 { 3 } else { 2 };
                assert_eq!(record.elapsed_ns, Some(elapsed));
                assert_eq!(
                    record.started_at.unwrap().unix_ns(),
                    1_700_000_000_123_456_789 + i128::from(elapsed)
                );
            }
            if i == 6 {
                assert_eq!(record.data_json, r#"{"n":42}"#);
            }
        }
        for at in 0..=bytes.len() {
            assert_eq!(
                read(&[&bytes[..at], &bytes[at..]]),
                (whole.clone(), citations.clone()),
                "split at {at}"
            );
        }
    }
}

#[devkit::test]
fn exact_offsets_survive_comments_and_missing_start() {
    let first = r#"[0.000000001,"o","before"]"#;
    let last = r#"[0.000000002,"o","after"]"#;
    for (header, comment, elapsed) in [
        (r#"{"version":2,"width":80,"height":24}"#, "", 2),
        (
            r#"{"version":3,"term":{"cols":80,"rows":24}}"#,
            "# comment\n",
            3,
        ),
    ] {
        let input = format!("{header}\n{first}\n{comment}{last}");
        let bytes = input.as_bytes();
        let whole = read(&[bytes]);
        assert_eq!(whole.1, [header, first, last].map(|s| s.as_bytes()));
        let [
            CastEvent::Session(session),
            CastEvent::Output(before),
            CastEvent::Output(after),
        ] = whole.0.as_slice()
        else {
            panic!("expected header and two outputs");
        };
        assert_eq!((session.cols, session.rows), (Some(80), Some(24)));
        assert_eq!(
            (session.started_at, before.started_at, after.started_at),
            (None, None, None)
        );
        assert_eq!((before.sequence, after.sequence), (1, 2));
        assert_eq!(
            (before.elapsed_ns, after.elapsed_ns),
            (Some(1), Some(elapsed))
        );
        assert_eq!(after.time, "0.000000002");
        for at in 0..=bytes.len() {
            assert_eq!(read(&[&bytes[..at], &bytes[at..]]), whole, "split at {at}");
        }
    }
}

#[devkit::test]
fn complete_final_array_needs_no_newline_but_an_open_one_waits() {
    let event = br#"[1,"o","tail"]"#;
    for end in 0..event.len() {
        assert_eq!(cast_records(&event[..end]), (vec![], 0));
    }
    assert_eq!(cast_records(event), (vec![(0, event.len())], event.len()));
}

#[devkit::test]
fn following_an_existing_cast_does_not_need_the_excluded_header() {
    let manifest = sinex_model::Manifest::from_json(
        json!({"path":"/synthetic/session-a/session.cast","file_offset":1024}),
    );
    let context = RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    let event = br#"[2,"o","new"]"#.as_slice();
    let mut carry = Carry::default();
    assert!(
        CastParser
            .parse(&event, &carry, &RecordContext::none())
            .is_err()
    );
    for index in 1..=2 {
        let (events, next) = CastParser.parse(&event, &carry, &context).unwrap();
        let [CastEvent::Output(o)] = events.as_slice() else {
            panic!()
        };
        assert_eq!((o.session.as_str(), o.sequence), ("session-a", index));
        assert_eq!((o.started_at, o.elapsed_ns), (None, None));
        carry = serde_json::from_value(serde_json::to_value(next).unwrap()).unwrap();
    }
}

#[devkit::test]
fn one_directory_uses_distinct_end_rules_for_cast_and_events() {
    let dir = tempfile::tempdir().unwrap();
    let cast = br#"[0,"o","done"]"#;
    let event = br#"{"type":"start","ts_ms":123}"#;
    std::fs::write(dir.path().join("session.cast"), cast).unwrap();
    std::fs::write(dir.path().join("events.jsonl"), event).unwrap();
    let settings = sinex_source_core::binding::Settings::new("example-host");
    let bindings = FORMAT.plan(dir.path(), &settings).unwrap();
    assert_eq!(bindings.len(), 2);
    for binding in bindings {
        let mut reader = (FORMAT.reader.unwrap())(sinex_model::Timestamp::now, &binding)
            .unwrap()
            .into_polled()
            .unwrap();
        let read = reader
            .poll(sinex_model::Timestamp::now, &serde_json::Value::Null)
            .unwrap();
        assert_eq!(read.input.host, "example-host");
        if binding.input.ends_with("session.cast") {
            assert_eq!(binding.parser, CAST.parser);
            assert_eq!(crate::test_support::body(&read.material.unwrap()), cast);
        } else {
            assert_eq!(binding.parser, EVENTS.parser);
            assert!(read.material.is_none());
            let mut line = event.to_vec();
            line.push(b'\n');
            std::fs::write(&binding.input, &line).unwrap();
            let next = reader
                .poll(sinex_model::Timestamp::now, &read.cursor_without_material)
                .unwrap();
            assert_eq!(crate::test_support::body(&next.material.unwrap()), line);
        }
    }
}
