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
    let (out,_) = read(&[b"{\"version\":3}\n[0.000000001,\"o\",\"before\"]\n# comment\n[0.000000002,\"o\",\"after\"]\n"]);
    assert_eq!(out.len(), 3);
    let CastEvent::Output(last) = &out[2] else {
        panic!()
    };
    assert_eq!((last.started_at, last.elapsed_ns), (None, Some(3)));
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
