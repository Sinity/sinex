use super::*;
use serde_json::json;

/// Frame a cast with `cast_spans` and parse every record.
fn run(lines: &[&str]) -> Vec<CastEvent> {
    let bytes: String = lines.iter().map(|l| format!("{l}\n")).collect();
    let manifest =
        sinex_model::Manifest::from_json(json!({"path": "/a/2026/10/04/sess-1/session.cast"}));
    let context = RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    let (records, consumed) = cast_spans(bytes.as_bytes());
    assert_eq!(consumed, bytes.len());
    let mut carry = Carry::default();
    let mut out = Vec::new();
    for (s, e) in records {
        let record = &bytes.as_bytes()[s..e];
        let (events, next) = CastParser.parse(&record, &carry, &context).unwrap();
        out.extend(events);
        carry = next;
    }
    out
}

#[devkit::test]
fn a_cast_is_one_session_and_spans_with_v3_intervals_accumulating() {
    let out = run(&[
        r#"{"version":3,"term":{"cols":80,"rows":24},"timestamp":1791129020,"command":"zsh"}"#,
        r#"[0.5, "i", "ls\r"]"#,
        r#"[0.25, "o", "\u001b[1;32mfile\u001b[0m\r\n"]"#,
        r#"[0.25, "r", "100x30"]"#,
        r#"[1.0, "o", "after"]"#,
    ]);
    assert_eq!(out.len(), 3, "header, a span ended by the resize, the rest");
    let CastEvent::Session(s) = &out[0] else {
        panic!()
    };
    assert_eq!(
        (s.session.as_str(), s.cols, s.rows),
        ("sess-1", Some(80), Some(24))
    );
    let CastEvent::Output(o) = &out[1] else {
        panic!()
    };
    assert_eq!(o.started_at.unwrap().unix_ns(), 1_791_129_020_500_000_000);
    assert_eq!(o.ended_at.unwrap().unix_ns(), 1_791_129_021_000_000_000);
    assert_eq!(
        (o.events, o.input.as_str(), o.output.as_str()),
        (3, "ls", "file\n")
    );
    assert_eq!(o.resize.as_deref(), Some("100x30"));
    let CastEvent::Output(o) = &out[2] else {
        panic!()
    };
    assert_eq!(o.started_at.unwrap().unix_ns(), 1_791_129_022_000_000_000);
    assert_eq!(o.output, "after");
}

#[devkit::test]
fn v2_offsets_do_not_accumulate() {
    let out = run(&[
        r#"{"version":2,"width":80,"height":24,"timestamp":100,"env":{"SINNIX_CAPTURE_SESSION_ID":"x"}}"#,
        r#"[1.0, "o", "a"]"#,
        r#"[1.5, "o", "b"]"#,
    ]);
    let CastEvent::Output(o) = &out[1] else {
        panic!()
    };
    assert_eq!(
        (
            o.started_at.unwrap().unix_ns(),
            o.ended_at.unwrap().unix_ns()
        ),
        (101_000_000_000, 101_500_000_000)
    );
    assert_eq!((o.session.as_str(), o.output.as_str()), ("x", "ab"));
}

#[devkit::test]
fn spans_are_bounded_and_cover_every_complete_line() {
    let line = format!("[0.1, \"o\", \"{}\"]\n", "x".repeat(1000));
    let mut cast = String::from("{\"version\":3,\"timestamp\":1}\n");
    for _ in 0..300 {
        cast.push_str(&line);
    }
    cast.push_str("[0.1, \"o\", \"partial");
    let (records, consumed) = cast_spans(cast.as_bytes());
    assert!(
        records
            .iter()
            .skip(1)
            .all(|(s, e)| e - s <= SPAN_BYTES + line.len())
    );
    assert!(records.len() > 300 * line.len() / SPAN_BYTES);
    assert_eq!(records.last().unwrap().1, consumed);
    assert!(consumed < cast.len(), "the partial last line waits");
    let covered: usize = records.iter().map(|(s, e)| e - s).sum();
    assert_eq!(covered, consumed);
}

#[devkit::test]
fn a_typed_enter_starts_each_command_span() {
    let out = run(&[
        r#"{"version":3,"timestamp":1}"#,
        r#"[0.1, "o", "$ "]"#,
        r#"[0.1, "i", "l"]"#,
        r#"[0.1, "o", "l"]"#,
        r#"[0.1, "i", "s"]"#,
        r#"[0.1, "o", "s"]"#,
        r#"[0.1, "i", "\r"]"#,
        r#"[0.1, "o", "\r\nfile\r\n$ "]"#,
        r#"[0.1, "i", "pwd\r"]"#,
        r#"[0.1, "o", "pwd\r\n/home\r\n$ "]"#,
        r#"[0.1, "i", "a\\r"]"#,
    ]);
    let spans: Vec<(String, String)> = out
        .iter()
        .filter_map(|e| match e {
            CastEvent::Output(o) => Some((o.input.clone(), o.output.clone())),
            CastEvent::Session(_) => None,
        })
        .collect();
    assert_eq!(
        spans,
        [
            ("ls".to_owned(), "$ ls".to_owned()),
            (String::new(), "\nfile\n$ ".to_owned()),
            // A pasted line with its Enter; the escaped `\r` typed last is
            // text, not Enter.
            ("pwda\\r".to_owned(), "pwd\n/home\n$ ".to_owned()),
        ]
    );
}

#[devkit::test]
fn only_input_with_enter_is_a_boundary() {
    assert!(is_enter(br#"[0.1, "i", "\r"]"#));
    assert!(is_enter(br#"[0.1, "i", "ls\u000d"]"#));
    assert!(is_enter(br#"[0.1, "i", "a\nb"]"#));
    assert!(!is_enter(br#"[0.1, "o", "\r\n"]"#));
    assert!(!is_enter(br#"[0.1, "i", "\\r"]"#));
    assert!(!is_enter(br#"[0.1, "i", "x"]"#));
    assert!(!is_enter(b"[0.1, \"i\", \"cut"));
}

#[devkit::test]
fn exact_offsets_survive_comments_and_missing_start() {
    let out = run(&[
        r#"{"version":3}"#,
        r#"[0.000000001,"o","before"]"#,
        "# a comment",
        r#"[0.000000002,"o","after"]"#,
    ]);
    let CastEvent::Output(o) = &out[1] else {
        panic!()
    };
    assert_eq!((o.started_at, o.ended_at), (None, None));
    assert_eq!((o.events, o.output.as_str()), (2, "beforeafter"));
    assert_eq!((o.first_ns, o.last_ns), (Some(1), Some(3)));
    let out = run(&[
        r#"{"version":2,"timestamp":1700000000.123456789}"#,
        r#"[0.000000001,"o","a"]"#,
        r#"[1.123456789,"o","b"]"#,
    ]);
    let CastEvent::Output(o) = &out[1] else {
        panic!()
    };
    assert_eq!(o.started_at.unwrap().unix_ns(), 1_700_000_000_123_456_790);
    assert_eq!(o.ended_at.unwrap().unix_ns(), 1_700_000_001_246_913_578);
}

#[devkit::test]
fn complete_final_array_needs_no_newline_but_an_open_one_waits() {
    let event = br#"[1,"o","tail"]"#;
    for end in 0..event.len() {
        assert_eq!(cast_spans(&event[..end]), (vec![], 0));
    }
    assert_eq!(cast_spans(event), (vec![(0, event.len())], event.len()));
}

#[devkit::test]
fn graphics_strings_cross_resize_and_record_boundaries() {
    let out = run(&[
        r#"{"version":3}"#,
        r#"[0,"o","start\u001b_Gpayload"]"#,
        r#"[0,"r","80x24"]"#,
        r#"[0,"o","more\u001b"]"#,
        r#"[0,"o","\\end"]"#,
    ]);
    let CastEvent::Output(first) = &out[1] else {
        panic!()
    };
    let CastEvent::Output(last) = &out[2] else {
        panic!()
    };
    assert_eq!((&*first.output, &*last.output), ("start", "end"));
}

#[devkit::test]
fn following_an_existing_cast_does_not_need_the_excluded_header() {
    let manifest = sinex_model::Manifest::from_json(json!({
        "path": "/synthetic/session-a/session.cast", "file_offset": 1024
    }));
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
    for _ in 0..2 {
        let (events, next) = CastParser.parse(&event, &carry, &context).unwrap();
        let [CastEvent::Output(o)] = events.as_slice() else {
            panic!()
        };
        assert_eq!(
            (o.session.as_str(), o.output.as_str()),
            ("session-a", "new")
        );
        assert_eq!(
            (o.started_at, o.ended_at, o.first_ns, o.last_ns),
            (None, None, None, None)
        );
        carry = serde_json::from_value(serde_json::to_value(next).unwrap()).unwrap();
    }
}
