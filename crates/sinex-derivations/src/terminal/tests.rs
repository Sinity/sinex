use super::*;
use serde_json::json;
use sinex_model::{Class, MaterialId, Origin, ReadingOrder, RecordLocation};

fn reading(payload: &impl EventPayload) -> Event {
    Event::build(
        payload,
        "synthetic.cast",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [0; 32],
        Class::Open,
    )
    .unwrap()
}

fn frame(sequence: u64, code: &str, data: &str) -> Event {
    reading(&TerminalOutput {
        host: Some("box".into()),
        recording: "cast".into(),
        session: "shell".into(),
        sequence,
        code: code.into(),
        time: "0".into(),
        started_at: None,
        elapsed_ns: None,
        data_json: json!(data).to_string(),
    })
}

#[devkit::test]
fn cast_order_and_exact_row_parents_survive_unknown_time() {
    let header = reading(&TerminalSession {
        host: Some("box".into()),
        recording: "cast".into(),
        session: "shell".into(),
        started_at: None,
        cols: Some(80),
        rows: Some(24),
        command: None,
        header: json!({}),
    });
    let mut first = frame(1, "o", "abc");
    first.class = Class::Guarded;
    let last = frame(3, "o", "\rX");
    let parents = vec![header.id, first.id, last.id];
    let inputs = [last, frame(2, "i", "hidden"), first, header];
    let env = Env::at(
        sinex_model::Timestamp::from_unix_secs(0).unwrap(),
        sinex_model::time_settings::TimeSettings::new("UTC", 0, 0).unwrap(),
    );
    let key = "cast".to_owned();
    assert!(Screens.stores_inputs(&key));
    for event in &inputs {
        assert_eq!(
            Screens.keys_for(
                &KeyView {
                    event_type: &event.event_type,
                    ts_orig: None,
                    payload: &event.payload
                },
                &env
            ),
            ["cast"]
        );
    }
    let result = Screens.compute(&key, &inputs, &env);
    assert!(result.error.is_none());
    let [before, after] = result.outputs.as_slice() else {
        panic!("expected two changes")
    };
    assert_eq!(before.payload["text"], "abc");
    assert_eq!(after.payload["text"], "Xbc");
    assert_eq!(after.payload["sequence"], 3);
    assert_eq!(after.ts_orig.at, None);
    assert_eq!(after.class, Class::Guarded);
    assert_eq!(after.origin, Origin::Derived { parents });
}

#[devkit::test]
fn a_gap_keeps_only_the_known_prefix_and_a_conflict_fails_the_key() {
    let first = frame(1, "o", "a");
    let parent = first.id;
    let mut inputs = [first, frame(3, "o", "b")];
    let result = replay("cast", &inputs).unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(
        result[0].origin,
        Origin::Derived {
            parents: vec![parent]
        }
    );
    inputs[1] = frame(1, "o", "x");
    assert!(replay("cast", &inputs).is_err());
    inputs[1] = frame(2, "o", "x");
    inputs[1].payload["session"] = json!("other");
    assert!(replay("cast", &inputs).is_err());
    inputs[1].payload["session"] = json!("shell");
    inputs[1].payload["recording"] = json!("different");
    assert!(replay("cast", &inputs).is_err());
}

#[test]
fn presentation_cites_its_boundaries_and_retains_control_privacy() {
    let mut cursor = frame(1, "o", "\x1b[2G");
    cursor.class = Class::Guarded;
    let frames = [
        cursor,
        frame(2, "o", "\x1b[?2026h"),
        frame(3, "o", "working"),
        frame(4, "o", "\r\x1b[Kdone"),
        frame(5, "o", "\x1b[?2026l"),
    ];
    assert!(replay("cast", &frames[..4]).unwrap().is_empty());
    let rows = replay("cast", &frames).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].payload["text"], "done");
    assert_eq!(rows[0].payload["sequence"], 5);
    assert_eq!(rows[0].class, Class::Guarded);
    assert_eq!(
        rows[0].origin,
        Origin::Derived {
            parents: vec![frames[0].id, frames[1].id, frames[3].id, frames[4].id]
        }
    );
}

#[test]
fn history_waits_for_a_contiguous_presentation_and_keeps_its_class() {
    let first = frame(1, "r", "30x1");
    let begin = frame(2, "o", "\x1b[?2026h");
    let mut line = frame(3, "o", "guarded");
    line.class = Class::Guarded;
    let scroll = frame(4, "o", "\r\nnext");
    let end = frame(5, "o", "\x1b[?2026l");
    let expected = vec![begin.id, line.id, scroll.id, end.id];
    let mut frames = vec![first, begin, line, end];
    assert!(replay("cast", &frames).unwrap().is_empty());
    frames.push(scroll);
    let rows = replay("cast", &frames).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].payload["text"], "guarded");
    assert_eq!(rows[0].origin, Origin::Derived { parents: expected });
    assert!(rows.iter().all(|row| row.class == Class::Guarded));
}
