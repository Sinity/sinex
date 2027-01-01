use super::*;
use sinex_model::{MaterialId, ReadingOrder, RecordOutcome};
use sinex_source_core::drivers::append_file::lines;
use sinex_source_core::{DrainInput, Limits, drain};

fn parse_error(line: &str) -> String {
    let row: Map<String, Value> = serde_json::from_str(line).unwrap();
    InputLogParser
        .parse(
            &row,
            &Numbering::default(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap_err()
        .to_string()
}

#[devkit::test]
fn malformed_records_fail_by_field() {
    for (line, field) in [
        (r#"{"event":"press","session":"s","keycode":"KEY_A"}"#, "ts"),
        (
            r#"{"ts":"yesterday","event":"press","session":"s","keycode":"KEY_A"}"#,
            "yesterday",
        ),
        (r#"{"ts":"2026-01-02T10:00:00Z","session":"s"}"#, "event"),
        (
            r#"{"ts":"2026-01-02T10:00:00Z","event":"press"}"#,
            "session",
        ),
        (
            r#"{"ts":"2026-01-02T10:00:00Z","event":"press","session":"s"}"#,
            "keycode",
        ),
        (
            r#"{"ts":"2026-01-02T10:00:00Z","event":"pointer_rel","session":"s","code":"REL_X"}"#,
            "value",
        ),
        (
            r#"{"ts":"2026-01-02T10:00:00Z","event":"pointer_button_press","session":"s","value":1}"#,
            "code",
        ),
        (
            r#"{"ts":"2026-01-02T10:00:00Z","event":"press","session":"s","keycode":"KEY_A","input_sec":1.5,"input_usec":2}"#,
            "kernel",
        ),
    ] {
        assert!(parse_error(line).contains(field), "{line}");
    }
}

fn observations(
    bytes: &[u8],
    base: usize,
    carry: serde_json::Value,
) -> (Vec<serde_json::Value>, serde_json::Value) {
    let (records, _) = lines(bytes);
    let chunks = drain(
        &InputLogParser,
        DrainInput {
            manifest: sinex_source_core::RecordContext::none().manifest,
            source: SPEC.name,
            class: SPEC.class,
            material: MaterialId(uuid::Uuid::nil()),
            bytes: bytes.into(),
            records: &records,
            carry: carry.clone(),
            reading_order: &|a| ReadingOrder((base + a) as i64),
            limits: Limits::default(),
        },
    )
    .unwrap();
    let mut out = Vec::new();
    for outcome in chunks.iter().flat_map(|c| &c.outcomes) {
        match outcome {
            RecordOutcome::Events { location, events } => {
                for event in events {
                    out.push(serde_json::json!([
                        base + location.unwrap().record_offset as usize,
                        event.event_type,
                        event.payload,
                        event.equivalence_key,
                        event.class,
                    ]));
                }
            }
            RecordOutcome::Failure { location, reason } => out.push(serde_json::json!([
                base + location.record_offset as usize,
                reason
            ])),
        }
    }
    let carry = chunks.last().map(|c| c.carry.clone()).unwrap_or(carry);
    (out, carry)
}

const LOG: &str = concat!(
    r#"{"ts":"2026-01-02T10:00:00.017Z","event":"pointer_rel","session":"m","code":"REL_X","value":1}"#,
    "\n",
    r#"{"ts":"2026-01-02T10:00:00.017Z","event":"pointer_rel","session":"m","code":"REL_X","value":1}"#,
    "\n",
    r#"{"ts":"2026-01-02T10:00:00.018Z","event":"press","session":"k","keycode":"KEY_A","code":30,"value":1,"input_sec":1767348000,"input_usec":17900,"changed":true}"#,
    "\n",
    "not json\n",
    r#"{"ts":"2026-01-02T10:00:00.018Z","event":"pointer_rel","session":"m","code":"REL_X","value":1}"#,
    "\n",
    r#"{"ts":"2026-01-02T10:00:00.018Z","event":"pointer_rel","session":"m","code":"REL_X","value":1}"#,
    "\n",
);

#[devkit::test]
fn equal_records_get_distinct_keys_and_reading_in_pieces_equals_whole() {
    let file = LOG.as_bytes();
    let (whole, state) = observations(file, 0, serde_json::Value::Null);
    assert_eq!(whole.len(), 6);
    assert_eq!(whole[0][1], "pointer.moved");
    assert_ne!(whole[0][3], whole[1][3]);
    assert_eq!(whole[1][2]["n"], 1);
    assert_eq!(whole[2][1], "key.pressed");
    assert_eq!(whole[2][4], "guarded");
    assert_eq!(whole[4][2]["n"], 0);
    assert_eq!(whole[5][2]["n"], 1);
    for cut in 0..=file.len() {
        let (_, consumed) = lines(&file[..cut]);
        let (mut parts, carry) = observations(&file[..consumed], 0, serde_json::Value::Null);
        let (rest, final_carry) = observations(&file[consumed..], consumed, carry);
        parts.extend(rest);
        assert_eq!(parts, whole, "cut {cut}");
        assert_eq!(final_carry, state, "carry cut {cut}");
    }
}

#[devkit::test]
fn only_day_files_are_the_log() {
    assert!(is_day_file(Path::new("/logs/2026-10-26.jsonl")));
    for other in [
        "/logs/2026-08-12.torn-original.jsonl",
        "/logs/tmpoit7h06q.tmp",
        "/logs/2026-1-26.jsonl",
        "/logs/notes.jsonl",
    ] {
        assert!(!is_day_file(Path::new(other)), "{other}");
    }
}
