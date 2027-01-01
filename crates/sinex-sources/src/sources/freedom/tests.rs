use super::*;

#[devkit::test]
fn an_impossible_calendar_day_is_refused() {
    let record = br#""stat_2025-02-30":{"example.org":1}"#;
    assert!(
        FreedomParser
            .parse(&record.as_slice(), &RecordContext::none())
            .is_err()
    );
}

#[devkit::test]
fn a_partial_day_waits_for_its_complete_record() {
    let bytes = br#"{"stat_2025-02-01":{"example.org":2},"stat_2025-02-02":{"example.org":7}}"#;
    let first_end = bytes.iter().position(|byte| *byte == b'}').unwrap() + 1;
    let (first, consumed) = day_records(&bytes[..first_end + 10], false);
    assert_eq!(first.len(), 1);
    let (rest, tail) = day_records(&bytes[consumed..], true);
    assert_eq!(consumed + tail, bytes.len());
    assert_eq!(rest.len(), 1);
    let record = &bytes[consumed + rest[0].0..consumed + rest[0].1];
    assert_eq!(
        FreedomParser
            .parse(&record, &RecordContext::none())
            .unwrap()[0]
            .day,
        "2025-02-02"
    );
}
