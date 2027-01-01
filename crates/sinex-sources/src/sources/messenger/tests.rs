use super::*;
use serde_json::json;

#[devkit::test]
fn repair_preserves_already_decoded_text() {
    assert_eq!(repair("plain ascii"), "plain ascii");
    assert_eq!(repair("już"), "już", "real text is left alone");
}

#[devkit::test]
fn invalid_timestamp_is_a_record_error() {
    let row = json!({"participants": ["A"], "threadName": "T", "messages": [
        {"senderName": "A", "timestamp": i64::MAX, "text": "hello", "type": "text"}]});
    let error = MessengerParser
        .parse(
            row.as_object().unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap_err();
    assert!(error.to_string().contains("out of range"));
}
