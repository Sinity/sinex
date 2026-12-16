use super::*;
use serde_json::json;

#[devkit::test]
fn gdpr_threads_key_by_participants() {
    let doc = json!({"participants": ["B", "A"], "threadName": "B_4", "messages": [
        {"senderName": "A", "text": "hi", "timestamp": 1_723_458_102_017i64, "type": "text",
         "isUnsent": false, "media": [], "reactions": [{"reaction": "x", "actor": "B"}]},
        {"senderName": "B", "timestamp": 1_723_462_266_668i64, "type": "media", "isUnsent": true,
         "media": [{"uri": "media/a.webp"}]}]});
    let out = MessengerParser
        .parse(
            doc.as_object().unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].thread, "A|B");
    assert_eq!(out[0].reactions.len(), 1);
    assert_eq!(out[1].media, vec!["media/a.webp"]);
    assert!(out[1].unsent);
    assert_eq!(out[1].unsent_at, None, "the export gives no time for it");
    assert_eq!(
        sinex_model::EventPayload::evaluate(&out[1], sinex_model::Class::Open)
            .unwrap()
            .record_state,
        sinex_model::RecordState::Removed
    );
    assert_eq!(out[1].text, None);
}

#[devkit::test]
fn older_export_threads_are_repaired() {
    let doc = json!({"participants": [{"name": "Micha\u{00c5}\u{0082}"}, {"name": "B"}],
        "title": "B", "messages": [{"sender_name": "Micha\u{00c5}\u{0082}",
        "timestamp_ms": 1_500_000_000_000i64, "content": "za\u{00c5}\u{00bc}\u{00c3}\u{00b3}\u{00c5}\u{0082}\u{00c4}\u{0087}",
        "type": "Generic", "photos": [{"uri": "messages/photos/p.jpg"}]}]});
    let out = MessengerParser
        .parse(
            doc.as_object().unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(out[0].sender, "Michał");
    assert_eq!(out[0].text.as_deref(), Some("zażółć"));
    assert_eq!(out[0].thread, "B|Michał");
    assert_eq!(out[0].media, vec!["messages/photos/p.jpg"]);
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

#[devkit::test]
fn photos_one_sender_sends_together_stay_distinct() {
    let doc = json!({"participants": ["A", "B"], "threadName": "T", "messages": [
        {"senderName": "A", "timestamp": 1_700_000_000_000i64, "type": "media",
         "media": [{"uri": "media/one.jpg"}]},
        {"senderName": "A", "timestamp": 1_700_000_000_000i64, "type": "media",
         "media": [{"uri": "media/two.jpg"}]},
        {"senderName": "B", "timestamp": 1_700_000_000_000i64, "text": "same time, other sender"}]});
    let out = MessengerParser
        .parse(
            doc.as_object().unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let keys: std::collections::HashSet<_> = out
        .iter()
        .map(|m| {
            sinex_model::EventPayload::evaluate(m, sinex_model::Class::Open)
                .unwrap()
                .equivalence_key
        })
        .collect();
    assert_eq!(keys.len(), 3, "each message keeps its own identity");
    assert_eq!(
        out.iter().map(|m| m.occurrence).collect::<Vec<_>>(),
        [0, 1, 0]
    );
}
