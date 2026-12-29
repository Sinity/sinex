use super::*;
use serde_json::{Value, json};

#[devkit::test]
fn command_arguments_require_their_fields_and_reject_misspellings() {
    assert!(serde_json::from_value::<domain::Resume>(json!({})).is_err());
    assert!(
        serde_json::from_value::<domain::Watch>(json!({"action":"list","bogus":true})).is_err()
    );
    assert!(serde_json::from_value::<domain::Lock>(json!({"minutes":1})).is_err());
    assert!(serde_json::from_value::<domain::Distinct>(json!({"a":"record"})).is_err());
    let decision: domain::Same = serde_json::from_value(json!({"a":"first","b":"second"})).unwrap();
    assert_eq!(
        (decision.a.as_str(), decision.b.as_str()),
        ("first", "second")
    );
}

#[devkit::test]
fn curation_writes_arrive_as_typed_acts_and_a_malformed_write_is_refused() {
    let domain::LibraryCurate { writes } = serde_json::from_value(json!({"writes": [
        {"act": "tag", "target": {"item": "i"}, "tag": "-"},
        {"act": "set", "target": {"item": "i"}, "property": "medium", "value": null},
    ]}))
    .unwrap();
    assert!(
        matches!(&writes[0], sinex_model::event_types::library::Act::Tag { tag, .. } if tag == "-")
    );
    assert!(matches!(
        &writes[1],
        sinex_model::event_types::library::Act::Set {
            value: Value::Null,
            ..
        }
    ));
    for bad in [
        json!({"writes": [{"act": "tag", "target": {"item": "i"}}]}),
        json!({"writes": [{"act": "paint", "target": {"item": "i"}}]}),
        json!({"writes": ["not an object"]}),
        json!({"writes": [{"act": "set", "target": {"item": "i"}, "property": "p"}]}),
    ] {
        assert!(
            serde_json::from_value::<domain::LibraryCurate>(bad.clone()).is_err(),
            "{bad}"
        );
    }
}

#[devkit::test]
fn stopped_operations_keep_the_cause_and_retry_advice() {
    let mut cause = Failure::new(FailureKind::Conflict, "a material is held");
    cause.retryable = true;
    let failure = stopped_early(cause);
    assert_eq!(failure.kind, FailureKind::StoppedEarly);
    assert_eq!(failure.code.as_deref(), Some("conflict"));
    assert!(failure.retryable);
}
