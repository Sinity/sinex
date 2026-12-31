use super::*;
use serde_json::json;

#[test]
fn dirty_keys_use_the_same_local_hour_as_the_runner() {
    let keys = Registered::new(
        &[Arc::new(sinex_derivations::activity::ActivitySpans)],
        TimeSettings::new("Asia/Kolkata", 6, 30).unwrap(),
    );
    let at = Timestamp::from_unix_secs(1_718_438_400).unwrap();
    let payload = json!({"extra":{"layer":"evdev","virtual":false}});
    let selected = keys.keys(&KeyInput {
        id: uuid::Uuid::nil(),
        event_type: "key.pressed",
        ts_orig: Some(at.0),
        payload: &payload,
    });
    let hour = Timestamp::from_unix_secs(1_718_436_600).unwrap();
    assert!(
        selected
            .iter()
            .any(|(name, key)| *name == "activity.spans" && key["hour"] == json!(hour))
    );
}

#[test]
fn payload_applicability_uses_the_registered_input_types() {
    let keys = Registered::new(
        &[Arc::new(sinex_derivations::activity::ActivitySpans)],
        TimeSettings::new("Etc/UTC", 0, 0).unwrap(),
    );
    assert!(keys.reads_type("key.pressed"));
    assert!(!keys.reads_type("synthetic.unconsumed"));
}
