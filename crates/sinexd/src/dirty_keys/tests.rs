use super::*;
use serde_json::json;

#[test]
fn dirty_selection_uses_the_configured_activity_break() {
    let configuration = sinex_derivations::Configuration {
        activity: sinex_derivations::activity::ActivityProfile {
            break_seconds: 1_800,
        },
        ..Default::default()
    };
    let keys = Registered::new(
        &crate::derivation_runner::Catalog::new(&configuration)
            .unwrap()
            .keyed,
        TimeSettings::new("Europe/Warsaw", 4, 0).expect("fixture day setting"),
    );
    let at = Timestamp::from_unix_secs(1_718_438_400).unwrap();
    let payload = json!({"scope":"host-a", "started_at":at, "ended_at":at});
    let selected = keys.nearby_inputs(&KeyInput {
        id: uuid::Uuid::nil(),
        event_type: "activity.window",
        ts_orig: Some(at.0),
        payload: &payload,
    });
    assert_eq!(selected.len(), 1);
    let sinex_model::derivation::InputRange::Window { start, end } = selected[0].range else {
        panic!("a fixed break on each side")
    };
    assert_eq!(start.unix_ns(), at.unix_ns() - 1_800_000_000_000);
    assert_eq!(end.unix_ns(), at.unix_ns() + 1_800_000_000_001);
}

#[test]
fn dirty_keys_use_the_same_local_hour_as_the_runner() {
    let keys = Registered::new(
        &[Arc::new(sinex_derivations::activity::ActivitySpans)],
        TimeSettings::new("Asia/Kolkata", 6, 30).unwrap(),
    );
    let at = Timestamp::from_unix_secs(1_718_438_400).unwrap();
    let payload = json!({});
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
