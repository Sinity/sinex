use super::*;
use crate::MaterialId;
use serde_json::json;
use uuid::Uuid;
#[test]
fn observation_keys_keep_the_existing_captured_identity_and_tuple_encoding() {
    let material = MaterialId(Uuid::nil());
    let location = Some((
        RecordLocation {
            material,
            record_offset: 7,
        },
        2,
    ));
    assert_eq!(
        stable_from_parts(
            "t",
            "s",
            &json!({"native_id":"n"}),
            location,
            Some("k"),
            None
        )
        .unwrap(),
        "[\"s\",\"t\",\"k\"]"
    );
    assert_eq!(
        stable_from_parts("t", "s", &json!({"native_id":"n"}), location, None, None).unwrap(),
        "[\"s\",\"t\",\"t:n\"]"
    );
    assert_eq!(
        stable_from_parts("t", "s", &json!({}), location, None, None).unwrap(),
        format!("[\"s\",\"t\",\"{material}:7:2\"]")
    );
    let id = EventId::new();
    assert_eq!(
        stable_from_parts("t", "s", &json!({}), None, None, Some(id)).unwrap(),
        format!("[\"s\",\"t\",\"{id}\"]")
    );
    assert_eq!(
        citation("t", "s", &json!({"native_id":"n"}), None, Some("k"), None).as_deref(),
        Some("t:n")
    );
}
