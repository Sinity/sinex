use super::*;
use crate::{EventPayload, MaterialId, Origin, ReadingOrder, RecordLocation};
use serde_json::json;

#[test]
fn hashes_ignore_object_order_at_every_level() {
    let mut d = KindDeclaration::schemaless(
        KindRef {
            name: "test.value".into(),
            version: 9,
        },
        "test".into(),
        Some(crate::event_types::RecallClass::Act),
    );
    d.payload_schema = Some(
        serde_json::from_str(
            r#"{"type":"object","properties":{"value":{"type":"string","title":"value"}}}"#,
        )
        .unwrap(),
    );
    let hash = d.definition_hash();
    d.payload_schema = Some(
        serde_json::from_str(
            r#"{"properties":{"value":{"title":"value","type":"string"}},"type":"object"}"#,
        )
        .unwrap(),
    );
    assert_eq!(hash, d.definition_hash());
    d.kind.version = 10;
    assert_ne!(hash, d.definition_hash());
}

#[test]
fn schema_annotations_do_not_hide_validation_data_or_change_a_kind() {
    let mut before = KindDeclaration::schemaless(
        KindRef {
            name: "test.value".into(),
            version: 1,
        },
        "test".into(),
        None,
    );
    before.payload_schema = Some(json!({
        "title":"First", "type":"object", "description":"Old help",
        "properties":{
            "description":{"type":"string","description":"The written field"},
            "title":{"$ref":"#/$defs/label"},
            "examples":{"const":{"title":"literal", "description":"data"}}
        },
        "$defs":{"label":{"oneOf":[{"type":"string","examples":["text"]}]}},
        "required":["description"]
    }));
    let mut after = before.clone();
    let schema = after.payload_schema.as_mut().unwrap();
    schema["title"] = json!("Second");
    schema["description"] = json!("New help");
    schema["properties"]["description"]["description"] = json!("A useful explanation");
    schema["$defs"]["label"]["oneOf"][0]["examples"] = json!(["updated"]);
    assert_eq!(before.definition_hash(), after.definition_hash());
    assert_ne!(before.document_hash(), after.document_hash());
    assert_eq!(
        after.payload_schema.as_ref().unwrap()["description"],
        "New help"
    );
    for pointer in [
        "/properties/description/type",
        "/properties/examples/const/title",
        "/properties/examples/const/description",
        "/$defs/label/oneOf/0/type",
    ] {
        let mut changed = after.clone();
        *changed
            .payload_schema
            .as_mut()
            .unwrap()
            .pointer_mut(pointer)
            .unwrap() = json!("integer");
        assert_ne!(
            before.definition_hash(),
            changed.definition_hash(),
            "{pointer}"
        );
    }
    after.key_rule = Some(KeyRule::Fields {
        fields: vec!["description".into()],
    });
    assert_ne!(before.definition_hash(), after.definition_hash());

    before.payload_schema = Some(json!({"$ref":"#/examples/0","examples":[{"type":"string"}]}));
    let mut changed = before.clone();
    changed.payload_schema.as_mut().unwrap()["examples"][0]["type"] = json!("integer");
    assert_ne!(before.definition_hash(), changed.definition_hash());
}

#[test]
fn version_is_a_positive_bigint() {
    for version in [0, u64::MAX, i64::MAX as u64 + 1] {
        assert!(
            KindRef {
                name: "test.value".into(),
                version
            }
            .database_version()
            .is_err()
        );
    }
    for version in [1, 9, 10, i64::MAX as u64] {
        assert_eq!(
            KindRef {
                name: "test.value".into(),
                version
            }
            .database_version()
            .unwrap(),
            version as i64
        );
    }
}

#[test]
fn first_present_time_refuses_a_malformed_selected_value() {
    let mut d = KindDeclaration::schemaless(
        KindRef {
            name: "test.value".into(),
            version: 1,
        },
        "test".into(),
        Some(crate::event_types::RecallClass::Act),
    );
    d.time_rule = Some(TimeRule::FirstPresent {
        fields: vec!["first".into(), "second".into()],
        quality: TimeQuality::Captured,
    });
    assert!(
        d.evaluate(
            &json!({"first":"2026-02-30T00:00:00Z", "second":"2026-10-27T00:00:00Z"}),
            Class::Open
        )
        .is_err()
    );
    assert_eq!(
        d.evaluate(&json!({}), Class::Open).unwrap().ts_orig,
        TsOrig::unknown()
    );
    let evaluated = d
        .evaluate(
            &json!({"first":null, "second":"2026-10-27T02:00:00+02:00"}),
            Class::Open,
        )
        .unwrap();
    assert_eq!(evaluated.ts_orig.at.unwrap().unix_ns(), 1793059200000000000);
}

#[test]
fn command_without_start_uses_location_identity() {
    let d = crate::event_types::CommandImported::declaration();
    assert!(
        d.evaluate(
            &json!({"hostname":"fixture", "command":"pwd", "n":0, "started_at":null}),
            Class::Open
        )
        .unwrap()
        .equivalence_key
        .is_none()
    );
    assert!(
        d.evaluate(&json!({"hostname":"fixture", "command":"pwd", "n":0, "started_at":"2026-10-27T00:00:00Z"}), Class::Open)
            .unwrap()
            .equivalence_key
            .is_some()
    );
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema, crate::EventPayload)]
#[event(type = "test.new_kind", key = location, replace = repeat)]
struct NewKind {}

#[test]
fn a_new_kind_starts_at_version_one() {
    assert_eq!(NewKind::VERSION, 1);
    assert_eq!(NewKind::declaration().kind.version, 1);
}

#[test]
fn declared_search_modes_use_one_spelling_and_reject_flags() {
    use crate::DbCheck;
    for (mode, name) in [
        (Search::None, "none"),
        (Search::Words, "words"),
        (Search::WordsAndTrigram, "words_and_trigram"),
    ] {
        assert_eq!(serde_json::to_value(mode).unwrap(), json!(name));
        assert_eq!(mode.as_db(), name);
        assert_eq!(serde_json::from_value::<Search>(json!(name)).unwrap(), mode);
    }
    assert!(serde_json::from_value::<Search>(json!(true)).is_err());
    let key = crate::event_types::input::KeyPressed::declaration();
    assert!(
        key.field_hints
            .iter()
            .any(|hint| hint.field == "/key" && hint.class == Class::Guarded)
    );
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema, crate::EventPayload)]
#[event(type = "test.optional_key", key = ["id"], replace = newer)]
struct OptionalKey {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    value: String,
}

#[test]
fn keyed_kind_with_missing_field_uses_location() {
    for offset in [0, 1] {
        let location = RecordLocation {
            material: MaterialId::new(),
            record_offset: offset,
        };
        let event = crate::Event::build(
            &OptionalKey {
                id: None,
                value: "reading".into(),
            },
            "test",
            Origin::Record {
                location,
                output_index: 0,
            },
            ReadingOrder(0),
            [0; 32],
            Class::Open,
        )
        .unwrap();
        assert_eq!(event.equivalence_key, None);
        assert_eq!(
            event.origin,
            Origin::Record {
                location,
                output_index: 0
            }
        );
    }
    let event = crate::Event::build(
        &OptionalKey {
            id: Some("record-1".into()),
            value: "reading".into(),
        },
        "test",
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
    .unwrap();
    assert_eq!(
        event.equivalence_key,
        crate::EquivalenceKey::of("test.optional_key", &["id"], &json!({"id": "record-1"}))
    );
}

#[test]
fn submitted_payload_missing_key_field_uses_location() {
    let declaration = OptionalKey::declaration();
    assert_eq!(
        declaration
            .evaluate(&json!({"value": "first"}), Class::Open)
            .unwrap()
            .equivalence_key,
        None
    );
    assert_eq!(
        declaration
            .evaluate(&json!({"value": "second"}), Class::Open)
            .unwrap()
            .equivalence_key,
        None
    );
    assert_eq!(
        declaration
            .evaluate(&json!({"id": "record-1", "value": "third"}), Class::Open)
            .unwrap()
            .equivalence_key,
        crate::EquivalenceKey::of("test.optional_key", &["id"], &json!({"id": "record-1"}))
    );
}

#[test]
fn declared_payload_uses_the_shared_unstorable_character_check() {
    let declaration = KindDeclaration::schemaless(
        KindRef {
            name: "test.value".into(),
            version: 1,
        },
        "test".into(),
        Some(crate::event_types::RecallClass::Act),
    );
    assert!(
        matches!(declaration.evaluate(&json!({"nested":["plain","private\u{0}value"]}),Class::Open),Err(crate::BuildError::UnstorableCharacter{pointer}) if pointer=="/nested/1")
    );
    let error = declaration
        .evaluate(&json!({"nested":{"x/y~":"private\u{0}value"}}), Class::Open)
        .unwrap_err();
    assert_eq!(
        error.failure_reason(),
        "unstorable_character: NUL in payload at \"/nested/x~1y~0\""
    );
    assert!(!error.failure_reason().contains("private"));
}

/// A kind removed by a boolean marker: true is removed, false or absent is
/// present, and the removal time may stay unknown.
#[test]
fn a_true_removal_marker_is_removed_with_or_without_a_time() {
    use crate::event_types::media::BookmarkSaved;
    let declaration = BookmarkSaved::declaration();
    assert_eq!(
        declaration.removed_rule,
        Some(RemovedRule::WhenTrue {
            field: "trashed".into()
        })
    );
    let state = |extra: Value| {
        let mut payload = json!({"service": "s", "native_id": "1", "url": "https://example.org/",
            "title": null, "note": null, "excerpt": null, "folder": null, "tags": [],
            "created_at": null, "updated_at": null, "cover": null, "highlights": null,
            "favorite": null, "trashed_at": null});
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        declaration
            .evaluate(&payload, Class::Open)
            .map(|evaluated| evaluated.record_state)
            .map_err(|error| error.to_string())
    };
    assert_eq!(state(json!({})), Ok(RecordState::Present));
    assert_eq!(state(json!({"trashed": false})), Ok(RecordState::Present));
    assert_eq!(state(json!({"trashed": true})), Ok(RecordState::Removed));
    assert_eq!(
        state(json!({"trashed": true, "trashed_at": "2024-04-04T10:00:00Z"})),
        Ok(RecordState::Removed)
    );
    assert!(state(json!({"trashed": "yes"})).is_err());
}

#[test]
fn a_payload_cannot_pose_as_a_withheld_reading() {
    let d = KindDeclaration::schemaless(
        KindRef {
            name: "test.value".into(),
            version: 1,
        },
        "test".into(),
        Some(crate::event_types::RecallClass::Act),
    );
    assert!(d.evaluate(&json!({"value": "x"}), Class::Open).is_ok());
    let refused = d
        .evaluate(&json!({"value": "x", "withheld": "open"}), Class::Open)
        .unwrap_err();
    assert!(refused.to_string().contains("reserved"), "{refused}");
    assert!(
        d.evaluate(&json!({"value": {"withheld": true}}), Class::Open)
            .is_ok(),
        "only the top-level field marks a withheld reading"
    );
}

#[test]
fn instant_evidence_rule_reads_typed_evidence() {
    let mut d = KindDeclaration::schemaless(
        KindRef {
            name: "test.clock".into(),
            version: 1,
        },
        "test".into(),
        Some(crate::event_types::RecallClass::Act),
    );
    d.time_rule = Some(TimeRule::InstantEvidence {
        field: "at".into(),
        evidence_field: "clock".into(),
    });
    let at = "2026-03-01T04:00:00Z";
    for (precision, until, known) in [
        ("instant", None, true),
        ("day", None, false),
        ("instant", Some(at), false),
    ] {
        let value =
            json!({"at":at,"clock":{"quality":"captured","precision":precision,"until":until}});
        let expected = if known {
            TsOrig::known(
                serde_json::from_value(json!(at)).unwrap(),
                TimeQuality::Captured,
            )
            .with_precision(query_language::time::Precision::Instant)
        } else {
            TsOrig::unknown()
        };
        assert_eq!(d.evaluate(&value, Class::Open).unwrap().ts_orig, expected);
    }
}

#[test]
fn current_bundled_prose_is_visible_only_for_the_same_contract() {
    let current = crate::event_types::CommandImported::declaration();
    let mut previous = current.clone();
    previous.payload_schema.as_mut().unwrap()["description"] = json!("Earlier wording");
    let registered = Definition::new(previous.clone());
    assert_eq!(registered.documented_body(), current);
    assert_eq!(registered.body(), &previous);
    assert!(previous.accepts_hash(registered.hash()));
    assert!(previous.accepts_hash(&previous.document_hash()));
    assert!(!previous.accepts_hash("other"));
    previous.payload_schema.as_mut().unwrap()["type"] = json!("integer");
    assert_eq!(
        Definition::new(previous.clone()).documented_body(),
        &previous
    );
}
