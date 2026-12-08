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

/// Build small inputs from the declared schemas; optional fields are also
/// exercised as absent and present so conditional rules are compared.
fn example(schema: &Value, root: &Value, optional: bool) -> Value {
    example_at(schema, root, optional, &mut Vec::new())
}

fn example_at(schema: &Value, root: &Value, optional: bool, refs: &mut Vec<String>) -> Value {
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        if refs.iter().any(|active| active == reference) {
            return Value::Null;
        }
        refs.push(reference.into());
        let mut value = example_at(
            root.pointer(reference.strip_prefix('#').unwrap()).unwrap(),
            root,
            optional,
            refs,
        );
        refs.pop();
        // Properties beside a reference add to it, as an internally tagged
        // variant's tag does to the struct it names.
        if schema.get("properties").is_some() {
            let mut beside = schema.clone();
            beside.as_object_mut().unwrap().remove("$ref");
            if let (Some(fields), Value::Object(extra)) = (
                value.as_object_mut(),
                example_at(&beside, root, optional, refs),
            ) {
                fields.extend(extra);
            }
        }
        return value;
    }
    if let Some(v) = schema.get("const") {
        return v.clone();
    }
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        return values[0].clone();
    }
    if let Some(branches) = schema
        .get("anyOf")
        .or_else(|| schema.get("oneOf"))
        .and_then(Value::as_array)
    {
        let branch = if optional {
            branches
                .iter()
                .find(|s| s.get("type").and_then(Value::as_str) != Some("null"))
                .unwrap()
        } else {
            &branches[0]
        };
        return example_at(branch, root, optional, refs);
    }
    let ty = schema.get("type").unwrap_or(&Value::Null);
    let ty = ty
        .as_str()
        .or_else(|| {
            ty.as_array()
                .and_then(|a| a.iter().filter_map(Value::as_str).find(|s| *s != "null"))
        })
        .unwrap_or("object");
    match ty {
        "string" => match schema.get("format").and_then(Value::as_str) {
            Some("date-time") => json!("2026-10-27T14:00:00+02:00"),
            Some("uuid") => json!("019a26cd-e800-7000-8000-000000000001"),
            _ => json!("sample"),
        },
        "integer" | "number" => schema.get("minimum").cloned().unwrap_or(json!(0)),
        "boolean" => json!(optional),
        "null" => Value::Null,
        "array" => json!([]),
        _ => {
            let mut object = serde_json::Map::new();
            if let Some(fields) = schema.get("properties").and_then(Value::as_object) {
                let required = schema.get("required").and_then(Value::as_array);
                for (name, field) in fields {
                    if optional || required.is_some_and(|fields| fields.contains(&json!(name))) {
                        object.insert(name.clone(), example_at(field, root, optional, refs));
                    }
                }
            }
            Value::Object(object)
        }
    }
}

#[test]
fn every_bundled_declaration_matches_its_rust_methods() {
    let mut checked = 0;
    for kind in crate::event_types::ALL {
        let d = (kind.declaration)();
        assert!(d.kind.version >= 2, "{}", kind.event_type);
        for optional in [false, true] {
            let schema = d.payload_schema.as_ref().unwrap();
            let mut payload = example(schema, schema, optional);
            // The table decoder checks that the event time matches its source row.
            if kind.event_type == "steering.row" && optional {
                payload["values"]["created_at"] = payload["at"].clone();
            }
            let event = (kind.build)(
                &payload,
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
            .unwrap_or_else(|e| panic!("{} optional={optional}: {e}; {payload}", kind.event_type));
            let evaluated = d.evaluate(&event.payload, Class::Open).unwrap();
            assert_eq!(
                evaluated.equivalence_key, event.equivalence_key,
                "{}",
                kind.event_type
            );
            assert_eq!(evaluated.ts_orig, event.ts_orig, "{}", kind.event_type);
            assert_eq!(
                evaluated.record_state, event.record_state,
                "{}",
                kind.event_type
            );
            assert_eq!(
                evaluated.owned_blobs, event.owned_blobs,
                "{}",
                kind.event_type
            );
            assert_eq!(evaluated.class, event.class, "{}", kind.event_type);
        }
        checked += 1;
    }
    assert_eq!(checked, crate::event_types::ALL.len());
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
