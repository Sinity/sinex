use sinex_model::{Class, EventPayload};

#[test]
fn field_hints_need_distinct_valid_pointers() {
    let mut declaration = sinex_model::event_types::CommandExecuted::declaration().clone();
    declaration.field_hints = vec![sinex_model::kinds::FieldHint {
        field: "command".into(),
        class: Class::Guarded,
    }];
    assert!(crate::kinds::check(&declaration).is_err());
    declaration.field_hints[0].field = "/command~2".into();
    assert!(crate::kinds::check(&declaration).is_err());
    declaration.field_hints[0].field = "/command".into();
    assert!(crate::kinds::check(&declaration).is_ok());
    declaration
        .field_hints
        .push(declaration.field_hints[0].clone());
    assert!(crate::kinds::check(&declaration).is_err());
}

#[test]
fn source_and_inherited_time_rules_check_both_declared_fields() {
    let mut declaration = sinex_model::KindDeclaration::schemaless(
        sinex_model::KindRef {
            name: "fixture.time".into(),
            version: 2,
        },
        "fixture".into(),
        Some(sinex_model::event_types::RecallClass::Act),
    );
    declaration.payload_schema = Some(
        serde_json::json!({"type":"object","properties":{"at":{"type":"string"},"stamp":{"type":"object"}}}),
    );
    declaration.time_rule = Some(sinex_model::kinds::TimeRule::InstantEvidence {
        field: "at".into(),
        evidence_field: "stamp".into(),
    });
    assert!(crate::kinds::check(&declaration).is_ok());
    declaration.time_rule = Some(sinex_model::kinds::TimeRule::InstantEvidence {
        field: "at".into(),
        evidence_field: "absent".into(),
    });
    assert!(
        crate::kinds::check(&declaration)
            .unwrap_err()
            .contains("absent")
    );
    declaration.time_rule = Some(sinex_model::kinds::TimeRule::Inherited {
        field: "at".into(),
        evidence_field: "stamp".into(),
    });
    assert!(crate::kinds::check(&declaration).is_ok());
    declaration.time_rule = Some(sinex_model::kinds::TimeRule::Inherited {
        field: "at".into(),
        evidence_field: "absent".into(),
    });
    assert!(
        crate::kinds::check(&declaration)
            .unwrap_err()
            .contains("absent")
    );
}

#[test]
fn a_kind_cannot_declare_the_withheld_marker_field() {
    let mut declaration = sinex_model::KindDeclaration::schemaless(
        sinex_model::KindRef {
            name: "fixture.marker".into(),
            version: 1,
        },
        "fixture".into(),
        Some(sinex_model::event_types::RecallClass::Act),
    );
    declaration.payload_schema =
        Some(serde_json::json!({"type":"object","properties":{"value":{"type":"string"}}}));
    assert!(crate::kinds::check(&declaration).is_ok());
    declaration.payload_schema =
        Some(serde_json::json!({"type":"object","properties":{"withheld":{"type":"string"}}}));
    assert!(
        crate::kinds::check(&declaration)
            .unwrap_err()
            .contains("reserved")
    );
}
