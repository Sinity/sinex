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

#[test]
fn kind_prefix_arguments_reject_malformed_or_conflicting_mappings() {
    let mut mappings = crate::kinds::KindPrefixes::default();
    for invalid in [
        "acme",
        "=writer",
        "acme=",
        "acme.part=writer",
        "x=*",
        "x=y=z",
        "Acme=writer",
    ] {
        assert!(mappings.add_mapping(invalid).is_err(), "{invalid}");
    }
    mappings.add_mapping("acme=acme-producer").unwrap();
    mappings.add_mapping("acme=acme-producer").unwrap();
    assert!(mappings.add_mapping("acme=other").is_err());
}

#[devkit::test]
async fn kind_prefix_owners_are_explicit_immutable_and_enforced_at_registration(
    db: devkit::pg::TestDatabase,
) {
    use crate::kinds::{KindPrefixes, register};
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let declaration = |name: &str, producer: &str| {
        sinex_model::KindDeclaration::schemaless(
            sinex_model::KindRef {
                name: name.into(),
                version: 1,
            },
            producer.into(),
            Some(sinex_model::event_types::RecallClass::Act),
        )
    };
    let acme = declaration("acme.recorded", "acme-producer");
    let mut mappings = KindPrefixes::default();
    mappings.add_mapping("acme=acme-producer").unwrap();
    assert!(crate::initialize(&mut conn, &mappings).await.is_err());
    let mut tx = conn.begin().await.unwrap();
    for d in [
        &acme,
        &declaration("polylogue.reading", "other"),
        &declaration("command.unlisted", "sinex"),
    ] {
        assert!(
            register(&mut tx, &d.declaring_producer, std::slice::from_ref(d))
                .await
                .unwrap_err()
                .to_string()
                .contains("namespace_refused")
        );
    }
    register(
        &mut tx,
        "fixture",
        &[declaration("fixture.recorded", "fixture")],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    crate::apply_with_kind_prefixes(&mut conn, &mappings)
        .await
        .unwrap();
    crate::initialize(&mut conn, &mappings).await.unwrap();
    crate::apply(&mut conn).await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    register(&mut tx, "acme-producer", &[acme]).await.unwrap();
    assert!(
        register(&mut tx, "acme", &[declaration("acme.other", "acme")])
            .await
            .unwrap_err()
            .to_string()
            .contains("namespace_refused")
    );
    tx.commit().await.unwrap();

    let mut conflict = KindPrefixes::default();
    conflict.add_mapping("aaa=writer").unwrap();
    conflict.add_mapping("acme=other").unwrap();
    assert!(
        crate::apply_with_kind_prefixes(&mut conn, &conflict)
            .await
            .is_err()
    );
    crate::initialize(&mut conn, &mappings).await.unwrap();
    assert!(
        crate::kinds::check_namespace(&mut conn, "aaa.discarded", "writer")
            .await
            .is_err()
    );
}
