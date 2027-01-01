use super::*;
use serde_json::json;
use sinex_model::RecordOutcome;
use sinex_model::Timestamp;
use sinex_model::event_types::query::{Mark, Saved};
use sinex_source_core::drivers::NewMaterial;
use sinex_source_core::{DrainInput, Limits, drain};

#[devkit::test]
fn query_requests_keep_bytes_and_use_manifest_authorship_without_changing_the_marked_time() {
    let at = Timestamp::from_unix_secs(100).unwrap();
    let marked = Timestamp::from_unix_secs(50).unwrap();
    let record = QueryRecord::Mark(Mark {
        command_record: None,
        focus_record: None,
        host: "spoofed".into(),
        at: marked,
        text: Some("synthetic note".into()),
        cwd: None,
        command: None,
        app: None,
        title: None,
        by: "spoofed".into(),
        written_at: marked,
    });
    let acquired = REQUEST.material(record, "operator", "synthetic", at);
    let material = acquired.material.unwrap();
    assert!(String::from_utf8_lossy(&material.bytes).contains("spoofed"));
    let result = drain(
        &sinex_source_core::Stateless(REQUEST),
        DrainInput {
            source: REQUEST.spec.name,
            class: REQUEST.spec.class,
            material: material.id,
            bytes: material.bytes.as_slice().into(),
            records: &material.records,
            carry: Value::Null,
            reading_order: &*material.reading_order,
            limits: Limits::default(),
            manifest: &material.manifest,
        },
    )
    .unwrap();
    let RecordOutcome::Events { events, .. } = &result[0].outcomes[0] else {
        panic!("request failed");
    };
    let payload: Mark = events[0].payload_as().unwrap();
    assert_eq!(payload.host, "synthetic");
    assert_eq!(payload.at, marked);
    assert_eq!(payload.by, "operator");
    assert_eq!(payload.written_at, at);
    assert_eq!(events[0].class, Class::Guarded);
    assert_eq!(events[0].location().unwrap().0.material, material.id);
}

#[devkit::test]
fn saved_query_records_parse_without_reading_referenced_definitions() {
    let record = QueryRecord::Saved(Saved {
        name: "indirect".into(),
        query: "query:shared@operator(source=$source)".into(),
        template: sinex_query::template::parse(
            "query:shared@operator(source=$source)",
            &sinex_query::Context::utc(jiff::Timestamp::UNIX_EPOCH),
        )
        .unwrap(),
        parameters: vec![sinex_query::saved::parameter("source:text").unwrap()],
        by: "operator".into(),
        written_at: Timestamp::from_unix_secs(100).unwrap(),
    });
    let material = REQUEST
        .material(
            record,
            "operator",
            "synthetic",
            Timestamp::from_unix_secs(100).unwrap(),
        )
        .material
        .unwrap();
    let result = drain(
        &sinex_source_core::Stateless(REQUEST),
        DrainInput {
            source: REQUEST.spec.name,
            class: REQUEST.spec.class,
            material: material.id,
            bytes: material.bytes.as_slice().into(),
            records: &material.records,
            carry: Value::Null,
            reading_order: &*material.reading_order,
            limits: Limits::default(),
            manifest: &material.manifest,
        },
    )
    .unwrap();
    let RecordOutcome::Events { events, .. } = &result[0].outcomes[0] else {
        panic!("request failed")
    };
    let saved: Saved = events[0].payload_as().unwrap();
    assert_eq!(saved.query, "query:shared@operator(source=$source)");
}

#[devkit::test]
fn saved_query_records_carry_their_parsed_template() {
    let at = Timestamp::from_unix_secs(100).unwrap();
    let query = "recall latest where cwds ^ /src/tide";
    let record = QueryRecord::Saved(Saved {
        name: "remember".into(),
        query: query.into(),
        parameters: vec![],
        template: sinex_query::template::parse(
            query,
            &sinex_query::Context::utc(jiff::Timestamp::UNIX_EPOCH),
        )
        .unwrap(),
        by: "spoofed".into(),
        written_at: Timestamp::from_unix_secs(1).unwrap(),
    });
    let mut material = REQUEST
        .material(record, "operator", "synthetic", at)
        .material
        .unwrap();
    let read = |material: &NewMaterial| {
        drain(
            &sinex_source_core::Stateless(REQUEST),
            DrainInput {
                source: REQUEST.spec.name,
                class: REQUEST.spec.class,
                material: material.id,
                bytes: material.bytes.as_slice().into(),
                records: &material.records,
                carry: Value::Null,
                reading_order: &*material.reading_order,
                limits: Limits::default(),
                manifest: &material.manifest,
            },
        )
        .unwrap()
    };
    let result = read(&material);
    let RecordOutcome::Events { events, .. } = &result[0].outcomes[0] else {
        panic!("saved request failed")
    };
    let saved: Saved = events[0].payload_as().unwrap();
    assert_eq!(saved.query, query);
    assert_eq!(saved.by, "operator");
    assert_eq!(saved.written_at, at);
    let definition = sinex_model::query_definition::SavedQuery {
        name: saved.name.clone(),
        query: saved.query.clone(),
        template: saved.template.clone(),
        parameters: saved.parameters.clone(),
    };
    let definitions = std::collections::BTreeMap::from([(saved.name.clone(), definition)]);
    assert!(matches!(
        sinex_query::saved::bind_saved(
            "query:remember",
            &sinex_query::Context::utc(jiff::Timestamp::UNIX_EPOCH),
            &definitions
        )
        .unwrap()
        .source,
        sinex_query::Source::RecallLast { filter: Some(_) }
    ));
    assert_eq!(events[0].location().unwrap().0.material, material.id);

    // The template is part of the record; a line without it is refused.
    let mut line: Value = serde_json::from_slice(&material.bytes).unwrap();
    line.as_object_mut().unwrap().remove("template");
    material.bytes = serde_json::to_vec(&line).unwrap();
    material.bytes.push(b'\n');
    material.records = vec![(0, material.bytes.len())];
    assert!(matches!(
        &read(&material)[0].outcomes[0],
        RecordOutcome::Failure { .. }
    ));
}

/// Bytes and manifest from the version-three constructor. Replay must not
/// need to run the current constructor or consult a caller's present identity.
#[devkit::test]
fn stored_query_mark_replays_with_original_authorship() {
    let bytes = br#"{"record":"mark","host":"m","at":"2026-09-14T08:00:00.123456789Z","text":"note","cwd":null,"command":null,"app":null,"title":null,"by":"x","written_at":"2026-09-14T08:00:00.123456789Z"}
"#;
    let manifest = sinex_model::Manifest::from_json(json!({
        "path": "query", "host": "synthetic", "actor": "operator",
        "written_at_ns": "1789372801123456789", "read_at_ns": 1789372801123456789i64,
        "media_type": "application/x-sinex-query-request"
    }));
    let material = sinex_model::MaterialId::new();
    let source = REQUEST.source();
    let result = drain(
        &source.parser,
        DrainInput {
            source: source.spec.name,
            class: source.spec.class,
            material,
            bytes: bytes.as_slice().into(),
            records: &[(0, bytes.len())],
            carry: Value::Null,
            reading_order: &|_| sinex_model::ReadingOrder(1789372801123456789),
            limits: Limits::default(),
            manifest: &manifest,
        },
    )
    .unwrap();
    let RecordOutcome::Events { events, .. } = &result[0].outcomes[0] else {
        panic!("stored mark was refused")
    };
    let mark: Mark = events[0].payload_as().unwrap();
    assert_eq!(
        (mark.by.as_str(), mark.host.as_str(), mark.text.as_deref()),
        ("operator", "synthetic", Some("note"))
    );
    assert_eq!(mark.at.unix_ns(), 1789372800123456789);
    assert_eq!(mark.written_at.unix_ns(), 1789372801123456789);
    assert_eq!(events[0].location().unwrap().0.material, material);
}
