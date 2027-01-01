use super::*;
use sinex_model::{DbCheck, EventPayload, KindDeclaration, KindRef};
use sqlx::Executor;

fn declared(name: &str, version: u64) -> KindDeclaration {
    let mut d = KindDeclaration::schemaless(
        KindRef {
            name: name.into(),
            version,
        },
        "example".into(),
        Some(sinex_model::event_types::RecallClass::Act),
    );
    d.payload_schema = Some(
        json!({"type":"object","properties":{"id":{"type":"string"},"at":{"type":"string","format":"date-time"},"value":{"type":"integer"}},"required":["id","at","value"]}),
    );
    d.key_rule = Some(sinex_model::kinds::KeyRule::Fields {
        fields: vec!["id".into()],
    });
    d.time_rule = Some(sinex_model::kinds::TimeRule::FirstPresent {
        fields: vec!["at".into()],
        quality: sinex_model::TimeQuality::Intrinsic,
    });
    d
}

#[devkit::test]
async fn duplicate_kind_references_keep_exact_versions_missing_and_invalid_identity(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ninth = declared("example.reading", 9);
    let mut tenth = declared("example.reading", 10);
    tenth.search = sinex_model::kinds::Search::None;
    let mut tx = conn.begin().await.unwrap();
    sinex_schema::kinds::register(&mut tx, "example", &[ninth.clone(), tenth.clone()])
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let missing = KindRef {
        name: "example.missing".into(),
        version: 9,
    };
    let references = [
        tenth.kind.clone(),
        ninth.kind.clone(),
        missing.clone(),
        ninth.kind.clone(),
        tenth.kind.clone(),
        missing.clone(),
    ];
    let loaded = sinex_schema::kinds::load(&mut conn, &references)
        .await
        .unwrap();
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded.get(&ninth.kind), Some(&ninth));
    assert_eq!(loaded.get(&tenth.kind), Some(&tenth));
    assert!(!loaded.contains_key(&missing));
    let invalid = KindRef {
        name: ninth.kind.name.clone(),
        version: u64::MAX,
    };
    assert!(
        sinex_schema::kinds::load(&mut conn, &[ninth.kind, invalid.clone(), invalid])
            .await
            .is_err(),
        "deduplication never hides an invalid full reference"
    );
}

#[devkit::test]
async fn repeated_kinds_still_check_each_event_source_and_membership(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let source = sinex_model::SourceRef {
        name: "synthetic.built-in".into(),
        version: 1,
    };
    let declaration = sinex_model::SourceDeclaration {
        source: source.clone(),
        family: "sinex".into(),
        kinds: vec![CommandExecuted::declaration().clone()],
    };
    crate::source_declarations::register(&mut conn, std::slice::from_ref(&declaration))
        .await
        .unwrap();
    let mut offered = batch(vec![
        keyed(&source.name, 0, 1, 1),
        keyed(&source.name, 1, 1, 1),
    ]);
    offered.kind = BatchKind::Replay {
        operation: OperationId::new(),
        source: Some(source.clone()),
        host: Some("synthetic".into()),
    };
    let provenance = register::provenance(&mut conn, &offered, None)
        .await
        .unwrap();
    assert_eq!(provenance.family.as_deref(), Some("sinex"));
    assert_eq!(provenance.source_version, Some(1));
    assert_eq!(
        provenance.source_fingerprint,
        Some(declaration.fingerprint())
    );
    let mut wrong_source = offered.clone();
    if let RecordOutcome::Events { events, .. } = &mut wrong_source.records[0] {
        events[1].source = "synthetic.other".into();
    }
    let error = register::provenance(&mut conn, &wrong_source, None)
        .await
        .err()
        .expect("a later event cannot borrow the first event's source");
    assert!(
        error
            .to_string()
            .contains("outside its built-in source declaration")
    );
    for version in [CommandImported::VERSION, 9_999] {
        let mut wrong_kind = offered.clone();
        if let RecordOutcome::Events { events, .. } = &mut wrong_kind.records[0] {
            events[1].event_type = CommandImported::EVENT_TYPE.into();
            events[1].kind_version = version;
        }
        assert!(
            register::provenance(&mut conn, &wrong_kind, None)
                .await
                .is_err(),
            "a registered kind of another source or an unavailable version cannot join a permitted batch"
        );
    }
}

#[devkit::test]
async fn immutable_registration_checks_the_whole_frame_and_exact_versions(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let d = declared("example.reading", 9);
    let mut tx = conn.begin().await.unwrap();
    let first = sinex_schema::kinds::register(&mut tx, "example", std::slice::from_ref(&d))
        .await
        .unwrap();
    assert_eq!(
        first,
        sinex_schema::kinds::register(&mut tx, "example", std::slice::from_ref(&d))
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    let mut changed = d.clone();
    changed.search = sinex_model::kinds::Search::Words;
    let tenth = declared("example.reading", 10);
    let mut tx = conn.begin().await.unwrap();
    assert!(
        sinex_schema::kinds::register(&mut tx, "example", &[tenth.clone(), changed])
            .await
            .unwrap_err()
            .to_string()
            .contains("definition_conflict")
    );
    tx.rollback().await.unwrap();
    assert!(
        sinex_schema::kinds::load(&mut conn, std::slice::from_ref(&tenth.kind))
            .await
            .unwrap()
            .is_empty()
    );
    let mut tx = conn.begin().await.unwrap();
    sinex_schema::kinds::register(&mut tx, "example", std::slice::from_ref(&tenth))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        sinex_schema::kinds::load(&mut conn, &[d.kind.clone(), tenth.kind.clone()])
            .await
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        [d.kind, tenth.kind]
    );
    let mut bad = declared("notification.shown", 3);
    bad.declaring_producer = "example".into();
    let mut tx = conn.begin().await.unwrap();
    assert!(
        sinex_schema::kinds::register(&mut tx, "example", &[bad])
            .await
            .unwrap_err()
            .to_string()
            .contains("namespace_refused")
    );
    tx.rollback().await.unwrap();
}

#[devkit::test]
async fn external_validation_and_rules_apply_on_every_writer_route(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let d = declared("example.reading", 10);
    let mut tx = conn.begin().await.unwrap();
    sinex_schema::kinds::register(&mut tx, "example", std::slice::from_ref(&d))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    for kind in [
        BatchKind::Api {
            actor: "test".into(),
        },
        BatchKind::Replay {
            operation: OperationId::new(),
            source: None,
            host: None,
        },
        BatchKind::Derived {
            derivation: "test".into(),
            scope: DerivedScope::Position {
                inputs: vec![],
                position: 0,
                after: None,
                read: Default::default(),
            },
        },
    ] {
        let event = Event::submitted(
            d.kind.clone(),
            json!({"id":"one","at":"2026-02-30T00:00:00Z","value":"secret-value"}),
            "example".into(),
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(1),
            [0; 32],
            Class::Open,
        );
        let mut batch = batch(vec![event]);
        batch.kind = kind;
        let mut tx = conn.begin().await.unwrap();
        let error = tx
            .admit_fixture(&batch, &NoDerivations)
            .await
            .unwrap_err()
            .to_string();
        assert!(!error.contains("secret-value"));
        tx.rollback().await.unwrap();
    }
    let event = Event::submitted(
        d.kind,
        json!({"id":"one","at":"2026-10-27T12:00:00+02:00","value":1}),
        "example".into(),
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        [0; 32],
        Class::Open,
    );
    let out = admit_one(&mut conn, &batch(vec![event])).await;
    assert_eq!(out.admitted, 1);
    let metadata: (i64, String) = sqlx::query_as("SELECT kind_version,validation FROM core.events")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(metadata, (10, "validated".into()));
}

#[devkit::test]
async fn concurrent_registration_returns_one_immutable_definition(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let d = declared("example.concurrent", 9);
    let register = |url: String, d: KindDeclaration| async move {
        let mut conn = PgConnection::connect(&url).await.unwrap();
        let mut tx = conn.begin().await.unwrap();
        let result = sinex_schema::kinds::register(&mut tx, "example", &[d])
            .await
            .unwrap();
        tx.commit().await.unwrap();
        result
    };
    let (a, b) = tokio::join!(register(url.clone(), d.clone()), register(url.clone(), d));
    assert_eq!(a, b);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM registry.event_types WHERE name='example.concurrent'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(count, 1);
}

#[devkit::test]
async fn current_apply_is_read_only_and_preserves_outside_declarations(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let d = declared("example.current", 9);
    let mut tx = conn.begin().await.unwrap();
    sinex_schema::kinds::register(&mut tx, "example", std::slice::from_ref(&d))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    conn.execute("SET default_transaction_read_only = on")
        .await
        .unwrap();
    assert_eq!(
        sinex_schema::apply(&mut conn).await.unwrap(),
        sinex_schema::Applied::Current {
            version: sinex_schema::VERSION
        }
    );
    assert_eq!(
        sinex_schema::kinds::load(&mut conn, std::slice::from_ref(&d.kind))
            .await
            .unwrap()[&d.kind],
        d
    );
    let once = sinex_schema::catalog(&mut conn).await.unwrap();
    sinex_schema::apply(&mut conn).await.unwrap();
    assert_eq!(once, sinex_schema::catalog(&mut conn).await.unwrap());
    let mut kind_prefixes = sinex_schema::kinds::KindPrefixes::default();
    kind_prefixes.add_mapping("example=different").unwrap();
    assert!(
        sinex_schema::apply_with_kind_prefixes(&mut conn, &kind_prefixes)
            .await
            .unwrap_err()
            .to_string()
            .contains("definition_conflict")
    );
    assert_eq!(once, sinex_schema::catalog(&mut conn).await.unwrap());
}

#[devkit::test]
async fn search_modes_apply_to_live_indexing_and_its_rebuild(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let excluded = declared("example.raw", 9);
    let mut searchable = declared("example.typed", 9);
    searchable.search = sinex_model::kinds::Search::WordsAndTrigram;
    let mut words = declared("example.words", 9);
    words.search = sinex_model::kinds::Search::Words;
    let mut tx = conn.begin().await.unwrap();
    sinex_schema::kinds::register(
        &mut tx,
        "example",
        &[excluded.clone(), searchable.clone(), words.clone()],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let events = [&excluded, &searchable, &words]
        .into_iter()
        .map(|d| {
            Event::submitted(
                d.kind.clone(),
                json!({"id":"one","at":"2026-10-27T12:00:00Z","value":1}),
                "example".into(),
                Origin::Record {
                    location: RecordLocation {
                        material: MaterialId::new(),
                        record_offset: 0,
                    },
                    output_index: 0,
                },
                ReadingOrder(1),
                [0; 32],
                Class::Open,
            )
        })
        .collect();
    admit_one(&mut conn, &batch(events)).await;
    let page = crate::commit_log::tests::after(&mut conn, 0, 10, crate::PAGE_BYTES)
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    crate::read_models::apply_search_text(&mut tx, &page.events)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let indexed:Vec<String>=sqlx::query_scalar("SELECT e.event_type FROM core.search_text s JOIN core.events e ON e.id=s.event_id ORDER BY 1").fetch_all(&mut *conn).await.unwrap();
    assert_eq!(indexed, ["example.typed", "example.words"]);
    conn.execute("TRUNCATE core.search_text").await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    crate::read_models::apply_search_text(&mut tx, &page.events)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let indexed:Vec<String>=sqlx::query_scalar("SELECT e.event_type FROM core.search_text s JOIN core.events e ON e.id=s.event_id ORDER BY 1").fetch_all(&mut *conn).await.unwrap();
    assert_eq!(indexed, ["example.typed", "example.words"]);
}

/// Make `event` a reading stored before its kind declared rules: its kind's
/// historical version one, saved with no rules, and the reading at that
/// version, unvalidated. Stores that predate kind versions hold such readings.
async fn as_historical_reading(conn: &mut PgConnection, event: &Event) {
    let historical = KindDeclaration::historical(event.event_type.clone());
    sqlx::query("INSERT INTO registry.event_types (name, version, declaring_producer, payload_schema, normalization,
          key_rule, replace_rule, time_rule, field_hints, removed_rule, keep_known, owned_blobs, search, definition_hash)
          VALUES ($1,1,$2,NULL,$3,'null',NULL,'null','[]','null','{}','[]',$4,$5)")
        .bind(&historical.kind.name)
        .bind(&historical.declaring_producer)
        .bind(historical.normalization.as_db())
        .bind(historical.search.as_db())
        .bind(historical.definition_hash())
        .execute(&mut *conn)
        .await
        .unwrap();
    // Event rows are immutable; the guard is bypassed for this setup only.
    let mut tx = conn.begin().await.unwrap();
    tx.execute("SET LOCAL session_replication_role = replica")
        .await
        .unwrap();
    sqlx::query(
        "UPDATE core.events SET kind_version = 1, validation = 'unvalidated' WHERE id = $1",
    )
    .bind(event.id.0)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

#[devkit::test]
async fn a_removal_of_a_historical_reading_keeps_its_payload_class_and_exact_reference(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut original = keyed("example", 1, 1, 1);
    original.class = Class::Guarded;
    let location = original.location().unwrap().0;
    admit_one(&mut conn, &batch(vec![original.clone()])).await;
    as_historical_reading(&mut conn, &original).await;
    let mut removal = batch(vec![]);
    removal.archive = vec![ArchiveRequest::RemovedAtSource {
        locations: vec![location],
    }];
    assert_eq!(admit_one(&mut conn, &removal).await.admitted, 1);
    let reading:(i64,String,String,Value,String)=sqlx::query_as("SELECT e.kind_version,e.validation,e.class,e.payload,e.record_state FROM core.live_equivalence l JOIN core.events e ON e.id=l.event_id WHERE e.source='example'").fetch_one(&mut *conn).await.unwrap();
    assert_eq!(
        reading,
        (
            1,
            "unvalidated".into(),
            "guarded".into(),
            original.payload,
            "removed".into()
        )
    );
}

#[devkit::test]
async fn exact_versions_never_select_another_versions_schema(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ninth = declared("example.versions", 9);
    let mut tenth = declared("example.versions", 10);
    tenth.payload_schema.as_mut().unwrap()["properties"]["value"] = json!({"type":"string"});
    let mut tx = conn.begin().await.unwrap();
    sinex_schema::kinds::register(&mut tx, "example", &[ninth.clone(), tenth.clone()])
        .await
        .unwrap();
    tx.commit().await.unwrap();
    for (d, value) in [(&ninth, json!(9)), (&tenth, json!("ten"))] {
        let make = |value: Value| {
            Event::submitted(
                d.kind.clone(),
                json!({"id":format!("v{}",d.kind.version),"at":"2026-10-27T12:00:00Z","value":value}),
                "example".into(),
                Origin::Record {
                    location: RecordLocation {
                        material: MaterialId::new(),
                        record_offset: 0,
                    },
                    output_index: 0,
                },
                ReadingOrder(1),
                [0; 32],
                Class::Open,
            )
        };
        let invalid = if value.is_string() {
            json!(10)
        } else {
            json!("nine")
        };
        let mut tx = conn.begin().await.unwrap();
        assert!(
            tx.admit_fixture(&batch(vec![make(invalid)]), &NoDerivations)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        assert_eq!(
            admit_one(&mut conn, &batch(vec![make(value)]))
                .await
                .admitted,
            1
        );
    }
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT kind_version FROM core.events ORDER BY kind_version")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    assert_eq!(versions, [9, 10]);
}

#[devkit::test]
async fn a_saved_definition_hash_cannot_disagree_with_its_fields(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    conn.execute("INSERT INTO registry.event_types (name,version,declaring_producer,payload_schema,normalization,key_rule,replace_rule,time_rule,field_hints,removed_rule,keep_known,owned_blobs,search,definition_hash) VALUES ('example.broken',9,'example',NULL,'json','{\"rule\":\"location\"}','suppress_repeat','{\"rule\":\"unknown\"}','[]','{\"rule\":\"never\"}',ARRAY[]::text[],'[]','words_and_trigram','different-hash')").await.unwrap();
    let error = sinex_schema::kinds::load(
        &mut conn,
        &[KindRef {
            name: "example.broken".into(),
            version: 9,
        }],
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(error.contains("definition_conflict"));
}

#[devkit::test]
async fn a_saved_rust_declaration_needs_the_exact_executable_validator(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut declaration = sinex_model::event_types::CommandExecuted::declaration().clone();
    conn.execute("ALTER TABLE registry.event_types DISABLE TRIGGER keep_definition;
        UPDATE registry.event_types SET payload_schema=payload_schema || jsonb_build_object('description','Previous wording') WHERE name='command.executed';
        ALTER TABLE registry.event_types ENABLE TRIGGER keep_definition").await.unwrap();
    sinex_schema::kinds::require_bundled(&mut conn)
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(&batch(vec![keyed("test", 1, 1, 1)]), &NoDerivations)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    declaration.kind.version = 9;
    sqlx::query("INSERT INTO registry.event_types (name,version,declaring_producer,payload_schema,normalization,key_rule,replace_rule,time_rule,field_hints,removed_rule,keep_known,owned_blobs,search,definition_hash) SELECT name,$1,declaring_producer,payload_schema,normalization,key_rule,replace_rule,time_rule,field_hints,removed_rule,keep_known,owned_blobs,search,$2 FROM registry.event_types WHERE name=$3 AND version=2")
        .bind(9i64).bind(declaration.definition_hash()).bind(&declaration.kind.name).execute(&mut *conn).await.unwrap();
    let mut reading = keyed("test", 1, 1, 1);
    reading.kind_version = 9;
    let mut tx = conn.begin().await.unwrap();
    let error = tx
        .admit_fixture(&batch(vec![reading]), &NoDerivations)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("validator_unavailable"));
    tx.rollback().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.events")
            .fetch_one(&mut *conn)
            .await
            .unwrap(),
        0
    );
}

#[devkit::test]
async fn applying_a_changed_bundled_definition_refuses_startup(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut declaration = sinex_model::event_types::CommandExecuted::declaration().clone();
    declaration.search = sinex_model::kinds::Search::None;
    conn.execute("ALTER TABLE registry.event_types DISABLE TRIGGER keep_definition")
        .await
        .unwrap();
    sqlx::query("UPDATE registry.event_types SET search='none',definition_hash=$1 WHERE name=$2 AND version=2")
        .bind(declaration.definition_hash()).bind(&declaration.kind.name).execute(&mut *conn).await.unwrap();
    conn.execute("ALTER TABLE registry.event_types ENABLE TRIGGER keep_definition")
        .await
        .unwrap();
    assert!(
        sinex_schema::apply(&mut conn)
            .await
            .unwrap_err()
            .to_string()
            .contains("definition_conflict")
    );
    assert_eq!(
        sinex_schema::kinds::load(&mut conn, std::slice::from_ref(&declaration.kind))
            .await
            .unwrap()[&declaration.kind],
        declaration
    );
}

#[devkit::test]
async fn field_hints_are_saved_without_setting_a_kind_wide_class(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut declaration = declared("example.field_classes", 2);
    declaration.field_hints = vec![sinex_model::kinds::FieldHint {
        field: "/value".into(),
        class: Class::Guarded,
    }];
    let mut tx = conn.begin().await.unwrap();
    sinex_schema::kinds::register(&mut tx, "example", std::slice::from_ref(&declaration))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        sinex_schema::kinds::load(&mut conn, std::slice::from_ref(&declaration.kind))
            .await
            .unwrap()[&declaration.kind],
        declaration
    );
    for (index, supplied_class) in [Class::Open, Class::Guarded].into_iter().enumerate() {
        let event = Event::submitted(
            declaration.kind.clone(),
            json!({"id":index.to_string(),"at":"2026-10-27T12:00:00Z","value":index}),
            "example".into(),
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(1),
            [index as u8; 32],
            supplied_class,
        );
        let id = event.id;
        assert_eq!(admit_one(&mut conn, &batch(vec![event])).await.admitted, 1);
        let class: String = sqlx::query_scalar("SELECT class FROM core.events WHERE id=$1")
            .bind(id.0)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(class, crate::privacy::class_name(supplied_class));
    }
}

#[devkit::test]
async fn admission_syncs_normalized_owned_bytes_without_draining_other_preparations(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    let blobs = crate::Blobs::open(root.path()).unwrap();
    let unrelated = blobs.put(b"unadmitted preparation").unwrap();
    let bytes = b"canonical payload bytes";
    let owned = blobs.put(bytes).unwrap();
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap()
        .with_blobs(Some(blobs.clone()));
    let mut declaration = declared("example.with-bytes", 1);
    let schema = declaration.payload_schema.as_mut().unwrap();
    schema["properties"]["blob"] = json!({"type":"string"});
    schema["properties"]["size"] = json!({"type":"integer", "minimum":0});
    declaration.replace_rule = Some(sinex_model::ReplaceRule::ReplaceWhenNewer);
    declaration
        .owned_blobs
        .push(sinex_model::kinds::OwnedBlobRule {
            field: "blob".into(),
            size: "size".into(),
            when: None,
        });
    let mut tx = conn.begin().await.unwrap();
    sinex_schema::kinds::register(&mut tx, "example", std::slice::from_ref(&declaration))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let event = Event::submitted(
        declaration.kind,
        json!({"id":"one", "at":"2026-10-27T12:00:00Z", "value":1, "blob":owned, "size":bytes.len()}),
        "example".into(),
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(2),
        [0; 32],
        Class::Open,
    );
    assert!(
        event.owned_blobs.is_empty(),
        "the declaration supplies the reference"
    );
    let offered = batch(vec![event]);
    assert_eq!(admit_one(&mut conn, &offered).await.admitted, 1);
    let catalog: Vec<String> =
        sqlx::query_scalar("SELECT hash FROM core.blob_extents ORDER BY hash")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    assert_eq!(catalog, std::slice::from_ref(&owned));
    assert!(blobs.contains(&mut conn, &unrelated).await.unwrap());
    let end: i64 = sqlx::query_scalar("SELECT committed_end FROM core.blob_segments")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(admit_one(&mut conn, &offered).await.repeats, 1);
    let after: i64 = sqlx::query_scalar("SELECT committed_end FROM core.blob_segments")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(after, end);
    let older_bytes = b"older offered original bytes";
    let older_blob = blobs.put(older_bytes).unwrap();
    let mut older = offered.clone();
    if let RecordOutcome::Events { events, .. } = &mut older.records[0] {
        events[0].id = EventId::new();
        events[0].reading_order = ReadingOrder(1);
        events[0].record_hash = [1; 32];
        events[0].payload["blob"] = json!(older_blob);
        events[0].payload["size"] = json!(older_bytes.len());
    }
    assert_eq!(admit_one(&mut conn, &older).await.older, 1);
    let stored: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM core.blob_extents WHERE hash=$1)")
            .bind(&older_blob)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert!(!stored, "a suppressed offer has no event to own its bytes");
    let boundary: i64 = sqlx::query_scalar("SELECT committed_end FROM core.blob_segments")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(boundary, end);
    conn.close().await.unwrap();
    drop(blobs);
    let reopened = crate::Blobs::open(root.path()).unwrap();
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    reopened.recover(&mut conn).await.unwrap();
    assert_eq!(
        reopened
            .read(&reopened.locate(&mut conn, &owned).await.unwrap())
            .unwrap(),
        bytes
    );
    assert!(!reopened.contains(&mut conn, &older_blob).await.unwrap());
    assert!(!reopened.contains(&mut conn, &unrelated).await.unwrap());
}
