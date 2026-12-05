use super::*;
use sinex_model::{KindDeclaration, KindRef};
use sinex_protocol::{
    DeclarationHash, ProducerReplay, ReplayBatch, ReplayScopeQuery, ReplaySelection,
};

pub(super) fn declaration(name: &str) -> KindDeclaration {
    let mut d = KindDeclaration::schemaless(
        KindRef {
            name: name.into(),
            version: 9,
        },
        "example".into(),
    );
    d.payload_schema = Some(
        json!({"type":"object","properties":{"id":{"type":"string"},"text":{"type":"string"}},"required":["id","text"],"additionalProperties":false}),
    );
    d.key_rule = Some(sinex_model::kinds::KeyRule::Fields {
        fields: vec!["id".into()],
    });
    d
}

fn event(d: &KindDeclaration, material: MaterialId, text: &str, order: i64) -> ProducerEvent {
    ProducerEvent {
        kind: d.kind.clone(),
        payload: json!({"id":"one","text":text}),
        location: Some(RecordLocation {
            material,
            record_offset: 0,
        }),
        output_index: 0,
        parents: vec![],
        reading_order: Some(order),
        class: sinex_model::Class::Open,
    }
}

async fn scope(h: &Harness, material: MaterialId) -> ReplaySelection {
    scope_for(h, material, None).await
}

async fn scope_for(
    h: &Harness,
    material: MaterialId,
    event_types: Option<Vec<String>>,
) -> ReplaySelection {
    let body = serde_json::to_vec(&sinex_protocol::ReplayQuery::Materials {
        query: ReplayScopeQuery {
            after: None,
            materials: vec![material],
            event_types,
            from: None,
            until: None,
        },
    })
    .unwrap();
    let answer = rpc(&h.client, h.subjects.replay_scope("example"), body.into())
        .await
        .unwrap();
    let sinex_protocol::ReplayReply::Materials { page } =
        serde_json::from_slice::<sinex_protocol::ReplayReply>(&answer.payload).unwrap()
    else {
        panic!("raw materials replay")
    };
    page.sequences.into_iter().next().unwrap()
}

#[devkit::test]
async fn a_transient_kind_registration_stays_pending_until_redelivery(
    db: devkit::pg::TestDatabase,
) {
    let d = declaration("example.reading");
    let h = Harness::start_with_source(db, "example", vec![d.clone()]).await;
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    // The counter survives rollback. The first schema write reports a
    // statement cancellation, and the next can finish on redelivery.
    sqlx::raw_sql(
        "CREATE SEQUENCE test_kind_attempt;
         CREATE FUNCTION test_kind_write() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF nextval('test_kind_attempt') = 1 THEN
                 RAISE EXCEPTION 'synthetic kind write cancellation' USING ERRCODE = '57014';
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER test_kind_write BEFORE INSERT ON registry.event_types
         FOR EACH ROW WHEN (NEW.name = 'example.reading') EXECUTE FUNCTION test_kind_write();",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let frame = Ingress::RegisterKinds {
        frame: "retry-declaration".into(),
        declarations: vec![d.clone()],
    };

    let ack = h.send("example", &frame).await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    assert_eq!(kinds(&ack), json!([[d.kind, d.definition_hash()]]));
    assert_eq!(h.send("example", &frame).await, ack);
    assert_eq!(h.count("SELECT last_value FROM test_kind_attempt").await, 2);
    assert_eq!(
        h.count("SELECT count(*) FROM core.ingress_frames WHERE frame = 'retry-declaration'")
            .await,
        1
    );
    assert_eq!(
        h.count("SELECT count(*) FROM registry.event_types WHERE name = 'example.reading'")
            .await,
        1
    );
}

#[devkit::test]
async fn registration_is_atomic_and_a_reconnect_gets_the_saved_hashes(
    db: devkit::pg::TestDatabase,
) {
    let d = declaration("example.reading");
    let h = Harness::start_with_source(db, "example", vec![d.clone()]).await;
    let frame = Ingress::RegisterKinds {
        frame: "declarations".into(),
        declarations: vec![d.clone()],
    };
    let registered = h.send("example", &frame).await;
    assert_eq!(registered.refusal(), None);
    let hello = ProducerHello {
        event_types: vec![d.kind.name.clone()],
        ..ProducerHello::default()
    };
    let connected = sinex_source_core::drivers::producer::Producer::connect(
        h.nats.url(),
        None,
        h.subjects.clone(),
        "example",
        &hello,
    )
    .await;
    assert!(connected.is_ok());
    let other = sinex_source_core::drivers::producer::Producer::connect(
        h.nats.url(),
        None,
        h.subjects.clone(),
        "session",
        &hello,
    )
    .await;
    assert!(matches!(
        other,
        Err(sinex_source_core::drivers::producer::Error::Configuration(
            _
        ))
    ));
    assert_eq!(registered, h.send("example", &frame).await);
    assert_eq!(kinds(&registered), json!([[d.kind, d.definition_hash()]]));
    let mut changed = d.clone();
    changed.search = sinex_model::kinds::Search::None;
    let mut tenth = d.clone();
    tenth.kind.version = 10;
    let refused = h
        .send(
            "example",
            &Ingress::RegisterKinds {
                frame: "conflict".into(),
                declarations: vec![tenth, changed],
            },
        )
        .await;
    assert_eq!(
        refused.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Configuration)
    );
    assert!(
        refused
            .refusal()
            .unwrap()
            .1
            .contains("outside the configured family")
    );
    assert_eq!(
        h.count(
            "SELECT count(*) FROM registry.event_types WHERE name='example.reading' AND version=10"
        )
        .await,
        0
    );
    let mut other_family = d.clone();
    other_family.kind.name = "polylogue.message".into();
    assert!(
        h.send(
            "example",
            &Ingress::RegisterKinds {
                frame: "other-family".into(),
                declarations: vec![other_family]
            }
        )
        .await
        .refusal()
        .unwrap()
        .1
        .contains("outside the configured family")
    );
    for name in ["example..reading", "example.reading.", "example."] {
        let mut invalid = d.clone();
        invalid.kind.name = name.into();
        let refused = h
            .send(
                "example",
                &Ingress::RegisterKinds {
                    frame: format!("invalid-name-{name}"),
                    declarations: vec![invalid],
                },
            )
            .await;
        assert_eq!(
            refused.refusal().map(|(kind, _)| kind),
            Some(FrameRefusal::Configuration)
        );
        assert!(
            refused
                .refusal()
                .unwrap()
                .1
                .contains("outside the configured family")
        );
        assert_eq!(
            h.count(&format!(
                "SELECT count(*) FROM registry.event_types WHERE name='{name}'"
            ))
            .await,
            0
        );
    }
    let (material, frame) = h.material_for("example", "bytes", b"one\n");
    assert_eq!(h.send("example", &frame).await.refusal(), None);
    let mut unknown = event(&d, material, "one", 1);
    unknown.kind.version = 10;
    assert!(
        h.send(
            "example",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "unknown-version".into(),
                events: vec![unknown],
                failures: vec![]
            }
        )
        .await
        .refusal()
        .is_some()
    );
    let mut invalid = event(&d, material, "private fixture", 1);
    invalid.payload["text"] = json!(false);
    let refusal = h
        .send(
            "example",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "invalid".into(),
                events: vec![invalid],
                failures: vec![],
            },
        )
        .await;
    assert!(refusal.refusal().is_some());
    assert_eq!(
        h.count("SELECT count(*) FROM core.events WHERE source='example'")
            .await,
        0
    );
    assert_eq!(h.count("SELECT count(*) FROM raw.materials").await, 1);
}

#[devkit::test]
async fn producer_replay_replaces_repeat_readings_and_rolls_back_invalid_later_batches(
    db: devkit::pg::TestDatabase,
) {
    let d = declaration("example.reading");
    let mut next = d.clone();
    next.kind.version = 10;
    next.payload_schema.as_mut().unwrap()["properties"]["count"] = json!({"type":"integer"});
    next.payload_schema.as_mut().unwrap()["required"] = json!(["id", "text", "count"]);
    let h = Harness::start_with_source(db, "example", vec![d.clone(), next.clone()]).await;
    assert_eq!(
        h.send(
            "example",
            &Ingress::RegisterKinds {
                frame: "declarations".into(),
                declarations: vec![d.clone()]
            }
        )
        .await
        .refusal(),
        None
    );
    let (material, bytes) = h.material_for("example", "bytes", b"one\n");
    assert_eq!(h.send("example", &bytes).await.refusal(), None);
    assert_eq!(
        h.send(
            "example",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "first".into(),
                events: vec![event(&d, material, "old", 10)],
                failures: vec![]
            }
        )
        .await
        .refusal(),
        None
    );
    let selection = scope(&h, material).await;
    let sequence = ProducerReplay {
        source: test_source("example"),
        operation: sinex_model::OperationId::new(),
        root: selection.root,
        materials: selection.materials,
        event_types: None,
        from: None,
        until: None,
        declarations: vec![DeclarationHash {
            kind: d.kind.clone(),
            hash: d.definition_hash(),
        }],
        parser_build: "producer-build".into(),
        parser_version: "1".into(),
        expected_live_hash: selection.expected_live_hash,
        batches: vec![ReplayBatch {
            events: vec![event(&d, material, "new", 0)],
            failures: vec![],
        }],
    };
    let replay = Ingress::ReplaySequence {
        frame: "replacement".into(),
        sequence: Box::new(sequence.clone()),
    };
    let ack = h.send("example", &replay).await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    assert_eq!(ack.admitted().len(), 1);
    assert_eq!(ack, h.send("example", &replay).await);
    assert_eq!(h.count("SELECT count(*) FROM core.events e WHERE source='example' AND payload->>'text'='new' AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)").await,1);
    let current = scope(&h, material).await;
    let mut invalid = sequence.clone();
    invalid.operation = sinex_model::OperationId::new();
    invalid.expected_live_hash = current.expected_live_hash.clone();
    invalid.batches[0].events[0].payload["text"] = json!("would roll back");
    let mut bad = event(&d, material, "invalid", 0);
    bad.payload["text"] = json!(5);
    invalid.batches.push(ReplayBatch {
        events: vec![bad],
        failures: vec![],
    });
    assert!(
        h.send(
            "example",
            &Ingress::ReplaySequence {
                frame: "invalid-replacement".into(),
                sequence: Box::new(invalid.clone())
            }
        )
        .await
        .refusal()
        .is_some()
    );
    assert_eq!(h.count("SELECT count(*) FROM core.events e WHERE source='example' AND payload->>'text'='new' AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)").await,1);
    let mut corrected = invalid;
    corrected.batches.pop();
    let corrected_ack = h
        .send(
            "example",
            &Ingress::ReplaySequence {
                frame: "changed-failed-operation".into(),
                sequence: Box::new(corrected),
            },
        )
        .await;
    assert!(
        corrected_ack
            .refusal()
            .unwrap()
            .1
            .contains("replay_build_changed")
    );
    assert_eq!(h.count("SELECT count(*) FROM core.events e WHERE payload->>'text'='new' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)").await,1);
    let mut changed = sequence;
    changed.parser_build = "changed".into();
    changed.expected_live_hash = current.expected_live_hash;
    let changed_ack = h
        .send(
            "example",
            &Ingress::ReplaySequence {
                frame: "changed-operation".into(),
                sequence: Box::new(changed),
            },
        )
        .await;
    assert!(
        changed_ack
            .refusal()
            .unwrap()
            .1
            .contains("replay_build_changed")
    );

    assert_eq!(
        h.send(
            "example",
            &Ingress::RegisterKinds {
                frame: "next-schema".into(),
                declarations: vec![next.clone()]
            }
        )
        .await
        .refusal(),
        None
    );
    let selected = scope(&h, material).await;
    let mut replacement = event(&next, material, "version-ten", 0);
    replacement.payload["count"] = json!(3);
    let sequence = ProducerReplay {
        source: test_source("example"),
        operation: sinex_model::OperationId::new(),
        root: selected.root,
        materials: selected.materials,
        event_types: None,
        from: None,
        until: None,
        declarations: vec![DeclarationHash {
            kind: next.kind.clone(),
            hash: next.definition_hash(),
        }],
        parser_build: "producer-build".into(),
        parser_version: "2".into(),
        expected_live_hash: selected.expected_live_hash,
        batches: vec![ReplayBatch {
            events: vec![replacement],
            failures: vec![],
        }],
    };
    let ack = h
        .send(
            "example",
            &Ingress::ReplaySequence {
                frame: "new-schema-replay".into(),
                sequence: Box::new(sequence),
            },
        )
        .await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    assert_eq!(ack.admitted().len(), 1);
    assert_eq!(h.count("SELECT count(*) FROM core.events e WHERE e.source='example' AND e.kind_version=10 AND e.validation='validated' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)").await,1);
}

#[devkit::test]
async fn every_polylogue_repeat_kind_is_replaced_atomically_and_an_archived_record_reads_again(
    db: devkit::pg::TestDatabase,
) {
    let declarations: Vec<_> = [
        "delivery",
        "delivery_outcome",
        "note",
        "setting",
        "kept_result",
        "tombstone_notice",
    ]
    .into_iter()
    .map(|name| {
        let mut d = declaration(&format!("polylogue.{name}"));
        d.declaring_producer = "polylogue".into();
        d.kind.version = 2;
        d
    })
    .collect();
    let h = Harness::start_with_source(db, "polylogue", declarations.clone()).await;
    assert_eq!(
        h.send(
            "polylogue",
            &Ingress::RegisterKinds {
                frame: "all-repeat-kinds".into(),
                declarations: declarations.clone()
            }
        )
        .await
        .refusal(),
        None
    );
    let (material, bytes) = h.material_for("polylogue", "bytes", b"requests\n");
    assert_eq!(h.send("polylogue", &bytes).await.refusal(), None);
    let events = |text: &str, order| {
        declarations
            .iter()
            .map(|d| event(d, material, text, order))
            .collect()
    };
    let first = h
        .send(
            "polylogue",
            &Ingress::Events {
                source: Some(test_source("polylogue")),
                frame: "first".into(),
                events: events("old", 10),
                failures: vec![],
            },
        )
        .await;
    assert_eq!(first.admitted().len(), 6);
    // Archive is not hiding: a replay reads the archived record again and
    // its new reading is live beside the replaced ones.
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let archived = crate::lifecycle::run(
        &mut conn,
        &h.writer,
        sinex_model::lifecycle::Act::Archive,
        "agent:test",
        sinex_model::lifecycle::Scope::Events {
            events: vec![first.admitted()[0]],
            query: None,
        },
        false,
    )
    .await
    .unwrap();
    assert!(
        matches!(archived, crate::lifecycle::Answer::Done(_)),
        "{archived:?}"
    );
    for (round, order) in [0, 0, 20].into_iter().enumerate() {
        let replacement = format!("replacement-{round}");
        let body = serde_json::to_vec(&sinex_protocol::ReplayQuery::Materials {
            query: ReplayScopeQuery {
                after: None,
                materials: vec![material],
                event_types: None,
                from: None,
                until: None,
            },
        })
        .unwrap();
        let answer = rpc(&h.client, h.subjects.replay_scope("polylogue"), body.into())
            .await
            .unwrap();
        let sinex_protocol::ReplayReply::Materials { page } =
            serde_json::from_slice::<sinex_protocol::ReplayReply>(&answer.payload).unwrap()
        else {
            panic!("raw materials replay")
        };
        let selected = &page.sequences[0];
        let sequence = ProducerReplay {
            source: test_source("polylogue"),
            operation: sinex_model::OperationId::new(),
            root: selected.root,
            materials: selected.materials.clone(),
            event_types: None,
            from: None,
            until: None,
            declarations: declarations
                .iter()
                .map(|d| DeclarationHash {
                    kind: d.kind.clone(),
                    hash: d.definition_hash(),
                })
                .collect(),
            parser_build: "synthetic-producer".into(),
            parser_version: "2".into(),
            expected_live_hash: selected.expected_live_hash.clone(),
            batches: vec![ReplayBatch {
                events: events(&replacement, order),
                failures: vec![],
            }],
        };
        let frame = Ingress::ReplaySequence {
            frame: format!("all-six-replacement-{round}"),
            sequence: Box::new(sequence),
        };
        let ack = h.send("polylogue", &frame).await;
        assert_eq!(ack.refusal(), None, "{ack:?}");
        assert_eq!(ack.admitted().len(), 6);
        assert_eq!(ack, h.send("polylogue", &frame).await);
        assert_eq!(h.count(&format!("SELECT count(*) FROM core.events e WHERE e.source='polylogue' AND payload->>'text'='{replacement}' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)")).await,6);
    }
}

#[devkit::test]
async fn changed_live_readings_refuse_a_prepared_replay(db: devkit::pg::TestDatabase) {
    let mut d = declaration("example.concurrent");
    d.replace_rule = Some(sinex_model::ReplaceRule::ReplaceWhenNewer);
    let h = Harness::start_with_source(db, "example", vec![d.clone()]).await;
    assert_eq!(
        h.send(
            "example",
            &Ingress::RegisterKinds {
                frame: "declarations".into(),
                declarations: vec![d.clone()]
            }
        )
        .await
        .refusal(),
        None
    );
    let (material, bytes) = h.material_for("example", "bytes", b"request\n");
    assert_eq!(h.send("example", &bytes).await.refusal(), None);
    h.send(
        "example",
        &Ingress::Events {
            source: Some(test_source("example")),
            frame: "first".into(),
            events: vec![event(&d, material, "first", 1)],
            failures: vec![],
        },
    )
    .await;
    let selected = scope(&h, material).await;
    let newer = h
        .send(
            "example",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "arrived".into(),
                events: vec![event(&d, material, "arrived", 2)],
                failures: vec![],
            },
        )
        .await;
    assert_eq!(newer.admitted().len(), 1);
    let sequence = ProducerReplay {
        source: test_source("example"),
        operation: sinex_model::OperationId::new(),
        root: selected.root,
        materials: selected.materials,
        event_types: None,
        from: None,
        until: None,
        declarations: vec![DeclarationHash {
            kind: d.kind.clone(),
            hash: d.definition_hash(),
        }],
        parser_build: "synthetic-producer".into(),
        parser_version: "2".into(),
        expected_live_hash: selected.expected_live_hash,
        batches: vec![ReplayBatch {
            events: vec![event(&d, material, "replacement", 0)],
            failures: vec![],
        }],
    };
    let refused = h
        .send(
            "example",
            &Ingress::ReplaySequence {
                frame: "stale-replay".into(),
                sequence: Box::new(sequence),
            },
        )
        .await;
    assert!(refused.refusal().unwrap().1.contains("replay_live_changed"));
    assert_eq!(h.count("SELECT count(*) FROM core.events e WHERE payload->>'text'='arrived' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)").await,1);
}

#[devkit::test]
async fn readings_outside_the_selected_kind_do_not_invalidate_replay(db: devkit::pg::TestDatabase) {
    let selected_kind = declaration("example.selected");
    let other_kind = declaration("example.other");
    let h = Harness::start_with_source(
        db,
        "example",
        vec![selected_kind.clone(), other_kind.clone()],
    )
    .await;
    assert_eq!(
        h.send(
            "example",
            &Ingress::RegisterKinds {
                frame: "declarations".into(),
                declarations: vec![selected_kind.clone(), other_kind.clone()]
            }
        )
        .await
        .refusal(),
        None
    );
    let (material, bytes) = h.material_for("example", "bytes", b"one\n");
    assert_eq!(h.send("example", &bytes).await.refusal(), None);
    assert_eq!(
        h.send(
            "example",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "old".into(),
                events: vec![event(&selected_kind, material, "old", 1)],
                failures: vec![]
            }
        )
        .await
        .refusal(),
        None
    );
    let event_types = Some(vec![selected_kind.kind.name.clone()]);
    let selected = scope_for(&h, material, event_types.clone()).await;
    assert_eq!(
        h.send(
            "example",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "outside".into(),
                events: vec![event(&other_kind, material, "outside", 2)],
                failures: vec![]
            }
        )
        .await
        .refusal(),
        None
    );
    let sequence = ProducerReplay {
        source: test_source("example"),
        operation: sinex_model::OperationId::new(),
        root: selected.root,
        materials: selected.materials,
        event_types,
        from: None,
        until: None,
        declarations: vec![DeclarationHash {
            kind: selected_kind.kind.clone(),
            hash: selected_kind.definition_hash(),
        }],
        parser_build: "synthetic".into(),
        parser_version: "1".into(),
        expected_live_hash: selected.expected_live_hash,
        batches: vec![ReplayBatch {
            events: vec![event(&selected_kind, material, "replacement", 0)],
            failures: vec![],
        }],
    };
    let ack = h
        .send(
            "example",
            &Ingress::ReplaySequence {
                frame: "replay".into(),
                sequence: Box::new(sequence),
            },
        )
        .await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    assert_eq!(ack.admitted().len(), 1);
    assert_eq!(h.count("SELECT count(*) FROM core.events e WHERE payload->>'text'='outside' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)").await,1);
}

#[devkit::test]
async fn explicit_and_writer_assigned_orders_share_a_counter_across_retries(
    db: devkit::pg::TestDatabase,
) {
    let mut d = declaration("example.assigned");
    d.replace_rule = Some(sinex_model::ReplaceRule::ReplaceWhenNewer);
    let h = Harness::start_with_source(db, "example", vec![d.clone()]).await;
    assert_eq!(
        h.send(
            "example",
            &Ingress::RegisterKinds {
                frame: "assigned-kind".into(),
                declarations: vec![d.clone()]
            }
        )
        .await
        .refusal(),
        None
    );
    let (material, frame) = h.material_for("example", "assigned-material", b"synthetic source\n");
    assert_eq!(h.send("example", &frame).await.refusal(), None);
    for (ordinal, text) in ["A", "B", "A"].into_iter().enumerate() {
        let mut offered = event(&d, material, text, 0);
        offered.reading_order = None;
        let frame = Ingress::Events {
            source: Some(test_source("example")),
            frame: format!("assigned-{ordinal}"),
            events: vec![offered],
            failures: vec![],
        };
        let first = h.send("example", &frame).await;
        assert_eq!(first.refusal(), None, "{first:?}");
        assert_eq!(first.admitted().len(), 1);
        let again = h.send("example", &frame).await;
        assert_eq!(again.admitted(), first.admitted());
        assert_eq!(again.commit_seq(), first.commit_seq());
    }
    let mut assigned = event(&d, material, "C", 0);
    assigned.reading_order = None;
    for (name, events) in [
        ("explicit", vec![event(&d, material, "B", 40)]),
        ("lower-explicit", vec![event(&d, material, "lower", 1)]),
        ("mixed", vec![event(&d, material, "late", 2), assigned]),
    ] {
        let frame = Ingress::Events {
            source: Some(test_source("example")),
            frame: name.into(),
            events,
            failures: vec![],
        };
        let first = h.send("example", &frame).await;
        assert_eq!(first.refusal(), None, "{first:?}");
        let again = h.send("example", &frame).await;
        assert_eq!(again.admitted(), first.admitted());
        assert_eq!(again.commit_seq(), first.commit_seq());
    }
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let orders=sqlx::query_scalar!("SELECT reading_order FROM core.events WHERE event_type='example.assigned' ORDER BY commit_seq").fetch_all(&mut conn).await.unwrap();
    assert_eq!(orders, vec![0, 1, 2, 40, 41]);
    let live=sqlx::query_scalar!("SELECT payload->>'text' FROM core.events e WHERE event_type='example.assigned' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)").fetch_one(&mut conn).await.unwrap();
    assert_eq!(live.as_deref(), Some("C"));
    let counter = sqlx::query_scalar!(
        "SELECT reading_order FROM core.producer_orders WHERE event_type='example.assigned'"
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(counter, 41);
}
