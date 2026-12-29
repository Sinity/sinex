use super::*;
use sinex_model::{KindDeclaration, KindRef};
use sinex_protocol::{
    DeclarationHash, ProducerReplay, ReplayBatch, ReplayScopePage, ReplayScopeQuery,
    ReplaySelection,
};

pub(super) fn declaration(name: &str) -> KindDeclaration {
    let mut d = KindDeclaration::schemaless(
        KindRef {
            name: name.into(),
            version: 9,
        },
        "example".into(),
        Some(sinex_model::event_types::RecallClass::Act),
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
    replay_scope_reply(
        h,
        ReplayScopeQuery {
            after: None,
            materials: vec![material],
            event_types,
            from: None,
            until: None,
        },
    )
    .await
    .unwrap()
    .sequences
    .into_iter()
    .next()
    .unwrap()
}

async fn replay_scope_reply(
    h: &Harness,
    query: ReplayScopeQuery,
) -> Result<ReplayScopePage, String> {
    let reply = h
        .operation::<ReplayScopePage>("example", "replay_scope", &query)
        .await;
    let request = request("replay_scope", &query);
    let http = h
        .requests
        .operations
        .http_as(
            axum::http::Request::post("/v1/replay-scope")
                .header("content-type", "application/json")
                .body(serde_json::to_vec(&request).unwrap())
                .unwrap(),
            h.requests.producer_caller("example".into()),
            command_surface::CancellationToken::new(),
        )
        .await;
    let answer: command_surface::Answer<ReplayScopePage> =
        serde_json::from_slice(http.body()).unwrap();
    assert_eq!(reply.value(), answer.value());
    assert_eq!(
        reply.failure().map(|failure| failure.kind),
        answer.failure().map(|failure| failure.kind)
    );
    let host = h
        .socket::<ReplayScopePage>("agent", "/v1/replay-scope", "replay_scope", &query)
        .await;
    assert_eq!(
        host.failure().unwrap().kind,
        command_surface::FailureKind::Refused
    );
    reply.value().cloned().ok_or_else(|| {
        reply
            .failure()
            .expect("failed replay scope")
            .message
            .clone()
    })
}

#[devkit::test]
async fn a_material_archive_refuses_an_events_frame_arriving_after_it(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::lifecycle::{Act, Scope};

    let d = declaration("example.reading");
    let h = Harness::start_with_source(db, "example", vec![d.clone()]).await;
    let declared = h
        .send(
            "example",
            &Ingress::RegisterKinds {
                frame: "declare-late-kind".into(),
                declarations: vec![d.clone()],
            },
        )
        .await;
    assert!(declared.refusal().is_none(), "{declared:?}");

    let (archived, original) = h.material_for("example", "original", b"same input\n");
    let (live, restaged) = h.material_for("example", "restaged", b"same input\n");
    assert_eq!(
        material(&h.send("example", &original).await),
        Some(archived)
    );
    assert_eq!(material(&h.send("example", &restaged).await), Some(live));
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let answer = crate::lifecycle::run(
        &mut conn,
        &h.writer,
        Act::Archive,
        "operator",
        Scope::Materials {
            materials: vec![archived],
        },
        false,
    )
    .await
    .unwrap();
    assert!(
        matches!(answer, crate::lifecycle::Answer::Done(_)),
        "{answer:?}"
    );

    let frame = |id, name: &str| Ingress::Events {
        source: Some(test_source("example")),
        frame: name.into(),
        events: vec![event(&d, id, name, 1)],
        failures: vec![],
    };
    let late = frame(archived, "late");
    let refused = h.send("example", &late).await;
    assert!(
        refused
            .refusal()
            .is_some_and(|(_, reason)| reason.contains("restore it before admitting readings")),
        "{refused:?}"
    );
    assert_eq!(h.send("example", &late).await.refusal(), refused.refusal());
    let accepted = h.send("example", &frame(live, "retained")).await;
    assert_eq!(accepted.admitted().len(), 1, "{accepted:?}");
    let admitted_materials: Vec<Uuid> = sqlx::query_scalar("SELECT material_id FROM core.events")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(admitted_materials, vec![live.0]);
}

#[devkit::test]
async fn producer_reading_needs_family_and_source_on_the_same_positive_receipt(
    db: devkit::pg::TestDatabase,
) {
    let d = declaration("example.reading");
    let h = Harness::start_with_source(db, "example", vec![d.clone()]).await;
    assert_eq!(
        h.send(
            "example",
            &Ingress::RegisterKinds {
                frame: "paired-origin-declarations".into(),
                declarations: vec![d.clone()],
            }
        )
        .await
        .refusal(),
        None,
    );
    let (id, frame) = h.material_for("example", "paired-origin", b"one\n");
    assert_eq!(material(&h.send("example", &frame).await), Some(id));

    // A retained, differently scoped positive row cannot join its source to
    // another receipt's family. The authoritative receipt may have either pair.
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    sqlx::query("UPDATE core.ingress_frames SET source_name='other' WHERE material_id=$1")
        .bind(id.0)
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        r#"INSERT INTO core.ingress_frames(producer,frame,material_id,outcome,family,source_name,source_version)
           VALUES ('other','retained-positive',$1,'{"result":"admitted"}','other','example',1)"#,
    ).bind(id.0).execute(&mut conn).await.unwrap();
    let readings = |frame: &str| Ingress::Events {
        source: Some(test_source("example")),
        frame: frame.into(),
        events: vec![event(&d, id, "exact receipt", 10)],
        failures: vec![],
    };
    let separated = h.send("example", &readings("cross-pair")).await;
    assert!(
        separated
            .refusal()
            .unwrap()
            .1
            .contains("material and event sources differ"),
        "{separated:?}",
    );

    sqlx::query("UPDATE core.ingress_frames SET source_name='example' WHERE material_id=$1 AND producer='example'")
        .bind(id.0).execute(&mut conn).await.unwrap();
    let paired = h.send("example", &readings("same-pair")).await;
    assert_eq!(paired.refusal(), None, "{paired:?}");
    assert_eq!(paired.admitted().len(), 1);
}

#[devkit::test]
async fn producer_replay_keeps_sequence_order_and_refuses_each_unavailable_target(
    db: devkit::pg::TestDatabase,
) {
    let d = declaration("example.reading");
    let h = Harness::start_with_source(db, "example", vec![d.clone()]).await;
    let ack = h
        .send(
            "example",
            &Ingress::RegisterKinds {
                frame: "declare-replay-kind".into(),
                declarations: vec![d.clone()],
            },
        )
        .await;
    assert_eq!(ack.refusal(), None, "{ack:?}");

    let mut roots = Vec::new();
    for index in 0..67 {
        let text = format!("root {index}\n");
        let (id, frame) = h.material_for("example", &format!("root-{index}"), text.as_bytes());
        let ack = h.send("example", &frame).await;
        assert_eq!(material(&ack), Some(id));
        roots.push((id, text, frame, ack));
    }
    roots.sort_by_key(|entry| entry.0);
    let (erased, _, erased_frame, erased_ack) = &roots[65];
    let (missing, _, missing_frame, _) = &roots[66];
    let (root, root_text, _, _) = &roots[64];
    let (_, mut child_frame) = h.material_for("example", "tail", b"tail\n");
    let Ingress::Material { material: part, .. } = &mut child_frame else {
        unreachable!()
    };
    let child = MaterialId(Uuid::parse_str("00000000-0001-7000-8000-000000000001").unwrap());
    part.id = child;
    part.part_index = 1;
    part.previous_part = Some(*root);
    let child_blob = part.blob.clone();
    let child_ack = h.send("example", &child_frame).await;
    assert_eq!(material(&child_ack), Some(child));

    for (id, text) in [(*erased, "erased"), (child, "retained")] {
        let mut reading = event(&d, id, text, 1);
        if id == *erased {
            reading.payload["id"] = json!("erased");
        }
        let ack = h
            .send(
                "example",
                &Ingress::Events {
                    source: Some(test_source("example")),
                    frame: text.into(),
                    events: vec![reading],
                    failures: vec![],
                },
            )
            .await;
        assert_eq!(ack.admitted().len(), 1, "{ack:?}");
    }
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    h.tombstone_materials(&[*erased]).await;
    let compressed: i64 = sqlx::query_scalar(
        "SELECT count(compress_chunk(chunk)) FROM show_chunks('core.events') chunk",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(compressed > 0);
    let Ingress::Material {
        material: missing_part,
        ..
    } = missing_frame
    else {
        unreachable!()
    };
    assert_eq!(
        sqlx::query("UPDATE core.blob_extents SET deleting=true WHERE hash=$1")
            .bind(&missing_part.blob)
            .execute(&mut conn)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    let (status, absent): (String, bool) = sqlx::query_as(
        "SELECT status, core.blob_descriptors(blob) IS NULL FROM raw.material_state WHERE id=$1",
    )
    .bind(erased.0)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!((status.as_str(), absent), ("tombstoned", true));
    assert_eq!(
        h.recorded("example", &[erased_frame.frame()]).await,
        vec![erased_ack.clone()],
        "a receipt stays identical after its bytes are erased",
    );
    let registered: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM core.ingress_frames WHERE producer='example' AND frame=$1 AND material_id=$2 AND refusal IS NULL)",
    )
    .bind(erased_frame.frame())
    .bind(erased.0)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(registered);

    let query = |materials, after| ReplayScopeQuery {
        after,
        materials,
        event_types: None,
        from: None,
        until: None,
    };
    let explicit = scope(&h, child).await;
    assert_eq!(explicit.root, *root);
    assert_eq!(explicit.rows, 1);
    let expected_parts = vec![
        sinex_protocol::ReplayMaterial {
            id: *root,
            blob: format!("blake3:{}", blake3::hash(root_text.as_bytes()).to_hex()),
            length: root_text.len() as u64,
        },
        sinex_protocol::ReplayMaterial {
            id: child,
            blob: child_blob,
            length: 5,
        },
    ];
    assert_eq!(explicit.materials, expected_parts);

    let refused = replay_scope_reply(&h, query(vec![*erased], None))
        .await
        .unwrap_err();
    assert_eq!(refused, format!("material {erased} is tombstoned"));
    let missing_reason = format!("material {missing} has no committed extent");
    assert_eq!(
        replay_scope_reply(&h, query(vec![*missing], None))
            .await
            .unwrap_err(),
        missing_reason
    );
    let unknown = MaterialId(Uuid::parse_str("00000000-0001-7000-8000-000000000002").unwrap());
    let unknown_reason = format!("material {unknown} is not registered by this producer");
    assert_eq!(
        replay_scope_reply(&h, query(vec![unknown], None))
            .await
            .unwrap_err(),
        unknown_reason
    );

    let selected = roots[..64]
        .iter()
        .map(|entry| entry.0)
        .chain([child])
        .collect::<Vec<_>>();
    let first = replay_scope_reply(&h, query(selected.clone(), None))
        .await
        .unwrap();
    assert_eq!(
        first
            .sequences
            .iter()
            .map(|group| group.root)
            .collect::<Vec<_>>(),
        selected[..64]
    );
    assert_eq!(first.next, Some(roots[63].0));
    assert_eq!(
        replay_scope_reply(&h, query(vec![], None)).await.unwrap(),
        first
    );
    let listed = replay_scope_reply(&h, query(vec![], first.next))
        .await
        .unwrap();
    assert_eq!(listed.next, None);
    assert_eq!(listed.sequences, vec![explicit.clone()]);
    assert_eq!(
        listed.refusals,
        vec![
            sinex_protocol::ReplayScopeRefusal {
                target: *erased,
                reason: refused
            },
            sinex_protocol::ReplayScopeRefusal {
                target: *missing,
                reason: missing_reason
            },
        ]
    );
    let mixed = replay_scope_reply(&h, query(vec![*missing, unknown, *erased, child], None))
        .await
        .unwrap();
    assert_eq!(mixed.sequences, listed.sequences);
    assert_eq!(
        mixed.refusals[0],
        sinex_protocol::ReplayScopeRefusal {
            target: unknown,
            reason: unknown_reason,
        }
    );
    assert_eq!(mixed.refusals[1..], listed.refusals);
    h.tombstone_materials(&[roots[0].0]).await;
    let next = replay_scope_reply(&h, query(selected, first.next))
        .await
        .unwrap();
    assert_eq!(next.next, None);
    assert_eq!(next.sequences, vec![explicit.clone()]);

    let replacement = ProducerReplay {
        source: test_source("example"),
        operation: sinex_model::OperationId::new(),
        root: explicit.root,
        materials: explicit.materials,
        event_types: None,
        from: None,
        until: None,
        declarations: vec![DeclarationHash {
            kind: d.kind.clone(),
            hash: d.definition_hash(),
        }],
        parser_build: "producer-build".into(),
        parser_version: "1".into(),
        expected_live_hash: explicit.expected_live_hash,
        batches: vec![ReplayBatch {
            events: vec![event(&d, child, "replacement tail", 0)],
            failures: vec![],
        }],
    };
    let mut partial = replacement.materials.clone();
    partial.remove(0);
    let mut reversed = replacement.materials.clone();
    reversed.reverse();
    let mut changed_blob = replacement.materials.clone();
    changed_blob[1].blob = changed_blob[0].blob.clone();
    for (name, materials) in [
        ("partial", partial),
        ("reversed", reversed),
        ("changed-blob", changed_blob),
    ] {
        let mut altered = replacement.clone();
        altered.operation = sinex_model::OperationId::new();
        altered.materials = materials;
        let frame = Ingress::ReplaySequence {
            frame: format!("{name}-replacement"),
            sequence: Box::new(altered),
        };
        let ack = h.send("example", &frame).await;
        assert_eq!(
            ack.refusal().unwrap().1,
            "replacement must name the complete registered part sequence and its digests"
        );
        assert_eq!(h.send("example", &frame).await, ack);
    }
    // A currently authorized producer cannot widen the original receipt.
    let previous: Vec<String> = sqlx::query_scalar(
        "SELECT write_kind_prefixes FROM core.ingress_frames WHERE material_id=$1 AND refusal IS NULL ORDER BY number LIMIT 1"
    ).bind(child.0).fetch_one(&mut conn).await.unwrap();
    let grant = "UPDATE core.ingress_frames SET write_kind_prefixes=$2 WHERE material_id=$1 AND refusal IS NULL";
    sqlx::query(grant)
        .bind(child.0)
        .bind(vec!["different.kind".to_owned()])
        .execute(&mut conn)
        .await
        .unwrap();
    let mut wider = replacement.clone();
    wider.operation = sinex_model::OperationId::new();
    let frame = Ingress::ReplaySequence {
        frame: "wider-replacement".into(),
        sequence: Box::new(wider),
    };
    let ack = h.send("example", &frame).await;
    assert!(
        ack.refusal()
            .unwrap()
            .1
            .contains("material write grant excludes"),
        "{ack:?}"
    );
    sqlx::query(grant)
        .bind(child.0)
        .bind(previous)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(h.send("example", &frame).await, ack);

    // A catalog row alone is insufficient. The ordinary reader cannot use
    // a descriptor outside the store's committed segment either.
    let name = &replacement.materials[1].blob;
    let old_descriptor: Vec<u8> =
        sqlx::query_scalar("SELECT descriptor FROM core.blob_extents WHERE hash=$1")
            .bind(name)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let mut extent = hashed_blobs::Extent::decode(&old_descriptor).unwrap();
    extent.segment = "segments/foreign.hb".into();
    sqlx::query("UPDATE core.blob_extents SET descriptor=$2 WHERE hash=$1")
        .bind(name)
        .bind(extent.encode())
        .execute(&mut conn)
        .await
        .unwrap();
    let mixed = replay_scope_reply(&h, query(vec![child, roots[1].0], None))
        .await
        .unwrap();
    assert_eq!(mixed.sequences, first.sequences[1..2]);
    assert_eq!(
        mixed.refusals,
        [sinex_protocol::ReplayScopeRefusal {
            target: *root,
            reason: format!("material {child} has no committed extent"),
        }]
    );
    assert!(h.blobs.locate(&mut conn, name).await.is_err());

    // Move the same bytes into two valid, independently committed extents.
    // The plan identifies the decoded material, never its physical layout.
    sqlx::query("UPDATE core.blob_extents SET descriptor=$2 WHERE hash=$1")
        .bind(name)
        .bind(old_descriptor)
        .execute(&mut conn)
        .await
        .unwrap();
    let mut parts = Vec::new();
    for (key, bytes) in [
        ("first-chunk", b"ta".as_slice()),
        ("last-chunk", b"il\n".as_slice()),
    ] {
        let (part_id, frame) = h.material_for("example", key, bytes);
        assert_eq!(material(&h.send("example", &frame).await), Some(part_id));
        parts.push(format!("blake3:{}", blake3::hash(bytes).to_hex()));
    }
    let mut tx = sqlx::Connection::begin(&mut conn).await.unwrap();
    sqlx::query("DELETE FROM core.blob_extents WHERE hash=$1")
        .bind(name)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("INSERT INTO core.blob_chunks(blob,ordinal,chunk) VALUES ($1,0,$2),($1,1,$3)")
        .bind(name)
        .bind(&parts[0])
        .bind(&parts[1])
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(h.stored(child).await, b"tail\n");
    assert_eq!(scope(&h, child).await.materials, replacement.materials);

    let frame = Ingress::ReplaySequence {
        frame: "full-replacement".into(),
        sequence: Box::new(replacement.clone()),
    };
    let ack = h.send("example", &frame).await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    assert_eq!(ack.admitted().len(), 1);
    assert_eq!(h.send("example", &frame).await, ack);
    assert_eq!(h.stored(child).await, b"tail\n");
    assert_eq!(h.stored(*root).await, root_text.as_bytes());

    h.tombstone_materials(&[*root]).await;
    assert_eq!(
        replay_scope_reply(&h, query(vec![child], None))
            .await
            .unwrap_err(),
        format!("material {root} is tombstoned")
    );
    assert_eq!(h.send("example", &frame).await, ack);

    let mut replacement = replacement;
    replacement.operation = sinex_model::OperationId::new();
    let frame = Ingress::ReplaySequence {
        frame: "fresh-replacement-after-tombstone".into(),
        sequence: Box::new(replacement),
    };
    let refused = h.send("example", &frame).await;
    assert_eq!(
        refused.refusal().unwrap().1,
        format!("material {root} is tombstoned"),
    );
    assert_eq!(h.send("example", &frame).await, refused);
}

#[devkit::test]
async fn producer_replay_refuses_a_selected_foreign_predecessor(db: devkit::pg::TestDatabase) {
    let h = Harness::start(db).await;
    let (foreign, frame) = h.material_for("phone", "foreign-root", b"foreign\n");
    assert_eq!(material(&h.send("phone", &frame).await), Some(foreign));

    let (child, mut frame) = h.material_for("example", "child", b"child\n");
    let Ingress::Material { material: part, .. } = &mut frame else {
        unreachable!()
    };
    part.part_index = 1;
    part.previous_part = Some(foreign);
    assert_eq!(material(&h.send("example", &frame).await), Some(child));

    let (healthy, frame) = h.material_for("example", "healthy", b"healthy\n");
    assert_eq!(material(&h.send("example", &frame).await), Some(healthy));
    assert_eq!(scope(&h, healthy).await.root, healthy);

    let refusal = |id| ReplayScopeQuery {
        after: None,
        materials: vec![id],
        event_types: None,
        from: None,
        until: None,
    };
    assert_eq!(
        replay_scope_reply(&h, refusal(child)).await.unwrap_err(),
        "part sequence includes a predecessor without this producer's registration"
    );
    assert_eq!(
        replay_scope_reply(&h, refusal(foreign)).await.unwrap_err(),
        format!("material {foreign} is not registered by this producer")
    );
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
    let mut missing = d.clone();
    missing.recall_class = None;
    let refused = h
        .send(
            "example",
            &Ingress::RegisterKinds {
                frame: "missing-class".into(),
                declarations: vec![missing],
            },
        )
        .await;
    assert!(refused.refusal().unwrap().1.contains("recall class"));
    assert_eq!(
        h.count("SELECT count(*) FROM registry.event_types WHERE name='example.reading'")
            .await,
        0
    );
    let registered = h.send("example", &frame).await;
    assert_eq!(registered.refusal(), None);
    let missing = json!({"version":sinex_protocol::PRODUCER_VERSION,"event_types":[{"kind":d.kind}],"class":"open"});
    let refused = rpc(
        &h.client,
        h.subjects.connect("example"),
        serde_json::to_vec(&missing).unwrap(),
    )
    .await
    .unwrap();
    assert!(
        matches!(serde_json::from_slice::<sinex_protocol::ProducerWelcome>(&refused.payload).unwrap(),sinex_protocol::ProducerWelcome::Refused {reason} if reason.contains("recall_class"))
    );
    let hello = ProducerHello {
        event_types: vec![sinex_protocol::HelloKind {
            kind: d.kind.clone(),
            recall_class: sinex_model::event_types::RecallClass::Act,
        }],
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
    let mut write = test_write("example", vec![d.clone(), next.clone()]);
    let mut upgraded = write.source_declarations[0].clone();
    upgraded.source.version += 1;
    write.source_declarations.push(upgraded.clone());
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([(
            "example".into(),
            fetch::Grants {
                write: Some(write),
                ..Default::default()
            },
        )]),
    )
    .await;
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
    let wrong_version = Ingress::Events {
        source: Some(upgraded.source.clone()),
        frame: "wrong-version".into(),
        events: vec![event(&d, material, "retagged", 11)],
        failures: vec![],
    };
    let refused = h.send("example", &wrong_version).await;
    assert_eq!(refused.refusal().unwrap().0, FrameRefusal::Configuration);
    assert_eq!(h.recorded_failures("wrong-version").await, 0);
    let sequence = ProducerReplay {
        source: upgraded.source,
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
    let mut outside = sequence.clone();
    outside.operation = sinex_model::OperationId::new();
    outside.expected_live_hash = current.expected_live_hash.clone();
    outside.batches[0].events[0].payload["text"] = json!("must roll back");
    let mut later = event(&d, material, "outside", 1);
    later.location.as_mut().unwrap().record_offset = 5;
    outside.batches.push(ReplayBatch {
        events: vec![later],
        failures: vec![],
    });
    let invalid_offset = Ingress::ReplaySequence {
        frame: "outside-replacement".into(),
        sequence: Box::new(outside),
    };
    let refused = h.send("example", &invalid_offset).await;
    assert_eq!(refused.refusal().unwrap().0, FrameRefusal::Content);
    assert!(
        refused
            .refusal()
            .unwrap()
            .1
            .contains("outside its material")
    );
    assert_eq!(h.send("example", &invalid_offset).await, refused);
    assert_eq!(h.count("SELECT count(*) FROM raw.failures").await, 0);
    assert_eq!(h.count("SELECT count(*) FROM core.events").await, 2);
    assert_eq!(
        scope(&h, material).await.expected_live_hash,
        current.expected_live_hash
    );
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
    replacement.reading_order = None;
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
    // The explicit replay at zero replaced the reading at ten. The next
    // assignment still follows ten, even under a new kind version.
    assert_eq!(
        h.count("SELECT reading_order FROM core.events WHERE kind_version=10")
            .await,
        11
    );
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
        let reply = h
            .operation::<ReplayScopePage>(
                "polylogue",
                "replay_scope",
                ReplayScopeQuery {
                    after: None,
                    materials: vec![material],
                    event_types: None,
                    from: None,
                    until: None,
                },
            )
            .await;
        let page = reply.value().unwrap_or_else(|| panic!("{reply:?}"));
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
            batches: events(&replacement, order)
                .chunks(2)
                .map(|events| ReplayBatch {
                    events: events.to_vec(),
                    failures: vec![],
                })
                .collect(),
        };
        let frame = Ingress::ReplaySequence {
            frame: format!("all-six-replacement-{round}"),
            sequence: Box::new(sequence),
        };
        let ack = h.send("polylogue", &frame).await;
        assert_eq!(ack.refusal(), None, "{ack:?}");
        assert_eq!(ack.admitted().len(), 6);
        assert_eq!(ack, h.send("polylogue", &frame).await);
        let ids: Vec<_> = ack.admitted().iter().map(|event| event.0).collect();
        let origins: Vec<(i64, String, String)> = sqlx::query_as(
            "SELECT e.producer_frame, f.producer, f.frame
             FROM core.events e JOIN core.ingress_frames f ON f.number=e.producer_frame
             WHERE e.id=ANY($1)",
        )
        .bind(&ids)
        .fetch_all(&mut conn)
        .await
        .unwrap();
        assert_eq!(
            origins,
            vec![(ack.number, "polylogue".into(), ack.frame.clone()); 6]
        );
        assert_eq!(
            h.count("SELECT count(*) FROM core.ingress_frames WHERE frame=''")
                .await,
            0
        );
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
async fn explicit_and_writer_assigned_orders_share_one_sequence_across_retries(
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
}

#[devkit::test]
async fn an_assigned_order_passes_live_confirmed_suppressed_and_archived_orders(
    db: devkit::pg::TestDatabase,
) {
    let mut newer = declaration("example.newer");
    newer.replace_rule = Some(sinex_model::ReplaceRule::ReplaceWhenNewer);
    let mut kept = declaration("example.kept");
    kept.replace_rule = Some(sinex_model::ReplaceRule::SuppressRepeat);
    let kinds = vec![newer.clone(), kept.clone()];
    let h = Harness::start_with_source(db, "example", kinds.clone()).await;
    let registered = h
        .send(
            "example",
            &Ingress::RegisterKinds {
                frame: "kinds".into(),
                declarations: kinds,
            },
        )
        .await;
    assert_eq!(registered.refusal(), None);
    let (material, frame) = h.material_for("example", "orders", b"synthetic source\n");
    assert_eq!(h.send("example", &frame).await.refusal(), None);
    let offer = async |kind: &KindDeclaration, name: &str, text: &str, order: Option<i64>| {
        let mut offered = event(kind, material, text, 0);
        offered.reading_order = order;
        let frame = Ingress::Events {
            source: Some(test_source("example")),
            frame: name.into(),
            events: vec![offered],
            failures: vec![],
        };
        let ack = h.send("example", &frame).await;
        assert_eq!(ack.refusal(), None, "{name}: {ack:?}");
        assert_eq!(h.send("example", &frame).await.admitted(), ack.admitted());
        ack.admitted().len()
    };
    let counters = "SELECT count(*) FROM core.producer_orders";
    let last = "SELECT reading_order FROM core.events ORDER BY commit_seq DESC LIMIT 1";
    // The live row holds each of these orders, so none needs a counter.
    assert_eq!(offer(&newer, "live", "A", Some(10)).await, 1);
    assert_eq!(offer(&newer, "confirmed", "A", Some(30)).await, 0);
    assert_eq!(offer(&newer, "older", "B", Some(20)).await, 0);
    assert_eq!(offer(&newer, "assigned", "B", None).await, 1);
    assert_eq!(h.count(last).await, 31);
    assert_eq!(offer(&kept, "first", "A", Some(5)).await, 1);
    assert_eq!(h.count(counters).await, 0);
    // This kind keeps its first reading, whose row does not take the order.
    assert_eq!(offer(&kept, "suppressed", "B", Some(50)).await, 0);
    assert_eq!(h.count(counters).await, 1);

    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    // The readings alone: an archived material would refuse the later offers.
    let live: Vec<uuid::Uuid> = sqlx::query_scalar(
        "SELECT e.id FROM core.events e
         WHERE NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(live.len(), 2);
    let live = live.into_iter().map(sinex_model::EventId).collect();
    let archived = crate::lifecycle::run(
        &mut conn,
        &h.writer,
        sinex_model::lifecycle::Act::Archive,
        "operator",
        sinex_model::lifecycle::Scope::Events {
            events: live,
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
    assert_eq!(offer(&newer, "newer-again", "C", None).await, 1);
    assert_eq!(h.count(last).await, 32);
    assert_eq!(offer(&kept, "kept-again", "C", None).await, 1);
    assert_eq!(h.count(last).await, 51);
}
