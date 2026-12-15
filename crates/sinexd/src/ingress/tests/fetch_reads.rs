use super::*;
use sinex_protocol::{
    ConfirmedEvent, ErasedEvent, FetchEvents, FetchEventsReply, FetchMaterial, FetchMaterialReply,
    FetchRefusal, FetchRefusalKind, FetchedEvent, MaterialFrame,
};

/// A page of one ID.
fn one(event: EventId) -> FetchEvents {
    FetchEvents {
        events: vec![event],
    }
}

/// The only item of a page of one.
fn only(reply: FetchEventsReply) -> FetchedEvent {
    match reply {
        FetchEventsReply::Events { mut events } if events.len() == 1 => events.pop().unwrap(),
        other => panic!("not a page of one: {other:?}"),
    }
}

fn fetched_event(reply: FetchEventsReply) -> ConfirmedEvent {
    match only(reply) {
        FetchedEvent::Event(event) => *event,
        other => panic!("not an event: {other:?}"),
    }
}

fn fetched_erasure(reply: FetchEventsReply) -> ErasedEvent {
    match only(reply) {
        FetchedEvent::Erased(erased) => erased,
        other => panic!("not an erasure: {other:?}"),
    }
}

/// A refusal of the whole request or of its one event.
fn event_refusal(reply: FetchEventsReply) -> FetchRefusal {
    match reply {
        FetchEventsReply::Refused(refusal) => refusal,
        reply => match only(reply) {
            FetchedEvent::Refused { refusal, .. } => refusal,
            other => panic!("not a refusal: {other:?}"),
        },
    }
}

fn fetched_material(reply: FetchMaterialReply) -> (MaterialFrame, Vec<u8>) {
    match reply {
        FetchMaterialReply::Material {
            material, bytes, ..
        } => (*material, bytes),
        other => panic!("not a material: {other:?}"),
    }
}

fn material_refusal(reply: FetchMaterialReply) -> FetchRefusal {
    match reply {
        FetchMaterialReply::Refused(refusal) => refusal,
        other => panic!("not a refusal: {other:?}"),
    }
}

#[devkit::test]
async fn authenticated_fetch_preserves_no_rules_payloads_under_kind_and_class_grants(
    db: devkit::pg::TestDatabase,
) {
    let grants = std::collections::BTreeMap::from([
        (
            "kitty".into(),
            crate::ingress::fetch::Grants {
                indexed_catalog: None,
                public_context: false,
                write: None,
                kind_prefixes: vec!["command".into()],
                classes: vec![sinex_model::Class::Open, sinex_model::Class::Guarded],
            },
        ),
        (
            "replica".into(),
            crate::ingress::fetch::Grants {
                indexed_catalog: None,
                public_context: false,
                write: None,
                kind_prefixes: vec!["command.".into()],
                classes: vec![sinex_model::Class::Open, sinex_model::Class::Guarded],
            },
        ),
        (
            "near-prefix".into(),
            crate::ingress::fetch::Grants {
                indexed_catalog: None,
                public_context: false,
                write: None,
                kind_prefixes: vec!["command.import".into()],
                classes: vec![sinex_model::Class::Guarded],
            },
        ),
        (
            "open-only".into(),
            crate::ingress::fetch::Grants {
                indexed_catalog: None,
                public_context: false,
                write: None,
                kind_prefixes: vec!["command".into()],
                classes: vec![sinex_model::Class::Open],
            },
        ),
    ]);
    let h = Harness::start_with_grants(db, grants).await;
    let command = format!("--secret=synthetic-value ghp_{}", "q".repeat(36));
    let (material, frame) = h.material_frame("fetch-material", format!("{command}\n").as_bytes());
    assert_eq!(h.send("kitty", &frame).await.refusal(), None);
    let mut event = imported(material, 0, &command);
    event.payload["paths"] = json!(["--secret=synthetic-path", "--token=synthetic-value"]);
    let expected = event.payload.clone();
    event.class = sinex_model::Class::Guarded;
    let ack = h
        .send(
            "kitty",
            &Ingress::Events {
                source: Some(test_source("kitty")),
                frame: "fetch-event".into(),
                events: vec![event],
                failures: vec![],
            },
        )
        .await;
    assert_eq!(ack.refusal(), None);
    let id = ack.admitted()[0];
    for producer in ["replica", "near-prefix", "open-only", "unconfigured"] {
        let bytes = serde_json::to_vec(&one(id)).unwrap();
        let message = rpc(&h.client, h.subjects.fetch_events(producer), bytes)
            .await
            .unwrap();
        let reply: FetchEventsReply = serde_json::from_slice(&message.payload).unwrap();
        if producer == "replica" {
            let event = fetched_event(reply);
            assert_eq!(event.payload, expected);
            assert!(event.payload_identity.verifies(&event.payload));
            let mut conn = PgConnection::connect(&h.url).await.unwrap();
            let reference = sinex_model::KindRef {
                name: event.event_type.clone(),
                version: event.kind_version,
            };
            let registered = sinex_schema::kinds::load(&mut conn, std::slice::from_ref(&reference))
                .await
                .unwrap();
            assert_eq!(
                event.kind_definition_hash,
                registered[&reference].definition_hash()
            );
            assert_eq!(Some(event.commit_seq), ack.commit_seq());
        } else {
            assert_eq!(event_refusal(reply).kind, FetchRefusalKind::Denied);
        }
    }
    let forged = rpc(
        &h.client,
        h.subjects.fetch_events("unconfigured"),
        serde_json::to_vec(&json!({"events":[id],"producer":"replica"})).unwrap(),
    )
    .await
    .unwrap();
    let forged: FetchEventsReply = serde_json::from_slice(&forged.payload).unwrap();
    assert_eq!(event_refusal(forged).kind, FetchRefusalKind::Invalid);
    let message = rpc(
        &h.client,
        h.subjects.fetch_material("replica"),
        serde_json::to_vec(&FetchMaterial::new(material)).unwrap(),
    )
    .await
    .unwrap();
    let reply: FetchMaterialReply = serde_json::from_slice(&message.payload).unwrap();
    let (fetched, bytes) = fetched_material(reply);
    assert_eq!(fetched.id, material);
    assert_eq!(bytes, format!("{command}\n").as_bytes());
}

#[devkit::test]
async fn oversized_event_and_material_metadata_use_the_shared_framed_reply(
    db: devkit::pg::TestDatabase,
) {
    let grant = || crate::ingress::fetch::Grants {
        indexed_catalog: None,
        public_context: false,
        write: None,
        kind_prefixes: vec!["command".into()],
        classes: vec![sinex_model::Class::Open, sinex_model::Class::Guarded],
    };
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([("kitty".into(), grant()), ("replica".into(), grant())]),
    )
    .await;
    let (material, mut frame) = h.material_frame("large-metadata", b"stored source\n");
    let description = "x ".repeat(h.client.server_info().max_payload);
    if let Ingress::Material { material, .. } = &mut frame {
        material.manifest = sinex_model::Manifest::from_json(json!({"description":description}));
    }
    let encoded = serde_json::to_vec(&frame).unwrap();
    let blob = h.fixture_blob(&encoded);
    assert_eq!(
        h.send(
            "kitty",
            &Ingress::LargeFrame {
                frame: "large-metadata".into(),
                blob,
                length: encoded.len() as u64
            }
        )
        .await
        .refusal(),
        None
    );
    let command = "y ".repeat(h.client.server_info().max_payload);
    let inner = Ingress::Events {
        source: Some(test_source("kitty")),
        frame: "large-event".into(),
        events: vec![imported(material, 0, &command)],
        failures: vec![],
    };
    let encoded = serde_json::to_vec(&inner).unwrap();
    let blob = h.fixture_blob(&encoded);
    let ack = h
        .send(
            "kitty",
            &Ingress::LargeFrame {
                frame: "large-event".into(),
                blob,
                length: encoded.len() as u64,
            },
        )
        .await;
    assert_eq!(ack.refusal(), None);
    let event: FetchEventsReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_events("replica"),
        "replica",
        &one(ack.admitted()[0]),
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    assert_eq!(fetched_event(event).payload["command"], command);
    let result: FetchMaterialReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_material("replica"),
        "replica",
        &FetchMaterial::new(material),
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    let (fetched, bytes) = fetched_material(result);
    assert_eq!(fetched.manifest.detail("description"), &json!(description));
    assert_eq!(bytes, b"stored source\n");
}
#[devkit::test]
async fn empty_material_keeps_its_receipt_without_granting_raw_access(
    db: devkit::pg::TestDatabase,
) {
    let h = Harness::start_with_material_reader(db).await;
    let (id, frame) = h.material_frame("empty-material", b"");
    let ack = h.send("kitty", &frame).await;
    assert_eq!(ack.refusal(), None);
    assert_eq!(material(&ack), Some(id));
    let reply = h
        .requests
        .fetch_material("replica", &FetchMaterial::new(id))
        .await;
    assert!(matches!(
        reply,
        FetchMaterialReply::Refused(FetchRefusal {
            kind: FetchRefusalKind::Denied,
            ..
        }),
    ));
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let stored = sinex_store::material_bytes::reference(&mut conn, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.length, 0);
    let descriptors = sinex_store::producer_reads::descriptors(&mut conn, &stored.blob)
        .await
        .unwrap()
        .unwrap();
    let [descriptor] = descriptors.as_slice() else {
        panic!("empty material must have one committed extent");
    };
    let extent = hashed_blobs::Extent::decode(descriptor).unwrap();
    assert_eq!(extent.decoded_len, 0);
    assert!(extent.len > 0);
    assert_eq!(h.recorded("kitty", &[frame.frame()]).await, vec![ack]);
}

#[devkit::test]
async fn tombstoned_event_fetch_returns_erasure_under_grants(db: devkit::pg::TestDatabase) {
    let grant = |classes| crate::ingress::fetch::Grants {
        indexed_catalog: None,
        public_context: false,
        write: None,
        kind_prefixes: vec!["command".into()],
        classes,
    };
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([
            ("replica".into(), grant(vec![sinex_model::Class::Guarded])),
            ("narrow".into(), grant(vec![sinex_model::Class::Open])),
        ]),
    )
    .await;
    let command = "stored command";
    let (material, frame) = h.material_frame("erasure-race", b"stored command\n");
    assert_eq!(h.send("kitty", &frame).await.refusal(), None);
    let mut event = imported(material, 0, command);
    event.payload["paths"] = json!(["--secret=synthetic-path", "--token=synthetic-value"]);
    let expected = event.payload.clone();
    event.class = sinex_model::Class::Guarded;
    let ack = h
        .send(
            "kitty",
            &Ingress::Events {
                source: Some(test_source("kitty")),
                frame: "erasure-race-event".into(),
                events: vec![event],
                failures: vec![],
            },
        )
        .await;
    assert_eq!(ack.refusal(), None);
    let request = one(ack.admitted()[0]);
    let before: FetchEventsReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_events("replica"),
        "replica",
        &request,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    let received = fetched_event(before);
    assert_eq!(received.payload, expected);
    assert!(received.payload_identity.verifies(&received.payload));
    assert_eq!(Some(received.commit_seq), ack.commit_seq());
    h.tombstone_materials(&[material]).await;
    let after: FetchEventsReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_events("replica"),
        "replica",
        &request,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    let erased = fetched_erasure(after);
    assert_eq!(erased.event, received.id);
    assert_eq!(erased.original_commit_seq, received.commit_seq);
    assert!(erased.commit_seq > erased.original_commit_seq);
    let denied: FetchEventsReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_events("narrow"),
        "narrow",
        &request,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    assert_eq!(event_refusal(denied).kind, FetchRefusalKind::Denied);
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    // Recreate older-format tombstone rows without positions, to read stored
    // history whose positions are unknown.
    sqlx::query("ALTER TABLE core.event_tombstones DROP CONSTRAINT tombstone_history_complete")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query!(
        "UPDATE core.event_tombstones SET original_commit_seq=NULL WHERE event_id=$1",
        request.events[0].0
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let unknown: FetchEventsReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_events("replica"),
        "replica",
        &request,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    let unknown = event_refusal(unknown);
    assert_eq!(unknown.kind, FetchRefusalKind::Unavailable);
    assert!(unknown.reason.contains("unknown historical positions"));
    sqlx::query!(
        "UPDATE core.event_tombstones SET original_commit_seq=$2,class=NULL WHERE event_id=$1",
        request.events[0].0,
        erased.original_commit_seq
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let unknown: FetchEventsReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_events("replica"),
        "replica",
        &request,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    let unknown = event_refusal(unknown);
    assert_eq!(unknown.kind, FetchRefusalKind::Unavailable);
    assert!(unknown.reason.contains("unknown historical class"));
}

#[devkit::test]
async fn raw_material_fetch_follows_the_class_admission_stored(db: devkit::pg::TestDatabase) {
    let grant = crate::ingress::fetch::Grants {
        kind_prefixes: vec!["command".into()],
        classes: vec![
            sinex_model::Class::Open,
            sinex_model::Class::Guarded,
            sinex_model::Class::Sealed,
        ],
        ..Default::default()
    };
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([("replica".into(), grant)]),
    )
    .await;
    let (material, frame) = h.material_frame("policy-material", b"synthetic raw bytes\n");
    assert_eq!(h.send("kitty", &frame).await.refusal(), None);
    let ack = h
        .send(
            "kitty",
            &Ingress::Events {
                source: Some(test_source("kitty")),
                frame: "policy-event".into(),
                events: vec![imported(material, 0, "synthetic raw bytes")],
                failures: vec![],
            },
        )
        .await;
    assert_eq!(ack.refusal(), None);
    let event = ack.admitted()[0];
    let fetch = |material| {
        let h = &h;
        async move {
            sinex_transport::replies::request_json::<FetchMaterialReply>(
                &h.client,
                h.subjects.fetch_material("replica"),
                "replica",
                &FetchMaterial::new(material),
                Duration::from_secs(20),
            )
            .await
        }
    };
    let (_, original) = fetched_material(fetch(material).await.unwrap());
    assert_eq!(original, b"synthetic raw bytes\n");
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let source = sqlx::query_scalar!("SELECT source FROM core.events WHERE id=$1", event.0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    sinex_store::privacy::add_rule(
        &mut conn,
        &sinex_store::privacy::NewRule {
            name: "synthetic-hidden-command".into(),
            source,
            event_type: Some("command.imported".into()),
            field: Some("/command".into()),
            matcher: "all".into(),
            matcher_arg: None,
            class: sinex_model::Class::Guarded,
            action: sinex_store::privacy::Action::DropField,
            author: "synthetic-test".into(),
        },
    )
    .await
    .unwrap();
    // A raw range is refused while a rule in force transforms a record of
    // its source (docs/privacy.md, range-read-refused-by-rule).
    let refused = material_refusal(fetch(material).await.unwrap());
    assert_eq!(refused.kind, FetchRefusalKind::Denied);
    assert!(refused.reason.contains("privacy rules"));
    // The rule applies once, to a reading admitted while it is in force.
    // The producer's first frame after a rule change is refused so it
    // reconnects and checks its configuration; the next one is admitted.
    let (_, frame) = h.material_frame("hidden-material", b"synthetic hidden raw bytes\n");
    assert!(
        h.send("kitty", &frame)
            .await
            .refusal()
            .unwrap()
            .1
            .contains("privacy configuration changed")
    );
    let (hidden, frame) =
        h.material_frame("hidden-material-again", b"synthetic hidden raw bytes\n");
    assert_eq!(h.send("kitty", &frame).await.refusal(), None);
    let ack = h
        .send(
            "kitty",
            &Ingress::Events {
                source: Some(test_source("kitty")),
                frame: "hidden-event".into(),
                events: vec![imported(hidden, 0, "synthetic hidden raw bytes")],
                failures: vec![],
            },
        )
        .await;
    assert_eq!(ack.refusal(), None);
    let hidden_event = ack.admitted()[0];
    let (class, payload): (String, serde_json::Value) =
        sqlx::query_as("SELECT class,payload FROM core.events WHERE id=$1")
            .bind(hidden_event.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(class, "guarded", "admission applied the rule once");
    assert!(payload.get("command").is_none());
    let fetched: FetchEventsReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_events("replica"),
        "replica",
        &one(hidden_event),
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    let fetched = fetched_event(fetched);
    assert!(fetched.payload.get("command").is_none());
    assert!(fetched.payload_identity.verifies(&fetched.payload));
    sinex_store::privacy::end_rule(&mut conn, "synthetic-hidden-command", "synthetic-test")
        .await
        .unwrap();
    fetched_material(fetch(material).await.unwrap());
    // A material holding a reading stored sealed is locked whatever the
    // caller's class grants. Stored rows are immutable, so the sealed reading
    // is a second synthetic output of the same record.
    let (columns, values): (String, String) = sqlx::query_as(
        "SELECT string_agg(quote_ident(column_name), ',' ORDER BY ordinal_position), \
         string_agg('sealed.' || quote_ident(column_name), ',' ORDER BY ordinal_position) \
         FROM information_schema.columns \
         WHERE table_schema='core' AND table_name='events' AND is_generated='NEVER'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO core.events ({columns}) SELECT {values} FROM core.events e, \
         jsonb_populate_record(NULL::core.events, to_jsonb(e) || jsonb_build_object(\
         'id', uuidv7(), 'output_index', e.output_index + 1, 'class', 'sealed')) sealed \
         WHERE e.id=$1"
    ))
    .bind(event.0)
    .execute(&mut conn)
    .await
    .unwrap();
    let refused = material_refusal(fetch(material).await.unwrap());
    assert_eq!(refused.kind, FetchRefusalKind::Locked);
}

#[devkit::test]
async fn fetch_material_returns_bytes_and_ranges_and_pages_by_bytes(db: devkit::pg::TestDatabase) {
    let grant = || crate::ingress::fetch::Grants {
        indexed_catalog: None,
        public_context: false,
        write: None,
        kind_prefixes: vec!["command".into()],
        classes: vec![sinex_model::Class::Open, sinex_model::Class::Guarded],
    };
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([("kitty".into(), grant()), ("replica".into(), grant())]),
    )
    .await;
    let original = b"0123456789abcdef";
    let (material, frame) = h.material_frame("byte-pages", original);
    assert_eq!(h.send("kitty", &frame).await.refusal(), None);
    let ack = h
        .send(
            "kitty",
            &Ingress::Events {
                source: Some(test_source("kitty")),
                frame: "byte-page-event".into(),
                events: vec![imported(material, 0, "bytes")],
                failures: vec![],
            },
        )
        .await;
    assert_eq!(ack.refusal(), None);
    let event = ack.admitted()[0];
    let mut request = FetchMaterial {
        material,
        offset: 3,
        end: Some(14),
        byte_budget: 4,
    };
    let mut collected = Vec::new();
    for (offset, expected, next) in [
        (3, &original[3..7], Some(7)),
        (7, &original[7..11], Some(11)),
        (11, &original[11..14], None),
    ] {
        let reply: FetchMaterialReply = sinex_transport::replies::request_json(
            &h.client,
            h.subjects.fetch_material("replica"),
            "replica",
            &request,
            Duration::from_secs(20),
        )
        .await
        .unwrap();
        let FetchMaterialReply::Material {
            material: metadata,
            offset: returned,
            bytes,
            next_offset,
        } = reply
        else {
            panic!("material page refused: {reply:?}")
        };
        assert_eq!(metadata.id, material);
        assert_eq!(metadata.source, test_source("kitty"));
        assert_eq!(metadata.length, original.len() as u64);
        assert_eq!(returned, offset);
        assert_eq!(bytes, expected);
        assert_eq!(next_offset, next);
        collected.extend(bytes);
        if let Some(next) = next_offset {
            request.offset = next;
        }
    }
    assert_eq!(collected, original[3..14]);
    request.offset = 14;
    let reply: FetchMaterialReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_material("replica"),
        "replica",
        &request,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    assert!(
        matches!(reply, FetchMaterialReply::Material { bytes, next_offset: None, .. } if bytes.is_empty())
    );
    request.byte_budget = 0;
    let reply: FetchMaterialReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_material("replica"),
        "replica",
        &request,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    assert_eq!(material_refusal(reply).kind, FetchRefusalKind::Invalid);

    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let source = sqlx::query_scalar!("SELECT source FROM core.events WHERE id=$1", event.0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    sinex_store::privacy::add_rule(
        &mut conn,
        &sinex_store::privacy::NewRule {
            name: "synthetic-material-withheld".into(),
            source,
            event_type: Some("command.imported".into()),
            field: Some("/command".into()),
            matcher: "all".into(),
            matcher_arg: None,
            class: sinex_model::Class::Guarded,
            action: sinex_store::privacy::Action::DropField,
            author: "synthetic-test".into(),
        },
    )
    .await
    .unwrap();
    request.offset = 7;
    request.byte_budget = 4;
    let reply: FetchMaterialReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_material("replica"),
        "replica",
        &request,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    let refused = material_refusal(reply);
    assert_eq!(refused.kind, FetchRefusalKind::Denied);
    assert!(refused.reason.contains("privacy rules"));
}

/// One page answers each ID under the caller's grant: a readable event
/// whole, an event of an ungranted class refused, a tombstoned event as its
/// skeleton and an unknown ID as missing. The tombstone erases nothing from
/// the confirmed stream; its reference stays and a notice follows.
#[devkit::test]
async fn a_page_fetch_answers_each_event_under_the_callers_grant(db: devkit::pg::TestDatabase) {
    let grant = crate::ingress::fetch::Grants {
        indexed_catalog: None,
        public_context: false,
        write: None,
        kind_prefixes: vec!["command".into()],
        classes: vec![sinex_model::Class::Open],
    };
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([("replica".into(), grant)]),
    )
    .await;
    let mut admitted = Vec::new();
    for (name, class) in [
        ("page-open", sinex_model::Class::Open),
        ("page-guarded", sinex_model::Class::Guarded),
        ("page-tombstoned", sinex_model::Class::Open),
    ] {
        let (material, frame) = h.material_frame(name, format!("{name}\n").as_bytes());
        assert_eq!(h.send("kitty", &frame).await.refusal(), None);
        let mut event = imported(material, 0, name);
        event.class = class;
        let ack = h
            .send(
                "kitty",
                &Ingress::Events {
                    source: Some(test_source("kitty")),
                    frame: format!("{name}-event"),
                    events: vec![event],
                    failures: vec![],
                },
            )
            .await;
        assert_eq!(ack.refusal(), None);
        admitted.push((material, ack.admitted()[0], ack.commit_seq().unwrap()));
    }
    let [
        (_, open, _),
        (_, guarded, _),
        (tombstoned_material, tombstoned, tombstoned_seq),
    ] = admitted[..]
    else {
        unreachable!()
    };
    let js = jetstream::new(h.client.clone());
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    crate::publisher::publish_pending(&mut conn, &js, &h.subjects, false)
        .await
        .unwrap();
    let stream = js.get_stream(h.subjects.confirmed_stream()).await.unwrap();
    let before = stream.cached_info().state.messages;
    h.tombstone_materials(&[tombstoned_material]).await;
    crate::publisher::publish_pending(&mut conn, &js, &h.subjects, false)
        .await
        .unwrap();

    let unknown = EventId::new();
    let reply: FetchEventsReply = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.fetch_events("replica"),
        "replica",
        &FetchEvents {
            events: vec![open, guarded, tombstoned, unknown],
        },
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    let FetchEventsReply::Events { events } = reply else {
        panic!("a page: {reply:?}")
    };
    assert_eq!(events.len(), 4);
    assert!(
        matches!(&events[0], FetchedEvent::Event(event) if event.id == open && event.payload["command"] == "page-open"),
        "{:?}",
        events[0]
    );
    assert!(
        matches!(&events[1], FetchedEvent::Refused { event, refusal } if *event == guarded && refusal.kind == FetchRefusalKind::Denied),
        "{:?}",
        events[1]
    );
    assert!(
        matches!(&events[2], FetchedEvent::Erased(erased) if erased.event == tombstoned && erased.original_commit_seq == tombstoned_seq),
        "{:?}",
        events[2]
    );
    assert!(
        matches!(&events[3], FetchedEvent::Refused { event, refusal } if *event == unknown && refusal.kind == FetchRefusalKind::Missing),
        "{:?}",
        events[3]
    );

    let mut stream = js.get_stream(h.subjects.confirmed_stream()).await.unwrap();
    let state = stream.info().await.unwrap().state.clone();
    assert!(state.messages > before, "the tombstone adds a notice");
    assert_eq!(
        state.messages, state.last_sequence,
        "no message was removed from the stream"
    );
    let mut references = Vec::new();
    for seq in 1..=state.last_sequence {
        let message = stream.get_raw_message(seq).await.unwrap();
        match serde_json::from_slice(&message.payload).unwrap() {
            Confirmed::Event(reference) => references.push(reference.event),
            Confirmed::Tombstoned { event, .. } => assert_eq!(event, tombstoned),
            _ => {}
        }
    }
    assert!(references.contains(&tombstoned));
}
