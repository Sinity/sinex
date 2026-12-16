use super::*;
use sinex_model::{Class, KindDeclaration, KindRef};
use sinex_protocol::{FetchMaterial, FetchMaterialReply, FetchRefusalKind};

fn grant(family: &str, publisher: bool) -> crate::ingress::fetch::Grants {
    crate::ingress::fetch::Grants {
        indexed_catalog: None,
        public_context: false,
        kind_prefixes: vec![family.into()],
        classes: vec![Class::Open, Class::Guarded],
        write: Some(crate::ingress::write_access::WriteGrant {
            forward_signals: false,
            family: family.into(),
            host: Some("attested-host".into()),
            source_prefixes: vec![family.into()],
            source_declarations: vec![sinex_model::SourceDeclaration {
                source: test_source(family),
                family: family.into(),
                kinds: vec![
                    declaration(&format!("{family}.raw"), true),
                    declaration(&format!("{family}.summary"), false),
                ],
            }],
            canonical_kinds: vec![],
            kind_prefixes: vec![family.into()],
            classes: vec![Class::Open],
            canonical_prefixes: if publisher {
                vec![format!("{family}.summary")]
            } else {
                vec![]
            },
        }),
    }
}
fn declaration(name: &str, raw: bool) -> KindDeclaration {
    let mut declaration = KindDeclaration::schemaless(
        KindRef {
            name: name.into(),
            version: 1,
        },
        name.split('.').next().unwrap().into(),
        Some(sinex_model::event_types::RecallClass::Act),
    );
    declaration.payload_schema = Some(
        json!({"type":"object","properties":{"copy":{"type":"string"},"id":{"type":"string"},"text":{"type":"string"}},"required":["copy","id","text"],"additionalProperties":false}),
    );
    declaration.key_rule = Some(sinex_model::kinds::KeyRule::Fields {
        fields: if raw {
            vec!["copy".into(), "id".into()]
        } else {
            vec!["id".into()]
        },
    });
    declaration
}
fn event(kind: &KindRef, material: MaterialId, copy: &str, text: &str) -> ProducerEvent {
    ProducerEvent {
        kind: kind.clone(),
        payload: json!({"copy":copy,"id":"one","text":text}),
        location: Some(RecordLocation {
            material,
            record_offset: 0,
        }),
        output_index: 0,
        parents: vec![],
        reading_order: None,
        class: Class::Open,
    }
}
async fn material(h: &Harness, producer: &str) -> MaterialId {
    let (id, mut frame) = h.material_for(
        "example",
        &format!("material-{producer}"),
        b"captured source\n",
    );
    if let Ingress::Material { material, .. } = &mut frame {
        material.input.host = producer.into();
    }
    assert_eq!(h.send(producer, &frame).await.refusal(), None);
    id
}
#[devkit::test]
async fn two_authenticated_hosts_share_family_definitions_and_preserve_raw_copies(
    db: devkit::pg::TestDatabase,
) {
    let mut capabilities = std::collections::BTreeMap::from([
        ("host-a".into(), grant("example", true)),
        ("host-b".into(), grant("example", false)),
        ("other".into(), grant("other", false)),
    ]);
    capabilities.insert(
        "reader".into(),
        crate::ingress::fetch::Grants {
            indexed_catalog: None,
            public_context: false,
            kind_prefixes: vec!["example".into()],
            classes: vec![Class::Open, Class::Guarded],
            write: None,
        },
    );
    let writer = capabilities.get_mut("host-a").unwrap();
    writer.kind_prefixes.clear();
    writer.classes.clear();
    let h = Harness::start_with_grants(db, capabilities).await;
    let raw = declaration("example.raw", true);
    let summary = declaration("example.summary", false);
    let definitions = Ingress::RegisterKinds {
        frame: "definitions".into(),
        declarations: vec![raw.clone(), summary.clone()],
    };
    let first = h.send("host-a", &definitions).await;
    assert_eq!(first.refusal(), None);
    let second = h.send("host-b", &definitions).await;
    assert_eq!(second.refusal(), None);
    assert_eq!(kinds(&first), kinds(&second));
    for (producer, canonical_publisher) in [("host-a", true), ("host-b", false)] {
        let reply = rpc(
            &h.client,
            h.subjects.connect(producer),
            serde_json::to_vec(&ProducerHello {
                event_types: vec![sinex_protocol::HelloKind {
                    kind: raw.kind.clone(),
                    recall_class: sinex_model::event_types::RecallClass::Act,
                }],
                ..Default::default()
            })
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
        let welcome: sinex_protocol::ProducerWelcome =
            serde_json::from_slice(&reply.payload).unwrap();
        assert_eq!(
            welcome,
            sinex_protocol::ProducerWelcome::Welcome {
                family: Some("example".into()),
                canonical_publisher,
            }
        );
    }
    let a = material(&h, "host-a").await;
    let b = material(&h, "host-b").await;
    for (producer, id) in [("host-a", a), ("host-b", b)] {
        assert_eq!(
            h.send(
                producer,
                &Ingress::Events {
                    source: Some(test_source("example")),
                    frame: "raw-copy".into(),
                    events: vec![event(&raw.kind, id, producer, "same captured text")],
                    failures: vec![]
                }
            )
            .await
            .refusal(),
            None
        );
    }
    assert_eq!(h.count("SELECT count(*) FROM core.events e WHERE e.event_type='example.raw' AND e.source='example' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)").await,2);
    assert_eq!(h.count("SELECT count(DISTINCT i.host) FROM raw.inputs i JOIN raw.materials m ON m.input_id=i.id JOIN core.ingress_frames f ON f.material_id=m.id WHERE f.family='example'").await,2);
    assert_eq!(h.count("SELECT count(DISTINCT r.name) FROM core.events e JOIN core.runs r ON r.id=e.run_id WHERE e.event_type='example.raw'").await,1);
    assert!(
        h.send(
            "host-b",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "unauthorized-summary".into(),
                events: vec![event(&summary.kind, b, "host-b", "forged summary")],
                failures: vec![]
            }
        )
        .await
        .refusal()
        .is_some()
    );
    assert_eq!(
        h.send(
            "host-a",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "canonical-summary".into(),
                events: vec![event(&summary.kind, a, "canonical", "summary")],
                failures: vec![]
            }
        )
        .await
        .refusal(),
        None
    );
    assert!(h.send("other", &definitions).await.refusal().is_some());
    assert!(
        h.send("reader", &definitions)
            .await
            .refusal()
            .unwrap()
            .1
            .contains("no configured write family"),
        "read rights do not allow registration"
    );
    let mut conflicting = raw.clone();
    conflicting.search = sinex_model::kinds::Search::Words;
    assert!(
        h.send(
            "host-b",
            &Ingress::RegisterKinds {
                frame: "conflicting-definition".into(),
                declarations: vec![conflicting]
            }
        )
        .await
        .refusal()
        .is_some()
    );
    let request = FetchMaterial::new(a);
    let reply = rpc(
        &h.client,
        h.subjects.fetch_material("reader"),
        serde_json::to_vec(&request).unwrap().into(),
    )
    .await
    .unwrap();
    let reply: FetchMaterialReply = serde_json::from_slice(&reply.payload).unwrap();
    assert!(
        matches!(reply, FetchMaterialReply::Material { .. }),
        "the material's family comes from the stored write provenance, not the writer's read grants"
    );
}
#[devkit::test]
async fn refused_frames_record_only_owned_in_range_coordinates_once(db: devkit::pg::TestDatabase) {
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([
            ("host-a".into(), grant("example", true)),
            ("host-b".into(), grant("example", false)),
        ]),
    )
    .await;
    let raw = declaration("example.raw", true);
    let registered = h
        .send(
            "host-a",
            &Ingress::RegisterKinds {
                frame: "definitions".into(),
                declarations: vec![raw.clone()],
            },
        )
        .await;
    assert_eq!(registered.refusal(), None);
    let mine = material(&h, "host-a").await;
    let sibling = material(&h, "host-b").await;
    let (foreign, frame) = h.material_for("phone", "unrelated", b"other bytes");
    assert_eq!(h.send("phone", &frame).await.refusal(), None);
    let failure = |material, record_offset| ProducerFailure {
        location: RecordLocation {
            material,
            record_offset,
        },
        reason: "parser refused".into(),
    };
    let outside = b"captured source\n".len() as u64 + 1;
    let invalid = [
        failure(sibling, 0),
        failure(foreign, 2),
        failure(MaterialId::new(), 0),
        failure(mine, outside),
        failure(mine, u64::MAX),
    ];
    for (i, offered) in invalid.iter().enumerate() {
        let only_invalid = Ingress::Events {
            source: Some(test_source("example")),
            frame: format!("misleading/events/{mine}/{i}"),
            events: vec![],
            failures: vec![offered.clone()],
        };
        let refused = h.send("host-a", &only_invalid).await;
        assert_eq!(
            refused.refusal().unwrap().0,
            FrameRefusal::Malformed,
            "{refused:?}"
        );
        assert_eq!(h.recorded_failures(&refused.frame).await, 0);
        assert_eq!(h.send("host-a", &only_invalid).await, refused);
    }

    let mut offered = event(&raw.kind, mine, "local", "record");
    offered.location.as_mut().unwrap().record_offset = 1;
    let mut invalid_header = offered.clone();
    invalid_header.kind.name.push_str(".\0");
    let mut denied = offered.clone();
    denied.class = Class::Guarded;
    let unauthorized = Ingress::Events {
        source: Some(test_source("example")),
        frame: "unauthorized".into(),
        events: vec![invalid_header.clone(), denied],
        failures: vec![],
    };
    assert_eq!(
        h.send("host-a", &unauthorized).await.refusal().unwrap().0,
        FrameRefusal::Configuration
    );
    assert_eq!(h.recorded_failures("unauthorized").await, 0);
    let mut failures = invalid.to_vec();
    failures.extend([failure(mine, 1), failure(mine, 3), failure(mine, 3)]);
    let mixed = Ingress::Write {
        source: Some(test_source("example")),
        frame: "opaque".into(),
        planned_read: sinex_model::planned_read::PlannedRead::new(0),
        replace: None,
        events: vec![offered.clone()],
        failures,
    };
    let refused = h.send("host-a", &mixed).await;
    assert_eq!(
        refused.refusal().unwrap().0,
        FrameRefusal::Content,
        "{refused:?}"
    );
    assert_eq!(h.send("host-a", &mixed).await, refused);
    assert_eq!(h.recorded_failures("opaque").await, 2);
    let rows: Vec<(Uuid, i64, bool)> = sqlx::query_as(
        "SELECT f.material_id, f.record_offset, f.xmin = journal.xmin
         FROM raw.failures f CROSS JOIN core.ingress_frames journal
         WHERE journal.producer='host-a' AND journal.frame='opaque'
         ORDER BY f.record_offset",
    )
    .fetch_all(&h.reads)
    .await
    .unwrap();
    assert_eq!(rows, [(mine.0, 1, true), (mine.0, 3, true)]);
    // A header refusal happens before event construction. It must still
    // use the same writer check for each original coordinate.
    let early = Ingress::Events {
        source: Some(test_source("example")),
        frame: format!("early/events/{sibling}/0"),
        events: vec![invalid_header],
        failures: invalid.to_vec(),
    };
    let refused = h.send("host-a", &early).await;
    assert_eq!(refused.refusal().unwrap().0, FrameRefusal::Content);
    assert_eq!(h.recorded_failures(&refused.frame).await, 1);
    assert_eq!(h.send("host-a", &early).await, refused);
    let rows: Vec<(Uuid, i64)> = sqlx::query_as(
        "SELECT material_id, record_offset FROM raw.failures ORDER BY record_offset",
    )
    .fetch_all(&h.reads)
    .await
    .unwrap();
    assert_eq!(rows, [(mine.0, 1), (mine.0, 1), (mine.0, 3)]);
    assert_eq!(h.count("SELECT count(*) FROM core.events").await, 0);
    assert_eq!(
        h.count("SELECT count(*) FROM core.producer_orders").await,
        0
    );
    let corrected = Ingress::Events {
        source: Some(test_source("example")),
        frame: "corrected".into(),
        events: vec![offered],
        failures: vec![],
    };
    assert_eq!(h.send("host-a", &corrected).await.admitted().len(), 1);
    assert_eq!(h.count("SELECT reading_order FROM core.events").await, 0);
}

#[devkit::test]
async fn historical_material_family_is_unknown_until_explicitly_mapped(
    db: devkit::pg::TestDatabase,
) {
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([("host-a".into(), grant("example", true))]),
    )
    .await;
    let raw = declaration("example.raw", true);
    assert_eq!(
        h.send(
            "host-a",
            &Ingress::RegisterKinds {
                frame: "kind".into(),
                declarations: vec![raw]
            }
        )
        .await
        .refusal(),
        None
    );
    let id = material(&h, "host-a").await;
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    sqlx::query!(
        "UPDATE core.ingress_frames SET family=NULL,write_kind_prefixes=NULL WHERE material_id=$1",
        id.0
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let reply = rpc(
        &h.client,
        h.subjects.fetch_material("host-a"),
        serde_json::to_vec(&FetchMaterial::new(id)).unwrap().into(),
    )
    .await
    .unwrap();
    let reply: FetchMaterialReply = serde_json::from_slice(&reply.payload).unwrap();
    assert!(
        matches!(&reply, FetchMaterialReply::Refused(refusal) if refusal.kind == FetchRefusalKind::Unavailable),
        "{reply:?}"
    );
    assert!(
        h.send(
            "host-a",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "old-family-unknown".into(),
                events: vec![event(
                    &KindRef {
                        name: "example.raw".into(),
                        version: 1
                    },
                    id,
                    "host-a",
                    "stored"
                )],
                failures: vec![]
            }
        )
        .await
        .refusal()
        .unwrap()
        .1
        .contains("family that wrote the material")
    );
}

/// A write planned from a read commits only while nothing it read changed:
/// a stale write is refused as a conflict, commits nothing, and a retry of
/// the same frame gets the same answer; a write planned from the current
/// state commits; a planned read may name only kinds the producer reads.
#[devkit::test]
async fn a_planned_write_commits_only_while_its_read_is_unchanged(db: devkit::pg::TestDatabase) {
    use sinex_model::planned_read::{PlannedRead, Test};
    let mut writer = grant("example", false);
    writer.kind_prefixes = vec!["example".into()];
    let mut blind = writer.clone();
    blind.classes.clear();
    let capabilities = std::collections::BTreeMap::from([
        ("host-a".into(), writer),
        ("blind".into(), blind),
        ("other".into(), grant("other", false)),
    ]);
    let h = Harness::start_with_grants(db, capabilities).await;
    let raw = declaration("example.raw", true);
    let registered = h
        .send(
            "host-a",
            &Ingress::RegisterKinds {
                frame: "definitions".into(),
                declarations: vec![raw.clone()],
            },
        )
        .await;
    assert_eq!(registered.refusal(), None);
    let material = material(&h, "host-a").await;
    let first = h
        .send(
            "host-a",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "first".into(),
                events: vec![event(&raw.kind, material, "c", "first text")],
                failures: vec![],
            },
        )
        .await;
    let read_at = first.commit_seq().expect("the first reading committed");
    let mut read = PlannedRead::new(read_at);
    read.read("example.raw", &["copy"], &["c".into()], Test::Equals);
    let write = |frame: &str, read: PlannedRead, text: &str| Ingress::Write {
        frame: frame.into(),
        source: Some(test_source("example")),
        planned_read: read,
        events: vec![ProducerEvent {
            payload: json!({"copy":"c","id":"two","text":text}),
            ..event(&raw.kind, material, "c", text)
        }],
        failures: vec![],
        replace: None,
    };
    let between = h
        .send(
            "host-a",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "between".into(),
                events: vec![ProducerEvent {
                    payload: json!({"copy":"c","id":"three","text":"another record"}),
                    ..event(&raw.kind, material, "c", "another record")
                }],
                failures: vec![],
            },
        )
        .await;
    assert_eq!(between.refusal(), None);
    let count = "SELECT count(*) FROM core.events WHERE event_type='example.raw'";
    let before = h.count(count).await;
    for _ in 0..2 {
        let stale = h
            .send("host-a", &write("stale", read.clone(), "planned"))
            .await;
        let (kind, reason) = stale.refusal().expect("a stale write is refused");
        assert_eq!(kind, FrameRefusal::Conflict, "{reason}");
        assert!(reason.contains("planned on changed"), "{reason}");
        assert_eq!(
            h.count(count).await,
            before,
            "a stale write commits nothing"
        );
    }
    let mut current = PlannedRead::new(between.commit_seq().unwrap());
    current.read("example.raw", &["copy"], &["c".into()], Test::Equals);
    let fresh = h.send("host-a", &write("fresh", current, "planned")).await;
    assert_eq!(fresh.refusal(), None);
    assert_eq!(h.count(count).await, before + 1);
    let mut foreign = PlannedRead::new(read_at);
    foreign.read("other.raw", &["copy"], &["c".into()], Test::Equals);
    let refused = h.send("host-a", &write("foreign", foreign, "x")).await;
    assert_eq!(
        refused.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Configuration)
    );
    // A producer that reads no class has nothing a check could count: refused.
    let mut unseen = PlannedRead::new(read_at);
    unseen.read("example.raw", &["copy"], &["c".into()], Test::Equals);
    let blind = h.send("blind", &write("blind", unseen, "x")).await;
    assert_eq!(
        blind.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Configuration)
    );
    // PostgreSQL cannot hold NUL in text, so such a scope would fail the
    // check on every delivery: it is refused once, as malformed, and stored.
    let frames = "SELECT count(*) FROM core.ingress_frames WHERE frame LIKE 'nul-%'";
    for (n, (kind, field, value)) in [
        ("example.\u{0}x", "copy", "c"),
        ("example.raw", "co\u{0}py", "c"),
        ("example.raw", "copy", "\u{0}"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut nul = PlannedRead::new(read_at);
        nul.read(kind, &[field], &[value.into()], Test::Equals);
        for _ in 0..2 {
            let refused = h
                .send("host-a", &write(&format!("nul-{n}"), nul.clone(), "x"))
                .await;
            assert_eq!(
                refused.refusal().map(|(kind, _)| kind),
                Some(FrameRefusal::Malformed)
            );
        }
    }
    assert_eq!(h.count(frames).await, 3, "one stored refusal per frame");
    let mut wide = PlannedRead::new(read_at);
    for n in 0..65 {
        let field = format!("f{n}");
        wide.read(
            "example.raw",
            &[field.as_str()],
            &["c".into()],
            Test::Equals,
        );
    }
    let wide = h.send("host-a", &write("wide", wide, "x")).await;
    assert_eq!(
        wide.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Content)
    );
}

/// A planned write can replace the complete outputs of one key of the
/// producer's derivation: a new set archives the earlier one, an empty set
/// clears the key, a retried frame changes nothing. Refused: a derivation
/// outside the producer's prefixes or computed by the daemon, an output that
/// is another key's live output, a replacement archiving more than one
/// transaction archives, and a parent archived after the planned read.
#[devkit::test]
async fn a_planned_write_replaces_one_keys_complete_outputs(db: devkit::pg::TestDatabase) {
    use sinex_model::planned_read::PlannedRead;
    let owned = crate::derivation_runner::Catalog::new(&Default::default())
        .unwrap()
        .names()
        .into_iter()
        .next()
        .expect("the daemon computes derivations");
    let mut writer = grant("example", true);
    writer.kind_prefixes = vec!["example".into()];
    // A write prefix covering a daemon derivation is configuration the
    // ingress must not trust.
    writer
        .write
        .as_mut()
        .expect("a writing grant")
        .kind_prefixes
        .push(owned.clone());
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([("host-a".into(), writer)]),
    )
    .await;
    let raw = declaration("example.raw", true);
    let summary = declaration("example.summary", false);
    assert_eq!(
        h.send(
            "host-a",
            &Ingress::RegisterKinds {
                frame: "definitions".into(),
                declarations: vec![raw.clone(), summary.clone()],
            },
        )
        .await
        .refusal(),
        None
    );
    let material = material(&h, "host-a").await;
    let input = h
        .send(
            "host-a",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "input".into(),
                events: vec![event(&raw.kind, material, "c", "input")],
                failures: vec![],
            },
        )
        .await;
    let parent = input.admitted()[0];
    let output = |id: &str| ProducerEvent {
        kind: summary.kind.clone(),
        payload: json!({"copy":"derived","id":id,"text":"summary"}),
        location: None,
        output_index: 0,
        parents: vec![parent],
        reading_order: None,
        class: Class::Open,
    };
    let replace_key =
        |frame: &str, position, derivation: &str, key: &str, outputs: Vec<ProducerEvent>| {
            Ingress::Write {
                frame: frame.into(),
                source: Some(test_source("example")),
                planned_read: PlannedRead::new(position),
                events: outputs,
                failures: vec![],
                replace: Some(sinex_protocol::Replacement {
                    derivation: derivation.into(),
                    key: json!(key),
                }),
            }
        };
    let input_position = input.commit_seq().unwrap();
    let replace = |frame: &str, position, derivation: &str, outputs: Vec<ProducerEvent>| {
        replace_key(frame, position, derivation, "k", outputs)
    };
    let live = "SELECT count(*) FROM core.events e WHERE e.event_type='example.summary' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)";
    let members = "SELECT count(*) FROM derivation.outputs WHERE derivation='example.totals'";
    let first = h
        .send(
            "host-a",
            &replace(
                "first",
                input_position,
                "example.totals",
                vec![output("s1")],
            ),
        )
        .await;
    assert_eq!(first.refusal(), None);
    assert_eq!(h.count(live).await, 1);
    let update = replace(
        "second",
        first.commit_seq().unwrap(),
        "example.totals",
        vec![output("s2"), output("s3")],
    );
    let second = h.send("host-a", &update).await;
    assert_eq!(second.refusal(), None);
    assert_eq!(h.count(live).await, 2, "the earlier output is archived");
    assert_eq!(h.count(members).await, 3);
    let cleared = h
        .send(
            "host-a",
            &replace(
                "cleared",
                second.commit_seq().unwrap(),
                "example.totals",
                vec![],
            ),
        )
        .await;
    assert_eq!(cleared.refusal(), None);
    assert_eq!(h.count(live).await, 0, "an empty set clears the key");
    let retried = h.send("host-a", &update).await;
    assert_eq!(retried, second, "a retry is answered from the receipt");
    assert_eq!(h.count(live).await, 0);
    let foreign = h
        .send(
            "host-a",
            &replace(
                "foreign",
                input_position,
                "other.totals",
                vec![output("s4")],
            ),
        )
        .await;
    assert_eq!(
        foreign.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Configuration)
    );
    let daemons = h
        .send(
            "host-a",
            &replace("daemons", input_position, &owned, vec![]),
        )
        .await;
    let (kind, reason) = daemons.refusal().expect("a daemon derivation is refused");
    assert_eq!(kind, FrameRefusal::Configuration);
    assert!(reason.contains("computed by the daemon"), "{reason}");

    // One reading is the output of one key: an equal identity under another
    // key or another derivation would make the keys replace each other.
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let after_clear = cleared
        .commit_seq()
        .expect("an archive has a commit position");
    let archived_at: i64 =
        sqlx::query_scalar("SELECT archived_seq FROM audit.archived WHERE event_id=$1")
            .bind(second.admitted()[0].0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(after_clear, archived_at);
    let kept = h
        .send(
            "host-a",
            &replace(
                "kept",
                after_clear,
                "example.totals",
                vec![output("shared")],
            ),
        )
        .await;
    assert_eq!(kept.refusal(), None);
    for (frame, derivation, key) in [
        ("other-key", "example.totals", "j"),
        ("other-derivation", "example.counts", "k"),
    ] {
        let shared = h
            .send(
                "host-a",
                &replace_key(frame, after_clear, derivation, key, vec![output("shared")]),
            )
            .await;
        let (_, reason) = shared.refusal().expect("a shared output is refused");
        assert!(
            reason.contains("a live reading identity is already in use outside the offered key"),
            "{reason}"
        );
        assert!(!reason.contains("example.totals"), "{reason}");
    }
    assert_eq!(h.count(live).await, 1, "the kept output stays live");

    // A replacement archives its earlier outputs in its own transaction, so
    // it archives at most what one transaction does.
    let most = sinex_store::ARCHIVED_PER_TRANSACTION;
    let many: Vec<_> = (0..=most).map(|n| output(&format!("m{n}"))).collect();
    let large = h
        .send_large(
            "host-a",
            &replace_key("many", after_clear, "example.totals", "m", many),
        )
        .await;
    assert_eq!(large.refusal(), None);
    let before = h.count(live).await;
    let too_many = h
        .send(
            "host-a",
            &replace_key(
                "too-many",
                large.commit_seq().unwrap(),
                "example.totals",
                "m",
                vec![],
            ),
        )
        .await;
    let (_, reason) = too_many
        .refusal()
        .expect("too large a replacement is refused");
    assert!(
        reason.contains(&format!("archive {} earlier outputs", most + 1))
            && reason.contains(&format!("at most {most}")),
        "{reason}"
    );
    assert_eq!(h.count(live).await, before, "nothing was archived");

    // The parent a write cites is part of what it was planned on: archived
    // since, the write is a conflict to read again over.
    let archived = crate::lifecycle::run(
        &mut conn,
        &h.writer,
        sinex_model::lifecycle::Act::Archive,
        "operator",
        sinex_model::lifecycle::Scope::Materials {
            materials: vec![material],
        },
        false,
    )
    .await
    .unwrap();
    assert!(
        matches!(archived, crate::lifecycle::Answer::Done(_)),
        "{archived:?}"
    );
    let late = h
        .send(
            "host-a",
            &replace(
                "late",
                input_position,
                "example.totals",
                vec![output("late")],
            ),
        )
        .await;
    let (kind, reason) = late.refusal().expect("an archived parent is refused");
    assert_eq!(kind, FrameRefusal::Conflict, "{reason}");
    assert!(
        reason.contains("was archived after the planned read"),
        "{reason}"
    );
}

/// Two planning callers can hold the same snapshot. Only one can change the
/// same key before the other has to plan again, even with no payload scopes.
#[devkit::test]
async fn keyed_writes_authorize_empty_keys_and_serialize_competing_plans(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::planned_read::PlannedRead;
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([
            ("host-a".into(), grant("example", true)),
            ("host-b".into(), grant("example", false)),
        ]),
    )
    .await;
    let raw = declaration("example.raw", true);
    let summary = declaration("example.summary", false);
    assert_eq!(
        h.send(
            "host-a",
            &Ingress::RegisterKinds {
                frame: "definitions".into(),
                declarations: vec![raw.clone(), summary.clone()],
            }
        )
        .await
        .refusal(),
        None
    );
    let input_material = material(&h, "host-a").await;
    let input = h
        .send(
            "host-a",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "input".into(),
                events: vec![event(&raw.kind, input_material, "input", "input")],
                failures: vec![],
            },
        )
        .await;
    let position = input.commit_seq().unwrap();
    let output = |id| ProducerEvent {
        kind: summary.kind.clone(),
        payload: json!({"copy":"derived","id":id,"text":"summary"}),
        location: None,
        output_index: 0,
        parents: vec![input.admitted()[0]],
        reading_order: None,
        class: Class::Open,
    };
    let offer = |frame: &str, derivation: &str, position, events| Ingress::Write {
        frame: frame.into(),
        source: Some(test_source("example")),
        planned_read: PlannedRead::new(position),
        events,
        failures: vec![],
        replace: Some(sinex_protocol::Replacement {
            derivation: derivation.into(),
            key: json!("k"),
        }),
    };
    let derivation = "example.summary.totals";
    for (producer, frame, name) in [
        ("host-b", "foreign-empty", derivation),
        ("host-a", "ambiguous-a", "example.totals"),
        ("host-b", "ambiguous-b", "example.totals"),
    ] {
        let receipt = h
            .send(producer, &offer(frame, name, position, vec![]))
            .await;
        assert_eq!(
            receipt.refusal().map(|r| r.0),
            Some(FrameRefusal::Configuration)
        );
    }

    let first = offer("first-plan", derivation, position, vec![output("first")]);
    let second = offer("second-plan", derivation, position, vec![output("second")]);
    let (a, b) = tokio::join!(h.send("host-a", &first), h.send("host-a", &second));
    let (winner, winner_frame, loser, loser_frame) = if a.refusal().is_none() {
        (a, first, b, second)
    } else {
        (b, second, a, first)
    };
    assert_eq!(winner.admitted().len(), 1);
    assert_eq!(loser.refusal().map(|r| r.0), Some(FrameRefusal::Conflict));
    assert_eq!(h.send("host-a", &loser_frame).await, loser);
    let live = "SELECT count(*) FROM core.events e WHERE e.event_type='example.summary' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)";
    assert_eq!(h.count(live).await, 1);

    let wanted = winner.commit_seq().unwrap();
    let clear = offer("clear", derivation, wanted, vec![]);
    assert_eq!(h.send("host-a", &clear).await.refusal(), None);
    assert_eq!(h.count(live).await, 0);
    let after_clear = h
        .send(
            "host-a",
            &offer("old-after-clear", derivation, wanted, vec![output("third")]),
        )
        .await;
    assert_eq!(
        after_clear.refusal().map(|r| r.0),
        Some(FrameRefusal::Conflict)
    );
    assert_eq!(h.send("host-a", &winner_frame).await, winner);
    assert_eq!(h.count(live).await, 0);

    // Erasing only the key's output, while the input it cites stays live,
    // also makes a plan from before the erasure stale.
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let fresh_at = sinex_store::query::current_seq(&mut conn).await.unwrap();
    let fresh = h
        .send(
            "host-a",
            &offer("fresh", derivation, fresh_at, vec![output("fifth")]),
        )
        .await;
    assert_eq!(fresh.refusal(), None, "{fresh:?}");
    assert_eq!(h.count(live).await, 1);
    // Restore must follow the producer's current selection. Clearing the
    // same key while its parent is archived withdraws even an invisible row.
    for clear_while_archived in [false, true] {
        use sinex_model::lifecycle::{Act, Scope};
        let moved = crate::lifecycle::run(
            &mut conn,
            &h.writer,
            Act::Archive,
            "operator",
            Scope::Materials {
                materials: vec![input_material],
            },
            false,
        )
        .await
        .unwrap();
        let crate::lifecycle::Answer::Done(report) = moved else {
            panic!("{moved:?}")
        };
        assert_eq!(h.count(live).await, 0);
        if clear_while_archived {
            let at = sinex_store::query::current_seq(&mut conn).await.unwrap();
            let clear = offer("clear-hidden", derivation, at, vec![]);
            let receipt = h.send("host-a", &clear).await;
            assert_eq!(receipt.refusal(), None);
            assert_eq!(h.send("host-a", &clear).await, receipt);
        }
        let restored = crate::lifecycle::run(
            &mut conn,
            &h.writer,
            Act::Undo,
            "operator",
            Scope::Operation {
                operation: serde_json::from_value(report["operation"].clone()).unwrap(),
            },
            false,
        )
        .await
        .unwrap();
        assert!(
            matches!(restored, crate::lifecycle::Answer::Done(_)),
            "{restored:?}"
        );
        assert_eq!(
            h.count(live).await,
            if clear_while_archived { 0 } else { 1 }
        );
        assert_eq!(
            h.count(
                "SELECT count(*) FROM derivation.dirty WHERE derivation='example.summary.totals'"
            )
            .await,
            0
        );
    }
    let at = sinex_store::query::current_seq(&mut conn).await.unwrap();
    let next = h
        .send(
            "host-a",
            &offer("after-restore", derivation, at, vec![output("sixth")]),
        )
        .await;
    assert_eq!(next.refusal(), None);
    let before_erasure = sinex_store::query::current_seq(&mut conn).await.unwrap();
    let erased: uuid::Uuid = sqlx::query_scalar(
        "SELECT e.id FROM core.events e WHERE e.event_type='example.summary'
           AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    for act in [
        sinex_model::lifecycle::Act::Archive,
        sinex_model::lifecycle::Act::Tombstone,
    ] {
        let result = crate::lifecycle::run(
            &mut conn,
            &h.writer,
            act,
            "operator",
            sinex_model::lifecycle::Scope::Events {
                events: vec![sinex_model::EventId(erased)],
                query: None,
            },
            false,
        )
        .await
        .unwrap();
        assert!(
            matches!(result, crate::lifecycle::Answer::Done(_)),
            "{result:?}"
        );
    }
    let output_gone = h
        .send(
            "host-a",
            &offer(
                "erased-output",
                derivation,
                before_erasure,
                vec![output("sixth")],
            ),
        )
        .await;
    assert_eq!(
        output_gone.refusal().map(|r| r.0),
        Some(FrameRefusal::Conflict),
        "{output_gone:?}"
    );
    assert_eq!(h.count(live).await, 0);

    let planned = sinex_store::query::current_seq(&mut conn).await.unwrap();
    for act in [
        sinex_model::lifecycle::Act::Archive,
        sinex_model::lifecycle::Act::Tombstone,
    ] {
        let result = crate::lifecycle::run(
            &mut conn,
            &h.writer,
            act,
            "operator",
            sinex_model::lifecycle::Scope::Materials {
                materials: vec![input_material],
            },
            false,
        )
        .await
        .unwrap();
        assert!(
            matches!(result, crate::lifecycle::Answer::Done(_)),
            "{result:?}"
        );
    }
    let parent_gone = h
        .send(
            "host-a",
            &offer("erased-parent", derivation, planned, vec![output("fourth")]),
        )
        .await;
    assert_eq!(
        parent_gone.refusal().map(|r| r.0),
        Some(FrameRefusal::Conflict)
    );
    assert_eq!(h.count(live).await, 0);

    // The broker hint points at the original receipt even when a resend
    // changes content. Check the handler's typed response to that delivery.
    let mut ingester = Ingest::new(
        h.subjects.clone(),
        h.writer.clone(),
        PgConnection::connect(&h.url).await.unwrap(),
        h.blobs.clone(),
        "test".into(),
        Default::default(),
    )
    .unwrap();
    let changed = offer(winner_frame.frame(), derivation, wanted, vec![]);
    let conflict = ingester
        .handle("host-a", None, &serde_json::to_vec(&changed).unwrap())
        .await
        .unwrap();
    assert_eq!(
        conflict.refusal(),
        Some((FrameRefusal::Conflict, "frame_body_conflict"))
    );
    assert_eq!(conflict.number, winner.number);
    assert_eq!(conflict.body, winner.body);
}

/// Grant changes do not reassign live outputs. Seed memberships that the old
/// prefix-only check could have left, with no key or payload in the refusal.
#[devkit::test]
async fn keyed_writes_preserve_historical_live_memberships(db: devkit::pg::TestDatabase) {
    use sinex_model::planned_read::PlannedRead;
    let derivation = "example.totals";
    let raw = declaration("example.raw", true);
    let mut summary = declaration("example.summary", false);
    summary.replace_rule = Some(sinex_model::ReplaceRule::ReplaceWhenNewer);
    let mut owner = grant("example", true);
    owner.write.as_mut().unwrap().canonical_prefixes = vec![derivation.into()];
    let mut previous = grant("example", false);
    for rights in [&mut owner, &mut previous] {
        rights.write.as_mut().unwrap().source_declarations[0].kinds[1] = summary.clone();
    }
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([("host-a".into(), owner), ("host-b".into(), previous)]),
    )
    .await;
    assert_eq!(
        h.send(
            "host-b",
            &Ingress::RegisterKinds {
                frame: "definitions".into(),
                declarations: vec![raw.clone(), summary.clone()],
            }
        )
        .await
        .refusal(),
        None
    );
    let material = material(&h, "host-b").await;
    let input = h
        .send(
            "host-b",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "input".into(),
                events: vec![event(&raw.kind, material, "input", "input")],
                failures: vec![],
            },
        )
        .await;
    let derived = |text, order| ProducerEvent {
        kind: summary.kind.clone(),
        payload: json!({"copy":"derived","id":"historical","text":text}),
        location: None,
        output_index: 0,
        parents: vec![input.admitted()[0]],
        reading_order: Some(order),
        class: Class::Open,
    };
    let accepted = h
        .send(
            "host-b",
            &Ingress::Events {
                source: Some(test_source("example")),
                frame: "historical".into(),
                events: vec![derived("private input", 1)],
                failures: vec![],
            },
        )
        .await;
    let historical = accepted.admitted()[0].0;
    let position = accepted.commit_seq().unwrap();
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    sqlx::query("INSERT INTO derivation.outputs (derivation, key, event_id) VALUES ($1, $2, $3)")
        .bind(derivation)
        .bind(json!("historical key"))
        .bind(historical)
        .execute(&mut conn)
        .await
        .unwrap();
    let clear = Ingress::Write {
        frame: "legacy-clear".into(),
        source: Some(test_source("example")),
        planned_read: PlannedRead::new(position),
        events: vec![],
        failures: vec![],
        replace: Some(sinex_protocol::Replacement {
            derivation: derivation.into(),
            key: json!("historical key"),
        }),
    };
    let denied = h.send("host-a", &clear).await;
    let (kind, reason) = denied.refusal().unwrap();
    assert_eq!(kind, FrameRefusal::Configuration);
    assert_eq!(
        reason,
        "the producer cannot replace the key's existing outputs"
    );
    assert_eq!(h.send("host-a", &clear).await, denied);

    // Another ingress frame cannot reach the protected reading by its source
    // key, even when the producer is allowed to emit the kind as ordinary capture.
    let direct = h
        .send(
            "host-b",
            &Ingress::Write {
                frame: "bypass".into(),
                source: Some(test_source("example")),
                planned_read: PlannedRead::new(position),
                events: vec![derived("new input", 99)],
                failures: vec![],
                replace: None,
            },
        )
        .await;
    assert!(direct.refusal().is_some());
    let live: String = sqlx::query_scalar(
        "SELECT e.payload->>'text' FROM core.events e JOIN core.live_equivalence l ON l.event_id=e.id WHERE e.id=$1",
    ).bind(historical).fetch_one(&mut conn).await.unwrap();
    assert_eq!(live, "private input");

    let other_key = h
        .send(
            "host-a",
            &Ingress::Write {
                frame: "other-key-supersede".into(),
                source: Some(test_source("example")),
                planned_read: PlannedRead::new(position),
                events: vec![derived("new output", 99)],
                failures: vec![],
                replace: Some(sinex_protocol::Replacement {
                    derivation: derivation.into(),
                    key: json!("other key"),
                }),
            },
        )
        .await;
    assert_eq!(
        other_key.refusal(),
        Some((
            FrameRefusal::Configuration,
            "a live reading identity is already in use outside the offered key"
        )),
    );

    // Narrow the original writer's grant to the derivation. Its receipt
    // remains readable, but the grant can no longer retire this output kind.
    let mut narrowed = grant("example", false);
    let write = narrowed.write.as_mut().unwrap();
    write.kind_prefixes = vec![derivation.into()];
    write.canonical_prefixes = vec![derivation.into()];
    write.source_prefixes.clear();
    write.source_declarations.clear();
    let grants = std::collections::BTreeMap::from([("host-b".into(), narrowed)]);
    write_access::validate(&grants).unwrap();
    let mut revoked = Ingest::new(
        h.subjects.clone(),
        h.writer.clone(),
        PgConnection::connect(&h.url).await.unwrap(),
        h.blobs.clone(),
        "test".into(),
        Arc::new(grants),
    )
    .unwrap();
    let revoked_clear = Ingress::Write {
        frame: "revoked-clear".into(),
        source: None,
        planned_read: PlannedRead::new(position),
        events: vec![],
        failures: vec![],
        replace: Some(sinex_protocol::Replacement {
            derivation: derivation.into(),
            key: json!("historical key"),
        }),
    };
    let refusal = revoked
        .handle("host-b", None, &serde_json::to_vec(&revoked_clear).unwrap())
        .await
        .unwrap();
    assert_eq!(
        refusal.refusal(),
        Some((FrameRefusal::Configuration, reason))
    );
    let historical_frame = RecordedQuery {
        frames: vec!["historical".into()],
        ..Default::default()
    };
    let page: sinex_protocol::RecordedPage = sinex_transport::replies::request_json(
        &h.client,
        h.subjects.recorded("host-b"),
        "host-b",
        &historical_frame,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(page.acknowledgments, vec![accepted]);

    // A blocked membership check is a durable conflict, not an empty commit.
    let mut tx = conn.begin().await.unwrap();
    sqlx::query("LOCK TABLE derivation.outputs IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await
        .unwrap();
    let timed = Ingress::Write {
        frame: "timed".into(),
        source: Some(test_source("example")),
        planned_read: PlannedRead::new(position),
        events: vec![],
        failures: vec![],
        replace: Some(sinex_protocol::Replacement {
            derivation: derivation.into(),
            key: json!("another key"),
        }),
    };
    let receipt = h.send("host-a", &timed).await;
    assert_eq!(receipt.refusal().map(|r| r.0), Some(FrameRefusal::Conflict));
    tx.rollback().await.unwrap();
    assert_eq!(h.send("host-a", &timed).await, receipt);
}

#[devkit::test]
async fn a_planned_write_curates_once_and_refuses_a_competing_tag(db: devkit::pg::TestDatabase) {
    use sinex_library::{
        curation::Snapshot,
        plan::{self, Caller, Outcome},
    };
    use sinex_model::{
        EventPayload, Timestamp,
        event_types::library::{Act, Curation, CurationKind, LibraryRecord},
    };
    use sinex_sources::sources::library::{self, RequestWriter};
    let mut writer = grant("curator", false);
    writer.kind_prefixes = vec!["library".into()];
    writer.write = Some(test_write("curator", vec![Curation::declaration().clone()]));
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([("curator".into(), writer)]),
    )
    .await;
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let caller = Caller {
        author: "curator".into(),
        via: "client".into(),
    };
    let mut writes = Vec::new();
    for id in ["first", "competing"] {
        let act = Act::DefineTag {
            tag: "synthetic".into(),
            namespace: None,
            description: Some(id.into()),
        };
        let Outcome::Written(planned) = plan::plan(
            &mut conn,
            Some(id.into()),
            &[act],
            &caller,
            Timestamp::from_unix_secs(1700000000).unwrap(),
        )
        .await
        .unwrap() else {
            panic!("new request")
        };
        let [record] = planned.records.as_slice() else {
            panic!("one tag definition")
        };
        let acquired = library::request_material(
            &[LibraryRecord::Curation(record.clone())],
            RequestWriter {
                author: &record.author,
                via: &record.via,
            },
            "test-host",
            "curate",
            record.at,
        );
        let captured = acquired.material.unwrap();
        let (material_id, mut frame) =
            h.material_for("curator", &format!("material-{id}"), &captured.bytes);
        let Ingress::Material { material, .. } = &mut frame else {
            unreachable!()
        };
        material.input = acquired.input;
        material.manifest = captured.manifest;
        material.parser = library::REQUEST.parser.into();
        material.parser_version = library::REQUEST.parser_version;
        assert_eq!(h.send("curator", &frame).await.refusal(), None);
        writes.push(Ingress::Write {
            frame: id.into(),
            source: Some(test_source("curator")),
            planned_read: planned.planned_read.unwrap(),
            events: vec![ProducerEvent {
                kind: Curation::declaration().kind.clone(),
                payload: json!(record),
                location: Some(RecordLocation {
                    material: material_id,
                    record_offset: 0,
                }),
                output_index: 0,
                parents: vec![],
                reading_order: None,
                class: Class::Open,
            }],
            failures: vec![],
            replace: None,
        });
    }
    let first = h.send("curator", &writes[0]).await;
    assert_eq!(first.refusal(), None);
    assert_eq!(h.send("curator", &writes[0]).await, first);
    let stale = h.send("curator", &writes[1]).await;
    assert_eq!(
        stale.refusal().map(|r| r.0),
        Some(FrameRefusal::Conflict),
        "{stale:?}"
    );
    let mut snapshot = Snapshot::new();
    snapshot
        .load_kind(&mut conn, CurationKind::TagDefinition)
        .await
        .unwrap();
    let current = snapshot.current().unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].request, "first");
}
