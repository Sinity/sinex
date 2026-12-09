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
                event_types: vec![raw.kind.name.clone()],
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
        |frame: &str, derivation: &str, key: &str, outputs: Vec<ProducerEvent>| Ingress::Write {
            frame: frame.into(),
            source: Some(test_source("example")),
            planned_read: PlannedRead::new(input.commit_seq().unwrap()),
            events: outputs,
            failures: vec![],
            replace: Some(sinex_protocol::Replacement {
                derivation: derivation.into(),
                key: json!(key),
            }),
        };
    let replace = |frame: &str, derivation: &str, outputs: Vec<ProducerEvent>| {
        replace_key(frame, derivation, "k", outputs)
    };
    let live = "SELECT count(*) FROM core.events e WHERE e.event_type='example.summary' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)";
    let members = "SELECT count(*) FROM derivation.outputs WHERE derivation='example.totals'";
    let first = h
        .send(
            "host-a",
            &replace("first", "example.totals", vec![output("s1")]),
        )
        .await;
    assert_eq!(first.refusal(), None);
    assert_eq!(h.count(live).await, 1);
    let second = h
        .send(
            "host-a",
            &replace("second", "example.totals", vec![output("s2"), output("s3")]),
        )
        .await;
    assert_eq!(second.refusal(), None);
    assert_eq!(h.count(live).await, 2, "the earlier output is archived");
    assert_eq!(h.count(members).await, 3);
    let cleared = h
        .send("host-a", &replace("cleared", "example.totals", vec![]))
        .await;
    assert_eq!(cleared.refusal(), None);
    assert_eq!(h.count(live).await, 0, "an empty set clears the key");
    let retried = h
        .send(
            "host-a",
            &replace("second", "example.totals", vec![output("s2"), output("s3")]),
        )
        .await;
    assert_eq!(retried, second, "a retry is answered from the receipt");
    assert_eq!(h.count(live).await, 0);
    let foreign = h
        .send(
            "host-a",
            &replace("foreign", "other.totals", vec![output("s4")]),
        )
        .await;
    assert_eq!(
        foreign.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Configuration)
    );
    let daemons = h.send("host-a", &replace("daemons", &owned, vec![])).await;
    let (kind, reason) = daemons.refusal().expect("a daemon derivation is refused");
    assert_eq!(kind, FrameRefusal::Configuration);
    assert!(reason.contains("computed by the daemon"), "{reason}");

    // One reading is the output of one key: an equal identity under another
    // key or another derivation would make the keys replace each other.
    let kept = h
        .send(
            "host-a",
            &replace("kept", "example.totals", vec![output("shared")]),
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
                &replace_key(frame, derivation, key, vec![output("shared")]),
            )
            .await;
        let (_, reason) = shared.refusal().expect("a shared output is refused");
        assert!(
            reason.contains("is the live output of example.totals key"),
            "{reason}"
        );
    }
    assert_eq!(h.count(live).await, 1, "the kept output stays live");

    // A replacement archives its earlier outputs in its own transaction, so
    // it archives at most what one transaction does.
    let most = sinex_store::ARCHIVED_PER_TRANSACTION;
    let many: Vec<_> = (0..=most).map(|n| output(&format!("m{n}"))).collect();
    let large = h
        .send_large("host-a", &replace_key("many", "example.totals", "m", many))
        .await;
    assert_eq!(large.refusal(), None);
    let before = h.count(live).await;
    let too_many = h
        .send(
            "host-a",
            &replace_key("too-many", "example.totals", "m", vec![]),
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
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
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
            &replace("late", "example.totals", vec![output("late")]),
        )
        .await;
    let (kind, reason) = late.refusal().expect("an archived parent is refused");
    assert_eq!(kind, FrameRefusal::Conflict, "{reason}");
    assert!(
        reason.contains("was archived after the planned read"),
        "{reason}"
    );
}
