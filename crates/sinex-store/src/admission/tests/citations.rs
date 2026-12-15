use super::*;
use sinex_model::{EventPayload, IngressFrame, ProducerReplayReadings, SourceRef};

fn ingress(source: &SourceRef) -> IngressFrame {
    IngressFrame {
        producer: "credential".into(),
        family: Some("synthetic".into()),
        built_in_source: Some(source.clone()),
        source_fingerprint: None,
        host: None,
        write_kind_prefixes: vec!["command".into()],
        frame: "opaque".into(),
        body: Default::default(),
        assign_orders: vec![],
        material: None,
        refusal: None,
        declarations: vec![],
        source: Some(source.name.clone()),
        event_types: vec!["command.executed".into()],
        replace: None,
    }
}

#[devkit::test]
async fn absent_material_refuses_every_admission_route(db: devkit::pg::TestDatabase) {
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let source = SourceRef {
        name: "synthetic".into(),
        version: 1,
    };
    crate::source_declarations::register(
        &mut writer,
        &[sinex_model::SourceDeclaration {
            source: source.clone(),
            family: "synthetic".into(),
            kinds: vec![CommandExecuted::declaration().clone()],
        }],
    )
    .await
    .unwrap();
    let missing = keyed(&source.name, 1, 1, 1);
    let existing = keyed(&source.name, 2, 1, 1);
    let mut progress = synthetic::progress(existing.location().unwrap().0.material, b"abc");
    progress.cursor = json!(42);
    for kind in [
        BatchKind::Api {
            actor: "test".into(),
        },
        BatchKind::Source(Box::new(progress)),
        BatchKind::Derived {
            derivation: "synthetic".into(),
            scope: DerivedScope::Position {
                inputs: vec![],
                position: 1,
                after: None,
                read: Default::default(),
            }
            .to_value(),
        },
        BatchKind::Replay {
            operation: OperationId::new(),
            source: None,
            host: None,
        },
        BatchKind::Ingress(Box::new(ingress(&source))),
        BatchKind::ProducerReplay(Box::new(ProducerReplayReadings {
            source: source.clone(),
            family: "synthetic".into(),
            producer: "credential".into(),
            host: None,
            assign_orders: vec![],
        })),
    ] {
        let mut offered = batch(vec![missing.clone()]);
        if matches!(kind, BatchKind::Source(_)) {
            offered.records.insert(
                0,
                RecordOutcome::Events {
                    location: existing.location().map(|l| l.0),
                    events: vec![existing.clone()],
                },
            );
        }
        offered.kind = kind;
        let mut tx = writer.begin().await.unwrap();
        let err = if matches!(offered.kind, BatchKind::ProducerReplay(_)) {
            let number = crate::commit_log::reserve_frame_number(&mut tx)
                .await
                .unwrap();
            tx.admit_producer_replay(&offered, &NoDerivations, number)
                .await
        } else {
            tx.admit(&offered, &NoDerivations).await
        }
        .unwrap_err();
        assert!(
            matches!(&err, crate::Error::InvalidCitation(reason) if reason.contains("not registered")),
            "{err}"
        );
        tx.rollback().await.unwrap();
    }
    let rows: (i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM core.events), (SELECT count(*) FROM raw.materials),
                (SELECT count(*) FROM raw.positions), (SELECT count(*) FROM core.ingress_frames),
                (SELECT count(*) FROM raw.failures)",
    )
    .fetch_one(&mut *writer)
    .await
    .unwrap();
    assert_eq!(rows, (0, 0, 0, 0, 0));
}

#[devkit::test]
async fn readings_and_failures_check_their_own_offsets_before_suppression(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let event = keyed("sample", 1, 1, 1);
    let id = event.location().unwrap().0.material;
    let mut first = batch(vec![event.clone()]);
    first.kind = BatchKind::Source(Box::new(synthetic::progress(id, b"abc")));
    let failure = |material, record_offset| RecordOutcome::Failure {
        location: RecordLocation {
            material,
            record_offset,
        },
        reason: "synthetic".into(),
    };
    first.records.push(failure(id, 3));
    let outcome = admit_one(&mut writer, &first).await;
    assert_eq!((outcome.admitted, outcome.failures), (1, 1));
    for (material, record_offset) in [(id, 4), (id, u64::MAX), (MaterialId::new(), 0)] {
        let mut repeated = event.clone();
        repeated.id = EventId::new();
        repeated.origin = Origin::Record {
            location: RecordLocation {
                material,
                record_offset,
            },
            output_index: 0,
        };
        let mut failures = batch(vec![]);
        failures
            .records
            .extend([failure(id, 1), failure(material, record_offset)]);
        for b in [batch(vec![repeated]), failures] {
            let mut tx = writer.begin().await.unwrap();
            assert!(matches!(
                tx.admit(&b, &NoDerivations).await,
                Err(crate::Error::InvalidCitation(_))
            ));
            tx.rollback().await.unwrap();
        }
    }
    let rows: Vec<(Uuid, i64)> =
        sqlx::query_as("SELECT material_id,record_offset FROM raw.failures")
            .fetch_all(&mut *writer)
            .await
            .unwrap();
    assert_eq!(rows, [(id.0, 3)]);
}
