//! The replay diff: archived readings against the new live readings.
use super::*;
use crate::admission::NoDerivations;
use sinex_model::event_types::CommandExecuted;
use sinex_model::{
    ArchiveRequest, Batch, BatchKind, Class, Event, MaterialId, Origin, ReadingOrder,
    RecordLocation, RecordOutcome, ReplayScope, RunId, Timestamp,
};

fn reading(material: MaterialId, key: &str, command: &str) -> Event {
    Event::build(
        &CommandExecuted {
            native_id: key.into(),
            command: command.into(),
            cwd: "/".into(),
            session: "s".into(),
            hostname: "h".into(),
            started_at: Timestamp::from_unix_secs(1_700_000_000).unwrap(),
            duration_ns: None,
            exit_code: None,
            deleted_at: None,
            author: None,
            intent: None,
            shell: None,
            extra: Default::default(),
        },
        "s",
        Origin::Record {
            location: RecordLocation {
                material,
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        *blake3::hash(command.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

fn batch(events: Vec<Event>, archive: Vec<ArchiveRequest>, operation: OperationId) -> Batch {
    Batch {
        run: RunId::new(),
        kind: BatchKind::Replay {
            operation,
            source: None,
            host: None,
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive,
    }
}

#[devkit::test]
async fn diff_names_changed_added_removed_and_counts_unchanged(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let m = MaterialId::new();
    let first = OperationId::new();
    let mut tx = conn.begin().await.unwrap();
    let initial = tx
        .admit_fixture(
            &batch(
                vec![
                    reading(m, "same", "ls"),
                    reading(m, "edit", "old"),
                    reading(m, "gone", "rm"),
                ],
                vec![],
                first,
            ),
            &NoDerivations,
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let operation = OperationId::new();
    let mut tx = conn.begin().await.unwrap();
    let out = tx
        .admit_fixture(
            &batch(
                vec![
                    reading(m, "same", "ls"),
                    reading(m, "edit", "new"),
                    reading(m, "born", "make"),
                ],
                vec![ArchiveRequest::Replay {
                    offsets: None..None,
                    failed_records: vec![],
                    scope: ReplayScope {
                        materials: vec![m],
                        ..ReplayScope::default()
                    },
                    operation,
                }],
                operation,
            ),
            &NoDerivations,
        )
        .await
        .unwrap();
    assert_eq!((out.replay_archived, out.admitted), (3, 3));
    let ids: Vec<Uuid> = out.admitted_ids.iter().map(|i| i.0).collect();
    let applied = diff(&mut tx, operation, 0, &ids, None).await.unwrap();
    assert_eq!(applied.unchanged, 1);
    assert_eq!(applied.changed.len(), 1);
    assert_eq!(
        applied.changed[0].archived_id,
        Some(initial.admitted_ids[1].0)
    );
    assert_eq!(applied.changed[0].admitted_id, Some(ids[1]));
    assert_eq!(applied.added[0].admitted_id, Some(ids[2]));
    assert_eq!(
        applied.removed[0].archived_id,
        Some(initial.admitted_ids[2].0)
    );
    assert!(applied.changed[0].preview.is_none() && applied.added[0].preview.is_none());
    let preview = diff(&mut tx, operation, 0, &ids, Some("")).await.unwrap();
    assert_eq!(
        preview.changed[0].preview.as_ref().unwrap()["command"],
        "new"
    );
    assert_eq!(
        preview.added[0].preview.as_ref().unwrap()["native_id"],
        "born"
    );
    assert!(preview.removed[0].preview.is_none());
}
