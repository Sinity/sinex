use super::*;
use sinex_model::{EventPayload, RecordState};
use sinex_source_core::{DrainInput, Limits, drain, drain::RecordBytes};
use std::io::Write;

const EXPORT: &[u8] = br#"[
{"id":1,"description":"Write the report","entry":"20260101T090000Z","modified":"20260102T100000Z","due":"20260110T170000Z","project":"work","priority":"H","status":"pending","tags":["writing"],"urgency":9.1,"uuid":"6f1c0f6e-0000-4000-8000-000000000001","annotations":[{"entry":"20260101T091000Z","description":"draft first"}]},
{"id":0,"description":"Call","end":"20260103T120000Z","entry":"20260101T090000Z","modified":"20260103T120000Z","status":"completed","urgency":0,"uuid":"6f1c0f6e-0000-4000-8000-000000000002"},
{"id":0,"description":"Old idea","end":"20260104T080000Z","entry":"20260101T090000Z","modified":"20260104T080000Z","status":"deleted","urgency":0,"uuid":"6f1c0f6e-0000-4000-8000-000000000003"}
]"#;

fn tasks() -> Vec<TaskRevised> {
    let (records, _) = SPEC.framer.frame(EXPORT);
    records
        .iter()
        .map(|(start, end)| {
            let record: Map<String, Value> = serde_json::from_slice(&EXPORT[*start..*end]).unwrap();
            TaskwarriorParser
                .parse(&record, &sinex_source_core::RecordContext::none())
                .unwrap()
                .remove(0)
        })
        .collect()
}

#[devkit::test]
fn tasks_by_uuid_with_their_times() {
    let tasks = tasks();
    assert_eq!(tasks.len(), 3);
    let pending = &tasks[0];
    assert_eq!(pending.service, "taskwarrior");
    assert_eq!(pending.task_id, "6f1c0f6e-0000-4000-8000-000000000001");
    assert_eq!(pending.list_id, "work");
    assert_eq!(pending.title.as_deref(), Some("Write the report"));
    assert_eq!(pending.priority.as_deref(), Some("H"));
    assert_eq!(pending.labels, ["writing"]);
    assert_eq!(pending.due.as_deref(), Some("2026-01-10T17:00:00Z"));
    assert_eq!(pending.created_at, Some(time("20260101T090000Z").unwrap()));
    assert!(pending.extra.contains_key("annotations"));
    assert_eq!(pending.completed_at, None);
    let completed = &tasks[1];
    assert_eq!(
        completed.completed_at,
        Some(time("20260103T120000Z").unwrap())
    );
    assert_eq!(
        completed
            .evaluate(sinex_model::Class::Open)
            .unwrap()
            .record_state,
        RecordState::Present
    );
    let deleted = &tasks[2];
    assert_eq!(deleted.deleted_at, Some(time("20260104T080000Z").unwrap()));
    assert_eq!(deleted.completed_at, None);
    assert_eq!(
        deleted
            .evaluate(sinex_model::Class::Open)
            .unwrap()
            .record_state,
        RecordState::Removed
    );
}

#[devkit::test]
fn exports_and_replay_keep_the_admitted_task_revision() {
    // Removal of id and urgency used the final field for each vacated
    // slot. Neither the top level nor nested metadata is sorted.
    let expected = blake3::hash(br#"{"zeta":{"z":1,"a":2},"status":"pending","uuid":"u"}"#);
    for (id, urgency, status) in [(1, 9, "pending"), (4, 2, "pending"), (4, 2, "completed")] {
        let export = format!(
            r#"[{{"id":{id}, "status":"{status}", "urgency":{urgency}, "uuid":"u", "zeta":{{"z":1,"a":2}}}}]"#
        );
        let (records, _) = SPEC.framer.frame(export.as_bytes());
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(export.as_bytes()).unwrap();
        for bytes in [
            RecordBytes::Slice(export.as_bytes()),
            RecordBytes::File(&file),
        ] {
            let chunks = drain(
                &Stateless(TaskwarriorParser),
                DrainInput {
                    source: SPEC.name,
                    class: SPEC.class,
                    material: sinex_model::MaterialId::new(),
                    bytes,
                    records: &records,
                    carry: Value::Null,
                    reading_order: &|_| sinex_model::ReadingOrder(30),
                    limits: Limits::default(),
                    manifest: sinex_source_core::RecordContext::none().manifest,
                },
            )
            .unwrap();
            let sinex_model::RecordOutcome::Events { events, .. } = &chunks[0].outcomes[0] else {
                panic!("expected task reading")
            };
            let event = &events[0];
            assert_eq!(event.payload["extra"]["id"], id);
            assert_eq!(event.payload["extra"]["urgency"], urgency);
            if status == "pending" {
                assert_eq!(&event.record_hash, expected.as_bytes());
            } else {
                assert_ne!(&event.record_hash, expected.as_bytes());
            }
        }
    }
}

#[devkit::test]
fn a_time_not_in_taskwarrior_form_is_refused() {
    assert!(time("2026-01-01T09:00:00Z").is_err());
}
