use super::*;
use serde_json::json;
use sinex_model::{MaterialId, ReadingOrder, RecordOutcome};

/// Each record's outcome with the bytes it is located at: the tasks read, or
/// the failure's reason. A list opening that reads is not an outcome.
fn read_with(
    file: &[u8],
    manifest: &sinex_model::Manifest,
    records: &[(usize, usize)],
) -> Vec<(String, Result<Vec<TaskRevised>, String>)> {
    let end_of = |start: usize| records.iter().find(|r| r.0 == start).unwrap().1;
    let cited = |offset: u64| {
        let start = offset as usize;
        String::from_utf8(file[start..end_of(start)].to_vec()).unwrap()
    };
    sinex_source_core::drain(
        &TasksParser,
        sinex_source_core::DrainInput {
            manifest,
            source: SPEC.name,
            class: sinex_model::Class::Open,
            material: MaterialId(uuid::Uuid::nil()),
            bytes: file.into(),
            records,
            carry: serde_json::Value::Null,
            reading_order: &|offset| ReadingOrder(offset as i64),
            limits: sinex_source_core::Limits::default(),
        },
    )
    .unwrap()
    .iter()
    .flat_map(|chunk| &chunk.outcomes)
    .filter_map(|outcome| match outcome {
        RecordOutcome::Events { events, .. } if events.is_empty() => None,
        RecordOutcome::Events { location, events } => Some((
            cited(location.unwrap().record_offset),
            Ok(events
                .iter()
                .map(|e| serde_json::from_value(e.payload.clone()).unwrap())
                .collect()),
        )),
        RecordOutcome::Failure { location, reason } => {
            Some((cited(location.record_offset), Err(reason.clone())))
        }
    })
    .collect()
}

fn read(file: &[u8]) -> Vec<(String, Result<Vec<TaskRevised>, String>)> {
    let (records, covered) = SPEC.framer.frame(file);
    assert_eq!(covered, file.len());
    read_with(
        file,
        &sinex_model::Manifest::from_json(json!({"path": "Takeout/Tasks/Tasks.json"})),
        &records,
    )
}

fn task(read: &(String, Result<Vec<TaskRevised>, String>)) -> &TaskRevised {
    &read.1.as_ref().unwrap()[0]
}

#[devkit::test]
fn tasks_in_lists() {
    let doc = json!({"kind": "tasks#taskLists", "items": [{"id": "L1", "title": "Mine",
        "items": [{"id": "T1", "title": "Call", "status": "completed",
            "updated": "2019-06-13T15:33:45.074110Z", "completed": "2019-06-13T15:33:45Z",
            "task_type": "PERSONAL_TASK"},
            {"id": "T2", "title": "", "status": "needsAction", "deleted": true,
             "updated": "2019-06-14T10:00:00Z"}]}]});
    let out = read(&serde_json::to_vec(&doc).unwrap());
    assert_eq!(out.len(), 2);
    assert_eq!(task(&out[0]).list_title.as_deref(), Some("Mine"));
    assert!(task(&out[0]).completed_at.is_some());
    assert!(task(&out[0]).extra.contains_key("task_type"));
    assert_eq!(task(&out[1]).title, None, "empty title is unknown");
    assert!(task(&out[1]).deleted);
    assert_eq!(
        task(&out[1]).deleted_at,
        None,
        "the export gives no time of deletion"
    );
    assert_eq!(
        sinex_model::EventPayload::evaluate(task(&out[1]), sinex_model::Class::Open)
            .unwrap()
            .record_state,
        sinex_model::RecordState::Removed
    );
}

const TWO_LISTS: &str = r#"{
  "kind": "tasks#taskLists",
  "items": [
    {"kind": "tasks#tasks", "id": "L1", "title": "Home", "updated": "2024-03-01T10:00:00Z", "items": [
      {"id": "T1", "title": "Water plants", "status": "needsAction"},
      {"title": "No identifier", "status": "needsAction"},
      {"id": "T3", "title": "Sweep", "updated": "yesterday"},
      {"id": "T4", "title": "Buy soil", "status": "completed"}
    ]},
    {"kind": "tasks#tasks", "id": "L2", "title": "Work", "items": []},
    {"kind": "tasks#tasks", "id": "L3", "items": [
      {"id": "T5", "title": "File report"}
    ]}
  ]
}"#;

#[devkit::test]
fn a_malformed_task_fails_alone_and_each_task_cites_its_own_bytes() {
    let out = read(TWO_LISTS.as_bytes());
    type TaskSummary<'a> = (
        &'a str,
        Result<(&'a str, &'a str, Option<&'a str>), &'a str>,
    );
    let summary: Vec<TaskSummary> = out
        .iter()
        .map(|(cited, result)| {
            (
                cited.as_str(),
                result
                    .as_ref()
                    .map(|tasks| {
                        assert_eq!(tasks.len(), 1);
                        (
                            tasks[0].task_id.as_str(),
                            tasks[0].list_id.as_str(),
                            tasks[0].list_title.as_deref(),
                        )
                    })
                    // The reason, without the time library's own detail.
                    .map_err(|reason| reason.split(": the ").next().unwrap()),
            )
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            (
                r#"{"id": "T1", "title": "Water plants", "status": "needsAction"}"#,
                Ok(("T1", "L1", Some("Home")))
            ),
            (
                r#"{"title": "No identifier", "status": "needsAction"}"#,
                Err("id is not text: None")
            ),
            (
                r#"{"id": "T3", "title": "Sweep", "updated": "yesterday"}"#,
                Err("invalid time \"yesterday\"")
            ),
            (
                r#"{"id": "T4", "title": "Buy soil", "status": "completed"}"#,
                Ok(("T4", "L1", Some("Home")))
            ),
            (
                r#"{"id": "T5", "title": "File report"}"#,
                Ok(("T5", "L3", None))
            ),
        ]
    );
    // The stored bytes read the same way again.
    assert_eq!(read(TWO_LISTS.as_bytes()), out);
}

#[devkit::test]
fn a_list_without_an_identity_fails_each_of_its_tasks_and_not_its_neighbours() {
    let file = br#"{"items": [
        {"title": "Nameless", "items": [{"id": "T1"}, {"id": "T2"}]},
        {"id": "L2", "items": [{"id": "T3"}]}]}"#;
    let out = read(file);
    let outcomes: Vec<(&str, Result<&str, &str>)> = out
        .iter()
        .map(|(cited, result)| {
            (
                cited.as_str(),
                result
                    .as_ref()
                    .map(|tasks| tasks[0].list_id.as_str())
                    .map_err(String::as_str),
            )
        })
        .collect();
    assert_eq!(
        outcomes,
        vec![
            (
                r#"{"id": "T1"}"#,
                Err("the task's list is unreadable: id is not text: None")
            ),
            (
                r#"{"id": "T2"}"#,
                Err("the task's list is unreadable: id is not text: None")
            ),
            (r#"{"id": "T3"}"#, Ok("L2")),
        ]
    );
}

/// A document stored whole before tasks were located one by one reads from
/// its one stored location.
#[devkit::test]
fn a_document_stored_as_one_record_keeps_its_location() {
    let file =
        br#"{"items": [{"id": "L1", "title": "Home", "items": [{"id": "T1"}, {"id": "T2"}]}]}"#;
    let manifest = sinex_model::Manifest::from_json(
        json!({"path": "Takeout/Tasks/Tasks.json", "framing": "whole"}),
    );
    let out = read_with(file, &manifest, &[(0, file.len())]);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].0.as_bytes(), file);
    let ids: Vec<&str> = out[0]
        .1
        .as_ref()
        .unwrap()
        .iter()
        .map(|t| t.task_id.as_str())
        .collect();
    assert_eq!(ids, ["T1", "T2"]);
}

#[devkit::test]
fn a_document_that_is_not_task_lists_is_one_failed_record() {
    let file = br#"{"items": "none"}"#;
    assert_eq!(SPEC.framer.frame(file), (vec![(0, file.len())], file.len()));
    let manifest = sinex_model::Manifest::from_json(
        json!({"path": "Takeout/Tasks/Tasks.json", "file_framing_failed": true}),
    );
    let out = read_with(file, &manifest, &[(0, file.len())]);
    assert_eq!(out.len(), 1);
    assert!(
        out[0]
            .1
            .as_ref()
            .unwrap_err()
            .starts_with("task lists are not an array"),
        "{:?}",
        out[0].1
    );
}

#[devkit::test]
fn indexed_and_whole_tasks_keep_only_provider_extensions_in_order() {
    let file = br#"{"items":[{"id":"L","items":[{"first":[],"kind":"tasks#task","id":"","notes":123,"title":" ","selfLink":"path","deleted":"true","due":"","last":{"a":1}}]}]}"#;
    let indexed = read(file);
    let whole = read_with(
        file,
        &sinex_model::Manifest::from_json(json!({"framing":"whole"})),
        &[(0, file.len())],
    );
    for record in [&indexed[0], &whole[0]] {
        let t = task(record);
        assert_eq!(t.task_id, "");
        assert_eq!(t.title.as_deref(), Some(" "));
        assert_eq!(t.notes, None);
        assert_eq!(t.due, None);
        assert!(!t.deleted);
        assert_eq!(
            t.extra.keys().map(String::as_str).collect::<Vec<_>>(),
            ["first", "last"]
        );
        assert_eq!(t.extra["last"], json!({"a":1}));
    }
}
