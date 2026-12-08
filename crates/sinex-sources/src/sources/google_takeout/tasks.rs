//! Google Tasks (`Tasks/Tasks.json`, or `Tasks/<number>.Tasks`, JSON despite
//! the extension), on `ExportArchive`: one document of task lists, each with
//! its tasks. A task is identified by its ID across exports; a later export's
//! reading replaces an earlier one, and a deleted task is removed at the
//! source.
//!
//! The document is kept whole and each task is a record at its own bytes.
//! A list's opening (its bytes up to its first task) is a record too, read
//! for the list's ID and title and carried to the tasks that follow it, so a
//! malformed task fails alone. The export writes a list's ID and title before
//! its tasks; a list that does not is unreadable, and each of its tasks fails
//! saying so. A renamed list shows on a task when the task itself next
//! changes: the task's bytes are its reading.
use crate::sources::fields;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use sinex_model::event_types::account::TaskRevised;
use sinex_model::json::JsonExt;
use sinex_source_core::drivers::export_archive::{
    DocumentIndex, ExportArchive, Framing, PART_BYTES,
};
use sinex_source_core::registry::{DeclaredSource, Expectation, Origin, Shape, SourceSpec};
use sinex_source_core::{Framer, Parser, RecordContext, RecordError, RecordResult};
use std::collections::HashMap;
use std::path::PathBuf;

const FRAMING: Framing = Framing::IndexedDocument {
    name: "google-task-lists",
    index,
};

pub const SPEC: SourceSpec = SourceSpec {
    name: "google.tasks",
    origin: Origin::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "tasks and their completion",
    parser: "google-tasks",
    parser_version: 2,
    event_types: &["task.revised"],
    framer: Framer::export(frame, FRAMING),
    ..SourceSpec::DEFAULT
};

const KNOWN: &[&str] = &[
    "id",
    "title",
    "notes",
    "status",
    "parent",
    "created",
    "updated",
    "due",
    "completed",
    "deleted",
    "kind",
    "selfLink",
];

/// Each list's opening followed by its tasks, in document order. A list
/// without tasks has nothing to locate.
fn index(bytes: &[u8]) -> Result<DocumentIndex, RecordError> {
    let text = std::str::from_utf8(bytes).record("task document is not UTF-8")?;
    let range = |raw: &RawValue| {
        // RawValue borrows the exact slice of bytes the provider supplied.
        let start = raw.get().as_ptr().addr() - bytes.as_ptr().addr();
        (start, start + raw.get().len())
    };
    let document: HashMap<String, &RawValue> =
        serde_json::from_str(text).record("task document is not a JSON object")?;
    let lists: Vec<&RawValue> = serde_json::from_str(
        document
            .get("items")
            .record("no task lists (`items`)")?
            .get(),
    )
    .record("task lists are not an array")?;
    let mut records = Vec::new();
    for list in lists {
        let fields: HashMap<String, &RawValue> =
            serde_json::from_str(list.get()).record("a task list is not an object")?;
        let tasks: Vec<&RawValue> = match fields.get("items") {
            Some(items) => {
                serde_json::from_str(items.get()).record("a list's tasks are not an array")?
            }
            None => Vec::new(),
        };
        let Some(first) = tasks.first() else { continue };
        records.push((range(list).0, range(first).0));
        records.extend(tasks.into_iter().map(range));
    }
    Ok(DocumentIndex {
        records,
        metadata: Default::default(),
    })
}

/// The list the following tasks belong to.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Carry {
    list: Option<TaskList>,
    /// Why the current list's opening gave no identity.
    unreadable: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TaskList {
    id: String,
    title: Option<String>,
}

pub struct TasksParser;

impl Parser for TasksParser {
    type Record<'a> = &'a [u8];
    type Carry = Carry;
    type Payload = TaskRevised;

    fn parse(
        &self,
        record: &&[u8],
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<TaskRevised>, Carry), RecordError> {
        if context.manifest.detail("file_framing_failed").as_bool() == Some(true) {
            return Err(index(record)
                .err()
                .unwrap_or_else(|| RecordError::new("stored document has no usable task index")));
        }
        // Materials stored before tasks were located one by one hold the
        // whole document as one record; a replay keeps that location.
        if context.manifest.detail("framing").as_str() == Some("whole") {
            let document: Map<String, Value> =
                serde_json::from_slice(record).record("record is not a JSON object")?;
            return Ok((whole_document(&document)?, carry.clone()));
        }
        let text = std::str::from_utf8(record).record("task record is not UTF-8")?;
        if text.trim_end().ends_with('[') {
            // A list's opening: complete it into an object to read its fields.
            let list = serde_json::from_str::<Map<String, Value>>(&format!("{text}]}}"))
                .record("task list opening")
                .and_then(|list| {
                    Ok(TaskList {
                        id: fields::text(&list, "id")?,
                        title: fields::optional_text(&list, "title"),
                    })
                });
            let carry = match list {
                Ok(list) => Carry {
                    list: Some(list),
                    unreadable: None,
                },
                Err(reason) => Carry {
                    list: None,
                    unreadable: Some(reason.0),
                },
            };
            return Ok((Vec::new(), carry));
        }
        let list = carry.list.as_ref().record_with(|| {
            format!(
                "the task's list is unreadable: {}",
                carry
                    .unreadable
                    .as_deref()
                    .unwrap_or("no list opening precedes it")
            )
        })?;
        let task: Map<String, Value> =
            serde_json::from_str(text).record("a task is not an object")?;
        Ok((vec![task_revised(&task, list)?], carry.clone()))
    }
}

fn task_revised(task: &Map<String, Value>, list: &TaskList) -> Result<TaskRevised, RecordError> {
    let time = |name: &str| -> Result<Option<sinex_model::Timestamp>, RecordError> {
        fields::optional_text(task, name)
            .map(|t| fields::rfc3339(&t))
            .transpose()
    };
    let updated_at = time("updated")?;
    let created_at = time("created")?;
    let deleted = fields::optional_bool(task, "deleted") == Some(true);
    Ok(TaskRevised {
        service: "google-tasks".into(),
        task_id: fields::text(task, "id")?,
        list_id: list.id.clone(),
        list_title: list.title.clone(),
        title: fields::optional_text(task, "title"),
        notes: fields::optional_text(task, "notes"),
        status: fields::optional_text(task, "status"),
        parent: fields::optional_text(task, "parent"),
        created_at,
        updated_at,
        due: fields::optional_text(task, "due"),
        completed_at: time("completed")?,
        // Removed at the source; the export gives no time of
        // deletion, so the last update stands for it.
        deleted_at: if deleted {
            updated_at
                .or(created_at)
                .or_else(|| sinex_model::Timestamp::from_unix_secs(0).ok())
        } else {
            None
        },
        priority: None,
        labels: Vec::new(),
        assignee: None,
        extra: fields::extra(task, KNOWN),
    })
}

/// Every task of a document stored as one record.
fn whole_document(doc: &Map<String, Value>) -> Result<Vec<TaskRevised>, RecordError> {
    let lists = doc.array("items").record("no task lists (`items`)")?;
    let mut out = Vec::new();
    for list in lists {
        let list = list.as_object().record("a task list is not an object")?;
        let context = TaskList {
            id: fields::text(list, "id")?,
            title: fields::optional_text(list, "title"),
        };
        for task in list.array("items").into_iter().flatten() {
            let task = task.as_object().record("a task is not an object")?;
            out.push(task_revised(task, &context)?);
        }
    }
    Ok(out)
}

pub fn source() -> DeclaredSource<TasksParser> {
    DeclaredSource {
        spec: SPEC,
        parser: TasksParser,
    }
}

pub fn frame(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    FRAMING.frame(bytes, true)
}

pub fn select(member: &str) -> bool {
    member.contains("/Tasks/") && (member.ends_with(".json") || member.ends_with(".Tasks"))
}

pub fn driver(path: PathBuf, host: String) -> ExportArchive {
    ExportArchive {
        path,
        host,
        select,
        framing: FRAMING,
        part_bytes: PART_BYTES,
    }
}

#[cfg(test)]
mod tests;
