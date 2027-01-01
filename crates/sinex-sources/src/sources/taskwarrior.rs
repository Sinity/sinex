//! Taskwarrior exports (`task export` writes a JSON array of tasks), on
//! `ExportArchive`. A task is identified by its UUID across exports; a later
//! export's reading replaces an earlier one. A deleted task (status
//! `deleted`) is removed at the source, at its `end`.
//!
//! The working-set number (`id`) and `urgency` change without the task
//! changing, so they are left out of the record hash.
use crate::sources::fields;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::Timestamp;
use sinex_model::event_types::account::TaskRevised;
use sinex_model::json::JsonExt;
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::Framing;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{RecordError, RecordResult, Stateless, StatelessParser};

pub const SPEC: SourceSpec = SourceSpec {
    name: "tasks.taskwarrior",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "tasks and their completion",
    parser: "taskwarrior-export",
    parser_version: 2,
    event_types: &["task.revised"],
    framer: sinex_source_core::Framer::export(Framing::JsonArray("")),
    ..SourceSpec::of_class(Class::Guarded)
};

/// Taskwarrior's time format, `20260101T120000Z`.
fn time(raw: &str) -> Result<Timestamp, RecordError> {
    let civil = jiff::civil::DateTime::strptime("%Y%m%dT%H%M%SZ", raw)
        .record_with(|| format!("time {raw:?}"))?;
    let at = civil
        .to_zoned(jiff::tz::TimeZone::UTC)
        .record_with(|| format!("time {raw:?}"))?;
    Timestamp::from_unix_ns(at.timestamp().as_nanosecond())
        .record_with(|| format!("time {raw:?} out of range"))
}

pub struct TaskwarriorParser;

impl StatelessParser for TaskwarriorParser {
    type Record<'a> = Map<String, Value>;
    type Payload = TaskRevised;

    const VOLATILE: &'static [&'static str] = &["id", "urgency"];

    fn parse(
        &self,
        task: &Map<String, Value>,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<TaskRevised>, RecordError> {
        let mut task = fields::BorrowedRow::new(task);
        let at = |value: Option<String>| -> Result<Option<Timestamp>, RecordError> {
            value.map(|t| time(&t)).transpose()
        };
        let status = task.read("status", fields::optional_text);
        let end = at(task.read("end", fields::optional_text))?;
        Ok(vec![TaskRevised {
            service: "taskwarrior".into(),
            task_id: task.read("uuid", fields::text)?,
            list_id: task
                .read("project", fields::optional_text)
                .unwrap_or_default(),
            list_title: None,
            title: task.read("description", fields::optional_text),
            notes: None,
            parent: task.read("parent", fields::optional_text),
            created_at: at(task.read("entry", fields::optional_text))?,
            updated_at: at(task.read("modified", fields::optional_text))?,
            due: at(task.read("due", fields::optional_text))?.and_then(|due| {
                match serde_json::to_value(due) {
                    Ok(Value::String(text)) => Some(text),
                    _ => None,
                }
            }),
            completed_at: end.filter(|_| status.as_deref() == Some("completed")),
            deleted: status.as_deref() == Some("deleted"),
            deleted_at: end.filter(|_| status.as_deref() == Some("deleted")),
            status,
            priority: task.read("priority", fields::optional_text),
            labels: task
                .read("tags", JsonExt::array)
                .into_iter()
                .flatten()
                .filter_map(|t| t.as_str().map(str::to_owned))
                .collect(),
            assignee: None,
            extra: task.rest(),
        }])
    }
}

/// `stage --parser taskwarrior PATH`: each `task export` file in PATH.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("input", "taskwarrior")]),
    plan: Some(|input, settings, walk| {
        walk.per_file(&SPEC, input, settings, false, |path| {
            path.extension().is_some_and(|e| e == "json")
        })
    }),
    reader: Some(|_, b| SPEC.framer.archive_reader(b, |m| m.ends_with(".json"))),
    ..crate::sources::declare(
        "taskwarrior",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(TaskwarriorParser))),
    )
};

#[cfg(test)]
mod tests;
