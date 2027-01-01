//! A Beads issue store, read from its JSONL export (what `bd export` writes,
//! or the store's own `.beads/issues.jsonl` with `export.auto` on), on
//! `ApiCursor`. Sinex reads only the export: it never runs `bd` and never
//! writes to the store.
//!
//! Each issue is a `task.revised` event identified by its Beads ID across
//! exports: a changed issue is a newer reading, and an issue gone from the
//! export is removed at the source. A poll reads the file when its size or
//! modification time changed and records each issue whose line changed. The
//! cursor keeps each issue's hash and ID, so a retry or restart compares the
//! new export with exactly the export whose records were admitted. Missing
//! issues become removed readings even when the file changed while stopped.
use crate::sources::fields;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sinex_model::Class;
use sinex_model::event_types::account::TaskRevised;
use sinex_model::{InputRef, Timestamp, json::JsonExt};
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::DriverError;
use sinex_source_core::drivers::api_cursor::{Api, ApiCursor, Page};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{RecordError, RecordResult, Stateless, StatelessParser};
use std::collections::BTreeMap;
use std::path::PathBuf;

pub const SPEC: SourceSpec = SourceSpec {
    name: "work.beads",
    intake: Intake::Input(Shape::ApiCursor),
    expect: Expectation::cadence_hours(1),
    purpose: "the issues work was planned and tracked in, beside the commits and jobs that did it",
    parser: "beads-issues",
    parser_version: 3,
    event_types: &["task.revised"],
    framer: sinex_source_core::Framer::LINES,
    ..SourceSpec::of_class(Class::Open)
};

/// Fields mapped to the payload's own; the rest are kept in `extra`.
const KNOWN: &[&str] = &[
    "_type",
    MISSING_FROM_EXPORT,
    "id",
    "title",
    "description",
    "status",
    "priority",
    "assignee",
    "labels",
    "created_at",
    "updated_at",
    "closed_at",
    "due_at",
    "removed_at",
];

pub struct BeadsParser;

impl StatelessParser for BeadsParser {
    type Record<'a> = Map<String, Value>;
    type Payload = TaskRevised;

    fn parse(
        &self,
        issue: &Map<String, Value>,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<TaskRevised>, RecordError> {
        if let Some(line) = issue.get("unreadable") {
            return Err(RecordError::new(format!("not a JSON line: {line}")));
        }
        // Exports with `--all` carry memories and other records too.
        if issue.str("_type") != Some("issue") {
            return Ok(Vec::new());
        }
        let id = fields::text(issue, "id")?;
        let store = id
            .rsplit_once('-')
            .map(|(prefix, _)| prefix.to_owned())
            .record_with(|| format!("issue ID {id:?} has no prefix"))?;
        let time = |name: &str| -> Result<Option<Timestamp>, RecordError> {
            fields::optional_text(issue, name)
                .map(|t| fields::rfc3339(&t))
                .transpose()
        };
        let parent = issue
            .array("dependencies")
            .into_iter()
            .flatten()
            .find(|d| d.str("type") == Some("parent-child"))
            .and_then(|d| d.str("depends_on_id"))
            .map(str::to_owned);
        // Sinex once wrote its own poll time as `removed_at` in a record of
        // only `_type`, `id` and that time; Beads' own issues always carry
        // more. Such a record is read as missing from the export, with its
        // time unknown, so a replay does not restore the invented time.
        let written_by_sinex = issue.len() == 3 && issue.contains_key("removed_at");
        let removed_at = if written_by_sinex {
            None
        } else {
            time("removed_at")?
        };
        let task = TaskRevised {
            service: "beads".into(),
            task_id: id,
            list_id: store,
            list_title: None,
            title: fields::optional_text(issue, "title").filter(|t| !t.is_empty()),
            // The issue's description; Beads' own `notes` stay in `extra`.
            notes: fields::optional_text(issue, "description").filter(|t| !t.is_empty()),
            status: fields::optional_text(issue, "status"),
            parent,
            created_at: time("created_at")?,
            updated_at: time("updated_at")?,
            due: fields::optional_text(issue, "due_at"),
            completed_at: time("closed_at")?,
            // An issue gone from a later export was removed at some unknown
            // time since the export Sinex read before it.
            deleted: removed_at.is_some()
                || written_by_sinex
                || issue.bool(MISSING_FROM_EXPORT) == Some(true),
            deleted_at: removed_at,
            priority: issue.get("priority").and_then(|p| match p {
                Value::Number(n) => Some(n.to_string()),
                Value::String(s) => Some(s.clone()),
                _ => None,
            }),
            labels: issue
                .array("labels")
                .into_iter()
                .flatten()
                .filter_map(|l| l.as_str().map(str::to_owned))
                .collect(),
            assignee: fields::optional_text(issue, "assignee").filter(|a| !a.is_empty()),
            extra: fields::extra(issue, KNOWN),
        };
        Ok(vec![task])
    }
}

/// Marks the record Sinex writes for an issue that a complete export no
/// longer holds. Beads gives no removal time for it, so none is invented:
/// `removed_at` is only ever the time Beads itself wrote.
const MISSING_FROM_EXPORT: &str = "missing_from_export";

/// The admitted export's file facts and issue hashes, without issue text.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    pub size: u64,
    pub modified_ns: i128,
    pub issues: BTreeMap<String, String>,
}

pub struct Export {
    inputs: sinex_source_core::input::InputAccess,
    pub path: PathBuf,
    pub host: String,
}

impl Export {
    pub fn new(path: PathBuf, host: String) -> Self {
        Self {
            path,
            host,
            inputs: Default::default(),
        }
    }
}

/// A problem with the export at `path` that is not a file error.
fn invalid_export(path: &std::path::Path, reason: impl std::fmt::Display) -> DriverError {
    DriverError::Read(format!("{}: {reason}", path.display()))
}

impl Api for Export {
    fn remote(&self) -> bool {
        false
    }

    fn stage_from(&mut self, inputs: sinex_source_core::input::InputAccess) -> Result<(), String> {
        self.inputs = inputs;
        Ok(())
    }

    fn input(&self) -> InputRef {
        InputRef {
            kind: "file".into(),
            locator: self.path.display().to_string(),
            host: self.host.clone(),
        }
    }

    fn fetch(&self, _clock: sinex_source_core::Clock, cursor: &Value) -> Result<Page, DriverError> {
        let previous: Option<Position> = if cursor.is_null() {
            None
        } else {
            Some(
                serde_json::from_value(cursor.clone())
                    .map_err(|error| DriverError::Cursor(error.to_string()))?,
            )
        };
        let facts = |metadata: &std::fs::Metadata| -> Result<(u64, i128), DriverError> {
            let modified = metadata
                .modified()
                .map_err(|error| DriverError::file(&self.path, error))?;
            let modified_ns = modified
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|error| invalid_export(&self.path, error))?
                .as_nanos();
            Ok((
                metadata.len(),
                i128::try_from(modified_ns).map_err(|error| invalid_export(&self.path, error))?,
            ))
        };
        let mut file = self
            .inputs
            .open(&self.path)
            .map_err(|error| DriverError::file(&self.path, error))?;
        let metadata = file
            .metadata()
            .map_err(|error| DriverError::file(&self.path, error))?;
        let (size, modified_ns) = facts(&metadata)?;
        if previous
            .as_ref()
            .is_some_and(|position| position.size == size && position.modified_ns == modified_ns)
        {
            return Ok(Page {
                records: Vec::new(),
                next: cursor.clone(),
            });
        }
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut file, &mut bytes)
            .map_err(|error| DriverError::file(&self.path, error))?;
        let after = file
            .metadata()
            .map_err(|error| DriverError::file(&self.path, error))?;
        if facts(&after)? != (size, modified_ns) || bytes.len() as u64 != size {
            return Err(invalid_export(&self.path, "export changed while reading"));
        }
        let mut issues = BTreeMap::new();
        let mut records = Vec::new();
        let mut unreadable = Vec::new();
        let mut complete = true;
        for line in bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
        {
            match serde_json::from_slice::<Map<String, Value>>(line) {
                Ok(issue) => match issue.str("id") {
                    Some(id) if issue.str("_type") == Some("issue") => {
                        let hash = blake3::hash(line).to_hex().to_string();
                        if previous.as_ref().and_then(|p| p.issues.get(id)) != Some(&hash) {
                            records.push(issue.clone());
                        }
                        if issues.insert(id.to_owned(), hash).is_some() {
                            return Err(invalid_export(
                                &self.path,
                                format!("duplicate issue ID {id:?}"),
                            ));
                        }
                    }
                    _ => {
                        if issue.str("_type") == Some("issue") {
                            complete = false;
                        }
                        unreadable.push(issue);
                    }
                },
                Err(_) => {
                    complete = false;
                    unreadable.push(Map::from_iter([(
                        "unreadable".into(),
                        json!(String::from_utf8_lossy(line)),
                    )]));
                }
            }
        }
        if let Some(previous) = previous {
            for id in previous.issues.keys() {
                if !issues.contains_key(id) && !complete {
                    issues.insert(id.clone(), previous.issues[id].clone());
                } else if !issues.contains_key(id) {
                    records.push(
                        serde_json::from_value(json!({
                            "_type": "issue", "id": id, (MISSING_FROM_EXPORT): true,
                        }))
                        .expect("JSON object"),
                    );
                }
            }
        }
        records.extend(unreadable);
        Ok(Page {
            records,
            next: json!(Position {
                size,
                modified_ns,
                issues
            }),
        })
    }
}

pub fn driver(path: PathBuf, host: String) -> ApiCursor<Export> {
    ApiCursor {
        api: Export::new(path, host),
    }
}

/// `stage --parser beads PATH`: a Beads JSONL export.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("input", "beads")]),
    plan: Some(|i, s, _| Ok(sinex_source_core::binding::single(&SPEC, i, s))),
    reader: Some(|_, b| Ok(sinex_source_core::binding::polled(b.driver(driver)))),
    ..crate::sources::declare(
        "beads",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(BeadsParser))),
    )
};

#[cfg(test)]
mod tests;
