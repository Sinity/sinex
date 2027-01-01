//! Google Keep (`Keep/*.json`, one note per file), on `ExportArchive`. Keep
//! writes no note ID and names files after titles, so the creation time is the
//! identity; a later edit is a newer reading, and a trashed note is removed at
//! the source.
use crate::sources::fields;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::event_types::account::{NoteItem, NoteObserved};
use sinex_model::json::JsonExt;
use sinex_source_core::drivers::export_archive::Framing;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Framer, RecordError, StatelessParser};

pub const SPEC: SourceSpec = SourceSpec {
    name: "google.keep",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "notes and checklists kept in Keep",
    parser: "google-keep",
    parser_version: 2,
    event_types: &["note.observed"],
    framer: Framer::export(Framing::Whole),
    ..SourceSpec::of_class(Class::Guarded)
};

pub struct KeepParser;

impl StatelessParser for KeepParser {
    type Record<'a> = Map<String, Value>;
    type Payload = NoteObserved;

    fn parse(
        &self,
        note: &Map<String, Value>,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<NoteObserved>, RecordError> {
        let mut note = fields::BorrowedRow::new(note);
        let created_at = fields::from_unix_us(note.read("createdTimestampUsec", fields::int)?)?;
        let edited_at = note
            .read("userEditedTimestampUsec", JsonExt::i64)
            .map(fields::from_unix_us)
            .transpose()?;
        let items = note
            .read("listContent", JsonExt::array)
            .map(|items| {
                items
                    .iter()
                    .map(|i| NoteItem {
                        text: i.str("text").unwrap_or("").to_owned(),
                        checked: i.bool("isChecked").unwrap_or(false),
                    })
                    .collect()
            })
            .unwrap_or_default();
        let names = |values: Option<&Vec<Value>>, key: &str| -> Vec<String> {
            values
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.str(key).map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default()
        };
        let trashed = note.read("isTrashed", fields::optional_bool) == Some(true);
        Ok(vec![NoteObserved {
            service: "google-keep".into(),
            created_at,
            edited_at,
            title: note.read("title", fields::optional_text),
            text: note.read("textContent", fields::optional_text),
            items,
            labels: names(note.read("labels", JsonExt::array), "name"),
            color: note.read("color", fields::optional_text),
            pinned: note.read("isPinned", fields::optional_bool),
            archived: note.read("isArchived", fields::optional_bool),
            trashed,
            // The export says a note is in the trash, not when it went there.
            trashed_at: None,
            attachments: names(note.read("attachments", JsonExt::array), "filePath"),
            // `textContentHtml` restates `textContent`; it is kept here,
            // with any field this parser does not know.
            extra: note.rest(),
        }])
    }
}

pub fn select(member: &str) -> bool {
    member.contains("/Keep/") && member.ends_with(".json")
}
